//! Async NATS-over-WebSocket client used by the CLI.
//!
//! Supports `ws://` and `wss://` (rustls with the `ring` provider), NKey nonce
//! login, `INFO.connect_urls` discovery (`host:port` only, preserving the
//! configured scheme) and failover, multiplexed publishes and fresh-inbox
//! verified read batches.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::future::Future;
use std::io::Cursor as IoCursor;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use autobus_core::id::{GenerationId, ShardId};
use autobus_core::position::Cursor;
use autobus_core::queue::QueueName;
use bytes::{Bytes, BytesMut};
use futures_util::{SinkExt, StreamExt};
use rustls::RootCertStore;
use tokio::io::{AsyncRead, AsyncWrite};
#[cfg(test)]
use tokio::net::TcpStream;
use tokio::sync::{mpsc, watch};
use tokio::time::Instant;
#[cfg(test)]
use tokio_tungstenite::MaybeTlsStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::http::Uri;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{
    Connector, WebSocketStream, client_async_tls_with_config, connect_async_tls_with_config,
};

use crate::admin::{
    ClusterAdmitClientsRequest, ClusterAdmitClientsResponse, ClusterCancelVotersRequest,
    ClusterCancelVotersResponse, ClusterInfoResponse, ClusterUpgradeFinalizeRequest,
    ClusterUpgradeFinalizeResponse, ConfigSetRequest, ConfigSetResponse, KeyAddRequest,
    KeyAddResponse, KeyListRequest, KeyListResponse, KeyRevokeRequest, KeyRevokeResponse,
    NodeBlockRequest, NodeBlockResponse, NodeDemoteRequest, NodeDemoteResponse, NodeDrainRequest,
    NodeDrainResponse, NodeListRequest, NodeListResponse, NodePromoteRequest, NodePromoteResponse,
    NodeRemoveRequest, NodeRemoveResponse, NodeRolesRequest, NodeRolesResponse, NodeUnblockRequest,
    NodeUnblockResponse, NodeUndrainRequest, NodeUndrainResponse, NodeUpdateRequest,
    NodeUpdateResponse, QueueInfoRequest, QueueInfoResponse, QueueListRequest, QueueListResponse,
    ShardAbandonEpochRequest, ShardAbandonEpochResponse, ShardConfirmStopRequest,
    ShardConfirmStopResponse, ShardForceEndPlanRequest, ShardForceEndPlanResponse,
    ShardForceEndRequest, ShardForceEndResponse, ShardInfoRequest, ShardInfoResponse,
    ShardListRequest, ShardListResponse, ShardRebalanceRequest, ShardRebalanceResponse,
    TokenCreateRequest, TokenCreateResponse, TokenListRequest, TokenListResponse,
    TokenRevokeRequest, TokenRevokeResponse,
};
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
const MAX_KNOWN_SERVERS: usize = 64;
const CLIENT_MAX_WS_BYTES: usize = 64 * 1024 * 1024;
const CLIENT_WRITE_COALESCE_BYTES: usize = 64 * 1024;

/// Bidirectional async byte stream returned by a custom [`StreamDialer`].
pub trait AsyncStream: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}

impl<T> AsyncStream for T where T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}

/// Boxed future returned by [`StreamDialer::connect`].
pub type DialFuture<'a> =
    Pin<Box<dyn Future<Output = std::io::Result<Box<dyn AsyncStream>>> + Send + 'a>>;

/// Custom transport dialer for [`Client`].
///
/// When configured on [`ClientConfig::dialer`], [`Client`] opens its
/// underlying transport stream through this dialer instead of direct host
/// TCP, then runs the WebSocket (and, for `wss://`, rustls TLS) handshake
/// over that stream.
pub trait StreamDialer: Send + Sync + fmt::Debug {
    /// Opens an async stream to `host:port`.
    fn connect<'a>(&'a self, host: &'a str, port: u16) -> DialFuture<'a>;
}

/// Configuration for [`Client`].
#[derive(Clone, Debug)]
pub struct ClientConfig {
    /// Initial `ws://` or `wss://` endpoints to try.
    pub servers: Vec<String>,
    /// NATS user NKey seed for authentication.
    pub seed: NKeySeed,
    /// Optional custom PEM CA bundle for outgoing `wss://` connections.
    pub ca_pem: Option<Vec<u8>>,
    /// Per-request timeout (also used as upper bound per dial/auth step).
    pub request_timeout: Duration,
    /// Emit connection and failover diagnostics via `eprintln!` when true.
    pub verbose: bool,
    /// Optional custom stream dialer (for example an in-process WireGuard tunnel).
    pub dialer: Option<Arc<dyn StreamDialer>>,
}

impl ClientConfig {
    /// Configures a custom [`StreamDialer`] for outgoing connections.
    pub fn with_dialer(mut self, dialer: Arc<dyn StreamDialer>) -> Self {
        self.dialer = Some(dialer);
        self
    }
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
    /// The server sent a fatal NATS `-ERR` protocol error (such as
    /// `Maximum Payload Violation`).
    ServerErr(String),
    /// A read batch failed verification (dropped item, bad count, disorder or
    /// missing EOB) and was discarded.
    BatchVerify(BatchVerifyError),
    /// Request timed out waiting for a reply.
    Timeout,
    /// Server rejected the WebSocket upgrade with HTTP 503 Service Unavailable
    /// (for example, while starting up before ingress is ready).
    ServiceUnavailable(String),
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
            Self::ServerErr(msg) => write!(f, "server protocol error: {msg}"),
            Self::BatchVerify(err) => err.fmt(f),
            Self::Timeout => f.write_str("request timed out"),
            Self::ServiceUnavailable(msg) => write!(f, "server not ready: {msg}"),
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
    #[cfg(test)]
    tcp_nodelay: bool,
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

/// Default per-request timeout for `$AB.API.QUEUE.LIST` and
/// `$AB.API.QUEUE.INFO` (a full log count can take up to 30 seconds on the
/// node).
pub const DEFAULT_QUEUE_LIST_TIMEOUT: Duration = Duration::from_secs(60);

/// Default timeout for range `$AB.API.SHARD.FORCE_END` calls, which ask every
/// holder on record to read the range (up to 30 seconds on the node).
pub const DEFAULT_FORCE_END_RANGE_TIMEOUT: Duration = Duration::from_secs(60);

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
        Self::connect_with_deadline(config, None).await
    }

    /// Connects to the first reachable server in `config.servers` before
    /// `deadline` (if provided).
    pub async fn connect_with_deadline(
        config: ClientConfig,
        deadline: Option<Instant>,
    ) -> Result<Self, ClientError> {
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
        client.reconnect_with_deadline(deadline).await?;
        Ok(client)
    }

    /// Closes any existing connection and dials the next reachable endpoint
    /// across configured servers and discovered `INFO.connect_urls`.
    pub async fn reconnect(&mut self) -> Result<(), ClientError> {
        self.reconnect_with_deadline(None).await
    }

    /// Closes any existing connection and dials the next reachable endpoint
    /// before `deadline` (if provided). Also tries peers learned from `INFO`
    /// even if the first server closes during authentication.
    pub async fn reconnect_with_deadline(
        &mut self,
        deadline: Option<Instant>,
    ) -> Result<(), ClientError> {
        if let Some(old) = self.conn.take() {
            old.close().await;
        }
        let mut tried: HashSet<String> = HashSet::new();
        let mut last_err = ClientError::Disconnected("no servers tried".into());
        let mut saw_unavailable: Option<ClientError> = None;

        loop {
            if let Some(dl) = deadline
                && Instant::now() >= dl
            {
                return Err(ClientError::Timeout);
            }

            let next_target = {
                let servers = self
                    .known_servers
                    .lock()
                    .expect("known_servers lock poisoned");
                if servers.is_empty() {
                    return Err(ClientError::Config("no server URLs available".into()));
                }
                let len = servers.len();
                let mut picked = None;
                for offset in 0..len {
                    let idx = (self.next_server_idx + offset) % len;
                    if !tried.contains(&servers[idx]) {
                        picked = Some((idx, servers[idx].clone()));
                        break;
                    }
                }
                picked
            };

            let Some((idx, url)) = next_target else {
                return Err(saw_unavailable.unwrap_or(last_err));
            };
            tried.insert(url.clone());

            if self.config.verbose {
                eprintln!("autobus: connecting to {url}");
            }
            match dial_and_auth(
                &url,
                &self.config,
                Arc::clone(&self.tls_config),
                Arc::clone(&self.known_servers),
                deadline,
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
                Err(err @ ClientError::ServiceUnavailable(_)) => {
                    if self.config.verbose {
                        eprintln!("autobus: connect to {url} failed: {err}");
                    }
                    saw_unavailable = Some(err.clone());
                    last_err = err;
                }
                Err(err) => {
                    if self.config.verbose {
                        eprintln!("autobus: connect to {url} failed: {err}");
                    }
                    last_err = err;
                }
            }
        }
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
            .request_single(
                &subject,
                Bytes::new(),
                Bytes::new(),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<PublishInfoResponse>(&payload)
    }

    /// Creates a join token via `$AB.API.TOKEN.CREATE` (admin permission).
    pub async fn create_token(
        &self,
        req: &TokenCreateRequest,
    ) -> Result<TokenCreateResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("TokenCreateRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.TOKEN.CREATE",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<TokenCreateResponse>(&payload)
    }

    /// Fetches one page of join tokens via `$AB.API.TOKEN.LIST` (admin
    /// permission).
    pub async fn token_list(
        &self,
        req: &TokenListRequest,
    ) -> Result<TokenListResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("TokenListRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.TOKEN.LIST",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<TokenListResponse>(&payload)
    }

    /// Revokes a join token via `$AB.API.TOKEN.REVOKE` (admin permission).
    pub async fn revoke_token(
        &self,
        req: &TokenRevokeRequest,
    ) -> Result<TokenRevokeResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("TokenRevokeRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.TOKEN.REVOKE",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<TokenRevokeResponse>(&payload)
    }

    /// Fetches one page of client keys via `$AB.API.KEY.LIST` (admin
    /// permission).
    pub async fn key_list(&self, req: &KeyListRequest) -> Result<KeyListResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("KeyListRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.KEY.LIST",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<KeyListResponse>(&payload)
    }

    /// Adds or updates a client key's full permission set via `$AB.API.KEY.ADD`
    /// (admin permission).
    pub async fn add_key(&self, req: &KeyAddRequest) -> Result<KeyAddResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("KeyAddRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.KEY.ADD",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<KeyAddResponse>(&payload)
    }

    /// Revokes all permissions from a client key via `$AB.API.KEY.REVOKE`
    /// (admin permission).
    pub async fn revoke_key(
        &self,
        req: &KeyRevokeRequest,
    ) -> Result<KeyRevokeResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("KeyRevokeRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.KEY.REVOKE",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<KeyRevokeResponse>(&payload)
    }

    /// Fetches cluster overview and settings via `$AB.API.INFO` (read permission).
    pub async fn cluster_info(&self) -> Result<ClusterInfoResponse, ClientError> {
        let payload = self
            .request_single(
                "$AB.API.INFO",
                Bytes::new(),
                Bytes::new(),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<ClusterInfoResponse>(&payload)
    }

    /// Fetches one page of cluster nodes via `$AB.API.NODE.LIST` (read permission).
    pub async fn node_list(&self, req: &NodeListRequest) -> Result<NodeListResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("NodeListRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.NODE.LIST",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<NodeListResponse>(&payload)
    }

    /// Updates a node's URL, zone, or weight via `$AB.API.NODE.UPDATE` (admin
    /// permission).
    pub async fn update_node(
        &self,
        req: &NodeUpdateRequest,
    ) -> Result<NodeUpdateResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("NodeUpdateRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.NODE.UPDATE",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<NodeUpdateResponse>(&payload)
    }

    /// Sets a node's roles via `$AB.API.NODE.ROLES` (admin permission).
    pub async fn set_node_roles(
        &self,
        req: &NodeRolesRequest,
    ) -> Result<NodeRolesResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("NodeRolesRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.NODE.ROLES",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<NodeRolesResponse>(&payload)
    }

    /// Promotes one or more nodes into the consensus voter set via
    /// `$AB.API.NODE.PROMOTE` (admin permission).
    pub async fn promote_nodes(
        &self,
        req: &NodePromoteRequest,
    ) -> Result<NodePromoteResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("NodePromoteRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.NODE.PROMOTE",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<NodePromoteResponse>(&payload)
    }

    /// Removes one voter from the consensus voter set via `$AB.API.NODE.DEMOTE`
    /// (admin permission).
    pub async fn demote_node(
        &self,
        req: &NodeDemoteRequest,
    ) -> Result<NodeDemoteResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("NodeDemoteRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.NODE.DEMOTE",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<NodeDemoteResponse>(&payload)
    }

    /// Calls off a recorded pending voter change via
    /// `$AB.API.CLUSTER.CANCEL_VOTERS` (admin permission).
    pub async fn cancel_voters(
        &self,
        req: &ClusterCancelVotersRequest,
    ) -> Result<ClusterCancelVotersResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("ClusterCancelVotersRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.CLUSTER.CANCEL_VOTERS",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<ClusterCancelVotersResponse>(&payload)
    }

    /// Lets non-admin clients back into the cluster after recovery via
    /// `$AB.API.CLUSTER.ADMIT_CLIENTS` (admin permission).
    pub async fn admit_clients(
        &self,
        req: &ClusterAdmitClientsRequest,
    ) -> Result<ClusterAdmitClientsResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("ClusterAdmitClientsRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.CLUSTER.ADMIT_CLIENTS",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<ClusterAdmitClientsResponse>(&payload)
    }

    /// Advances `cluster_version` to the highest version every counting node
    /// can follow via `$AB.API.CLUSTER.UPGRADE_FINALIZE` (admin permission).
    pub async fn upgrade_finalize(
        &self,
        req: &ClusterUpgradeFinalizeRequest,
    ) -> Result<ClusterUpgradeFinalizeResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("ClusterUpgradeFinalizeRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.CLUSTER.UPGRADE_FINALIZE",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<ClusterUpgradeFinalizeResponse>(&payload)
    }

    /// Begins draining a node so it gives up its seats via `$AB.API.NODE.DRAIN`
    /// (admin permission).
    pub async fn drain_node(
        &self,
        req: &NodeDrainRequest,
    ) -> Result<NodeDrainResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("NodeDrainRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.NODE.DRAIN",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<NodeDrainResponse>(&payload)
    }

    /// Returns a draining node to active seat-taking via `$AB.API.NODE.UNDRAIN`
    /// (admin permission).
    pub async fn undrain_node(
        &self,
        req: &NodeUndrainRequest,
    ) -> Result<NodeUndrainResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("NodeUndrainRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.NODE.UNDRAIN",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<NodeUndrainResponse>(&payload)
    }

    /// Shuts a node out of the cluster via `$AB.API.NODE.BLOCK` (admin
    /// permission).
    pub async fn block_node(
        &self,
        req: &NodeBlockRequest,
    ) -> Result<NodeBlockResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("NodeBlockRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.NODE.BLOCK",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<NodeBlockResponse>(&payload)
    }

    /// Lets a blocked node back into the cluster via `$AB.API.NODE.UNBLOCK`
    /// (admin permission).
    pub async fn unblock_node(
        &self,
        req: &NodeUnblockRequest,
    ) -> Result<NodeUnblockResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("NodeUnblockRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.NODE.UNBLOCK",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<NodeUnblockResponse>(&payload)
    }

    /// Permanently removes a node via `$AB.API.NODE.REMOVE` (admin permission).
    pub async fn remove_node(
        &self,
        req: &NodeRemoveRequest,
    ) -> Result<NodeRemoveResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("NodeRemoveRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.NODE.REMOVE",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<NodeRemoveResponse>(&payload)
    }

    /// Updates mutable cluster settings via `$AB.API.CONFIG.SET` (admin
    /// permission).
    pub async fn config_set(
        &self,
        req: &ConfigSetRequest,
    ) -> Result<ConfigSetResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("ConfigSetRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.CONFIG.SET",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<ConfigSetResponse>(&payload)
    }

    /// Fetches one page of shard summaries via `$AB.API.SHARD.LIST` (read permission).
    pub async fn shard_list(
        &self,
        req: &ShardListRequest,
    ) -> Result<ShardListResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("ShardListRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.SHARD.LIST",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<ShardListResponse>(&payload)
    }

    /// Fetches detailed epoch history for one shard via `$AB.API.SHARD.INFO`
    /// (read permission).
    pub async fn shard_info(&self, shard: ShardId) -> Result<ShardInfoResponse, ClientError> {
        let body = serde_json::to_vec(&ShardInfoRequest { shard: shard.0 })
            .expect("ShardInfoRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.SHARD.INFO",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<ShardInfoResponse>(&payload)
    }

    /// Fetches queue statistics for `queue` via `$AB.API.QUEUE.INFO.<queue>`
    /// (read permission) using the client's configured `request_timeout`.
    pub async fn queue_info(
        &self,
        queue: &QueueName,
        req: &QueueInfoRequest,
    ) -> Result<QueueInfoResponse, ClientError> {
        self.queue_info_with_timeout(queue, req, self.config.request_timeout)
            .await
    }

    /// Fetches queue statistics for `queue` via `$AB.API.QUEUE.INFO.<queue>`
    /// (read permission) with an explicit per-request timeout.
    pub async fn queue_info_with_timeout(
        &self,
        queue: &QueueName,
        req: &QueueInfoRequest,
        timeout: Duration,
    ) -> Result<QueueInfoResponse, ClientError> {
        let subject = format!("$AB.API.QUEUE.INFO.{queue}");
        let body = if req.after.is_some() {
            Bytes::from(serde_json::to_vec(req).expect("QueueInfoRequest serialization"))
        } else {
            Bytes::new()
        };
        let payload = self
            .request_single(&subject, Bytes::new(), body, timeout)
            .await?;
        parse_json_or_error::<QueueInfoResponse>(&payload)
    }

    /// Fetches one page of queues via `$AB.API.QUEUE.LIST` (read permission)
    /// using the client's configured `request_timeout`.
    pub async fn queue_list(
        &self,
        req: &QueueListRequest,
    ) -> Result<QueueListResponse, ClientError> {
        self.queue_list_with_timeout(req, self.config.request_timeout)
            .await
    }

    /// Fetches one page of queues via `$AB.API.QUEUE.LIST` (read permission)
    /// with an explicit per-request timeout.
    pub async fn queue_list_with_timeout(
        &self,
        req: &QueueListRequest,
        timeout: Duration,
    ) -> Result<QueueListResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("QueueListRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.QUEUE.LIST",
                Bytes::new(),
                Bytes::from(body),
                timeout,
            )
            .await?;
        parse_json_or_error::<QueueListResponse>(&payload)
    }

    /// Confirms externally that a superseded epoch's sequencer has stopped via
    /// `$AB.API.SHARD.CONFIRM_STOP` (admin permission).
    pub async fn confirm_stop(
        &self,
        req: &ShardConfirmStopRequest,
    ) -> Result<ShardConfirmStopResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("ShardConfirmStopRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.SHARD.CONFIRM_STOP",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<ShardConfirmStopResponse>(&payload)
    }

    /// Reviews (`dry_run: true`) or applies (`dry_run: false`) a forced end or
    /// explicit loss declaration via `$AB.API.SHARD.FORCE_END` (admin permission)
    /// using the client's configured `request_timeout`.
    pub async fn force_end(
        &self,
        req: &ShardForceEndRequest,
    ) -> Result<ShardForceEndResponse, ClientError> {
        self.force_end_with_timeout(req, self.config.request_timeout)
            .await
    }

    /// Reviews (`dry_run: true`) or applies (`dry_run: false`) a forced end or
    /// explicit loss declaration via `$AB.API.SHARD.FORCE_END` (admin permission)
    /// with an explicit per-request timeout.
    pub async fn force_end_with_timeout(
        &self,
        req: &ShardForceEndRequest,
        timeout: Duration,
    ) -> Result<ShardForceEndResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("ShardForceEndRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.SHARD.FORCE_END",
                Bytes::new(),
                Bytes::from(body),
                timeout,
            )
            .await?;
        parse_json_or_error::<ShardForceEndResponse>(&payload)
    }

    /// Generates one paginated page of a node-scoped destroyed-node force-end
    /// dry-run plan via `$AB.API.SHARD.FORCE_END` (admin permission).
    pub async fn force_end_plan(
        &self,
        req: &ShardForceEndPlanRequest,
    ) -> Result<ShardForceEndPlanResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("ShardForceEndPlanRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.SHARD.FORCE_END",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<ShardForceEndPlanResponse>(&payload)
    }

    /// Starts a paced shard rebalance via `$AB.API.SHARD.REBALANCE` (admin
    /// permission).
    pub async fn rebalance_shards(
        &self,
        req: &ShardRebalanceRequest,
    ) -> Result<ShardRebalanceResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("ShardRebalanceRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.SHARD.REBALANCE",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<ShardRebalanceResponse>(&payload)
    }

    /// Abandons an unfenced superseded epoch via `$AB.API.SHARD.ABANDON_EPOCH`
    /// (admin permission).
    pub async fn abandon_epoch(
        &self,
        req: &ShardAbandonEpochRequest,
    ) -> Result<ShardAbandonEpochResponse, ClientError> {
        let body = serde_json::to_vec(req).expect("ShardAbandonEpochRequest serialization");
        let payload = self
            .request_single(
                "$AB.API.SHARD.ABANDON_EPOCH",
                Bytes::new(),
                Bytes::from(body),
                self.config.request_timeout,
            )
            .await?;
        parse_json_or_error::<ShardAbandonEpochResponse>(&payload)
    }

    /// Publishes one record with a reply inbox and awaits the JetStream-shaped
    /// acknowledgement or error envelope using the configured request timeout.
    pub async fn publish(&self, req: &ClientPublish) -> Result<PublishReply, ClientError> {
        self.publish_with_timeout(req, self.config.request_timeout)
            .await
    }

    /// Publishes one record with a reply inbox and awaits the response up to
    /// `timeout`.
    pub async fn publish_with_timeout(
        &self,
        req: &ClientPublish,
        timeout: Duration,
    ) -> Result<PublishReply, ClientError> {
        let headers = encode_publish_headers(
            req.msg_id.as_deref(),
            req.expected_generation,
            req.min_dedup_ms,
            &req.headers,
        );
        let payload = self
            .request_single(req.queue.as_str(), headers, req.payload.clone(), timeout)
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

    /// Flushes prior commands by executing a `PING`/`PONG` round-trip.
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
            Ok(Some(ServerOp::Err(msg))) => Err(ClientError::ServerErr(msg)),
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
        let deadline = Instant::now() + self.config.request_timeout + wait;

        let result = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break Err(ClientError::Timeout);
            }
            match tokio::time::timeout(remaining, rx.recv()).await {
                Ok(Some(ServerOp::Err(msg))) => break Err(ClientError::ServerErr(msg)),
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
        timeout: Duration,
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

        match tokio::time::timeout(timeout, rx.recv()).await {
            Ok(Some(ServerOp::Msg { payload, .. })) => Ok(payload),
            Ok(Some(ServerOp::Hmsg { payload, .. })) => Ok(payload),
            Ok(Some(ServerOp::Err(msg))) => Err(ClientError::ServerErr(msg)),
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

pub(crate) fn build_tls_config(
    ca_pem: Option<&[u8]>,
) -> Result<Arc<rustls::ClientConfig>, ClientError> {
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

fn step_timeout(default: Duration, deadline: Option<Instant>) -> Result<Duration, ClientError> {
    let Some(dl) = deadline else {
        return Ok(default);
    };
    let rem = dl.saturating_duration_since(Instant::now());
    if rem.is_zero() {
        return Err(ClientError::Timeout);
    }
    Ok(default.min(rem))
}

fn parse_ws_host_port(url: &str) -> Result<(&'static str, String, u16), ClientError> {
    let (scheme, default_port) = if url.starts_with("wss://") {
        ("wss", 443)
    } else if url.starts_with("ws://") {
        ("ws", 80)
    } else {
        return Err(ClientError::Config(format!(
            "server URL must start with ws:// or wss://: {url}"
        )));
    };

    let uri: Uri = url
        .parse()
        .map_err(|e| ClientError::Config(format!("invalid server URL {url}: {e}")))?;

    let authority = uri
        .authority()
        .ok_or_else(|| ClientError::Config(format!("server URL missing host: {url}")))?;
    let raw_host = authority.host();
    if raw_host.is_empty() {
        return Err(ClientError::Config(format!(
            "server URL missing host: {url}"
        )));
    }

    // Inspect the host+optional-port slice after any userinfo (`@`) so
    // malformed or out-of-range ports (which `http::Uri::port_u16` collapses
    // to `None`) are rejected instead of falling back to the default port.
    let host_port = authority
        .as_str()
        .rsplit_once('@')
        .map_or(authority.as_str(), |(_, rest)| rest);
    let after_host = host_port
        .strip_prefix(raw_host)
        .ok_or_else(|| ClientError::Config(format!("invalid server URL authority: {url}")))?;

    let port = if after_host.is_empty() {
        default_port
    } else if let Some(port_str) = after_host.strip_prefix(':') {
        if port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
            return Err(ClientError::Config(format!(
                "invalid port in server URL: {url}"
            )));
        }
        let port = port_str
            .parse::<u16>()
            .map_err(|_| ClientError::Config(format!("invalid port in server URL: {url}")))?;
        if port == 0 {
            return Err(ClientError::Config(format!(
                "invalid port 0 in server URL: {url}"
            )));
        }
        port
    } else {
        return Err(ClientError::Config(format!(
            "invalid server URL authority: {url}"
        )));
    };

    let host = if let Some(ipv6) = raw_host.strip_prefix('[').and_then(|s| s.strip_suffix(']')) {
        ipv6
    } else {
        raw_host
    };
    if host.is_empty() || host.contains(['[', ']']) {
        return Err(ClientError::Config(format!(
            "server URL missing host: {url}"
        )));
    }

    Ok((scheme, host.to_owned(), port))
}

fn map_ws_error(e: tokio_tungstenite::tungstenite::Error) -> ClientError {
    match e {
        tokio_tungstenite::tungstenite::Error::Http(resp)
            if resp.status()
                == tokio_tungstenite::tungstenite::http::StatusCode::SERVICE_UNAVAILABLE =>
        {
            ClientError::ServiceUnavailable(format!("HTTP error: {}", resp.status()))
        }
        tokio_tungstenite::tungstenite::Error::Http(resp)
            if matches!(
                resp.status(),
                tokio_tungstenite::tungstenite::http::StatusCode::UNAUTHORIZED
                    | tokio_tungstenite::tungstenite::http::StatusCode::FORBIDDEN
            ) =>
        {
            ClientError::Auth(format!("HTTP error: {}", resp.status()))
        }
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            ClientError::Protocol(format!("HTTP error: {}", resp.status()))
        }
        other => ClientError::Disconnected(other.to_string()),
    }
}

async fn dial_and_auth(
    url: &str,
    config: &ClientConfig,
    tls_config: Arc<rustls::ClientConfig>,
    known_servers: Arc<Mutex<Vec<String>>>,
    deadline: Option<Instant>,
) -> Result<ActiveConnection, ClientError> {
    let (scheme, host, port) = parse_ws_host_port(url)?;

    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(CLIENT_MAX_WS_BYTES);
    ws_cfg.max_frame_size = Some(CLIENT_MAX_WS_BYTES);

    if let Some(ref dialer) = config.dialer {
        let dial_budget = step_timeout(config.request_timeout, deadline)?;
        let stream = tokio::time::timeout(dial_budget, dialer.connect(&host, port))
            .await
            .map_err(|_| ClientError::Timeout)?
            .map_err(|e| ClientError::Disconnected(e.to_string()))?;

        let hs_budget = step_timeout(config.request_timeout, deadline)?;
        let (ws, _) = tokio::time::timeout(
            hs_budget,
            client_async_tls_with_config(
                url,
                stream,
                Some(ws_cfg),
                Some(Connector::Rustls(tls_config)),
            ),
        )
        .await
        .map_err(|_| ClientError::Timeout)?
        .map_err(map_ws_error)?;

        complete_ws_auth(
            ws,
            scheme,
            config,
            known_servers,
            deadline,
            #[cfg(test)]
            false,
        )
        .await
    } else {
        let dial_budget = step_timeout(config.request_timeout, deadline)?;
        let (ws, _) = tokio::time::timeout(
            dial_budget,
            connect_async_tls_with_config(
                url,
                Some(ws_cfg),
                // Disable Nagle's algorithm (TCP_NODELAY) so small back-to-back
                // frames (such as UNSUB followed by the next SUB+PUB, or pipelined
                // publishes) do not stall waiting for delayed ACKs (up to 40 ms on
                // Linux).
                true,
                Some(Connector::Rustls(tls_config)),
            ),
        )
        .await
        .map_err(|_| ClientError::Timeout)?
        .map_err(map_ws_error)?;

        #[cfg(test)]
        let tcp_nodelay = stream_nodelay(ws.get_ref()).unwrap_or(false);

        complete_ws_auth(
            ws,
            scheme,
            config,
            known_servers,
            deadline,
            #[cfg(test)]
            tcp_nodelay,
        )
        .await
    }
}

async fn complete_ws_auth<S>(
    ws: WebSocketStream<S>,
    scheme: &str,
    config: &ClientConfig,
    known_servers: Arc<Mutex<Vec<String>>>,
    deadline: Option<Instant>,
    #[cfg(test)] tcp_nodelay: bool,
) -> Result<ActiveConnection, ClientError>
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (mut ws_tx, mut ws_rx) = ws.split();
    let mut parser = ServerParser::new(DEFAULT_CONTROL_LINE_LIMIT, 8 * 1024 * 1024);

    // Wait for initial INFO.
    let info_budget = step_timeout(config.request_timeout, deadline)?;
    let info = tokio::time::timeout(info_budget, async {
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

    // Merge host:port connect_urls strictly under the configured scheme so a
    // node closing during authentication still lets the client fail over.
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
    let auth_budget = step_timeout(config.request_timeout, deadline)?;
    tokio::time::timeout(auth_budget, async {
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
                        return Err(ClientError::ServerErr(msg));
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

    let max_coalesce = (info.max_payload as usize).clamp(1, CLIENT_WRITE_COALESCE_BYTES);
    let io_task = tokio::spawn(async move {
        let mut fatal_err: Option<String> = None;
        let mut pending_out: Option<Bytes> = None;
        loop {
            tokio::select! {
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() {
                        let _ = ws_tx.send(Message::Close(None)).await;
                        let _ = ws_tx.close().await;
                        break;
                    }
                }
                Some(first) = next_outbound(&mut pending_out, &mut out_rx) => {
                    let wire = coalesce_outbound(first, &mut pending_out, &mut out_rx, max_coalesce);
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
                                    Err(err) => {
                                        fatal_err = Some(err.to_string());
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
                                            fatal_err = Some(msg);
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
        // Deliver any fatal -ERR text to pending waiters before dropping them
        // so clients distinguish protocol rejections from transport loss.
        if let Ok(mut map) = io_pending.lock() {
            if let Some(err_text) = fatal_err {
                for (_, tx) in map.drain() {
                    let _ = tx.send(ServerOp::Err(err_text.clone()));
                }
            } else {
                map.clear();
            }
        }
    });

    Ok(ActiveConnection {
        out_tx,
        pending,
        mux_prefix,
        cluster_id: info.cluster.unwrap_or_default(),
        max_payload: info.max_payload,
        #[cfg(test)]
        tcp_nodelay,
        next_id: AtomicU64::new(1),
        shutdown_tx,
        io_task,
    })
}

async fn next_outbound(
    pending: &mut Option<Bytes>,
    rx: &mut mpsc::UnboundedReceiver<Bytes>,
) -> Option<Bytes> {
    if let Some(bytes) = pending.take() {
        return Some(bytes);
    }
    rx.recv().await
}

fn coalesce_outbound(
    first: Bytes,
    pending: &mut Option<Bytes>,
    rx: &mut mpsc::UnboundedReceiver<Bytes>,
    max_bytes: usize,
) -> Bytes {
    if first.len() >= max_bytes {
        return first;
    }
    let mut total = first.len();
    let mut buf: Option<BytesMut> = None;
    while let Ok(next) = rx.try_recv() {
        if total.saturating_add(next.len()) > max_bytes {
            *pending = Some(next);
            break;
        }
        let b = buf.get_or_insert_with(|| {
            let mut b = BytesMut::with_capacity((total + next.len()).min(max_bytes));
            b.extend_from_slice(&first);
            b
        });
        b.extend_from_slice(&next);
        total += next.len();
    }
    buf.map_or(first, BytesMut::freeze)
}

#[cfg(test)]
fn stream_nodelay(stream: &MaybeTlsStream<TcpStream>) -> std::io::Result<bool> {
    match stream {
        MaybeTlsStream::Plain(tcp) => tcp.nodelay(),
        MaybeTlsStream::Rustls(tls) => tls.get_ref().0.nodelay(),
        _ => Err(std::io::Error::new(
            std::io::ErrorKind::Unsupported,
            "unsupported WebSocket transport variant",
        )),
    }
}

#[cfg(test)]
impl Client {
    pub(crate) fn tcp_nodelay(&self) -> Option<bool> {
        self.conn.as_ref().map(|c| c.tcp_nodelay)
    }
}

/// Validates a `connect_urls` entry as bare `host:port` (or `[ipv6]:port`)
/// without any scheme, path, query, fragment or userinfo.
pub(crate) fn is_valid_host_port(addr: &str) -> bool {
    if addr.is_empty()
        || addr.contains("://")
        || addr.bytes().any(|b| !b.is_ascii_graphic())
        || addr.contains(['/', '?', '#', '@'])
    {
        return false;
    }
    let (host, port_str) = if let Some(rest) = addr.strip_prefix('[') {
        let Some((ipv6, after)) = rest.split_once("]:") else {
            return false;
        };
        if ipv6.is_empty() || ipv6.contains(['[', ']']) {
            return false;
        }
        (ipv6, after)
    } else {
        let Some((h, p)) = addr.rsplit_once(':') else {
            return false;
        };
        if h.is_empty() || h.contains(':') {
            return false;
        }
        (h, p)
    };
    if host.is_empty() || port_str.is_empty() || !port_str.bytes().all(|b| b.is_ascii_digit()) {
        return false;
    }
    matches!(port_str.parse::<u16>(), Ok(p) if p > 0)
}

fn merge_connect_urls(known: &Arc<Mutex<Vec<String>>>, scheme: &str, advertised: &[String]) {
    let mut list = known.lock().expect("known_servers lock poisoned");
    for addr in advertised {
        if list.len() >= MAX_KNOWN_SERVERS {
            break;
        }
        if !is_valid_host_port(addr) {
            continue;
        }
        let normalized = format!("{scheme}://{addr}");
        if !list.contains(&normalized) {
            list.push(normalized);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connect_urls_accepts_only_host_port_preserves_scheme_and_caps_list() {
        let known = Arc::new(Mutex::new(vec!["wss://seed.example.com:443".into()]));
        let advertised = vec![
            "ws://10.0.0.5:7422".into(),
            "wss://evil.example.com:443".into(),
            "n2.example.com:443/path".into(),
            "user@n2.example.com:443".into(),
            "n2.example.com:0".into(),
            "n2.example.com".into(),
            "n2.example.com:443".into(),
            "[::1]:7422".into(),
            "127.0.0.1:7422".into(),
        ];
        merge_connect_urls(&known, "wss", &advertised);
        let list = known.lock().expect("lock").clone();
        assert_eq!(
            list,
            vec![
                "wss://seed.example.com:443",
                "wss://n2.example.com:443",
                "wss://[::1]:7422",
                "wss://127.0.0.1:7422",
            ]
        );

        let flood: Vec<String> = (1..200).map(|i| format!("10.0.0.1:{}", 1000 + i)).collect();
        merge_connect_urls(&known, "wss", &flood);
        assert_eq!(known.lock().expect("lock").len(), MAX_KNOWN_SERVERS);
    }

    #[tokio::test]
    async fn client_connect_disables_nagle_on_socket() {
        use crate::proto::{ClientOp, ClientParser, WireServerInfo, encode_info};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("local_addr");
        let server_task = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.expect("accept");
            let mut ws = tokio_tungstenite::accept_async(tcp)
                .await
                .expect("ws accept");
            let info = WireServerInfo {
                server_id: "nodelay-test".into(),
                server_name: "nodelay-test".into(),
                version: "0.1.0".into(),
                proto: 1,
                max_payload: 1024 * 1024,
                headers: true,
                auth_required: true,
                nonce: Some("nonce123".into()),
                connect_urls: Vec::new(),
                cluster: Some("00".repeat(16)),
            };
            ws.send(Message::Binary(encode_info(&info)))
                .await
                .expect("send info");
            let mut parser = ClientParser::new(64 * 1024, 1024 * 1024);
            while let Some(Ok(frame)) = ws.next().await {
                if let Message::Binary(data) = frame {
                    parser.feed(&data);
                    while let Some(op) = parser.next_op().expect("parse") {
                        if matches!(op, ClientOp::Ping) {
                            let _ = ws.send(Message::Binary(encode_pong())).await;
                        }
                    }
                }
            }
        });

        let seed = NKeySeed::generate_user();
        let client = Client::connect(ClientConfig {
            servers: vec![format!("ws://{addr}")],
            seed,
            ca_pem: None,
            request_timeout: Duration::from_secs(5),
            verbose: false,
            dialer: None,
        })
        .await
        .expect("client connect");

        assert_eq!(
            client.tcp_nodelay(),
            Some(true),
            "client TCP socket must enable TCP_NODELAY"
        );
        client.close().await;
        let _ = server_task.await;
    }

    #[test]
    fn parse_ws_host_port_handles_valid_and_invalid_urls() {
        assert_eq!(
            parse_ws_host_port("ws://example.com").expect("ws default"),
            ("ws", "example.com".to_owned(), 80)
        );
        assert_eq!(
            parse_ws_host_port("wss://example.com").expect("wss default"),
            ("wss", "example.com".to_owned(), 443)
        );
        assert_eq!(
            parse_ws_host_port("ws://example.com:7422/nats").expect("ws explicit"),
            ("ws", "example.com".to_owned(), 7422)
        );
        assert_eq!(
            parse_ws_host_port("wss://example.com:8443").expect("wss explicit"),
            ("wss", "example.com".to_owned(), 8443)
        );
        assert_eq!(
            parse_ws_host_port("ws://127.0.0.1:4222").expect("ipv4"),
            ("ws", "127.0.0.1".to_owned(), 4222)
        );
        assert_eq!(
            parse_ws_host_port("ws://[::1]:7422").expect("ipv6 explicit"),
            ("ws", "::1".to_owned(), 7422)
        );
        assert_eq!(
            parse_ws_host_port("wss://[::1]").expect("ipv6 default"),
            ("wss", "::1".to_owned(), 443)
        );
        assert_eq!(
            parse_ws_host_port("wss://[2001:db8::1]:9443/ws").expect("ipv6 full"),
            ("wss", "2001:db8::1".to_owned(), 9443)
        );

        for invalid in [
            "http://example.com",
            "https://example.com",
            "example.com:7422",
            "ws://",
            "wss://",
            "ws:///path",
            "ws://:7422",
            "ws://[]:7422",
            "ws://example.com:0",
            "ws://example.com:70000",
            "ws://example.com:abc",
            "ws://example.com:",
            "ws://[::1]:",
            "ws://[::1]:99999",
        ] {
            let err = parse_ws_host_port(invalid)
                .expect_err(&format!("expected ClientError::Config for {invalid}"));
            assert!(
                matches!(err, ClientError::Config(_)),
                "expected Config error for {invalid}, got {err:?}"
            );
        }
    }

    #[tokio::test]
    async fn custom_stream_dialer_connect_publish_read_flush_and_reconnect() {
        use autobus_core::id::{Epoch, GenerationId, Offset};
        use autobus_core::position::Position;
        use autobus_core::record::{Record, RecordFields};

        use crate::batch::VerifiedItem;
        use crate::headers::{encode_eob_headers, encode_record_headers};
        use crate::proto::{
            ClientOp, ClientParser, WireServerInfo, encode_hmsg, encode_info, encode_msg,
        };

        #[derive(Debug)]
        struct DuplexDialer {
            accept_tx: mpsc::UnboundedSender<tokio::io::DuplexStream>,
            calls: Arc<Mutex<Vec<(String, u16)>>>,
        }

        impl StreamDialer for DuplexDialer {
            fn connect<'a>(&'a self, host: &'a str, port: u16) -> DialFuture<'a> {
                let host = host.to_owned();
                let accept_tx = self.accept_tx.clone();
                let calls = Arc::clone(&self.calls);
                Box::pin(async move {
                    calls.lock().expect("calls lock").push((host, port));
                    let (client_end, server_end) = tokio::io::duplex(64 * 1024);
                    accept_tx.send(server_end).map_err(|_| {
                        std::io::Error::new(
                            std::io::ErrorKind::ConnectionRefused,
                            "mock server closed",
                        )
                    })?;
                    Ok(Box::new(client_end) as Box<dyn AsyncStream>)
                })
            }
        }

        let (accept_tx, mut accept_rx) = mpsc::unbounded_channel::<tokio::io::DuplexStream>();
        let calls = Arc::new(Mutex::new(Vec::new()));
        let published: Arc<Mutex<Vec<Record>>> = Arc::new(Mutex::new(Vec::new()));
        let published_srv = Arc::clone(&published);
        let gen_id = GenerationId([0x11; 16]);
        let next_offset = Arc::new(AtomicU64::new(1));
        let next_offset_srv = Arc::clone(&next_offset);

        let server_task = tokio::spawn(async move {
            let mut conns = Vec::new();
            while let Some(stream) = accept_rx.recv().await {
                let published = Arc::clone(&published_srv);
                let next_offset = Arc::clone(&next_offset_srv);
                conns.push(tokio::spawn(async move {
                    let mut ws = tokio_tungstenite::accept_async(stream)
                        .await
                        .expect("ws accept");
                    let info = WireServerInfo {
                        server_id: "dialer-test".into(),
                        server_name: "dialer-test".into(),
                        version: "0.2.0".into(),
                        proto: 1,
                        max_payload: 1024 * 1024,
                        headers: true,
                        auth_required: true,
                        nonce: Some("dialer-nonce".into()),
                        connect_urls: Vec::new(),
                        cluster: Some("22".repeat(16)),
                    };
                    ws.send(Message::Binary(encode_info(&info)))
                        .await
                        .expect("send info");

                    let mut parser = ClientParser::new(64 * 1024, 1024 * 1024);
                    let mut mux_sid = "1".to_owned();
                    let mut read_sids: HashMap<String, String> = HashMap::new();

                    while let Some(Ok(frame)) = ws.next().await {
                        match frame {
                            Message::Binary(data) => {
                                parser.feed(&data);
                                while let Some(op) = parser.next_op().expect("parse") {
                                    match op {
                                        ClientOp::Connect(_) | ClientOp::Unsub { .. } => {}
                                        ClientOp::Sub { subject, sid, .. } => {
                                            if subject.ends_with(".*") {
                                                mux_sid = sid;
                                            } else {
                                                read_sids.insert(subject, sid);
                                            }
                                        }
                                        ClientOp::Ping => {
                                            if ws
                                                .send(Message::Binary(encode_pong()))
                                                .await
                                                .is_err()
                                            {
                                                return;
                                            }
                                        }
                                        ClientOp::Pong => {}
                                        ClientOp::Pub {
                                            subject,
                                            reply,
                                            payload,
                                        }
                                        | ClientOp::Hpub {
                                            subject,
                                            reply,
                                            payload,
                                            ..
                                        } => {
                                            let Some(reply_to) = reply else {
                                                continue;
                                            };
                                            if let Some(qname) =
                                                subject.strip_prefix("$AB.API.READ.")
                                            {
                                                let sid = read_sids
                                                    .get(&reply_to)
                                                    .cloned()
                                                    .unwrap_or_else(|| "r1".to_owned());
                                                let recs: Vec<Record> = published
                                                    .lock()
                                                    .expect("pub lock")
                                                    .iter()
                                                    .filter(|r| r.queue().as_str() == qname)
                                                    .cloned()
                                                    .collect();
                                                let mut wire = Vec::new();
                                                let mut last_cursor = Cursor::At {
                                                    generation: gen_id,
                                                    epoch: Epoch::FIRST,
                                                    offset: Offset::ZERO,
                                                };
                                                for rec in &recs {
                                                    let hdrs = encode_record_headers(rec);
                                                    wire.extend_from_slice(&encode_hmsg(
                                                        &reply_to,
                                                        &sid,
                                                        None,
                                                        &hdrs,
                                                        rec.payload(),
                                                    ));
                                                    last_cursor = rec.position().cursor();
                                                }
                                                let eob =
                                                    encode_eob_headers(last_cursor, recs.len());
                                                wire.extend_from_slice(&encode_hmsg(
                                                    &reply_to,
                                                    &sid,
                                                    None,
                                                    &eob,
                                                    &[],
                                                ));
                                                if ws
                                                    .send(Message::Binary(Bytes::from(wire)))
                                                    .await
                                                    .is_err()
                                                {
                                                    return;
                                                }
                                            } else {
                                                let off =
                                                    next_offset.fetch_add(1, Ordering::Relaxed);
                                                let pos = Position::new(
                                                    gen_id,
                                                    Epoch::FIRST,
                                                    Offset::new(off).expect("offset"),
                                                )
                                                .expect("pos");
                                                let q = QueueName::new(&subject).expect("queue");
                                                let rec = Record::new(RecordFields {
                                                    position: pos,
                                                    queue: q,
                                                    timestamp_ms: 1_700_000_000_000 + off,
                                                    msg_id: None,
                                                    headers: Bytes::new(),
                                                    payload,
                                                });
                                                published.lock().expect("pub lock").push(rec);
                                                let ack = PublishReply {
                                                    stream: format!("shard-0-{gen_id}"),
                                                    seq: pos.seq(),
                                                    cursor: pos.cursor().to_string(),
                                                    duplicate: false,
                                                };
                                                let body =
                                                    serde_json::to_vec(&ack).expect("json ack");
                                                let msg =
                                                    encode_msg(&reply_to, &mux_sid, None, &body);
                                                if ws.send(Message::Binary(msg)).await.is_err() {
                                                    return;
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                            Message::Close(_) => return,
                            _ => {}
                        }
                    }
                }));
            }
            for task in conns {
                let _ = task.await;
            }
        });

        let dialer = Arc::new(DuplexDialer {
            accept_tx,
            calls: Arc::clone(&calls),
        });
        let seed = NKeySeed::generate_user();
        let cfg = ClientConfig {
            servers: vec!["ws://wg-peer.internal:7422".into()],
            seed,
            ca_pem: None,
            request_timeout: Duration::from_secs(5),
            verbose: false,
            dialer: None,
        }
        .with_dialer(dialer);

        let mut client = Client::connect(cfg).await.expect("connect via dialer");
        assert_eq!(
            calls.lock().expect("calls lock").as_slice(),
            &[("wg-peer.internal".to_owned(), 7422)]
        );
        assert_eq!(client.cluster_id(), Some("22".repeat(16).as_str()));

        client.flush().await.expect("flush");

        let queue = QueueName::new("orders").expect("queue");
        let ack = client
            .publish(&ClientPublish {
                queue: queue.clone(),
                msg_id: None,
                expected_generation: None,
                min_dedup_ms: None,
                headers: Vec::new(),
                payload: Bytes::from_static(b"hello-via-dialer"),
            })
            .await
            .expect("publish via dialer");
        assert_eq!(
            ack.seq,
            Position::new(gen_id, Epoch::FIRST, Offset::new(1).unwrap())
                .unwrap()
                .seq()
        );

        let batch = client
            .read_batch(
                &queue,
                &ReadRequestPayload {
                    after: None,
                    start_time: None,
                    tail: None,
                    batch: Some(10),
                    max_bytes: Some(1024 * 1024),
                    wait_ms: Some(0),
                },
                None,
                10,
                1024 * 1024,
            )
            .await
            .expect("read_batch via dialer");
        assert_eq!(batch.items.len(), 1);
        match &batch.items[0] {
            VerifiedItem::Record(rec) => {
                assert_eq!(rec.payload.as_ref(), b"hello-via-dialer");
            }
            other => panic!("expected VerifiedItem::Record, got {other:?}"),
        }

        // Reconnect must also route through the custom dialer.
        client.reconnect().await.expect("reconnect via dialer");
        assert_eq!(
            calls.lock().expect("calls lock").as_slice(),
            &[
                ("wg-peer.internal".to_owned(), 7422),
                ("wg-peer.internal".to_owned(), 7422),
            ]
        );
        client.flush().await.expect("flush after reconnect");
        let ack2 = client
            .publish(&ClientPublish {
                queue,
                msg_id: None,
                expected_generation: None,
                min_dedup_ms: None,
                headers: Vec::new(),
                payload: Bytes::from_static(b"after-reconnect"),
            })
            .await
            .expect("publish after reconnect");
        assert_eq!(
            ack2.seq,
            Position::new(gen_id, Epoch::FIRST, Offset::new(2).unwrap())
                .unwrap()
                .seq()
        );

        client.close().await;
        let _ = server_task.await;
    }

    #[tokio::test]
    async fn custom_stream_dialer_error_and_timeout() {
        #[derive(Debug)]
        struct FailingDialer;

        impl StreamDialer for FailingDialer {
            fn connect<'a>(&'a self, _host: &'a str, _port: u16) -> DialFuture<'a> {
                Box::pin(async {
                    Err(std::io::Error::new(
                        std::io::ErrorKind::ConnectionRefused,
                        "tunnel refused",
                    ))
                })
            }
        }

        #[derive(Debug)]
        struct HangingDialer;

        impl StreamDialer for HangingDialer {
            fn connect<'a>(&'a self, _host: &'a str, _port: u16) -> DialFuture<'a> {
                Box::pin(std::future::pending())
            }
        }

        let seed = NKeySeed::generate_user();
        let err = Client::connect(
            ClientConfig {
                servers: vec!["ws://tunnel.invalid:7422".into()],
                seed: seed.clone(),
                ca_pem: None,
                request_timeout: Duration::from_secs(2),
                verbose: false,
                dialer: None,
            }
            .with_dialer(Arc::new(FailingDialer)),
        )
        .await
        .err()
        .expect("failing dialer must return error");
        assert!(
            matches!(err, ClientError::Disconnected(ref msg) if msg.contains("tunnel refused")),
            "expected Disconnected(tunnel refused), got {err:?}"
        );

        let err = Client::connect(
            ClientConfig {
                servers: vec!["ws://tunnel.invalid:7422".into()],
                seed,
                ca_pem: None,
                request_timeout: Duration::from_millis(50),
                verbose: false,
                dialer: None,
            }
            .with_dialer(Arc::new(HangingDialer)),
        )
        .await
        .err()
        .expect("hanging dialer must time out");
        assert!(
            matches!(err, ClientError::Timeout),
            "expected Timeout, got {err:?}"
        );
    }

    #[test]
    fn coalesce_outbound_merges_ready_frames_up_to_limit() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        tx.send(Bytes::from_static(b"UNSUB r1\r\n")).expect("send");
        tx.send(Bytes::from_static(b"SUB _INBOX.a r2\r\n"))
            .expect("send");
        tx.send(Bytes::from_static(b"PUB q _INBOX.a 2\r\nhi\r\n"))
            .expect("send");

        let mut pending = None;
        let first = rx.try_recv().expect("first");
        let combined = coalesce_outbound(first, &mut pending, &mut rx, 32);
        assert_eq!(&combined[..], b"UNSUB r1\r\nSUB _INBOX.a r2\r\n");
        assert_eq!(pending.as_deref(), Some(&b"PUB q _INBOX.a 2\r\nhi\r\n"[..]));
    }
}
