//! Sans-IO NATS client protocol parser and encoder.
//!
//! Operates on arbitrary byte chunks so split or coalesced WebSocket frames
//! are parsed identically without sockets.

use std::fmt;
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use serde::{Deserialize, Serialize};

/// Edge resource and protocol limits enforced per client connection.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EdgeLimits {
    /// Maximum length of a single NATS control line, excluding `\r\n`.
    pub max_control_line: usize,
    /// Maximum size of a client `HPUB` header block, in bytes.
    pub max_header_bytes: usize,
    /// Maximum number of headers in a client `HPUB`.
    pub max_headers: usize,
    /// Maximum active reply subscriptions per connection.
    pub max_subs_per_conn: usize,
    /// Maximum concurrent in-flight requests per connection.
    pub max_inflight_msgs_per_conn: usize,
    /// Maximum total bytes of in-flight requests per connection.
    pub max_inflight_bytes_per_conn: usize,
    /// Maximum queued outbound bytes per connection before closing as a slow
    /// consumer.
    pub max_outbound_bytes_per_conn: usize,
    /// Maximum concurrent TCP/WebSocket connections accepted by the listener.
    pub max_connections: usize,
    /// Maximum time allowed for an HTTP/1.1 peer to finish sending request
    /// headers.
    pub http_header_timeout: Duration,
    /// Time allowed for a client to send `CONNECT` after `INFO`.
    pub auth_timeout: Duration,
    /// Deadline for writing a single WebSocket frame to a peer before treating
    /// it as stalled.
    pub write_timeout: Duration,
    /// Grace window for in-flight no-reply publishes to finish on connection
    /// teardown.
    pub noreply_drain_timeout: Duration,
    /// Maximum time [`crate::Server::run`] waits for active tasks after
    /// shutdown is requested before aborting stragglers.
    pub shutdown_timeout: Duration,
    /// Interval between server keepalive `PING`s.
    pub ping_interval: Duration,
    /// Unanswered `PING`s before closing as a stale connection.
    pub max_pings_out: usize,
    /// Default item count when `$AB.API.READ` omits `batch`.
    pub default_read_batch: u32,
    /// Maximum item count allowed on `$AB.API.READ`.
    pub max_read_batch: u32,
    /// Minimum default byte limit when `$AB.API.READ` omits `max_bytes`.
    /// Raised automatically by [`Self::effective_default_read_bytes`] when
    /// needed so one maximum accepted record (payload, headers, and delivery
    /// overhead) always fits.
    pub default_read_bytes: u64,
    /// Minimum upper byte limit allowed on `$AB.API.READ`. Raised automatically
    /// by [`Self::effective_max_read_bytes`] if a single maximum accepted
    /// record exceeds it.
    pub max_read_bytes: u64,
    /// Maximum follow wait allowed on `$AB.API.READ`, in milliseconds.
    pub max_read_wait_ms: u64,
}

impl EdgeLimits {
    /// Minimum byte budget guaranteed to fit any single record accepted by a
    /// server running with `max_payload` and these edge limits, including the
    /// longest queue name, longest message ID, maximum header bytes (plus
    /// canonical `: ` normalization per header), and NATS delivery overhead.
    pub fn min_single_record_read_bytes(&self, max_payload: u32) -> u64 {
        let max_body = (max_payload as usize)
            .saturating_add(self.max_header_bytes)
            .saturating_add(self.max_headers);
        (autobus_core::record::Record::max_encoded_len(max_body) as u64)
            .saturating_add(crate::headers::MAX_RECORD_DELIVERY_OVERHEAD)
    }

    /// Effective default `max_bytes` when `$AB.API.READ` omits `max_bytes` on a
    /// server advertising `max_payload`.
    pub fn effective_default_read_bytes(&self, max_payload: u32) -> u64 {
        self.default_read_bytes
            .max(self.min_single_record_read_bytes(max_payload))
    }

    /// Effective maximum `max_bytes` allowed on `$AB.API.READ` on a server
    /// advertising `max_payload`.
    pub fn effective_max_read_bytes(&self, max_payload: u32) -> u64 {
        self.max_read_bytes
            .max(self.min_single_record_read_bytes(max_payload))
    }
}

impl Default for EdgeLimits {
    fn default() -> Self {
        Self {
            max_control_line: 4 * 1024,
            max_header_bytes: 16 * 1024,
            max_headers: 64,
            max_subs_per_conn: 64,
            max_inflight_msgs_per_conn: 256,
            max_inflight_bytes_per_conn: 16 * 1024 * 1024,
            max_outbound_bytes_per_conn: 16 * 1024 * 1024,
            max_connections: 1024,
            http_header_timeout: Duration::from_secs(10),
            auth_timeout: Duration::from_secs(5),
            write_timeout: Duration::from_secs(5),
            noreply_drain_timeout: Duration::from_secs(2),
            shutdown_timeout: Duration::from_secs(1),
            ping_interval: Duration::from_secs(30),
            max_pings_out: 2,
            default_read_batch: 100,
            max_read_batch: 1_000,
            default_read_bytes: 1024 * 1024,
            max_read_bytes: 4 * 1024 * 1024,
            max_read_wait_ms: 30_000,
        }
    }
}

/// Wire JSON carried by NATS `INFO`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct WireServerInfo {
    /// Stable node identifier.
    pub server_id: String,
    /// Human-readable node name.
    pub server_name: String,
    /// Binary version.
    pub version: String,
    /// Protocol revision (`1`).
    pub proto: u8,
    /// Maximum client payload in bytes (headers plus payload for `HPUB`).
    pub max_payload: u32,
    /// Whether NATS headers are supported (`true`).
    pub headers: bool,
    /// Whether client authentication is required (`true`).
    #[serde(default)]
    pub auth_required: bool,
    /// Fresh per-connection nonce to sign with the client's NKey.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nonce: Option<String>,
    /// Reachable client addresses as `host:port`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub connect_urls: Vec<String>,
    /// Logical cluster identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster: Option<String>,
}

/// Wire JSON carried by NATS `CONNECT`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
pub struct ConnectInfo {
    /// Whether the server sends `+OK` for accepted protocol commands.
    #[serde(default)]
    pub verbose: bool,
    /// Whether the client requests strict validation.
    #[serde(default)]
    pub pedantic: bool,
    /// Encoded NATS user public key (`U...`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nkey: Option<String>,
    /// Unpadded URL-safe base64 Ed25519 signature of `INFO.nonce`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sig: Option<String>,
    /// Whether the client supports headers.
    #[serde(default)]
    pub headers: bool,
    /// Optional client name.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Optional client language.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lang: Option<String>,
    /// Optional client version.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// Client protocol revision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protocol: Option<u8>,
    /// Whether the client expects echo.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub echo: Option<bool>,
    /// Whether the client accepts no-responders status.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub no_responders: Option<bool>,
}

/// One NATS operation sent by a client to the server.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ClientOp {
    /// Client handshake and credentials.
    Connect(ConnectInfo),
    /// Keepalive ping.
    Ping,
    /// Keepalive pong.
    Pong,
    /// Publish without headers.
    Pub {
        /// Target subject.
        subject: String,
        /// Optional reply inbox.
        reply: Option<String>,
        /// Payload bytes.
        payload: Bytes,
    },
    /// Publish with NATS headers.
    Hpub {
        /// Target subject.
        subject: String,
        /// Optional reply inbox.
        reply: Option<String>,
        /// Raw NATS header block (`NATS/1.0\r\n...\r\n`).
        headers: Bytes,
        /// Payload bytes.
        payload: Bytes,
    },
    /// Subscribe to a reply inbox.
    Sub {
        /// Subscription subject pattern.
        subject: String,
        /// Optional queue group (rejected by the edge).
        queue: Option<String>,
        /// Client-chosen subscription ID.
        sid: String,
    },
    /// Cancel a subscription immediately or after `max_msgs` deliveries.
    Unsub {
        /// Subscription ID.
        sid: String,
        /// Optional auto-unsubscribe delivery count.
        max_msgs: Option<u64>,
    },
}

/// One NATS operation sent by the server to a client.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ServerOp {
    /// Server greeting or topology update.
    Info(WireServerInfo),
    /// Keepalive ping.
    Ping,
    /// Keepalive pong.
    Pong,
    /// Verbose command acknowledgement.
    Ok,
    /// Error message with outer quotes stripped.
    Err(String),
    /// Delivered message without headers.
    Msg {
        /// Subject the message arrived on.
        subject: String,
        /// Matching subscription ID.
        sid: String,
        /// Optional reply subject.
        reply: Option<String>,
        /// Payload bytes.
        payload: Bytes,
    },
    /// Delivered message with headers.
    Hmsg {
        /// Subject the message arrived on.
        subject: String,
        /// Matching subscription ID.
        sid: String,
        /// Optional reply subject.
        reply: Option<String>,
        /// Raw NATS header block.
        headers: Bytes,
        /// Payload bytes.
        payload: Bytes,
    },
}

/// Fatal protocol framing error detected while parsing NATS wire bytes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ProtoError {
    /// Control line exceeded `max_control_line`.
    MaxControlLineExceeded,
    /// Message exceeded `max_payload`.
    MaxPayloadViolation,
    /// Command verb was unrecognized.
    UnknownOperation,
    /// Syntax, byte count, JSON or `\r\n` framing was invalid.
    ParserError,
}

impl ProtoError {
    /// Exact NATS `-ERR` message text for this fatal protocol error.
    pub fn nats_err_text(&self) -> &'static str {
        match self {
            Self::MaxControlLineExceeded => ERR_MAX_CONTROL_LINE,
            Self::MaxPayloadViolation => ERR_MAX_PAYLOAD,
            Self::UnknownOperation => ERR_UNKNOWN_OP,
            Self::ParserError => ERR_PARSER,
        }
    }
}

impl fmt::Display for ProtoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.nats_err_text())
    }
}

impl std::error::Error for ProtoError {}

/// Exact NATS `-ERR` text for authorization failure.
pub const ERR_AUTHORIZATION: &str = "Authorization Violation";
/// Exact NATS `-ERR` text for authorization timeout.
pub const ERR_AUTHORIZATION_TIMEOUT: &str = "Authorization Timeout";
/// Exact NATS `-ERR` text for an unknown command verb.
pub const ERR_UNKNOWN_OP: &str = "Unknown Protocol Operation";
/// Exact NATS `-ERR` text for malformed wire framing.
pub const ERR_PARSER: &str = "Parser Error";
/// Exact NATS `-ERR` text for oversized messages.
pub const ERR_MAX_PAYLOAD: &str = "Maximum Payload Violation";
/// Exact NATS `-ERR` text for oversized control lines.
pub const ERR_MAX_CONTROL_LINE: &str = "Maximum Control Line Exceeded";
/// Exact NATS `-ERR` text for missed keepalives.
pub const ERR_STALE_CONNECTION: &str = "Stale Connection";
/// Exact NATS `-ERR` text for outbound backpressure overflow.
pub const ERR_SLOW_CONSUMER: &str = "Slow Consumer";
/// Exact NATS `-ERR` text for malformed subject syntax.
pub const ERR_INVALID_SUBJECT: &str = "Invalid Subject";

/// Exact non-fatal NATS `-ERR` text for a rejected subscription.
pub fn err_permissions_subscription(subject: &str) -> String {
    format!("Permissions Violation for Subscription to \"{subject}\"")
}

/// Exact non-fatal NATS `-ERR` text for an unauthorized or reserved publish
/// without a reply subject.
pub fn err_permissions_publish(subject: &str) -> String {
    format!("Permissions Violation for Publish to \"{subject}\"")
}

/// Returns whether `err_text` is one of the non-fatal permission errors that
/// keep the NATS connection open.
pub fn is_non_fatal_permission_err(err_text: &str) -> bool {
    err_text.starts_with("Permissions Violation for ")
}

#[derive(Debug)]
enum ClientParseState {
    Control,
    Pub {
        subject: String,
        reply: Option<String>,
        payload_len: usize,
    },
    Hpub {
        subject: String,
        reply: Option<String>,
        hdr_len: usize,
        total_len: usize,
    },
}

/// Incremental sans-IO parser for client-to-server NATS traffic.
#[derive(Debug)]
pub struct ClientParser {
    buf: BytesMut,
    state: ClientParseState,
    max_control_line: usize,
    max_payload: usize,
}

impl ClientParser {
    /// Creates a parser bounded by `max_control_line` and `max_payload`.
    pub fn new(max_control_line: usize, max_payload: u32) -> Self {
        Self {
            buf: BytesMut::with_capacity(4096),
            state: ClientParseState::Control,
            max_control_line,
            max_payload: max_payload as usize,
        }
    }

    /// Appends raw bytes from a WebSocket frame into the parser buffer.
    pub fn feed(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Returns whether unparsed bytes remain in the parser buffer.
    pub fn has_buffered_bytes(&self) -> bool {
        !self.buf.is_empty()
    }

    /// Parses the next complete [`ClientOp`], or `Ok(None)` if more bytes are
    /// needed.
    pub fn next_op(&mut self) -> Result<Option<ClientOp>, ProtoError> {
        loop {
            match &self.state {
                ClientParseState::Control => {
                    let Some(crlf) = find_crlf(&self.buf) else {
                        if self.buf.len() > self.max_control_line + 1 {
                            return Err(ProtoError::MaxControlLineExceeded);
                        }
                        return Ok(None);
                    };
                    if crlf > self.max_control_line {
                        return Err(ProtoError::MaxControlLineExceeded);
                    }
                    let line_bytes = self.buf.split_to(crlf);
                    self.buf.advance(2);
                    let line =
                        std::str::from_utf8(&line_bytes).map_err(|_| ProtoError::ParserError)?;
                    if line.contains('\r') || line.contains('\n') {
                        return Err(ProtoError::ParserError);
                    }
                    let Some((verb, rest)) = split_verb(line) else {
                        return Err(ProtoError::UnknownOperation);
                    };
                    if verb.eq_ignore_ascii_case("PING") {
                        if !rest.trim_matches([' ', '\t']).is_empty() {
                            return Err(ProtoError::ParserError);
                        }
                        return Ok(Some(ClientOp::Ping));
                    }
                    if verb.eq_ignore_ascii_case("PONG") {
                        if !rest.trim_matches([' ', '\t']).is_empty() {
                            return Err(ProtoError::ParserError);
                        }
                        return Ok(Some(ClientOp::Pong));
                    }
                    if verb.eq_ignore_ascii_case("CONNECT") {
                        let json = rest.trim_matches([' ', '\t']);
                        let info: ConnectInfo =
                            serde_json::from_str(json).map_err(|_| ProtoError::ParserError)?;
                        return Ok(Some(ClientOp::Connect(info)));
                    }
                    if verb.eq_ignore_ascii_case("SUB") {
                        let tokens: Vec<&str> = split_ws(rest).collect();
                        let (subject, queue, sid) = match tokens.as_slice() {
                            [subject, sid] => ((*subject).to_owned(), None, (*sid).to_owned()),
                            [subject, queue, sid] => (
                                (*subject).to_owned(),
                                Some((*queue).to_owned()),
                                (*sid).to_owned(),
                            ),
                            _ => return Err(ProtoError::ParserError),
                        };
                        return Ok(Some(ClientOp::Sub {
                            subject,
                            queue,
                            sid,
                        }));
                    }
                    if verb.eq_ignore_ascii_case("UNSUB") {
                        let tokens: Vec<&str> = split_ws(rest).collect();
                        let (sid, max_msgs) = match tokens.as_slice() {
                            [sid] => ((*sid).to_owned(), None),
                            [sid, max_str] => {
                                let max_msgs = parse_usize_token(max_str)? as u64;
                                ((*sid).to_owned(), Some(max_msgs))
                            }
                            _ => return Err(ProtoError::ParserError),
                        };
                        return Ok(Some(ClientOp::Unsub { sid, max_msgs }));
                    }
                    if verb.eq_ignore_ascii_case("PUB") {
                        let tokens: Vec<&str> = split_ws(rest).collect();
                        let (subject, reply, len_str) = match tokens.as_slice() {
                            [subject, len] => ((*subject).to_owned(), None, *len),
                            [subject, reply, len] => {
                                ((*subject).to_owned(), Some((*reply).to_owned()), *len)
                            }
                            _ => return Err(ProtoError::ParserError),
                        };
                        let payload_len = parse_usize_token(len_str)?;
                        if payload_len > self.max_payload {
                            return Err(ProtoError::MaxPayloadViolation);
                        }
                        self.state = ClientParseState::Pub {
                            subject,
                            reply,
                            payload_len,
                        };
                        continue;
                    }
                    if verb.eq_ignore_ascii_case("HPUB") {
                        let tokens: Vec<&str> = split_ws(rest).collect();
                        let (subject, reply, hdr_str, total_str) = match tokens.as_slice() {
                            [subject, hdr, total] => ((*subject).to_owned(), None, *hdr, *total),
                            [subject, reply, hdr, total] => (
                                (*subject).to_owned(),
                                Some((*reply).to_owned()),
                                *hdr,
                                *total,
                            ),
                            _ => return Err(ProtoError::ParserError),
                        };
                        let hdr_len = parse_usize_token(hdr_str)?;
                        let total_len = parse_usize_token(total_str)?;
                        if total_len > self.max_payload {
                            return Err(ProtoError::MaxPayloadViolation);
                        }
                        if hdr_len > total_len {
                            return Err(ProtoError::ParserError);
                        }
                        self.state = ClientParseState::Hpub {
                            subject,
                            reply,
                            hdr_len,
                            total_len,
                        };
                        continue;
                    }
                    return Err(ProtoError::UnknownOperation);
                }
                ClientParseState::Pub { payload_len, .. } => {
                    let needed = payload_len
                        .checked_add(2)
                        .ok_or(ProtoError::MaxPayloadViolation)?;
                    if self.buf.len() < needed {
                        return Ok(None);
                    }
                    if &self.buf[*payload_len..needed] != b"\r\n" {
                        return Err(ProtoError::ParserError);
                    }
                    let payload = self.buf.split_to(*payload_len).freeze();
                    self.buf.advance(2);
                    let prev = std::mem::replace(&mut self.state, ClientParseState::Control);
                    let ClientParseState::Pub { subject, reply, .. } = prev else {
                        unreachable!("checked above");
                    };
                    return Ok(Some(ClientOp::Pub {
                        subject,
                        reply,
                        payload,
                    }));
                }
                ClientParseState::Hpub {
                    hdr_len, total_len, ..
                } => {
                    let needed = total_len
                        .checked_add(2)
                        .ok_or(ProtoError::MaxPayloadViolation)?;
                    if self.buf.len() < needed {
                        return Ok(None);
                    }
                    if &self.buf[*total_len..needed] != b"\r\n" {
                        return Err(ProtoError::ParserError);
                    }
                    let headers = self.buf.split_to(*hdr_len).freeze();
                    let payload = self.buf.split_to(*total_len - *hdr_len).freeze();
                    self.buf.advance(2);
                    let prev = std::mem::replace(&mut self.state, ClientParseState::Control);
                    let ClientParseState::Hpub { subject, reply, .. } = prev else {
                        unreachable!("checked above");
                    };
                    return Ok(Some(ClientOp::Hpub {
                        subject,
                        reply,
                        headers,
                        payload,
                    }));
                }
            }
        }
    }
}

#[derive(Debug)]
enum ServerParseState {
    Control,
    Msg {
        subject: String,
        sid: String,
        reply: Option<String>,
        payload_len: usize,
    },
    Hmsg {
        subject: String,
        sid: String,
        reply: Option<String>,
        hdr_len: usize,
        total_len: usize,
    },
}

/// Incremental sans-IO parser for server-to-client NATS traffic.
#[derive(Debug)]
pub struct ServerParser {
    buf: BytesMut,
    state: ServerParseState,
    max_control_line: usize,
    max_frame_bytes: usize,
}

impl ServerParser {
    /// Creates a parser bounded by `max_control_line` and `max_frame_bytes`.
    pub fn new(max_control_line: usize, max_frame_bytes: usize) -> Self {
        Self {
            buf: BytesMut::with_capacity(4096),
            state: ServerParseState::Control,
            max_control_line,
            max_frame_bytes,
        }
    }

    /// Updates the maximum accepted message body size after receiving `INFO`.
    pub fn set_max_frame_bytes(&mut self, max_frame_bytes: usize) {
        self.max_frame_bytes = max_frame_bytes;
    }

    /// Appends raw bytes from a WebSocket frame into the parser buffer.
    pub fn feed(&mut self, bytes: &[u8]) {
        self.buf.extend_from_slice(bytes);
    }

    /// Returns whether unparsed bytes remain in the parser buffer.
    pub fn has_buffered_bytes(&self) -> bool {
        !self.buf.is_empty()
    }

    /// Parses the next complete [`ServerOp`], or `Ok(None)` if more bytes are
    /// needed.
    pub fn next_op(&mut self) -> Result<Option<ServerOp>, ProtoError> {
        loop {
            match &self.state {
                ServerParseState::Control => {
                    let Some(crlf) = find_crlf(&self.buf) else {
                        if self.buf.len() > self.max_control_line + 1 {
                            return Err(ProtoError::MaxControlLineExceeded);
                        }
                        return Ok(None);
                    };
                    if crlf > self.max_control_line {
                        return Err(ProtoError::MaxControlLineExceeded);
                    }
                    let line_bytes = self.buf.split_to(crlf);
                    self.buf.advance(2);
                    let line =
                        std::str::from_utf8(&line_bytes).map_err(|_| ProtoError::ParserError)?;
                    if line.contains('\r') || line.contains('\n') {
                        return Err(ProtoError::ParserError);
                    }
                    let Some((verb, rest)) = split_verb(line) else {
                        return Err(ProtoError::UnknownOperation);
                    };
                    if verb.eq_ignore_ascii_case("PING") {
                        return Ok(Some(ServerOp::Ping));
                    }
                    if verb.eq_ignore_ascii_case("PONG") {
                        return Ok(Some(ServerOp::Pong));
                    }
                    if verb.eq_ignore_ascii_case("+OK") {
                        return Ok(Some(ServerOp::Ok));
                    }
                    if verb.eq_ignore_ascii_case("-ERR") {
                        let msg = rest.trim_matches([' ', '\t']);
                        let unquoted = msg
                            .strip_prefix('\'')
                            .and_then(|s| s.strip_suffix('\''))
                            .unwrap_or(msg);
                        return Ok(Some(ServerOp::Err(unquoted.to_owned())));
                    }
                    if verb.eq_ignore_ascii_case("INFO") {
                        let json = rest.trim_matches([' ', '\t']);
                        let info: WireServerInfo =
                            serde_json::from_str(json).map_err(|_| ProtoError::ParserError)?;
                        return Ok(Some(ServerOp::Info(info)));
                    }
                    if verb.eq_ignore_ascii_case("MSG") {
                        let tokens: Vec<&str> = split_ws(rest).collect();
                        let (subject, sid, reply, len_str) = match tokens.as_slice() {
                            [subject, sid, len] => {
                                ((*subject).to_owned(), (*sid).to_owned(), None, *len)
                            }
                            [subject, sid, reply, len] => (
                                (*subject).to_owned(),
                                (*sid).to_owned(),
                                Some((*reply).to_owned()),
                                *len,
                            ),
                            _ => return Err(ProtoError::ParserError),
                        };
                        let payload_len = parse_usize_token(len_str)?;
                        if payload_len > self.max_frame_bytes {
                            return Err(ProtoError::MaxPayloadViolation);
                        }
                        self.state = ServerParseState::Msg {
                            subject,
                            sid,
                            reply,
                            payload_len,
                        };
                        continue;
                    }
                    if verb.eq_ignore_ascii_case("HMSG") {
                        let tokens: Vec<&str> = split_ws(rest).collect();
                        let (subject, sid, reply, hdr_str, total_str) = match tokens.as_slice() {
                            [subject, sid, hdr, total] => {
                                ((*subject).to_owned(), (*sid).to_owned(), None, *hdr, *total)
                            }
                            [subject, sid, reply, hdr, total] => (
                                (*subject).to_owned(),
                                (*sid).to_owned(),
                                Some((*reply).to_owned()),
                                *hdr,
                                *total,
                            ),
                            _ => return Err(ProtoError::ParserError),
                        };
                        let hdr_len = parse_usize_token(hdr_str)?;
                        let total_len = parse_usize_token(total_str)?;
                        if total_len > self.max_frame_bytes {
                            return Err(ProtoError::MaxPayloadViolation);
                        }
                        if hdr_len > total_len {
                            return Err(ProtoError::ParserError);
                        }
                        self.state = ServerParseState::Hmsg {
                            subject,
                            sid,
                            reply,
                            hdr_len,
                            total_len,
                        };
                        continue;
                    }
                    return Err(ProtoError::UnknownOperation);
                }
                ServerParseState::Msg { payload_len, .. } => {
                    let needed = payload_len
                        .checked_add(2)
                        .ok_or(ProtoError::MaxPayloadViolation)?;
                    if self.buf.len() < needed {
                        return Ok(None);
                    }
                    if &self.buf[*payload_len..needed] != b"\r\n" {
                        return Err(ProtoError::ParserError);
                    }
                    let payload = self.buf.split_to(*payload_len).freeze();
                    self.buf.advance(2);
                    let prev = std::mem::replace(&mut self.state, ServerParseState::Control);
                    let ServerParseState::Msg {
                        subject,
                        sid,
                        reply,
                        ..
                    } = prev
                    else {
                        unreachable!("checked above");
                    };
                    return Ok(Some(ServerOp::Msg {
                        subject,
                        sid,
                        reply,
                        payload,
                    }));
                }
                ServerParseState::Hmsg {
                    hdr_len, total_len, ..
                } => {
                    let needed = total_len
                        .checked_add(2)
                        .ok_or(ProtoError::MaxPayloadViolation)?;
                    if self.buf.len() < needed {
                        return Ok(None);
                    }
                    if &self.buf[*total_len..needed] != b"\r\n" {
                        return Err(ProtoError::ParserError);
                    }
                    let headers = self.buf.split_to(*hdr_len).freeze();
                    let payload = self.buf.split_to(*total_len - *hdr_len).freeze();
                    self.buf.advance(2);
                    let prev = std::mem::replace(&mut self.state, ServerParseState::Control);
                    let ServerParseState::Hmsg {
                        subject,
                        sid,
                        reply,
                        ..
                    } = prev
                    else {
                        unreachable!("checked above");
                    };
                    return Ok(Some(ServerOp::Hmsg {
                        subject,
                        sid,
                        reply,
                        headers,
                        payload,
                    }));
                }
            }
        }
    }
}

/// Encodes `INFO <json>\r\n`.
pub fn encode_info(info: &WireServerInfo) -> Bytes {
    let json = serde_json::to_string(info).expect("WireServerInfo serialization cannot fail");
    let mut out = BytesMut::with_capacity(7 + json.len());
    out.put_slice(b"INFO ");
    out.put_slice(json.as_bytes());
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Encodes `CONNECT <json>\r\n`.
pub fn encode_connect(info: &ConnectInfo) -> Bytes {
    let json = serde_json::to_string(info).expect("ConnectInfo serialization cannot fail");
    let mut out = BytesMut::with_capacity(10 + json.len());
    out.put_slice(b"CONNECT ");
    out.put_slice(json.as_bytes());
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Encodes `PING\r\n`.
pub fn encode_ping() -> Bytes {
    Bytes::from_static(b"PING\r\n")
}

/// Encodes `PONG\r\n`.
pub fn encode_pong() -> Bytes {
    Bytes::from_static(b"PONG\r\n")
}

/// Encodes `+OK\r\n`.
pub fn encode_ok() -> Bytes {
    Bytes::from_static(b"+OK\r\n")
}

/// Encodes `-ERR '<message>'\r\n`.
pub fn encode_err(message: &str) -> Bytes {
    let mut out = BytesMut::with_capacity(9 + message.len());
    out.put_slice(b"-ERR '");
    out.put_slice(message.as_bytes());
    out.put_slice(b"'\r\n");
    out.freeze()
}

/// Appends `MSG <subject> <sid> [reply] <len>\r\n<payload>\r\n` to `out`.
pub(crate) fn encode_msg_into(
    out: &mut BytesMut,
    subject: &str,
    sid: &str,
    reply: Option<&str>,
    payload: &[u8],
) {
    out.reserve(32 + subject.len() + sid.len() + payload.len());
    out.put_slice(b"MSG ");
    out.put_slice(subject.as_bytes());
    out.put_u8(b' ');
    out.put_slice(sid.as_bytes());
    if let Some(reply) = reply {
        out.put_u8(b' ');
        out.put_slice(reply.as_bytes());
    }
    out.put_u8(b' ');
    out.put_slice(payload.len().to_string().as_bytes());
    out.put_slice(b"\r\n");
    out.put_slice(payload);
    out.put_slice(b"\r\n");
}

/// Encodes `MSG <subject> <sid> [reply] <len>\r\n<payload>\r\n`.
pub fn encode_msg(subject: &str, sid: &str, reply: Option<&str>, payload: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(32 + subject.len() + sid.len() + payload.len());
    encode_msg_into(&mut out, subject, sid, reply, payload);
    out.freeze()
}

/// Appends `HMSG <subject> <sid> [reply] <hdr_len> <total_len>\r\n<headers><payload>\r\n`
/// to `out`.
pub(crate) fn encode_hmsg_into(
    out: &mut BytesMut,
    subject: &str,
    sid: &str,
    reply: Option<&str>,
    headers: &[u8],
    payload: &[u8],
) {
    let total_len = headers.len() + payload.len();
    out.reserve(48 + subject.len() + sid.len() + total_len);
    out.put_slice(b"HMSG ");
    out.put_slice(subject.as_bytes());
    out.put_u8(b' ');
    out.put_slice(sid.as_bytes());
    if let Some(reply) = reply {
        out.put_u8(b' ');
        out.put_slice(reply.as_bytes());
    }
    out.put_u8(b' ');
    out.put_slice(headers.len().to_string().as_bytes());
    out.put_u8(b' ');
    out.put_slice(total_len.to_string().as_bytes());
    out.put_slice(b"\r\n");
    out.put_slice(headers);
    out.put_slice(payload);
    out.put_slice(b"\r\n");
}

/// Encodes `HMSG <subject> <sid> [reply] <hdr_len> <total_len>\r\n<headers><payload>\r\n`.
pub fn encode_hmsg(
    subject: &str,
    sid: &str,
    reply: Option<&str>,
    headers: &[u8],
    payload: &[u8],
) -> Bytes {
    let total_len = headers.len() + payload.len();
    let mut out = BytesMut::with_capacity(48 + subject.len() + sid.len() + total_len);
    encode_hmsg_into(&mut out, subject, sid, reply, headers, payload);
    out.freeze()
}

/// Encodes `PUB <subject> [reply] <len>\r\n<payload>\r\n`.
pub fn encode_pub(subject: &str, reply: Option<&str>, payload: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(32 + subject.len() + payload.len());
    out.put_slice(b"PUB ");
    out.put_slice(subject.as_bytes());
    if let Some(reply) = reply {
        out.put_u8(b' ');
        out.put_slice(reply.as_bytes());
    }
    out.put_u8(b' ');
    out.put_slice(payload.len().to_string().as_bytes());
    out.put_slice(b"\r\n");
    out.put_slice(payload);
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Encodes `HPUB <subject> [reply] <hdr_len> <total_len>\r\n<headers><payload>\r\n`.
pub fn encode_hpub(subject: &str, reply: Option<&str>, headers: &[u8], payload: &[u8]) -> Bytes {
    let total_len = headers.len() + payload.len();
    let mut out = BytesMut::with_capacity(48 + subject.len() + total_len);
    out.put_slice(b"HPUB ");
    out.put_slice(subject.as_bytes());
    if let Some(reply) = reply {
        out.put_u8(b' ');
        out.put_slice(reply.as_bytes());
    }
    out.put_u8(b' ');
    out.put_slice(headers.len().to_string().as_bytes());
    out.put_u8(b' ');
    out.put_slice(total_len.to_string().as_bytes());
    out.put_slice(b"\r\n");
    out.put_slice(headers);
    out.put_slice(payload);
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Encodes `SUB <subject> <sid>\r\n`.
pub fn encode_sub(subject: &str, sid: &str) -> Bytes {
    let mut out = BytesMut::with_capacity(12 + subject.len() + sid.len());
    out.put_slice(b"SUB ");
    out.put_slice(subject.as_bytes());
    out.put_u8(b' ');
    out.put_slice(sid.as_bytes());
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Encodes `UNSUB <sid> [max_msgs]\r\n`.
pub fn encode_unsub(sid: &str, max_msgs: Option<u64>) -> Bytes {
    let mut out = BytesMut::with_capacity(24 + sid.len());
    out.put_slice(b"UNSUB ");
    out.put_slice(sid.as_bytes());
    if let Some(max_msgs) = max_msgs {
        out.put_u8(b' ');
        out.put_slice(max_msgs.to_string().as_bytes());
    }
    out.put_slice(b"\r\n");
    out.freeze()
}

fn find_crlf(bytes: &[u8]) -> Option<usize> {
    bytes.windows(2).position(|w| w == b"\r\n")
}

fn split_verb(line: &str) -> Option<(&str, &str)> {
    let trimmed = line.trim_start_matches([' ', '\t']);
    if trimmed.is_empty() {
        return None;
    }
    match trimmed.find([' ', '\t']) {
        Some(idx) => Some((&trimmed[..idx], &trimmed[idx..])),
        None => Some((trimmed, "")),
    }
}

fn split_ws(s: &str) -> impl Iterator<Item = &str> {
    s.split([' ', '\t']).filter(|tok| !tok.is_empty())
}

fn parse_usize_token(token: &str) -> Result<usize, ProtoError> {
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_digit()) {
        return Err(ProtoError::ParserError);
    }
    token.parse::<usize>().map_err(|_| ProtoError::ParserError)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_parser_handles_byte_by_byte_and_coalesced_frames() {
        let mut wire = Vec::new();
        wire.extend_from_slice(&encode_connect(&ConnectInfo {
            verbose: true,
            headers: true,
            nkey: Some("UABC".into()),
            sig: Some("sig".into()),
            ..Default::default()
        }));
        wire.extend_from_slice(b"SUB _INBOX.abc.*  1\r\n");
        wire.extend_from_slice(&encode_pub("orders", Some("_INBOX.abc.1"), b"hello"));
        wire.extend_from_slice(&encode_hpub(
            "orders",
            Some("_INBOX.abc.2"),
            b"NATS/1.0\r\nX-A: 1\r\n\r\n",
            b"world",
        ));
        wire.extend_from_slice(&encode_ping());
        wire.extend_from_slice(&encode_unsub("1", Some(2)));

        // Byte-by-byte split frames.
        let mut split_parser = ClientParser::new(4096, 1024);
        let mut split_ops = Vec::new();
        for &b in &wire {
            split_parser.feed(&[b]);
            while let Some(op) = split_parser.next_op().expect("valid") {
                split_ops.push(op);
            }
        }

        // Single coalesced frame.
        let mut coalesced_parser = ClientParser::new(4096, 1024);
        coalesced_parser.feed(&wire);
        let mut coalesced_ops = Vec::new();
        while let Some(op) = coalesced_parser.next_op().expect("valid") {
            coalesced_ops.push(op);
        }

        assert_eq!(split_ops, coalesced_ops);
        assert_eq!(split_ops.len(), 6);
        assert_eq!(
            split_ops[1],
            ClientOp::Sub {
                subject: "_INBOX.abc.*".into(),
                queue: None,
                sid: "1".into(),
            }
        );
    }

    #[test]
    fn client_parser_enforces_payload_and_control_line_limits() {
        let mut parser = ClientParser::new(16, 10);
        parser.feed(b"PUB orders 11\r\n01234567890\r\n");
        assert_eq!(parser.next_op(), Err(ProtoError::MaxPayloadViolation));

        let mut parser = ClientParser::new(16, 10);
        parser.feed(b"HPUB orders 6 11\r\n12345678901\r\n");
        assert_eq!(parser.next_op(), Err(ProtoError::MaxPayloadViolation));

        let mut parser = ClientParser::new(16, 10);
        parser.feed(b"PING 12345678901234567890");
        assert_eq!(parser.next_op(), Err(ProtoError::MaxControlLineExceeded));
    }

    #[test]
    fn server_parser_round_trips_all_server_ops() {
        let info = WireServerInfo {
            server_id: "n1".into(),
            server_name: "node-1".into(),
            version: "0.1.0".into(),
            proto: 1,
            max_payload: 1024,
            headers: true,
            auth_required: true,
            nonce: Some("abc".into()),
            connect_urls: vec!["n1.example.com:443".into()],
            cluster: Some("00".repeat(16)),
        };
        let mut wire = Vec::new();
        wire.extend_from_slice(&encode_info(&info));
        wire.extend_from_slice(&encode_ok());
        wire.extend_from_slice(&encode_err(&err_permissions_publish("orders")));
        wire.extend_from_slice(&encode_msg("_INBOX.1", "1", None, b"{\"ok\":true}"));
        wire.extend_from_slice(&encode_hmsg(
            "_INBOX.1",
            "1",
            None,
            b"NATS/1.0 204 EOB\r\nAutobus-Batch-Count: 0\r\n\r\n",
            b"",
        ));
        wire.extend_from_slice(&encode_pong());

        let mut parser = ServerParser::new(4096, 4096);
        let mut ops = Vec::new();
        for chunk in wire.chunks(3) {
            parser.feed(chunk);
            while let Some(op) = parser.next_op().expect("valid") {
                ops.push(op);
            }
        }
        assert_eq!(ops.len(), 6);
        assert_eq!(ops[0], ServerOp::Info(info));
        assert_eq!(ops[1], ServerOp::Ok);
        assert_eq!(
            ops[2],
            ServerOp::Err("Permissions Violation for Publish to \"orders\"".into())
        );
        assert!(matches!(ops[3], ServerOp::Msg { .. }));
        assert!(matches!(ops[4], ServerOp::Hmsg { .. }));
        assert_eq!(ops[5], ServerOp::Pong);
    }
}
