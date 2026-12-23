//! NATS client protocol over WebSocket: the edge that clients and the
//! command line speak to publish and read queues.

#![warn(missing_docs)]

pub mod admin;
pub mod batch;
pub mod client;
pub mod envelope;
pub mod headers;
pub mod inbox;
pub mod nkey;
pub mod peer;
pub mod proto;
pub mod retry;
pub mod server;

pub use admin::{
    ParsedTokenCreate, TokenCreateRequest, TokenCreateResponse, encode_lower_hex, parse_lower_hex,
    parse_roles, roles_to_strings, token_hash,
};
pub use batch::{BatchVerifier, BatchVerifyError, VerifiedBatch, VerifiedItem, VerifiedRecord};
pub use client::{Client, ClientConfig, ClientError, ClientPublish};
pub use envelope::{
    ErrorBody, ErrorEnvelope, PublishInfoResponse, PublishReply, ReadRequestPayload,
};
pub use headers::{
    FramedItem, FramedReadBatch, MAX_RECORD_DELIVERY_OVERHEAD, ParsedPublishHeaders, WireHeaders,
    encode_eob_headers, encode_gap_headers, encode_publish_headers, encode_record_headers,
    format_rfc3339_ms, frame_read_batch, parse_publish_headers, parse_rfc3339_ceil_ms,
    parse_wire_headers, read_item_wire_bytes, validate_user_header,
};
pub use inbox::{InboxTable, SubscribeError, is_valid_reply_subject};
pub use nkey::{NKeyError, NKeySeed, UserPublicKey, generate_nonce, generate_token};
pub use peer::{
    CatchUpFuture, DisconnectReason, HandshakeError, HandshakeReject, JoinError, JoinLink,
    JoinOutcome, NodeSigner, PeerAcceptor, PeerCatchUp, PeerConfig, PeerEvent, PeerHandle,
    PeerLimits, PeerReceivers, PeerSendError, PeerTransportRunner, ProbeError, ProbeResult,
    dial_join, peer_endpoint_url, peer_transport, probe_peer, verify_node_signature,
};
pub use proto::{
    ClientOp, ClientParser, ConnectInfo, EdgeLimits, ProtoError, ServerOp, ServerParser,
    WireServerInfo,
};
pub use retry::{AttemptOutcome, PublishRetryState, RetryAction, RetryPolicy};
pub use server::{HealthCheck, IngressHandle, Server, ServerConfig};
