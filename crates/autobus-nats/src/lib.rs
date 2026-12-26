//! NATS client protocol over WebSocket: the edge that clients and the
//! command line speak to publish and read queues.

#![warn(missing_docs)]

pub mod admin;
pub mod batch;
pub mod client;
pub mod envelope;
pub mod headers;
pub mod inbox;
pub mod metrics;
pub mod nkey;
pub mod peer;
pub mod proto;
pub mod retry;
pub mod server;

pub use admin::{
    AbandonedInfo, AdminBuildError, ClusterAdmitClientsRequest, ClusterAdmitClientsResponse,
    ClusterCancelVotersRequest, ClusterCancelVotersResponse, ClusterInfoResponse,
    ClusterSettingsInfo, ClusterUpgradeFinalizeRequest, ClusterUpgradeFinalizeResponse,
    ConcernInfo, ConfigSetRequest, ConfigSetResponse, DEFAULT_QUEUE_LIST_LIMIT, DecisionInfo,
    EpochInfo, FenceReceiptInfo, ForceEndPlanEntry, ForceEndPlanError, ForceEndPlanExcluded,
    ForceEndReviewError, ForcedLossInfo, IdHoldInfo, KeyAddRequest, KeyAddResponse, KeyInfo,
    KeyListRequest, KeyListResponse, KeyRevokeRequest, KeyRevokeResponse, LocationInfo,
    LossRangeInfo, MAX_OPERATOR_REASON_BYTES, MAX_QUEUE_LIST_LIMIT, MemberDurableInfo,
    MemberEvidenceInfo, MissingGoneNode, MovesInfo, NodeBlockRequest, NodeBlockResponse,
    NodeDemoteRequest, NodeDemoteResponse, NodeDrainRequest, NodeDrainResponse, NodeInfo,
    NodeListRequest, NodeListResponse, NodePromoteRequest, NodePromoteResponse, NodeRemoveRequest,
    NodeRemoveResponse, NodeRolesRequest, NodeRolesResponse, NodeUnblockRequest,
    NodeUnblockResponse, NodeUndrainRequest, NodeUndrainResponse, NodeUpdateRequest,
    NodeUpdateResponse, OffsetRangeInfo, OldestMarkInfo, ParsedClusterAdmitClients, ParsedKeyAdd,
    ParsedKeyRevoke, ParsedNodePromote, ParsedNodeRoles, ParsedShardAbandonEpoch,
    ParsedShardConfirmStop, ParsedShardForceEnd, ParsedShardForceEndPlan, ParsedTokenCreate,
    ParsedTokenRevoke, QueueEntryInfo, QueueInfoRequest, QueueInfoResponse, QueueListRequest,
    QueueListResponse, RebalanceInfo, RepairReceiptInfo, ReviewedEndInfo, ShardAbandonEpochRequest,
    ShardAbandonEpochResponse, ShardConfirmStopRequest, ShardConfirmStopResponse,
    ShardForceEndPlanRequest, ShardForceEndPlanResponse, ShardForceEndRequest,
    ShardForceEndResponse, ShardInfoRequest, ShardInfoResponse, ShardListRequest,
    ShardListResponse, ShardRebalanceRequest, ShardRebalanceResponse, ShardSummary,
    StopEvidenceInfo, SuspicionInfo, TailReportInfo, TokenCreateRequest, TokenCreateResponse,
    TokenInfo, TokenListRequest, TokenListResponse, TokenRevokeRequest, TokenRevokeResponse,
    TrimBlockingEpochInfo, TrimHoldInfo, UpgradeNodeInfo, UpgradePlan, VoterChangeInfo,
    WriteCapInfo, build_cluster_info, build_force_end_plan, build_force_end_review, build_key_list,
    build_node_list, build_shard_info, build_shard_list, build_token_list, describe_missing_gone,
    encode_lower_hex, encode_queue_list_page, explain_invalid_settings,
    format_missing_gone_description, format_unheld_down_nodes_warning, node_state_str,
    parse_canonical_u32, parse_canonical_u64, parse_empty_json_request, parse_lower_hex,
    parse_optional_json_request, parse_permissions, parse_roles, paths_to_strings,
    permissions_to_strings, phase_str, plan_upgrade_finalize, roles_to_strings, token_hash,
};
pub use batch::{BatchVerifier, BatchVerifyError, VerifiedBatch, VerifiedItem, VerifiedRecord};
pub use client::{Client, ClientConfig, ClientError, ClientPublish, DEFAULT_QUEUE_LIST_TIMEOUT};
pub use envelope::{
    ErrorBody, ErrorEnvelope, OldNodeInfo, PublishInfoResponse, PublishReply, ReadRequestPayload,
};
pub use headers::{
    FramedItem, FramedReadBatch, MAX_RECORD_DELIVERY_OVERHEAD, ParsedPublishHeaders, WireHeaders,
    encode_eob_headers, encode_gap_headers, encode_publish_headers, encode_record_headers,
    format_rfc3339_ms, frame_read_batch, parse_publish_headers, parse_rfc3339_ceil_ms,
    parse_wire_headers, read_item_wire_bytes, validate_user_header,
};
pub use inbox::{InboxTable, SubscribeError, is_valid_reply_subject};
pub use nkey::{
    NKeyError, NKeySeed, UserPublicKey, decode_user_public_key, encode_user_public_key,
    generate_nonce, generate_token,
};
pub use peer::{
    CatchUpFuture, DisconnectReason, HandshakeError, HandshakeReject, JoinError, JoinLink,
    JoinOutcome, MAX_DIALED_URL_BYTES, MAX_HANDSHAKE_FRAME_BYTES, NodeSigner, PeerAcceptor,
    PeerCatchUp, PeerConfig, PeerEvent, PeerHandle, PeerLimits, PeerReceivers, PeerSendError,
    PeerTransportRunner, ProbeError, ProbeResult, dial_join, peer_endpoint_url, peer_transport,
    probe_peer, verify_node_signature,
};
pub use proto::{
    ClientOp, ClientParser, ConnectInfo, EdgeLimits, ProtoError, ServerOp, ServerParser,
    WireServerInfo,
};
pub use retry::{
    AttemptOutcome, FAST_READY_MAX_BACKOFF_MS, PublishRetryState, RetryAction, RetryPolicy,
    is_shard_warming_reason,
};
pub use server::{HealthCheck, IngressHandle, Server, ServerConfig};
