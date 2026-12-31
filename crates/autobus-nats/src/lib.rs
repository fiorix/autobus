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
    ForceEndReviewError, ForcedLossInfo, HolderCheckInfo, IdHoldInfo, KeyAddRequest,
    KeyAddResponse, KeyInfo, KeyListRequest, KeyListResponse, KeyRevokeRequest, KeyRevokeResponse,
    LackingInfo, LocationInfo, LossRangeInfo, MAX_OPERATOR_REASON_BYTES, MAX_QUEUE_LIST_LIMIT,
    MemberDurableInfo, MemberEvidenceInfo, MissingGoneNode, MovesInfo, NodeBlockRequest,
    NodeBlockResponse, NodeDemoteRequest, NodeDemoteResponse, NodeDrainRequest, NodeDrainResponse,
    NodeInfo, NodeListRequest, NodeListResponse, NodePromoteRequest, NodePromoteResponse,
    NodeRemoveRequest, NodeRemoveResponse, NodeRolesRequest, NodeRolesResponse, NodeUnblockRequest,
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
    WriteCapInfo, build_cluster_info, build_force_end_plan, build_force_end_range_review,
    build_force_end_review, build_key_list, build_node_list, build_shard_info, build_shard_list,
    build_token_list, describe_missing_gone, encode_lower_hex, encode_queue_list_page,
    enrich_node_unsafe_concerns, evaluate_range_holdings, explain_invalid_demote,
    explain_invalid_promote, explain_invalid_settings, format_confirm_stop_command,
    format_holder_no_answer_envelope, format_missing_gone_after_check,
    format_missing_gone_description, format_still_held_envelope, format_stop_required_description,
    format_unheld_down_nodes_warning, node_state_str, parse_canonical_u32, parse_canonical_u64,
    parse_empty_json_request, parse_lower_hex, parse_optional_json_request, parse_permissions,
    parse_roles, paths_to_strings, permissions_to_strings, phase_str, plan_upgrade_finalize,
    roles_to_strings, token_hash, validate_force_end_range_preview,
};
pub use batch::{
    BatchVerifier, BatchVerifyError, VerifiedBatch, VerifiedGap, VerifiedItem, VerifiedRecord,
};
pub use client::{
    AsyncStream, Client, ClientConfig, ClientError, ClientPublish, DEFAULT_FORCE_END_RANGE_TIMEOUT,
    DEFAULT_QUEUE_LIST_TIMEOUT, DialFuture, StreamDialer,
};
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
    PeerTransportRunner, ProbeError, ProbeResult, RegistryReader, dial_join, dial_registry,
    peer_endpoint_url, peer_transport, probe_peer, verify_node_signature,
};
pub use proto::{
    ClientOp, ClientParser, ConnectInfo, EdgeLimits, ProtoError, ServerOp, ServerParser,
    WireServerInfo,
};
pub use retry::{
    AttemptOutcome, DEFAULT_MAX_BACKOFF_MS, EARLY_MAX_BACKOFF_MS, EARLY_RETRY_WINDOW_MS,
    FAST_READY_MAX_BACKOFF_MS, PublishRetryState, RetryAction, RetryPolicy,
    is_shard_warming_reason,
};
pub use server::{HealthCheck, IngressHandle, Server, ServerConfig};

#[cfg(test)]
mod json_names;

#[cfg(test)]
pub(crate) mod test_views {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use autobus_core::id::{EpochKey, Incarnation, NodeKey, Offset, ReplicaId, Roles, Slot};
    use autobus_core::registry::{EpochView, NodeState, NodeView, Phase};

    /// Returns a plain active, up, booted, compared [`NodeView`] for unit tests.
    pub(crate) fn plain_node(id: u64) -> NodeView {
        NodeView {
            replica: ReplicaId(id as u32),
            rebind: None,
            key: NodeKey([id as u8; 32]),
            url: format!("ws://127.0.0.1:{}", 7000 + id),
            zone: None,
            roles: Roles::ALL,
            weight: 1,
            state: NodeState::Active,
            changed: Slot(1),
            full: false,
            up: true,
            boot: Some(Slot(1)),
            binary: None,
            stopped: false,
            compared: true,
            suspected_by: BTreeMap::new(),
            banned: Vec::new(),
        }
    }

    /// Returns a plain open [`EpochView`] for unit tests.
    pub(crate) fn plain_epoch(
        key: EpochKey,
        sequencer: Incarnation,
        replicas: Vec<Incarnation>,
    ) -> EpochView {
        let durable = vec![Offset::ZERO; replicas.len()];
        EpochView {
            key,
            sequencer,
            replicas,
            dedup_window_ms: 120_000,
            created: Slot(1),
            floor: Offset::ZERO,
            superseded: None,
            phase: Phase::Open,
            last_transition_ms: 0,
            fenced: Vec::new(),
            committed_prefix: Offset::ZERO,
            durable,
            decision: None,
            stopped: false,
            recovered: None,
            locations: Vec::new(),
            lacking: Vec::new(),
            evidence: Arc::default(),
        }
    }
}
