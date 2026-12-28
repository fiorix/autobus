//! JSON wire envelopes for publish acknowledgements, `$AB.API.PUB.INFO`,
//! `$AB.API.READ` requests and JetStream-shaped errors.
//!
//! All numeric `err_code` assignments and JSON field names live here so any
//! specification adjustment is localized to one module.

use autobus_core::id::{Epoch, NodeId};
use autobus_core::ingress::{
    AdminError, InvalidPublish, PublishAck, PublishError, PublishInfo, ReadError, ReadRequest,
    ReadStart,
};
use autobus_core::position::Cursor;
use autobus_core::queue::QueueName;
use autobus_core::registry::{NodeState, Rejected};
use serde::{Deserialize, Serialize};

use crate::admin::{ConcernInfo, HolderCheckInfo, LossRangeInfo, OffsetRangeInfo};
use crate::headers::parse_rfc3339_ceil_ms;
use crate::proto::EdgeLimits;

/// JetStream error code reserved for temporary cluster unavailability.
pub const ERR_CODE_TEMPORARY_UNAVAILABLE: u32 = 10008;
/// JetStream error code for an invalid request.
pub const ERR_CODE_INVALID_REQUEST: u32 = 10003;
/// Autobus error code for `Autobus-Expected-Generation` mismatch.
pub const ERR_CODE_GENERATION_CHANGED: u32 = 40001;
/// Autobus error code for `Autobus-Min-Dedup-Ms` failure.
pub const ERR_CODE_DEDUP_WINDOW_TOO_SHORT: u32 = 40002;
/// Autobus error code for an invalid or out-of-range read cursor.
pub const ERR_CODE_INVALID_CURSOR: u32 = 40003;
/// Autobus error code for an unknown generation after a fresh registry read.
pub const ERR_CODE_HISTORY_UNAVAILABLE: u32 = 40004;
/// Autobus error code when the next read item exceeds `max_bytes`.
pub const ERR_CODE_TOO_LARGE: u32 = 40005;
/// Autobus error code for permission denial returned to a reply inbox.
pub const ERR_CODE_PERMISSION_DENIED: u32 = 40006;
/// Autobus error code for an ambiguous publish outcome.
pub const ERR_CODE_UNKNOWN_OUTCOME: u32 = 40007;
/// Autobus error code for an unsupported API endpoint.
pub const ERR_CODE_UNSUPPORTED: u32 = 40008;
/// Autobus error code for a registry state or precondition conflict.
pub const ERR_CODE_CONFLICT: u32 = 40009;
/// Autobus error code for an unexpected internal failure.
pub const ERR_CODE_INTERNAL: u32 = 50000;

/// Successful JetStream-shaped publish acknowledgement.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PublishReply {
    /// Generation-scoped stream name: `shard-<id>-<generation>`.
    pub stream: String,
    /// Packed u64 sequence within the generation (`(epoch << 40) | offset`).
    pub seq: u64,
    /// Exact canonical cursor string (`generation:epoch:offset`).
    pub cursor: String,
    /// Present and `true` only on a deduplication hit.
    #[serde(default, skip_serializing_if = "is_false")]
    pub duplicate: bool,
}

impl From<PublishAck> for PublishReply {
    fn from(ack: PublishAck) -> Self {
        Self {
            stream: ack.stream(),
            seq: ack.seq(),
            cursor: ack.cursor().to_string(),
            duplicate: ack.duplicate,
        }
    }
}

fn is_false(v: &bool) -> bool {
    !*v
}

/// One node named by a `nodes_too_old` error envelope.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct OldNodeInfo {
    /// Permanent node ID.
    pub node_id: u64,
    /// Latest cluster version the node's current boot can follow, or `None` if
    /// the node has not booted yet.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_cluster_version: Option<u32>,
}

/// Inner error object inside a JetStream-shaped error envelope.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ErrorBody {
    /// HTTP-style status code.
    pub code: u16,
    /// Machine-readable JetStream/Autobus error code.
    pub err_code: u32,
    /// Human-readable description.
    pub description: String,
    /// Whether retrying the request unchanged may succeed.
    #[serde(default)]
    pub retryable: bool,
    /// Stable snake_case reason token.
    #[serde(default)]
    pub reason: String,
    /// Present on read size errors to report the required `max_bytes` limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub required_bytes: Option<u64>,
    /// Present on `review_changed` errors to report the current derived end offset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub end: Option<u64>,
    /// Present on `review_changed` errors to report the current derived loss ranges.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub losses: Option<Vec<LossRangeInfo>>,
    /// Present on `changed` errors to report the slot to expect now.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_slot: Option<u64>,
    /// Present on `unsafe` errors to list every safety concern and whether
    /// `force` passes over it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concerns: Option<Vec<ConcernInfo>>,
    /// Present on `node_is` errors to report the node's current state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node_state: Option<String>,
    /// Present on `still_assigned` errors to report how many shards still name
    /// the node in open or unrecovered epochs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shards: Option<u32>,
    /// Present on `node_not_reached` errors to identify the node that did not
    /// answer (either where known while counted as up, or at a new URL).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<u64>,
    /// Present on `nodes_too_old` errors to name each node blocking an upgrade
    /// and the latest cluster version it can follow (or `None` if unbooted).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub old_nodes: Option<Vec<OldNodeInfo>>,
    /// Present on `version_over` errors to report the cluster version now in
    /// effect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cluster_version: Option<u32>,
    /// Present on `still_held` and `holder_no_answer` range force-end refusals
    /// to report what each holder on record answered.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holders: Option<Vec<HolderCheckInfo>>,
    /// Present on `still_held` range force-end refusals when one or more parts
    /// of the requested range are held by no answering node and can be given up
    /// in requests of their own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unheld_ranges: Option<Vec<OffsetRangeInfo>>,
}

impl ErrorBody {
    /// Builds a standard error body with optional detail fields unset.
    pub fn new(
        code: u16,
        err_code: u32,
        description: impl Into<String>,
        retryable: bool,
        reason: impl Into<String>,
    ) -> Self {
        Self {
            code,
            err_code,
            description: description.into(),
            retryable,
            reason: reason.into(),
            required_bytes: None,
            end: None,
            losses: None,
            current_slot: None,
            concerns: None,
            node_state: None,
            shards: None,
            node: None,
            old_nodes: None,
            cluster_version: None,
            holders: None,
            unheld_ranges: None,
        }
    }
}

/// Nested JetStream error envelope (`{"error": {...}}`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ErrorEnvelope {
    /// Error details (boxed so `Result<_, ClientError>` stays compact on the
    /// stack).
    pub error: Box<ErrorBody>,
}

impl ErrorEnvelope {
    /// Wraps an [`ErrorBody`] in an [`ErrorEnvelope`].
    pub fn from_body(error: ErrorBody) -> Self {
        Self {
            error: Box::new(error),
        }
    }

    /// Builds an envelope from a backend [`PublishError`].
    pub fn from_publish_error(err: PublishError) -> Self {
        let (code, err_code) = match err {
            PublishError::Invalid(_) => (400, ERR_CODE_INVALID_REQUEST),
            PublishError::GenerationChanged { .. } => (409, ERR_CODE_GENERATION_CHANGED),
            PublishError::DedupWindowTooShort { .. } => (409, ERR_CODE_DEDUP_WINDOW_TOO_SHORT),
            PublishError::ShardUnavailable
            | PublishError::RecoveryInProgress
            | PublishError::IdNotReady
            | PublishError::WriteCapReached
            | PublishError::CapacityExhausted => (503, ERR_CODE_TEMPORARY_UNAVAILABLE),
            PublishError::UnknownOutcome => (504, ERR_CODE_UNKNOWN_OUTCOME),
        };
        Self::from_body(ErrorBody::new(
            code,
            err_code,
            err.to_string(),
            err.is_retryable(),
            err.reason(),
        ))
    }

    /// Builds an envelope from a backend [`ReadError`].
    pub fn from_read_error(err: ReadError) -> Self {
        let (code, err_code, required_bytes) = match err {
            ReadError::InvalidRequest => (400, ERR_CODE_INVALID_REQUEST, None),
            ReadError::InvalidCursor => (400, ERR_CODE_INVALID_CURSOR, None),
            ReadError::HistoryUnavailable => (410, ERR_CODE_HISTORY_UNAVAILABLE, None),
            ReadError::Unavailable | ReadError::OutOfReach { .. } => {
                (503, ERR_CODE_TEMPORARY_UNAVAILABLE, None)
            }
            ReadError::TooLarge { required } => (413, ERR_CODE_TOO_LARGE, Some(required)),
        };
        let mut error = ErrorBody::new(
            code,
            err_code,
            err.to_string(),
            err.is_retryable(),
            err.reason(),
        );
        error.required_bytes = required_bytes;
        Self::from_body(error)
    }

    /// Builds an envelope from a backend [`AdminError`].
    pub fn from_admin_error(err: AdminError) -> Self {
        match err {
            AdminError::NotReady => Self::from_body(ErrorBody::new(
                503,
                ERR_CODE_TEMPORARY_UNAVAILABLE,
                err.to_string(),
                true,
                "not_ready",
            )),
            AdminError::NotAdmin => Self::from_body(ErrorBody::new(
                403,
                ERR_CODE_PERMISSION_DENIED,
                err.to_string(),
                false,
                "permission_denied",
            )),
            AdminError::TooLarge => Self::from_body(ErrorBody::new(
                413,
                ERR_CODE_TOO_LARGE,
                err.to_string(),
                false,
                "too_large",
            )),
            AdminError::NotReached { node } => {
                let mut error = ErrorBody::new(
                    503,
                    ERR_CODE_TEMPORARY_UNAVAILABLE,
                    format!(
                        "node {node} counts as up but did not answer; nothing was proposed; try again after a few seconds"
                    ),
                    true,
                    "node_not_reached",
                );
                error.node = Some(node.0);
                Self::from_body(error)
            }
            AdminError::UnknownOutcome => Self::from_body(ErrorBody::new(
                504,
                ERR_CODE_UNKNOWN_OUTCOME,
                err.to_string(),
                false,
                "unknown_outcome",
            )),
        }
    }

    /// Builds an envelope from a registry [`Rejected`] outcome.
    pub fn from_rejected(rejected: Rejected) -> Self {
        let (code, err_code, retryable, reason, description) = match rejected {
            Rejected::NotBootstrapped => (
                503,
                ERR_CODE_TEMPORARY_UNAVAILABLE,
                true,
                "not_bootstrapped",
                "cluster registry is not bootstrapped".to_owned(),
            ),
            Rejected::AlreadyBootstrapped => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "already_bootstrapped",
                "cluster registry is already bootstrapped".to_owned(),
            ),
            Rejected::StaleTick { seq } => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "stale_tick",
                format!("stale tick base (current seq {seq})"),
            ),
            Rejected::StaleBoot { current, .. } => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "stale_boot",
                match current {
                    Some(slot) => format!("stale boot expectation (current boot slot {})", slot.0),
                    None => "stale boot expectation (node has no active boot)".to_owned(),
                },
            ),
            Rejected::NonceConflict => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "nonce_conflict",
                "request id or nonce reused with different parameters".to_owned(),
            ),
            Rejected::VersionTooOld { need } => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "version_too_old",
                format!("binary version too old (need cluster version {need})"),
            ),
            Rejected::StaleIncarnation { current } => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "stale_incarnation",
                match current {
                    Some(slot) => format!("incarnation is stale (current boot slot {})", slot.0),
                    None => "incarnation is stale (node has no active boot)".to_owned(),
                },
            ),
            Rejected::NotPermitted => (
                403,
                ERR_CODE_PERMISSION_DENIED,
                false,
                "permission_denied",
                "command not permitted by registry".to_owned(),
            ),
            Rejected::Invalid => (
                400,
                ERR_CODE_INVALID_REQUEST,
                false,
                "invalid_request",
                "registry rejected command as invalid".to_owned(),
            ),
            Rejected::TokenRefused => (
                403,
                ERR_CODE_PERMISSION_DENIED,
                false,
                "token_refused",
                "join token refused".to_owned(),
            ),
            Rejected::RetryAfter { registry_ms } => (
                503,
                ERR_CODE_TEMPORARY_UNAVAILABLE,
                true,
                "temporarily_unavailable",
                format!("retry after registry time {registry_ms} ms"),
            ),
            Rejected::NotReady { node } => (
                503,
                ERR_CODE_TEMPORARY_UNAVAILABLE,
                true,
                "node_not_ready",
                format!("node {node} is not up and ready"),
            ),
            Rejected::UnknownNode => (
                404,
                ERR_CODE_INVALID_REQUEST,
                false,
                "not_found",
                "unknown node".to_owned(),
            ),
            Rejected::UnknownEpoch => (
                404,
                ERR_CODE_INVALID_REQUEST,
                false,
                "not_found",
                "unknown epoch".to_owned(),
            ),
            Rejected::WrongState { phase, version } => {
                let phase_name = crate::admin::phase_str(phase);
                let desc = match version {
                    Some(v) => format!(
                        "epoch is in phase {phase_name} (decision version {v}); command does not apply to this state"
                    ),
                    None => format!(
                        "epoch is in phase {phase_name}; command does not apply to this state"
                    ),
                };
                (409, ERR_CODE_CONFLICT, false, "wrong_state", desc)
            }
            Rejected::NotMember { node } => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "not_member",
                format!("node {node} is not a member of this epoch"),
            ),
            Rejected::IncompleteEvidence { missing } => {
                let ids: Vec<String> = missing.iter().map(|n| n.0.to_string()).collect();
                (
                    409,
                    ERR_CODE_CONFLICT,
                    false,
                    "incomplete_evidence",
                    format!(
                        "command requires evidence from missing nodes [{}]",
                        ids.join(",")
                    ),
                )
            }
            Rejected::Contradiction { node } => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "contradiction",
                format!("evidence for node {node} contradicts recorded epoch state"),
            ),
            Rejected::InsufficientCopies { range, have, need } => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "insufficient_copies",
                format!(
                    "insufficient verified copies for range {range} (have {have}, need {need})"
                ),
            ),
            Rejected::StopRequired => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "stop_required",
                "the old sequencer must be known to have stopped before giving up records (it could still acknowledge records); first make sure that process no longer runs, then run `autobus shard confirm-stop`".to_owned(),
            ),
            Rejected::Exhausted => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "exhausted",
                "identifier or version space exhausted".to_owned(),
            ),
            Rejected::ReviewChanged { now } => {
                let loss_infos: Vec<LossRangeInfo> = now
                    .losses
                    .iter()
                    .copied()
                    .map(LossRangeInfo::from)
                    .collect();
                let losses_str = loss_infos
                    .iter()
                    .map(|l| match l.last {
                        Some(last) => format!("{}:{last}", l.first),
                        None => format!("{}:end", l.first),
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                let mut error = ErrorBody::new(
                    409,
                    ERR_CODE_CONFLICT,
                    format!(
                        "epoch review changed (current derived end={}, losses=[{losses_str}])",
                        now.end.get()
                    ),
                    false,
                    "review_changed",
                );
                error.end = Some(now.end.get());
                error.losses = Some(loss_infos);
                return Self::from_body(error);
            }
            Rejected::ChangePending => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "change_pending",
                "a voter reconfiguration is already pending".to_owned(),
            ),
            Rejected::Changed { current } => {
                let mut error = ErrorBody::new(
                    409,
                    ERR_CODE_CONFLICT,
                    format!(
                        "state changed since expected slot (expect slot {} now)",
                        current.0
                    ),
                    false,
                    "changed",
                );
                error.current_slot = Some(current.0);
                return Self::from_body(error);
            }
            Rejected::Unsafe { concerns } => {
                let infos: Vec<ConcernInfo> = concerns.into_iter().map(ConcernInfo::from).collect();
                let description = if infos.is_empty() {
                    "command rejected as unsafe".to_owned()
                } else {
                    infos
                        .iter()
                        .map(|c| c.description.as_str())
                        .collect::<Vec<_>>()
                        .join("; ")
                };
                let mut error =
                    ErrorBody::new(409, ERR_CODE_CONFLICT, description, false, "unsafe");
                error.concerns = Some(infos);
                return Self::from_body(error);
            }
            Rejected::NodeIs { state } => {
                let state_name = crate::admin::node_state_str(state);
                let description = match state {
                    NodeState::Active => {
                        "node is active; from active, a node can be drained or blocked"
                    }
                    NodeState::Draining => {
                        "node is draining; from draining, a node can be undrained, blocked, or removed once its shards have left"
                    }
                    NodeState::Blocked => {
                        "node is blocked; from blocked, a node can be unblocked or removed"
                    }
                    NodeState::Removed => {
                        "node is removed; a removed node cannot change state and can return only by joining as a new node"
                    }
                };
                let mut error =
                    ErrorBody::new(409, ERR_CODE_CONFLICT, description, false, "node_is");
                error.node_state = Some(state_name.to_owned());
                return Self::from_body(error);
            }
            Rejected::StillVotes => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "still_votes",
                "node still votes (or is part of a pending voter change); demote it first"
                    .to_owned(),
            ),
            Rejected::StillAssigned { shards } => {
                let noun = if shards == 1 { "shard" } else { "shards" };
                let mut error = ErrorBody::new(
                    409,
                    ERR_CODE_CONFLICT,
                    format!(
                        "node is still assigned to open or unrecovered epochs on {shards} {noun}; drain or block it and wait for them to finish"
                    ),
                    false,
                    "still_assigned",
                );
                error.shards = Some(shards);
                return Self::from_body(error);
            }
            Rejected::StaleReport { seq } => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "stale_report",
                format!("stale liveness report (current seq {seq})"),
            ),
            Rejected::Trimmed { floor } => (
                410,
                ERR_CODE_HISTORY_UNAVAILABLE,
                false,
                "trimmed",
                format!("epoch is trimmed (shard floor {floor})"),
            ),
            // Only nodes and seeds ask for what these refuse.
            Rejected::Rebound { replica, .. } => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "rebound",
                format!("the node has consensus member ID {} now", replica.0),
            ),
            Rejected::StillRuns => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "still_runs",
                "the node counts as up; stop it first".to_owned(),
            ),
            Rejected::GrantUsed => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "grant_used",
                "this grant of an admin key was used before".to_owned(),
            ),
            Rejected::NotVoter => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "not_voter",
                "the node does not vote".to_owned(),
            ),
            Rejected::LastAdmin => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "last_admin",
                "cannot revoke or remove admin permission from the last active admin key; add another admin key first (cannot be overridden with force)".to_owned(),
            ),
            Rejected::NodesTooOld { nodes } => {
                let parts: Vec<String> = nodes
                    .iter()
                    .map(|(id, max)| match max {
                        Some(v) => format!("node {} (max cluster version {v})", id.0),
                        None => format!("node {} (not booted)", id.0),
                    })
                    .collect();
                let description = if parts.is_empty() {
                    "some nodes cannot follow the target cluster version".to_owned()
                } else {
                    format!(
                        "nodes cannot follow the target cluster version: {}",
                        parts.join(", ")
                    )
                };
                let mut error = ErrorBody::new(
                    409,
                    ERR_CODE_CONFLICT,
                    description,
                    false,
                    "nodes_too_old",
                );
                error.old_nodes = Some(
                    nodes
                        .into_iter()
                        .map(|(id, max_cluster_version)| OldNodeInfo {
                            node_id: id.0,
                            max_cluster_version,
                        })
                        .collect(),
                );
                return Self::from_body(error);
            }
            Rejected::VersionOver { now } => {
                let mut error = ErrorBody::new(
                    409,
                    ERR_CODE_CONFLICT,
                    format!(
                        "cluster is already at version {now}, past the requested target version"
                    ),
                    false,
                    "version_over",
                );
                error.cluster_version = Some(now);
                return Self::from_body(error);
            }
        };
        Self::from_body(ErrorBody::new(
            code,
            err_code,
            description,
            retryable,
            reason,
        ))
    }

    /// Builds a 503 envelope when a `NODE.UPDATE` URL dial-back check failed
    /// because nobody holding `node`'s key answered at the new URL.
    pub fn node_url_not_reached(node: NodeId) -> Self {
        let mut error = ErrorBody::new(
            503,
            ERR_CODE_TEMPORARY_UNAVAILABLE,
            format!(
                "nobody with the key of node {node} answered at the new URL; nothing was proposed"
            ),
            true,
            "node_not_reached",
        );
        error.node = Some(node.0);
        Self::from_body(error)
    }

    /// Builds a 409 envelope when a destroyed-node force-end plan names a node
    /// that is currently up in the registry view.
    pub fn node_is_up(node: NodeId) -> Self {
        Self::from_body(ErrorBody::new(
            409,
            ERR_CODE_CONFLICT,
            format!(
                "node {} is currently up in the registry view and may still answer; cannot build a destroyed-node plan for a live node",
                node.0
            ),
            false,
            "node_is_up",
        ))
    }

    /// Builds a non-retryable refusal envelope when a `TokenCreate` command
    /// applied at or after its own `expires_ms`.
    pub fn token_expired() -> Self {
        Self::from_body(ErrorBody::new(
            409,
            ERR_CODE_CONFLICT,
            "token expiry had already passed when the command applied",
            false,
            "token_expired",
        ))
    }

    /// Builds a 403 permission-denied envelope for a refused publish carrying a
    /// reply subject.
    pub fn permission_denied(description: impl Into<String>) -> Self {
        Self::from_body(ErrorBody::new(
            403,
            ERR_CODE_PERMISSION_DENIED,
            description,
            false,
            "permission_denied",
        ))
    }

    /// Builds a 503 temporary unavailability envelope when ingress is not ready.
    pub fn ingress_not_ready() -> Self {
        Self::from_body(ErrorBody::new(
            503,
            ERR_CODE_TEMPORARY_UNAVAILABLE,
            "ingress is not ready",
            true,
            "ingress_not_ready",
        ))
    }

    /// Builds a 501 envelope for unimplemented `$AB.API.*` subjects.
    pub fn unsupported(description: impl Into<String>) -> Self {
        Self::from_body(ErrorBody::new(
            501,
            ERR_CODE_UNSUPPORTED,
            description,
            false,
            "unsupported",
        ))
    }

    /// Builds a 400 invalid-request envelope.
    pub fn invalid_request(description: impl Into<String>) -> Self {
        Self::from_body(ErrorBody::new(
            400,
            ERR_CODE_INVALID_REQUEST,
            description,
            false,
            "invalid_request",
        ))
    }

    /// Builds a 404 not-found envelope.
    pub fn not_found(description: impl Into<String>) -> Self {
        Self::from_body(ErrorBody::new(
            404,
            ERR_CODE_INVALID_REQUEST,
            description,
            false,
            "not_found",
        ))
    }

    /// Builds a 413 payload-too-large envelope reporting the required limit.
    pub fn too_large(description: impl Into<String>, required_bytes: u64) -> Self {
        let mut error = ErrorBody::new(413, ERR_CODE_TOO_LARGE, description, false, "too_large");
        error.required_bytes = Some(required_bytes);
        Self::from_body(error)
    }

    /// Builds a 500 internal-error envelope.
    pub fn internal(description: impl Into<String>) -> Self {
        Self::from_body(ErrorBody::new(
            500,
            ERR_CODE_INTERNAL,
            description,
            false,
            "internal_error",
        ))
    }

    /// Serializes this envelope to JSON bytes.
    pub fn to_json_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("ErrorEnvelope serialization cannot fail")
    }
}

/// JSON reply to `$AB.API.PUB.INFO.<queue>`.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct PublishInfoResponse {
    /// Active recovery generation (32 lowercase hex chars).
    pub generation: String,
    /// Shard assigned to the queue.
    pub shard: u32,
    /// Active epoch, or `null` when unassigned.
    pub epoch: Option<u32>,
    /// Effective deduplication window in milliseconds.
    pub dedup_window_ms: u64,
    /// Whether the shard currently accepts publishes.
    pub ready: bool,
    /// Whether the shard currently accepts ID-bearing publishes.
    pub id_ready: bool,
    /// Maximum client message size (headers plus payload).
    pub max_payload: u32,
    /// Per-admission queuing budget in milliseconds.
    pub admission_budget_ms: u64,
}

impl From<PublishInfo> for PublishInfoResponse {
    fn from(info: PublishInfo) -> Self {
        Self {
            generation: info.generation.to_string(),
            shard: info.shard.0,
            epoch: info.epoch.map(Epoch::get),
            dedup_window_ms: info.dedup_window_ms,
            ready: info.ready,
            id_ready: info.id_ready,
            max_payload: info.max_payload,
            admission_budget_ms: info.admission_budget_ms,
        }
    }
}

/// JSON request payload sent to `$AB.API.READ.<queue>`.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadRequestPayload {
    /// Exclusive starting cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<String>,
    /// Inclusive starting RFC 3339 timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_time: Option<String>,
    /// Start at the released tip.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tail: Option<bool>,
    /// Maximum number of records and gaps to return.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub batch: Option<u32>,
    /// Maximum total bytes (including delivery headers and gaps) to return.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    /// Follow wait in milliseconds (`0` returns immediately).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wait_ms: Option<u64>,
}

impl ReadRequestPayload {
    /// Parses a raw request body (empty body means all defaults) and converts
    /// it into a validated [`ReadRequest`], applying edge caps derived from
    /// `limits` and the server's active `max_payload`.
    pub fn parse_and_validate(
        raw: &[u8],
        queue: QueueName,
        limits: &EdgeLimits,
        max_payload: u32,
    ) -> Result<ReadRequest, ReadError> {
        let payload: Self = if raw.is_empty() {
            Self::default()
        } else {
            serde_json::from_slice(raw).map_err(|_| ReadError::InvalidRequest)?
        };
        payload.into_read_request(queue, limits, max_payload)
    }

    /// Validates selectors and limits and constructs a [`ReadRequest`].
    pub fn into_read_request(
        self,
        queue: QueueName,
        limits: &EdgeLimits,
        max_payload: u32,
    ) -> Result<ReadRequest, ReadError> {
        let tail_selected = self.tail == Some(true);
        let selectors = usize::from(self.after.is_some())
            + usize::from(self.start_time.is_some())
            + usize::from(tail_selected);
        if selectors > 1 {
            return Err(ReadError::InvalidRequest);
        }

        let start = if let Some(cursor_str) = self.after {
            let cursor: Cursor = cursor_str.parse().map_err(|_| ReadError::InvalidCursor)?;
            ReadStart::After(cursor)
        } else if let Some(time_str) = self.start_time {
            let ms = parse_rfc3339_ceil_ms(&time_str).map_err(|_| ReadError::InvalidRequest)?;
            ReadStart::Time(ms)
        } else if tail_selected {
            ReadStart::Tail
        } else {
            ReadStart::Oldest
        };

        let max_items = match self.batch {
            Some(0) => return Err(ReadError::InvalidRequest),
            Some(n) => n.min(limits.max_read_batch),
            None => limits.default_read_batch,
        };
        let effective_max_bytes = limits.effective_max_read_bytes(max_payload);
        let max_bytes = match self.max_bytes {
            Some(0) => return Err(ReadError::InvalidRequest),
            Some(n) => n.min(effective_max_bytes),
            None => limits.effective_default_read_bytes(max_payload),
        };
        let wait_ms = self.wait_ms.unwrap_or(0).min(limits.max_read_wait_ms);

        Ok(ReadRequest {
            queue,
            start,
            max_items,
            max_bytes,
            wait_ms,
        })
    }
}

/// Helper to build a publish error envelope for edge-detected invalid publish.
pub fn invalid_publish_envelope(kind: InvalidPublish) -> ErrorEnvelope {
    ErrorEnvelope::from_publish_error(PublishError::Invalid(kind))
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{GenerationId, Offset, ShardId};
    use autobus_core::position::Position;

    use super::*;

    #[test]
    fn publish_reply_omits_duplicate_when_false() {
        let generation: GenerationId = "7d91aa3f8e6d4920b65a741ac5500cef".parse().expect("valid");
        let pos = Position::new(
            generation,
            Epoch::new(7).expect("epoch"),
            Offset::new(42).expect("offset"),
        )
        .expect("pos");
        let reply = PublishReply::from(PublishAck {
            shard: ShardId(17),
            position: pos,
            duplicate: false,
        });
        let json = serde_json::to_string(&reply).expect("json");
        assert_eq!(
            json,
            r#"{"stream":"shard-17-7d91aa3f8e6d4920b65a741ac5500cef","seq":7696581394474,"cursor":"7d91aa3f8e6d4920b65a741ac5500cef:7:42"}"#
        );

        let dup = PublishReply::from(PublishAck {
            shard: ShardId(17),
            position: pos,
            duplicate: true,
        });
        let dup_json = serde_json::to_string(&dup).expect("json");
        assert!(dup_json.contains(r#""duplicate":true"#));
    }

    #[test]
    fn error_envelopes_preserve_10008_and_required_bytes() {
        let env = ErrorEnvelope::from_publish_error(PublishError::RecoveryInProgress);
        assert_eq!(env.error.code, 503);
        assert_eq!(env.error.err_code, 10008);
        assert!(env.error.retryable);
        assert_eq!(env.error.reason, "recovery_in_progress");

        let ambig = ErrorEnvelope::from_publish_error(PublishError::UnknownOutcome);
        assert_eq!(ambig.error.code, 504);
        assert!(!ambig.error.retryable);
        assert_eq!(ambig.error.reason, "unknown_outcome");

        let too_big = ErrorEnvelope::from_read_error(ReadError::TooLarge { required: 4096 });
        assert_eq!(too_big.error.code, 413);
        assert_eq!(too_big.error.required_bytes, Some(4096));

        // Minimal JetStream error without an Autobus reason field still parses.
        let minimal = r#"{"error":{"code":503,"err_code":10008,"description":"recovery in progress","retryable":true}}"#;
        let parsed: ErrorEnvelope = serde_json::from_str(minimal).expect("minimal envelope");
        assert_eq!(parsed.error.err_code, 10008);
        assert!(parsed.error.retryable);
        assert!(parsed.error.reason.is_empty());
    }

    #[test]
    fn read_request_payload_rejects_conflicting_selectors_and_zero_limits() {
        let queue = QueueName::new("orders").expect("valid");
        let limits = EdgeLimits::default();
        let max_payload = 1024 * 1024;

        let empty =
            ReadRequestPayload::parse_and_validate(b"", queue.clone(), &limits, max_payload)
                .expect("empty defaults");
        assert_eq!(empty.start, ReadStart::Oldest);
        assert_eq!(empty.max_items, limits.default_read_batch);
        assert_eq!(
            empty.max_bytes,
            limits.effective_default_read_bytes(max_payload)
        );
        assert!(empty.max_bytes > u64::from(max_payload) + limits.max_header_bytes as u64);

        // Explicit caller limit stays verbatim (within the server cap).
        let explicit = ReadRequestPayload::parse_and_validate(
            br#"{"max_bytes":1048576}"#,
            queue.clone(),
            &limits,
            max_payload,
        )
        .expect("explicit limit");
        assert_eq!(explicit.max_bytes, 1_048_576);

        // Server default and cap grow automatically with active max_payload and max_header_bytes.
        let big_limits = EdgeLimits {
            max_header_bytes: 64 * 1024,
            ..EdgeLimits::default()
        };
        let big_payload = 8 * 1024 * 1024;
        let scaled =
            ReadRequestPayload::parse_and_validate(b"{}", queue.clone(), &big_limits, big_payload)
                .expect("scaled defaults");
        assert_eq!(
            scaled.max_bytes,
            big_limits.effective_default_read_bytes(big_payload)
        );
        assert!(scaled.max_bytes > u64::from(big_payload) + 64 * 1024);

        let both = br#"{"tail":true,"start_time":"2026-01-01T00:00:00Z"}"#;
        assert_eq!(
            ReadRequestPayload::parse_and_validate(both, queue.clone(), &limits, max_payload),
            Err(ReadError::InvalidRequest)
        );

        let zero_batch = br#"{"batch":0}"#;
        assert_eq!(
            ReadRequestPayload::parse_and_validate(zero_batch, queue.clone(), &limits, max_payload),
            Err(ReadError::InvalidRequest)
        );

        let bad_cursor = br#"{"after":"not-a-cursor"}"#;
        assert_eq!(
            ReadRequestPayload::parse_and_validate(bad_cursor, queue, &limits, max_payload),
            Err(ReadError::InvalidCursor)
        );
    }

    #[test]
    fn from_rejected_maps_stop_and_recovery_rejections_actionably() {
        use autobus_core::id::{NodeId, Slot};
        use autobus_core::registry::Phase;

        let open = ErrorEnvelope::from_rejected(Rejected::WrongState {
            phase: Phase::Open,
            version: None,
        });
        assert_eq!(open.error.code, 409);
        assert_eq!(open.error.err_code, ERR_CODE_CONFLICT);
        assert!(!open.error.retryable);
        assert_eq!(open.error.reason, "wrong_state");
        assert!(open.error.description.contains("open"));

        let decided = ErrorEnvelope::from_rejected(Rejected::WrongState {
            phase: Phase::Decided,
            version: Some(3),
        });
        assert_eq!(decided.error.reason, "wrong_state");
        assert!(decided.error.description.contains("decided"));
        assert!(decided.error.description.contains("version 3"));

        let not_member = ErrorEnvelope::from_rejected(Rejected::NotMember { node: NodeId(7) });
        assert_eq!(not_member.error.code, 409);
        assert_eq!(not_member.error.err_code, ERR_CODE_CONFLICT);
        assert!(!not_member.error.retryable);
        assert_eq!(not_member.error.reason, "not_member");
        assert!(not_member.error.description.contains('7'));

        let contradiction =
            ErrorEnvelope::from_rejected(Rejected::Contradiction { node: NodeId(9) });
        assert_eq!(contradiction.error.code, 409);
        assert_eq!(contradiction.error.err_code, ERR_CODE_CONFLICT);
        assert!(!contradiction.error.retryable);
        assert_eq!(contradiction.error.reason, "contradiction");
        assert!(contradiction.error.description.contains('9'));

        let stale = ErrorEnvelope::from_rejected(Rejected::StaleIncarnation {
            current: Some(Slot(55)),
        });
        assert_eq!(stale.error.code, 409);
        assert!(!stale.error.retryable);
        assert_eq!(stale.error.reason, "stale_incarnation");
        assert!(stale.error.description.contains("55"));

        let not_bootstrapped = ErrorEnvelope::from_rejected(Rejected::NotBootstrapped);
        assert_eq!(not_bootstrapped.error.code, 503);
        assert_eq!(
            not_bootstrapped.error.err_code,
            ERR_CODE_TEMPORARY_UNAVAILABLE
        );
        assert!(not_bootstrapped.error.retryable);
        assert_eq!(not_bootstrapped.error.reason, "not_bootstrapped");

        let stop_req = ErrorEnvelope::from_rejected(Rejected::StopRequired);
        assert_eq!(stop_req.error.code, 409);
        assert!(!stop_req.error.retryable);
        assert_eq!(stop_req.error.reason, "stop_required");
        assert!(!stop_req.error.description.contains("has loss"));
        assert!(
            stop_req
                .error
                .description
                .contains("could still acknowledge records")
        );
        assert!(stop_req.error.description.contains("no longer runs"));
        assert!(stop_req.error.description.contains("confirm-stop"));
        assert!(stop_req.error.end.is_none());
        assert!(stop_req.error.losses.is_none());

        use autobus_core::range::{LossRange, OffsetRange};
        use autobus_core::registry::ReviewedEnd;
        let rc_clean = ErrorEnvelope::from_rejected(Rejected::ReviewChanged {
            now: ReviewedEnd {
                end: Offset::new(4).expect("4"),
                losses: Vec::new(),
            },
        });
        assert_eq!(rc_clean.error.code, 409);
        assert_eq!(rc_clean.error.reason, "review_changed");
        assert!(!rc_clean.error.retryable);
        assert_eq!(
            rc_clean.error.description,
            "epoch review changed (current derived end=4, losses=[])"
        );
        assert_eq!(rc_clean.error.end, Some(4));
        assert_eq!(rc_clean.error.losses, Some(Vec::new()));
        let rc_clean_json = serde_json::to_string(&rc_clean).expect("json");
        assert!(rc_clean_json.contains(r#""end":4,"losses":[]"#));

        let rc_holed = ErrorEnvelope::from_rejected(Rejected::ReviewChanged {
            now: ReviewedEnd {
                end: Offset::new(4).expect("4"),
                losses: vec![
                    LossRange::bounded(
                        OffsetRange::new(Offset::new(1).expect("1"), Offset::new(1).expect("1"))
                            .expect("1:1"),
                    ),
                    LossRange::unknown_tail(Offset::new(5).expect("5")).expect("5:end"),
                ],
            },
        });
        assert_eq!(
            rc_holed.error.description,
            "epoch review changed (current derived end=4, losses=[1:1,5:end])"
        );
        assert_eq!(rc_holed.error.end, Some(4));
        assert_eq!(
            rc_holed.error.losses,
            Some(vec![
                LossRangeInfo {
                    first: 1,
                    last: Some(1),
                },
                LossRangeInfo {
                    first: 5,
                    last: None,
                },
            ])
        );
        let rc_holed_json = serde_json::to_string(&rc_holed).expect("json");
        assert!(rc_holed_json.contains(r#""end":4,"losses":[{"first":1,"last":1},{"first":5}]"#));

        use autobus_core::id::GenerationId;
        use autobus_core::position::LogPoint;
        let floor = LogPoint {
            generation: GenerationId([0xaa; 16]),
            epoch: Epoch::new(3).expect("epoch 3"),
            offset: Offset::new(12).expect("offset 12"),
        };
        let trimmed = ErrorEnvelope::from_rejected(Rejected::Trimmed { floor });
        assert_eq!(trimmed.error.code, 410);
        assert_eq!(trimmed.error.err_code, ERR_CODE_HISTORY_UNAVAILABLE);
        assert!(!trimmed.error.retryable);
        assert_eq!(trimmed.error.reason, "trimmed");
        assert!(trimmed.error.description.contains("trimmed"));
        assert!(trimmed.error.description.contains(&floor.to_string()));
        assert!(!trimmed.error.description.contains("unknown"));
    }

    #[test]
    fn from_rejected_maps_changed_and_every_unsafe_concern() {
        use autobus_core::id::Slot;
        use autobus_core::registry::Concern;

        let changed = ErrorEnvelope::from_rejected(Rejected::Changed { current: Slot(77) });
        assert_eq!(changed.error.code, 409);
        assert_eq!(changed.error.err_code, ERR_CODE_CONFLICT);
        assert!(!changed.error.retryable);
        assert_eq!(changed.error.reason, "changed");
        assert_eq!(changed.error.current_slot, Some(77));
        assert!(changed.error.concerns.is_none());
        assert!(changed.error.description.contains("77"));
        let changed_json = serde_json::to_string(&changed).expect("changed json");
        assert!(changed_json.contains(r#""current_slot":77"#));
        let changed_rt: ErrorEnvelope = serde_json::from_str(&changed_json).expect("round-trip");
        assert_eq!(changed_rt, changed);

        let all_concerns = vec![
            Concern::TooFewStores { left: 2, need: 3 },
            Concern::NoSequencer,
            Concern::NoMajority { left: 1, need: 2 },
            Concern::Replication { now: 3 },
            Concern::ShorterRetention { now_ms: 86_400_000 },
            Concern::Unfinished { shards: 2 },
            Concern::HidesLastCopy { shards: 1 },
            Concern::TakesLastCopy { shards: 3 },
            Concern::HasCopies {
                shards: 4,
                left: 2,
                for_ms: Some(7_200_000),
            },
            Concern::HasCopies {
                shards: 2,
                left: 1,
                for_ms: Some(300_000),
            },
            Concern::HasCopies {
                shards: 1,
                left: 0,
                for_ms: None,
            },
        ];
        let unsafe_env = ErrorEnvelope::from_rejected(Rejected::Unsafe {
            concerns: all_concerns,
        });
        assert_eq!(unsafe_env.error.code, 409);
        assert_eq!(unsafe_env.error.err_code, ERR_CODE_CONFLICT);
        assert!(!unsafe_env.error.retryable);
        assert_eq!(unsafe_env.error.reason, "unsafe");
        assert!(unsafe_env.error.current_slot.is_none());

        let concerns = unsafe_env.error.concerns.as_ref().expect("concerns");
        assert_eq!(concerns.len(), 11);

        assert_eq!(concerns[0].kind, "too_few_stores");
        assert!(concerns[0].forceable);
        assert_eq!(concerns[0].left, Some(2));
        assert_eq!(concerns[0].need, Some(3));
        assert!(concerns[0].description.contains('2') && concerns[0].description.contains('3'));
        assert!(concerns[0].description.contains("force"));

        assert_eq!(concerns[1].kind, "no_sequencer");
        assert!(concerns[1].forceable);
        assert!(concerns[1].left.is_none() && concerns[1].need.is_none());
        assert!(concerns[1].description.contains("sequencer"));
        assert!(concerns[1].description.contains("force"));

        assert_eq!(concerns[2].kind, "no_majority");
        assert!(!concerns[2].forceable);
        assert_eq!(concerns[2].left, Some(1));
        assert_eq!(concerns[2].need, Some(2));
        assert!(concerns[2].description.contains('1') && concerns[2].description.contains('2'));
        assert!(concerns[2].description.contains("cannot be overridden"));

        assert_eq!(concerns[3].kind, "replication");
        assert!(concerns[3].forceable);
        assert_eq!(concerns[3].current, Some(3));
        assert!(concerns[3].description.contains('3'));
        assert!(concerns[3].description.contains("force"));

        assert_eq!(concerns[4].kind, "shorter_retention");
        assert!(concerns[4].forceable);
        assert_eq!(concerns[4].current_ms, Some(86_400_000));
        assert!(concerns[4].description.contains("86400000"));
        assert!(concerns[4].description.contains("force"));

        assert_eq!(concerns[5].kind, "unfinished");
        assert!(concerns[5].forceable);
        assert_eq!(concerns[5].shards, Some(2));
        assert!(concerns[5].description.contains("2 shards"));
        assert!(concerns[5].description.contains("force"));

        assert_eq!(concerns[6].kind, "hides_last_copy");
        assert!(concerns[6].forceable);
        assert_eq!(concerns[6].shards, Some(1));
        assert!(concerns[6].description.contains("1 shard"));
        assert!(concerns[6].description.contains("blocked"));
        assert!(concerns[6].description.contains("force"));

        assert_eq!(concerns[7].kind, "takes_last_copy");
        assert!(!concerns[7].forceable);
        assert_eq!(concerns[7].shards, Some(3));
        assert!(concerns[7].description.contains("3 shards"));
        assert!(concerns[7].description.contains("cannot be overridden"));

        assert_eq!(concerns[8].kind, "has_copies");
        assert!(concerns[8].forceable);
        assert_eq!(concerns[8].shards, Some(4));
        assert_eq!(concerns[8].left, Some(2));
        assert_eq!(concerns[8].for_ms, Some(7_200_000));
        assert!(concerns[8].description.contains("4 shards"));
        assert!(concerns[8].description.contains("at least 2 copies"));
        assert!(concerns[8].description.contains("7200000 ms"));
        assert!(concerns[8].description.contains("force"));

        assert_eq!(concerns[9].kind, "has_copies");
        assert!(concerns[9].forceable);
        assert_eq!(concerns[9].shards, Some(2));
        assert_eq!(concerns[9].left, Some(1));
        assert_eq!(concerns[9].for_ms, Some(300_000));
        assert!(concerns[9].description.contains("2 shards"));
        assert!(concerns[9].description.contains("only 1 copy"));
        assert!(
            concerns[9]
                .description
                .contains("one more failure loses it")
        );
        assert!(concerns[9].description.contains("300000 ms"));

        assert_eq!(concerns[10].kind, "has_copies");
        assert!(concerns[10].forceable);
        assert_eq!(concerns[10].shards, Some(1));
        assert_eq!(concerns[10].left, Some(0));
        assert_eq!(concerns[10].for_ms, None);
        assert!(concerns[10].description.contains("0 copies"));
        assert!(concerns[10].description.contains("no copy left"));
        assert!(concerns[10].description.contains("no time is known"));
        assert!(concerns[10].description.contains("no open epoch"));
        assert!(
            concerns[10]
                .description
                .contains("go only once the shard has one again")
        );

        for c in concerns {
            assert!(unsafe_env.error.description.contains(&c.description));
        }

        let unsafe_json = serde_json::to_string(&unsafe_env).expect("unsafe json");
        let unsafe_rt: ErrorEnvelope = serde_json::from_str(&unsafe_json).expect("round-trip");
        assert_eq!(unsafe_rt, unsafe_env);

        for (state, name, lead_hint) in [
            (NodeState::Active, "active", "drained or blocked"),
            (
                NodeState::Draining,
                "draining",
                "undrained, blocked, or removed",
            ),
            (NodeState::Blocked, "blocked", "unblocked or removed"),
            (NodeState::Removed, "removed", "joining as a new node"),
        ] {
            let env = ErrorEnvelope::from_rejected(Rejected::NodeIs { state });
            assert_eq!(env.error.code, 409);
            assert_eq!(env.error.err_code, ERR_CODE_CONFLICT);
            assert!(!env.error.retryable);
            assert_eq!(env.error.reason, "node_is");
            assert_eq!(env.error.node_state.as_deref(), Some(name));
            assert!(env.error.description.contains(name));
            assert!(env.error.description.contains(lead_hint));
            let json = serde_json::to_string(&env).expect("node_is json");
            let rt: ErrorEnvelope = serde_json::from_str(&json).expect("round-trip");
            assert_eq!(rt, env);
        }

        let votes = ErrorEnvelope::from_rejected(Rejected::StillVotes);
        assert_eq!(votes.error.code, 409);
        assert_eq!(votes.error.err_code, ERR_CODE_CONFLICT);
        assert!(!votes.error.retryable);
        assert_eq!(votes.error.reason, "still_votes");
        assert!(votes.error.description.contains("demote it first"));

        let assigned = ErrorEnvelope::from_rejected(Rejected::StillAssigned { shards: 7 });
        assert_eq!(assigned.error.code, 409);
        assert_eq!(assigned.error.err_code, ERR_CODE_CONFLICT);
        assert!(!assigned.error.retryable);
        assert_eq!(assigned.error.reason, "still_assigned");
        assert_eq!(assigned.error.shards, Some(7));
        assert!(assigned.error.description.contains("7 shards"));
        assert!(
            assigned
                .error
                .description
                .contains("drain or block it and wait")
        );
        let assigned_json = serde_json::to_string(&assigned).expect("still_assigned json");
        let assigned_rt: ErrorEnvelope = serde_json::from_str(&assigned_json).expect("round-trip");
        assert_eq!(assigned_rt, assigned);

        let not_reached = ErrorEnvelope::from_admin_error(AdminError::NotReached {
            node: autobus_core::id::NodeId(3),
        });
        assert_eq!(not_reached.error.code, 503);
        assert_eq!(not_reached.error.err_code, ERR_CODE_TEMPORARY_UNAVAILABLE);
        assert!(not_reached.error.retryable);
        assert_eq!(not_reached.error.reason, "node_not_reached");
        assert_eq!(not_reached.error.node, Some(3));
        assert!(not_reached.error.description.contains("node 3"));
        assert!(
            not_reached
                .error
                .description
                .contains("nothing was proposed")
        );
        assert!(not_reached.error.description.contains("try again"));
        let nr_json = serde_json::to_string(&not_reached).expect("node_not_reached json");
        let nr_rt: ErrorEnvelope = serde_json::from_str(&nr_json).expect("round-trip");
        assert_eq!(nr_rt, not_reached);

        let url_nr = ErrorEnvelope::node_url_not_reached(autobus_core::id::NodeId(4));
        assert_eq!(url_nr.error.code, 503);
        assert!(url_nr.error.retryable);
        assert_eq!(url_nr.error.reason, "node_not_reached");
        assert_eq!(url_nr.error.node, Some(4));
        assert!(url_nr.error.description.contains("new URL"));
        assert!(url_nr.error.description.contains("key of node 4"));
        assert!(!url_nr.error.description.contains("counts as up"));

        let last_admin = ErrorEnvelope::from_rejected(Rejected::LastAdmin);
        assert_eq!(last_admin.error.code, 409);
        assert_eq!(last_admin.error.err_code, ERR_CODE_CONFLICT);
        assert!(!last_admin.error.retryable);
        assert_eq!(last_admin.error.reason, "last_admin");
        assert!(last_admin.error.description.contains("last active admin"));
        assert!(
            last_admin
                .error
                .description
                .contains("cannot be overridden with force")
        );

        let too_old = ErrorEnvelope::from_rejected(Rejected::NodesTooOld {
            nodes: vec![
                (autobus_core::id::NodeId(2), Some(1)),
                (autobus_core::id::NodeId(4), None),
            ],
        });
        assert_eq!(too_old.error.code, 409);
        assert_eq!(too_old.error.err_code, ERR_CODE_CONFLICT);
        assert!(!too_old.error.retryable);
        assert_eq!(too_old.error.reason, "nodes_too_old");
        assert!(
            too_old
                .error
                .description
                .contains("node 2 (max cluster version 1)")
        );
        assert!(too_old.error.description.contains("node 4 (not booted)"));
        assert_eq!(
            too_old.error.old_nodes,
            Some(vec![
                OldNodeInfo {
                    node_id: 2,
                    max_cluster_version: Some(1),
                },
                OldNodeInfo {
                    node_id: 4,
                    max_cluster_version: None,
                },
            ])
        );
        let too_old_json = serde_json::to_string(&too_old).expect("nodes_too_old json");
        let too_old_rt: ErrorEnvelope = serde_json::from_str(&too_old_json).expect("round-trip");
        assert_eq!(too_old_rt, too_old);

        let version_over = ErrorEnvelope::from_rejected(Rejected::VersionOver { now: 3 });
        assert_eq!(version_over.error.code, 409);
        assert_eq!(version_over.error.err_code, ERR_CODE_CONFLICT);
        assert!(!version_over.error.retryable);
        assert_eq!(version_over.error.reason, "version_over");
        assert_eq!(version_over.error.cluster_version, Some(3));
        assert!(version_over.error.description.contains("version 3"));
        let vo_json = serde_json::to_string(&version_over).expect("version_over json");
        let vo_rt: ErrorEnvelope = serde_json::from_str(&vo_json).expect("round-trip");
        assert_eq!(vo_rt, version_over);
    }
}
