//! JSON wire envelopes for publish acknowledgements, `$AB.API.PUB.INFO`,
//! `$AB.API.READ` requests and JetStream-shaped errors.
//!
//! All numeric `err_code` assignments and JSON field names live here so any
//! specification adjustment is localized to one module.

use autobus_core::id::Epoch;
use autobus_core::ingress::{
    AdminError, InvalidPublish, PublishAck, PublishError, PublishInfo, ReadError, ReadRequest,
    ReadStart,
};
use autobus_core::position::Cursor;
use autobus_core::queue::QueueName;
use autobus_core::registry::Rejected;
use serde::{Deserialize, Serialize};

use crate::admin::LossRangeInfo;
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
}

/// Nested JetStream error envelope (`{"error": {...}}`).
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ErrorEnvelope {
    /// Error details.
    pub error: ErrorBody,
}

impl ErrorEnvelope {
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
        Self {
            error: ErrorBody {
                code,
                err_code,
                description: err.to_string(),
                retryable: err.is_retryable(),
                reason: err.reason().to_owned(),
                required_bytes: None,
                end: None,
                losses: None,
            },
        }
    }

    /// Builds an envelope from a backend [`ReadError`].
    pub fn from_read_error(err: ReadError) -> Self {
        let (code, err_code, required_bytes) = match err {
            ReadError::InvalidRequest => (400, ERR_CODE_INVALID_REQUEST, None),
            ReadError::InvalidCursor => (400, ERR_CODE_INVALID_CURSOR, None),
            ReadError::HistoryUnavailable => (410, ERR_CODE_HISTORY_UNAVAILABLE, None),
            ReadError::Unavailable => (503, ERR_CODE_TEMPORARY_UNAVAILABLE, None),
            ReadError::TooLarge { required } => (413, ERR_CODE_TOO_LARGE, Some(required)),
        };
        Self {
            error: ErrorBody {
                code,
                err_code,
                description: err.to_string(),
                retryable: err.is_retryable(),
                reason: err.reason().to_owned(),
                required_bytes,
                end: None,
                losses: None,
            },
        }
    }

    /// Builds an envelope from a backend [`AdminError`].
    pub fn from_admin_error(err: AdminError) -> Self {
        let (code, err_code, retryable, reason) = match err {
            AdminError::NotReady => (503, ERR_CODE_TEMPORARY_UNAVAILABLE, true, "not_ready"),
            AdminError::NotAdmin => (403, ERR_CODE_PERMISSION_DENIED, false, "permission_denied"),
            AdminError::TooLarge => (413, ERR_CODE_TOO_LARGE, false, "too_large"),
            AdminError::UnknownOutcome => (504, ERR_CODE_UNKNOWN_OUTCOME, false, "unknown_outcome"),
        };
        Self {
            error: ErrorBody {
                code,
                err_code,
                description: err.to_string(),
                retryable,
                reason: reason.to_owned(),
                required_bytes: None,
                end: None,
                losses: None,
            },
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
            Rejected::StaleBoot { current } => (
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
                "epoch has loss and requires sequencer stop evidence first".to_owned(),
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
                let losses_str = if loss_infos.is_empty() {
                    "none".to_owned()
                } else {
                    loss_infos
                        .iter()
                        .map(|l| match l.last {
                            Some(last) => format!("{}:{last}", l.first),
                            None => format!("{}:end", l.first),
                        })
                        .collect::<Vec<_>>()
                        .join(",")
                };
                return Self {
                    error: ErrorBody {
                        code: 409,
                        err_code: ERR_CODE_CONFLICT,
                        description: format!(
                            "epoch review changed (current derived end={}, losses=[{losses_str}])",
                            now.end.get()
                        ),
                        retryable: false,
                        reason: "review_changed".to_owned(),
                        required_bytes: None,
                        end: Some(now.end.get()),
                        losses: Some(loss_infos),
                    },
                };
            }
            Rejected::ChangePending => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "change_pending",
                "a voter reconfiguration is already pending".to_owned(),
            ),
            Rejected::VotersChanged { voters } => {
                let ids: Vec<String> = voters.iter().map(|v| v.0.to_string()).collect();
                (
                    409,
                    ERR_CODE_CONFLICT,
                    false,
                    "voters_changed",
                    format!("voter set changed (current voters: [{}])", ids.join(",")),
                )
            }
            Rejected::StaleReport { seq } => (
                409,
                ERR_CODE_CONFLICT,
                false,
                "stale_report",
                format!("stale liveness report (current seq {seq})"),
            ),
        };
        Self {
            error: ErrorBody {
                code,
                err_code,
                description,
                retryable,
                reason: reason.to_owned(),
                required_bytes: None,
                end: None,
                losses: None,
            },
        }
    }

    /// Builds a non-retryable refusal envelope when a `TokenCreate` command
    /// applied at or after its own `expires_ms`.
    pub fn token_expired() -> Self {
        Self {
            error: ErrorBody {
                code: 409,
                err_code: ERR_CODE_CONFLICT,
                description: "token expiry had already passed when the command applied".to_owned(),
                retryable: false,
                reason: "token_expired".to_owned(),
                required_bytes: None,
                end: None,
                losses: None,
            },
        }
    }

    /// Builds a 403 permission-denied envelope for a refused publish carrying a
    /// reply subject.
    pub fn permission_denied(description: impl Into<String>) -> Self {
        Self {
            error: ErrorBody {
                code: 403,
                err_code: ERR_CODE_PERMISSION_DENIED,
                description: description.into(),
                retryable: false,
                reason: "permission_denied".to_owned(),
                required_bytes: None,
                end: None,
                losses: None,
            },
        }
    }

    /// Builds a 503 temporary unavailability envelope when ingress is not ready.
    pub fn ingress_not_ready() -> Self {
        Self {
            error: ErrorBody {
                code: 503,
                err_code: ERR_CODE_TEMPORARY_UNAVAILABLE,
                description: "ingress is not ready".to_owned(),
                retryable: true,
                reason: "ingress_not_ready".to_owned(),
                required_bytes: None,
                end: None,
                losses: None,
            },
        }
    }

    /// Builds a 501 envelope for unimplemented `$AB.API.*` subjects.
    pub fn unsupported(description: impl Into<String>) -> Self {
        Self {
            error: ErrorBody {
                code: 501,
                err_code: ERR_CODE_UNSUPPORTED,
                description: description.into(),
                retryable: false,
                reason: "unsupported".to_owned(),
                required_bytes: None,
                end: None,
                losses: None,
            },
        }
    }

    /// Builds a 400 invalid-request envelope.
    pub fn invalid_request(description: impl Into<String>) -> Self {
        Self {
            error: ErrorBody {
                code: 400,
                err_code: ERR_CODE_INVALID_REQUEST,
                description: description.into(),
                retryable: false,
                reason: "invalid_request".to_owned(),
                required_bytes: None,
                end: None,
                losses: None,
            },
        }
    }

    /// Builds a 404 not-found envelope.
    pub fn not_found(description: impl Into<String>) -> Self {
        Self {
            error: ErrorBody {
                code: 404,
                err_code: ERR_CODE_INVALID_REQUEST,
                description: description.into(),
                retryable: false,
                reason: "not_found".to_owned(),
                required_bytes: None,
                end: None,
                losses: None,
            },
        }
    }

    /// Builds a 413 payload-too-large envelope reporting the required limit.
    pub fn too_large(description: impl Into<String>, required_bytes: u64) -> Self {
        Self {
            error: ErrorBody {
                code: 413,
                err_code: ERR_CODE_TOO_LARGE,
                description: description.into(),
                retryable: false,
                reason: "too_large".to_owned(),
                required_bytes: Some(required_bytes),
                end: None,
                losses: None,
            },
        }
    }

    /// Builds a 500 internal-error envelope.
    pub fn internal(description: impl Into<String>) -> Self {
        Self {
            error: ErrorBody {
                code: 500,
                err_code: ERR_CODE_INTERNAL,
                description: description.into(),
                retryable: false,
                reason: "internal_error".to_owned(),
                required_bytes: None,
                end: None,
                losses: None,
            },
        }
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
    /// it into a validated [`ReadRequest`], applying edge caps.
    pub fn parse_and_validate(
        raw: &[u8],
        queue: QueueName,
        limits: &EdgeLimits,
    ) -> Result<ReadRequest, ReadError> {
        let payload: Self = if raw.is_empty() {
            Self::default()
        } else {
            serde_json::from_slice(raw).map_err(|_| ReadError::InvalidRequest)?
        };
        payload.into_read_request(queue, limits)
    }

    /// Validates selectors and limits and constructs a [`ReadRequest`].
    pub fn into_read_request(
        self,
        queue: QueueName,
        limits: &EdgeLimits,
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
        let max_bytes = match self.max_bytes {
            Some(0) => return Err(ReadError::InvalidRequest),
            Some(n) => n.min(limits.max_read_bytes),
            None => limits.default_read_bytes,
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

        let empty = ReadRequestPayload::parse_and_validate(b"", queue.clone(), &limits)
            .expect("empty defaults");
        assert_eq!(empty.start, ReadStart::Oldest);
        assert_eq!(empty.max_items, limits.default_read_batch);

        let both = br#"{"tail":true,"start_time":"2026-01-01T00:00:00Z"}"#;
        assert_eq!(
            ReadRequestPayload::parse_and_validate(both, queue.clone(), &limits),
            Err(ReadError::InvalidRequest)
        );

        let zero_batch = br#"{"batch":0}"#;
        assert_eq!(
            ReadRequestPayload::parse_and_validate(zero_batch, queue.clone(), &limits),
            Err(ReadError::InvalidRequest)
        );

        let bad_cursor = br#"{"after":"not-a-cursor"}"#;
        assert_eq!(
            ReadRequestPayload::parse_and_validate(bad_cursor, queue, &limits),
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
            "epoch review changed (current derived end=4, losses=[none])"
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
    }
}
