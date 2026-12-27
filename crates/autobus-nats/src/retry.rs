//! Sans-IO retry and ambiguity policy for acknowledged publishes.
//!
//! Enforces safe monotonic retry windows after uncertain sends so a publish is
//! never blindly duplicated after its deduplication window may have elapsed.

use crate::envelope::{
    ERR_CODE_DEDUP_WINDOW_TOO_SHORT, ERR_CODE_GENERATION_CHANGED, ERR_CODE_INVALID_CURSOR,
    ERR_CODE_INVALID_REQUEST, ERR_CODE_PERMISSION_DENIED, ERR_CODE_UNKNOWN_OUTCOME, ErrorEnvelope,
};

/// Maximum backoff delay in milliseconds between retries for
/// `recovery_in_progress` and `id_not_ready`, which report that a shard is
/// briefly warming up cluster-wide.
pub const FAST_READY_MAX_BACKOFF_MS: u64 = 200;

/// Window from the first attempt of a record during which retry backoff stays
/// capped at [`EARLY_MAX_BACKOFF_MS`], so brief shard handoffs finish promptly.
pub const EARLY_RETRY_WINDOW_MS: u64 = 5_000;

/// Maximum backoff delay in milliseconds between retries during the first
/// [`EARLY_RETRY_WINDOW_MS`] milliseconds of a record.
pub const EARLY_MAX_BACKOFF_MS: u64 = 250;

/// Default maximum backoff delay in milliseconds after [`EARLY_RETRY_WINDOW_MS`].
pub const DEFAULT_MAX_BACKOFF_MS: u64 = 1_000;

/// Returns whether `reason` indicates a brief cluster-wide shard transition to
/// ready (`recovery_in_progress` or `id_not_ready`) that should stay on the
/// current node with capped short backoff.
pub fn is_shard_warming_reason(reason: &str) -> bool {
    reason == "recovery_in_progress" || reason == "id_not_ready"
}

/// Outcome of one publish attempt observed by the client.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum AttemptOutcome {
    /// Server returned an error envelope.
    ServerError(ErrorEnvelope),
    /// Connection dropped or timed out before a reply arrived (ambiguous).
    TransportUncertain,
}

/// Action dictated by [`PublishRetryState`] after an attempt fails.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RetryAction {
    /// Wait `delay_ms` and resend the identical publish (with the same ID and
    /// conditions).
    RetryAfterMs(u64),
    /// Re-query `$AB.API.PUB.INFO.<queue>` and retry this fresh unsent record
    /// with updated conditions (streaming mode only).
    RefreshPubInfoAndRetry,
    /// Stop and report an ambiguous outcome (exit code 5).
    Ambiguous,
    /// Stop with a retryable cluster failure after exhausting `--retry-timeout`
    /// (exit code 3).
    ExhaustedTransient,
    /// Stop with authentication/permission denial (exit code 4).
    PermissionDenied,
    /// Stop with invalid request/argument (exit code 2).
    InvalidRequest,
    /// Stop with a non-retryable terminal error (exit code 1).
    Terminal,
}

/// Configuration for [`PublishRetryState`].
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RetryPolicy {
    /// Total retry deadline from the first attempt, in milliseconds.
    pub retry_timeout_ms: u64,
    /// Minimum deduplication window guaranteed by `Autobus-Min-Dedup-Ms`, if
    /// the publish carries a message ID and conditions.
    pub min_dedup_ms: Option<u64>,
    /// Whether this publish carries a `Nats-Msg-Id` that makes retrying an
    /// uncertain send safe inside the deduplication window.
    pub has_msg_id: bool,
    /// Whether a fresh unsent record may refresh `$AB.API.PUB.INFO` on a
    /// `dedup_window_too_short` rejection (streaming line mode).
    pub allow_dedup_refresh: bool,
    /// Base backoff delay in milliseconds for the first retry.
    pub base_backoff_ms: u64,
    /// Maximum backoff delay per retry in milliseconds.
    pub max_backoff_ms: u64,
    /// Safety margin in milliseconds reserved for wire transit when resending
    /// an uncertain ID-bearing publish inside `min_dedup_ms`.
    pub transit_margin_ms: u64,
}

impl RetryPolicy {
    /// Default backoff settings (`base = 50 ms`, `max = 250 ms` during the
    /// first 5 s and `1_000 ms` after) with a transit margin up to 250 ms
    /// (capped at one quarter of `min_dedup_ms`).
    pub fn new(
        retry_timeout_ms: u64,
        min_dedup_ms: Option<u64>,
        has_msg_id: bool,
        allow_dedup_refresh: bool,
    ) -> Self {
        let transit_margin_ms = min_dedup_ms.map_or(0, |w| (w / 4).min(250));
        Self {
            retry_timeout_ms,
            min_dedup_ms,
            has_msg_id,
            allow_dedup_refresh,
            base_backoff_ms: 50,
            max_backoff_ms: DEFAULT_MAX_BACKOFF_MS,
            transit_margin_ms,
        }
    }
}

/// Pure state machine tracking one logical publish across retries.
#[derive(Clone, Debug)]
pub struct PublishRetryState {
    policy: RetryPolicy,
    uncertain: bool,
    attempts: u32,
}

impl PublishRetryState {
    /// Starts tracking a fresh logical publish.
    pub fn new(policy: RetryPolicy) -> Self {
        Self {
            policy,
            uncertain: false,
            attempts: 0,
        }
    }

    /// Whether any prior attempt left acceptance uncertain.
    pub fn is_uncertain(&self) -> bool {
        self.uncertain
    }

    /// Updates `min_dedup_ms` after refreshing `$AB.API.PUB.INFO` for a fresh
    /// unsent record.
    pub fn update_min_dedup_ms(&mut self, min_dedup_ms: u64) {
        self.policy.min_dedup_ms = Some(min_dedup_ms);
        self.policy.transit_margin_ms = (min_dedup_ms / 4).min(250);
    }

    /// Remaining monotonic budget in milliseconds before resending becomes
    /// unsafe or exceeds `retry_timeout_ms`.
    pub fn remaining_budget_ms(&self, elapsed_ms: u64) -> u64 {
        let deadline = if self.uncertain {
            let dedup_limit = self
                .policy
                .min_dedup_ms
                .unwrap_or(0)
                .saturating_sub(self.policy.transit_margin_ms);
            self.policy.retry_timeout_ms.min(dedup_limit)
        } else {
            self.policy.retry_timeout_ms
        };
        deadline.saturating_sub(elapsed_ms)
    }

    /// Re-validates the deadline right before sending a retry (after sleep,
    /// lock wait and reconnect). Returns `Err(RetryAction::Ambiguous)` if an
    /// uncertain publish can no longer safely resend inside its deduplication
    /// window, or `Err(RetryAction::ExhaustedTransient)` if an explicit retry
    /// ran out of `retry_timeout_ms`.
    pub fn check_before_resend(&self, elapsed_ms: u64) -> Result<(), RetryAction> {
        if self.attempts == 0 {
            return Ok(());
        }
        if self.uncertain {
            if !self.policy.has_msg_id || self.policy.min_dedup_ms.is_none() {
                return Err(RetryAction::Ambiguous);
            }
            if self.remaining_budget_ms(elapsed_ms) == 0 {
                return Err(RetryAction::Ambiguous);
            }
        } else if elapsed_ms >= self.policy.retry_timeout_ms {
            return Err(RetryAction::ExhaustedTransient);
        }
        Ok(())
    }

    /// Computes the next [`RetryAction`] given elapsed monotonic milliseconds
    /// since the first attempt and a jitter fraction in `0..=1000` (permille).
    pub fn on_failure(
        &mut self,
        outcome: &AttemptOutcome,
        elapsed_ms: u64,
        jitter_permille: u64,
    ) -> RetryAction {
        self.attempts = self.attempts.saturating_add(1);

        match outcome {
            AttemptOutcome::TransportUncertain => {
                self.uncertain = true;
                self.schedule_uncertain_retry(
                    elapsed_ms,
                    jitter_permille,
                    self.policy.max_backoff_ms,
                )
            }
            AttemptOutcome::ServerError(env) => {
                let err = &env.error;
                if err.err_code == ERR_CODE_UNKNOWN_OUTCOME || err.reason == "unknown_outcome" {
                    self.uncertain = true;
                    return self.schedule_uncertain_retry(
                        elapsed_ms,
                        jitter_permille,
                        self.policy.max_backoff_ms,
                    );
                }
                if err.err_code == ERR_CODE_PERMISSION_DENIED || err.code == 403 {
                    return if self.uncertain {
                        RetryAction::Ambiguous
                    } else {
                        RetryAction::PermissionDenied
                    };
                }
                if err.err_code == ERR_CODE_DEDUP_WINDOW_TOO_SHORT
                    || err.reason == "dedup_window_too_short"
                {
                    if self.uncertain {
                        return RetryAction::Ambiguous;
                    }
                    if self.policy.allow_dedup_refresh && elapsed_ms < self.policy.retry_timeout_ms
                    {
                        return RetryAction::RefreshPubInfoAndRetry;
                    }
                    return RetryAction::Terminal;
                }
                if err.err_code == ERR_CODE_GENERATION_CHANGED || err.reason == "generation_changed"
                {
                    return if self.uncertain {
                        RetryAction::Ambiguous
                    } else {
                        RetryAction::Terminal
                    };
                }
                if err.retryable {
                    let cap_ms = if is_shard_warming_reason(&err.reason) {
                        self.policy.max_backoff_ms.min(FAST_READY_MAX_BACKOFF_MS)
                    } else {
                        self.policy.max_backoff_ms
                    };
                    return if self.uncertain {
                        self.schedule_uncertain_retry(elapsed_ms, jitter_permille, cap_ms)
                    } else {
                        self.schedule_explicit_retry(elapsed_ms, jitter_permille, cap_ms)
                    };
                }
                if self.uncertain {
                    return RetryAction::Ambiguous;
                }
                if err.err_code == ERR_CODE_INVALID_REQUEST
                    || err.err_code == ERR_CODE_INVALID_CURSOR
                    || err.code == 400
                {
                    return RetryAction::InvalidRequest;
                }
                RetryAction::Terminal
            }
        }
    }

    fn schedule_explicit_retry(
        &self,
        elapsed_ms: u64,
        jitter_permille: u64,
        max_backoff_ms: u64,
    ) -> RetryAction {
        if elapsed_ms >= self.policy.retry_timeout_ms {
            return RetryAction::ExhaustedTransient;
        }
        let delay = self.compute_backoff(elapsed_ms, jitter_permille, max_backoff_ms);
        let remaining = self.policy.retry_timeout_ms.saturating_sub(elapsed_ms);
        let clamped = delay.min(remaining);
        if clamped == 0 && remaining == 0 {
            RetryAction::ExhaustedTransient
        } else {
            RetryAction::RetryAfterMs(clamped)
        }
    }

    fn schedule_uncertain_retry(
        &self,
        elapsed_ms: u64,
        jitter_permille: u64,
        max_backoff_ms: u64,
    ) -> RetryAction {
        if !self.policy.has_msg_id {
            return RetryAction::Ambiguous;
        }
        let Some(min_dedup_ms) = self.policy.min_dedup_ms else {
            return RetryAction::Ambiguous;
        };
        // Require the retry to fire strictly inside both the dedup window
        // (minus transit margin) and the user's retry timeout.
        let dedup_limit = min_dedup_ms.saturating_sub(self.policy.transit_margin_ms);
        let safe_deadline = self.policy.retry_timeout_ms.min(dedup_limit);
        if elapsed_ms >= safe_deadline {
            return RetryAction::Ambiguous;
        }
        let delay = self.compute_backoff(elapsed_ms, jitter_permille, max_backoff_ms);
        if elapsed_ms.saturating_add(delay) >= safe_deadline {
            return RetryAction::Ambiguous;
        }
        RetryAction::RetryAfterMs(delay)
    }

    fn compute_backoff(&self, elapsed_ms: u64, jitter_permille: u64, max_backoff_ms: u64) -> u64 {
        let effective_max = if elapsed_ms < EARLY_RETRY_WINDOW_MS {
            max_backoff_ms.min(EARLY_MAX_BACKOFF_MS)
        } else {
            max_backoff_ms
        };
        let shift = self.attempts.saturating_sub(1).min(10);
        let exp = self
            .policy
            .base_backoff_ms
            .saturating_mul(1u64 << shift)
            .min(effective_max);
        // Full jitter in [exp/2, exp].
        let half = exp / 2;
        let frac = jitter_permille.min(1000);
        half + ((exp - half) * frac) / 1000
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::GenerationId;
    use autobus_core::ingress::PublishError;

    use super::*;

    #[test]
    fn explicit_transient_refusal_retries_until_timeout_then_exits_3() {
        let mut state = PublishRetryState::new(RetryPolicy::new(1_000, Some(120_000), true, false));
        let err = AttemptOutcome::ServerError(ErrorEnvelope::from_publish_error(
            PublishError::RecoveryInProgress,
        ));
        assert!(matches!(
            state.on_failure(&err, 100, 500),
            RetryAction::RetryAfterMs(d) if d > 0
        ));
        assert!(!state.is_uncertain());
        assert_eq!(
            state.on_failure(&err, 1_000, 500),
            RetryAction::ExhaustedTransient
        );
    }

    #[test]
    fn uncertain_send_without_msg_id_is_immediately_ambiguous() {
        let mut state = PublishRetryState::new(RetryPolicy::new(30_000, None, false, false));
        assert_eq!(
            state.on_failure(&AttemptOutcome::TransportUncertain, 10, 500),
            RetryAction::Ambiguous
        );
    }

    #[test]
    fn uncertain_send_with_id_stops_before_dedup_window_expires() {
        let mut state = PublishRetryState::new(RetryPolicy::new(30_000, Some(1_000), true, true));
        assert!(matches!(
            state.on_failure(&AttemptOutcome::TransportUncertain, 100, 500),
            RetryAction::RetryAfterMs(_)
        ));
        assert!(state.is_uncertain());
        // Dedup window is nearly spent: must not risk duplicate append.
        assert_eq!(
            state.on_failure(&AttemptOutcome::TransportUncertain, 990, 500),
            RetryAction::Ambiguous
        );
    }

    #[test]
    fn dedup_window_too_short_refreshes_fresh_line_but_fails_ambiguous_after_uncertain() {
        let dedup_err = AttemptOutcome::ServerError(ErrorEnvelope::from_publish_error(
            PublishError::DedupWindowTooShort { effective_ms: 500 },
        ));
        let mut fresh = PublishRetryState::new(RetryPolicy::new(30_000, Some(2_000), true, true));
        assert_eq!(
            fresh.on_failure(&dedup_err, 50, 500),
            RetryAction::RefreshPubInfoAndRetry
        );

        let mut sent = PublishRetryState::new(RetryPolicy::new(30_000, Some(2_000), true, true));
        assert!(matches!(
            sent.on_failure(&AttemptOutcome::TransportUncertain, 50, 500),
            RetryAction::RetryAfterMs(_)
        ));
        assert_eq!(
            sent.on_failure(&dedup_err, 200, 500),
            RetryAction::Ambiguous
        );

        let gen_err = AttemptOutcome::ServerError(ErrorEnvelope::from_publish_error(
            PublishError::GenerationChanged {
                active: GenerationId([1; 16]),
            },
        ));
        assert_eq!(sent.on_failure(&gen_err, 250, 500), RetryAction::Ambiguous);
    }

    #[test]
    fn reconnect_delay_past_safe_window_blocks_resend_as_ambiguous() {
        let mut state = PublishRetryState::new(RetryPolicy::new(30_000, Some(10_000), true, false));
        assert!(matches!(
            state.on_failure(&AttemptOutcome::TransportUncertain, 1_000, 500),
            RetryAction::RetryAfterMs(_)
        ));
        // Still inside safe window before reconnect.
        assert_eq!(state.check_before_resend(2_000), Ok(()));
        // Slow reconnect pushed elapsed past dedup_window - transit_margin: must refuse resend.
        assert_eq!(
            state.check_before_resend(9_800),
            Err(RetryAction::Ambiguous)
        );
        assert_eq!(
            state.check_before_resend(11_000),
            Err(RetryAction::Ambiguous)
        );
    }

    #[test]
    fn shard_warming_refusals_cap_backoff_at_200ms_while_other_refusals_keep_full_cap() {
        let rec = AttemptOutcome::ServerError(ErrorEnvelope::from_publish_error(
            PublishError::RecoveryInProgress,
        ));
        let id = AttemptOutcome::ServerError(ErrorEnvelope::from_publish_error(
            PublishError::IdNotReady,
        ));
        let unavail = AttemptOutcome::ServerError(ErrorEnvelope::from_publish_error(
            PublishError::ShardUnavailable,
        ));

        let mut warming =
            PublishRetryState::new(RetryPolicy::new(30_000, Some(120_000), true, false));
        let expected_max = [50, 100, 200, 200, 200, 200, 200];
        for (i, want_max) in expected_max.into_iter().enumerate() {
            let err = if i % 2 == 0 { &rec } else { &id };
            assert_eq!(
                warming.on_failure(err, 100, 1000),
                RetryAction::RetryAfterMs(want_max),
                "attempt {}",
                i + 1
            );
        }
        // Jitter still operates inside [100, 200] at the 200 ms cap.
        assert_eq!(
            warming.on_failure(&rec, 100, 0),
            RetryAction::RetryAfterMs(100)
        );
        assert_eq!(
            warming.on_failure(&id, 100, 500),
            RetryAction::RetryAfterMs(150)
        );
        // Still bounded by --retry-timeout.
        assert_eq!(
            warming.on_failure(&id, 29_950, 1000),
            RetryAction::RetryAfterMs(50)
        );
        assert_eq!(
            warming.on_failure(&id, 30_000, 1000),
            RetryAction::ExhaustedTransient
        );

        // Other retryable refusals and lost connections cap at 250 ms during
        // the first 5 s and 1000 ms after that.
        let mut other =
            PublishRetryState::new(RetryPolicy::new(30_000, Some(120_000), true, false));
        let early_row = [50, 100, 200, 250, 250, 250];
        for (i, want_max) in early_row.into_iter().enumerate() {
            assert_eq!(
                other.on_failure(&unavail, 100, 1000),
                RetryAction::RetryAfterMs(want_max),
                "early attempt {}",
                i + 1
            );
        }
        assert_eq!(
            other.on_failure(&unavail, 4_999, 1000),
            RetryAction::RetryAfterMs(250)
        );
        assert_eq!(
            other.on_failure(&unavail, 4_999, 0),
            RetryAction::RetryAfterMs(125)
        );
        assert_eq!(
            other.on_failure(&unavail, 5_000, 1000),
            RetryAction::RetryAfterMs(1_000)
        );
        assert_eq!(
            other.on_failure(&AttemptOutcome::TransportUncertain, 5_000, 1000),
            RetryAction::RetryAfterMs(1_000)
        );
        assert_eq!(
            other.on_failure(&AttemptOutcome::TransportUncertain, 5_000, 0),
            RetryAction::RetryAfterMs(500)
        );

        // A record whose retries all begin after 5 s still doubles 50..1000.
        let mut late = PublishRetryState::new(RetryPolicy::new(30_000, Some(120_000), true, false));
        let late_row = [50, 100, 200, 400, 800, 1_000, 1_000];
        for (i, want_max) in late_row.into_iter().enumerate() {
            assert_eq!(
                late.on_failure(&unavail, 5_000, 1000),
                RetryAction::RetryAfterMs(want_max),
                "late attempt {}",
                i + 1
            );
        }
    }
}
