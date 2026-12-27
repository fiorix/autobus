//! Sans-IO read batch verifier.
//!
//! Buffers every message of a `$AB.API.READ.<queue>` attempt and exposes the
//! batch only after receiving a valid `204 EOB` with matching
//! `Autobus-Batch-Count`, monotonically ordered positions and bounded size.

use std::cmp::Ordering;
use std::fmt;

use autobus_core::ingress::GapKind;
use autobus_core::position::{Cursor, Position};
use autobus_core::queue::QueueName;
use bytes::Bytes;

use crate::envelope::ErrorEnvelope;
use crate::headers::{
    HDR_BATCH_COUNT, HDR_CURSOR, HDR_GAP, HDR_GAP_REASON, HDR_NATS_MSG_ID, HDR_NATS_SEQUENCE,
    HDR_NATS_SUBJECT, HDR_NATS_TIMESTAMP, parse_rfc3339_ceil_ms, parse_wire_headers,
};
use crate::proto::ServerOp;

/// One verified record received in a read batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedRecord {
    /// Exact queue subject from `Nats-Subject`.
    pub queue: QueueName,
    /// Record position from `Autobus-Cursor` (verified against `Nats-Sequence`).
    pub position: Position,
    /// Exact `Nats-Time-Stamp` RFC 3339 string.
    pub timestamp: String,
    /// Optional `Nats-Msg-Id` header.
    pub msg_id: Option<String>,
    /// User headers (delivery metadata excluded), preserving wire order.
    pub headers: Vec<(String, String)>,
    /// Record payload bytes.
    pub payload: Bytes,
}

/// One verified gap received in a read batch.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedGap {
    /// Why the stretch was not delivered (`Loss` or `Trimmed`).
    pub kind: GapKind,
    /// Cursor that resumes after the gap.
    pub next_after: Cursor,
    /// Wire `Autobus-Gap-Reason` value, if present (known or unknown future
    /// reasons are passed on verbatim).
    pub reason: Option<String>,
}

impl VerifiedGap {
    /// Returns `true` when this gap carries the `cluster_recovery` reason.
    pub fn is_cluster_recovery(&self) -> bool {
        self.reason.as_deref() == Some("cluster_recovery")
    }
}

/// One verified item of a read batch, in delivery order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum VerifiedItem {
    /// A queue record.
    Record(VerifiedRecord),
    /// A gap (`loss` or `trimmed`, with optional reason).
    Gap(VerifiedGap),
}

/// A complete, verified read batch ready to be emitted and checkpointed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VerifiedBatch {
    /// Records and gaps in verified position order.
    pub items: Vec<VerifiedItem>,
    /// Verified watermark cursor from `204 EOB`.
    pub next_after: Cursor,
}

/// Why a read batch attempt failed verification and must be discarded.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum BatchVerifyError {
    /// The server returned a JetStream-shaped error envelope instead of a
    /// batch.
    ServerError(ErrorEnvelope),
    /// A reply arrived for a different inbox than the active attempt.
    UnexpectedSubject {
        /// Inbox expected by this attempt.
        expected: String,
        /// Inbox carried by the message.
        actual: String,
    },
    /// `Autobus-Batch-Count` in `204 EOB` did not equal the number of items
    /// received.
    CountMismatch {
        /// Count declared by `204 EOB`.
        expected: usize,
        /// Number of record and gap messages buffered.
        actual: usize,
    },
    /// The batch stream ended or timed out before `204 EOB` arrived.
    MissingEob,
    /// A record, gap or watermark regressed or crossed generations without a
    /// `cluster_recovery` gap.
    OrderViolation(String),
    /// The batch exceeded the requested item or byte budget.
    BudgetExceeded(String),
    /// A message was malformed or carried invalid headers.
    Malformed(String),
}

impl fmt::Display for BatchVerifyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ServerError(env) => write!(
                f,
                "server error {} ({}): {}",
                env.error.code, env.error.reason, env.error.description
            ),
            Self::UnexpectedSubject { expected, actual } => {
                write!(
                    f,
                    "reply arrived for obsolete inbox {actual:?}, expected {expected:?}"
                )
            }
            Self::CountMismatch { expected, actual } => {
                write!(
                    f,
                    "read batch count mismatch: EOB declared {expected}, received {actual}"
                )
            }
            Self::MissingEob => f.write_str("read batch ended before 204 EOB"),
            Self::OrderViolation(detail) => write!(f, "read batch ordering violation: {detail}"),
            Self::BudgetExceeded(detail) => write!(f, "read batch budget exceeded: {detail}"),
            Self::Malformed(detail) => write!(f, "malformed read batch message: {detail}"),
        }
    }
}

impl std::error::Error for BatchVerifyError {}

/// Compares two cursors belonging to the same generation. Returns `None` when
/// their generations differ, because cross-generation order comes only from
/// `cluster_recovery` boundaries.
pub fn compare_within_generation(a: Cursor, b: Cursor) -> Option<Ordering> {
    if a.generation() != b.generation() {
        return None;
    }
    Some(cursor_rank(a).cmp(&cursor_rank(b)))
}

fn cursor_rank(cursor: Cursor) -> (u32, u8, u64) {
    match cursor {
        Cursor::GenerationStart(_) => (0, 0, 0),
        Cursor::At { epoch, offset, .. } => (epoch.get(), 0, offset.get()),
        Cursor::EpochEnd { epoch, .. } => (epoch.get(), 1, 0),
    }
}

/// Buffers and verifies one `$AB.API.READ.<queue>` attempt without IO.
#[derive(Debug)]
pub struct BatchVerifier {
    expected_inbox: String,
    expected_queue: QueueName,
    max_items: usize,
    max_bytes: u64,
    total_bytes: u64,
    current_cursor: Option<Cursor>,
    items: Vec<VerifiedItem>,
    finished: bool,
}

impl BatchVerifier {
    /// Creates a verifier for one read attempt on `expected_inbox`.
    pub fn new(
        expected_inbox: String,
        expected_queue: QueueName,
        input_cursor: Option<Cursor>,
        max_items: u32,
        max_bytes: u64,
    ) -> Self {
        Self {
            expected_inbox,
            expected_queue,
            max_items: max_items as usize,
            max_bytes,
            total_bytes: 0,
            current_cursor: input_cursor,
            items: Vec::new(),
            finished: false,
        }
    }

    /// Feeds one `MSG` or `HMSG` received for this batch. Returns `Ok(Some(_))`
    /// once `204 EOB` verifies; returns `Err(_)` on any violation (the caller
    /// must discard the verifier and retry from the saved input cursor).
    pub fn push(&mut self, op: ServerOp) -> Result<Option<VerifiedBatch>, BatchVerifyError> {
        if self.finished {
            return Err(BatchVerifyError::Malformed(
                "message arrived after 204 EOB".into(),
            ));
        }

        match op {
            ServerOp::Msg {
                subject, payload, ..
            } => {
                if subject != self.expected_inbox {
                    return Err(BatchVerifyError::UnexpectedSubject {
                        expected: self.expected_inbox.clone(),
                        actual: subject,
                    });
                }
                if !self.items.is_empty() {
                    return Err(BatchVerifyError::Malformed(
                        "error MSG arrived after batch items".into(),
                    ));
                }
                let env: ErrorEnvelope = serde_json::from_slice(&payload).map_err(|_| {
                    BatchVerifyError::Malformed("unexpected non-error MSG in read batch".into())
                })?;
                self.finished = true;
                Err(BatchVerifyError::ServerError(env))
            }
            ServerOp::Hmsg {
                subject,
                headers,
                payload,
                ..
            } => {
                if subject != self.expected_inbox {
                    return Err(BatchVerifyError::UnexpectedSubject {
                        expected: self.expected_inbox.clone(),
                        actual: subject,
                    });
                }
                let parsed = parse_wire_headers(&headers)
                    .map_err(|e| BatchVerifyError::Malformed(e.to_string()))?;

                if parsed.status == Some(204) {
                    if !payload.is_empty() {
                        return Err(BatchVerifyError::Malformed(
                            "204 EOB carries non-empty payload".into(),
                        ));
                    }
                    let next_after_str = parsed.get("Autobus-Next-After").ok_or_else(|| {
                        BatchVerifyError::Malformed("204 EOB missing Autobus-Next-After".into())
                    })?;
                    let next_after: Cursor = next_after_str.parse().map_err(|_| {
                        BatchVerifyError::Malformed("invalid Autobus-Next-After cursor".into())
                    })?;
                    let count_str = parsed.get(HDR_BATCH_COUNT).ok_or_else(|| {
                        BatchVerifyError::Malformed("204 EOB missing Autobus-Batch-Count".into())
                    })?;
                    let declared_count: usize = count_str.parse().map_err(|_| {
                        BatchVerifyError::Malformed("invalid Autobus-Batch-Count".into())
                    })?;

                    if declared_count != self.items.len() {
                        self.finished = true;
                        return Err(BatchVerifyError::CountMismatch {
                            expected: declared_count,
                            actual: self.items.len(),
                        });
                    }

                    if let Some(prev) = self.current_cursor {
                        match compare_within_generation(prev, next_after) {
                            Some(Ordering::Less | Ordering::Equal) => {}
                            Some(Ordering::Greater) => {
                                return Err(BatchVerifyError::OrderViolation(format!(
                                    "EOB watermark {next_after} regressed behind {prev}"
                                )));
                            }
                            None => {
                                return Err(BatchVerifyError::OrderViolation(format!(
                                    "EOB watermark {next_after} switched generation from {prev} without cluster_recovery gap"
                                )));
                            }
                        }
                    }

                    self.finished = true;
                    return Ok(Some(VerifiedBatch {
                        items: std::mem::take(&mut self.items),
                        next_after,
                    }));
                }

                if let Some(status) = parsed.status {
                    return Err(BatchVerifyError::Malformed(format!(
                        "unexpected HMSG status {status}"
                    )));
                }

                let item_bytes = (headers.len() + payload.len()) as u64;
                let new_total = self.total_bytes.saturating_add(item_bytes);
                if new_total > self.max_bytes {
                    return Err(BatchVerifyError::BudgetExceeded(format!(
                        "batch bytes {new_total} exceed limit {}",
                        self.max_bytes
                    )));
                }
                if self.items.len() >= self.max_items {
                    return Err(BatchVerifyError::BudgetExceeded(format!(
                        "batch items exceed limit {}",
                        self.max_items
                    )));
                }

                if let Some(gap_str) = parsed.get(HDR_GAP) {
                    if !payload.is_empty() {
                        return Err(BatchVerifyError::Malformed(
                            "gap message carries non-empty payload".into(),
                        ));
                    }
                    let kind = match gap_str {
                        "loss" => GapKind::Loss,
                        "trimmed" => GapKind::Trimmed,
                        other => {
                            return Err(BatchVerifyError::Malformed(format!(
                                "unknown Autobus-Gap kind {other:?}"
                            )));
                        }
                    };
                    let next_str = parsed.get("Autobus-Next-After").ok_or_else(|| {
                        BatchVerifyError::Malformed("gap missing Autobus-Next-After".into())
                    })?;
                    let next_after: Cursor = next_str.parse().map_err(|_| {
                        BatchVerifyError::Malformed("invalid gap Autobus-Next-After".into())
                    })?;
                    let reason = parsed.get(HDR_GAP_REASON).map(str::to_owned);

                    if reason.as_deref() == Some("cluster_recovery") {
                        if kind != GapKind::Loss {
                            return Err(BatchVerifyError::Malformed(
                                "cluster_recovery gap must have kind loss".into(),
                            ));
                        }
                        if !matches!(next_after, Cursor::GenerationStart(_)) {
                            return Err(BatchVerifyError::Malformed(
                                "cluster_recovery gap must carry generation:0:0".into(),
                            ));
                        }
                        if let Some(prev) = self.current_cursor
                            && prev.generation() == next_after.generation()
                        {
                            return Err(BatchVerifyError::OrderViolation(
                                "cluster_recovery gap stayed in the same generation".into(),
                            ));
                        }
                    } else if let Some(prev) = self.current_cursor {
                        match compare_within_generation(prev, next_after) {
                            Some(Ordering::Less) => {}
                            Some(Ordering::Equal | Ordering::Greater) => {
                                return Err(BatchVerifyError::OrderViolation(format!(
                                    "gap cursor {next_after} did not advance past {prev}"
                                )));
                            }
                            None => {
                                return Err(BatchVerifyError::OrderViolation(format!(
                                    "gap cursor {next_after} switched generation from {prev} without cluster_recovery"
                                )));
                            }
                        }
                    }

                    self.total_bytes = new_total;
                    self.current_cursor = Some(next_after);
                    self.items.push(VerifiedItem::Gap(VerifiedGap {
                        kind,
                        next_after,
                        reason,
                    }));
                    return Ok(None);
                }

                // Record message.
                let subject_str = parsed.get(HDR_NATS_SUBJECT).ok_or_else(|| {
                    BatchVerifyError::Malformed("record missing Nats-Subject".into())
                })?;
                if subject_str != self.expected_queue.as_str() {
                    return Err(BatchVerifyError::Malformed(format!(
                        "record subject {subject_str:?} does not match requested queue {:?}",
                        self.expected_queue.as_str()
                    )));
                }
                let seq_str = parsed.get(HDR_NATS_SEQUENCE).ok_or_else(|| {
                    BatchVerifyError::Malformed("record missing Nats-Sequence".into())
                })?;
                let seq: u64 = seq_str
                    .parse()
                    .map_err(|_| BatchVerifyError::Malformed("invalid Nats-Sequence".into()))?;
                let timestamp = parsed
                    .get(HDR_NATS_TIMESTAMP)
                    .ok_or_else(|| {
                        BatchVerifyError::Malformed("record missing Nats-Time-Stamp".into())
                    })?
                    .to_owned();
                parse_rfc3339_ceil_ms(&timestamp)
                    .map_err(|_| BatchVerifyError::Malformed("invalid Nats-Time-Stamp".into()))?;
                let cursor_str = parsed.get(HDR_CURSOR).ok_or_else(|| {
                    BatchVerifyError::Malformed("record missing Autobus-Cursor".into())
                })?;
                let cursor: Cursor = cursor_str
                    .parse()
                    .map_err(|_| BatchVerifyError::Malformed("invalid Autobus-Cursor".into()))?;
                let Cursor::At {
                    generation,
                    epoch,
                    offset,
                } = cursor
                else {
                    return Err(BatchVerifyError::Malformed(
                        "record Autobus-Cursor must be a record position".into(),
                    ));
                };
                let position = Position::new(generation, epoch, offset).ok_or_else(|| {
                    BatchVerifyError::Malformed("record Autobus-Cursor has offset 0".into())
                })?;
                if position.seq() != seq {
                    return Err(BatchVerifyError::Malformed(format!(
                        "Nats-Sequence {seq} disagrees with Autobus-Cursor {cursor}"
                    )));
                }

                if let Some(prev) = self.current_cursor {
                    match compare_within_generation(prev, cursor) {
                        Some(Ordering::Less) => {}
                        Some(Ordering::Equal | Ordering::Greater) => {
                            return Err(BatchVerifyError::OrderViolation(format!(
                                "record cursor {cursor} is not strictly after {prev}"
                            )));
                        }
                        None => {
                            return Err(BatchVerifyError::OrderViolation(format!(
                                "record cursor {cursor} switched generation from {prev} without cluster_recovery gap"
                            )));
                        }
                    }
                }

                let mut msg_id = None;
                let mut user_headers = Vec::new();
                for (name, value) in parsed.entries {
                    if name.eq_ignore_ascii_case(HDR_NATS_MSG_ID) {
                        msg_id = Some(value);
                    } else if !is_delivery_header(&name) {
                        user_headers.push((name, value));
                    }
                }

                self.total_bytes = new_total;
                self.current_cursor = Some(cursor);
                self.items.push(VerifiedItem::Record(VerifiedRecord {
                    queue: self.expected_queue.clone(),
                    position,
                    timestamp,
                    msg_id,
                    headers: user_headers,
                    payload,
                }));
                Ok(None)
            }
            _ => Err(BatchVerifyError::Malformed(
                "unexpected protocol op fed to BatchVerifier".into(),
            )),
        }
    }

    /// Marks the stream as terminated without receiving `204 EOB`.
    pub fn finish_without_eob(self) -> BatchVerifyError {
        BatchVerifyError::MissingEob
    }
}

fn is_delivery_header(name: &str) -> bool {
    name.eq_ignore_ascii_case(HDR_NATS_SUBJECT)
        || name.eq_ignore_ascii_case(HDR_NATS_SEQUENCE)
        || name.eq_ignore_ascii_case(HDR_NATS_TIMESTAMP)
        || name.eq_ignore_ascii_case(HDR_CURSOR)
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{Epoch, GenerationId, Offset};
    use autobus_core::ingress::{Gap, GapReason};
    use autobus_core::record::{Record, RecordFields};

    use super::*;
    use crate::headers::{encode_eob_headers, encode_gap_headers, encode_record_headers};

    fn gen_id(byte: u8) -> GenerationId {
        GenerationId([byte; 16])
    }

    fn make_record_op(inbox: &str, generation: GenerationId, epoch: u32, offset: u64) -> ServerOp {
        let pos = Position::new(
            generation,
            Epoch::new(epoch).expect("epoch"),
            Offset::new(offset).expect("offset"),
        )
        .expect("pos");
        let rec = Record::new(RecordFields {
            position: pos,
            queue: QueueName::new("orders").expect("valid"),
            timestamp_ms: 1_700_000_000_000 + offset,
            msg_id: None,
            headers: Bytes::new(),
            payload: Bytes::from(format!("payload-{offset}")),
        });
        ServerOp::Hmsg {
            subject: inbox.to_owned(),
            sid: "1".into(),
            reply: None,
            headers: encode_record_headers(&rec),
            payload: rec.payload().clone(),
        }
    }

    fn make_gap_op(inbox: &str, gap: Gap) -> ServerOp {
        ServerOp::Hmsg {
            subject: inbox.to_owned(),
            sid: "1".into(),
            reply: None,
            headers: encode_gap_headers(&gap),
            payload: Bytes::new(),
        }
    }

    fn make_eob_op(inbox: &str, next_after: Cursor, count: usize) -> ServerOp {
        ServerOp::Hmsg {
            subject: inbox.to_owned(),
            sid: "1".into(),
            reply: None,
            headers: encode_eob_headers(next_after, count),
            payload: Bytes::new(),
        }
    }

    #[test]
    fn verifies_complete_batch_with_records_gaps_and_generation_boundary() {
        let g1 = gen_id(0x11);
        let g2 = gen_id(0x22);
        let inbox = "_INBOX.b1";
        let queue = QueueName::new("orders").expect("valid");
        let input = Cursor::At {
            generation: g1,
            epoch: Epoch::new(1).expect("epoch"),
            offset: Offset::new(10).expect("offset"),
        };
        let mut verifier = BatchVerifier::new(inbox.into(), queue, Some(input), 10, 1024 * 1024);

        let gap_loss = Gap {
            kind: GapKind::Loss,
            next_after: Cursor::EpochEnd {
                generation: g1,
                epoch: Epoch::new(1).expect("epoch"),
            },
            reason: None,
        };
        let gap_dr = Gap {
            kind: GapKind::Loss,
            next_after: Cursor::GenerationStart(g2),
            reason: Some(GapReason::ClusterRecovery),
        };
        let eob_cursor = Cursor::At {
            generation: g2,
            epoch: Epoch::new(1).expect("epoch"),
            offset: Offset::new(5).expect("offset"),
        };

        assert_eq!(verifier.push(make_record_op(inbox, g1, 1, 11)), Ok(None));
        assert_eq!(verifier.push(make_gap_op(inbox, gap_loss)), Ok(None));
        assert_eq!(verifier.push(make_gap_op(inbox, gap_dr)), Ok(None));
        assert_eq!(verifier.push(make_record_op(inbox, g2, 1, 5)), Ok(None));
        let batch = verifier
            .push(make_eob_op(inbox, eob_cursor, 4))
            .expect("valid")
            .expect("complete");
        assert_eq!(batch.items.len(), 4);
        assert_eq!(batch.next_after, eob_cursor);
    }

    #[test]
    fn dropping_first_middle_last_gap_or_eob_is_detected() {
        let g = gen_id(0x11);
        let inbox = "_INBOX.drop";
        let queue = QueueName::new("orders").expect("valid");
        let gap = Gap {
            kind: GapKind::Trimmed,
            next_after: Cursor::At {
                generation: g,
                epoch: Epoch::new(1).expect("epoch"),
                offset: Offset::new(15).expect("offset"),
            },
            reason: None,
        };
        let full = vec![
            make_record_op(inbox, g, 1, 11),
            make_gap_op(inbox, gap),
            make_record_op(inbox, g, 1, 25),
            make_record_op(inbox, g, 1, 49),
        ];
        let eob_cursor = Cursor::At {
            generation: g,
            epoch: Epoch::new(1).expect("epoch"),
            offset: Offset::new(49).expect("offset"),
        };

        // Drop each index (first, gap, middle, last) while EOB declares 4.
        for drop_idx in 0..full.len() {
            let mut v = BatchVerifier::new(inbox.into(), queue.clone(), None, 10, 1024 * 1024);
            for (i, op) in full.iter().enumerate() {
                if i != drop_idx {
                    assert_eq!(v.push(op.clone()), Ok(None));
                }
            }
            assert_eq!(
                v.push(make_eob_op(inbox, eob_cursor, 4)),
                Err(BatchVerifyError::CountMismatch {
                    expected: 4,
                    actual: 3,
                }),
                "drop index {drop_idx}"
            );
        }

        // Drop EOB.
        let mut v = BatchVerifier::new(inbox.into(), queue, None, 10, 1024 * 1024);
        for op in full {
            assert_eq!(v.push(op), Ok(None));
        }
        assert_eq!(v.finish_without_eob(), BatchVerifyError::MissingEob);
    }

    #[test]
    fn rejects_disorder_and_late_reply_to_obsolete_inbox() {
        let g = gen_id(0x11);
        let queue = QueueName::new("orders").expect("valid");

        // Out of order offsets.
        let mut v = BatchVerifier::new("_INBOX.ord".into(), queue.clone(), None, 10, 1024 * 1024);
        assert_eq!(v.push(make_record_op("_INBOX.ord", g, 1, 25)), Ok(None));
        assert!(matches!(
            v.push(make_record_op("_INBOX.ord", g, 1, 11)),
            Err(BatchVerifyError::OrderViolation(_))
        ));

        // Late reply to obsolete inbox.
        let mut v = BatchVerifier::new("_INBOX.new".into(), queue, None, 10, 1024 * 1024);
        assert_eq!(
            v.push(make_record_op("_INBOX.old", g, 1, 1)),
            Err(BatchVerifyError::UnexpectedSubject {
                expected: "_INBOX.new".into(),
                actual: "_INBOX.old".into(),
            })
        );
    }

    #[test]
    fn unknown_gap_reason_passes_through_while_unknown_kind_is_refused() {
        let g = gen_id(0x33);
        let inbox = "_INBOX.gap";
        let queue = QueueName::new("orders").expect("valid");
        let after1 = Cursor::At {
            generation: g,
            epoch: Epoch::new(1).expect("epoch"),
            offset: Offset::new(15).expect("offset"),
        };
        let after2 = Cursor::At {
            generation: g,
            epoch: Epoch::new(1).expect("epoch"),
            offset: Offset::new(20).expect("offset"),
        };
        let eob_cursor = Cursor::At {
            generation: g,
            epoch: Epoch::new(1).expect("epoch"),
            offset: Offset::new(25).expect("offset"),
        };

        let make_raw_gap = |kind: &str, next: Cursor, reason: Option<&str>| {
            let mut hdr =
                format!("NATS/1.0\r\nAutobus-Gap: {kind}\r\nAutobus-Next-After: {next}\r\n");
            if let Some(r) = reason {
                hdr.push_str(&format!("Autobus-Gap-Reason: {r}\r\n"));
            }
            hdr.push_str("\r\n");
            ServerOp::Hmsg {
                subject: inbox.to_owned(),
                sid: "1".into(),
                reply: None,
                headers: Bytes::from(hdr),
                payload: Bytes::new(),
            }
        };

        let mut v = BatchVerifier::new(inbox.into(), queue.clone(), None, 10, 1024 * 1024);
        assert_eq!(v.push(make_record_op(inbox, g, 1, 10)), Ok(None));
        assert_eq!(
            v.push(make_raw_gap("loss", after1, Some("future_reason_v2"))),
            Ok(None)
        );
        assert_eq!(
            v.push(make_raw_gap("trimmed", after2, Some("retention_tier"))),
            Ok(None)
        );
        assert_eq!(v.push(make_record_op(inbox, g, 1, 25)), Ok(None));
        let batch = v
            .push(make_eob_op(inbox, eob_cursor, 4))
            .expect("unknown gap reasons must not break reading")
            .expect("complete");
        assert_eq!(
            batch.items[1],
            VerifiedItem::Gap(VerifiedGap {
                kind: GapKind::Loss,
                next_after: after1,
                reason: Some("future_reason_v2".to_owned()),
            })
        );
        assert_eq!(
            batch.items[2],
            VerifiedItem::Gap(VerifiedGap {
                kind: GapKind::Trimmed,
                next_after: after2,
                reason: Some("retention_tier".to_owned()),
            })
        );

        // An unknown gap KIND is still refused as malformed.
        let mut v_bad = BatchVerifier::new(inbox.into(), queue, None, 10, 1024 * 1024);
        let err = v_bad
            .push(make_raw_gap("future_kind", after1, None))
            .expect_err("unknown gap kind must be refused");
        assert!(matches!(
            err,
            BatchVerifyError::Malformed(ref msg) if msg.contains("future_kind")
        ));
    }
}
