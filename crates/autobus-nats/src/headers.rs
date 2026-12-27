//! Sans-IO NATS header codec, reserved header validation and RFC 3339
//! timestamp helpers.

use std::fmt;

use autobus_core::id::GenerationId;
use autobus_core::ingress::{
    Gap, GapKind, GapReason, InvalidPublish, MAX_MSG_ID_BYTES, ReadBatch, ReadItem,
};
use autobus_core::position::Cursor;
use autobus_core::record::Record;
use bytes::{BufMut, Bytes, BytesMut};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

/// Delivery header carrying the queue name on read records.
pub const HDR_NATS_SUBJECT: &str = "Nats-Subject";
/// Delivery header carrying the generation-scoped decimal sequence.
pub const HDR_NATS_SEQUENCE: &str = "Nats-Sequence";
/// Delivery header carrying the RFC 3339 UTC millisecond timestamp.
pub const HDR_NATS_TIMESTAMP: &str = "Nats-Time-Stamp";
/// Header carrying the deduplication message ID.
pub const HDR_NATS_MSG_ID: &str = "Nats-Msg-Id";
/// Request-only header requiring an active generation on publish.
pub const HDR_EXPECTED_GENERATION: &str = "Autobus-Expected-Generation";
/// Request-only header requiring a minimum deduplication window in ms.
pub const HDR_MIN_DEDUP_MS: &str = "Autobus-Min-Dedup-Ms";
/// Delivery header carrying the exact record cursor.
pub const HDR_CURSOR: &str = "Autobus-Cursor";
/// Delivery header naming a gap kind (`loss` or `trimmed`).
pub const HDR_GAP: &str = "Autobus-Gap";
/// Delivery header carrying a gap or batch watermark cursor.
pub const HDR_NEXT_AFTER: &str = "Autobus-Next-After";
/// Delivery header carrying a gap reason (`cluster_recovery`).
pub const HDR_GAP_REASON: &str = "Autobus-Gap-Reason";
/// Delivery header carrying the record-plus-gap count in a `204 EOB` message.
pub const HDR_BATCH_COUNT: &str = "Autobus-Batch-Count";

/// Result of validating and classifying client `HPUB` headers.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ParsedPublishHeaders {
    /// Extracted `Nats-Msg-Id` value, if supplied.
    pub msg_id: Option<Bytes>,
    /// Consumed `Autobus-Expected-Generation`, if supplied.
    pub expected_generation: Option<GenerationId>,
    /// Consumed `Autobus-Min-Dedup-Ms`, if supplied.
    pub min_dedup_ms: Option<u64>,
    /// Remaining user headers serialized as `Name: value\r\n` lines.
    pub stored: Bytes,
}

/// Parses and validates a raw NATS `HPUB` header block.
///
/// Consumes `Autobus-Expected-Generation` and `Autobus-Min-Dedup-Ms`, pulls
/// `Nats-Msg-Id` into `msg_id`, rejects reserved names case-insensitively and
/// serializes the surviving user headers in `Name: value\r\n` form.
pub fn parse_publish_headers(
    raw: &[u8],
    max_header_bytes: usize,
    max_headers: usize,
) -> Result<ParsedPublishHeaders, InvalidPublish> {
    if raw.is_empty() {
        return Ok(ParsedPublishHeaders::default());
    }
    if raw.len() > max_header_bytes {
        return Err(InvalidPublish::Headers);
    }
    let text = std::str::from_utf8(raw).map_err(|_| InvalidPublish::Headers)?;
    let Some(body) = text.strip_prefix("NATS/1.0\r\n") else {
        return Err(InvalidPublish::Headers);
    };
    let Some(lines_block) = body.strip_suffix("\r\n") else {
        return Err(InvalidPublish::Headers);
    };

    let mut out = ParsedPublishHeaders::default();
    let mut stored = BytesMut::new();
    let mut count = 0usize;

    if lines_block.is_empty() {
        return Ok(out);
    }
    let Some(lines_block) = lines_block.strip_suffix("\r\n") else {
        return Err(InvalidPublish::Headers);
    };

    for line in lines_block.split("\r\n") {
        if line.is_empty() {
            return Err(InvalidPublish::Headers);
        }
        count += 1;
        if count > max_headers {
            return Err(InvalidPublish::Headers);
        }
        let Some((name, raw_value)) = line.split_once(':') else {
            return Err(InvalidPublish::Headers);
        };
        if !is_valid_header_name(name) {
            return Err(InvalidPublish::Headers);
        }
        let value = raw_value.trim_start_matches([' ', '\t']);
        if !is_valid_header_value(value) {
            return Err(InvalidPublish::Headers);
        }

        if name.eq_ignore_ascii_case(HDR_NATS_MSG_ID) {
            if out.msg_id.is_some() || value.is_empty() || value.len() > MAX_MSG_ID_BYTES {
                return Err(InvalidPublish::MsgId);
            }
            out.msg_id = Some(Bytes::copy_from_slice(value.as_bytes()));
        } else if name.eq_ignore_ascii_case(HDR_EXPECTED_GENERATION) {
            if out.expected_generation.is_some() {
                return Err(InvalidPublish::Headers);
            }
            let generation: GenerationId = value.parse().map_err(|_| InvalidPublish::Headers)?;
            out.expected_generation = Some(generation);
        } else if name.eq_ignore_ascii_case(HDR_MIN_DEDUP_MS) {
            if out.min_dedup_ms.is_some() {
                return Err(InvalidPublish::Headers);
            }
            let ms = parse_canonical_u64(value).ok_or(InvalidPublish::Headers)?;
            out.min_dedup_ms = Some(ms);
        } else if has_ascii_prefix(name, "nats-expected-") {
            return Err(InvalidPublish::UnsupportedCondition);
        } else if has_ascii_prefix(name, "nats-")
            || has_ascii_prefix(name, "autobus-")
            || name.eq_ignore_ascii_case("status")
            || name.eq_ignore_ascii_case("description")
        {
            return Err(InvalidPublish::Headers);
        } else {
            stored.put_slice(name.as_bytes());
            stored.put_slice(b": ");
            stored.put_slice(value.as_bytes());
            stored.put_slice(b"\r\n");
        }
    }

    out.stored = stored.freeze();
    Ok(out)
}

/// Validates a client-supplied user header `(name, value)` pair before sending.
pub fn validate_user_header(name: &str, value: &str) -> Result<(), InvalidPublish> {
    if !is_valid_header_name(name) || !is_valid_header_value(value) {
        return Err(InvalidPublish::Headers);
    }
    if has_ascii_prefix(name, "nats-expected-") {
        return Err(InvalidPublish::UnsupportedCondition);
    }
    if has_ascii_prefix(name, "nats-")
        || has_ascii_prefix(name, "autobus-")
        || name.eq_ignore_ascii_case("status")
        || name.eq_ignore_ascii_case("description")
    {
        return Err(InvalidPublish::Headers);
    }
    Ok(())
}

/// Encodes client `HPUB` headers from optional publish metadata and user
/// headers. Returns empty `Bytes` when there are no headers at all.
pub fn encode_publish_headers(
    msg_id: Option<&str>,
    expected_generation: Option<GenerationId>,
    min_dedup_ms: Option<u64>,
    user_headers: &[(String, String)],
) -> Bytes {
    if msg_id.is_none()
        && expected_generation.is_none()
        && min_dedup_ms.is_none()
        && user_headers.is_empty()
    {
        return Bytes::new();
    }
    let mut out = BytesMut::with_capacity(128);
    out.put_slice(b"NATS/1.0\r\n");
    if let Some(id) = msg_id {
        put_header(&mut out, HDR_NATS_MSG_ID, id);
    }
    if let Some(gen_id) = expected_generation {
        put_header(&mut out, HDR_EXPECTED_GENERATION, &gen_id.to_string());
    }
    if let Some(min_ms) = min_dedup_ms {
        put_header(&mut out, HDR_MIN_DEDUP_MS, &min_ms.to_string());
    }
    for (name, value) in user_headers {
        put_header(&mut out, name, value);
    }
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Encodes the NATS `HMSG` header block for a delivered read record.
pub fn encode_record_headers(record: &Record) -> Bytes {
    let mut out = BytesMut::with_capacity(192 + record.headers().len());
    out.put_slice(b"NATS/1.0\r\n");
    put_header(&mut out, HDR_NATS_SUBJECT, record.queue().as_str());
    put_header(
        &mut out,
        HDR_NATS_SEQUENCE,
        &record.position().seq().to_string(),
    );
    put_header(
        &mut out,
        HDR_NATS_TIMESTAMP,
        &format_rfc3339_ms(record.timestamp_ms()),
    );
    put_header(
        &mut out,
        HDR_CURSOR,
        &record.position().cursor().to_string(),
    );
    if let Some(msg_id) = record.msg_id() {
        out.put_slice(HDR_NATS_MSG_ID.as_bytes());
        out.put_slice(b": ");
        out.put_slice(msg_id);
        out.put_slice(b"\r\n");
    }
    out.put_slice(record.headers());
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Encodes the NATS `HMSG` header block for a delivered gap message.
pub fn encode_gap_headers(gap: &Gap) -> Bytes {
    let mut out = BytesMut::with_capacity(128);
    out.put_slice(b"NATS/1.0\r\n");
    let kind = match gap.kind {
        GapKind::Loss => "loss",
        GapKind::Trimmed => "trimmed",
    };
    put_header(&mut out, HDR_GAP, kind);
    put_header(&mut out, HDR_NEXT_AFTER, &gap.next_after.to_string());
    if let Some(GapReason::ClusterRecovery) = gap.reason {
        put_header(&mut out, HDR_GAP_REASON, "cluster_recovery");
    }
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Encodes the NATS `HMSG` header block for `NATS/1.0 204 EOB`.
pub fn encode_eob_headers(next_after: Cursor, count: usize) -> Bytes {
    let mut out = BytesMut::with_capacity(128);
    out.put_slice(b"NATS/1.0 204 EOB\r\n");
    put_header(&mut out, HDR_NEXT_AFTER, &next_after.to_string());
    put_header(&mut out, HDR_BATCH_COUNT, &count.to_string());
    out.put_slice(b"\r\n");
    out.freeze()
}

/// Maximum wire bytes that delivery headers can add over a record's canonical
/// [`Record::encoded_len`].
///
/// A record's canonical encoding reserves 49 fixed bytes plus optional 4-byte
/// message-ID count, whereas NATS delivery headers (`NATS/1.0`,
/// `Nats-Subject`, `Nats-Sequence`, `Nats-Time-Stamp`, `Autobus-Cursor`,
/// optional `Nats-Msg-Id` and terminating CRLF) occupy at most 196 fixed bytes
/// (net +147 bytes). Using 160 keeps a small margin for future date widths.
pub const MAX_RECORD_DELIVERY_OVERHEAD: u64 = 160;

/// One encoded `HMSG` item produced from a backend [`ReadBatch`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FramedItem {
    /// Encoded NATS `HMSG` header block.
    pub headers: Bytes,
    /// Record payload (empty for gaps).
    pub payload: Bytes,
}

/// Wire-bounded read batch framed by the edge.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct FramedReadBatch {
    /// Encoded record and gap `HMSG` items fitting within the client's
    /// `max_bytes`.
    pub items: Vec<FramedItem>,
    /// End-of-batch `Autobus-Next-After` watermark: the backend's watermark
    /// when all items fit, or the cursor of the last kept item when the tail
    /// was cut.
    pub next_after: Cursor,
}

/// Encodes `batch` for wire delivery while enforcing the client's wire
/// `max_bytes` limit.
///
/// Cuts any trailing items that would push total wire bytes (`headers +
/// payload`) past `max_bytes`, rolling `next_after` back to the last kept
/// item's cursor. If the very first item exceeds `max_bytes`, returns
/// `Err(required_wire_bytes)`.
pub fn frame_read_batch(batch: ReadBatch, max_bytes: u64) -> Result<FramedReadBatch, u64> {
    let mut items = Vec::with_capacity(batch.items.len());
    let mut used_bytes: u64 = 0;
    let mut last_kept_cursor: Option<Cursor> = None;
    let mut truncated = false;

    for item in batch.items {
        let (headers, payload, cursor) = match item {
            ReadItem::Record(record) => {
                let cursor = record.position().cursor();
                let headers = encode_record_headers(&record);
                let payload = record.payload().clone();
                (headers, payload, cursor)
            }
            ReadItem::Gap(gap) => (encode_gap_headers(&gap), Bytes::new(), gap.next_after),
        };
        let wire_bytes = (headers.len() + payload.len()) as u64;
        if items.is_empty() && wire_bytes > max_bytes {
            return Err(wire_bytes);
        }
        if used_bytes.saturating_add(wire_bytes) > max_bytes {
            truncated = true;
            break;
        }
        used_bytes = used_bytes.saturating_add(wire_bytes);
        last_kept_cursor = Some(cursor);
        items.push(FramedItem { headers, payload });
    }

    let next_after = if truncated {
        last_kept_cursor.expect("kept list is non-empty when batch is truncated")
    } else {
        batch.next_after
    };
    Ok(FramedReadBatch { items, next_after })
}

/// Exact wire byte size (delivery header block plus payload) of one
/// [`ReadItem`], used to check `max_bytes` consistently.
pub fn read_item_wire_bytes(item: &ReadItem) -> u64 {
    match item {
        ReadItem::Record(record) => {
            (encode_record_headers(record).len() + record.payload().len()) as u64
        }
        ReadItem::Gap(gap) => encode_gap_headers(gap).len() as u64,
    }
}

/// Parsed NATS `HMSG` header block received by a client.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WireHeaders {
    /// Optional status code on the `NATS/1.0` status line (e.g. `204`).
    pub status: Option<u16>,
    /// Optional status description (e.g. `EOB`).
    pub description: Option<String>,
    /// Header entries in wire order, preserving repeated keys.
    pub entries: Vec<(String, String)>,
}

impl WireHeaders {
    /// Returns the first header value matching `name` case-insensitively.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.entries
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// Error parsing a NATS `HMSG` header block.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HeaderParseError(&'static str);

impl fmt::Display for HeaderParseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl std::error::Error for HeaderParseError {}

/// Parses a server-sent `HMSG` header block (`NATS/1.0 [code [desc]]\r\n...`).
pub fn parse_wire_headers(raw: &[u8]) -> Result<WireHeaders, HeaderParseError> {
    let text = std::str::from_utf8(raw).map_err(|_| HeaderParseError("headers are not UTF-8"))?;
    let Some((first_line, rest)) = text.split_once("\r\n") else {
        return Err(HeaderParseError("missing header version line"));
    };
    let Some(after_ver) = first_line.strip_prefix("NATS/1.0") else {
        return Err(HeaderParseError(
            "header block does not start with NATS/1.0",
        ));
    };
    let (status, description) = if after_ver.is_empty() {
        (None, None)
    } else {
        let rest_status = after_ver
            .strip_prefix(' ')
            .ok_or(HeaderParseError("malformed NATS/1.0 status line"))?
            .trim_start_matches(' ');
        if rest_status.is_empty() {
            (None, None)
        } else {
            let (code_str, desc) = match rest_status.split_once(' ') {
                Some((c, d)) => (c, Some(d.trim().to_owned()).filter(|s| !s.is_empty())),
                None => (rest_status, None),
            };
            let code = code_str
                .parse::<u16>()
                .map_err(|_| HeaderParseError("invalid status code"))?;
            (Some(code), desc)
        }
    };

    let Some(lines_block) = rest.strip_suffix("\r\n") else {
        return Err(HeaderParseError("header block missing terminating CRLF"));
    };

    let mut entries = Vec::new();
    if !lines_block.is_empty() {
        let Some(lines_block) = lines_block.strip_suffix("\r\n") else {
            return Err(HeaderParseError("header block missing blank line"));
        };
        for line in lines_block.split("\r\n") {
            let Some((name, val)) = line.split_once(':') else {
                return Err(HeaderParseError("header line missing colon"));
            };
            if !is_valid_header_name(name) {
                return Err(HeaderParseError("invalid header name"));
            }
            let val = val.trim_start_matches([' ', '\t']);
            if !is_valid_header_value(val) {
                return Err(HeaderParseError("invalid header value"));
            }
            entries.push((name.to_owned(), val.to_owned()));
        }
    }

    Ok(WireHeaders {
        status,
        description,
        entries,
    })
}

/// Formats Unix epoch milliseconds as RFC 3339 UTC with millisecond precision.
pub fn format_rfc3339_ms(ms: u64) -> String {
    let nanos = i128::from(ms) * 1_000_000;
    let dt = OffsetDateTime::from_unix_timestamp_nanos(nanos).unwrap_or(OffsetDateTime::UNIX_EPOCH);
    let date = dt.date();
    let (h, m, s, millis) = (dt.hour(), dt.minute(), dt.second(), dt.millisecond());
    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}.{:03}Z",
        date.year(),
        u8::from(date.month()),
        date.day(),
        h,
        m,
        s,
        millis
    )
}

/// Parses an RFC 3339 timestamp to Unix epoch milliseconds, rounding any
/// sub-millisecond fraction upward so inclusive `start_time` bounds stay
/// exact.
pub fn parse_rfc3339_ceil_ms(text: &str) -> Result<u64, HeaderParseError> {
    let dt = OffsetDateTime::parse(text, &Rfc3339)
        .map_err(|_| HeaderParseError("invalid RFC 3339 timestamp"))?;
    let nanos = dt.unix_timestamp_nanos();
    if nanos < 0 {
        return Err(HeaderParseError("timestamp precedes Unix epoch"));
    }
    let ms = (nanos + 999_999) / 1_000_000;
    u64::try_from(ms).map_err(|_| HeaderParseError("timestamp overflows u64 milliseconds"))
}

fn put_header(out: &mut BytesMut, name: &str, value: &str) {
    out.put_slice(name.as_bytes());
    out.put_slice(b": ");
    out.put_slice(value.as_bytes());
    out.put_slice(b"\r\n");
}

fn is_valid_header_name(name: &str) -> bool {
    !name.is_empty() && name.bytes().all(|b| b.is_ascii_graphic() && b != b':')
}

fn is_valid_header_value(value: &str) -> bool {
    value
        .bytes()
        .all(|b| b != b'\r' && b != b'\n' && b != 0 && (b >= 0x20 || b == b'\t'))
}

fn has_ascii_prefix(text: &str, prefix_lower: &str) -> bool {
    text.len() >= prefix_lower.len()
        && text[..prefix_lower.len()].eq_ignore_ascii_case(prefix_lower)
}

fn parse_canonical_u64(text: &str) -> Option<u64> {
    let bytes = text.as_bytes();
    let ok = match bytes {
        [] => false,
        [b'0'] => true,
        [b'0', ..] => false,
        _ => bytes.iter().all(u8::is_ascii_digit),
    };
    if ok { text.parse().ok() } else { None }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{Epoch, Offset};
    use autobus_core::position::Position;
    use autobus_core::queue::QueueName;
    use autobus_core::record::RecordFields;

    use super::*;

    #[test]
    fn publish_headers_extract_conditions_and_preserve_user_headers() {
        let gen_str = "7d91aa3f8e6d4920b65a741ac5500cef";
        let raw = format!(
            "NATS/1.0\r\n\
             nats-msg-id: m-1\r\n\
             autobus-expected-generation: {gen_str}\r\n\
             Autobus-Min-Dedup-Ms: 120000\r\n\
             X-Tag: alpha\r\n\
             X-Tag: beta\r\n\
             \r\n"
        );
        let parsed = parse_publish_headers(raw.as_bytes(), 16 * 1024, 64).expect("valid");
        assert_eq!(parsed.msg_id, Some(Bytes::from_static(b"m-1")));
        assert_eq!(
            parsed.expected_generation,
            Some(gen_str.parse().expect("valid gen"))
        );
        assert_eq!(parsed.min_dedup_ms, Some(120_000));
        assert_eq!(
            parsed.stored,
            Bytes::from_static(b"X-Tag: alpha\r\nX-Tag: beta\r\n")
        );
    }

    #[test]
    fn reserved_and_invalid_publish_headers_are_rejected() {
        let cases = [
            (
                "NATS/1.0\r\nNats-Expected-Stream: s1\r\n\r\n",
                InvalidPublish::UnsupportedCondition,
            ),
            (
                "NATS/1.0\r\nnats-expected-last-sequence: 1\r\n\r\n",
                InvalidPublish::UnsupportedCondition,
            ),
            (
                "NATS/1.0\r\nNats-Subject: orders\r\n\r\n",
                InvalidPublish::Headers,
            ),
            (
                "NATS/1.0\r\nAutobus-Cursor: x\r\n\r\n",
                InvalidPublish::Headers,
            ),
            ("NATS/1.0\r\nStatus: 204\r\n\r\n", InvalidPublish::Headers),
            (
                "NATS/1.0\r\ndescription: EOB\r\n\r\n",
                InvalidPublish::Headers,
            ),
            ("NATS/1.0\r\nNats-Msg-Id: \r\n\r\n", InvalidPublish::MsgId),
            (
                "NATS/1.0\r\nNats-Msg-Id: a\r\nNats-Msg-Id: b\r\n\r\n",
                InvalidPublish::MsgId,
            ),
            ("NATS/1.0 204 EOB\r\n\r\n", InvalidPublish::Headers),
        ];
        for (raw, expected) in cases {
            assert_eq!(
                parse_publish_headers(raw.as_bytes(), 16 * 1024, 64),
                Err(expected),
                "{raw:?}"
            );
        }

        let long_id = format!("NATS/1.0\r\nNats-Msg-Id: {}\r\n\r\n", "x".repeat(256));
        assert_eq!(
            parse_publish_headers(long_id.as_bytes(), 16 * 1024, 64),
            Err(InvalidPublish::MsgId)
        );
    }

    #[test]
    fn record_gap_and_eob_headers_round_trip() {
        let generation: GenerationId = "7d91aa3f8e6d4920b65a741ac5500cef".parse().expect("valid");
        let pos = Position::new(
            generation,
            Epoch::new(7).expect("epoch"),
            Offset::new(42).expect("offset"),
        )
        .expect("pos");
        let record = Record::new(RecordFields {
            position: pos,
            queue: QueueName::new("orders").expect("valid"),
            timestamp_ms: 1_700_000_000_123,
            msg_id: Some(Bytes::from_static(b"id-1")),
            headers: Bytes::from_static(b"X-Env: prod\r\n"),
            payload: Bytes::from_static(b"hi"),
        });
        let raw = encode_record_headers(&record);
        let parsed = parse_wire_headers(&raw).expect("valid");
        assert_eq!(parsed.status, None);
        assert_eq!(parsed.get(HDR_NATS_SUBJECT), Some("orders"));
        assert_eq!(parsed.get(HDR_NATS_SEQUENCE), Some("7696581394474"));
        assert_eq!(
            parsed.get(HDR_NATS_TIMESTAMP),
            Some("2023-11-14T22:13:20.123Z")
        );
        assert_eq!(
            parsed.get(HDR_CURSOR),
            Some("7d91aa3f8e6d4920b65a741ac5500cef:7:42")
        );
        assert_eq!(parsed.get(HDR_NATS_MSG_ID), Some("id-1"));
        assert_eq!(parsed.get("X-Env"), Some("prod"));

        let gap_raw = encode_gap_headers(&Gap {
            kind: GapKind::Loss,
            next_after: Cursor::GenerationStart(generation),
            reason: Some(GapReason::ClusterRecovery),
        });
        let gap_parsed = parse_wire_headers(&gap_raw).expect("valid");
        assert_eq!(gap_parsed.get(HDR_GAP), Some("loss"));
        assert_eq!(gap_parsed.get(HDR_GAP_REASON), Some("cluster_recovery"));

        let eob_raw = encode_eob_headers(pos.cursor(), 3);
        let eob_parsed = parse_wire_headers(&eob_raw).expect("valid");
        assert_eq!(eob_parsed.status, Some(204));
        assert_eq!(eob_parsed.description.as_deref(), Some("EOB"));
        assert_eq!(eob_parsed.get(HDR_BATCH_COUNT), Some("3"));
    }

    #[test]
    fn rfc3339_rounds_sub_millisecond_start_time_up() {
        assert_eq!(
            parse_rfc3339_ceil_ms("2023-11-14T22:13:20.123Z"),
            Ok(1_700_000_000_123)
        );
        assert_eq!(
            parse_rfc3339_ceil_ms("2023-11-14T22:13:20.123000001Z"),
            Ok(1_700_000_000_124)
        );
        assert_eq!(
            parse_rfc3339_ceil_ms("2023-11-14T22:13:20.123999999Z"),
            Ok(1_700_000_000_124)
        );
        assert_eq!(
            format_rfc3339_ms(1_700_000_000_123),
            "2023-11-14T22:13:20.123Z"
        );
    }

    #[test]
    fn frame_read_batch_cuts_tail_updates_watermark_and_bounds_overhead() {
        let gen_id: GenerationId = "7d91aa3f8e6d4920b65a741ac5500cef".parse().expect("valid");
        let max_record = Record::new(RecordFields {
            position: Position::new(gen_id, Epoch::MAX, Offset::MAX).expect("pos"),
            queue: QueueName::new(&"q".repeat(QueueName::MAX_BYTES)).expect("q"),
            timestamp_ms: 4_102_444_800_999,
            msg_id: Some(Bytes::from(vec![b'm'; MAX_MSG_ID_BYTES])),
            headers: Bytes::from_static(b"X-K: v\r\n"),
            payload: Bytes::from_static(b"hello"),
        });
        let wire_len = read_item_wire_bytes(&ReadItem::Record(max_record.clone()));
        assert!(
            wire_len <= max_record.encoded_len() as u64 + MAX_RECORD_DELIVERY_OVERHEAD,
            "wire={wire_len}, encoded={}",
            max_record.encoded_len()
        );

        let make_rec = |off: u64| {
            Record::new(RecordFields {
                position: Position::new(gen_id, Epoch::FIRST, Offset::new(off).expect("o"))
                    .expect("p"),
                queue: QueueName::new("orders").expect("q"),
                timestamp_ms: 1_700_000_000_000 + off,
                msg_id: None,
                headers: Bytes::new(),
                payload: Bytes::from(vec![b'a'; 100]),
            })
        };
        let r1 = make_rec(1);
        let r2 = make_rec(2);
        let r3 = make_rec(3);
        let one_wire = read_item_wire_bytes(&ReadItem::Record(r1.clone()));

        let too_small = frame_read_batch(
            ReadBatch {
                items: vec![ReadItem::Record(r1.clone())],
                next_after: r1.position().cursor(),
            },
            one_wire - 1,
        );
        assert_eq!(too_small, Err(one_wire));

        let batch = ReadBatch {
            items: vec![
                ReadItem::Record(r1),
                ReadItem::Record(r2.clone()),
                ReadItem::Record(r3.clone()),
            ],
            next_after: r3.position().cursor(),
        };
        let framed = frame_read_batch(batch, one_wire * 2 + 10).expect("cut to 2");
        assert_eq!(framed.items.len(), 2);
        assert_eq!(framed.next_after, r2.position().cursor());
    }

    #[test]
    fn all_wire_headers_match_exact_bytes() {
        let generation: GenerationId = "7d91aa3f8e6d4920b65a741ac5500cef".parse().expect("valid");
        let pos = Position::new(
            generation,
            Epoch::new(7).expect("epoch"),
            Offset::new(42).expect("offset"),
        )
        .expect("pos");
        let record = Record::new(RecordFields {
            position: pos,
            queue: QueueName::new("orders").expect("valid"),
            timestamp_ms: 1_700_000_000_123,
            msg_id: Some(Bytes::from_static(b"id-1")),
            headers: Bytes::from_static(b"X-Env: prod\r\n"),
            payload: Bytes::from_static(b"hi"),
        });

        let publish_actual = encode_publish_headers(
            Some("id-1"),
            Some(generation),
            Some(120_000),
            &[("X-Env".to_owned(), "prod".to_owned())],
        );
        let publish_expected = concat!(
            "NATS/1.0\r\n",
            "Nats-Msg-Id: id-1\r\n",
            "Autobus-Expected-Generation: 7d91aa3f8e6d4920b65a741ac5500cef\r\n",
            "Autobus-Min-Dedup-Ms: 120000\r\n",
            "X-Env: prod\r\n",
            "\r\n",
        );

        let record_actual = encode_record_headers(&record);
        let record_expected = concat!(
            "NATS/1.0\r\n",
            "Nats-Subject: orders\r\n",
            "Nats-Sequence: 7696581394474\r\n",
            "Nats-Time-Stamp: 2023-11-14T22:13:20.123Z\r\n",
            "Autobus-Cursor: 7d91aa3f8e6d4920b65a741ac5500cef:7:42\r\n",
            "Nats-Msg-Id: id-1\r\n",
            "X-Env: prod\r\n",
            "\r\n",
        );

        let gap_actual = encode_gap_headers(&Gap {
            kind: GapKind::Loss,
            next_after: Cursor::GenerationStart(generation),
            reason: Some(GapReason::ClusterRecovery),
        });
        let gap_expected = concat!(
            "NATS/1.0\r\n",
            "Autobus-Gap: loss\r\n",
            "Autobus-Next-After: 7d91aa3f8e6d4920b65a741ac5500cef:0:0\r\n",
            "Autobus-Gap-Reason: cluster_recovery\r\n",
            "\r\n",
        );

        let eob_actual = encode_eob_headers(pos.cursor(), 3);
        let eob_expected = concat!(
            "NATS/1.0 204 EOB\r\n",
            "Autobus-Next-After: 7d91aa3f8e6d4920b65a741ac5500cef:7:42\r\n",
            "Autobus-Batch-Count: 3\r\n",
            "\r\n",
        );

        // Compare every block before failing so renaming all headers at once
        // reports every changed name in one run.
        let mut mismatches = Vec::new();
        for (kind, actual, expected) in [
            ("publish", publish_actual.as_ref(), publish_expected),
            ("record", record_actual.as_ref(), record_expected),
            ("gap", gap_actual.as_ref(), gap_expected),
            ("eob", eob_actual.as_ref(), eob_expected),
        ] {
            if actual != expected.as_bytes() {
                mismatches.push(format!(
                    "{kind} headers changed:\n  actual:   {:?}\n  expected: {:?}",
                    String::from_utf8_lossy(actual),
                    expected,
                ));
            }
        }
        assert!(
            mismatches.is_empty(),
            "wire headers changed (clients of other versions read and write these exact bytes):\n{}",
            mismatches.join("\n")
        );

        let parsed = parse_publish_headers(publish_expected.as_bytes(), 16 * 1024, 64)
            .expect("pinned publish headers must parse");
        assert_eq!(parsed.msg_id, Some(Bytes::from_static(b"id-1")));
        assert_eq!(parsed.expected_generation, Some(generation));
        assert_eq!(parsed.min_dedup_ms, Some(120_000));
        assert_eq!(parsed.stored, Bytes::from_static(b"X-Env: prod\r\n"));
    }
}
