//! The record: one appended message and its checksum.

use std::fmt;

use bytes::Bytes;

use crate::codec::{Decode, DecodeError, Encode, Reader, encode_count};
use crate::position::Position;
use crate::queue::QueueName;

/// One record of a queue.
///
/// The sequencer builds a record once and computes its CRC32C then. Every
/// later holder carries the checksum unchanged and verifies it, so damage
/// in memory, in transit or on disk is detected against the value the
/// sequencer saw, not against a recomputed one.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Record {
    position: Position,
    queue: QueueName,
    timestamp_ms: u64,
    msg_id: Option<Bytes>,
    headers: Bytes,
    payload: Bytes,
    crc: u32,
}

/// The contents of a record before it is sealed with a checksum.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RecordFields {
    /// Where the record sits in its shard.
    pub position: Position,
    /// The queue the record belongs to.
    pub queue: QueueName,
    /// Sequencer wall clock at assignment, in milliseconds since the Unix
    /// epoch. Non-decreasing within an epoch.
    pub timestamp_ms: u64,
    /// The publisher's message ID, the deduplication key within the queue.
    pub msg_id: Option<Bytes>,
    /// The stored header lines, each `Name: value\r\n`, empty when the
    /// publish had none. Request-only and delivery headers are not stored.
    pub headers: Bytes,
    /// The payload.
    pub payload: Bytes,
}

/// A record whose bytes do not match its checksum.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ChecksumMismatch {
    /// The position the damaged record claims.
    pub position: Position,
}

impl fmt::Display for ChecksumMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "record {} fails its CRC32C", self.position)
    }
}

impl std::error::Error for ChecksumMismatch {}

// Bytes of an encoded record besides the queue name, message ID, headers
// and payload: queue count, generation, packed sequence, timestamp,
// message ID tag, header count, payload count and checksum.
const FIXED_LEN: usize = 4 + 16 + 8 + 8 + 1 + 4 + 4 + 4;

impl Record {
    /// Seals `fields` into a record, computing its checksum.
    pub fn new(fields: RecordFields) -> Self {
        let mut record = Self {
            position: fields.position,
            queue: fields.queue,
            timestamp_ms: fields.timestamp_ms,
            msg_id: fields.msg_id,
            headers: fields.headers,
            payload: fields.payload,
            crc: 0,
        };
        record.crc = record.compute_crc();
        record
    }

    /// Rebuilds a record from stored fields and the checksum stored with
    /// them, failing if they disagree.
    pub fn from_parts(fields: RecordFields, crc: u32) -> Result<Self, ChecksumMismatch> {
        let record = Self::new(fields);
        if record.crc == crc {
            Ok(record)
        } else {
            Err(ChecksumMismatch {
                position: record.position,
            })
        }
    }

    /// Where the record sits in its shard.
    pub fn position(&self) -> Position {
        self.position
    }

    /// The queue the record belongs to.
    pub fn queue(&self) -> &QueueName {
        &self.queue
    }

    /// Sequencer wall clock at assignment, in milliseconds since the Unix
    /// epoch.
    pub fn timestamp_ms(&self) -> u64 {
        self.timestamp_ms
    }

    /// The publisher's message ID, if it sent one.
    pub fn msg_id(&self) -> Option<&Bytes> {
        self.msg_id.as_ref()
    }

    /// The stored header lines.
    pub fn headers(&self) -> &Bytes {
        &self.headers
    }

    /// The payload.
    pub fn payload(&self) -> &Bytes {
        &self.payload
    }

    /// CRC32C over the canonical encoding of every other field.
    pub fn crc(&self) -> u32 {
        self.crc
    }

    /// The largest canonical encoding of a record whose headers and
    /// payload together take `payload` bytes: with the longest queue name
    /// and the longest message ID.
    pub const fn max_encoded_len(payload: usize) -> usize {
        FIXED_LEN + QueueName::MAX_BYTES + 4 + crate::ingress::MAX_MSG_ID_BYTES + payload
    }

    /// Size of the canonical encoding, the unit of every logical byte
    /// budget.
    pub fn encoded_len(&self) -> usize {
        FIXED_LEN
            + self.queue.as_str().len()
            + self.msg_id.as_ref().map_or(0, |id| 4 + id.len())
            + self.headers.len()
            + self.payload.len()
    }

    /// Size of the body: the encoding without the leading queue name.
    pub fn body_len(&self) -> usize {
        self.encoded_len() - 4 - self.queue.as_str().len()
    }

    /// Appends the body: everything after the queue name, checksum
    /// included. A store that groups records by queue writes the name once
    /// and then one body per record.
    pub fn encode_body(&self, out: &mut Vec<u8>) {
        self.position.encode(out);
        self.timestamp_ms.encode(out);
        self.msg_id.encode(out);
        self.headers.encode(out);
        self.payload.encode(out);
        self.crc.encode(out);
    }

    /// Reads one body stored under `queue` and verifies its checksum, which
    /// covers the queue name as well.
    pub fn decode_body(queue: &QueueName, reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let fields = RecordFields {
            position: Position::decode(reader)?,
            queue: queue.clone(),
            timestamp_ms: u64::decode(reader)?,
            msg_id: Option::decode(reader)?,
            headers: Bytes::decode(reader)?,
            payload: Bytes::decode(reader)?,
        };
        let crc = u32::decode(reader)?;
        Self::from_parts(fields, crc).map_err(|_| DecodeError::InvalidValue("record checksum"))
    }

    // Feeds the encoding piece by piece so the payload is never copied.
    fn compute_crc(&self) -> u32 {
        let mut prefix = Vec::with_capacity(FIXED_LEN + self.queue.as_str().len());
        self.queue.encode(&mut prefix);
        self.position.encode(&mut prefix);
        self.timestamp_ms.encode(&mut prefix);
        match &self.msg_id {
            None => prefix.push(0),
            Some(id) => {
                prefix.push(1);
                encode_count(id.len(), &mut prefix);
            }
        }
        let mut crc = crc32c::crc32c(&prefix);
        if let Some(id) = &self.msg_id {
            crc = crc32c::crc32c_append(crc, id);
        }
        for part in [&self.headers, &self.payload] {
            let mut count = Vec::with_capacity(4);
            encode_count(part.len(), &mut count);
            crc = crc32c::crc32c_append(crc, &count);
            crc = crc32c::crc32c_append(crc, part);
        }
        crc
    }
}

/// Encoded as the queue name followed by the body: generation, packed
/// sequence, timestamp, optional message ID, headers, payload and a CRC32C
/// over every preceding byte, queue name included.
impl Encode for Record {
    fn encode(&self, out: &mut Vec<u8>) {
        out.reserve(self.encoded_len());
        self.queue.encode(out);
        self.encode_body(out);
    }
}

impl Decode for Record {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let queue = QueueName::decode(reader)?;
        Self::decode_body(&queue, reader)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::id::{Epoch, GenerationId, Offset};

    fn fields() -> RecordFields {
        RecordFields {
            position: Position::new(
                GenerationId([0x11; 16]),
                Epoch::new(7).expect("epoch"),
                Offset::new(42).expect("offset"),
            )
            .expect("record position"),
            queue: QueueName::new("orders").expect("valid"),
            timestamp_ms: 1_800_000_000_123,
            msg_id: Some(Bytes::from_static(b"m1")),
            headers: Bytes::from_static(b"Trace: abc\r\n"),
            payload: Bytes::from_static(b"{\"id\":101}"),
        }
    }

    #[test]
    fn crc32c_is_the_castagnoli_polynomial() {
        assert_eq!(crc32c::crc32c(b"123456789"), 0xE306_9283);
    }

    #[test]
    fn checksum_covers_the_encoding_of_every_other_field() {
        let record = Record::new(fields());
        let encoded = record.to_bytes();
        assert_eq!(encoded.len(), record.encoded_len());
        let (body, crc) = encoded.split_at(encoded.len() - 4);
        assert_eq!(crc, crc32c::crc32c(body).to_le_bytes());
        assert_eq!(record.crc(), crc32c::crc32c(body));
        assert_eq!(Record::from_slice(&encoded), Ok(record));
    }

    #[test]
    fn layout_is_queue_then_body() {
        let mut expected = vec![6, 0, 0, 0];
        expected.extend_from_slice(b"orders");
        let body_start = expected.len();
        expected.extend_from_slice(&[0x11; 16]);
        expected.extend_from_slice(&((7_u64 << 40) | 42).to_le_bytes());
        expected.extend_from_slice(&1_800_000_000_123_u64.to_le_bytes());
        expected.extend_from_slice(&[1, 2, 0, 0, 0]);
        expected.extend_from_slice(b"m1");
        expected.extend_from_slice(&[12, 0, 0, 0]);
        expected.extend_from_slice(b"Trace: abc\r\n");
        expected.extend_from_slice(&[10, 0, 0, 0]);
        expected.extend_from_slice(b"{\"id\":101}");
        let crc = crc32c::crc32c(&expected);
        expected.extend_from_slice(&crc.to_le_bytes());

        let record = Record::new(fields());
        assert_eq!(record.to_bytes(), expected);

        let mut body = Vec::new();
        record.encode_body(&mut body);
        assert_eq!(body, expected[body_start..]);
        assert_eq!(body.len(), record.body_len());
    }

    #[test]
    fn a_body_verifies_only_under_its_own_queue() {
        let record = Record::new(fields());
        let mut body = Vec::new();
        record.encode_body(&mut body);

        let mut reader = Reader::new(&body);
        assert_eq!(
            Record::decode_body(record.queue(), &mut reader),
            Ok(record.clone())
        );
        assert_eq!(reader.finish(), Ok(()));

        let other = QueueName::new("orderz").expect("valid");
        assert_eq!(
            Record::decode_body(&other, &mut Reader::new(&body)),
            Err(DecodeError::InvalidValue("record checksum"))
        );
    }

    #[test]
    fn a_record_without_id_headers_or_payload_still_round_trips() {
        let record = Record::new(RecordFields {
            msg_id: None,
            headers: Bytes::new(),
            payload: Bytes::new(),
            ..fields()
        });
        let encoded = record.to_bytes();
        assert_eq!(encoded.len(), record.encoded_len());
        assert_eq!(Record::from_slice(&encoded), Ok(record));
    }

    #[test]
    fn any_flipped_bit_fails_the_checksum() {
        let record = Record::new(fields());
        let encoded = record.to_bytes();
        for index in 0..encoded.len() {
            for bit in 0..8 {
                let mut damaged = encoded.clone();
                damaged[index] ^= 1 << bit;
                assert!(
                    Record::from_slice(&damaged).is_err(),
                    "byte {index} bit {bit}"
                );
            }
        }
        let mut damaged = encoded;
        let last = damaged.len() - 5;
        damaged[last] ^= 0x01;
        assert_eq!(
            Record::from_slice(&damaged),
            Err(DecodeError::InvalidValue("record checksum"))
        );
    }

    #[test]
    fn stored_parts_are_checked_against_the_stored_checksum() {
        let record = Record::new(fields());
        assert_eq!(
            Record::from_parts(fields(), record.crc()),
            Ok(record.clone())
        );
        let altered = RecordFields {
            payload: Bytes::from_static(b"{\"id\":102}"),
            ..fields()
        };
        assert_eq!(
            Record::from_parts(altered, record.crc()),
            Err(ChecksumMismatch {
                position: record.position()
            })
        );
    }

    #[test]
    fn decoding_shares_the_payload_with_the_input() {
        let input = Bytes::from(Record::new(fields()).to_bytes());
        let record = Record::from_bytes(&input).expect("canonical");
        let start = input.len() - 4 - record.payload().len();
        assert_eq!(record.payload().as_ptr(), input[start..].as_ptr());
    }
}
