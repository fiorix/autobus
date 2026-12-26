//! One self-describing, independently verifiable payload block.

use std::collections::BTreeMap;
use std::io;

use autobus_core::codec::{Decode, Encode, Reader};
use autobus_core::codec_struct;
use autobus_core::id::{EpochKey, Offset, Slot};
use autobus_core::queue::QueueName;
use autobus_core::range::OffsetRange;
use autobus_core::record::Record;
use bytes::Bytes;
use crc32c::{crc32c, crc32c_append};

use crate::io::invalid;
use crate::partition::data_path;

// Each ends in the number of its format. When one of them changes, the number
// of the journal has to count up as well: that is where a version stops which
// does not know the new one.
pub(crate) const MAGIC: [u8; 8] = *b"ABDATA02";
pub(crate) const COPY_MAGIC: [u8; 8] = *b"ABCOPY03";
pub(crate) const END: [u8; 8] = *b"ABEND001";

// Every version begins a block with the same four things: its format, the
// length of the head, a CRC of all of the head but itself, and the address.
// By them a version tells a block that it does not know from a damaged one.
// The last of them is the first field of `Header`.
const CRC: usize = 12;
const PREFIX: usize = 16;

pub(crate) type Keyed = (EpochKey, Record);
type Groups<'a> = BTreeMap<(EpochKey, &'a QueueName), Vec<&'a Record>>;
type Ids = Vec<(u32, Offset, Bytes)>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Address {
    pub part: u64,
    pub seq: u64,
    pub offset: u64,
    pub len: u32,
}
codec_struct!(Address {
    part,
    seq,
    offset,
    len
});

#[derive(Clone, Debug)]
pub(crate) struct Chunk {
    pub key: EpochKey,
    pub offsets: Vec<Offset>,
    pub len: u32,
    pub crc: u32,
}
codec_struct!(Chunk {
    key,
    offsets,
    len,
    crc
});

#[derive(Clone, Debug)]
pub(crate) struct Header {
    pub address: Address,
    pub estimate: u64,
    pub ranges: BTreeMap<EpochKey, (OffsetRange, Offset)>,
    pub chunks: Vec<Chunk>,
    pub summary_len: u32,
    pub summary_crc: u32,
}
codec_struct!(Header {
    address,
    estimate,
    ranges,
    chunks,
    summary_len,
    summary_crc
});

// Copies use their own block version. The stamp is under the header CRC
// and survives even when the completion frame did not reach the journal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Stamp {
    pub decided_at: Slot,
    pub required_slot: Slot,
}
codec_struct!(Stamp {
    decided_at,
    required_slot
});

pub(crate) struct Encoded {
    pub header: Header,
    pub bytes: Vec<u8>,
}

// Upper bound per record including a private range, chunk, offset,
// summary entry and counts. A block always has room for its own envelope.
pub(crate) const ENVELOPE: usize = 128;
pub(crate) const OVERHEAD: usize = 128;
pub(crate) fn charge(record: &Record) -> usize {
    record.encoded_len() + record.msg_id().map_or(0, Bytes::len) + OVERHEAD
}

pub(crate) fn encode(
    mut address: Address,
    estimate: u64,
    records: &[Keyed],
    commits: &BTreeMap<EpochKey, Offset>,
    stamp: Option<Stamp>,
    alignment: usize,
) -> Encoded {
    let mut groups = Groups::new();
    let mut spans = BTreeMap::new();
    for (key, r) in records {
        groups.entry((*key, r.queue())).or_default().push(r);
        let off = r.position().offset();
        let pair = spans.entry(*key).or_insert((off, off));
        pair.1 = off;
    }
    let ranges = spans
        .into_iter()
        .map(|(k, (lo, hi))| {
            (
                k,
                (
                    OffsetRange::new(lo, hi)
                        .expect("accepted records have contiguous ascending offsets"),
                    commits[&k],
                ),
            )
        })
        .collect();
    let mut chunks = Vec::new();
    let mut summary = Ids::new();
    let mut payload = Vec::new();
    for ((key, queue), group) in groups {
        let start = payload.len();
        queue.encode(&mut payload);
        let mut offsets = Vec::with_capacity(group.len());
        for r in group {
            let off = r.position().offset();
            offsets.push(off);
            r.encode_body(&mut payload);
            if let Some(id) = r.msg_id() {
                summary.push((chunks.len() as u32, off, id.clone()));
            }
        }
        chunks.push(Chunk {
            key,
            offsets,
            len: (payload.len() - start) as u32,
            crc: crc32c(&payload[start..]),
        });
    }
    let summary = summary.to_bytes();
    let mut header = Header {
        address,
        estimate,
        ranges,
        chunks,
        summary_len: summary.len() as u32,
        summary_crc: crc32c(&summary),
    };
    let mut body = Vec::new();
    let stamp_into = |body: &mut Vec<u8>| {
        if let Some(copy) = stamp {
            copy.encode(body);
        }
    };
    header.encode(&mut body);
    stamp_into(&mut body);
    let len = (PREFIX + body.len() + payload.len() + summary.len() + END.len())
        .next_multiple_of(alignment);
    address.len = len as u32;
    header.address = address;
    body.clear();
    header.encode(&mut body);
    stamp_into(&mut body);
    let mut bytes = Vec::with_capacity(len);
    if stamp.is_some() { COPY_MAGIC } else { MAGIC }.encode(&mut bytes);
    (body.len() as u32).encode(&mut bytes);
    crc32c_append(crc32c(&bytes), &body).encode(&mut bytes);
    bytes.extend_from_slice(&body);
    bytes.extend_from_slice(&payload);
    bytes.extend_from_slice(&summary);
    bytes.resize(len - END.len(), 0);
    END.encode(&mut bytes);
    Encoded { header, bytes }
}

/// How long the head of the block is that begins here, also if it is of a
/// version that this one does not know. `None` if no block begins here.
pub(crate) fn header_len(data: &[u8]) -> Option<usize> {
    let (name, number) = data.first_chunk::<8>()?.split_at(6);
    let is_format = name.starts_with(b"AB")
        && name.iter().all(u8::is_ascii_uppercase)
        && number.iter().all(u8::is_ascii_digit);
    let len = data.get(8..CRC).filter(|_| is_format)?;
    PREFIX.checked_add(u32::from_le_bytes(len.try_into().ok()?) as usize)
}

// What follows the CRC in a head that is whole.
fn body(data: &[u8]) -> Option<&[u8]> {
    let body = data.get(PREFIX..header_len(data)?)?;
    let crc = crc32c_append(crc32c(&data[..CRC]), body);
    (crc.to_le_bytes() == data[CRC..PREFIX]).then_some(body)
}

/// Refuses a block of another version. One that is damaged is not refused, and
/// neither is one that belongs somewhere else: that can be what somebody sent.
pub(crate) fn check_format(data: &[u8], part: u64, offset: u64) -> io::Result<()> {
    let Some(body) = body(data).filter(|_| data[..8] != MAGIC && data[..8] != COPY_MAGIC) else {
        return Ok(());
    };
    let address = Address::decode(&mut Reader::new(body));
    if !address.is_ok_and(|a| (a.part, a.offset) == (part, offset)) {
        return Ok(());
    }
    let name = |format: &[u8]| String::from_utf8_lossy(format).into_owned();
    Err(invalid(format!(
        "{}: another version wrote the block at {offset} in format {}, and this one only reads {} \
         and {}",
        data_path(part),
        name(&data[..8]),
        name(&MAGIC),
        name(&COPY_MAGIC),
    )))
}

pub(crate) fn header(data: &[u8]) -> Option<Header> {
    parse_header(data).map(|(header, _)| header)
}

pub(crate) fn parse_header(data: &[u8]) -> Option<(Header, Option<Stamp>)> {
    let mut reader = Reader::new(body(data)?);
    let is_copy = data[..8] == COPY_MAGIC;
    if !is_copy && data[..8] != MAGIC {
        return None;
    }
    let header = Header::decode(&mut reader).ok()?;
    let stamp = match is_copy {
        true => Some(Stamp::decode(&mut reader).ok()?),
        false => None,
    };
    reader.finish().ok()?;
    if let Some(stamp) = stamp
        && (stamp.required_slot < stamp.decided_at || header.ranges.len() != 1)
    {
        return None;
    }
    Some((header, stamp))
}

pub(crate) struct Decoded {
    pub stamp: Option<Stamp>,
    pub header: Header,
    pub records: Vec<Keyed>,
    pub bad: Vec<(EpochKey, Offset)>,
    pub rebuilt: bool,
}

fn decode_chunk(desc: &Chunk, bytes: &[u8]) -> Option<Vec<Record>> {
    if crc32c(bytes) != desc.crc {
        return None;
    }
    let mut reader = Reader::new(bytes);
    let queue = QueueName::decode(&mut reader).ok()?;
    let mut records = Vec::new();
    for &offset in &desc.offsets {
        let record = Record::decode_body(&queue, &mut reader).ok()?;
        let pos = record.position();
        if pos.epoch_key(desc.key.shard) != desc.key || pos.offset() != offset {
            return None;
        }
        records.push(record);
    }
    reader.finish().ok()?;
    Some(records)
}

pub(crate) fn decode(data: &[u8], expected: Address) -> io::Result<Decoded> {
    let (h, stamp) = parse_header(data).ok_or_else(|| invalid("bad block header"))?;
    if h.address != expected || expected.len as usize != data.len() || !data.ends_with(&END) {
        return Err(invalid("wrong block address or incomplete write"));
    }
    let start = header_len(data).expect("header length already checked");
    let mut reader = Reader::new(
        data.get(start..data.len() - END.len())
            .ok_or_else(|| invalid("bad block length"))?,
    );
    let mut records = Vec::new();
    let mut bad = Vec::new();
    let mut ids = Ids::new();
    let mut coverage: BTreeMap<EpochKey, Vec<Offset>> = BTreeMap::new();
    for (i, desc) in h.chunks.iter().enumerate() {
        let bytes = reader
            .take(desc.len as usize)
            .map_err(|e| invalid(e.to_string()))?;
        let key = desc.key;
        coverage
            .entry(key)
            .or_default()
            .extend_from_slice(&desc.offsets);
        if let Some(chunk) = decode_chunk(desc, bytes) {
            for r in chunk {
                if let Some(id) = r.msg_id() {
                    ids.push((i as u32, r.position().offset(), id.clone()));
                }
                records.push((key, r));
            }
        } else {
            bad.extend(desc.offsets.iter().map(|o| (key, *o)));
        }
    }
    if coverage.len() != h.ranges.len() || coverage.is_empty() {
        return Err(invalid("missing block range"));
    }
    for (k, mut offsets) in coverage {
        let (span, _) = h
            .ranges
            .get(&k)
            .ok_or_else(|| invalid("unknown chunk key"))?;
        offsets.sort_unstable();
        if offsets.len() as u64 != span.len()
            || offsets
                .iter()
                .enumerate()
                .any(|(i, o)| o.get() != span.first().get() + i as u64)
        {
            return Err(invalid("invalid block coverage"));
        }
    }
    let summary = reader
        .take(h.summary_len as usize)
        .map_err(|e| invalid(e.to_string()))?;
    // Never source an ID from the summary alone. The verified records
    // reconstruct the exact table, including its chunk references.
    let rebuilt = crc32c(summary) != h.summary_crc || ids.to_bytes() != summary;
    records.sort_unstable_by_key(|(k, r)| (*k, r.position().offset()));
    Ok(Decoded {
        stamp,
        header: h,
        records,
        bad,
        rebuilt,
    })
}
