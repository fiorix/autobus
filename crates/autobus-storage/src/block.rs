//! One self-describing, independently verifiable payload block.

use std::collections::BTreeMap;
use std::io;

use autobus_core::codec::{Decode, DecodeError, Encode, Reader};
use autobus_core::codec_struct;
use autobus_core::id::{EpochKey, Offset, Slot};
use autobus_core::position::Position;
use autobus_core::queue::QueueName;
use autobus_core::range::{OffsetRange, union};
use autobus_core::record::{Record, RecordFields};
use bytes::Bytes;
use crc32c::{crc32c, crc32c_append};

use crate::index::extend;
use crate::io::invalid;
use crate::packed::{self, put, put_step, take, take_step, take_u32};
use crate::partition::data_path;

// Each ends in the number of its format. When one of them changes, the number
// of the journal has to count up as well: that is where a version stops which
// does not know the new one.
pub(crate) const MAGIC: [u8; 8] = *b"ABDATA04";
pub(crate) const COPY_MAGIC: [u8; 8] = *b"ABCOPY05";

// Every version begins a block with the same four things: its format, the
// length of the head, a CRC of all of the head but itself, and the address.
// By them a version tells a block that it does not know from a damaged one.
// The last of them is the first field of `Header`. In every version the CRC
// goes on from that of the ID of the store.
const CRC: usize = 12;
const PREFIX: usize = 16;

/// The store that a block is of. The CRC of its head and those of its chunks go
/// on from this, so neither a block that somebody copied over from another
/// store is one here, nor a payload that looks like one.
///
/// The ID is in `store.id` and in `node.json`, and in no message to a client or
/// to another node. It has to stay so: whoever knows it can send a payload that
/// passes for a block. A CRC is no signature, so this does not keep out anybody
/// who can read the files.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Home(u32);

impl Home {
    pub fn of(store: [u8; 16]) -> Self {
        Self(crc32c(&store))
    }

    // The CRC of a head: all of it but the CRC itself.
    fn head(self, prefix: &[u8], body: &[u8]) -> u32 {
        crc32c_append(crc32c_append(self.0, prefix), body)
    }
}

/// How long a head can be, in this version and in all others. Its length is
/// read before its CRC, and nobody reads more than this to find it wrong.
pub(crate) const MAX_HEAD: usize = 4 << 20;

/// How many epochs a block can have, so that its head is never longer.
pub(crate) const MAX_EPOCHS: usize = if cfg!(test) { 400 } else { 1 << 16 };
// The key, three offsets of 40 bits, two lengths and a CRC, all as long as they
// get.
const _: () = assert!(ENVELOPE + MAX_EPOCHS * (24 + 3 * 6 + 2 * 5 + 4) <= MAX_HEAD);

// About how much of an epoch is in one run, and of a queue in one chunk. Who
// reads the epoch takes whole runs, and who reads a queue whole chunks. With
// shorter runs a queue would be in more pieces than its reader has pages.
const RUN: usize = if cfg!(test) { 600 } else { 1 << 20 };
const CHUNK: usize = if cfg!(test) { 300 } else { 128 << 10 };

// What a record takes at least, with nothing in it: five numbers and a CRC.
const SMALLEST: u32 = 5 + 4;

// A chunk begins with its length and a CRC.
pub(crate) const FRAME: usize = 8;

pub(crate) type Keyed = (EpochKey, Record);

/// What is damaged of a block, by epoch and in order. A list that is damaged
/// costs all that the block has of the epoch, and that can be millions.
pub(crate) type Bad = BTreeMap<EpochKey, Vec<OffsetRange>>;

/// The chunks of an epoch are damaged in any order.
pub(crate) fn in_order(mut bad: Bad) -> Bad {
    for ranges in bad.values_mut() {
        *ranges = union(std::mem::take(ranges));
    }
    bad
}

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

/// What a run has of one queue, or a part of that.
#[derive(Clone, Debug)]
pub(crate) struct Chunk {
    pub len: u32,
    pub offsets: Vec<OffsetRange>,
}

pub(crate) fn each(ranges: &[OffsetRange]) -> impl Iterator<Item = Offset> {
    let each = |of: &OffsetRange| of.first().get()..=of.last().get();
    ranges.iter().flat_map(each).filter_map(Offset::new)
}

/// The chunks of an epoch. It is cut into runs in the order of the offsets,
/// and a run has a chunk or more for each queue.
pub(crate) type Runs = Vec<Vec<Chunk>>;

pub(crate) fn put_runs(runs: &Runs, first: Offset, out: &mut Vec<u8>) {
    put(out, runs.len() as u64);
    for run in runs {
        put(out, run.len() as u64);
        for chunk in run {
            put(out, chunk.len.into());
            put(out, chunk.offsets.len() as u64);
            let mut next = first.get();
            for range in &chunk.offsets {
                put(out, range.first().get() - next);
                put(out, range.len());
                next = range.last().get() + 1;
            }
        }
    }
}

// The runs have the offsets of `span` one after the other, and each has chunks
// for all that lies in it. The chunks take `size` bytes together. Every count
// that is wrong comes to the end of the bytes or of these soon.
fn take_runs(bytes: &[u8], span: OffsetRange, size: u32) -> Result<Runs, DecodeError> {
    let wrong = || DecodeError::InvalidValue("list of chunks");
    let mut reader = Reader::new(bytes);
    let reader = &mut reader;
    let mut runs = Vec::new();
    let mut at = span.first().get();
    let mut left = size;
    for _ in 0..take(reader)? {
        let mut run = Vec::new();
        let mut all = Vec::new();
        for _ in 0..take(reader)? {
            let len = take_u32(reader)?;
            let mut offsets = Vec::new();
            let mut next = span.first().get();
            for _ in 0..take(reader)? {
                let from = next.saturating_add(take(reader)?);
                let range = packed::range(from, take(reader)?)?;
                next = range.last().get() + 1;
                offsets.push(range);
            }
            if (len as usize) < FRAME || offsets.is_empty() {
                return Err(wrong());
            }
            left = left.checked_sub(len).ok_or_else(wrong)?;
            all.extend_from_slice(&offsets);
            run.push(Chunk { len, offsets });
        }
        let records = all.iter().map(OffsetRange::len);
        let records = records.fold(0, u64::saturating_add);
        if union(all) != [packed::range(at, records)?] {
            return Err(wrong());
        }
        at += records;
        runs.push(run);
    }
    match reader.remaining() == 0 && left == 0 && at == span.last().get() + 1 {
        true => Ok(runs),
        false => Err(wrong()),
    }
}

/// What a block has of one epoch: a stretch without holes. The list of its
/// chunks lies in front of them, so that nobody has to read what the block has
/// of the others.
#[derive(Clone, Debug)]
pub(crate) struct Own {
    pub span: OffsetRange,
    pub commit: Offset,
    /// How long the list and the chunks are, and how much of it is the list.
    pub len: u32,
    pub list: u32,
    pub crc: u32,
}

impl Encode for Own {
    fn encode(&self, out: &mut Vec<u8>) {
        let first = self.span.first().get();
        put(out, first);
        put(out, self.span.len());
        put_step(out, first, self.commit.get());
        put(out, self.len.into());
        put(out, self.list.into());
        self.crc.encode(out);
    }
}

impl Decode for Own {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let first = take(reader)?;
        let span = packed::range(first, take(reader)?)?;
        let commit = Offset::new(take_step(reader, first)?);
        let own = Self {
            span,
            commit: commit.ok_or(DecodeError::InvalidValue("commit of an epoch"))?,
            len: take_u32(reader)?,
            list: take_u32(reader)?,
            crc: u32::decode(reader)?,
        };
        // If the list is damaged, all of these offsets are said to be gone.
        let most = own.len.checked_sub(own.list).map(|len| len / SMALLEST);
        match most.is_some_and(|most| own.span.len() <= most.into()) {
            true => Ok(own),
            false => Err(DecodeError::InvalidValue("length of an epoch")),
        }
    }
}

impl Own {
    /// The chunks by the list, with which the bytes begin. `None` if it is
    /// damaged, or if they are not all that the head says.
    pub fn runs(&self, bytes: &[u8]) -> Option<Runs> {
        let list = bytes.get(..self.list as usize)?;
        if crc32c(list) != self.crc {
            return None;
        }
        take_runs(list, self.span, self.len - self.list).ok()
    }

    /// Where the runs are, if the list begins at `at`.
    pub fn places(&self, runs: &Runs, at: usize) -> Option<Vec<Place>> {
        let mut at = at + self.list as usize;
        let mut next = self.span.first().get();
        let mut places = Vec::new();
        for run in runs {
            let len = run.iter().map(|chunk| chunk.len as usize).sum::<usize>();
            let records = run.iter().flat_map(|chunk| &chunk.offsets);
            let records = records.map(OffsetRange::len).sum();
            places.push(Place {
                at: u32::try_from(at).ok()?,
                len: u32::try_from(len).ok()?,
                span: packed::range(next, records).ok()?,
                records,
                last_ms: u64::MAX,
            });
            at += len;
            next += records;
        }
        Some(places)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct Header {
    pub address: Address,
    pub estimate: u64,
    pub epochs: BTreeMap<EpochKey, Own>,
}
codec_struct!(Header {
    address,
    estimate,
    epochs
});

impl Header {
    /// What the block has of each epoch, and where that begins if the first
    /// one begins at `at`.
    pub fn stretches(&self, mut at: usize) -> impl Iterator<Item = (EpochKey, usize, &Own)> {
        self.epochs.iter().map(move |(key, own)| {
            let from = at;
            at += own.len as usize;
            (*key, from, own)
        })
    }
}

/// Where in a block some records of an epoch are, and which ones.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Place {
    pub at: u32,
    pub len: u32,
    /// From the first of the records through the last one.
    pub span: OffsetRange,
    pub records: u64,
    /// The latest time that any of them is stamped with.
    pub last_ms: u64,
}

impl Place {
    fn of(at: usize, len: usize, records: &[&Record]) -> Option<Self> {
        let offset = |record: &&Record| record.position().offset();
        Some(Self {
            at: at as u32,
            len: len as u32,
            span: OffsetRange::new(offset(records.first()?), offset(records.last()?))?,
            records: records.len() as u64,
            last_ms: records.iter().map(|record| record.timestamp_ms()).max()?,
        })
    }

    pub fn extend(&mut self, other: Self) {
        self.span = extend(self.span, other.span);
        self.records += other.records;
        self.last_ms = self.last_ms.max(other.last_ms);
    }
}

/// What the index will say of a block: where each run is, and where the chunks
/// of each queue are. Nothing damaged is on it.
pub(crate) type Listed = Vec<(EpochKey, Option<QueueName>, Place)>;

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

/// A block that is still to be written. All lengths are known, so that every
/// payload is copied only once, to where the disk takes it from.
pub(crate) struct Layout<'a> {
    pub header: Header,
    pub listed: Listed,
    head: Vec<u8>,
    epochs: Vec<Parts<'a>>,
}

// What a block has of an epoch: the list, and the records of each chunk with
// the length that the chunk will have.
struct Parts<'a> {
    seed: u32,
    list: Vec<u8>,
    chunks: Vec<(u32, &'a QueueName, Vec<&'a Record>)>,
}

impl Layout<'_> {
    pub fn len(&self) -> usize {
        self.header.address.len as usize
    }

    /// Appends the block.
    pub fn write(&self, out: &mut Vec<u8>) {
        let end = out.len() + self.len();
        out.extend_from_slice(&self.head);
        for of in &self.epochs {
            out.extend_from_slice(&of.list);
            for (len, queue, records) in &of.chunks {
                put_chunk(out, of.seed, *len, queue, records);
            }
        }
        // What fills the block up says nothing, so there is no CRC of it. If
        // there is more than was announced, whoever gets it has to see that.
        out.resize(end.max(out.len()), 0);
    }
}

/// The most that a block takes besides its records: what comes before the
/// epochs in the head, and the stamp of a copy.
pub(crate) const ENVELOPE: usize = 128;

/// What a record counts for beyond its own encoding. In a block it takes less
/// than half of this, also with an epoch, a run and a chunk to itself. In
/// memory it takes about all of it, and small records are mostly this.
pub(crate) const OVERHEAD: usize = 128;

/// What a record counts for in a block and in memory.
pub(crate) fn charge(record: &Record) -> usize {
    record.encoded_len() + OVERHEAD
}

/// The most that a block with a single record takes, before it is filled up to
/// the steps of the disk.
pub(crate) const fn largest(max_payload: usize) -> usize {
    ENVELOPE + Record::max_encoded_len(max_payload) + OVERHEAD
}

/// The CRC of a chunk goes on from this. So a chunk that is whole is of the
/// block that was meant, also if nobody has read the head of that.
pub(crate) fn seed(home: Home, address: Address, stamp: Option<Stamp>, key: EpochKey) -> u32 {
    let mut of = Vec::new();
    (address.part, address.seq, address.offset).encode(&mut of);
    stamp.encode(&mut of);
    key.encode(&mut of);
    crc32c_append(home.0, &of)
}

// How long a chunk with these is.
fn chunk_len(queue: &QueueName, records: &[&Record]) -> usize {
    let mut name = Vec::new();
    queue.encode(&mut name);
    let mut near = Near::default();
    let records = records.iter().map(|record| near.len(record));
    FRAME + name.len() + records.sum::<usize>()
}

fn put_chunk(out: &mut Vec<u8>, seed: u32, len: u32, queue: &QueueName, records: &[&Record]) {
    let at = out.len();
    len.encode(out);
    out.extend_from_slice(&[0; FRAME - 4]);
    queue.encode(out);
    let mut near = Near::default();
    for record in records {
        near.put(record, out);
    }
    // The head and the list have it already.
    assert_eq!(out.len() - at, len as usize, "length of a chunk");
    let crc = chunk_crc(seed, &out[at..]);
    out[at + 4..at + FRAME].copy_from_slice(&crc.to_le_bytes());
}

fn chunk_crc(seed: u32, bytes: &[u8]) -> u32 {
    let crc = crc32c_append(seed, &bytes[..4]);
    crc32c_append(crc, &bytes[FRAME..])
}

/// How long the chunk says that it is which begins here, and the CRC that it
/// should have.
pub(crate) fn frame(bytes: &[u8]) -> Option<(usize, u32)> {
    let frame = bytes.first_chunk::<FRAME>()?;
    let (len, crc) = frame.split_first_chunk::<4>()?;
    let crc = u32::from_le_bytes(crc.try_into().ok()?);
    Some((u32::from_le_bytes(*len) as usize, crc))
}

/// The records of a chunk that is whole and of this epoch.
pub(crate) fn open_chunk(
    seed: u32,
    key: EpochKey,
    bytes: &[u8],
) -> Option<(QueueName, Vec<Record>)> {
    let (len, crc) = frame(bytes)?;
    if len != bytes.len() || chunk_crc(seed, bytes) != crc {
        return None;
    }
    let mut reader = Reader::new(&bytes[FRAME..]);
    let queue = QueueName::decode(&mut reader).ok()?;
    let mut near = Near::default();
    let mut records = Vec::new();
    while reader.remaining() > 0 {
        records.push(near.take(key, &queue, &mut reader)?);
    }
    Some((queue, records))
}

// What a record in a chunk counts from: the one before it is mostly near.
#[derive(Default)]
struct Near {
    offset: u64,
    ms: u64,
}

// What a record has besides numbers.
fn parts(record: &Record) -> impl Iterator<Item = &Bytes> {
    let parts = [record.headers(), record.payload()];
    record.msg_id().into_iter().chain(parts)
}

impl Near {
    // The generation, the epoch and the queue are those of the chunk. The CRC
    // is that of the whole record as it was accepted, so it also tells if
    // anything went wrong in here.
    fn put(&mut self, record: &Record, out: &mut Vec<u8>) {
        for number in self.numbers(record) {
            put(out, number);
        }
        for part in parts(record) {
            out.extend_from_slice(part);
        }
        record.crc().encode(out);
    }

    // How many bytes `put` takes for this.
    fn len(&mut self, record: &Record) -> usize {
        let numbers = self.numbers(record).map(packed::len);
        let parts = parts(record).map(Bytes::len);
        numbers.into_iter().chain(parts).sum::<usize>() + size_of::<u32>()
    }

    // Goes on to this record, which begins with these.
    fn numbers(&mut self, record: &Record) -> [u64; 5] {
        let offset = record.position().offset().get();
        let ms = record.timestamp_ms();
        let numbers = [
            offset - self.offset,
            packed::step(self.ms, ms),
            record.msg_id().map_or(0, |id| 1 + id.len() as u64),
            record.headers().len() as u64,
            record.payload().len() as u64,
        ];
        *self = Self { offset, ms };
        numbers
    }

    fn take(
        &mut self,
        key: EpochKey,
        queue: &QueueName,
        reader: &mut Reader<'_>,
    ) -> Option<Record> {
        let step = take(reader).ok().filter(|step| *step > 0)?;
        let offset = self.offset.checked_add(step)?;
        let ms = take_step(reader, self.ms).ok()?;
        *self = Self { offset, ms };
        let id = take(reader).ok()?.checked_sub(1);
        let [headers, payload] = [take(reader).ok()?, take(reader).ok()?];
        // Nothing is made for a length that is not there.
        let mut bytes = |len: u64| {
            let bytes = reader.take(usize::try_from(len).ok()?).ok()?;
            Some(Bytes::copy_from_slice(bytes))
        };
        let msg_id = match id {
            Some(len) => Some(bytes(len)?),
            None => None,
        };
        let fields = RecordFields {
            position: Position::new(key.generation, key.epoch, Offset::new(offset)?)?,
            queue: queue.clone(),
            timestamp_ms: ms,
            msg_id,
            headers: bytes(headers)?,
            payload: bytes(payload)?,
        };
        Record::from_parts(fields, u32::decode(reader).ok()?).ok()
    }

    // About how much a record takes.
    fn size(record: &Record) -> usize {
        let id = record.msg_id().map_or(0, Bytes::len);
        12 + id + record.headers().len() + record.payload().len()
    }
}

// Cuts records so that each part takes about `limit` bytes at most. One that
// is larger is a part of its own.
fn cut<'a, 'r>(records: &'a [&'r Record], limit: usize) -> impl Iterator<Item = &'a [&'r Record]> {
    let mut size = 0;
    records.chunk_by(move |one, next| {
        size += Near::size(one);
        let fits = size + Near::size(next) <= limit;
        if !fits {
            size = 0;
        }
        fits
    })
}

// The offsets of these, which are in order.
fn ranges(records: &[&Record]) -> Vec<OffsetRange> {
    let follows = |one: &&Record, next: &&Record| {
        one.position().offset().next() == Some(next.position().offset())
    };
    let of = |records: &[&Record]| {
        let (first, last) = (records.first()?, records.last()?);
        OffsetRange::new(first.position().offset(), last.position().offset())
    };
    records.chunk_by(follows).filter_map(of).collect()
}

pub(crate) fn lay_out<'a>(
    home: Home,
    mut address: Address,
    estimate: u64,
    records: impl IntoIterator<Item = &'a Keyed>,
    commits: &BTreeMap<EpochKey, Offset>,
    stamp: Option<Stamp>,
    alignment: usize,
) -> Layout<'a> {
    let mut of_epoch: BTreeMap<EpochKey, Vec<&Record>> = BTreeMap::new();
    for (key, record) in records {
        of_epoch.entry(*key).or_default().push(record);
    }
    let mut epochs = BTreeMap::new();
    let mut listed = Listed::new();
    let mut parts = Vec::new();
    // How long all epochs are together so far.
    let mut size = 0;
    for (key, records) in of_epoch {
        let mut chunks = Vec::new();
        let mut at = 0;
        let from = listed.len();
        let mut runs = Runs::new();
        for records in cut(&records, RUN) {
            let start = at;
            let mut queues: BTreeMap<&QueueName, Vec<&Record>> = BTreeMap::new();
            for record in records {
                queues.entry(record.queue()).or_default().push(record);
            }
            let mut run = Vec::new();
            for (queue, records) in queues {
                for records in cut(&records, CHUNK) {
                    let len = chunk_len(queue, records);
                    let place = Place::of(at, len, records).expect("it has a record");
                    at += len;
                    listed.push((key, Some(queue.clone()), place));
                    run.push(Chunk {
                        len: len as u32,
                        offsets: ranges(records),
                    });
                    chunks.push((len as u32, queue, records.to_vec()));
                }
            }
            let place = Place::of(start, at - start, records);
            listed.push((key, None, place.expect("it has a record")));
            runs.push(run);
        }
        let offset = |record: Option<&&Record>| record.expect("there is one").position().offset();
        let first = offset(records.first());
        let mut list = Vec::new();
        put_runs(&runs, first, &mut list);
        for (_, _, place) in &mut listed[from..] {
            place.at += (size + list.len()) as u32;
        }
        let own = Own {
            span: OffsetRange::new(first, offset(records.last()))
                .expect("accepted records have contiguous ascending offsets"),
            commit: commits[&key],
            len: (list.len() + at) as u32,
            list: list.len() as u32,
            crc: crc32c(&list),
        };
        size += own.len as usize;
        epochs.insert(key, own);
        parts.push(Parts {
            seed: seed(home, address, stamp, key),
            list,
            chunks,
        });
    }
    let mut header = Header {
        address,
        estimate,
        epochs,
    };
    let mut body = Vec::new();
    let stamp_into = |body: &mut Vec<u8>| {
        if let Some(copy) = stamp {
            copy.encode(body);
        }
    };
    header.encode(&mut body);
    stamp_into(&mut body);
    let len = (PREFIX + body.len() + size).next_multiple_of(alignment);
    address.len = len as u32;
    header.address = address;
    body.clear();
    header.encode(&mut body);
    stamp_into(&mut body);
    let mut head = Vec::new();
    if stamp.is_some() { COPY_MAGIC } else { MAGIC }.encode(&mut head);
    (body.len() as u32).encode(&mut head);
    home.head(&head, &body).encode(&mut head);
    head.append(&mut body);
    for (_, _, place) in &mut listed {
        place.at += head.len() as u32;
    }
    Layout {
        header,
        listed,
        head,
        epochs: parts,
    }
}

/// Whether this begins with the name of a format, of any version.
pub(crate) fn is_named(data: &[u8]) -> bool {
    data.first_chunk::<8>().is_some_and(|format| {
        let (name, number) = format.split_at(6);
        name.starts_with(b"AB")
            && name.iter().all(u8::is_ascii_uppercase)
            && number.iter().all(u8::is_ascii_digit)
    })
}

/// How long the head of the block is that begins here, also if it is of a
/// version that this one does not know. `None` if no block begins here, or if
/// it is longer than any head.
pub(crate) fn header_len(data: &[u8]) -> Option<usize> {
    let len = data.get(8..CRC).filter(|_| is_named(data))?;
    let len = PREFIX.checked_add(u32::from_le_bytes(len.try_into().ok()?) as usize);
    len.filter(|len| *len <= MAX_HEAD)
}

/// Whether the head that begins here says that the block is in this place.
/// Nobody has checked yet that it is whole.
pub(crate) fn says(data: &[u8], part: u64, offset: u64) -> bool {
    let address = data
        .get(PREFIX..)
        .map(|body| Address::decode(&mut Reader::new(body)));
    address.is_some_and(|of| of.is_ok_and(|of| (of.part, of.offset) == (part, offset)))
}

// What follows the CRC in a head that is whole.
fn body(home: Home, data: &[u8]) -> Option<&[u8]> {
    let body = data.get(PREFIX..header_len(data)?)?;
    let crc = home.head(&data[..CRC], body);
    (crc.to_le_bytes() == data[CRC..PREFIX]).then_some(body)
}

/// Refuses a block of another version. One that is damaged is not refused, and
/// neither is one that belongs somewhere else.
pub(crate) fn check_format(home: Home, data: &[u8], part: u64, offset: u64) -> io::Result<()> {
    let is_other = |_: &&[u8]| data[..8] != MAGIC && data[..8] != COPY_MAGIC;
    let Some(body) = body(home, data).filter(is_other) else {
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

pub(crate) fn header(home: Home, data: &[u8]) -> Option<Header> {
    parse_header(home, data).map(|(header, _)| header)
}

pub(crate) fn parse_header(home: Home, data: &[u8]) -> Option<(Header, Option<Stamp>)> {
    let mut reader = Reader::new(body(home, data)?);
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
        && (stamp.required_slot < stamp.decided_at || header.epochs.len() != 1)
    {
        return None;
    }
    // Whoever has the head goes by its lengths, so the block has room for them.
    let parts = header.epochs.values().map(|own| u64::from(own.len));
    let len = header_len(data)? as u64 + parts.sum::<u64>();
    let fits = len <= header.address.len.into() && !header.epochs.is_empty();
    fits.then_some((header, stamp))
}

pub(crate) struct Decoded {
    pub stamp: Option<Stamp>,
    pub header: Header,
    pub records: Vec<Keyed>,
    pub bad: Bad,
    pub listed: Listed,
}

pub(crate) fn decode(home: Home, data: &[u8], expected: Address) -> io::Result<Decoded> {
    let (header, stamp) = parse_header(home, data).ok_or_else(|| invalid("bad block header"))?;
    if header.address != expected || expected.len as usize != data.len() {
        return Err(invalid("wrong block address or incomplete write"));
    }
    // The lengths in the head fit into the block, and those in a list into what
    // the head has for it.
    let part = |at: usize, len: u32| &data[at..at + len as usize];
    let mut records = Vec::new();
    let mut bad = Bad::new();
    let mut listed = Listed::new();
    let head = header_len(data).expect("header length already checked");
    for (key, at, own) in header.stretches(head) {
        let Some(runs) = own.runs(part(at, own.len)) else {
            bad.insert(key, vec![own.span]);
            continue;
        };
        let seed = seed(home, expected, stamp, key);
        let mut at = at + own.list as usize;
        for run in runs {
            let mut whole: Option<Place> = None;
            for chunk in run {
                let from = at;
                let bytes = part(from, chunk.len);
                at += bytes.len();
                let found = open_chunk(seed, key, bytes).filter(|(_, records)| {
                    let found = records.iter().map(|record| record.position().offset());
                    found.eq(each(&chunk.offsets))
                });
                if let Some((queue, found)) = found {
                    let own: Vec<_> = found.iter().collect();
                    let place = Place::of(from, bytes.len(), &own);
                    let place = place.ok_or_else(|| invalid("empty chunk"))?;
                    match &mut whole {
                        Some(whole) => {
                            whole.extend(place);
                            whole.len = at as u32 - whole.at;
                        }
                        None => whole = Some(place),
                    }
                    listed.push((key, Some(queue), place));
                    records.extend(found.into_iter().map(|record| (key, record)));
                } else {
                    bad.entry(key).or_default().extend(chunk.offsets);
                }
            }
            listed.extend(whole.map(|place| (key, None, place)));
        }
    }
    // Nobody reads a damaged block by the index, and what is left of a run is
    // not a place.
    if !bad.is_empty() {
        listed.clear();
    }
    records.sort_unstable_by_key(|(k, r)| (*k, r.position().offset()));
    Ok(Decoded {
        stamp,
        header,
        records,
        bad: in_order(bad),
        listed,
    })
}

/// A block as bytes.
#[cfg(test)]
pub(crate) struct Encoded {
    pub header: Header,
    pub bytes: Vec<u8>,
    pub listed: Listed,
}

#[cfg(test)]
pub(crate) fn encode(
    home: Home,
    address: Address,
    estimate: u64,
    records: &[Keyed],
    commits: &BTreeMap<EpochKey, Offset>,
    stamp: Option<Stamp>,
    alignment: usize,
) -> Encoded {
    let block = lay_out(home, address, estimate, records, commits, stamp, alignment);
    let mut bytes = Vec::new();
    block.write(&mut bytes);
    Encoded {
        header: block.header,
        bytes,
        listed: block.listed,
    }
}
