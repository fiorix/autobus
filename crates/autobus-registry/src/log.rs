//! The write-ahead log and the snapshot that shortens it.
//!
//! Three files hold a registry:
//!
//! - `log` is a header and then one record per slot. The checksum of each
//!   record is seeded with the one before it, so a record verifies only in
//!   its own place in its own history. That chain goes on when the log is
//!   replaced.
//! - `snapshot` is the state that the log continues, under the same header.
//! - `boundary` says how far the log is synced. A record is reported only
//!   after the boundary covers it.
//!
//! The boundary is what tells damage from an interrupted write. Everything
//! it covers was synced once, so what does not verify there is damage, and
//! the registry refuses to open. Beyond it there is at most one record that
//! nobody was told about, and an incomplete one is discarded.
//!
//! The boundary file holds the two newest marks in separate blocks. Each
//! write replaces the older one, so an interrupted write leaves the other.
//! Marks are numbered across logs, the number decides the block, and both
//! have to be marks that this log leads to. So a mark in another place or
//! from another time does not count.
//!
//! A mark is written only after the record it covers is synced. A mark that
//! does not verify is therefore an interrupted write only if a complete
//! record follows the other mark, and damage in any other case.
//!
//! What cannot be told apart is damage that leaves exactly what a crash at
//! an earlier slot could have left. It takes two faults at least: a mark that
//! went back to one its block held before, and a log that is cut or damaged
//! right after that slot.

use std::{fmt, io};

use autobus_core::codec::{Decode, Encode, Reader};
use autobus_core::codec_struct;
use autobus_core::hash::xxh64;
use autobus_core::id::Slot;
use autobus_core::registry::Rejected;

use crate::files::Files;

const LOG: &str = "log";
const LOG_TMP: &str = "log.tmp";
const SNAPSHOT: &str = "snapshot";
const SNAPSHOT_TMP: &str = "snapshot.tmp";
const BOUNDARY: &str = "boundary";
const BOUNDARY_TMP: &str = "boundary.tmp";

/// Version of the files.
const FORMAT: u32 = 1;
const FRAME_HEADER: usize = 12;
/// Largest record the log takes. More bytes than one such frame after the
/// boundary cannot come from a single interrupted append.
pub(crate) const MAX_RECORD: usize = 1 << 20;
/// Distance of the two marks. Disks write whole blocks, and none of the
/// usual sizes makes one mark share a block with the other.
const MARK_BLOCK: usize = 4_096;

/// Records and bytes after which the log is replaced by a snapshot.
const COMPACT_RECORDS: u64 = 10_000;
const COMPACT_BYTES: u64 = 64 << 20;

/// Why a registry directory could not be created or opened.
#[derive(Debug)]
pub enum OpenError {
    /// The directory already holds a registry.
    Exists,
    /// The directory holds no registry.
    Missing,
    /// `Bootstrap` was rejected. Nothing was written.
    Rejected(Rejected),
    /// A synced part of the registry does not verify or does not fit the
    /// rest. The directory is left as it was.
    Corrupt(&'static str),
    /// The registry was written by a binary with a newer schema.
    Unsupported {
        /// The cluster version the binary would need.
        needed: u32,
    },
    /// A file operation failed.
    Io(io::Error),
}

impl fmt::Display for OpenError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Exists => f.write_str("the directory already holds a registry"),
            Self::Missing => f.write_str("the directory holds no registry"),
            Self::Rejected(reason) => write!(f, "bootstrap rejected: {reason:?}"),
            Self::Corrupt(what) => write!(f, "corrupt registry: {what}"),
            Self::Unsupported { needed } => {
                write!(f, "registry needs a binary that supports version {needed}")
            }
            Self::Io(error) => write!(f, "registry files: {error}"),
        }
    }
}

impl std::error::Error for OpenError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            _ => None,
        }
    }
}

impl From<io::Error> for OpenError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

/// Names one log and where it starts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Header {
    format: u32,
    /// Counts the logs of this registry.
    log: u64,
    /// The slot of the snapshot this log continues.
    after: Option<Slot>,
    /// The checksum of the last record in the snapshot. It seeds the first
    /// one here.
    chain: u64,
    /// The newest mark of the log that this one replaces. The snapshot can
    /// cover one record more.
    previous: Option<Mark>,
}

codec_struct!(Header {
    format,
    log,
    after,
    chain,
    previous
});

impl Header {
    /// The frame that starts the log, and the mark behind it.
    fn start(&self) -> io::Result<(Vec<u8>, Mark)> {
        let (bytes, _) = frame(&self.to_bytes(), 0)?;
        let mark = Mark {
            number: self.previous.map_or(0, |mark| mark.number.wrapping_add(1)),
            log: self.log,
            end: bytes.len() as u64,
            chain: self.chain,
        };
        Ok((bytes, mark))
    }
}

/// Precedes the state in the snapshot file. The state has no other limit on
/// its size than this length.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SnapshotHeader {
    /// The header of the log that continues the snapshot.
    log: Header,
    len: u64,
    sum: u64,
}

codec_struct!(SnapshotHeader { log, len, sum });

/// A synced prefix of one log.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Mark {
    /// One more than that of the mark before, also across logs.
    number: u64,
    log: u64,
    /// Where the prefix ends, in bytes.
    end: u64,
    /// The checksum of its last record.
    chain: u64,
}

codec_struct!(Mark {
    number,
    log,
    end,
    chain
});

impl Mark {
    /// The mark behind one more record, which took `len` bytes.
    fn next(self, len: usize, chain: u64) -> Self {
        Self {
            number: self.number.wrapping_add(1),
            end: self.end + len as u64,
            chain,
            ..self
        }
    }

    /// Which block of the boundary holds it.
    fn block(&self) -> usize {
        usize::from(self.number % 2 == 1)
    }
}

/// What a registry directory holds.
pub(crate) struct Contents {
    pub snapshot: Option<Vec<u8>>,
    /// The slot before the first record.
    pub after: Option<Slot>,
    pub records: Vec<Vec<u8>>,
}

pub(crate) struct Log<F> {
    files: F,
    /// The newest mark of the log in place.
    mark: Mark,
    /// The checksum of the last record the state covers. Right after
    /// opening, that can be one the mark does not cover.
    chain: u64,
    records: u64,
    /// Records after which the log counts as long.
    pub max_records: u64,
}

impl<F: Files> Log<F> {
    /// Starts a registry whose log holds `first`. A crash leaves either a
    /// complete registry or none.
    pub fn create(mut files: F, first: &[u8]) -> Result<Self, OpenError> {
        if files.read(LOG)?.is_some() || files.read(SNAPSHOT)?.is_some() {
            return Err(OpenError::Exists);
        }
        let header = Header {
            format: FORMAT,
            log: 1,
            after: None,
            chain: 0,
            previous: None,
        };
        let (mut bytes, start) = header.start()?;
        let (record, chain) = frame(first, header.chain)?;
        let mark = start.next(record.len(), chain);
        bytes.extend(record);
        let mut log = Self {
            files,
            mark,
            chain,
            records: 0,
            max_records: COMPACT_RECORDS,
        };
        // The log comes last: a boundary alone is no registry.
        log.replace_boundary(start, mark)?;
        log.replace(LOG_TMP, LOG, &[&bytes])?;
        Ok(log)
    }

    /// Reads a registry without changing it.
    ///
    /// The caller has to [`compact`](Self::compact) before it acts on what
    /// it read. The record beyond the boundary may never have been synced,
    /// and syncing the old file now proves nothing: after a failed sync the
    /// kernel can report success for pages it never wrote.
    pub fn open(mut files: F) -> Result<(Self, Contents), OpenError> {
        let snapshot = files.read(SNAPSHOT)?;
        let Some(log) = files.read(LOG)? else {
            return Err(match snapshot {
                Some(_) => OpenError::Corrupt("the log is missing"),
                None => OpenError::Missing,
            });
        };
        let boundary = files
            .read(BOUNDARY)?
            .ok_or(OpenError::Corrupt("the log boundary is missing"))?;
        let marks = [0, 1].map(|block| read_mark(&boundary, block));
        let misplaced =
            |(block, mark): (usize, &Option<Mark>)| mark.is_some_and(|mark| mark.block() != block);
        if marks.iter().enumerate().any(misplaced) {
            return Err(OpenError::Corrupt("a boundary mark is out of its place"));
        }
        let (older, newest) = match marks {
            [Some(a), Some(b)] if a.number > b.number => (Some(b), a),
            [a, Some(b)] => (a, b),
            [Some(a), None] => (None, a),
            [None, None] => return Err(OpenError::Corrupt("the log boundary does not verify")),
        };

        let (header, _, body) =
            first_frame(&log, 0).ok_or(OpenError::Corrupt("the log header does not verify"))?;
        let header = Header::from_slice(header)
            .map_err(|_| OpenError::Corrupt("the log header does not decode"))?;
        if header.format != FORMAT {
            return Err(OpenError::Corrupt("the log format is unknown"));
        }
        // A new boundary is written before the log it names. In between, the
        // mark of the log in place is the older one.
        let (mark, replacement) = if newest.log == header.log {
            (newest, None)
        } else {
            let mark = older.filter(|mark| mark.log == header.log);
            let mark = mark.ok_or(OpenError::Corrupt("the boundary is for another log"))?;
            (mark, Some(newest))
        };

        let Covered {
            mut records,
            before,
            rest,
        } = read_covered(body, &header, mark)?;
        if older.is_some_and(|older| older != mark && Some(older) != before) {
            return Err(OpenError::Corrupt("the boundary marks do not fit the log"));
        }
        let next = match first_frame(rest, mark.chain) {
            Some((record, chain, [])) => {
                records.push(record.to_vec());
                Some(mark.next(rest.len(), chain))
            }
            None if older.is_some() && rest.len() <= FRAME_HEADER + MAX_RECORD => None,
            // Nothing is appended before the boundary covers the last
            // record, and no mark is written before its record is complete.
            _ => return Err(OpenError::Corrupt("the log does not match its boundary")),
        };

        let mut chain = next.unwrap_or(mark).chain;
        let snapshot = match snapshot {
            None if header.previous.is_none() && replacement.is_none() => None,
            None => return Err(OpenError::Corrupt("the snapshot is missing")),
            Some(file) => {
                let (of, state) = read_snapshot(file)
                    .ok_or(OpenError::Corrupt("the snapshot does not verify"))?;
                let fits = if of == header {
                    replacement.is_none()
                } else {
                    // The log was about to be replaced. What was read then
                    // was not all synced: a power cut can have taken back
                    // either the last mark or the record after it.
                    chain = of.chain;
                    let (_, start) = of.start()?;
                    let previous = of.previous;
                    previous.is_some_and(|previous| previous == mark || Some(previous) == next)
                        && next.is_none_or(|next| next.chain == of.chain)
                        && replacement.is_none_or(|replacement| replacement == start)
                };
                if !fits {
                    return Err(OpenError::Corrupt(
                        "the snapshot does not belong to the log",
                    ));
                }
                Some(state)
            }
        };
        let contents = Contents {
            snapshot,
            after: header.after,
            records,
        };
        let log = Self {
            files,
            mark,
            chain,
            records: 0,
            max_records: COMPACT_RECORDS,
        };
        Ok((log, contents))
    }

    /// Writes and syncs one record and moves the boundary behind it. After
    /// an error the record may or may not be there, and nothing more can be
    /// appended safely.
    pub fn append(&mut self, record: &[u8]) -> io::Result<()> {
        let (bytes, chain) = frame(record, self.chain)?;
        self.files.append(LOG, &bytes)?;
        self.files.sync(LOG)?;
        self.mark = self.mark.next(bytes.len(), chain);
        self.chain = chain;
        let at = (self.mark.block() * MARK_BLOCK) as u64;
        self.files.write_at(BOUNDARY, at, &mark_block(self.mark)?)?;
        self.files.sync(BOUNDARY)?;
        self.records += 1;
        Ok(())
    }

    /// Whether the log is long enough to be replaced.
    pub fn is_long(&self) -> bool {
        self.records >= self.max_records || self.mark.end >= COMPACT_BYTES
    }

    /// Replaces the log by `snapshot`, which runs through `slot`. The
    /// snapshot is durable before the log that it covers goes away.
    pub fn compact(&mut self, slot: Slot, snapshot: &[u8]) -> io::Result<()> {
        let log = self.mark.log.checked_add(1);
        let header = Header {
            format: FORMAT,
            log: log.ok_or_else(|| io::Error::other("no log number is left"))?,
            after: Some(slot),
            chain: self.chain,
            previous: Some(self.mark),
        };
        let covering = SnapshotHeader {
            log: header,
            len: snapshot.len() as u64,
            sum: xxh64(snapshot, 0),
        };
        let (covering, _) = frame(&covering.to_bytes(), 0)?;
        self.replace(SNAPSHOT_TMP, SNAPSHOT, &[&covering, snapshot])?;

        let (bytes, mark) = header.start()?;
        // Until the log is replaced, the old one needs its mark.
        self.replace_boundary(self.mark, mark)?;
        self.replace(LOG_TMP, LOG, &[&bytes])?;
        self.mark = mark;
        self.records = 0;
        Ok(())
    }

    /// Starts a boundary with two marks, of which `b` follows `a`.
    fn replace_boundary(&mut self, a: Mark, b: Mark) -> io::Result<()> {
        let [first, second] = if a.block() == 0 { [a, b] } else { [b, a] };
        let blocks = [mark_block(first)?, mark_block(second)?];
        self.replace(BOUNDARY_TMP, BOUNDARY, &[&blocks[0], &blocks[1]])
    }

    fn replace(
        &mut self,
        tmp: &'static str,
        name: &'static str,
        parts: &[&[u8]],
    ) -> io::Result<()> {
        self.files.create(tmp, parts)?;
        self.files.sync(tmp)?;
        self.files.rename(tmp, name)?;
        self.files.sync_dir()
    }
}

/// What a mark covers.
struct Covered<'a> {
    records: Vec<Vec<u8>>,
    /// The mark before.
    before: Option<Mark>,
    /// The bytes that follow.
    rest: &'a [u8],
}

/// Reads the log of `header` up to `mark`. Everything there has to verify
/// and to lead to exactly this mark.
fn read_covered<'a>(
    mut body: &'a [u8],
    header: &Header,
    mark: Mark,
) -> Result<Covered<'a>, OpenError> {
    let mut records = Vec::new();
    let mut before = header.previous;
    let (_, mut at) = header.start()?;
    while at.end < mark.end {
        let (record, chain, rest) = first_frame(body, at.chain).ok_or(OpenError::Corrupt(
            "a synced log record is missing or does not verify",
        ))?;
        records.push(record.to_vec());
        before = Some(at);
        at = at.next(body.len() - rest.len(), chain);
        body = rest;
    }
    if at != mark {
        return Err(OpenError::Corrupt("the log does not lead to its boundary"));
    }
    Ok(Covered {
        records,
        before,
        rest: body,
    })
}

/// A frame with `record`: its length as `u32`, its XXH64 under `seed`, and
/// the record. Also returns that checksum.
fn frame(record: &[u8], seed: u64) -> io::Result<(Vec<u8>, u64)> {
    let len = u32::try_from(record.len()).ok();
    let Some(len) = len.filter(|_| record.len() <= MAX_RECORD) else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "registry record exceeds the log limit",
        ));
    };
    let sum = xxh64(record, seed);
    let mut out = Vec::with_capacity(FRAME_HEADER + record.len());
    len.encode(&mut out);
    sum.encode(&mut out);
    out.extend_from_slice(record);
    Ok((out, sum))
}

/// The record at the front of `bytes`, its checksum, and what follows it,
/// if it verifies.
fn first_frame(bytes: &[u8], seed: u64) -> Option<(&[u8], u64, &[u8])> {
    let mut reader = Reader::new(bytes);
    let len = u32::decode(&mut reader).ok()?;
    let sum = u64::decode(&mut reader).ok()?;
    let record = reader.take(usize::try_from(len).ok()?).ok()?;
    let rest = &bytes[FRAME_HEADER + record.len()..];
    (!record.is_empty() && xxh64(record, seed) == sum).then_some((record, sum, rest))
}

fn mark_block(mark: Mark) -> io::Result<Vec<u8>> {
    let (mut block, _) = frame(&mark.to_bytes(), 0)?;
    block.resize(MARK_BLOCK, 0);
    Ok(block)
}

/// The mark in `block`, if it verifies.
fn read_mark(boundary: &[u8], block: usize) -> Option<Mark> {
    let bytes = boundary.get(block * MARK_BLOCK..)?;
    let (mark, _, _) = first_frame(bytes, 0)?;
    Mark::from_slice(mark).ok()
}

/// The state in a snapshot file and the header of the log that continues it.
fn read_snapshot(mut file: Vec<u8>) -> Option<(Header, Vec<u8>)> {
    let (covering, _, state) = first_frame(&file, 0)?;
    let covering = SnapshotHeader::from_slice(covering).ok()?;
    let verifies = state.len() as u64 == covering.len && xxh64(state, 0) == covering.sum;
    let start = file.len() - state.len();
    verifies.then(|| {
        file.drain(..start);
        (covering.log, file)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_snapshot_may_exceed_what_a_record_may_not() {
        assert!(frame(&vec![0; MAX_RECORD], 0).is_ok());
        assert!(frame(&vec![0; MAX_RECORD + 1], 0).is_err());

        let header = Header {
            format: FORMAT,
            log: 2,
            after: Some(Slot(1)),
            chain: 3,
            previous: None,
        };
        let file = |len: u64, state: &[u8]| {
            let covering = SnapshotHeader {
                log: header,
                len,
                sum: xxh64(state, 0),
            };
            let (mut file, _) = frame(&covering.to_bytes(), 0).expect("small");
            file.extend_from_slice(state);
            file
        };
        let state = vec![7; MAX_RECORD + 1];
        let read = read_snapshot(file(state.len() as u64, &state));
        assert_eq!(read, Some((header, state.clone())));
        // The length keeps its upper bits.
        let beyond = (1 << 32) + state.len() as u64;
        assert_eq!(read_snapshot(file(beyond, &state)), None);
    }
}
