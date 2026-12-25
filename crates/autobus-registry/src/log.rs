//! The write-ahead log and the snapshot that shortens it.
//!
//! What is written here is opaque to it. Three files hold a registry:
//!
//! - `log` is a header and then one record per append. The checksum of each
//!   record is seeded with the one before it, so a record verifies only in
//!   its own place in its own history.
//! - `snapshot` is what the log continues, under the same header. It stands
//!   for everything in the logs before. It is a link of the same chain: its
//!   checksum is seeded with the last record it covers and seeds the first
//!   one that follows. So no log goes with the snapshot of another registry.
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
//! an earlier append could have left. It takes two faults at least: a mark
//! that went back to one its block held before, and a log that is cut or
//! damaged right after that append.

use std::{fmt, io};

use autobus_core::codec::{Decode, Encode, Reader};
use autobus_core::codec_struct;
use autobus_core::hash::xxh64;
use autobus_core::registry::Rejected;

use crate::files::Files;

const LOG: &str = "log";
const LOG_TMP: &str = "log.tmp";
const SNAPSHOT: &str = "snapshot";
const SNAPSHOT_TMP: &str = "snapshot.tmp";
const BOUNDARY: &str = "boundary";
const BOUNDARY_TMP: &str = "boundary.tmp";

/// Version of the files and of the state in them.
const FORMAT: u32 = 15;
const FRAME_HEADER: usize = 12;
/// Largest record the log takes. More bytes than one such frame after the
/// boundary cannot come from a single interrupted append.
pub(crate) const MAX_RECORD: usize = 4 << 20;
/// Distance of the two marks. Disks write whole blocks, and none of the
/// usual sizes makes one mark share a block with the other.
const MARK_BLOCK: usize = 4_096;

/// The number of the first log of a registry.
const FIRST_LOG: u64 = 1;
/// The number of the mark at the start of that log.
const FIRST_MARK: u64 = 1;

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
    /// What a seed sent is nothing that this node can start from, and why.
    /// Nothing was written, so it can be asked for again, there or
    /// elsewhere.
    Unfit(&'static str),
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
            Self::Unfit(what) => write!(f, "unfit registry snapshot: {what}"),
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
    /// Comes first, so that it can be read whatever follows it.
    format: u32,
    /// Counts the logs of this registry.
    log: u64,
    /// The checksum of the snapshot. It seeds the first record here.
    chain: u64,
    /// The checksum of the last record in the snapshot, which seeds that of
    /// the snapshot.
    covered: u64,
    /// The newest mark of the log that this one replaces. The snapshot can
    /// cover one record more.
    previous: Mark,
    /// The checksum of another snapshot that was to replace the same log. Its
    /// mark can be in the boundary until this log has one there.
    abandoned: u64,
}

codec_struct!(Header {
    format,
    log,
    chain,
    covered,
    previous,
    abandoned
});

impl Header {
    /// The frame that starts the log, and the mark behind it.
    fn start(&self) -> io::Result<(Vec<u8>, Mark)> {
        let (bytes, _) = frame(&self.to_bytes(), 0)?;
        let mark = Mark {
            number: self.previous.number.wrapping_add(1),
            log: self.log,
            end: bytes.len() as u64,
            chain: self.chain,
        };
        Ok((bytes, mark))
    }
}

/// Precedes the content of the snapshot file. That has no other limit on its
/// size than this length.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct SnapshotHeader {
    /// The header of the log that continues the snapshot. It holds the
    /// checksum.
    log: Header,
    len: u64,
}

codec_struct!(SnapshotHeader { log, len });

/// A synced prefix of one log.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Mark {
    /// One more than that of the mark before, also across logs.
    number: u64,
    log: u64,
    /// Where the prefix ends, in bytes.
    end: u64,
    /// The checksum of its last record, or of the snapshot before the first.
    chain: u64,
}

codec_struct!(Mark {
    number,
    log,
    end,
    chain
});

impl Mark {
    /// What the first log of a registry replaces.
    const NOTHING: Self = Self {
        number: FIRST_MARK - 1,
        log: FIRST_LOG - 1,
        end: 0,
        chain: 0,
    };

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
    pub snapshot: Vec<u8>,
    /// What was appended since.
    pub records: Vec<Vec<u8>>,
}

pub(crate) struct Log<F> {
    files: F,
    /// The newest mark of the log in place.
    mark: Mark,
    /// The checksum that seeds the next one. Right after opening, that can
    /// be of a record the mark does not cover.
    chain: u64,
    /// See [`Header::abandoned`].
    abandoned: u64,
}

impl<F: Files> Log<F> {
    /// The log of a registry that does not exist yet. The first call has to
    /// be to [`replace`](Self::replace), which creates it. A crash there
    /// leaves either a complete registry or none.
    pub fn create(mut files: F) -> Result<Self, OpenError> {
        if files.read(LOG)?.is_some() || !never_completed(&mut files)? {
            return Err(OpenError::Exists);
        }
        Ok(Self {
            files,
            mark: Mark::NOTHING,
            chain: Mark::NOTHING.chain,
            abandoned: 0,
        })
    }

    /// Reads a registry without changing it.
    ///
    /// The caller has to [`replace`](Self::replace) the log before it acts
    /// on what it read. The record beyond the boundary may never have been
    /// synced, and syncing the old file now proves nothing: after a failed
    /// sync the kernel can report success for pages it never wrote.
    pub fn open(mut files: F) -> Result<(Self, Contents), OpenError> {
        let Some(log) = files.read(LOG)? else {
            return Err(if never_completed(&mut files)? {
                OpenError::Missing
            } else {
                OpenError::Corrupt("the log is missing")
            });
        };
        let (header, _, body) =
            first_frame(&log, 0).ok_or(OpenError::Corrupt("the log header does not verify"))?;
        if u32::decode(&mut Reader::new(header)) != Ok(FORMAT) {
            return Err(OpenError::Corrupt("another version wrote the log"));
        }
        let header = Header::from_slice(header)
            .map_err(|_| OpenError::Corrupt("the log header does not decode"))?;
        let snapshot = files
            .read(SNAPSHOT)?
            .ok_or(OpenError::Corrupt("the snapshot is missing"))?;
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
        if older.is_some_and(|older| older != mark && older != before) {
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
        let (of, snapshot) =
            read_snapshot(snapshot).ok_or(OpenError::Corrupt("the snapshot does not verify"))?;
        let fits = if of == header {
            replacement.is_none()
        } else {
            // The log was about to be replaced, and the snapshot stands for
            // all of it. What was read then was not all synced: a power cut
            // can have taken back either the last mark or the record after
            // it.
            records.clear();
            chain = of.covered;
            let (_, start) = of.start()?;
            let abandoned = Mark {
                chain: of.abandoned,
                ..start
            };
            (of.previous == mark || Some(of.previous) == next)
                && next.is_none_or(|next| next.chain == of.covered)
                && replacement.is_none_or(|mark| mark == start || mark == abandoned)
        };
        if !fits {
            return Err(OpenError::Corrupt(
                "the snapshot does not belong to the log",
            ));
        }
        let log = Self {
            files,
            mark,
            chain,
            abandoned: replacement.map_or(0, |mark| mark.chain),
        };
        Ok((log, Contents { snapshot, records }))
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
        self.files.sync(BOUNDARY)
    }

    /// Starts a new log after `snapshot`, which has to stand for everything
    /// written before. All of that is replaced at once, when the snapshot is
    /// renamed. The log it covers goes away later.
    pub fn replace(&mut self, snapshot: &[u8]) -> io::Result<()> {
        let log = self.mark.log.checked_add(1);
        let header = Header {
            format: FORMAT,
            log: log.ok_or_else(|| io::Error::other("no log number is left"))?,
            chain: xxh64(snapshot, self.chain),
            covered: self.chain,
            previous: self.mark,
            abandoned: self.abandoned,
        };
        let covering = SnapshotHeader {
            log: header,
            len: snapshot.len() as u64,
        };
        let (covering, _) = frame(&covering.to_bytes(), 0)?;
        self.put(SNAPSHOT_TMP, SNAPSHOT, &[&covering, snapshot])?;

        let (bytes, mark) = header.start()?;
        // Until the log is replaced, the old one needs its mark.
        self.replace_boundary(self.mark, mark)?;
        // The log comes last: without one there is no registry yet.
        self.put(LOG_TMP, LOG, &[&bytes])?;
        self.mark = mark;
        self.chain = mark.chain;
        self.abandoned = 0;
        Ok(())
    }

    /// Starts a boundary with two marks, of which `b` follows `a`.
    fn replace_boundary(&mut self, a: Mark, b: Mark) -> io::Result<()> {
        let [first, second] = if a.block() == 0 { [a, b] } else { [b, a] };
        let blocks = [mark_block(first)?, mark_block(second)?];
        self.put(BOUNDARY_TMP, BOUNDARY, &[&blocks[0], &blocks[1]])
    }

    /// Puts a file with `parts` in place of `name`.
    fn put(&mut self, tmp: &'static str, name: &'static str, parts: &[&[u8]]) -> io::Result<()> {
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
    before: Mark,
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
        before = at;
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

/// Whether the files show that no log was ever in place, given that none is
/// there now. Creation puts it in place last, behind the snapshot that it
/// continues and a boundary at its start. A mark any further was written for
/// a record, and that was in a log.
fn never_completed(files: &mut impl Files) -> io::Result<bool> {
    let first = |(of, _): (Header, _)| of.log == FIRST_LOG;
    let snapshot = files.read(SNAPSHOT)?;
    let starts = |boundary: Vec<u8>| {
        let marks = [0, 1].map(|block| read_mark(&boundary, block));
        let at_start = |mark: &Option<Mark>| mark.is_some_and(|mark| mark.number <= FIRST_MARK);
        marks.iter().all(at_start)
    };
    Ok(
        snapshot.is_none_or(|file| read_snapshot(file).is_some_and(first))
            && files.read(BOUNDARY)?.is_none_or(starts),
    )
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

/// The content of a snapshot file and the header of the log that continues it.
fn read_snapshot(mut file: Vec<u8>) -> Option<(Header, Vec<u8>)> {
    let (covering, _, content) = first_frame(&file, 0)?;
    let covering = SnapshotHeader::from_slice(covering).ok()?;
    let verifies = content.len() as u64 == covering.len
        && xxh64(content, covering.log.covered) == covering.log.chain;
    let start = file.len() - content.len();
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

        let state = vec![7; MAX_RECORD + 1];
        let header = Header {
            format: FORMAT,
            log: 2,
            chain: xxh64(&state, 3),
            covered: 3,
            previous: Mark::NOTHING,
            abandoned: 0,
        };
        let file = |len: u64, state: &[u8]| {
            let covering = SnapshotHeader { log: header, len };
            let (mut file, _) = frame(&covering.to_bytes(), 0).expect("small");
            file.extend_from_slice(state);
            file
        };
        let read = read_snapshot(file(state.len() as u64, &state));
        assert_eq!(read, Some((header, state.clone())));
        // The length keeps its upper bits.
        let beyond = (1 << 32) + state.len() as u64;
        assert_eq!(read_snapshot(file(beyond, &state)), None);
    }
}
