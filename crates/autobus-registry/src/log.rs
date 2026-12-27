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
//! Each of them begins with a preamble: what file it is, and the number of its
//! layout. That comes before any frame and never changes, so that a binary can
//! name the layout of files that it cannot read.
//!
//! The boundary is what tells damage from an interrupted write. Everything
//! it covers was synced once, so what does not verify there is damage, and
//! the registry refuses to open. Beyond it there is at most one record that
//! nobody was told about, and an incomplete one is discarded.
//!
//! The boundary file holds the two newest marks in separate pages, behind one
//! for the preamble. Each write replaces the older mark, so an interrupted
//! write leaves the other. Marks are numbered across logs, the number decides
//! the page, and both have to be marks that this log leads to. So a mark in
//! another place or from another time does not count.
//!
//! A mark is written only after the record it covers is synced. A mark that
//! does not verify is therefore an interrupted write only if a complete
//! record follows the other mark, and damage in any other case.
//!
//! What cannot be told apart is damage that leaves exactly what a crash at
//! an earlier append could have left. It takes two faults at least: a mark
//! that went back to one its page held before, and a log that is cut or
//! damaged right after that append.

use std::ops::RangeInclusive;
use std::{fmt, io};

use autobus_core::codec::{Decode, Encode, Reader};
use autobus_core::codec_struct;
use autobus_core::hash::xxh64;
use autobus_core::registry::Rejected;
use bytes::Bytes;

use crate::files::{Content, Files, Reads};

const LOG: &str = "log";
const LOG_TMP: &str = "log.tmp";
const SNAPSHOT: &str = "snapshot";
const SNAPSHOT_TMP: &str = "snapshot.tmp";
const BOUNDARY: &str = "boundary";
const BOUNDARY_TMP: &str = "boundary.tmp";

/// The layout of the files, and nothing else. How the state in them is encoded
/// and what a command does goes by the version of the cluster, which the state
/// tells.
///
/// The records and the state of the consensus crate are part of the layout,
/// although they have numbers of their own. A binary with another release of it
/// that writes any of them in another way needs a new number here. Under the
/// same one, a start would take what it cannot read for damage.
///
/// Once there is another layout, a node must not write it before the cluster is
/// in a version that comes with it. Until then the binary from before may have
/// to go on with the files.
pub const FORMAT: u32 = 38;
/// Every layout that can be read.
const READABLE: RangeInclusive<u32> = FORMAT..=FORMAT;
/// The first layout with a preamble. Before, the number began the first frame.
const FIRST_WITH_PREAMBLE: u32 = 38;

const LOG_MAGIC: &[u8; 8] = b"ABREGLOG";
const SNAPSHOT_MAGIC: &[u8; 8] = b"ABREGSNP";
const BOUNDARY_MAGIC: &[u8; 8] = b"ABREGBND";
/// The length of the magic, the number of the layout, and that number again
/// with every bit inverted.
const PREAMBLE: usize = 16;
const FRAME_HEADER: usize = 12;
/// Largest record the log takes. More bytes than one such frame after the
/// boundary cannot come from a single interrupted append.
pub(crate) const MAX_RECORD: usize = 4 << 20;
/// The boundary keeps the preamble and each mark in one of its own. The pages
/// of a system and the blocks of a disk are seldom larger, so a write that goes
/// wrong takes nothing along but the mark that it was for.
const PAGE: usize = 64 << 10;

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
    /// The files are laid out in a way that this binary does not read.
    Format {
        /// The number of their layout.
        found: u32,
        /// Those that the binary reads.
        readable: RangeInclusive<u32>,
    },
    /// The cluster is in a later version than this binary can follow.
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
            Self::Format { found, readable } => {
                let (first, last) = readable.clone().into_inner();
                write!(
                    f,
                    "registry files are in format {found}, and this binary reads {first}"
                )?;
                if last > first {
                    write!(f, " to {last}")?;
                }
                Ok(())
            }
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

/// A place in the files of a registry.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Place {
    /// The name of the file in the directory of the registry.
    pub file: &'static str,
    /// In bytes from its start.
    pub offset: u64,
}

/// Why a start does not open a registry.
#[derive(Debug)]
pub struct Refusal {
    /// What it would fail with.
    pub error: OpenError,
    /// The first place that is not as it should be, if it is one place.
    pub place: Option<Place>,
}

impl Refusal {
    fn corrupt(what: &'static str, file: &'static str, offset: u64) -> Self {
        Self {
            error: OpenError::Corrupt(what),
            place: Some(Place { file, offset }),
        }
    }

    /// Refuses `file`, which holds `bytes`, unless its preamble names a layout
    /// that can be read. Nothing behind that can be relied on before.
    fn unless_readable(
        bytes: &[u8],
        magic: &[u8; 8],
        file: &'static str,
        what: &'static str,
    ) -> Result<(), Self> {
        let found = format_of(bytes, magic).ok_or(Self::corrupt(what, file, 0))?;
        if READABLE.contains(&found) {
            return Ok(());
        }
        Err(Self {
            error: OpenError::Format {
                found,
                readable: READABLE,
            },
            place: Some(Place { file, offset: 0 }),
        })
    }
}

impl<E: Into<OpenError>> From<E> for Refusal {
    fn from(error: E) -> Self {
        Self {
            error: error.into(),
            place: None,
        }
    }
}

/// The start of a record at the end of the log. A process that stops while
/// it writes leaves one, and nobody was told of it.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Torn {
    /// Where in the log it begins.
    pub offset: u64,
    /// How long it is.
    pub bytes: u64,
}

/// Names one log and where it starts.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Header {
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
    log,
    chain,
    covered,
    previous,
    abandoned
});

impl Header {
    /// What the log starts with, and the mark behind it.
    fn start(&self) -> io::Result<(Vec<u8>, Mark)> {
        let (header, _) = frame(&self.to_bytes(), 0)?;
        let bytes = [&preamble(LOG_MAGIC)[..], &header].concat();
        let mark = Mark {
            number: self.previous.number.wrapping_add(1),
            log: self.log,
            end: bytes.len() as u64,
            chain: self.chain,
        };
        Ok((bytes, mark))
    }
}

/// Follows the preamble of the snapshot file and precedes its content. That has
/// no other limit on its size than this length.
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

    /// Whether it is the first or the second in the boundary.
    fn index(&self) -> usize {
        usize::from(self.number % 2 == 1)
    }

    /// Where in the boundary the one at `index` begins.
    fn offset(index: usize) -> usize {
        (index + 1) * PAGE
    }
}

/// What a registry directory holds.
#[derive(Debug)]
pub(crate) struct Contents {
    pub snapshot: Bytes,
    /// What was appended since.
    pub records: Vec<Vec<u8>>,
}

/// What the files of a registry say, as far as they verify. A start goes on
/// only if nothing is wrong with them.
#[derive(Debug, Default)]
pub(crate) struct Found {
    /// The version that wrote the log.
    pub format: Option<u32>,
    pub contents: Option<Contents>,
    pub torn: Option<Torn>,
}

/// Where a log goes on.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Tip {
    /// The newest mark of the log in place.
    mark: Mark,
    /// The checksum that seeds the next one. Right after opening, that can
    /// be of a record the mark does not cover.
    chain: u64,
    /// See [`Header::abandoned`].
    abandoned: u64,
}

impl Tip {
    /// Where no log was yet.
    pub const NOWHERE: Self = Self {
        mark: Mark::NOTHING,
        chain: Mark::NOTHING.chain,
        abandoned: 0,
    };
}

pub(crate) struct Log<F> {
    files: F,
    tip: Tip,
    /// The size of the snapshot that it continues, once one was written here.
    snapshot_bytes: u64,
}

impl<F: Files> Log<F> {
    /// The log of a registry that does not exist yet. The first call has to
    /// be to [`replace`](Self::replace), which creates it. A crash there
    /// leaves either a complete registry or none.
    pub fn create(mut files: F) -> Result<Self, OpenError> {
        match Found::default().read(&mut files).map_err(|no| no.error) {
            Err(OpenError::Missing) => {}
            Err(OpenError::Io(error)) => return Err(OpenError::Io(error)),
            _ => return Err(OpenError::Exists),
        }
        Ok(Self::at(files, Tip::NOWHERE))
    }

    /// The log that goes on at `tip` of these files.
    pub fn at(files: F, tip: Tip) -> Self {
        Self {
            files,
            tip,
            snapshot_bytes: 0,
        }
    }

    /// Reads a registry without changing it.
    ///
    /// The caller has to [`replace`](Self::replace) the log before it acts
    /// on what it read. The record beyond the boundary may never have been
    /// synced, and syncing the old file now proves nothing: after a failed
    /// sync the kernel can report success for pages it never wrote.
    pub fn open(mut files: F) -> Result<(Self, Contents), OpenError> {
        let mut found = Found::default();
        let tip = found.read(&mut files).map_err(|refusal| refusal.error)?;
        let contents = found.contents.expect("a log goes on from a snapshot");
        Ok((Self::at(files, tip), contents))
    }

    /// Writes and syncs one record and moves the boundary behind it. After
    /// an error the record may or may not be there, and nothing more can be
    /// appended safely.
    pub fn append(&mut self, record: &[u8]) -> io::Result<()> {
        let (bytes, chain) = frame(record, self.tip.chain)?;
        self.files.append(LOG, &bytes)?;
        self.files.sync(LOG)?;
        self.tip.mark = self.tip.mark.next(bytes.len(), chain);
        self.tip.chain = chain;
        let at = Mark::offset(self.tip.mark.index()) as u64;
        let (mark, _) = frame(&self.tip.mark.to_bytes(), 0)?;
        self.files.write_at(BOUNDARY, at, &mark)?;
        self.files.sync(BOUNDARY)
    }

    /// Starts a new log after `snapshot`, which has to stand for everything
    /// written before. All of that is replaced at once, when the snapshot is
    /// renamed. The log it covers goes away later.
    pub fn replace(&mut self, snapshot: &[u8]) -> io::Result<()> {
        let log = self.tip.mark.log.checked_add(1);
        let header = Header {
            log: log.ok_or_else(|| io::Error::other("no log number is left"))?,
            chain: xxh64(snapshot, self.tip.chain),
            covered: self.tip.chain,
            previous: self.tip.mark,
            abandoned: self.tip.abandoned,
        };
        let covering = SnapshotHeader {
            log: header,
            len: snapshot.len() as u64,
        };
        let (covering, _) = frame(&covering.to_bytes(), 0)?;
        let preamble = preamble(SNAPSHOT_MAGIC);
        self.put(SNAPSHOT_TMP, SNAPSHOT, &[&preamble, &covering, snapshot])?;

        let (bytes, mark) = header.start()?;
        // Until the log is replaced, the old one needs its mark.
        self.replace_boundary(self.tip.mark, mark)?;
        // The log comes last: without one there is no registry yet.
        self.put(LOG_TMP, LOG, &[&bytes])?;
        self.tip.mark = mark;
        self.tip.chain = mark.chain;
        self.tip.abandoned = 0;
        self.snapshot_bytes = snapshot.len() as u64;
        Ok(())
    }

    /// The size of the log and that of the snapshot that it continues.
    pub fn sizes(&self) -> (u64, u64) {
        (self.tip.mark.end, self.snapshot_bytes)
    }

    /// Starts a boundary with two marks, of which `b` follows `a`.
    fn replace_boundary(&mut self, a: Mark, b: Mark) -> io::Result<()> {
        let marks = if a.index() == 0 { [a, b] } else { [b, a] };
        let mut boundary = preamble(BOUNDARY_MAGIC).to_vec();
        for (index, mark) in marks.iter().enumerate() {
            boundary.resize(Mark::offset(index), 0);
            boundary.extend(frame(&mark.to_bytes(), 0)?.0);
        }
        self.put(BOUNDARY_TMP, BOUNDARY, &[&boundary])
    }

    /// Puts a file with `parts` in place of `name`.
    fn put(&mut self, tmp: &'static str, name: &'static str, parts: &[&[u8]]) -> io::Result<()> {
        self.files.create(tmp, parts)?;
        self.files.sync(tmp)?;
        self.files.rename(tmp, name)?;
        self.files.sync_dir()
    }
}

impl Found {
    /// Reads whatever verifies, also behind what a start refuses, and then
    /// says how the log goes on or why it does not.
    pub fn read(&mut self, files: &mut impl Reads) -> Result<Tip, Refusal> {
        // It stands for itself, whatever became of the log.
        let snapshot = files.read(SNAPSHOT).map(|file| -> Result<_, Refusal> {
            let (of, snapshot) = read_snapshot(file)?;
            let records = Vec::new();
            self.contents = Some(Contents { snapshot, records });
            Ok(of)
        });
        let boundary = files.read(BOUNDARY).map(read_boundary);
        let Some(log) = files.read(LOG) else {
            let of = match snapshot.transpose() {
                Err(refusal)
                    if matches!(refusal.error, OpenError::Io(_) | OpenError::Format { .. }) =>
                {
                    return Err(refusal);
                }
                // Creation put it in place whole.
                of => of.ok(),
            };
            let boundary = boundary.transpose()?;
            if !of.is_some_and(|of| never_completed(of, boundary)) {
                return Err(Refusal::corrupt("the log is missing", LOG, 0));
            }
            self.contents = None;
            return Err(OpenError::Missing.into());
        };
        let mut walk = self.walk(&log.bytes);
        if let (Ok(walk), Some(Ok(of))) = (&mut walk, &snapshot)
            && *of == walk.header
            && let Some(contents) = &mut self.contents
        {
            contents.records = std::mem::take(&mut walk.records);
        }
        whole(LOG, log)?;
        let walk = walk?;
        let header = walk.header;

        let of = snapshot.ok_or(Refusal::corrupt("the snapshot is missing", SNAPSHOT, 0))?;
        let marks =
            boundary.ok_or(Refusal::corrupt("the log boundary is missing", BOUNDARY, 0))??;
        let misplaced = |index: &usize| marks[*index].is_some_and(|mark| mark.index() != *index);
        if let Some(index) = [0, 1].into_iter().find(misplaced) {
            return Err(Refusal::corrupt(
                "a boundary mark is out of its place",
                BOUNDARY,
                Mark::offset(index) as u64,
            ));
        }
        let (older, newest) = match marks {
            [Some(a), Some(b)] if a.number > b.number => (Some(b), a),
            [a, Some(b)] => (a, b),
            [Some(a), None] => (None, a),
            [None, None] => {
                return Err(Refusal::corrupt(
                    "the log boundary does not verify",
                    BOUNDARY,
                    0,
                ));
            }
        };
        let at = |mark: Mark| Mark::offset(mark.index()) as u64;

        // A new boundary is written before the log it names. In between, the
        // mark of the log in place is the older one.
        let (mark, replacement) = if newest.log == header.log {
            (newest, None)
        } else {
            let mark = older.filter(|mark| mark.log == header.log);
            let mark = mark.ok_or(Refusal::corrupt(
                "the boundary is for another log",
                BOUNDARY,
                at(newest),
            ))?;
            (mark, Some(newest))
        };

        let Some(covered) = walk.marks.iter().position(|here| *here == mark) else {
            let end = walk.end();
            return Err(if end < mark.end {
                let what = "a synced log record is missing or does not verify";
                Refusal::corrupt(what, LOG, end)
            } else {
                Refusal::corrupt("the log does not lead to its boundary", LOG, mark.end)
            });
        };
        let before = covered.checked_sub(1);
        let before = before.map_or(header.previous, |before| walk.marks[before]);
        if let Some(older) = older.filter(|older| *older != mark && *older != before) {
            return Err(Refusal::corrupt(
                "the boundary marks do not fit the log",
                BOUNDARY,
                at(older),
            ));
        }
        let rest = walk.len - walk.end();
        let next = match walk.marks[covered + 1..] {
            [next] if rest == 0 => Some(next),
            [] if older.is_some() && rest <= (FRAME_HEADER + MAX_RECORD) as u64 => None,
            // Nothing is appended before the boundary covers the last
            // record, and no mark is written before its record is complete.
            _ => {
                let what = "the log does not match its boundary";
                // A mark that does not verify could tell of a record more.
                let lost = marks.iter().position(Option::is_none);
                return Err(match lost {
                    Some(index) => Refusal::corrupt(what, BOUNDARY, Mark::offset(index) as u64),
                    None => Refusal::corrupt(what, LOG, mark.end),
                });
            }
        };

        let of = of?;
        let mut chain = next.unwrap_or(mark).chain;
        let fits = if of == header {
            self.torn = (rest > 0).then_some(Torn {
                offset: mark.end,
                bytes: rest,
            });
            replacement.is_none()
        } else {
            // The log was about to be replaced, and the snapshot stands for
            // all of it. What was read then was not all synced: a power cut
            // can have taken back either the last mark or the record after
            // it.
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
            return Err(Refusal::corrupt(
                "the snapshot does not belong to the log",
                SNAPSHOT,
                0,
            ));
        }
        Ok(Tip {
            mark,
            chain,
            abandoned: replacement.map_or(0, |mark| mark.chain),
        })
    }

    /// Follows the log from its header for as long as the records verify.
    fn walk(&mut self, log: &[u8]) -> Result<Walk, Refusal> {
        let what = "the log header does not verify";
        self.format = format_of(log, LOG_MAGIC);
        Refusal::unless_readable(log, LOG_MAGIC, LOG, what)?;
        let corrupt = |what| Refusal::corrupt(what, LOG, PREAMBLE as u64);
        let (header, _, mut body) = first_frame(&log[PREAMBLE..], 0).ok_or(corrupt(what))?;
        let header =
            Header::from_slice(header).map_err(|_| corrupt("the log header does not decode"))?;
        let (_, mut at) = header.start()?;
        let (mut marks, mut records) = (vec![at], Vec::new());
        while let Some((record, chain, rest)) = first_frame(body, at.chain) {
            records.push(record.to_vec());
            at = at.next(body.len() - rest.len(), chain);
            marks.push(at);
            body = rest;
        }
        Ok(Walk {
            header,
            marks,
            records,
            len: log.len() as u64,
        })
    }
}

/// A log as far as it verifies.
struct Walk {
    header: Header,
    /// One at the start and one behind each record. Nobody has to have
    /// written them.
    marks: Vec<Mark>,
    records: Vec<Vec<u8>>,
    /// How long the file is.
    len: u64,
}

impl Walk {
    /// Where the last record ends that verifies.
    fn end(&self) -> u64 {
        self.marks.last().map_or(0, |mark| mark.end)
    }
}

/// The content of the file `name`, if all of it can be read.
fn whole(name: &'static str, file: Content) -> Result<Vec<u8>, Refusal> {
    match file.error {
        None => Ok(file.bytes),
        Some(error) => Err(Refusal {
            error: OpenError::Io(error),
            place: Some(Place {
                file: name,
                offset: file.bytes.len() as u64,
            }),
        }),
    }
}

/// Whether the files show that no log was ever in place, given that none is
/// there now. Creation puts it in place last, behind the snapshot that it
/// continues and a boundary at its start. A mark any further was written for
/// a record, and that was in a log.
fn never_completed(snapshot: Option<Header>, boundary: Option<[Option<Mark>; 2]>) -> bool {
    let starts = |marks: [Option<Mark>; 2]| {
        let at_start = |mark: &Option<Mark>| mark.is_some_and(|mark| mark.number <= FIRST_MARK);
        marks.iter().all(at_start)
    };
    snapshot.is_none_or(|of| of.log == FIRST_LOG) && boundary.is_none_or(starts)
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

/// What a file begins with that is laid out as this binary does it.
fn preamble(magic: &[u8; 8]) -> [u8; PREAMBLE] {
    let mut preamble = [0; PREAMBLE];
    preamble[..8].copy_from_slice(magic);
    preamble[8..12].copy_from_slice(&FORMAT.to_le_bytes());
    preamble[12..].copy_from_slice(&(!FORMAT).to_le_bytes());
    preamble
}

/// The number of the layout that a file names, if it is one with this `magic`.
fn format_of(file: &[u8], magic: &[u8; 8]) -> Option<u32> {
    let number = |bytes: &[u8]| u32::decode(&mut Reader::new(bytes)).ok();
    let Some(named) = file.strip_prefix(magic) else {
        // Before it had a preamble, a boundary did not name its layout. It
        // began with a mark, whose own number must not pass for that.
        if magic == BOUNDARY_MAGIC {
            return None;
        }
        let (header, _, _) = first_frame(file, 0)?;
        return number(header).filter(|format| (1..FIRST_WITH_PREAMBLE).contains(format));
    };
    // Damage to the number must not pass for another layout.
    let (format, inverted) = (number(named)?, number(named.get(4..)?)?);
    (format == !inverted && format >= FIRST_WITH_PREAMBLE).then_some(format)
}

/// Both marks of the boundary, as far as they verify.
fn read_boundary(file: Content) -> Result<[Option<Mark>; 2], Refusal> {
    let boundary = whole(BOUNDARY, file)?;
    let what = "the log boundary does not verify";
    Refusal::unless_readable(&boundary, BOUNDARY_MAGIC, BOUNDARY, what)?;
    Ok([0, 1].map(|index| {
        let (mark, _, _) = first_frame(boundary.get(Mark::offset(index)..)?, 0)?;
        Mark::from_slice(mark).ok()
    }))
}

/// The content of a snapshot file and the header of the log that continues it.
fn read_snapshot(file: Content) -> Result<(Header, Bytes), Refusal> {
    let file = whole(SNAPSHOT, file)?;
    let what = "the snapshot does not verify";
    Refusal::unless_readable(&file, SNAPSHOT_MAGIC, SNAPSHOT, what)?;
    let corrupt = |offset: usize| Refusal::corrupt(what, SNAPSHOT, offset as u64);
    let (covering, _, content) = first_frame(&file[PREAMBLE..], 0).ok_or(corrupt(PREAMBLE))?;
    let covering = SnapshotHeader::from_slice(covering).map_err(|_| corrupt(PREAMBLE))?;
    let start = file.len() - content.len();
    let verifies = content.len() as u64 == covering.len
        && xxh64(content, covering.log.covered) == covering.log.chain;
    if !verifies {
        return Err(corrupt(start));
    }
    Ok((covering.log, Bytes::from(file).slice(start..)))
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
            log: 2,
            chain: xxh64(&state, 3),
            covered: 3,
            previous: Mark::NOTHING,
            abandoned: 0,
        };
        let file = |len: u64, state: &[u8]| {
            let covering = SnapshotHeader { log: header, len };
            let (covering, _) = frame(&covering.to_bytes(), 0).expect("small");
            [&preamble(SNAPSHOT_MAGIC)[..], &covering, state].concat()
        };
        let read = |bytes| read_snapshot(Content { bytes, error: None }).ok();
        let whole = read(file(state.len() as u64, &state));
        assert_eq!(whole, Some((header, state.clone().into())));
        // The length keeps its upper bits.
        let beyond = (1 << 32) + state.len() as u64;
        assert_eq!(read(file(beyond, &state)), None);
    }
}
