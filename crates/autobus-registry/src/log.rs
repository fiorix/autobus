//! The write-ahead log and the snapshot that shortens it.
//!
//! Two files hold a registry. `snapshot` is one frame with a canonical
//! snapshot. `log` starts with a header frame and continues with one frame
//! per record. A frame is the record length as `u32`, the XXH64 of the
//! record seeded with that length, and the record.
//!
//! Records are opaque here. Each is synced before the next is written, so a
//! crash can damage only the last one.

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

/// Version of the framing and the header.
const FORMAT: u32 = 1;
const FRAME_HEADER: usize = 12;
/// Largest record the log takes. More bytes than one such frame after the
/// last good one cannot come from a single interrupted append.
pub(crate) const MAX_RECORD: usize = 1 << 20;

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

/// The first record of every log.
struct Header {
    format: u32,
    /// The slot of the snapshot this log continues. An older snapshot next
    /// to it means that decided slots are missing.
    after: Option<Slot>,
}

codec_struct!(Header { format, after });

/// What a registry directory holds.
pub(crate) struct Contents {
    pub snapshot: Option<Vec<u8>>,
    /// The oldest slot the snapshot may run through.
    pub after: Option<Slot>,
    pub records: Vec<Vec<u8>>,
}

pub(crate) struct Log<F> {
    files: F,
    records: u64,
    bytes: u64,
    /// Records after which the log counts as long.
    pub max_records: u64,
}

impl<F: Files> Log<F> {
    fn new(files: F) -> Self {
        Self {
            files,
            records: 0,
            bytes: 0,
            max_records: COMPACT_RECORDS,
        }
    }

    /// Starts a registry whose log holds `first`. A crash leaves either a
    /// complete registry or none.
    pub fn create(mut files: F, first: &[u8]) -> Result<Self, OpenError> {
        if files.read(LOG)?.is_some() || files.read(SNAPSHOT)?.is_some() {
            return Err(OpenError::Exists);
        }
        let mut log = Self::new(files);
        log.start(None, Some(first))?;
        Ok(log)
    }

    /// Reads a registry without changing it.
    ///
    /// The caller has to [`compact`](Self::compact) before it acts on what
    /// it read. The last record may never have been synced, and syncing the
    /// old file now proves nothing: after a failed sync the kernel can
    /// report success for pages it never wrote.
    pub fn open(mut files: F) -> Result<(Self, Contents), OpenError> {
        let snapshot = files.read(SNAPSHOT)?;
        let Some(log) = files.read(LOG)? else {
            return Err(match snapshot {
                Some(_) => OpenError::Corrupt("the log is missing"),
                None => OpenError::Missing,
            });
        };
        let snapshot = match snapshot.as_deref().map(first_frame) {
            None => None,
            Some(Some((record, []))) => Some(record.to_vec()),
            Some(_) => return Err(OpenError::Corrupt("the snapshot does not verify")),
        };
        let mut records = read_frames(&log)?.into_iter();
        let header = records
            .next()
            .and_then(|record| Header::from_slice(record).ok())
            .ok_or(OpenError::Corrupt("the log header does not verify"))?;
        if header.format != FORMAT {
            return Err(OpenError::Corrupt("the log format is unknown"));
        }
        let contents = Contents {
            snapshot,
            after: header.after,
            records: records.map(<[u8]>::to_vec).collect(),
        };
        Ok((Self::new(files), contents))
    }

    /// Writes and syncs one record. After an error the record may or may
    /// not be there, and nothing more can be appended safely.
    pub fn append(&mut self, record: &[u8]) -> io::Result<()> {
        if record.len() > MAX_RECORD {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "registry record exceeds the log limit",
            ));
        }
        let mut frame = Vec::with_capacity(FRAME_HEADER + record.len());
        push_frame(&mut frame, record);
        self.files.append(LOG, &frame)?;
        self.files.sync(LOG)?;
        self.records += 1;
        self.bytes += frame.len() as u64;
        Ok(())
    }

    /// Whether the log is long enough to be replaced.
    pub fn is_long(&self) -> bool {
        self.records >= self.max_records || self.bytes >= COMPACT_BYTES
    }

    /// Replaces the log by `snapshot`, which runs through `slot`. The
    /// snapshot is durable before the log that it covers goes away.
    pub fn compact(&mut self, slot: Slot, snapshot: &[u8]) -> io::Result<()> {
        let mut frame = Vec::with_capacity(FRAME_HEADER + snapshot.len());
        push_frame(&mut frame, snapshot);
        self.replace(SNAPSHOT_TMP, SNAPSHOT, &frame)?;
        self.start(Some(slot), None)
    }

    fn start(&mut self, after: Option<Slot>, first: Option<&[u8]>) -> io::Result<()> {
        let header = Header {
            format: FORMAT,
            after,
        };
        let mut bytes = Vec::new();
        push_frame(&mut bytes, &header.to_bytes());
        if let Some(first) = first {
            push_frame(&mut bytes, first);
        }
        self.replace(LOG_TMP, LOG, &bytes)?;
        self.records = 0;
        self.bytes = 0;
        Ok(())
    }

    fn replace(&mut self, tmp: &'static str, name: &'static str, bytes: &[u8]) -> io::Result<()> {
        self.files.create(tmp, bytes)?;
        self.files.sync(tmp)?;
        self.files.rename(tmp, name)?;
        self.files.sync_dir()
    }
}

fn push_frame(out: &mut Vec<u8>, record: &[u8]) {
    let len = u32::try_from(record.len()).expect("snapshots and records stay below 4 GiB");
    len.encode(out);
    xxh64(record, u64::from(len)).encode(out);
    out.extend_from_slice(record);
}

/// The record at the front of `bytes` and what follows it, if it verifies.
fn first_frame(bytes: &[u8]) -> Option<(&[u8], &[u8])> {
    let mut reader = Reader::new(bytes);
    let len = u32::decode(&mut reader).ok()?;
    let sum = u64::decode(&mut reader).ok()?;
    let record = reader.take(len as usize).ok()?;
    let rest = &bytes[FRAME_HEADER + record.len()..];
    (!record.is_empty() && xxh64(record, u64::from(len)) == sum).then_some((record, rest))
}

/// The records of a log, without a damaged end that an interrupted append
/// can explain.
fn read_frames(log: &[u8]) -> Result<Vec<&[u8]>, OpenError> {
    let mut records = Vec::new();
    let mut rest = log;
    while let Some((record, after)) = first_frame(rest) {
        records.push(record);
        rest = after;
    }
    // The damaged length cannot be trusted to find the next frame, so look
    // for one at every byte.
    let interrupted = rest.len() <= FRAME_HEADER + MAX_RECORD
        && (1..rest.len()).all(|at| first_frame(&rest[at..]).is_none());
    if !interrupted {
        return Err(OpenError::Corrupt("a synced log record does not verify"));
    }
    Ok(records)
}
