//! Reads through the files, so that damage is found while there are other
//! copies, and not only when somebody wants the record.
//!
//! One piece is read at a time, and before each one the store looks again
//! whether it is still wanted. So nothing has to wait for more than that.

use std::collections::{BTreeMap, VecDeque};
use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use autobus_core::id::EpochKey;
use autobus_core::time::MonoTime;
use crc32c::crc32c_append;

use crate::block::{self, Bad, Chunk, Home, Own, in_order};
use crate::io::{Device, ReadSlot, step};
use crate::partition::{Block, data_path};
use crate::read::{Broken, damage};
use crate::trim::shared;

/// The most that is read at once.
pub(crate) const PIECE: usize = if cfg!(test) { 4096 } else { 1 << 20 };

const DAY: Duration = Duration::from_secs(24 * 3600);

/// How long something waits after it was written. What is trimmed on its first
/// day is never read for this.
pub(crate) const FIRST: Duration = DAY;

/// How long a file waits after it was read.
pub(crate) const AGAIN: Duration = Duration::from_secs(7 * 24 * 3600);

/// How long it waits when the reading failed, which says nothing of it.
const FAILED: Duration = Duration::from_secs(3600);

// Many blocks are small, and each piece wakes up the owner of the store.
const LEAST_PAUSE: Duration = Duration::from_millis(10);

/// How long to do nothing after a piece that took so long, to use no more
/// than `pct` percent of the time.
pub(crate) fn pause(took: Duration, pct: u8) -> Duration {
    let pct = u32::from(pct.clamp(1, 100));
    (took.saturating_mul(100 - pct) / pct).max(LEAST_PAUSE)
}

// When a file was read. A start reads every block of every file, so nothing of
// this has to outlive the process: a node that starts every day has nothing to
// read here, and one that starts every six days has read all of it then.
#[derive(Default)]
struct Read {
    // All that it had by then was read.
    whole: Option<MonoTime>,
    // It got something after that.
    more: Option<MonoTime>,
    // It could not be read.
    failed: Option<MonoTime>,
}

impl Read {
    fn due(&self) -> Option<MonoTime> {
        let again = self.whole.map(|at| at + AGAIN);
        let first = self.more.map(|at| at + FIRST);
        let due = again.into_iter().chain(first).min()?;
        Some(due.max(self.failed.map_or(MonoTime::ZERO, |at| at + FAILED)))
    }
}

/// How far the file is read that is being read.
struct At {
    part: u64,
    since: MonoTime,
    // The number of the block that is next, or that is being read.
    block: u64,
    // It got something since then, which may be missed.
    more: Option<MonoTime>,
    // For the piece that is on its way.
    is_gone: Arc<AtomicBool>,
}

/// Which file is read when.
#[derive(Default)]
pub(crate) struct Checks {
    files: BTreeMap<u64, Read>,
    // Those that the start has read, until somebody tells the time.
    found: Vec<u64>,
    at: Option<At>,
    /// Whether a piece is on its way. It can be of a file that is gone.
    pub busy: bool,
}

impl Checks {
    pub fn new(found: Vec<u64>) -> Self {
        Self {
            found,
            ..Self::default()
        }
    }

    /// It is `now`, and that is as good as when the start read the files.
    pub fn date(&mut self, now: MonoTime) {
        for part in self.found.drain(..) {
            self.files.entry(part).or_default().whole = Some(now);
        }
    }

    /// The file to go on with, or the one whose turn it is, and the number of
    /// the block to go on with.
    pub fn next(&mut self, now: MonoTime) -> Option<(u64, u64)> {
        if self.at.is_none() {
            self.begin(now);
        }
        self.at()
    }

    fn begin(&mut self, now: MonoTime) {
        let due = self.files.iter();
        let due = due.filter_map(|(part, read)| Some((read.due()?, *part)));
        let Some((_, part)) = due.min().filter(|(due, _)| *due <= now) else {
            return;
        };
        self.at = Some(At {
            part,
            since: now,
            block: 0,
            more: None,
            is_gone: Arc::default(),
        });
    }

    /// The file that is read, and the number of the block in it.
    pub fn at(&self) -> Option<(u64, u64)> {
        self.at.as_ref().map(|at| (at.part, at.block))
    }

    pub fn go_to(&mut self, block: u64) {
        self.at.as_mut().expect("a file is read").block = block;
    }

    /// Begins to read a block of that file.
    pub fn check(&mut self, block: &Arc<Block>, piece: usize) -> Box<Check> {
        self.busy = true;
        let at = self.at.as_ref().expect("a file is read");
        Box::new(Check::new(block.clone(), piece, at.is_gone.clone()))
    }

    /// There is no more of the file.
    pub fn is_whole(&mut self) {
        let at = self.at.take().expect("a file is read");
        let read = Read {
            whole: Some(at.since),
            more: at.more,
            failed: None,
        };
        self.files.insert(at.part, read);
    }

    /// The file could not be read, and is left alone for a while.
    pub fn fail(&mut self, now: MonoTime) {
        let at = self.at.take().expect("a file is read");
        self.files.entry(at.part).or_default().failed = Some(now);
    }

    /// Something was written to a file.
    pub fn grow(&mut self, part: u64, now: MonoTime) {
        self.files.entry(part).or_default().more.get_or_insert(now);
        if let Some(at) = self.at.as_mut().filter(|at| at.part == part) {
            at.more.get_or_insert(now);
        }
    }

    /// Nobody needs these files any more.
    pub fn forget(&mut self, parts: &[u64]) {
        self.found.retain(|part| !parts.contains(part));
        for part in parts {
            self.files.remove(part);
        }
        if let Some(at) = self.at.take_if(|at| parts.contains(&at.part)) {
            at.is_gone.store(true, Ordering::Relaxed);
        }
    }

    /// How long the file waits that nobody has read for the longest time.
    pub fn waits(&self, now: MonoTime) -> Duration {
        let oldest = self.files.values();
        let oldest = oldest.filter_map(|read| read.whole.or(read.more)).min();
        oldest.map_or(Duration::ZERO, |at| now.saturating_since(at))
    }
}

// What comes next in a block.
enum Next {
    List(EpochKey, Own),
    Chunk(EpochKey, Chunk),
    // Chunks of which the list is damaged.
    Lost(usize),
}

impl Next {
    fn len(&self) -> usize {
        match self {
            Self::List(_, own) => own.list as usize,
            Self::Chunk(_, chunk) => chunk.len as usize,
            Self::Lost(len) => *len,
        }
    }

    // How much of it has to be in memory at once. It can come in several
    // pieces.
    fn holds(&self) -> usize {
        match self {
            Self::List(..) => self.len(),
            Self::Chunk(..) => block::FRAME,
            Self::Lost(_) => 0,
        }
    }
}

/// A block that is read piece by piece.
pub(crate) struct Check {
    pub block: Arc<Block>,
    piece: usize,
    // How much of it was read.
    read: usize,
    // The head, until there is all of it.
    head: Vec<u8>,
    // What is still to come behind the head, and how far the first of it is.
    parts: Option<VecDeque<Next>>,
    len: usize,
    held: Vec<u8>,
    crc: u32,
    bad: Bad,
    // What was wrong the first time. Only what is so twice counts.
    first: Option<Option<Bad>>,
    // Whether the file is given up, so that it can be removed at any time.
    is_gone: Arc<AtomicBool>,
}

// What is damaged by both accounts, of which `None` is all of the block. They
// are some time apart, and one read that fails must not cost what the other
// one has seen.
fn both(one: Option<Bad>, other: Option<Bad>) -> Option<Bad> {
    let (one, mut other) = match (one, other) {
        (Some(one), Some(other)) => (one, other),
        (one, other) => return one.or(other),
    };
    other.retain(|key, bad| {
        *bad = shared(bad, damage(&one, *key));
        !bad.is_empty()
    });
    Some(other)
}

/// What a piece leads to.
pub(crate) enum Checked {
    /// There is more to read of the block.
    More(Box<Check>),
    /// That was all of it, and this is what is damaged.
    Over(Option<Broken>),
    /// It could not be read. That says nothing of the block.
    Failed(io::Error),
}

impl Check {
    pub fn new(block: Arc<Block>, piece: usize, is_gone: Arc<AtomicBool>) -> Self {
        Self {
            block,
            piece,
            read: 0,
            head: Vec::new(),
            parts: None,
            len: 0,
            held: Vec::new(),
            crc: 0,
            bad: Bad::new(),
            first: None,
            is_gone,
        }
    }

    /// Reads one piece. Also says how many bytes that were.
    pub async fn run_on(mut self: Box<Self>, d: &Device, slot: &mut ReadSlot) -> (Checked, u64) {
        let addr = self.block.addr;
        let left = addr.len as usize - self.read;
        let len = left.min(self.piece.next_multiple_of(d.alignment()));
        step().await;
        if self.is_gone.load(Ordering::Relaxed) {
            return (Checked::Over(None), 0);
        }
        let offset = addr.offset + self.read as u64;
        let is_known = match slot.probe(d, &data_path(addr.part), offset, len) {
            Ok(bytes) => bytes.is_some_and(|bytes| self.take(d.home(), bytes).is_some()),
            Err(e) => return (Checked::Failed(e), 0),
        };
        // What another version wrote is not damaged. The head is still there if
        // nothing could be made of it.
        if !is_known
            && let Err(e) = block::check_format(d.home(), &self.head, addr.part, addr.offset)
        {
            return (Checked::Failed(e), 0);
        }
        if is_known && self.read < addr.len as usize {
            return (Checked::More(self), len as u64);
        }
        let bad = is_known.then_some(in_order(self.bad));
        let is_first = self.first.is_none();
        let bad = match self.first {
            Some(first) => both(first, bad),
            None => bad,
        };
        let result = if bad.as_ref().is_some_and(Bad::is_empty) {
            Checked::Over(None)
        } else if is_first {
            let mut again = Self::new(self.block, self.piece, self.is_gone);
            again.first = Some(bad);
            Checked::More(Box::new(again))
        } else {
            let block = self.block;
            Checked::Over(Some(Broken { block, bad }))
        };
        (result, len as u64)
    }

    // Takes in the next bytes, or returns `None` where nothing can be made
    // out of the block, by the same rules as `block::decode`. That also looks
    // into the chunks, but whoever wrote them is to blame if one is whole and
    // makes no sense, and a start tells of it.
    fn take(&mut self, home: Home, bytes: &[u8]) -> Option<()> {
        let all = self.block.addr.len as usize;
        self.read += bytes.len();
        let is_last = self.read == all;
        let mut rest = bytes;
        if self.parts.is_none() {
            self.head.extend_from_slice(bytes);
            let len = block::header_len(&self.head).filter(|len| *len <= all)?;
            if self.head.len() < len {
                return (!is_last).then_some(());
            }
            let (header, stamp) = block::parse_header(home, &self.head)?;
            if header.address != self.block.addr || stamp != self.block.stamp {
                return None;
            }
            rest = &bytes[bytes.len() - (self.head.len() - len)..];
            self.head = Vec::new();
            let stretches = header.stretches(0);
            let lists = stretches.map(|(key, _, own)| Next::List(key, own.clone()));
            self.parts = Some(lists.collect());
        }
        let parts = self.parts.as_mut().expect("the head is there");
        while let Some(part) = parts.front() {
            let left = part.len() - self.len;
            let (own, others) = rest.split_at(left.min(rest.len()));
            self.len += own.len();
            rest = others;
            let missing = part.holds().saturating_sub(self.held.len());
            let (held, own) = own.split_at(missing.min(own.len()));
            self.held.extend_from_slice(held);
            if let Next::Chunk(key, _) = part
                && !held.is_empty()
                && self.held.len() == block::FRAME
            {
                let seed = block::seed(home, self.block.addr, self.block.stamp, *key);
                self.crc = crc32c_append(seed, &self.held[..4]);
            }
            self.crc = crc32c_append(self.crc, own);
            if self.len < part.len() {
                return (!is_last).then_some(());
            }
            let (len, crc) = (self.len, self.crc);
            (self.len, self.crc) = (0, 0);
            let held = std::mem::take(&mut self.held);
            match parts.pop_front().expect("it was the first") {
                Next::List(key, own) => match own.runs(&held) {
                    Some(runs) => {
                        let chunks = runs.into_iter().flatten().rev();
                        chunks.for_each(|chunk| parts.push_front(Next::Chunk(key, chunk)));
                    }
                    None => {
                        self.bad.insert(key, vec![own.span]);
                        parts.push_front(Next::Lost((own.len - own.list) as usize));
                    }
                },
                Next::Chunk(key, chunk) => {
                    if block::frame(&held) != Some((len, crc)) {
                        self.bad.entry(key).or_default().extend(chunk.offsets);
                    }
                }
                Next::Lost(_) => {}
            }
        }
        Some(())
    }
}
