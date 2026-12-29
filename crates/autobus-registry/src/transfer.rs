//! Snapshots on their way from one node to another.
//!
//! The node that needs one asks for it part by part, one part at a time, so
//! the sender keeps no state for a reader that went away.

use std::fmt;
use std::time::Duration;

use autobus_core::id::Slot;
use autobus_core::time::MonoTime;
use autobus_core::wire::RegistryMessage;
use bytes::Bytes;
use sha2::{Digest, Sha256};

use crate::consensus::Checkpoint;

/// The most bytes of a snapshot in one message.
const PART: usize = 512 << 10;
/// How long a part may take before it is asked for again.
const RETRY: Duration = Duration::from_secs(1);
/// How often a part is asked for before the other node counts as gone.
const ATTEMPTS: u32 = 10;
/// How many of these a slow node has before another is asked instead.
const PATIENT: u32 = 2;
/// How long a snapshot is kept for a reader that may still come back.
const KEPT: Duration = Duration::from_secs(30);

/// A registry at one slot, as another node sent it, whole and checked
/// against its hash.
///
/// Its two parts, the state and what consensus needs to go on, were captured
/// together, and the hash covers both. Whoever starts from it relies on
/// that. Parts of two captures can agree on who decides the next slot and
/// differ on a change of the voters to come, and a node that gets past that
/// slot together with later ones does not see it.
#[derive(Clone, Debug)]
pub struct Snapshot {
    pub(crate) through: Slot,
    pub(crate) state: Bytes,
    pub(crate) core: Bytes,
}

impl Snapshot {
    /// The last slot it covers.
    pub fn through(&self) -> Slot {
        self.through
    }

    /// What goes to another node, and what is hashed.
    pub(crate) fn to_bytes(&self) -> Bytes {
        let whole = Checkpoint {
            state: self.state.clone(),
            core: self.core.clone(),
            records: Vec::new(),
        };
        whole.to_bytes().into()
    }

    /// Reads what [`to_bytes`](Self::to_bytes) made of the snapshot at
    /// `through`. Whether the two parts fit that slot is not checked here.
    pub(crate) fn from_bytes(through: Slot, bytes: &Bytes) -> Option<Self> {
        let checkpoint = Checkpoint::from_bytes(bytes).ok()?;
        // Nobody writes any, and what they say would be lost here.
        checkpoint.records.is_empty().then_some(Self {
            through,
            state: checkpoint.state,
            core: checkpoint.core,
        })
    }
}

/// Why a transfer ended without a snapshot. Another node may have one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PullError {
    /// The other node does not answer, or only in crumbs.
    Silent,
    /// The other node has no snapshot that recent, or no longer the one that
    /// this transfer began with.
    Gone,
    /// What arrived is not what was announced.
    Damaged,
    /// It is larger than the reader takes, see
    /// [`at_most`](SnapshotPull::at_most).
    TooLarge,
}

impl fmt::Display for PullError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Silent => "it does not answer any more",
            Self::Gone => "it has none that recent",
            Self::Damaged => "what it sent is damaged",
            Self::TooLarge => "what it wants to send is too large for a registry",
        })
    }
}

/// Reads a snapshot of the registry from one other node.
///
/// It does no IO, so a process can use it before it has a registry: send
/// what [`poll`](Self::poll) returns to that node on a bulk link, hand every
/// answer to [`receive`](Self::receive), and call `poll` again after each
/// and at the [`deadline`](Self::deadline).
#[derive(Debug)]
pub struct SnapshotPull {
    read: u64,
    at_least: Slot,
    /// What the first part announced.
    of: Option<Announced>,
    have: Vec<u8>,
    due: MonoTime,
    attempts: u32,
    /// The bytes that have arrived since the attempts were counted anew.
    fresh: usize,
    /// The most bytes that it takes.
    most: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Announced {
    through: Slot,
    total: u64,
    sha256: [u8; 32],
}

impl SnapshotPull {
    /// Starts to read a snapshot that covers `at_least`. `read` tells its
    /// answers from those of any other transfer on the same link.
    pub fn new(now: MonoTime, read: u64, at_least: Slot) -> Self {
        Self {
            read,
            at_least,
            of: None,
            have: Vec::new(),
            due: now,
            attempts: 0,
            fresh: 0,
            most: u64::MAX,
        }
    }

    /// Takes no snapshot of more than `most` bytes, from a node that nobody
    /// has proof of yet.
    ///
    /// A registry has no largest size, since its history grows as long as the
    /// records are kept. So a member that catches up sets no limit: with one it
    /// could be kept out for good.
    #[must_use]
    pub fn at_most(self, most: u64) -> Self {
        Self { most, ..self }
    }

    /// When [`poll`](Self::poll) has something to do.
    pub fn deadline(&self) -> MonoTime {
        self.due
    }

    /// Whether the other node has not answered for so long that anybody else
    /// is a better choice. Going there loses what has arrived, and an answer
    /// may only be slow.
    pub(crate) fn falters(&self) -> bool {
        self.attempts > PATIENT
    }

    /// The request to send, if one is due.
    pub fn poll(&mut self, now: MonoTime) -> Result<Option<RegistryMessage>, PullError> {
        if now < self.due {
            return Ok(None);
        }
        if self.attempts == ATTEMPTS {
            return Err(PullError::Silent);
        }
        self.attempts += 1;
        self.due = now + RETRY;
        Ok(Some(RegistryMessage::SnapshotRead {
            read: self.read,
            through: self.of.map(|of| of.through),
            at_least: self.at_least,
            offset: self.have.len() as u64,
            max_bytes: PART as u32,
        }))
    }

    /// Takes an answer from the node that was asked, and returns the
    /// snapshot with its last part. Answers of another transfer and parts
    /// that arrive again change nothing.
    pub fn receive(
        &mut self,
        now: MonoTime,
        message: RegistryMessage,
    ) -> Result<Option<Snapshot>, PullError> {
        let (part, offset, bytes) = match message {
            RegistryMessage::SnapshotGone { read } if read == self.read => {
                return Err(PullError::Gone);
            }
            RegistryMessage::SnapshotPart {
                read,
                through,
                total,
                sha256,
                offset,
                bytes,
            } if read == self.read => {
                let part = Announced {
                    through,
                    total,
                    sha256,
                };
                (part, offset, bytes)
            }
            _ => return Ok(None),
        };
        if offset != self.have.len() as u64 {
            return Ok(None);
        }
        let expected = *self.of.get_or_insert(part);
        let end = offset + bytes.len() as u64;
        let fits = !bytes.is_empty() && bytes.len() <= PART && end <= part.total;
        if part != expected || part.through < self.at_least || !fits {
            return Err(PullError::Damaged);
        }
        if part.total > self.most {
            return Err(PullError::TooLarge);
        }
        self.have.extend_from_slice(&bytes);
        self.fresh += bytes.len();
        // Every part but the last is full. Somebody who sends less gets no
        // more time for it.
        if self.fresh >= PART {
            (self.attempts, self.fresh) = (0, 0);
        }
        self.due = now;
        if end < part.total {
            return Ok(None);
        }
        let whole = Bytes::from(std::mem::take(&mut self.have));
        if <[u8; 32]>::from(Sha256::digest(&whole)) != part.sha256 {
            return Err(PullError::Damaged);
        }
        let snapshot = Snapshot::from_bytes(part.through, &whole);
        snapshot.map(Some).ok_or(PullError::Damaged)
    }
}

/// The snapshots that other nodes are reading.
#[derive(Default)]
pub(crate) struct Offer(Vec<Offered>);

/// How many are kept. With two, a reader that needs a later one does not
/// take away what another is in the middle of.
const OFFERED: usize = 2;

struct Offered {
    of: Announced,
    bytes: Bytes,
    until: MonoTime,
}

/// What a `SnapshotRead` asks for.
pub(crate) struct Wanted {
    pub read: u64,
    pub through: Option<Slot>,
    pub at_least: Slot,
    pub offset: u64,
    pub max_bytes: u32,
}

impl Offer {
    /// Answers a reader. `latest` makes a snapshot of the last slot applied.
    /// It is only asked for one when the snapshot at hand does not cover
    /// what the reader needs, because that costs a pass over everything.
    pub fn answer(
        &mut self,
        now: MonoTime,
        wanted: &Wanted,
        latest: impl FnOnce() -> Option<Snapshot>,
    ) -> RegistryMessage {
        let gone = RegistryMessage::SnapshotGone { read: wanted.read };
        let covers = |offered: &Offered| match wanted.through {
            Some(through) => offered.of.through == through,
            None => offered.of.through >= wanted.at_least,
        };
        if !self.0.iter().any(covers) && wanted.through.is_none() {
            match latest() {
                Some(latest) if latest.through >= wanted.at_least => {
                    if self.0.len() == OFFERED {
                        // The one that nobody has read for the longest time.
                        self.0.sort_by_key(|offered| offered.until);
                        self.0.remove(0);
                    }
                    self.0.push(Offered::new(&latest, now));
                }
                _ => return gone,
            }
        }
        let offers = self.0.iter_mut().filter(|offered| covers(offered));
        let Some(offered) = offers.max_by_key(|offered| offered.of.through) else {
            return gone;
        };
        offered.until = now + KEPT;
        let start = usize::try_from(wanted.offset).unwrap_or(usize::MAX);
        let room = (wanted.max_bytes as usize).min(PART);
        let end = start.saturating_add(room).min(offered.bytes.len());
        if start >= end {
            return gone;
        }
        RegistryMessage::SnapshotPart {
            read: wanted.read,
            through: offered.of.through,
            total: offered.of.total,
            sha256: offered.of.sha256,
            offset: wanted.offset,
            // A slice would keep the whole snapshot while it waits to be
            // sent.
            bytes: Bytes::copy_from_slice(&offered.bytes[start..end]),
        }
    }

    /// When [`expire`](Self::expire) has something to do.
    pub fn deadline(&self) -> Option<MonoTime> {
        self.0.iter().map(|offered| offered.until).min()
    }

    /// Frees what nobody reads any more.
    pub fn expire(&mut self, now: MonoTime) {
        self.0.retain(|offered| offered.until > now);
    }
}

impl Offered {
    fn new(snapshot: &Snapshot, now: MonoTime) -> Self {
        let bytes = snapshot.to_bytes();
        Self {
            of: Announced {
                through: snapshot.through,
                total: bytes.len() as u64,
                sha256: Sha256::digest(&bytes).into(),
            },
            bytes,
            until: now + KEPT,
        }
    }
}
