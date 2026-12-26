//! A look into a store that nobody has open, without a change to it.

use std::collections::BTreeMap;
use std::io;

use autobus_core::id::{EpochKey, GenerationId, Incarnation, Member, NodeId, Offset, Slot};
use autobus_core::range::OffsetRange;
use autobus_core::registry::{FenceReceipt, RepairReceipt, TailReport, Trimmed};
use autobus_core::store::{Floor, Marker, Startup};

use crate::io::{Reads, invalid};
use crate::journal::{self, State, Status};
use crate::partition::{self, Heads};
pub use crate::surplus::{Count, EpochSurplus, Surplus, Why};

/// How much of a store to read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Look {
    /// The journal in full, and of the files with the records only the
    /// headers of the blocks. How long it takes goes by the number of blocks,
    /// and by how much there is where none can be made out.
    Headers,
    /// Every record as well, each with its checksum, as a start does it.
    Records,
}

/// What is in a store.
///
/// All but [`Report::checked`] is what the journal says and what the headers
/// show. Whether a record is there and can be read is only known where that
/// is present.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Report {
    /// The run that wrote here last. `None` if there was none yet.
    pub last_boot: Option<Incarnation>,
    /// Whether that run ended with a clean shutdown.
    pub clean_shutdown: bool,
    /// The highest slot of the registry that the journal names. A copy can
    /// name a higher one, if the last run ended before it was put on record.
    pub highest_slot: Slot,
    /// The generations in which the store ran before that of its last boot.
    /// It takes no boot there again.
    pub generations_left: Vec<GenerationId>,
    /// The epochs that this node was a member of.
    pub epochs: Vec<EpochOnRecord>,
    /// What the store vouched for of epochs that others wrote.
    pub copies: Vec<(EpochKey, Vec<OffsetRange>)>,
    /// One for each shard of which files went. The store can have been told
    /// higher ones since: it does not write them down before they free a
    /// file.
    pub floors: Vec<Floor>,
    /// Bytes at the end of the journal that are no whole entry. A run that
    /// is cut off can leave some, and they were never relied on.
    pub journal_cut: u64,
    /// The files with the records, in the order in which they were made.
    pub files: Vec<DataFile>,
    /// Files that the journal vouches for, and that are not there.
    pub missing_files: Vec<u64>,
    /// What only the records tell. `None` if they were not read.
    pub checked: Option<Checked>,
}

/// What the journal says of an epoch, whether or not its records are there.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EpochOnRecord {
    /// The member that wrote it here.
    pub member: Member,
    /// The last marker.
    pub marker: Marker,
    /// It did not end cleanly, or it was found damaged since. Records can be
    /// there that the journal does not know of, or be missing.
    pub dirty: bool,
    /// Through where it was on disk when the journal was last written.
    pub tail: Offset,
    /// Through where it was known then to be committed.
    pub committed: Offset,
    /// The receipt of the fence, if it is fenced.
    pub fence: Option<FenceReceipt>,
    /// What the store reported when the epoch was sealed.
    pub sealed: Option<TailReport>,
    /// Ranges that the store checked and vouched for.
    pub receipts: Vec<RepairReceipt>,
}

/// One file with records.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DataFile {
    /// Its number, as in `log/p-00000001.data`.
    pub part: u64,
    /// Its length in bytes.
    pub bytes: u64,
    /// What it and its index take on the disk, in bytes. `None` if the disk
    /// does not tell.
    pub allocated: Option<u64>,
    /// All in it is trimmed, and it could not be removed yet. Nobody looks
    /// into it.
    pub given_up: bool,
    /// Through where the journal vouches for it. A write behind this was
    /// possibly not finished when the last run ended.
    pub confirmed: u64,
    /// Through where each block has a header that is whole. No further than
    /// it is confirmed: what follows was not checked for this.
    pub headers: u64,
    /// Why the headers end before what is confirmed does. This does not tell
    /// what the rest is like.
    pub trouble: Option<Trouble>,
}

/// What is there in a file instead of the next header.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Trouble {
    /// Nothing that looks like one.
    NoHeader,
    /// One that is damaged, or that belongs somewhere else.
    BrokenHeader,
    /// The disk does not give it back.
    Unreadable,
    /// The file ends before the block does, or before what is confirmed.
    CutShort,
    /// One of a later or an earlier block.
    Gap {
        /// The number of the block that should be there.
        expected: u64,
        /// The number of the one that is there.
        found: u64,
    },
}

/// What is known once every record is read, and what a start does about it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Checked {
    /// What the next start finds. Whether the disk is full is as of now: a
    /// start can make room first.
    pub startup: Startup,
    /// Copies that the store vouched for, and that are gone or damaged.
    pub missing_copies: Vec<(EpochKey, Vec<OffsetRange>)>,
    /// Files with a block that nobody can make out, so that nobody knows of
    /// which epochs they have something.
    pub unknown_files: Vec<u64>,
    /// What the next start puts in order. Besides, each start writes the
    /// journal anew and makes the index of every file again.
    pub repairs: Vec<Repair>,
}

/// Something that a start puts in order.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Repair {
    /// Drops the end of the journal that is no whole entry.
    CutJournal {
        /// The bytes that go.
        bytes: u64,
    },
    /// Removes a file that is given up, and its index. One of the two can be
    /// gone already.
    RemoveFile {
        /// The number of the file.
        part: u64,
    },
    /// Cuts a file off behind its last block. What goes was never confirmed
    /// to anybody. Both lengths are the same if there is only space set
    /// aside behind the end.
    CutFile {
        /// The number of the file.
        part: u64,
        /// Its length in bytes.
        from: u64,
        /// The length that it gets.
        to: u64,
    },
    /// Puts on record through where the records of an epoch are there, and
    /// that it did not end cleanly.
    RecordEpoch {
        /// The epoch.
        key: EpochKey,
        /// Through here they are there without a gap.
        through: Offset,
    },
    /// Puts copies on record that are there.
    RecordCopies {
        /// The epoch.
        key: EpochKey,
        /// The stretches that the journal does not know of.
        ranges: Vec<OffsetRange>,
    },
    /// Forgets an epoch that is trimmed whole.
    ForgetEpoch {
        /// The epoch.
        key: EpochKey,
    },
}

/// Whether the store is that of the node which is to start.
pub(crate) fn check_node(state: &State, expected: Option<NodeId>) -> io::Result<()> {
    if let (Some(node), Some(boot)) = (expected, state.boot)
        && node != boot.node
    {
        return Err(invalid("meta.journal boot does not match DATA/store.id"));
    }
    Ok(())
}

/// Fails with what a start fails with, as far as it reads what a start reads.
pub(crate) fn inspect(d: &dyn Reads, node: Option<NodeId>, look: Look) -> io::Result<Report> {
    let journal = journal::scan(d)?;
    let state = &journal.state;
    check_node(state, node)?;
    let heads = partition::heads(d, state)?;
    let mut files = Vec::new();
    for part in d.partitions()? {
        files.push(file(d, part, heads.get(&part))?);
    }
    let vouched = state.confirmed.keys().copied();
    let is_there = |part: &u64| files.binary_search_by_key(part, |file| file.part).is_ok();
    let missing_files = vouched.filter(|part| !is_there(part)).collect();
    let epochs = state.epochs.values().map(|saved| EpochOnRecord {
        member: saved.member,
        marker: saved.marker(),
        dirty: saved.dirty,
        tail: saved.tail,
        committed: saved.committed,
        fence: saved.fence,
        sealed: match &saved.status {
            Status::Sealed(report) => Some(report.clone()),
            _ => None,
        },
        receipts: saved.receipts.clone(),
    });
    let copies = state.copies.iter();
    let floors = state.floors.all().map(|(key, floor)| Floor {
        key,
        trimmed: match floor {
            Offset::ZERO => Trimmed::Nothing,
            Offset::MAX => Trimmed::Whole,
            through => Trimmed::Through(through),
        },
    });
    let checked = match look {
        Look::Headers => None,
        Look::Records => Some(check(d, &journal, heads)?),
    };
    Ok(Report {
        last_boot: state.boot,
        clean_shutdown: state.clean,
        highest_slot: state.high,
        generations_left: state.left.iter().copied().collect(),
        epochs: epochs.collect(),
        copies: copies.map(|(key, known)| (*key, known.clone())).collect(),
        floors: floors.collect(),
        journal_cut: journal.cut as u64,
        files,
        missing_files,
        checked,
    })
}

// One without heads is given up, and nothing of it is vouched for any more.
fn file(d: &dyn Reads, part: u64, heads: Option<&Heads>) -> io::Result<DataFile> {
    Ok(DataFile {
        part,
        bytes: match heads {
            Some(heads) => heads.len,
            None => d.len(&partition::data_path(part))?,
        },
        allocated: partition::allocated(d, part),
        given_up: heads.is_none(),
        confirmed: heads.map_or(0, |heads| heads.confirmed),
        headers: heads.map_or(0, |heads| heads.whole),
        trouble: heads.and_then(|heads| heads.trouble),
    })
}

fn check(
    d: &dyn Reads,
    journal: &journal::Scan,
    heads: BTreeMap<u64, Heads>,
) -> io::Result<Checked> {
    let found = partition::scan(d, &journal.state, heads, &mut ())?;
    let mut repairs = Vec::new();
    if journal.cut > 0 {
        let bytes = journal.cut as u64;
        repairs.push(Repair::CutJournal { bytes });
    }
    let given_up = journal.state.dropped.iter().copied();
    let left = given_up.filter(|&part| partition::is_left(d, part));
    repairs.extend(left.map(|part| Repair::RemoveFile { part }));
    let cut = found.files.iter().filter(|file| file.cut);
    repairs.extend(cut.map(|file| Repair::CutFile {
        part: file.part,
        from: file.len,
        to: file.end,
    }));
    let tails = found.tails.iter();
    repairs.extend(tails.map(|&(member, through, _)| Repair::RecordEpoch {
        key: member.key,
        through,
    }));
    let news = found.news.into_iter();
    repairs.extend(news.map(|(key, ranges)| Repair::RecordCopies { key, ranges }));
    let retired = found.retired.into_iter();
    repairs.extend(retired.map(|key| Repair::ForgetEpoch { key }));
    let unknown = found.allocations.iter().filter(|(_, file)| file.unknown);
    Ok(Checked {
        startup: found.startup,
        missing_copies: found.lost.into_iter().collect(),
        unknown_files: unknown.map(|(&part, _)| part).collect(),
        repairs,
    })
}
