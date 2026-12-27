//! What the store counts of itself, for whoever watches the node.
//!
//! Each number is counted where the thing happens. A page only reads them,
//! so that it takes no longer with more files, blocks or epochs.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use autobus_core::metrics::{Histogram, Page};
use autobus_core::store::{StoreError, Ticket};
use autobus_core::time::MonoTime;

/// Something of which it is known how long it took.
#[derive(Clone, Copy)]
pub(crate) enum Timed {
    /// An append, until its records are in memory.
    Append,
    /// A read that has to look at the disk.
    Read,
    /// The records of one buffer, until the journal says that they are safe.
    Flush,
}

/// Why a read or a count was turned away, while the store could have done it.
#[derive(Clone, Copy)]
pub(crate) enum Shed {
    /// All that may go on at once was going on.
    Room,
    /// Its time was up.
    Late,
}

/// What could not be written.
#[derive(Clone, Copy)]
pub(crate) enum Failed {
    Records,
    Copies,
    Journal,
}

// Why appends were refused, as the page has it. The last one takes the rest.
const REFUSALS: [&str; 7] = [
    "busy",
    "full",
    "recovery_stalled",
    "dirty",
    "fenced",
    "stale",
    "other",
];

fn refusal(error: &StoreError) -> usize {
    match error {
        StoreError::Busy => 0,
        StoreError::Full => 1,
        StoreError::RecoveryStalled => 2,
        StoreError::Dirty => 3,
        StoreError::Fenced => 4,
        StoreError::Stale | StoreError::GenerationOver => 5,
        _ => 6,
    }
}

/// How long the syncs of the two disks took.
#[derive(Clone, Default)]
pub(crate) struct Syncs {
    pub data: Histogram,
    pub journal: Histogram,
}

#[derive(Default)]
pub(crate) struct Numbers {
    append: Histogram,
    read: Histogram,
    flush: Histogram,
    // The appends and reads that are not answered yet, with when they came.
    waiting: BTreeMap<Ticket, (Timed, MonoTime)>,
    // What is over since the store was told the time, with when it began.
    over: Vec<(Timed, MonoTime)>,
    records: u64,
    bytes: u64,
    refused: [u64; REFUSALS.len()],
    read_hot: u64,
    read_cold: u64,
    shed: [u64; 2],
    failed: [u64; 3],
    removed: u64,
    // The damaged blocks by file and place, as they are found again and
    // again. Those of files that are gone are left out.
    damaged: BTreeSet<(u64, u64)>,
    pub damaged_blocks: u64,
    damaged_files: u64,
    checked: u64,
    /// Those of them that nobody had asked for.
    pub found: u64,
    /// How long no one has read the file that waits longest.
    pub unchecked: Duration,
}

impl Numbers {
    /// It is `now`. What came to its end since the last time is dated with
    /// this: nobody tells the store the time when it is asked for events.
    pub fn date(&mut self, now: MonoTime) {
        for (what, since) in self.over.drain(..) {
            let took = now.saturating_since(since);
            match what {
                Timed::Append => self.append.observe(took),
                Timed::Read => self.read.observe(took),
                Timed::Flush => self.flush.observe(took),
            }
        }
    }

    /// An append or a read was answered at once.
    pub fn at_once(&mut self, what: Timed) {
        match what {
            Timed::Append => self.append.observe(Duration::ZERO),
            Timed::Read => self.read_hot += 1,
            Timed::Flush => {}
        }
    }

    pub fn waits(&mut self, ticket: Ticket, what: Timed, now: MonoTime) {
        self.read_cold += u64::from(matches!(what, Timed::Read));
        self.waiting.insert(ticket, (what, now));
    }

    /// Something is answered that waited, or that nobody takes the time of.
    pub fn answered(&mut self, ticket: Ticket, error: Option<&StoreError>) {
        let Some((what, since)) = self.waiting.remove(&ticket) else {
            return;
        };
        match (what, error) {
            (_, None) => self.over.push((what, since)),
            (Timed::Append, Some(error)) => self.refuse(error),
            // How soon one fails does not tell how long they take.
            (Timed::Read | Timed::Flush, Some(_)) => {}
        }
    }

    /// The records of an append are counted as taken, and it fails after
    /// that. It was not refused.
    pub fn forget(&mut self, ticket: Ticket) {
        self.waiting.remove(&ticket);
    }

    /// The records of a buffer are safe.
    pub fn flushed(&mut self, since: MonoTime) {
        self.over.push((Timed::Flush, since));
    }

    pub fn store(&mut self, records: u64, bytes: u64) {
        self.records += records;
        self.bytes += bytes;
    }

    pub fn refuse(&mut self, error: &StoreError) {
        self.refused[refusal(error)] += 1;
    }

    pub fn shed(&mut self, why: Shed) {
        self.shed[why as usize] += 1;
    }

    pub fn fail(&mut self, what: Failed) {
        self.failed[what as usize] += 1;
    }

    /// The block at `offset` of a file is damaged.
    pub fn damage(&mut self, part: u64, offset: u64) {
        let mut others = self.damaged.range((part, 0)..=(part, u64::MAX));
        let is_first = others.next().is_none();
        if self.damaged.insert((part, offset)) {
            self.damaged_blocks += 1;
            self.damaged_files += u64::from(is_first);
        }
    }

    pub fn check(&mut self, bytes: u64) {
        self.checked += bytes;
    }

    pub fn remove(&mut self, part: u64) {
        self.removed += 1;
        self.damaged.retain(|(of, _)| *of != part);
    }

    /// Writes all of it onto `page`, with what holds at the moment.
    pub fn show(&self, at: &Moment, page: &mut Page) {
        page.histogram(
            "autobus_store_append_seconds",
            "Time until the records of an append are in memory. The first of an epoch waits for the journal.",
            &self.append,
        );
        page.counter(
            "autobus_store_appended_records_total",
            "Records that were taken into memory.",
            self.records,
        );
        page.counter(
            "autobus_store_appended_bytes_total",
            "Size of these records.",
            self.bytes,
        );
        page.counters(
            "autobus_store_refused_appends_total",
            "Appends that were refused.",
            "reason",
            REFUSALS.into_iter().zip(self.refused),
        );

        page.histogram(
            "autobus_store_flush_seconds",
            "Time until the records of a full or old buffer are on the disk, and the journal says so.",
            &self.flush,
        );
        page.histogram(
            "autobus_store_data_sync_seconds",
            "Time of one sync of a file with records, or of its index.",
            &at.syncs.data,
        );
        page.histogram(
            "autobus_store_journal_sync_seconds",
            "Time of one sync of the journal, or of its checkpoint.",
            &at.syncs.journal,
        );
        page.counters(
            "autobus_store_failed_writes_total",
            "Writes that failed: a buffer of records, a copy from another node, or an entry of the journal.",
            "of",
            ["records", "copies", "journal"].into_iter().zip(self.failed),
        );
        page.age(
            "autobus_store_unsynced_seconds",
            "Age of the oldest record that is not on the disk.",
            at.unsynced,
        );

        page.gauges(
            "autobus_store_waiting_operations",
            "Operations that wait for a disk. Those of a flush are the buffers of records that are being written or are due, and the calls that wait for them.",
            "kind",
            at.waiting,
        );

        page.gauges(
            "autobus_store_memory_bytes",
            "Memory in use. What is in the append pool is not on the disk yet. The recent pool is above its limit for a moment after a flush, until what has to make room is free.",
            "pool",
            at.memory.map(|(pool, used, _)| (pool, used)),
        );
        page.gauges(
            "autobus_store_memory_limit_bytes",
            "Memory that a pool can take.",
            "pool",
            at.memory.map(|(pool, _, limit)| (pool, limit)),
        );

        page.counters(
            "autobus_store_reads_total",
            "Reads, by whether they had to look at the disk.",
            "from",
            [("memory", self.read_hot), ("disk", self.read_cold)],
        );
        page.histogram(
            "autobus_store_disk_read_seconds",
            "Time until a read that has to look at the disk has its answer. Those that failed are not in it.",
            &self.read,
        );
        page.counters(
            "autobus_store_shed_reads_total",
            "Reads and counts that were turned away: all slots for the disk were taken, or their time was up, wherever the records are.",
            "reason",
            ["room", "late"].into_iter().zip(self.shed),
        );

        page.gauge(
            "autobus_store_held_bytes",
            "Disk space that the files with records and their indexes take.",
            at.disk.held,
        );
        page.gauge(
            "autobus_store_free_bytes",
            "Disk space that is left for records, without the reserve and without what the append buffers can take. 0 if a separate disk of the journal is down to its own reserve.",
            at.disk.free,
        );
        page.gauge(
            "autobus_store_full",
            "Whether the store takes no records because the disk is full up to the reserve.",
            u64::from(at.is_full),
        );
        page.gauge(
            "autobus_store_pinned_bytes",
            "Disk space of files that a recovery or a read holds. One whose size is not known is left out.",
            at.disk.pinned,
        );
        page.gauge(
            "autobus_store_reserved_bytes",
            "Disk space that is kept for these files to grow, and for those that the records in memory will begin.",
            at.disk.reserved,
        );
        page.gauge(
            "autobus_store_pinned_limit_bytes",
            "What pinned and reserved bytes may come to. Above it, or if the size of a pinned file is not known, the store refuses records of shards that wait for the recovery of an earlier epoch.",
            at.disk.limit,
        );
        page.gauge(
            "autobus_store_unreadable_bytes",
            "Disk space of files with a block that nobody can make out.",
            at.disk.unreadable,
        );
        page.counter(
            "autobus_store_removed_files_total",
            "Files that were removed after all in them was trimmed.",
            self.removed,
        );
        page.gauge(
            "autobus_store_unremovable_files",
            "Files that are given up and could not be removed.",
            at.stuck,
        );

        page.counter(
            "autobus_store_damaged_blocks_total",
            "Blocks that were found damaged, by the start or since, and that something is missed of. One whose records were all copied again does not count at the next start.",
            self.damaged_blocks,
        );
        page.counter(
            "autobus_store_damaged_files_total",
            "Files in which these are.",
            self.damaged_files,
        );
        page.counter(
            "autobus_store_checked_bytes_total",
            "Bytes that were read to look for damage, and for nobody who asked.",
            self.checked,
        );
        page.counter(
            "autobus_store_check_damaged_blocks_total",
            "Those of the damaged blocks that were found in this way first.",
            self.found,
        );
        page.age(
            "autobus_store_unchecked_seconds",
            "How long ago the file was read through that waits longest. A start reads all of them, and what is new waits a day.",
            self.unchecked,
        );
    }
}

/// What holds while a page is written.
pub(crate) struct Moment {
    pub syncs: Syncs,
    pub unsynced: Duration,
    /// By what they are.
    pub waiting: [(&'static str, u64); 6],
    /// By pool: what is in use, and the limit.
    pub memory: [(&'static str, u64, u64); 3],
    pub disk: Space,
    pub is_full: bool,
    pub stuck: u64,
}

/// What the files take of the disk.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) struct Space {
    pub held: u64,
    pub free: u64,
    pub unreadable: u64,
    /// These three as they were at the last look, which is not long ago.
    pub pinned: u64,
    pub reserved: u64,
    pub limit: u64,
}
