//! The log under damage, failed operations and power cuts.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};

use autobus_core::codec::{Decode, Encode, Reader};
use autobus_core::hash::xxh64;

use crate::OpenError;
use crate::log::{FORMAT, Log, MAX_RECORD};
use crate::testing::disk::{Disk, Inode, Memory, Unsynced, aftermaths};

/// How long the part is that every file begins with.
pub(super) const PREAMBLE: usize = 16;
/// The boundary has that in its first page, and a mark in each of the others.
pub(super) const PAGE: usize = 65_536;
/// How long a mark is.
pub(super) const MARK: usize = 44;

/// The bytes in the boundary that mean something.
pub(super) fn places_in_boundary() -> impl Iterator<Item = usize> {
    let marks = [PAGE, 2 * PAGE].into_iter().flat_map(|at| at..at + MARK);
    (0..PREAMBLE).chain(marks)
}

/// A boundary of this format with these marks.
fn boundary_with(marks: [&[u8]; 2]) -> Vec<u8> {
    let mut boundary = preamble(b"ABREGBND", FORMAT);
    for (page, mark) in (1..).zip(marks) {
        boundary.resize(page * PAGE, 0);
        boundary.extend_from_slice(mark);
    }
    boundary
}

/// What a file begins with, in any format from the first that has it.
fn preamble(magic: &[u8; 8], format: u32) -> Vec<u8> {
    [&magic[..], &format.to_bytes(), &(!format).to_bytes()].concat()
}

/// Both marks in the boundary of `disk`.
fn marks(disk: &Disk) -> [Vec<u8>; 2] {
    let boundary = disk.file("boundary");
    [1, 2].map(|page| boundary[page * PAGE..][..MARK].to_vec())
}

/// A log whose snapshot lists every record before it. So whatever a
/// directory holds can be compared with what was appended.
struct Journal {
    log: Log<Memory>,
    held: Vec<Vec<u8>>,
    /// Makes every snapshot differ from the one before.
    salt: u64,
    since_snapshot: usize,
}

impl Journal {
    fn create(memory: Memory) -> Result<Self, OpenError> {
        Self::create_with(memory, 0)
    }

    fn create_with(memory: Memory, salt: u64) -> Result<Self, OpenError> {
        Self::replacing(Log::create(memory)?, Vec::new(), salt)
    }

    fn open(memory: Memory) -> Result<Self, OpenError> {
        Self::open_with(memory, 0)
    }

    /// As [`open`](Self::open), going on with another snapshot.
    fn open_with(memory: Memory, more_salt: u64) -> Result<Self, OpenError> {
        let (log, contents) = Log::open(memory)?;
        let mut reader = Reader::new(&contents.snapshot);
        let salt = u64::decode(&mut reader).expect("a salt");
        let mut held = Vec::<Vec<u8>>::decode(&mut reader).expect("records");
        held.extend(contents.records);
        Self::replacing(log, held, salt + more_salt)
    }

    fn replacing(log: Log<Memory>, held: Vec<Vec<u8>>, salt: u64) -> Result<Self, OpenError> {
        let mut journal = Self {
            log,
            held,
            salt,
            since_snapshot: 0,
        };
        journal.replace()?;
        Ok(journal)
    }

    fn replace(&mut self) -> io::Result<()> {
        self.since_snapshot = 0;
        self.salt += 1;
        let mut snapshot = self.salt.to_bytes();
        self.held.encode(&mut snapshot);
        self.log.replace(&snapshot)
    }

    /// Appends what it does not hold yet and replaces the log after every
    /// fourth record, until something fails. Returns how many it then held
    /// that were appended here, if any were, and whether an append failed.
    fn go_on(&mut self, records: &[Vec<u8>]) -> (Option<usize>, bool) {
        let mut acknowledged = None;
        while let Some(record) = records.get(self.held.len()) {
            if self.log.append(record).is_err() {
                return (acknowledged, true);
            }
            self.held.push(record.clone());
            acknowledged = Some(self.held.len());
            self.since_snapshot += 1;
            if self.since_snapshot == 4 && self.replace().is_err() {
                return (acknowledged, false);
            }
        }
        (acknowledged, false)
    }
}

/// What the logs here hold. No two are equal, nor of equal length.
fn records() -> Vec<Vec<u8>> {
    (1..12)
        .map(|index| vec![index; 20 + usize::from(index)])
        .collect()
}

/// Opens `disk` and requires it to hold the first records, all that were
/// acknowledged and at most one more.
fn reopen(disk: Disk, acknowledged: usize, records: &[Vec<u8>], context: &str) -> (Memory, usize) {
    let memory = Memory::new(disk);
    let journal = Journal::open(memory.clone()).unwrap_or_else(|e| panic!("{context}: {e}"));
    let held = journal.held.len();
    assert!(
        (acknowledged..=acknowledged + 1).contains(&held),
        "{context}: holds {held}, acknowledged {acknowledged}"
    );
    assert!(journal.held == records[..held], "{context}: other records");
    (memory, held)
}

/// What it costs to replace the log, to append a record, and to do all that
/// is done with [`records`].
const REPLACE: usize = 12;
const APPEND: usize = 4;
const RUN: usize = REPLACE + 11 * APPEND + 2 * REPLACE;

#[test]
fn no_failed_operation_loses_an_acknowledged_record() {
    let records = records();
    let memory = Memory::default();
    let mut journal = Journal::create(memory.clone()).expect("created");
    assert_eq!(journal.go_on(&records), (Some(11), false));
    assert_eq!(memory.disk().operations, RUN);

    // Each operation is a run of its own, so spread them over threads.
    let next = AtomicUsize::new(0);
    let failed_appends: usize = std::thread::scope(|scope| {
        let work = || {
            let fail_at = || Some(next.fetch_add(1, Ordering::Relaxed)).filter(|at| *at < RUN);
            std::iter::from_fn(fail_at)
                .map(|at| usize::from(fail_one(at, &records)))
                .sum::<usize>()
        };
        let workers: Vec<_> = (0..6).map(|_| scope.spawn(work)).collect();
        let joined = workers.into_iter().map(|worker| worker.join());
        joined.map(|failed| failed.expect("no worker failed")).sum()
    });
    assert_eq!(failed_appends, 11 * APPEND);
}

/// Fails one operation of the run and checks every way to come back from
/// it. Returns whether that failed an append.
fn fail_one(fail_at: usize, records: &[Vec<u8>]) -> bool {
    let memory = Memory::default();
    memory.disk().fail_at = Some(fail_at);
    let Ok(mut journal) = Journal::create(memory.clone()) else {
        // A crash in the middle of creation leaves all or nothing, and
        // nothing is no obstacle to another attempt.
        for (what, disk) in aftermaths(&memory.disk()) {
            let context = format!("creation, operation {fail_at}, {what}");
            match Journal::open(Memory::new(disk.clone())) {
                Ok(journal) => assert!(journal.held.is_empty()),
                Err(OpenError::Missing) => {
                    let again = Memory::new(disk);
                    Journal::create(again.clone()).unwrap_or_else(|e| panic!("{context}: {e}"));
                    Journal::open(again).unwrap_or_else(|e| panic!("{context}: {e}"));
                }
                Err(error) => panic!("{context}: {error}"),
            }
        }
        return false;
    };
    let (acknowledged, failed) = journal.go_on(records);
    let acknowledged = acknowledged.unwrap_or(0);
    for (what, disk) in aftermaths(&memory.disk()) {
        let context = format!("operation {fail_at}, {what}");
        let (memory, held) = reopen(disk.clone(), acknowledged, records, &context);

        // What an open log holds may already have been acted on. It has to
        // survive a power cut that comes right after.
        for (then, disk) in aftermaths(&memory.disk()) {
            let context = format!("{context}, then {then}");
            assert_eq!(reopen(disk, held, records, &context).1, held);
        }
        // The rest of the run ends where the undisturbed one did.
        let mut journal = Journal::open(memory).expect("still opens");
        journal.go_on(records);
        assert!(journal.held == records);

        // Opening writes too, and may fail at any point itself.
        for fail_at in 0..REPLACE {
            let memory = Memory::new(disk.clone());
            memory.disk().fail_at = Some(fail_at);
            assert!(matches!(
                Journal::open(memory.clone()),
                Err(OpenError::Io(_))
            ));
            for (then, disk) in aftermaths(&memory.disk()) {
                let context = format!("{context}, open failed at {fail_at}, {then}");
                reopen(disk, acknowledged, records, &context);
            }
        }
    }
    failed
}

/// A disk with a snapshot of eight records and a log of three, all
/// acknowledged. The log was replaced after the fourth and the eighth.
fn three_records() -> Disk {
    let memory = Memory::default();
    let mut journal = Journal::create(memory.clone()).expect("created");
    assert_eq!(journal.go_on(&records()), (Some(11), false));
    memory.disk().after_power_cut(Unsynced::Lost, false)
}

/// The same, but the boundary never moved behind the last record, so that
/// one was not acknowledged.
fn three_records_two_acknowledged() -> Disk {
    let disk = stopped_in_the_last_append(&records(), 2);
    disk.after_power_cut(Unsynced::Lost, true)
}

/// The disk after one of the four operations of the last append failed.
fn stopped_in_the_last_append(records: &[Vec<u8>], operation: usize) -> Disk {
    let memory = Memory::default();
    let mut journal = Journal::create(memory.clone()).expect("created");
    journal.go_on(&records[..records.len() - 1]);
    {
        let mut disk = memory.disk();
        disk.fail_at = Some(disk.operations + operation);
    }
    assert_eq!(journal.go_on(records), (None, true));
    memory.disk().clone()
}

/// The parts that a registry directory is made of. Each is a file, or one
/// of the two marks in the boundary.
#[derive(Default)]
struct Parts(Vec<Vec<u8>>);

/// The log, the snapshot and both marks, as indexes into the parts.
type Image = [usize; 4];

impl Parts {
    fn index(&mut self, part: &[u8]) -> usize {
        let known = self.0.iter().position(|known| known == part);
        known.unwrap_or_else(|| {
            self.0.push(part.to_vec());
            self.0.len() - 1
        })
    }

    /// Whatever an interrupted write left counts as the same: a mark that
    /// does not verify, or bytes after the last whole record.
    fn image(&mut self, disk: &Disk) -> Image {
        let [first, second] = marks(disk).map(|mark| match checksum(&mark, 0) {
            Some(_) => mark,
            None => vec![0; MARK],
        });
        let log = disk.file("log");
        let log = log[..whole_frames(&log)].to_vec();
        [log, disk.file("snapshot"), first, second].map(|part| self.index(&part))
    }

    fn disk(&self, image: Image) -> Disk {
        let [log, snapshot, first, second] = image.map(|index| self.0[index].as_slice());
        let contents = [
            log.to_vec(),
            snapshot.to_vec(),
            boundary_with([first, second]),
        ];
        let names = BTreeMap::from([("log", 0), ("snapshot", 1), ("boundary", 2)]);
        Disk {
            inodes: contents.map(Inode::synced).to_vec(),
            durable_names: names.clone(),
            names,
            ..Disk::default()
        }
    }
}

fn pairs(a: &BTreeSet<Image>, b: &BTreeSet<Image>) -> BTreeSet<Image> {
    let pairs = a.iter().flat_map(|a| b.iter().map(|b| (*a, *b)));
    pairs.flat_map(|(a, b)| mixtures(a, b)).collect()
}

/// The checksum of the frame at the front of `bytes`, if it verifies.
fn checksum(bytes: &[u8], seed: u64) -> Option<u64> {
    let mut reader = Reader::new(bytes);
    let len = u32::decode(&mut reader).ok()?;
    let sum = u64::decode(&mut reader).ok()?;
    let content = reader.take(len as usize).ok()?;
    (len > 0 && xxh64(content, seed) == sum).then_some(sum)
}

/// Where the last frame of `log` ends that verifies like all before it.
fn whole_frames(log: &[u8]) -> usize {
    let mut header = Reader::new(&log[PREAMBLE + 12..]);
    u64::decode(&mut header).expect("log");
    let mut seed = u64::decode(&mut header).expect("chain");
    let ends = frame_ends(log);
    let mut whole = ends[0];
    for end in &ends[1..] {
        let Some(sum) = checksum(&log[whole..], seed) else {
            break;
        };
        (seed, whole) = (sum, *end);
    }
    whole
}

/// Every distinct disk that a crash can leave while one of `disks` is
/// opened, and those that are there afterwards.
fn left_by_opening(disks: &BTreeSet<Disk>) -> BTreeSet<Disk> {
    let left_by_one = |disk: &Disk| {
        let mut left = Vec::new();
        for fail_at in 0..=REPLACE {
            let memory = Memory::new(disk.clone());
            memory.disk().fail_at = Some(fail_at);
            assert_eq!(Journal::open(memory.clone()).is_ok(), fail_at == REPLACE);
            left.extend(aftermaths(&memory.disk()).into_iter().map(|(_, disk)| disk));
        }
        left
    };
    let disks: Vec<_> = disks.iter().collect();
    let work = |disks: &[&Disk]| {
        disks
            .iter()
            .flat_map(|disk| left_by_one(disk))
            .collect::<BTreeSet<_>>()
    };
    std::thread::scope(|scope| {
        let chunks = disks.chunks(disks.len().div_ceil(6));
        let workers: Vec<_> = chunks
            .map(|disks| scope.spawn(move || work(disks)))
            .collect();
        let joined = workers.into_iter().map(|worker| worker.join());
        joined.flat_map(|left| left.expect("opens")).collect()
    })
}

/// Every way to take each file from one of two images, and each mark in the
/// boundary from either place in one.
fn mixtures(a: Image, b: Image) -> impl Iterator<Item = Image> {
    let marks = [a[2], a[3], b[2], b[3]];
    (0..64).map(move |choice| {
        [
            [a[0], b[0]][choice & 1],
            [a[1], b[1]][choice >> 1 & 1],
            marks[choice >> 2 & 3],
            marks[choice >> 4],
        ]
    })
}

/// Where each frame of `log` ends.
fn frame_ends(log: &[u8]) -> Vec<usize> {
    let mut ends = Vec::new();
    let mut at = PREAMBLE;
    while at + 4 <= log.len() {
        let len = u32::from_le_bytes(log[at..at + 4].try_into().expect("four bytes"));
        at += 12 + len as usize;
        ends.push(at);
    }
    ends
}

fn refused(disk: Disk, what: &str) {
    let memory = Memory::new(disk);
    let opened = Journal::open(memory.clone());
    assert!(matches!(opened, Err(OpenError::Corrupt(_))), "{what}");
    assert_eq!(memory.disk().operations, 0, "{what}: something was written");
}

/// Requires `disk` to hold the first `count` records.
fn opens(disk: Disk, count: usize, what: &str) {
    let journal = Journal::open(Memory::new(disk)).unwrap_or_else(|e| panic!("{what}: {e}"));
    assert!(journal.held == records()[..count], "{what}");
}

#[test]
fn damage_to_any_acknowledged_record_is_refused() {
    let disk = three_records();
    opens(disk.after_restart(), 11, "undamaged");
    let log = disk.file("log").to_vec();
    for index in 0..log.len() {
        refused(disk.with_file("log", &log[..index]), "a cut");
        for flip in [0x01, 0x80, 0xff] {
            let mut damaged = log.clone();
            damaged[index] ^= flip;
            refused(disk.with_file("log", &damaged), "a flipped bit");
        }
    }
    // Every frame below is whole, but not in its place.
    let ends = frame_ends(&log);
    assert_eq!(ends.len(), 4, "a header and three records");
    let frames = [
        &log[..ends[0]],
        &log[ends[0]..ends[1]],
        &log[ends[1]..ends[2]],
    ];
    let [header, first, second] = frames;
    for (what, frames) in [
        ("a missing record", vec![header, second]),
        ("a repeated record", vec![header, first, second, second]),
        ("swapped records", vec![header, second, first]),
    ] {
        refused(disk.with_file("log", frames.concat()), what);
    }
    let mut longer = log;
    longer.push(0);
    opens(disk.with_file("log", &longer), 11, "a torn append");
    longer.resize(longer.len() + MAX_RECORD + 12, 0);
    refused(disk.with_file("log", &longer), "more than one append");
}

#[test]
fn an_interrupted_append_is_discarded() {
    let disk = three_records_two_acknowledged();
    let log = disk.file("log").to_vec();
    let ends = frame_ends(&log);
    opens(disk.after_restart(), 11, "whole, though not acknowledged");
    for index in 0..log.len() {
        let cut = disk.with_file("log", &log[..index]);
        let mut damaged = log.clone();
        damaged[index] ^= 0x10;
        let damaged = disk.with_file("log", &damaged);
        if index < ends[2] {
            refused(cut, "a cut");
            refused(damaged, "a flipped bit");
        } else {
            opens(cut, 10, "a cut");
            opens(damaged, 10, "a flipped bit");
        }
    }
}

#[test]
fn damage_to_the_boundary_never_hides_a_lost_record() {
    let disk = three_records();
    let log = disk.file("log").to_vec();
    let last = frame_ends(&log)[2];
    let boundary = disk.file("boundary").to_vec();
    assert_eq!(boundary.len(), 2 * PAGE + MARK);
    let mut refusals = 0;
    for index in places_in_boundary() {
        let mut damaged = boundary.clone();
        damaged[index] ^= 0x04;
        for damaged in [&damaged, &boundary[..index]] {
            let disk = disk.with_file("boundary", damaged);
            match Journal::open(Memory::new(disk.clone())) {
                Ok(journal) => assert_eq!(journal.held.len(), 11),
                Err(OpenError::Corrupt(_)) => refusals += 1,
                Err(error) => panic!("byte {index}: {error}"),
            }
            // The last record is gone as well, in part or without a trace.
            refused(disk.with_file("log", &log[..last]), "a missing record");
            refused(disk.with_file("log", &log[..last + 5]), "a cut record");
        }
    }
    assert!(refusals > 0);
    let mut without = disk.after_restart();
    without.names.remove("boundary");
    refused(without, "no boundary");
}

#[test]
fn a_mark_counts_only_in_its_own_page() {
    let disk = three_records();
    let log = disk.file("log").to_vec();
    let last = frame_ends(&log)[2];
    let mut damaged = log.clone();
    damaged[last + 20] ^= 1;
    let marks = marks(&disk);
    let [first, second] = [&marks[0][..], &marks[1]];
    for marks in [[first, first], [second, second], [second, first]] {
        let disk = disk.with_file("boundary", boundary_with(marks));
        refused(disk.with_file("log", &log[..last]), "a missing record");
        refused(disk.with_file("log", &log[..last + 5]), "a cut record");
        refused(disk.with_file("log", &damaged), "a damaged record");
        if let Ok(journal) = Journal::open(Memory::new(disk)) {
            assert_eq!(journal.held.len(), 11);
        }
    }
}

#[test]
fn a_page_that_is_lost_takes_one_mark_and_nothing_else() {
    let records = records();
    // One mark goes into the second page and the next into the third.
    for count in [10, 11] {
        // The record is synced, and its mark was about to be.
        let disk = stopped_in_the_last_append(&records[..count], 3);
        let before = stopped_in_the_last_append(&records[..count], 2);
        let written = marks(&disk)
            .iter()
            .zip(marks(&before))
            .position(|(a, b)| *a != b);
        let page = written.expect("another mark") + 1;
        for left in [0x00, 0xff] {
            let mut boundary = disk.file("boundary").to_vec();
            let end = boundary.len().min((page + 1) * PAGE);
            boundary[page * PAGE..end].fill(left);
            let what = format!("page {page}, {left:#x}");
            opens(disk.with_file("boundary", &boundary), count, &what);
        }
    }
}

#[test]
fn an_older_boundary_never_hides_whole_records() {
    let disk = three_records();
    // The log was replaced after the eighth of eleven.
    for held in 8..11 {
        let memory = Memory::default();
        let mut journal = Journal::create(memory.clone()).expect("created");
        journal.go_on(&records()[..held]);
        let older = memory.disk().file("boundary").to_vec();
        let disk = disk.with_file("boundary", &older);
        if held == 10 {
            opens(disk, 11, "one record behind");
        } else {
            refused(disk, "several records behind");
        }
    }
}

#[test]
fn files_of_two_moments_open_only_as_a_crash_can_leave_them() {
    let records = records();
    let mut parts = Parts::default();
    // What the directory holds around every operation after creation.
    let mut moments = BTreeSet::new();
    // That, and all that a crash can make of it.
    let mut disks = BTreeSet::new();
    for fail_at in REPLACE..=RUN {
        let memory = Memory::default();
        memory.disk().fail_at = Some(fail_at);
        let mut journal = Journal::create(memory.clone()).expect("created");
        journal.go_on(&records);
        let disk = memory.disk().after_restart();
        moments.insert(parts.image(&disk));
        disks.extend(aftermaths(&disk).into_iter().map(|(_, disk)| disk));
    }
    let left = left_by_opening(&disks);
    let possible = disks.iter().chain(&left).map(|disk| parts.image(disk));
    let possible = possible.collect();
    let mixed = pairs(&moments, &moments);
    assert!(mixed.len() > 1_000);
    for image in mixed.difference(&possible) {
        refused(parts.disk(*image), &format!("{image:?}"));
    }
}

#[test]
fn files_of_two_histories_never_open_together() {
    // Both agree on every synced mark and differ in every record after it.
    let ours = records();
    let mut theirs = ours.clone();
    theirs.last_mut().expect("records")[0] ^= 0xff;

    let mut parts = Parts::default();
    let histories = [ours, theirs].map(|records| {
        // The record was synced, or a power cut can still take it.
        let synced = stopped_in_the_last_append(&records, 2);
        let synced = synced.after_power_cut(Unsynced::Lost, true);
        let written = stopped_in_the_last_append(&records, 1).after_restart();
        let once = left_by_opening(&BTreeSet::from([synced, written]));
        let twice = left_by_opening(&once);
        let mut longer = records.clone();
        longer.push(vec![0x77; 9]);
        let continued = once.iter().map(|disk| {
            let memory = Memory::new(disk.clone());
            let mut journal = Journal::open(memory.clone()).expect("opens");
            assert_eq!(journal.go_on(&longer), (Some(12), false));
            memory.disk().after_restart()
        });
        let continued: Vec<_> = continued.collect();
        let disks = once.iter().chain(&twice).chain(&continued);
        disks.map(|disk| parts.image(disk)).collect::<BTreeSet<_>>()
    });
    let [ours, theirs] = &histories;
    let mut mixed = pairs(ours, theirs);
    for images in [ours, theirs] {
        let own: BTreeSet<_> = images.iter().flatten().collect();
        mixed.retain(|image| !image.iter().all(|part| own.contains(part)));
    }
    assert!(mixed.len() > 100);
    for image in mixed {
        refused(parts.disk(image), &format!("{image:?}"));
    }
}

#[test]
fn a_damaged_or_mismatched_snapshot_is_refused() {
    let disk = three_records();
    let snapshot = disk.file("snapshot").to_vec();
    for index in 0..snapshot.len() {
        let mut damaged = snapshot.clone();
        damaged[index] ^= 1;
        refused(disk.with_file("snapshot", &damaged), "a flipped bit");
        refused(disk.with_file("snapshot", &snapshot[..index]), "a cut");
    }
    for name in ["log", "snapshot"] {
        let mut without = disk.after_restart();
        without.names.remove(name);
        refused(without, name);
    }

    // An older snapshot of the same log verifies by itself, and so does one
    // with as many records of another log.
    let stopped_at = |records: &[Vec<u8>]| {
        let memory = Memory::default();
        let mut journal = Journal::create(memory.clone()).expect("created");
        journal.go_on(records);
        memory.disk().clone()
    };
    let older = stopped_at(&records()[..4]);
    let mut other = records();
    other[0][0] ^= 0xff;
    let other = stopped_at(&other);
    let log = disk.file("log").to_vec();
    let empty = &log[..frame_ends(&log)[0]];
    for (what, from) in [("an older log", older), ("another log", other)] {
        let mixed = disk.with_file("snapshot", from.file("snapshot"));
        refused(mixed.clone(), what);
        refused(mixed.with_file("log", empty), what);
        refused(disk.with_file("boundary", from.file("boundary")), what);
        refused(disk.with_file("log", from.file("log")), what);
        // Opening it once more gives its snapshot the number that would
        // come next here.
        let memory = Memory::new(from);
        Journal::open(memory.clone()).expect("undamaged");
        let next = memory.disk().file("snapshot").to_vec();
        refused(disk.with_file("snapshot", &next), what);
    }

    // The new boundary is in place, so the new snapshot has to be.
    let memory = Memory::new(disk.after_restart());
    memory.disk().fail_at = Some(8);
    assert!(matches!(
        Journal::open(memory.clone()),
        Err(OpenError::Io(_))
    ));
    let halfway = memory.disk().after_restart();
    assert_ne!(halfway.file("boundary"), disk.file("boundary"));
    assert_eq!(halfway.file("log"), disk.file("log"));
    refused(
        halfway.with_file("snapshot", &snapshot),
        "the snapshot before",
    );
    Journal::open(Memory::new(halfway)).expect("only interrupted");
}

#[test]
fn a_log_goes_with_no_snapshot_but_its_own() {
    // They hold the same records, at the same places, behind snapshots that
    // differ.
    let made = |salt| {
        let memory = Memory::default();
        Journal::create_with(memory.clone(), salt).expect("created");
        memory.disk().clone()
    };
    let opened = |disk: &Disk, salt| {
        let memory = Memory::new(disk.after_restart());
        Journal::open_with(memory.clone(), salt).expect("opens");
        memory.disk().clone()
    };
    let appended = |disk: &Disk, count: usize| {
        let memory = Memory::new(disk.after_restart());
        let (mut log, _) = Log::open(memory.clone()).expect("opens");
        for record in &records()[..count] {
            log.append(record).expect("appended");
        }
        memory.disk().clone()
    };
    let first = [1, 2].map(|salt| made(salt * 10));
    let empty = first.clone().map(|disk| opened(&disk, 0));
    // Both begin with one and the same log.
    let common = appended(&made(0), 3);
    let again = [1, 2].map(|salt| opened(&common, salt * 10));
    for (what, [ours, theirs]) in [
        ("created", first),
        ("opened again", empty),
        ("opened once from the same log", again),
    ] {
        for count in 0..4 {
            let [ours, theirs] = [&ours, &theirs].map(|disk| appended(disk, count));
            let what = format!("{what}, {count} records");
            Journal::open(Memory::new(ours.after_restart())).expect("ours");
            for name in ["snapshot", "log", "boundary"] {
                let mixed = ours.with_file(name, theirs.file(name));
                refused(mixed, &format!("{what}, another {name}"));
            }
        }
    }
}

#[test]
fn a_replacement_that_stops_halfway_goes_with_no_other_one() {
    let before = three_records();
    let halfway = |salt: u64, fail_at| {
        let memory = Memory::new(before.after_restart());
        memory.disk().fail_at = Some(fail_at);
        let opened = Journal::open_with(memory.clone(), salt * 10);
        assert_eq!(opened.is_ok(), fail_at == REPLACE);
        memory.disk().after_restart()
    };
    // Those of its operations after which the new snapshot is there.
    for (ours_at, theirs_at) in (3..=REPLACE).flat_map(|a| (3..=REPLACE).map(move |b| (a, b))) {
        let (ours, theirs) = (halfway(1, ours_at), halfway(2, theirs_at));
        let marked = |disk: &Disk| disk.file("boundary") != before.file("boundary");
        let mixed = ours.with_file("snapshot", theirs.file("snapshot"));
        if marked(&ours) {
            refused(mixed, &format!("{ours_at} and {theirs_at}"));
        } else {
            // Nothing but the snapshot is new, so this is all theirs.
            opens(mixed, 11, "theirs");
        }
    }
}

#[test]
fn opening_can_be_interrupted_any_number_of_times() {
    let first = three_records();
    let names = ["log", "snapshot", "boundary"];
    let mut disks = BTreeSet::from([first.clone()]);
    for round in 0..4 {
        let left = left_by_opening(&disks);
        // Whatever else is there is written anew before it counts. Of those
        // that differ, some stopped before the new log was in place.
        let differ: BTreeMap<_, _> = left
            .iter()
            .map(|disk| (names.map(|name| disk.file(name)), disk))
            .collect();
        for disk in differ.values() {
            opens((*disk).clone(), 11, &format!("round {round}"));
        }
        let same_log = |disk: &&Disk| disk.file("log") == first.file("log");
        disks = differ.into_values().filter(same_log).cloned().collect();
        assert!(disks.len() >= 3, "round {round}: {}", disks.len());
    }
}

#[test]
fn a_first_log_that_went_missing_is_not_a_fresh_start() {
    let without_log = |records: usize| {
        let memory = Memory::default();
        let mut journal = Journal::create(memory.clone()).expect("created");
        journal.go_on(&self::records()[..records]);
        let mut disk = memory.disk().after_restart();
        disk.names.remove("log");
        disk
    };
    // Creation stopped right before its end leaves the same.
    let opened = Journal::open(Memory::new(without_log(0)));
    assert!(matches!(opened, Err(OpenError::Missing)));
    Journal::create(Memory::new(without_log(0))).expect("nothing is lost");
    for records in 1..6 {
        refused(without_log(records), &format!("{records} records"));
        let created = Journal::create(Memory::new(without_log(records)));
        assert!(matches!(created, Err(OpenError::Exists)), "{records}");
    }
}

/// Whether `opened` was refused for the layout of its files, with the number of
/// that and of those that can be read.
fn names_both(opened: Result<Journal, OpenError>, theirs: u32) -> bool {
    let Err(error) = opened else {
        return false;
    };
    let both = format!("in format {theirs}, and this binary reads {FORMAT}");
    let is_so = matches!(&error, OpenError::Format { found, readable }
        if *found == theirs && *readable == (FORMAT..=FORMAT));
    is_so && error.to_string().ends_with(&both)
}

#[test]
fn a_log_of_another_format_is_refused_as_such() {
    let frame = |content: &[u8]| {
        let mut frame = (content.len() as u32).to_bytes();
        xxh64(content, 0).encode(&mut frame);
        frame.extend_from_slice(content);
        frame
    };
    // Up to 37 the number came in the first frame. What was right behind it
    // has changed more than once.
    let earlier = [(1, 10), (2, 40), (3, 32), (37, 52)].map(|(format, rest): (u32, usize)| {
        let mut header = [format.to_bytes(), 1_u64.to_bytes()].concat();
        header.resize(header.len() + rest, 0);
        let header = frame(&header);
        (format, [header.clone(), header, vec![0; 8_192]])
    });
    // A later one can have other frames, or none.
    let later = [FORMAT + 1, FORMAT + 9].map(|format| {
        let magics = [b"ABREGLOG", b"ABREGSNP", b"ABREGBND"];
        let files = magics.map(|magic| [&preamble(magic, format)[..], b"whatever"].concat());
        (format, files)
    });
    for (format, [log, snapshot, boundary]) in earlier.into_iter().chain(later) {
        let whole = three_records().with_file("log", &log);
        let mut alone = whole.clone();
        alone.names.retain(|name, _| *name == "log");
        // A binary with that format stopped once its snapshot was in place,
        // and the log was still the one from before, or there was none yet.
        let started = three_records().with_file("snapshot", &snapshot);
        let mut created = started.clone();
        created.names.retain(|name, _| *name != "log");
        let mut disks = vec![whole, alone, started.clone(), created];
        // It stopped once its boundary was there as well.
        if format > FORMAT {
            let marked = started.with_file("boundary", &boundary);
            disks.push(marked.with_file("log", &log));
            disks.push(marked);
        }
        for disk in disks {
            let opened = Journal::open(Memory::new(disk.clone()));
            assert!(names_both(opened, format), "{format}");
            let created = Journal::create(Memory::new(disk));
            assert!(matches!(created, Err(OpenError::Exists)));
        }
    }
    // One file in the place of another is damage.
    let disk = three_records();
    let (log, snapshot) = (disk.file("log"), disk.file("snapshot"));
    refused(disk.with_file("log", snapshot), "a snapshot as the log");
    refused(disk.with_file("snapshot", log), "the log as a snapshot");
    refused(disk.with_file("log", frame(&[7, 0])), "no format");
}

#[test]
fn a_number_that_no_format_had_is_damage() {
    let frame = |content: &[u8]| {
        let mut frame = (content.len() as u32).to_bytes();
        xxh64(content, 0).encode(&mut frame);
        frame.extend_from_slice(content);
        frame
    };
    // Up to 37 a boundary had no number of its format. It began with a mark,
    // and that begins with a number as well: its own.
    let mark = |number: u64| frame(&[number, 1, 64, 9].map(u64::to_le_bytes).concat());
    let disk = three_records();
    for number in [0, 2, 36, 38] {
        let mut boundary = mark(number);
        boundary.resize(4_096, 0);
        boundary.extend(mark(number + 1));
        let beside = disk.with_file("boundary", boundary);
        let mut alone = beside.clone();
        alone.names.retain(|name, _| *name == "boundary");
        refused(beside, &format!("mark {number} beside newer files"));
        refused(alone, &format!("mark {number} alone"));
    }
    // The first with a preamble was 38, and the first of all was 1.
    for (name, magic) in [
        ("log", b"ABREGLOG"),
        ("snapshot", b"ABREGSNP"),
        ("boundary", b"ABREGBND"),
    ] {
        for format in [0, 1, 37] {
            let file = [&preamble(magic, format)[..], b"whatever"].concat();
            let what = format!("{name} with a preamble of {format}");
            refused(disk.with_file(name, file), &what);
        }
        let zero = frame(&[&0_u32.to_bytes()[..], &[0; 40]].concat());
        refused(disk.with_file(name, zero), &format!("{name} of format 0"));
    }
}
