//! The log under damage, failed operations and power cuts.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use autobus_core::codec::{Decode, Encode, Reader};
use autobus_core::hash::xxh64;
use autobus_core::registry::{HaltReason, RegistryEvent, RequestId};

use super::*;
use crate::OpenError;
use crate::consensus::{Action, Consensus, SingleVoter};
use crate::engine::{Engine, Request};
use crate::files::Files;

/// What a power cut leaves of bytes that were written and never synced.
#[derive(Clone, Copy, Debug)]
enum Unsynced {
    Lost,
    Half,
    Zeroed,
    Kept,
}

#[derive(Clone, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
struct Inode {
    live: Vec<u8>,
    durable: Vec<u8>,
    /// A sync failed. Later ones claim success without writing the pages
    /// that failed, as Linux does.
    poisoned: bool,
}

impl Inode {
    fn synced(content: Vec<u8>) -> Self {
        Self {
            live: content.clone(),
            durable: content,
            poisoned: false,
        }
    }
}

#[derive(Clone, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
struct Disk {
    inodes: Vec<Inode>,
    names: BTreeMap<&'static str, usize>,
    durable_names: BTreeMap<&'static str, usize>,
    operations: usize,
    fail_at: Option<usize>,
}

impl Disk {
    /// Counts an operation that changes something and tells whether it is
    /// the one to fail.
    fn fails(&mut self) -> bool {
        self.operations += 1;
        Some(self.operations - 1) == self.fail_at
    }

    fn inode(&mut self, name: &str) -> io::Result<&mut Inode> {
        let index = self.names.get(name).copied();
        let index = index.ok_or(io::Error::from(io::ErrorKind::NotFound))?;
        Ok(&mut self.inodes[index])
    }

    fn after_power_cut(&self, unsynced: Unsynced, names_survive: bool) -> Self {
        let disk = self.clone().without_orphans();
        let inodes = disk.inodes.iter().map(|inode| {
            let (old, new) = (&inode.durable, &inode.live);
            if old == new {
                return Inode {
                    poisoned: false,
                    ..inode.clone()
                };
            }
            let changed = |at: &usize| old.get(*at) != Some(&new[*at]);
            let changed: Vec<usize> = (0..new.len()).filter(changed).collect();
            let content = match unsynced {
                Unsynced::Lost => old.clone(),
                Unsynced::Kept => new.clone(),
                Unsynced::Zeroed => {
                    let mut content = new.clone();
                    for at in changed {
                        content[at] = 0;
                    }
                    content
                }
                Unsynced::Half => {
                    let mut content = old.clone();
                    for at in &changed[..changed.len() / 2] {
                        if let Some(byte) = content.get_mut(*at) {
                            *byte = new[*at];
                        } else {
                            content.push(new[*at]);
                        }
                    }
                    content
                }
            };
            Inode::synced(content)
        });
        let names = if names_survive {
            disk.names.clone()
        } else {
            disk.durable_names.clone()
        };
        let disk = Self {
            inodes: inodes.collect(),
            durable_names: names.clone(),
            names,
            operations: 0,
            fail_at: None,
        };
        disk.without_orphans()
    }

    /// Drops the content no name leads to, so that disks that look the same
    /// are equal.
    fn without_orphans(self) -> Self {
        let mut disk = Self {
            inodes: Vec::new(),
            names: BTreeMap::new(),
            durable_names: BTreeMap::new(),
            ..self
        };
        let mut moved = BTreeMap::new();
        for (old, new) in [
            (&self.names, &mut disk.names),
            (&self.durable_names, &mut disk.durable_names),
        ] {
            for (name, index) in old {
                let to = *moved.entry(*index).or_insert_with(|| {
                    disk.inodes.push(self.inodes[*index].clone());
                    disk.inodes.len() - 1
                });
                new.insert(*name, to);
            }
        }
        disk
    }

    fn after_restart(&self) -> Self {
        Self {
            operations: 0,
            fail_at: None,
            ..self.clone()
        }
        .without_orphans()
    }

    fn file(&self, name: &str) -> &[u8] {
        &self.inodes[self.names[name]].live
    }

    /// `self`, all of it synced, with other content in one file.
    fn with_file(&self, name: &str, content: &[u8]) -> Self {
        let mut disk = self.after_power_cut(Unsynced::Kept, true);
        let index = disk.names[name];
        disk.inodes[index].live = content.to_vec();
        disk.inodes[index].durable = content.to_vec();
        disk
    }
}

/// A disk that outlives the registry on it. While paused, a sync blocks.
#[derive(Clone, Debug, Default)]
pub(super) struct Memory(Arc<(Mutex<Disk>, Gate, AtomicBool)>);

#[derive(Debug, Default)]
struct Gate {
    /// Whether it is closed, and how many wait at it.
    state: Mutex<(bool, usize)>,
    changed: Condvar,
}

impl Gate {
    fn close(&self, closed: bool) {
        self.state.lock().expect("gate").0 = closed;
        self.changed.notify_all();
    }

    fn wait(&self) {
        let mut state = self.state.lock().expect("gate");
        state.1 += 1;
        self.changed.notify_all();
        while state.0 {
            state = self.changed.wait(state).expect("gate");
        }
        state.1 -= 1;
    }

    fn wait_for_someone(&self) {
        let mut state = self.state.lock().expect("gate");
        while state.1 == 0 {
            state = self.changed.wait(state).expect("gate");
        }
    }
}

impl Memory {
    fn new(disk: Disk) -> Self {
        let memory = Self::default();
        *memory.disk() = disk;
        memory
    }

    fn disk(&self) -> MutexGuard<'_, Disk> {
        self.0.0.lock().expect("disk")
    }

    pub fn content(&self, name: &str) -> Vec<u8> {
        self.disk().file(name).to_vec()
    }

    pub fn pause(&self, paused: bool) {
        self.0.1.close(paused);
    }

    /// Returns once a sync waits for the pause to end.
    pub fn wait_until_hanging(&self) {
        self.0.1.wait_for_someone();
    }

    /// Makes every later sync panic.
    pub fn panic_on_sync(&self) {
        self.0.2.store(true, Ordering::SeqCst);
    }

    pub fn fail_next(&self) {
        let mut disk = self.disk();
        disk.fail_at = Some(disk.operations);
    }

    /// Fails the sync after the next append.
    pub fn fail_next_sync(&self) {
        let mut disk = self.disk();
        disk.fail_at = Some(disk.operations + 1);
    }
}

fn failure() -> io::Error {
    io::Error::other("injected")
}

impl Files for Memory {
    fn read(&mut self, name: &'static str) -> io::Result<Option<Vec<u8>>> {
        Ok(self.disk().inode(name).ok().map(|inode| inode.live.clone()))
    }

    fn create(&mut self, name: &'static str, parts: &[&[u8]]) -> io::Result<()> {
        let bytes = parts.concat();
        let mut disk = self.disk();
        let fails = disk.fails();
        let written = if fails { bytes.len() / 2 } else { bytes.len() };
        disk.inodes.push(Inode {
            live: bytes[..written].to_vec(),
            ..Inode::default()
        });
        let index = disk.inodes.len() - 1;
        disk.names.insert(name, index);
        if fails { Err(failure()) } else { Ok(()) }
    }

    fn append(&mut self, name: &'static str, bytes: &[u8]) -> io::Result<()> {
        let mut disk = self.disk();
        let fails = disk.fails();
        let written = if fails { bytes.len() / 2 } else { bytes.len() };
        disk.inode(name)?.live.extend_from_slice(&bytes[..written]);
        if fails { Err(failure()) } else { Ok(()) }
    }

    fn write_at(&mut self, name: &'static str, at: u64, bytes: &[u8]) -> io::Result<()> {
        let mut disk = self.disk();
        let fails = disk.fails();
        let written = if fails { bytes.len() / 2 } else { bytes.len() };
        let live = &mut disk.inode(name)?.live;
        live[at as usize..][..written].copy_from_slice(&bytes[..written]);
        if fails { Err(failure()) } else { Ok(()) }
    }

    fn sync(&mut self, name: &'static str) -> io::Result<()> {
        self.0.1.wait();
        assert!(!self.0.2.load(Ordering::SeqCst), "injected panic");
        let mut disk = self.disk();
        let fails = disk.fails();
        let inode = disk.inode(name)?;
        inode.poisoned |= fails;
        if fails {
            return Err(failure());
        }
        if !inode.poisoned {
            inode.durable = inode.live.clone();
        }
        Ok(())
    }

    fn rename(&mut self, from: &'static str, to: &'static str) -> io::Result<()> {
        let mut disk = self.disk();
        if disk.fails() {
            return Err(failure());
        }
        let index = disk.names.remove(from);
        let index = index.ok_or(io::Error::from(io::ErrorKind::NotFound))?;
        disk.names.insert(to, index);
        Ok(())
    }

    fn sync_dir(&mut self) -> io::Result<()> {
        let mut disk = self.disk();
        if disk.fails() {
            return Err(failure());
        }
        disk.durable_names = disk.names.clone();
        Ok(())
    }
}

type MemoryEngine = Engine<SingleVoter, Memory>;

/// The payload of each slot after the first, chosen so that every slot
/// changes the state.
fn payloads() -> Vec<Vec<u8>> {
    let mut rig = Rig::cold(bootstrap(1, 2), Vec::new());
    let mut payloads = Vec::new();
    for index in 0..11 {
        let (from, command) = if index % 5 == 0 {
            (None, rig.boot_command(1))
        } else {
            let base_seq = rig.view().tick_seq;
            let tick = Command::Tick {
                base_seq,
                delta_ms: 7,
            };
            (Some(rig.incarnation(1)), tick)
        };
        rig.apply(from, command.clone()).expect("applies");
        let proposal = Proposal {
            version: 1,
            id: ID,
            from,
            commands: vec![command],
        };
        payloads.push(proposal.to_bytes());
    }
    payloads
}

/// The snapshot after each slot of an undisturbed run.
fn snapshots(payloads: &[Vec<u8>]) -> Vec<Vec<u8>> {
    let mut registry = Registry::with_nodes(bootstrap(1, 2), Vec::new()).expect("valid");
    let mut snapshots = vec![registry.snapshot()];
    for payload in payloads {
        let slot = registry.next_slot();
        let proposal = decode_proposal(slot, payload).expect("canonical");
        registry.apply(slot, &proposal).expect("next slot");
        snapshots.push(registry.snapshot());
    }
    snapshots
}

/// Submits what the registry has not applied yet, one payload per slot,
/// until something fails. Returns the last slot whose completion was
/// reported, if any was, and whether a request ended as unknown.
fn continue_run(engine: &mut MemoryEngine, payloads: &[Vec<u8>]) -> (Option<u64>, bool) {
    engine.compact_after(4);
    let mut completed = None;
    loop {
        let next = engine.registry().next_slot().0 as usize;
        let Some(payload) = payloads.get(next - 1) else {
            return (completed, false);
        };
        let mut events = Vec::new();
        let request = Request::Submit {
            id: RequestId(next as u64),
            payload: payload.clone(),
        };
        engine.request(request, &mut events);
        let result = engine.run(&mut events);
        for event in &events {
            if let RegistryEvent::Completed { slot, .. } = event {
                completed = Some(slot.0);
            }
        }
        if result.is_err() {
            assert_eq!(result, Err(HaltReason::Storage));
            let unknown = events
                .iter()
                .any(|event| matches!(event, RegistryEvent::Unknown { .. }));
            return (completed, unknown);
        }
    }
}

/// Every distinct disk that can be found after the registry on `disk`
/// stopped.
fn aftermaths(disk: &Disk) -> Vec<(String, Disk)> {
    let mut all = vec![("process restart".to_owned(), disk.after_restart())];
    for unsynced in [
        Unsynced::Lost,
        Unsynced::Half,
        Unsynced::Zeroed,
        Unsynced::Kept,
    ] {
        for names in [false, true] {
            let disk = disk.after_power_cut(unsynced, names);
            if all.iter().all(|(_, other)| *other != disk) {
                all.push((format!("{unsynced:?}, names {names}"), disk));
            }
        }
    }
    all
}

/// Opens `disk` and requires it to hold an undisturbed prefix that covers
/// every slot up to `acknowledged`, and at most one more.
fn reopen(disk: Disk, acknowledged: u64, snapshots: &[Vec<u8>], context: &str) -> (Memory, u64) {
    let memory = Memory::new(disk);
    let engine = Engine::open(memory.clone()).unwrap_or_else(|e| panic!("{context}: {e}"));
    let applied = engine.registry().applied().expect("bootstrapped").0;
    assert!(
        (acknowledged..=acknowledged + 1).contains(&applied),
        "{context}: applied {applied}, acknowledged {acknowledged}"
    );
    assert!(
        engine.registry().snapshot() == snapshots[applied as usize],
        "{context}: another state at slot {applied}"
    );
    (memory, applied)
}

#[test]
fn no_failed_operation_loses_an_acknowledged_slot() {
    let payloads = payloads();
    let snapshots = snapshots(&payloads);
    let last = payloads.len() as u64;

    let memory = Memory::default();
    let mut engine = Engine::create(memory.clone(), bootstrap(1, 2)).expect("created");
    assert_eq!(continue_run(&mut engine, &payloads), (Some(last), false));
    let operations = memory.disk().operations;
    // Create, eleven slots, and two compactions.
    assert_eq!(operations, 20 + 11 * 4 + 2 * 12);

    // Each operation is a run of its own, so spread them over threads.
    let next = AtomicUsize::new(0);
    let unknown_fates: u32 = std::thread::scope(|scope| {
        let work = || {
            let fail_at =
                || Some(next.fetch_add(1, Ordering::Relaxed)).filter(|at| *at < operations);
            std::iter::from_fn(fail_at)
                .map(|at| u32::from(fail_one(at, &payloads, &snapshots)))
                .sum::<u32>()
        };
        let workers: Vec<_> = (0..6).map(|_| scope.spawn(work)).collect();
        let joined = workers.into_iter().map(|worker| worker.join());
        joined.map(|fates| fates.expect("no worker failed")).sum()
    });
    assert_eq!(
        unknown_fates,
        11 * 4,
        "whatever fails before the boundary is synced"
    );
}

/// Fails one operation of the run and checks every way to come back from
/// it. Returns whether a request ended with an unknown fate.
fn fail_one(fail_at: usize, payloads: &[Vec<u8>], snapshots: &[Vec<u8>]) -> bool {
    let memory = Memory::default();
    memory.disk().fail_at = Some(fail_at);
    let created = Engine::create(memory.clone(), bootstrap(1, 2));
    let Ok(mut engine) = created else {
        // A crash in the middle of creation leaves all or nothing.
        for (what, disk) in aftermaths(&memory.disk()) {
            match Engine::open(Memory::new(disk)) {
                Ok(engine) => assert!(engine.registry().snapshot() == snapshots[0]),
                Err(OpenError::Missing) => {}
                Err(error) => panic!("creation, operation {fail_at}, {what}: {error}"),
            }
        }
        return false;
    };
    let (completed, unknown) = continue_run(&mut engine, payloads);
    let acknowledged = completed.unwrap_or(0);
    for (what, disk) in aftermaths(&memory.disk()) {
        let context = format!("operation {fail_at}, {what}");
        let (memory, applied) = reopen(disk.clone(), acknowledged, snapshots, &context);

        // What an open registry shows may already have been acted on.
        // It has to survive a power cut that comes right after.
        for (then, disk) in aftermaths(&memory.disk()) {
            let context = format!("{context}, then {then}");
            assert_eq!(reopen(disk, applied, snapshots, &context).1, applied);
        }
        // The rest of the run ends where the undisturbed one did.
        let mut engine = Engine::open(memory).expect("still opens");
        continue_run(&mut engine, payloads);
        assert!(engine.registry().snapshot() == snapshots[payloads.len()]);

        // Opening writes too, and may fail at any point itself.
        for fail_at in 0..12 {
            let memory = Memory::new(disk.clone());
            memory.disk().fail_at = Some(fail_at);
            assert!(matches!(
                Engine::open(memory.clone()),
                Err(OpenError::Io(_))
            ));
            for (then, disk) in aftermaths(&memory.disk()) {
                let context = format!("{context}, open failed at {fail_at}, {then}");
                reopen(disk, acknowledged, snapshots, &context);
            }
        }
    }
    unknown
}

/// A disk with a snapshot and a log of three acknowledged records, and the
/// snapshots of the slots they reach.
fn three_records() -> (Disk, Vec<Vec<u8>>) {
    let payloads = payloads();
    let snapshots = snapshots(&payloads);
    let memory = Memory::default();
    let mut engine = Engine::create(memory.clone(), bootstrap(1, 2)).expect("created");
    // The log is replaced after slots 4 and 8.
    assert_eq!(continue_run(&mut engine, &payloads), (Some(11), false));
    let disk = memory.disk().after_power_cut(Unsynced::Lost, false);
    (disk, snapshots[8..].to_vec())
}

/// The same, but the boundary never moved behind the last record, so that
/// one was not acknowledged.
fn three_records_two_acknowledged() -> (Disk, Vec<Vec<u8>>) {
    let payloads = payloads();
    let disk = stopped_in_the_last_slot(&payloads, 2);
    let disk = disk.after_power_cut(Unsynced::Lost, true);
    (disk, snapshots(&payloads)[8..].to_vec())
}

/// The disk after one of the four operations of the last append failed.
fn stopped_in_the_last_slot(payloads: &[Vec<u8>], operation: usize) -> Disk {
    let memory = Memory::default();
    let mut engine = Engine::create(memory.clone(), bootstrap(1, 2)).expect("created");
    continue_run(&mut engine, &payloads[..payloads.len() - 1]);
    {
        let mut disk = memory.disk();
        disk.fail_at = Some(disk.operations + operation);
    }
    assert_eq!(continue_run(&mut engine, payloads), (None, true));
    memory.disk().clone()
}

/// The parts that a registry directory is made of. Each is a file, or one
/// of the two blocks of the boundary.
#[derive(Default)]
struct Parts(Vec<Vec<u8>>);

/// The log, the snapshot and both blocks, as indexes into the parts.
type Image = [usize; 4];

impl Parts {
    fn index(&mut self, part: &[u8]) -> usize {
        let known = self.0.iter().position(|known| known == part);
        known.unwrap_or_else(|| {
            self.0.push(part.to_vec());
            self.0.len() - 1
        })
    }

    /// Whatever an interrupted write left counts as the same: a block that
    /// does not verify, or bytes after the last whole record.
    fn image(&mut self, disk: &Disk) -> Image {
        let torn = [0; 4_096];
        let (first, second) = disk.file("boundary").split_at(4_096);
        let [first, second] = [first, second].map(|block| match checksum(block, 0) {
            Some(_) => block,
            None => &torn,
        });
        let log = disk.file("log");
        let log = &log[..whole_frames(log)];
        [log, disk.file("snapshot"), first, second].map(|part| self.index(part))
    }

    fn disk(&self, image: Image) -> Disk {
        let [log, snapshot, first, second] = image.map(|index| self.0[index].as_slice());
        let contents = [log.to_vec(), snapshot.to_vec(), [first, second].concat()];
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
    let mut header = Reader::new(&log[12..]);
    u32::decode(&mut header).expect("format");
    u64::decode(&mut header).expect("log");
    Option::<Slot>::decode(&mut header).expect("slot");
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
        for fail_at in 0..=12 {
            let memory = Memory::new(disk.clone());
            memory.disk().fail_at = Some(fail_at);
            assert_eq!(Engine::open(memory.clone()).is_ok(), fail_at == 12);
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

/// Every way to take each file from one of two images, and each block of
/// the boundary from either block of one.
fn mixtures(a: Image, b: Image) -> impl Iterator<Item = Image> {
    let blocks = [a[2], a[3], b[2], b[3]];
    (0..64).map(move |choice| {
        [
            [a[0], b[0]][choice & 1],
            [a[1], b[1]][choice >> 1 & 1],
            blocks[choice >> 2 & 3],
            blocks[choice >> 4],
        ]
    })
}

/// Where each frame of `log` ends.
fn frame_ends(log: &[u8]) -> Vec<usize> {
    let mut ends = Vec::new();
    let mut at = 0;
    while at + 4 <= log.len() {
        let len = u32::from_le_bytes(log[at..at + 4].try_into().expect("four bytes"));
        at += 12 + len as usize;
        ends.push(at);
    }
    ends
}

fn refused(disk: Disk, what: &str) {
    let memory = Memory::new(disk);
    let opened = Engine::open(memory.clone());
    assert!(matches!(opened, Err(OpenError::Corrupt(_))), "{what}");
    assert_eq!(memory.disk().operations, 0, "{what}: something was written");
}

fn opens(disk: Disk, snapshot: &[u8], what: &str) {
    let engine = Engine::open(Memory::new(disk)).unwrap_or_else(|e| panic!("{what}: {e}"));
    assert!(engine.registry().snapshot() == snapshot, "{what}");
}

#[test]
fn damage_to_any_acknowledged_record_is_refused() {
    let (disk, snapshots) = three_records();
    opens(disk.after_restart(), &snapshots[3], "undamaged");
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
        refused(disk.with_file("log", &frames.concat()), what);
    }
    let mut longer = log;
    longer.push(0);
    opens(
        disk.with_file("log", &longer),
        &snapshots[3],
        "a torn append",
    );
    longer.resize(longer.len() + (1 << 20) + 12, 0);
    refused(disk.with_file("log", &longer), "more than one append");
}

#[test]
fn an_interrupted_append_is_discarded() {
    let (disk, snapshots) = three_records_two_acknowledged();
    let log = disk.file("log").to_vec();
    let ends = frame_ends(&log);
    opens(
        disk.after_restart(),
        &snapshots[3],
        "whole, though not acknowledged",
    );
    for index in 0..log.len() {
        let cut = disk.with_file("log", &log[..index]);
        let mut damaged = log.clone();
        damaged[index] ^= 0x10;
        let damaged = disk.with_file("log", &damaged);
        if index < ends[2] {
            refused(cut, "a cut");
            refused(damaged, "a flipped bit");
        } else {
            opens(cut, &snapshots[2], "a cut");
            opens(damaged, &snapshots[2], "a flipped bit");
        }
    }
}

#[test]
fn damage_to_the_boundary_never_hides_a_lost_record() {
    let (disk, snapshots) = three_records();
    let log = disk.file("log").to_vec();
    let last = frame_ends(&log)[2];
    let boundary = disk.file("boundary").to_vec();
    assert_eq!(boundary.len(), 2 * 4_096);
    // What follows a mark in its block means nothing.
    let marks = (0..44).chain(4_096..4_140);
    let mut refusals = 0;
    for index in marks {
        let mut damaged = boundary.clone();
        damaged[index] ^= 0x04;
        for damaged in [&damaged, &boundary[..index]] {
            let disk = disk.with_file("boundary", damaged);
            match Engine::open(Memory::new(disk.clone())) {
                Ok(engine) => assert!(engine.registry().snapshot() == snapshots[3]),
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
fn a_mark_counts_only_in_its_own_block() {
    let (disk, snapshots) = three_records();
    let log = disk.file("log").to_vec();
    let last = frame_ends(&log)[2];
    let mut damaged = log.clone();
    damaged[last + 20] ^= 1;
    let (first, second) = disk.file("boundary").split_at(4_096);
    for blocks in [[first, first], [second, second], [second, first]] {
        let disk = disk.with_file("boundary", &blocks.concat());
        refused(disk.with_file("log", &log[..last]), "a missing record");
        refused(disk.with_file("log", &log[..last + 5]), "a cut record");
        refused(disk.with_file("log", &damaged), "a damaged record");
        if let Ok(engine) = Engine::open(Memory::new(disk)) {
            assert!(engine.registry().snapshot() == snapshots[3]);
        }
    }
}

#[test]
fn an_older_boundary_never_hides_whole_records() {
    let payloads = payloads();
    let (disk, snapshots) = three_records();
    // The log was replaced after slot 8, and slot 11 is the last.
    for slots in 8..11 {
        let memory = Memory::default();
        let mut engine = Engine::create(memory.clone(), bootstrap(1, 2)).expect("created");
        continue_run(&mut engine, &payloads[..slots]);
        let older = memory.disk().file("boundary").to_vec();
        let disk = disk.with_file("boundary", &older);
        if slots == 10 {
            opens(disk, &snapshots[3], "one record behind");
        } else {
            refused(disk, "several records behind");
        }
    }
}

#[test]
fn files_of_two_moments_open_only_as_a_crash_can_leave_them() {
    let payloads = payloads();
    let mut parts = Parts::default();
    // What the directory holds around every operation after creation.
    let mut moments = BTreeSet::new();
    // That, and all that a crash can make of it.
    let mut disks = BTreeSet::new();
    for fail_at in 20..=20 + 11 * 4 + 2 * 12 {
        let memory = Memory::default();
        memory.disk().fail_at = Some(fail_at);
        let mut engine = Engine::create(memory.clone(), bootstrap(1, 2)).expect("created");
        continue_run(&mut engine, &payloads);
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
    let ours = payloads();
    let mut theirs = ours.clone();
    let last = theirs.last_mut().expect("payloads");
    let mut proposal = decode_proposal(Slot(11), last).expect("canonical");
    let Command::Boot { nonce, .. } = &mut proposal.commands[0] else {
        panic!("the last slot is a boot");
    };
    *nonce = [0xee; 16];
    *last = proposal.to_bytes();

    let mut parts = Parts::default();
    let histories = [(ours, 1), (theirs, 2)].map(|(payloads, base_seq)| {
        // The record was synced, or a power cut can still take it.
        let synced = stopped_in_the_last_slot(&payloads, 2);
        let synced = synced.after_power_cut(Unsynced::Lost, true);
        let written = stopped_in_the_last_slot(&payloads, 1).after_restart();
        let once = left_by_opening(&BTreeSet::from([synced, written]));
        let twice = left_by_opening(&once);
        // A rejected command takes a slot as well.
        let command = Command::Tick {
            base_seq,
            delta_ms: 1,
        };
        let after = Proposal {
            version: 1,
            id: ID,
            from: None,
            commands: vec![command],
        };
        let mut longer = payloads.clone();
        longer.push(after.to_bytes());
        let continued = once.iter().map(|disk| {
            let memory = Memory::new(disk.clone());
            let mut engine = Engine::open(memory.clone()).expect("opens");
            assert_eq!(continue_run(&mut engine, &longer), (Some(12), false));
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
    let (disk, _) = three_records();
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

    // An older snapshot of the same registry verifies by itself, and so
    // does one through the same slot of another registry.
    let stopped_at = |bootstrap, slots: usize| {
        let memory = Memory::default();
        let mut engine = Engine::create(memory.clone(), bootstrap).expect("created");
        continue_run(&mut engine, &payloads()[..slots]);
        memory.disk().clone()
    };
    let older = stopped_at(bootstrap(1, 2), 4);
    let mut other = bootstrap(1, 2);
    other.max_payload += 1;
    let other = stopped_at(other, 11);
    let log = disk.file("log").to_vec();
    let empty = &log[..frame_ends(&log)[0]];
    for (what, from) in [("an older registry", older), ("another registry", other)] {
        let mixed = disk.with_file("snapshot", from.file("snapshot"));
        refused(mixed.clone(), what);
        refused(mixed.with_file("log", empty), what);
        refused(disk.with_file("boundary", from.file("boundary")), what);
        refused(disk.with_file("log", from.file("log")), what);
        // Opening it once more gives its snapshot the number that would
        // come next here.
        let memory = Memory::new(from);
        Engine::open(memory.clone()).expect("undamaged");
        let next = memory.disk().file("snapshot").to_vec();
        refused(disk.with_file("snapshot", &next), what);
    }

    // The first log is whole, but its successor was already announced.
    let memory = Memory::default();
    memory.disk().fail_at = Some(16);
    assert!(Engine::create(memory.clone(), bootstrap(1, 2)).is_err());
    let created = memory.disk().after_restart();
    let mut without = created.clone();
    without.names.remove("snapshot");
    refused(without, "no first snapshot");
    Engine::open(Memory::new(created)).expect("only interrupted");

    // The new boundary is in place, so the new snapshot has to be.
    let memory = Memory::new(disk.after_restart());
    memory.disk().fail_at = Some(8);
    assert!(matches!(
        Engine::open(memory.clone()),
        Err(OpenError::Io(_))
    ));
    let halfway = memory.disk().after_restart();
    assert_ne!(halfway.file("boundary"), disk.file("boundary"));
    assert_eq!(halfway.file("log"), disk.file("log"));
    refused(
        halfway.with_file("snapshot", &snapshot),
        "the snapshot before",
    );
    Engine::open(Memory::new(halfway)).expect("only interrupted");
}

#[test]
fn slots_have_to_follow_each_other_whatever_the_state_covers() {
    let record = |slot: u64| {
        let mut record = slot.to_bytes();
        vec![Vec::<u8>::new()].encode(&mut record);
        record
    };
    let restore = |after, next, slots: &[u64]| {
        let records: Vec<_> = slots.iter().copied().map(record).collect();
        let mut voter = SingleVoter::restore(after, Slot(next), &records)?;
        let actions = std::iter::from_fn(|| voter.poll());
        Some(
            actions
                .filter(|a| matches!(a, Action::Commit { .. }))
                .count(),
        )
    };
    let after = Some(Slot(8));
    assert_eq!(restore(after, 9, &[9, 10, 11]), Some(3));
    assert_eq!(
        restore(after, 12, &[9, 10, 11]),
        Some(0),
        "a newer snapshot"
    );
    assert_eq!(restore(None, 0, &[0, 1]), Some(2));
    for slots in [&[9, 10, 10][..], &[9, 11], &[10], &[8, 9], &[9, 10, 9]] {
        assert_eq!(restore(after, 9, slots), None, "{slots:?}");
        assert_eq!(restore(after, 12, slots), None, "{slots:?}");
    }
    assert_eq!(restore(after, 8, &[9]), None, "an older snapshot");
}

#[test]
fn nothing_is_written_once_the_slots_are_used_up() {
    let mut voter = SingleVoter::new(Slot(u64::MAX));
    let id = RequestId(1);
    voter.propose(id, vec![1]).expect("queued");
    let dropped = Action::Dropped {
        id,
        may_commit: false,
    };
    assert_eq!(voter.poll(), Some(dropped));
    assert_eq!(voter.poll(), None);
}

#[test]
fn a_registry_is_created_once_and_only_from_a_valid_bootstrap() {
    let memory = Memory::default();
    assert!(matches!(
        Engine::open(memory.clone()),
        Err(OpenError::Missing)
    ));
    assert!(matches!(
        Engine::create(memory.clone(), bootstrap(2, 1)),
        Err(OpenError::Rejected(
            autobus_core::registry::Rejected::Invalid
        ))
    ));
    let mut newer = bootstrap(1, 1);
    newer.cluster_version = 2;
    assert!(matches!(
        Engine::create(memory.clone(), newer),
        Err(OpenError::Unsupported { needed: 2 })
    ));
    assert_eq!(memory.disk().operations, 0, "nothing was written");
    Engine::create(memory.clone(), bootstrap(1, 1)).expect("created");
    assert!(matches!(
        Engine::create(memory, bootstrap(1, 1)),
        Err(OpenError::Exists)
    ));
}

#[test]
fn a_newer_entry_is_named_when_the_log_is_read() {
    let memory = Memory::default();
    let mut engine = Engine::create(memory.clone(), bootstrap(1, 1)).expect("created");
    let newer = Proposal {
        version: 3,
        id: ID,
        from: None,
        commands: Vec::new(),
    };
    let mut events = Vec::new();
    for (id, payload) in [(1, newer.to_bytes()), (2, newer.to_bytes())] {
        let id = RequestId(id);
        engine.request(Request::Submit { id, payload }, &mut events);
    }
    let started = autobus_core::time::MonoTime::ZERO;
    let id = RequestId(3);
    engine.request(Request::Barrier { id, started }, &mut events);
    // The barrier covers what was decided before, and the entries are
    // decided although this binary cannot apply them.
    let halt = HaltReason::UnsupportedVersion { needed: 3 };
    assert_eq!(engine.run(&mut events), Err(halt));
    let described: Vec<String> = events.iter().map(|event| format!("{event:?}")).collect();
    assert_eq!(
        described,
        [
            "Barrier { request: RequestId(3), started: MonoTime(0), slot: Slot(0) }",
            "Unknown { request: RequestId(1) }",
            "Unknown { request: RequestId(2) }",
        ]
    );
    assert!(matches!(
        Engine::open(memory),
        Err(OpenError::Unsupported { needed: 3 })
    ));
}
