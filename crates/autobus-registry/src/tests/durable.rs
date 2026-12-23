//! The log under damage, failed operations and power cuts.

use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use autobus_core::codec::Encode;
use autobus_core::registry::{HaltReason, RegistryEvent, RequestId};

use super::*;
use crate::OpenError;
use crate::consensus::SingleVoter;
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

#[derive(Clone, Debug, Default)]
struct Inode {
    live: Vec<u8>,
    durable: Vec<u8>,
    /// A sync failed. Later ones claim success without writing the pages
    /// that failed, as Linux does.
    poisoned: bool,
}

#[derive(Clone, Debug, Default)]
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
        let inodes = self.inodes.iter().map(|inode| {
            let mut content = inode.durable.clone();
            if inode.live.starts_with(&content) {
                let rest = &inode.live[content.len()..];
                match unsynced {
                    Unsynced::Lost => {}
                    Unsynced::Half => content.extend_from_slice(&rest[..rest.len() / 2]),
                    Unsynced::Zeroed => content.extend(rest.iter().map(|_| 0)),
                    Unsynced::Kept => content.extend_from_slice(rest),
                }
            }
            Inode {
                live: content.clone(),
                durable: content,
                poisoned: false,
            }
        });
        let names = if names_survive {
            self.names.clone()
        } else {
            self.durable_names.clone()
        };
        Self {
            inodes: inodes.collect(),
            durable_names: names.clone(),
            names,
            operations: 0,
            fail_at: None,
        }
    }

    fn after_restart(&self) -> Self {
        Self {
            operations: 0,
            fail_at: None,
            ..self.clone()
        }
    }

    fn file(&self, name: &str) -> &[u8] {
        &self.inodes[self.names[name]].live
    }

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
pub(super) struct Memory(Arc<(Mutex<Disk>, Mutex<bool>, Condvar)>);

impl Memory {
    fn new(disk: Disk) -> Self {
        let memory = Self::default();
        *memory.disk() = disk;
        memory
    }

    fn disk(&self) -> MutexGuard<'_, Disk> {
        self.0.0.lock().expect("disk")
    }

    pub fn pause(&self, paused: bool) {
        *self.0.1.lock().expect("gate") = paused;
        self.0.2.notify_all();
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

    fn create(&mut self, name: &'static str, bytes: &[u8]) -> io::Result<()> {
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

    fn sync(&mut self, name: &'static str) -> io::Result<()> {
        let mut paused = self.0.1.lock().expect("gate");
        while *paused {
            paused = self.0.2.wait(paused).expect("gate");
        }
        drop(paused);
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
            assert!(matches!(
                events.last(),
                Some(RegistryEvent::Halted(HaltReason::Storage))
            ));
            let unknown = events
                .iter()
                .any(|event| matches!(event, RegistryEvent::Unknown { .. }));
            return (completed, unknown);
        }
    }
}

/// Every disk that can be found after the registry on `disk` stopped.
fn aftermaths(disk: &Disk) -> Vec<(String, Disk)> {
    let mut all = vec![("process restart".to_owned(), disk.after_restart())];
    for unsynced in [
        Unsynced::Lost,
        Unsynced::Half,
        Unsynced::Zeroed,
        Unsynced::Kept,
    ] {
        for names in [false, true] {
            all.push((
                format!("{unsynced:?}, names {names}"),
                disk.after_power_cut(unsynced, names),
            ));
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
    // Create, eleven appends, and two compactions.
    assert_eq!(operations, 4 + 11 * 2 + 2 * 8);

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
    assert_eq!(unknown_fates, 11 * 2, "every append and its sync");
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
        for fail_at in 0..8 {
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

/// A disk with a snapshot and a log of three records, and the snapshots of
/// the slots they reach.
fn three_records() -> (Disk, Vec<Vec<u8>>) {
    let payloads = payloads();
    let snapshots = snapshots(&payloads);
    let memory = Memory::default();
    let mut engine = Engine::create(memory.clone(), bootstrap(1, 2)).expect("created");
    // Slot 0 is written with the log itself, so the log is replaced after
    // slots 4 and 8.
    continue_run(&mut engine, &payloads);
    let disk = memory.disk().clone();
    (disk, snapshots[8..].to_vec())
}

fn frame_ends(log: &[u8]) -> Vec<usize> {
    let mut ends = Vec::new();
    let mut at = 0;
    while at < log.len() {
        let len = u32::from_le_bytes(log[at..at + 4].try_into().expect("four bytes"));
        at += 12 + len as usize;
        ends.push(at);
    }
    ends
}

#[test]
fn a_log_cut_at_any_byte_opens_at_the_last_whole_record() {
    let (disk, snapshots) = three_records();
    let log = disk.file("log").to_vec();
    let ends = frame_ends(&log);
    assert_eq!(ends.len(), 4, "a header and three records");
    for cut in 0..log.len() {
        let opened = Engine::open(Memory::new(disk.with_file("log", &log[..cut])));
        if cut < ends[0] {
            assert!(matches!(opened, Err(OpenError::Corrupt(_))), "cut at {cut}");
            continue;
        }
        let records = ends.iter().filter(|end| **end <= cut).count() - 1;
        let engine = opened.unwrap_or_else(|e| panic!("cut at {cut}: {e}"));
        assert!(engine.registry().snapshot() == snapshots[records]);
    }
}

#[test]
fn only_damage_to_the_last_record_is_taken_for_an_interrupted_write() {
    let (disk, snapshots) = three_records();
    let log = disk.file("log").to_vec();
    let ends = frame_ends(&log);
    for index in 0..log.len() {
        for flip in [0x01, 0x80, 0xff] {
            let mut damaged = log.clone();
            damaged[index] ^= flip;
            let opened = Engine::open(Memory::new(disk.with_file("log", &damaged)));
            if index < ends[2] {
                assert!(
                    matches!(opened, Err(OpenError::Corrupt(_))),
                    "byte {index} of a synced record"
                );
            } else {
                let engine = opened.unwrap_or_else(|e| panic!("byte {index}: {e}"));
                assert!(engine.registry().snapshot() == snapshots[2]);
            }
        }
    }
    // More than one interrupted append could have written.
    let mut long = log;
    long.resize(long.len() + (1 << 20) + 13, 0);
    assert!(matches!(
        Engine::open(Memory::new(disk.with_file("log", &long))),
        Err(OpenError::Corrupt(_))
    ));
}

#[test]
fn a_damaged_or_mismatched_snapshot_is_refused() {
    let (disk, _) = three_records();
    let snapshot = disk.file("snapshot").to_vec();
    let refused = |disk: Disk, what: &str| {
        let opened = Engine::open(Memory::new(disk));
        assert!(matches!(opened, Err(OpenError::Corrupt(_))), "{what}");
    };
    for index in 0..snapshot.len() {
        let mut damaged = snapshot.clone();
        damaged[index] ^= 1;
        refused(disk.with_file("snapshot", &damaged), "a flipped bit");
        refused(disk.with_file("snapshot", &snapshot[..index]), "a cut");
    }
    let mut without_log = disk.after_restart();
    without_log.names.remove("log");
    refused(without_log, "no log");
    let mut without_snapshot = disk.after_restart();
    without_snapshot.names.remove("snapshot");
    refused(without_snapshot, "no snapshot");

    // Every frame verifies, but a whole record is gone.
    let log = disk.file("log").to_vec();
    let ends = frame_ends(&log);
    for gone in [ends[0]..ends[1], ends[1]..ends[2]] {
        let mut gap = log.clone();
        gap.drain(gone);
        refused(disk.with_file("log", &gap), "a missing record");
    }

    // An older snapshot of the same registry verifies by itself. The log
    // that follows it knows better, even while it is empty.
    let payloads = payloads();
    let memory = Memory::default();
    let mut engine = Engine::create(memory.clone(), bootstrap(1, 2)).expect("created");
    continue_run(&mut engine, &payloads[..4]);
    let older = memory.disk().file("snapshot").to_vec();
    refused(disk.with_file("snapshot", &older), "an old snapshot");
    let rolled_back = disk
        .with_file("log", &log[..ends[0]])
        .with_file("snapshot", &older);
    refused(rolled_back, "an old snapshot and an empty log");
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
    assert!(engine.run(&mut events).is_err());
    let described: Vec<String> = events.iter().map(|event| format!("{event:?}")).collect();
    assert_eq!(
        described,
        [
            "Barrier { request: RequestId(3), started: MonoTime(0), slot: Slot(0) }",
            "Unknown { request: RequestId(1) }",
            "Unknown { request: RequestId(2) }",
            "Halted(UnsupportedVersion { needed: 3 })",
        ]
    );
    assert!(matches!(
        Engine::open(memory),
        Err(OpenError::Unsupported { needed: 3 })
    ));
}
