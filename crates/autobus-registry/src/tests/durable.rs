//! A whole registry that stops at any moment and starts again.

use std::collections::BTreeSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicUsize, Ordering};

use autobus_core::codec::Encode;
use autobus_core::registry::{HaltReason, RegistryEvent, RequestId};
use autobus_core::time::MonoTime;

use super::*;
use crate::OpenError;
use crate::engine::{Engine, Request, Seat};
use crate::testing::disk::{Disk, Memory, aftermaths};

/// The first replica of the cluster that [`bootstrap`] describes.
pub(super) fn seat(seed: u8) -> Seat {
    Seat {
        genesis: crate::genesis(GENERATION, ReplicaId(1)),
        replica: ReplicaId(1),
        seed: [seed; 32],
        outbox: Box::new(()),
    }
}

pub(super) fn create(memory: &Memory, bootstrap: Bootstrap) -> Result<Engine<Memory>, OpenError> {
    Engine::create(memory.clone(), seat(1), bootstrap)
}

fn open(memory: &Memory) -> Result<Engine<Memory>, OpenError> {
    Engine::open(memory.clone(), seat(2))
}

/// The proposal of each slot after the first, chosen so that every slot
/// changes the state.
fn proposals() -> Vec<Proposal> {
    let mut rig = Rig::cold(bootstrap(1, 2), Vec::new());
    let propose = |index| {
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
        Proposal {
            version: 1,
            id: ProposalId {
                process: [0x1d; 16],
                seq: index,
            },
            from,
            commands: vec![command],
        }
    };
    (0..11).map(propose).collect()
}

/// The snapshot after each slot of an undisturbed run.
fn snapshots(proposals: &[Proposal]) -> Vec<Vec<u8>> {
    let mut registry = Registry::with_nodes(bootstrap(1, 2), Vec::new()).expect("valid");
    let mut snapshots = vec![registry.snapshot()];
    for proposal in proposals {
        registry
            .apply(registry.next_slot(), proposal)
            .expect("next slot");
        snapshots.push(registry.snapshot());
    }
    snapshots
}

/// Submits what the registry has not applied yet, one proposal per slot,
/// until something fails. Returns the last slot whose completion was
/// reported, if any was, and whether a request ended as unknown.
fn continue_run(engine: &mut Engine<Memory>, proposals: &[Proposal]) -> (Option<u64>, bool) {
    engine.compact_after(4, 0);
    let mut completed = None;
    loop {
        let next = engine.registry().next_slot().0;
        let Some(proposal) = proposals.get(next as usize - 1) else {
            return (completed, false);
        };
        let mut events = Vec::new();
        engine.request(engine.now(), submit(next, proposal), &mut events);
        let result = engine.run(engine.now(), &mut events);
        for event in &events {
            if let RegistryEvent::Completed { slot, .. } = event {
                assert_eq!(slot.0, next);
                completed = Some(next);
            }
        }
        if result.is_err() {
            assert_eq!(result, Err(HaltReason::Storage));
            let unknown = events
                .iter()
                .any(|event| matches!(event, RegistryEvent::Unknown { .. }));
            assert_ne!(unknown, completed == Some(next), "answered once");
            return (completed, unknown);
        }
        assert_eq!(completed, Some(next), "decided without waiting");
    }
}

fn submit(request: u64, proposal: &Proposal) -> Request {
    Request::Submit {
        id: RequestId(request),
        proposal: proposal.id,
        payload: proposal.to_bytes().into(),
        boots: false,
    }
}

/// Opens `disk` and requires it to hold an undisturbed prefix that covers
/// every slot up to `acknowledged`, and at most one more.
fn reopen(disk: Disk, acknowledged: u64, snapshots: &[Vec<u8>], context: &str) -> (Memory, u64) {
    let memory = Memory::new(disk);
    let engine = open(&memory).unwrap_or_else(|e| panic!("{context}: {e}"));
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
    let proposals = proposals();
    let snapshots = snapshots(&proposals);
    let memory = Memory::default();
    let mut engine = create(&memory, bootstrap(1, 2)).expect("created");
    let created = memory.disk().operations;
    assert_eq!(continue_run(&mut engine, &proposals), (Some(11), false));
    let operations = memory.disk().operations;
    // The replica writes what it accepts and then what was decided, each
    // with one append. Twice the log is replaced instead of the second.
    assert_eq!((created, operations), (12, 12 + 20 * 4 + 2 * 12));

    // Each operation is a run of its own, so spread them over threads.
    let next = AtomicUsize::new(0);
    let seen = Mutex::new(BTreeSet::new());
    let unknown_fates: u32 = std::thread::scope(|scope| {
        let work = || {
            let fail_at =
                || Some(next.fetch_add(1, Ordering::Relaxed)).filter(|at| *at < operations);
            std::iter::from_fn(fail_at)
                .map(|at| u32::from(fail_one(at, &proposals, &snapshots, &seen)))
                .sum::<u32>()
        };
        let workers: Vec<_> = (0..6).map(|_| scope.spawn(work)).collect();
        let joined = workers.into_iter().map(|worker| worker.join());
        joined.map(|fates| fates.expect("no worker failed")).sum()
    });
    assert_eq!(
        unknown_fates,
        11 * 4,
        "whatever fails before the slot is accepted durably"
    );
}

/// Fails one operation of the run and checks every way to come back from
/// it. Returns whether a request ended with an unknown fate. What is on disk
/// decides everything that follows, so what was `seen` is done.
fn fail_one(
    fail_at: usize,
    proposals: &[Proposal],
    snapshots: &[Vec<u8>],
    seen: &Mutex<BTreeSet<(Disk, u64, bool)>>,
) -> bool {
    let is_new = |disk: &Disk, acknowledged, in_full| {
        let mut seen = seen.lock().expect("no worker failed");
        seen.insert((disk.clone(), acknowledged, in_full))
    };
    let memory = Memory::default();
    memory.disk().fail_at = Some(fail_at);
    let Ok(mut engine) = create(&memory, bootstrap(1, 2)) else {
        // A crash in the middle of creation leaves all or nothing.
        for (what, disk) in aftermaths(&memory.disk()) {
            match open(&Memory::new(disk)) {
                Ok(engine) => assert!(engine.registry().snapshot() == snapshots[0]),
                Err(OpenError::Missing) => {}
                Err(error) => panic!("creation, operation {fail_at}, {what}: {error}"),
            }
        }
        return false;
    };
    let (completed, unknown) = continue_run(&mut engine, proposals);
    let acknowledged = completed.unwrap_or(0);
    for (what, disk) in aftermaths(&memory.disk()) {
        if !is_new(&disk, acknowledged, true) {
            continue;
        }
        let context = format!("operation {fail_at}, {what}");
        let (memory, applied) = reopen(disk.clone(), acknowledged, snapshots, &context);

        // What an open registry shows may already have been acted on.
        // It has to survive a power cut that comes right after.
        for (then, disk) in aftermaths(&memory.disk()) {
            let context = format!("{context}, then {then}");
            assert_eq!(reopen(disk, applied, snapshots, &context).1, applied);
        }
        // The rest of the run ends where the undisturbed one did.
        let mut engine = open(&memory).expect("still opens");
        continue_run(&mut engine, proposals);
        assert!(engine.registry().snapshot() == snapshots[proposals.len()]);

        // Opening writes too, and may fail at any point itself.
        for fail_at in 0.. {
            let memory = Memory::new(disk.clone());
            memory.disk().fail_at = Some(fail_at);
            match open(&memory) {
                Ok(_) => break,
                Err(OpenError::Io(_)) => {}
                Err(error) => panic!("{context}, open failed at {fail_at}: {error}"),
            }
            for (then, disk) in aftermaths(&memory.disk()) {
                if is_new(&disk, acknowledged, false) {
                    let context = format!("{context}, open failed at {fail_at}, {then}");
                    reopen(disk, acknowledged, snapshots, &context);
                }
            }
        }
    }
    unknown
}

#[test]
fn a_registry_is_created_once_and_only_from_a_valid_bootstrap() {
    let memory = Memory::default();
    assert!(matches!(open(&memory), Err(OpenError::Missing)));
    let invalid = |created| matches!(created, Err(OpenError::Rejected(Rejected::Invalid)));
    assert!(invalid(create(&memory, bootstrap(2, 1))));
    // The group has to be the one that the cluster begins with.
    let mut seats = [seat(1), seat(1), seat(1)];
    seats[0].genesis.generation = GenerationId([0x12; 16]);
    seats[1].replica = ReplicaId(2);
    seats[2].genesis.voters.push(ReplicaId(2));
    for seat in seats {
        assert!(invalid(Engine::create(
            memory.clone(),
            seat,
            bootstrap(1, 1)
        )));
    }
    let mut newer = bootstrap(1, 1);
    newer.cluster_version = 2;
    assert!(matches!(
        create(&memory, newer),
        Err(OpenError::Unsupported { needed: 2 })
    ));
    assert_eq!(memory.disk().operations, 0, "nothing was written");
    create(&memory, bootstrap(1, 1)).expect("created");
    assert!(matches!(
        create(&memory, bootstrap(1, 1)),
        Err(OpenError::Exists)
    ));

    // A log is read only as the member that wrote it.
    let mut seats = [seat(2), seat(2), seat(2)];
    seats[0].genesis.generation = GenerationId([0x12; 16]);
    seats[1].replica = ReplicaId(2);
    seats[2].genesis.max_entry_bytes -= 1;
    let before = memory.disk().operations;
    for seat in seats {
        assert!(matches!(
            Engine::open(memory.clone(), seat),
            Err(OpenError::Corrupt(_))
        ));
    }
    assert_eq!(memory.disk().operations, before, "nothing was written");
}

#[test]
fn a_newer_entry_is_named_when_the_log_is_read() {
    let memory = Memory::default();
    let mut engine = create(&memory, bootstrap(1, 1)).expect("created");
    let mut events = Vec::new();
    for seq in [1, 2] {
        let newer = Proposal {
            version: 3,
            id: ProposalId { seq, ..ID },
            from: None,
            commands: Vec::new(),
        };
        engine.request(MonoTime::ZERO, submit(seq, &newer), &mut events);
    }
    // The entries are decided although this binary cannot apply them.
    let halt = HaltReason::UnsupportedVersion { needed: 3 };
    assert_eq!(engine.run(MonoTime::ZERO, &mut events), Err(halt));
    let described: Vec<String> = events.iter().map(|event| format!("{event:?}")).collect();
    assert_eq!(
        described,
        [
            "Unknown { request: RequestId(1) }",
            "Unknown { request: RequestId(2) }",
        ]
    );
    assert!(matches!(
        open(&memory),
        Err(OpenError::Unsupported { needed: 3 })
    ));
}

#[test]
fn a_snapshot_replaces_everything_it_covers() {
    let proposals = proposals();
    let memory = Memory::default();
    let mut engine = create(&memory, bootstrap(1, 2)).expect("created");
    continue_run(&mut engine, &proposals);
    let holds = |name: &str, proposal: &Proposal| {
        let id = proposal.id.to_bytes();
        memory.content(name).windows(id.len()).any(|at| at == id)
    };
    // The newest snapshot is of slot 8, and slot n holds the nth of them.
    let (covered, later) = proposals.split_at(8);
    let gone = |p| !holds("snapshot", p) && !holds("log", p);
    assert!(covered.iter().all(gone));
    assert!(
        later
            .iter()
            .all(|p| !holds("snapshot", p) && holds("log", p))
    );

    // Opening moves what the log holds behind the snapshot.
    drop(engine);
    open(&memory).expect("opens");
    assert!(covered.iter().all(gone));
    assert!(later.iter().all(|p| holds("snapshot", p)));
}
