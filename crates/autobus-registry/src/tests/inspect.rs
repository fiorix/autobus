//! A look into the directory of a registry that does not run.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use autobus_core::codec::Encode;
use autobus_core::hash::xxh64;
use autobus_core::id::NodeId;
use autobus_core::registry::{HaltReason, RegistryClient};
use bytes::Bytes;
use sha2::{Digest, Sha256};

use super::client::{Scratch, create_in, open_in};
use super::durable::{continue_run, create, proposals, seat, snapshots, submit};
use super::log::places_in_boundary;
use super::voters::lone_voter;
use super::*;
use crate::consensus::Checkpoint;
use crate::engine::{Engine, Pace, Seat};
use crate::files::{Content, Reads};
use crate::inspect::look;
use crate::log::{FORMAT, Log};
use crate::testing::disk::{Disk, Memory};
use crate::transfer::Snapshot;
use crate::{Inspection, OpenError, Place, Torn};

/// Opens the registry on `memory` after a look at it, which has to find what
/// this start does and to change nothing.
pub(crate) fn open_as_seen(memory: &Memory, seat: Seat) -> Result<Engine<Memory>, OpenError> {
    let before = memory.disk().clone();
    let seen = look(memory.clone(), &seat.genesis, seat.replica, BTreeSet::new());
    assert!(*memory.disk() == before, "the look changed something");
    let opened = Engine::open(memory.clone(), seat);
    if let Some(Torn { offset, bytes }) = seen.torn {
        let len = before.file("log").len() as u64;
        assert!(bytes > 0 && offset + bytes == len, "{:?}", seen.torn);
    }
    // Nobody can tell beforehand that a write is going to fail.
    if before.fail_at.is_none() {
        compare(&seen, &opened);
    }
    opened
}

fn compare(seen: &Inspection, opened: &Result<Engine<Memory>, OpenError>) {
    let engine = match (opened, &seen.refusal) {
        (Ok(engine), None) => engine,
        (Err(error), Some(refusal)) => {
            assert_eq!(refusal.error.to_string(), error.to_string());
            if matches!(error, OpenError::Missing) {
                assert!(seen.view.is_none(), "there is no registry yet");
            }
            return;
        }
        (opened, refusal) => panic!("{refusal:?}, and a start: {:?}", opened.as_ref().err()),
    };
    let found = engine.export();
    assert_eq!(applied(seen), Some(found.through));
    assert!(seen.checkpoint <= Some(found.through));
    assert_eq!(seen.node, engine.node());
    assert_eq!(seen.digests, engine.digests());
    let export = seen.export().expect("whatever opens can be exported");
    assert_eq!(export.state.through, found.through);
    assert!(export.bytes == found.to_bytes(), "another state");
}

fn applied(seen: &Inspection) -> Option<Slot> {
    seen.view.as_ref().map(|view| view.applied)
}

pub(super) fn look_at(disk: Disk) -> Inspection {
    let seat = seat(1);
    look(
        Memory::new(disk),
        &seat.genesis,
        seat.replica,
        BTreeSet::new(),
    )
}

/// A registry that stopped with a checkpoint of slot 4 and seven more slots
/// in the log, and the state after each slot.
pub(super) fn stopped() -> (Disk, Vec<Vec<u8>>) {
    let proposals = proposals();
    let memory = Memory::default();
    let mut engine = create(&memory, bootstrap(1, 2)).expect("created");
    continue_run(&mut engine, &proposals[..4]);
    // The checkpoint of slot 4 is written with the next start.
    drop(engine);
    let mut seat = seat(3);
    seat.pace = Pace::of_slots(100, 0);
    let mut engine = Engine::open(memory.clone(), seat).expect("opens");
    for (seq, proposal) in (5..).zip(&proposals[4..]) {
        engine.request(engine.now(), submit(seq, proposal), &mut Vec::new());
        engine.run(engine.now(), &mut Vec::new()).expect("goes on");
    }
    let disk = memory.disk().after_restart();
    (disk, snapshots(&proposals))
}

/// The state that was found, as a snapshot of it.
pub(super) fn state_in(seen: &Inspection, slot: Slot) -> Bytes {
    let export = seen.export().expect("can be exported");
    let snapshot = Snapshot::from_bytes(slot, &export.bytes);
    snapshot.expect("decodes").state
}

#[test]
fn a_look_tells_what_a_stopped_registry_holds() {
    let (disk, states) = stopped();
    let seen = look_at(disk);
    assert!(seen.refusal.is_none(), "{:?}", seen.refusal);
    assert_eq!(
        (seen.format, seen.schema),
        (Some(FORMAT), Some(FIRST_VERSION))
    );
    assert_eq!(seen.checkpoint, Some(Slot(4)));
    assert_eq!(seen.torn, None);
    assert_eq!(seen.node, Some(NodeId(1)));
    let view = seen.view.as_ref().expect("a state");
    assert_eq!(view.applied, Slot(11));
    assert_eq!(view.cluster.generations, [GENERATION]);
    assert_eq!(view.cluster.voters, [ReplicaId(1)]);

    let export = seen.export().expect("exported");
    assert_eq!(export.state.generation, GENERATION);
    assert_eq!(export.state.through, Slot(11));
    assert_eq!(export.state.schema, FIRST_VERSION);
    let sha256 = |bytes: &[u8]| <[u8; 32]>::from(Sha256::digest(bytes));
    assert_eq!(export.state.sha256, sha256(&states[11]));
    assert_eq!(export.sha256, sha256(&export.bytes));
}

#[test]
fn damage_anywhere_ends_the_look_and_not_the_answer() {
    let (disk, states) = stopped();
    let mut found = BTreeMap::<&str, BTreeSet<u64>>::new();
    for name in ["log", "snapshot", "boundary"] {
        let whole = disk.file(name).to_vec();
        let places: Vec<usize> = match name {
            "boundary" => places_in_boundary().collect(),
            _ => (0..whole.len()).collect(),
        };
        for index in places {
            let mut flipped = whole.clone();
            flipped[index] ^= 0x10;
            for (what, damaged) in [("flipped", &flipped[..]), ("cut", &whole[..index])] {
                let disk = disk.with_file(name, damaged);
                let opened = open_as_seen(&Memory::new(disk.clone()), seat(2));
                let Err(error) = opened else {
                    continue;
                };
                let context = format!("{name}, {what} at {index}: {error}");
                let seen = look_at(disk);
                let place = seen.refusal.as_ref().expect(&context).place;
                let place = place.expect(&context);
                assert_eq!(place.file, name, "{context}");
                assert!(place.offset <= index as u64, "{context}: {place:?}");
                let Some(slot) = applied(&seen) else {
                    assert_eq!(name, "snapshot", "{context}");
                    continue;
                };
                assert!(state_in(&seen, slot) == states[slot.0 as usize]);
                found.entry(name).or_default().insert(slot.0);
            }
        }
    }
    // Without the snapshot nobody knows what the log goes on from. The last
    // slot stays in the log if its record is what got lost.
    let all = |slots: &[u64]| slots.iter().copied().collect::<BTreeSet<_>>();
    let expected = [
        ("boundary", all(&[11])),
        ("log", all(&[4, 5, 6, 7, 8, 9, 10])),
    ];
    assert_eq!(found, BTreeMap::from(expected));
}

#[test]
fn a_file_that_is_gone_is_named() {
    let (disk, _) = stopped();
    let without = |names: &[&'static str]| {
        let mut disk = disk.clone();
        for name in names {
            disk.names.remove(name);
        }
        let _ = open_as_seen(&Memory::new(disk.clone()), seat(2));
        let seen = look_at(disk);
        let refusal = seen.refusal.as_ref().expect("a start fails");
        (applied(&seen), refusal.place.map(|place| place.file))
    };
    assert_eq!(without(&["log"]), (Some(Slot(4)), Some("log")));
    assert_eq!(without(&["snapshot"]), (None, Some("snapshot")));
    assert_eq!(without(&["boundary"]), (Some(Slot(11)), Some("boundary")));
    assert_eq!(without(&["log", "snapshot"]), (None, Some("log")));
    let all = ["log", "snapshot", "boundary"];
    assert_eq!(without(&all), (None, None), "there never was one");
    let nothing = look_at(Disk::default());
    assert!(matches!(nothing.export(), Err(OpenError::Missing)));
}

/// A disk that does not give back what follows a place in one file.
struct Failing {
    memory: Memory,
    at: Place,
}

impl Reads for Failing {
    fn read(&mut self, name: &'static str) -> Option<Content> {
        let mut content = self.memory.read(name)?;
        if name == self.at.file {
            content.bytes.truncate(self.at.offset as usize);
            content.error = Some(std::io::Error::other("unreadable"));
        }
        Some(content)
    }
}

#[test]
fn what_comes_before_an_unreadable_place_counts() {
    let (disk, states) = stopped();
    let mut found = BTreeSet::new();
    for file in ["log", "snapshot", "boundary"] {
        let len = disk.file(file).len();
        for offset in (0..=len).step_by(97).chain([len]) {
            let offset = offset as u64;
            let at = Place { file, offset };
            let memory = Memory::new(disk.clone());
            let seat = seat(1);
            let seen = look(
                Failing { memory, at },
                &seat.genesis,
                seat.replica,
                BTreeSet::new(),
            );
            let refusal = seen.refusal.as_ref().expect("a start fails");
            assert!(matches!(refusal.error, OpenError::Io(_)), "{at:?}");
            assert_eq!(refusal.place, Some(at));
            if let Some(slot) = applied(&seen) {
                assert!(state_in(&seen, slot) == states[slot.0 as usize]);
                found.insert((file, slot.0));
            }
        }
    }
    // It may be all that is left, and then it does not count as nothing.
    let mut alone = disk.clone();
    alone.names.retain(|name, _| *name == "snapshot");
    let at = Place {
        file: "snapshot",
        offset: 50,
    };
    let (memory, seat) = (Memory::new(alone), seat(1));
    let seen = look(
        Failing { memory, at },
        &seat.genesis,
        seat.replica,
        BTreeSet::new(),
    );
    let refusal = seen.refusal.expect("a start fails");
    assert!(matches!(refusal.error, OpenError::Io(_)));
    assert_eq!(refusal.place, Some(at));

    assert!(found.contains(&("log", 4)) && found.contains(&("log", 11)));
    assert!(found.contains(&("boundary", 11)));
    assert!(found.iter().all(|(file, _)| *file != "snapshot"));
}

#[test]
fn a_torn_end_is_told_and_refuses_nothing() {
    let (disk, _) = stopped();
    let log = disk.file("log").to_vec();
    let mut torn = log.clone();
    torn.extend([7; 30]);
    let disk = disk.with_file("log", &torn);
    open_as_seen(&Memory::new(disk.clone()), seat(2)).expect("opens");
    let seen = look_at(disk);
    assert!(seen.refusal.is_none(), "{:?}", seen.refusal);
    let end = Torn {
        offset: log.len() as u64,
        bytes: 30,
    };
    assert_eq!(seen.torn, Some(end));
    assert_eq!(applied(&seen), Some(Slot(11)));
}

#[test]
fn a_registry_is_only_looked_at_as_the_replica_that_it_is_of() {
    let (disk, _) = stopped();
    let mut seats = [seat(2), seat(2)];
    seats[0].genesis.generation = GenerationId([0x12; 16]);
    seats[1].replica = ReplicaId(2);
    let log = disk.file("log");
    let cut = disk.with_file("log", &log[..log.len() - 20]);
    for seat in seats {
        // Damage is told first. It may be all that is wrong.
        let damaged = look(
            Memory::new(cut.clone()),
            &seat.genesis,
            seat.replica,
            BTreeSet::new(),
        );
        assert_eq!(applied(&damaged), Some(Slot(4)), "the checkpoint is whole");
        let refusal = damaged.refusal.expect("a start fails");
        assert_eq!(refusal.place.map(|place| place.file), Some("log"));

        let memory = Memory::new(disk.clone());
        let seen = look(memory.clone(), &seat.genesis, seat.replica, BTreeSet::new());
        assert!(open_as_seen(&memory, seat).is_err());
        let refusal = seen.refusal.as_ref().expect("a start fails");
        assert_eq!(refusal.place, None, "the files are whole");
        // The records mean nothing then, but the checkpoint tells whose
        // they are.
        assert_eq!(applied(&seen), Some(Slot(4)));
        let view = seen.view.as_ref().expect("a state");
        assert_eq!(view.active_generation(), Some(GENERATION));
    }
}

#[test]
fn an_export_that_another_node_would_not_take_is_none() {
    let (memory, _) = lone_voter();
    let mut seen = look_at(memory.disk().clone());
    seen.export().expect("exported");
    let earlier = look_at(stopped().0).held.expect("a state").core;
    let held = seen.held.as_ref().expect("a state");
    let (registry, core) = (held.registry.clone(), held.core.clone());
    let mut refused = |registry: Registry, core: Bytes, what: &str| {
        let held = seen.held.as_mut().expect("a state");
        (held.registry, held.core) = (registry, core);
        let export = seen.export();
        assert!(matches!(export, Err(OpenError::Unfit(_))), "{what}");
    };
    refused(registry.clone(), earlier, "of another slot");
    refused(registry.clone(), Bytes::new(), "no consensus state");
    let mut other = registry.clone();
    other.edit(|state| state.cluster.voters = vec![ReplicaId(2)]);
    refused(other, core.clone(), "of another history");
    let mut other = registry;
    other.edit(|state| state.cluster.voters.clear());
    refused(other, core, "nobody votes");
}

#[test]
fn a_format_of_another_binary_is_named() {
    let (disk, _) = stopped();
    let header = 9_u32.to_bytes();
    let mut log = (header.len() as u32).to_bytes();
    xxh64(&header, 0).encode(&mut log);
    log.extend_from_slice(&header);
    let seen = look_at(disk.with_file("log", &log));
    assert_eq!((seen.format, seen.schema), (Some(9), Some(1)));
    assert_eq!(applied(&seen), Some(Slot(4)));
    let refusal = seen.refusal.expect("a start fails");
    assert!(matches!(refusal.error, OpenError::Format { found: 9, .. }));
    let place = refusal.place.map(|place| (place.file, place.offset));
    assert_eq!(place, Some(("log", 0)));
}

#[test]
fn a_schema_of_a_later_binary_is_named() {
    let (disk, _) = stopped();
    let (_, contents) = Log::open(Memory::new(disk)).expect("opens");
    let checkpoint = Checkpoint::from_bytes(&contents.snapshot).expect("decodes");
    let mut state = checkpoint.state.to_vec();
    state[..4].copy_from_slice(&7_u32.to_bytes());
    let later = Checkpoint {
        state: state.into(),
        ..checkpoint
    };
    let memory = Memory::default();
    let mut log = Log::create(memory.clone()).expect("empty");
    log.replace(&later.to_bytes()).expect("written");
    assert!(matches!(
        open_as_seen(&memory, seat(2)),
        Err(OpenError::Unsupported { needed: 7 })
    ));
    let seen = look_at(memory.disk().clone());
    assert_eq!((seen.format, seen.schema), (Some(FORMAT), Some(7)));
    assert_eq!((seen.checkpoint, applied(&seen)), (None, None));
}

#[test]
fn an_entry_of_a_later_binary_ends_the_state_before_it() {
    let memory = Memory::default();
    let mut engine = create(&memory, bootstrap(1, 2)).expect("created");
    let known = proposals();
    let later = Proposal {
        version: 3,
        ..known[1].clone()
    };
    for (seq, proposal) in (1..).zip([&known[0], &later]) {
        engine.request(engine.now(), submit(seq, proposal), &mut Vec::new());
        let _ = engine.run(engine.now(), &mut Vec::new());
    }
    drop(engine);
    assert!(matches!(
        open_as_seen(&memory, seat(2)),
        Err(OpenError::Unsupported { needed: 3 })
    ));
    let seen = look_at(memory.disk().clone());
    assert_eq!(applied(&seen), Some(Slot(1)));
    let view = seen.view.as_ref().expect("a state");
    assert!(view.nodes[&NodeId(1)].boot.is_some(), "as after slot 1");
    // What consensus says is already of the slot that is missing here.
    assert!(matches!(seen.export(), Err(OpenError::Unfit(_))));
}

#[test]
fn a_replay_that_fails_leaves_the_slot_before() {
    let mut registry = Registry::with_nodes(bootstrap(1, 2), Vec::new()).expect("valid");
    let proposals = proposals();
    let halt = HaltReason::UnsupportedVersion { needed: 3 };
    let slots = [
        Ok((Slot(1), None, vec![proposals[0].clone()])),
        Err(halt),
        Ok((Slot(2), None, vec![proposals[1].clone()])),
    ];
    assert_eq!(registry.replay(slots.into_iter()), Err(halt));
    assert_eq!(registry.applied(), Some(Slot(1)));
    let view = registry.view().expect("a state");
    assert_eq!(view.applied, Slot(1));
    assert!(view.nodes[&NodeId(1)].boot.is_some(), "as after slot 1");
}

#[test]
fn a_state_and_a_log_of_other_slots_do_not_open() {
    let (disk, states) = stopped();
    let memory = Memory::new(disk);
    let mut seat = seat(2);
    seat.pace = Pace::of_slots(1, 0);
    // After this the records hold no slot any more.
    drop(Engine::open(memory.clone(), seat).expect("opens"));
    let (_, contents) = Log::open(memory).expect("opens");
    let checkpoint = Checkpoint::from_bytes(&contents.snapshot).expect("decodes");
    assert!(checkpoint.state == states[11]);
    for (slot, opens) in [(10, false), (11, true)] {
        let memory = Memory::default();
        let mut log = Log::create(memory.clone()).expect("empty");
        let mixed = Checkpoint {
            state: states[slot].clone().into(),
            ..checkpoint.clone()
        };
        log.replace(&mixed.to_bytes()).expect("written");
        let opened = open_as_seen(&memory, self::seat(3));
        assert_eq!(opened.is_ok(), opens, "{slot}: {:?}", opened.err());
    }
}

#[test]
fn a_look_has_the_digests_of_the_slots_behind_the_checkpoint() {
    let memory = Memory::default();
    let mut engine = create(&memory, bootstrap(1, 1)).expect("created");
    for seq in 1..=2_100 {
        let empty = Proposal {
            version: 1,
            id: ProposalId { seq, ..ID },
            from: None,
            commands: Vec::new(),
        };
        engine.request(engine.now(), submit(seq, &empty), &mut Vec::new());
        engine.run(engine.now(), &mut Vec::new()).expect("goes on");
    }
    let before = engine.digests();
    drop(engine);
    let disk = memory.disk().clone();
    let seen = look_at(disk.clone());
    assert_eq!(seen.checkpoint, Some(Slot(0)));
    let slots: Vec<_> = seen.digests.iter().map(|digest| digest.through.0).collect();
    assert_eq!(slots, [1_023, 2_047]);
    assert_eq!(seen.digests, before);
    // Once a checkpoint covers them, they are gone.
    let mut seat = seat(2);
    seat.pace = Pace::of_slots(100, 0);
    open_as_seen(&memory, seat).expect("opens");
    let seen = look_at(memory.disk().clone());
    assert_eq!(seen.checkpoint, Some(Slot(2_100)));
    assert_eq!(seen.digests, []);
}

/// Another node has stopped anywhere, and not where digests are kept anyway.
#[test]
fn a_look_has_the_digests_of_the_slots_that_it_is_asked_for() {
    let (disk, snapshots) = stopped();
    let seen = |slots: &[u64]| {
        let slots = slots.iter().copied().map(Slot).collect();
        let Seat {
            genesis, replica, ..
        } = seat(1);
        look(Memory::new(disk.clone()), &genesis, replica, slots)
    };
    assert_eq!(seen(&[]).digests, []);
    // The checkpoint is of slot 4 and the last slot is 11. Nobody can tell of
    // the others.
    let found = seen(&[3, 4, 7, 11, 12]);
    let slots: Vec<_> = found.digests.iter().map(|digest| digest.through).collect();
    assert_eq!(slots, [Slot(4), Slot(7), Slot(11)]);
    for digest in &found.digests {
        let state = &snapshots[digest.through.0 as usize];
        assert_eq!(digest.sha256, <[u8; 32]>::from(Sha256::digest(state)));
        assert_eq!(digest.generation, GENERATION);
    }
    // They leave the state as it is.
    let export = |seen: &Inspection| seen.export().expect("it opens");
    assert_eq!(export(&found), export(&seen(&[])));
    // However many, none takes the place of another.
    let all: Vec<_> = (4..=11).collect();
    assert_eq!(seen(&all).digests.len(), all.len());
}

/// All that a look could change: each name with its bytes, its inode and its
/// times of change, and the same of the directory itself.
fn traces(dir: &Path) -> BTreeMap<String, (u64, Vec<i64>, Vec<u8>)> {
    let entries = fs::read_dir(dir).expect("a directory");
    let paths = entries.map(|entry| entry.expect("an entry").path());
    let trace = |path: &Path| {
        let meta = fs::metadata(path).expect("still there");
        let times = [
            meta.mtime(),
            meta.mtime_nsec(),
            meta.ctime(),
            meta.ctime_nsec(),
        ];
        let bytes = fs::read(path).unwrap_or_default();
        let name = path.display().to_string();
        (name, (meta.ino(), times.to_vec(), bytes))
    };
    let mut all: BTreeMap<_, _> = paths.map(|path| trace(&path)).collect();
    all.extend([trace(dir)]);
    all
}

#[test]
fn a_look_leaves_a_real_directory_as_it_is() {
    let dir = Scratch::new("inspect");
    let genesis = crate::genesis(GENERATION, ReplicaId(1));
    let look = || {
        let before = traces(&dir.0);
        let seen = crate::inspect(&dir.0, &genesis, ReplicaId(1));
        let export = seen.export();
        assert_eq!(traces(&dir.0), before);
        (seen, export)
    };
    let (seen, export) = look();
    let refusal = seen.refusal.expect("a start fails");
    assert!(matches!(refusal.error, OpenError::Missing));
    assert!(matches!(export, Err(OpenError::Missing)));

    drop(create_in(&dir).expect("created"));
    let (seen, export) = look();
    assert!(seen.refusal.is_none(), "{:?}", seen.refusal);
    let view = open_in(&dir).expect("opens").view();
    assert_eq!(applied(&seen), Some(view.applied));
    assert_eq!(export.expect("exported").state.through, view.applied);

    let log = fs::read(dir.0.join("log")).expect("a log");
    fs::write(dir.0.join("log"), &log[..log.len() - 1]).expect("cut");
    let (seen, _) = look();
    let refusal = seen.refusal.expect("a start fails");
    assert_eq!(refusal.place.map(|place| place.file), Some("log"));
}
