//! The client handle, on a real directory and on one that misbehaves.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use autobus_core::peer::{LinkClass, Origin, PeerId};
use autobus_core::registry::{
    Applied, Changed, Command, HaltReason, NodeView, RegistryClient, RegistryEvent, Rejected,
    RequestId, SubmitError,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Digest, Health, RegistryMessage};

use super::durable::{create, seat};
use super::inspect::open_as_seen;
use super::voters::lone_voter;
use super::*;
use crate::client::{Handle, MAX_OPEN, MAX_REHEARSALS, connect};
use crate::engine::Seat;
use crate::events::join_applied;
use crate::testing::disk::Memory;
use crate::testing::network::Group;
use crate::{Inbox, LocalRegistry, OpenError, Outbox};

/// Half of what one peer message holds, less what the consensus crate adds.
const MAX_PAYLOAD: u32 = 523_232;

struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

pub(super) fn waker() -> Waker {
    Arc::new(Unpark(thread::current())).into()
}

/// What is there to poll, but for what is said of the voters, which nobody
/// asks here.
fn poll(registry: &mut LocalRegistry) -> Option<RegistryEvent> {
    loop {
        match registry.poll()? {
            RegistryEvent::VotersHoldAll(_) => {}
            event => return Some(event),
        }
    }
}

/// The next event. It relies on the waker alone, so a missing wake-up shows
/// as a timeout.
fn next(registry: &mut LocalRegistry) -> RegistryEvent {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(event) = poll(registry) {
            return event;
        }
        thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
        assert!(Instant::now() < deadline, "never woken");
    }
}

/// Skips to the event that answers `request`.
pub(super) fn answer(registry: &mut LocalRegistry, request: RequestId) -> RegistryEvent {
    loop {
        let event = next(registry);
        match &event {
            RegistryEvent::Completed { request: id, .. }
            | RegistryEvent::Barrier { request: id, .. }
            | RegistryEvent::Rehearsed { request: id, .. }
            | RegistryEvent::Unknown { request: id }
            | RegistryEvent::Refused { request: id, .. }
                if *id == request =>
            {
                return event;
            }
            _ => {}
        }
    }
}

fn boot(expected_prev: Option<Slot>, nonce: u8) -> Command {
    Command::Boot {
        generation: GENERATION,
        node: NodeId(1),
        expected_prev,
        nonce: [nonce; 16],
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    }
}

pub(super) fn tick(registry: &LocalRegistry) -> Command {
    Command::Tick {
        base_seq: registry.view().tick_seq,
        delta_ms: 10,
    }
}

pub(super) fn booted(registry: &mut LocalRegistry, nonce: u8) -> Incarnation {
    let prev = registry.view().nodes[&NodeId(1)].boot;
    let request = registry.submit(vec![boot(prev, nonce)]);
    let RegistryEvent::Completed { outcomes, .. } = answer(registry, request) else {
        panic!("boot completes");
    };
    let Ok(Applied::Boot { incarnation }) = outcomes[0] else {
        panic!("{outcomes:?}");
    };
    incarnation
}

/// A directory that goes away with the test.
pub(super) struct Scratch(pub PathBuf);

impl Scratch {
    pub fn new(name: &str) -> Self {
        let path =
            std::env::temp_dir().join(format!("autobus-registry-{name}-{}", std::process::id()));
        std::fs::create_dir(&path).expect("a fresh directory");
        Self(path)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(super) fn create_in(dir: &Scratch) -> Result<LocalRegistry, OpenError> {
    let genesis = crate::genesis(GENERATION, ReplicaId(1));
    LocalRegistry::create(&dir.0, genesis, bootstrap(1, 4), Box::new(()), waker())
}

pub(super) fn open_in(dir: &Scratch) -> Result<LocalRegistry, OpenError> {
    let genesis = crate::genesis(GENERATION, ReplicaId(1));
    LocalRegistry::open(&dir.0, genesis, ReplicaId(1), Box::new(()), waker())
}

#[test]
fn a_registry_survives_restarts_on_a_real_directory() {
    let dir = Scratch::new("restart");
    assert!(matches!(open_in(&dir), Err(OpenError::Missing)));
    let mut registry = create_in(&dir).expect("created");
    assert_eq!(registry.view().applied, Slot(0));
    let first = booted(&mut registry, 1);

    let request = registry.submit(vec![tick(&registry), tick(&registry)]);
    // The state is announced before the outcomes that depend on it.
    let RegistryEvent::Applied { view, changed } = next(&mut registry) else {
        panic!("applied first");
    };
    assert_eq!((view.time_ms, changed), (10, Default::default()));
    let RegistryEvent::Completed {
        request: completed,
        slot,
        outcomes,
    } = next(&mut registry)
    else {
        panic!("completed second");
    };
    assert_eq!((completed, slot), (request, view.applied));
    assert_eq!(outcomes[1], Err(Rejected::StaleTick { seq: 1 }));

    let started = MonoTime::from_millis(77);
    let request = registry.read_barrier(started);
    let RegistryEvent::Barrier {
        request: done,
        started: from,
        slot,
    } = next(&mut registry)
    else {
        panic!("a barrier");
    };
    assert_eq!((done, from, slot), (request, started, view.applied));
    assert!(poll(&mut registry).is_none());

    // Submitted and never polled: dropping finishes it.
    registry.submit(vec![tick(&registry)]);
    drop(registry);
    assert!(matches!(create_in(&dir), Err(OpenError::Exists)));
    let mut registry = open_in(&dir).expect("opened");
    let view = registry.view();
    assert_eq!((view.time_ms, view.applied), (20, Slot(3)));
    assert_eq!(view.nodes[&NodeId(1)].boot, Some(first.boot_slot));

    // The old incarnation is on record, but this process has not booted.
    // Until then it asks for its own boot and for nothing else.
    let mut other = boot(view.nodes[&NodeId(1)].boot, 2);
    if let Command::Boot { node, .. } = &mut other {
        *node = NodeId(2);
    }
    let own = boot(view.nodes[&NodeId(1)].boot, 2);
    for commands in [
        vec![tick(&registry)],
        vec![other],
        vec![own, tick(&registry)],
        vec![Command::Bootstrap(Box::new(bootstrap(1, 4)))],
        Vec::new(),
    ] {
        let request = registry.submit(commands);
        assert!(matches!(
            answer(&mut registry, request),
            RegistryEvent::Refused {
                reason: SubmitError::NotBooted,
                ..
            }
        ));
    }
    let second = booted(&mut registry, 2);
    assert!(second.boot_slot > first.boot_slot);
    let request = registry.submit(vec![tick(&registry)]);
    assert!(matches!(
        answer(&mut registry, request),
        RegistryEvent::Completed { outcomes, .. } if outcomes[0].is_ok()
    ));
}

#[test]
fn an_admitted_node_joins_in_a_real_directory() {
    let dir = Scratch::new("join");
    let genesis = crate::genesis(GENERATION, ReplicaId(1));
    let (_, snapshot) = super::admission::admitted();
    let admitted = super::admission::second();
    let through = snapshot.through();
    let join = || LocalRegistry::join(&dir.0, admitted.clone(), snapshot.clone());
    let open = || {
        let outbox = Box::new(());
        LocalRegistry::open(&dir.0, genesis.clone(), ReplicaId(2), outbox, waker())
    };
    assert!(matches!(open(), Err(OpenError::Missing)));
    join().expect("joins");
    assert!(matches!(join(), Err(OpenError::Exists)));
    for _ in 0..2 {
        let view = open().expect("opens").view();
        assert_eq!(view.applied, through);
        assert_eq!(view.nodes[&NodeId(2)].replica, ReplicaId(2));
    }
    // Whoever did not note down that it joined begins again.
    for file in std::fs::read_dir(&dir.0).expect("a directory") {
        std::fs::remove_file(file.expect("a file").path()).expect("removed");
    }
    join().expect("joins again");
    open().expect("opens");
}

#[test]
fn requests_that_wait_for_a_sync_share_the_next_slot() {
    let memory = Memory::default();
    let engine = create(&memory, bootstrap(1, 1)).expect("created");
    let mut registry = LocalRegistry::start(engine, waker()).expect("started");
    booted(&mut registry, 1);

    memory.pause(true);
    let requests: Vec<RequestId> = (0..MAX_OPEN)
        .map(|_| registry.submit(vec![tick(&registry)]))
        .collect();
    let refused = registry.submit(vec![tick(&registry)]);
    // The refusal needs no disk, so it arrives while the disk hangs.
    let RegistryEvent::Refused { request, reason } = next(&mut registry) else {
        panic!("refused");
    };
    assert_eq!((request, reason), (refused, SubmitError::Busy));
    memory.pause(false);

    let mut accepted = 0;
    for request in requests {
        let RegistryEvent::Completed { slot, outcomes, .. } = answer(&mut registry, request) else {
            panic!("completed");
        };
        // Whatever the thread had not picked up before the pause.
        assert!(slot <= Slot(3), "slot {slot}");
        accepted += u32::from(outcomes[0].is_ok());
    }
    assert_eq!(accepted, 1, "one tick per base");
    let request = registry.submit(vec![tick(&registry)]);
    assert!(matches!(
        answer(&mut registry, request),
        RegistryEvent::Completed { .. }
    ));
}

#[test]
fn a_proposal_is_named_by_the_boot_that_submits_it() {
    let memory = Memory::default();
    let mut registry = started(&memory);
    let named = |nonce: u8, seq: u64| {
        let id = ProposalId {
            process: [nonce; 16],
            seq,
        };
        let (log, id) = (memory.content("log"), id.to_bytes());
        log.windows(id.len()).any(|bytes| bytes == id)
    };
    let boot = registry.submit(vec![boot(None, 7)]);
    answer(&mut registry, boot);
    // Only what is submitted counts.
    for _ in 0..3 {
        let barrier = registry.read_barrier(MonoTime::ZERO);
        answer(&mut registry, barrier);
        let nothing = registry.submit(vec![tick(&registry); MAX_PAYLOAD as usize / 17 + 1]);
        answer(&mut registry, nothing);
        let rehearsal = registry.rehearse(tick(&registry));
        answer(&mut registry, rehearsal);
    }
    let tick = registry.submit(vec![tick(&registry)]);
    answer(&mut registry, tick);
    assert!(named(7, 0) && named(7, 1));
    assert!(!named(7, 2) && tick.0 > 2);
}

#[test]
fn a_rehearsal_tells_what_a_command_would_do_and_does_nothing() {
    let memory = Memory::default();
    let mut registry = started(&memory);
    let drain = |registry: &LocalRegistry, force| Command::Drain {
        by: ADMIN,
        node: NodeId(1),
        expect: registry.view().nodes[&NodeId(1)].changed,
        force,
    };
    let rehearsed = |registry: &mut LocalRegistry, command| {
        let (written, before) = (memory.content("log"), registry.view());
        let request = registry.rehearse(command);
        let RegistryEvent::Rehearsed { slot, outcome, .. } = answer(registry, request) else {
            panic!("rehearsed");
        };
        assert_eq!(slot, before.applied);
        assert!(Arc::ptr_eq(&registry.view(), &before));
        assert_eq!(memory.content("log"), written);
        outcome
    };
    let submitted = |registry: &mut LocalRegistry, command| {
        let request = registry.submit(vec![command]);
        let RegistryEvent::Completed { outcomes, .. } = answer(registry, request) else {
            panic!("completed");
        };
        outcomes[0].clone()
    };

    // Before its boot a node submits nothing, so there is nothing to tell.
    let request = registry.rehearse(drain(&registry, true));
    assert!(matches!(
        answer(&mut registry, request),
        RegistryEvent::Refused {
            reason: SubmitError::NotBooted,
            ..
        }
    ));
    booted(&mut registry, 1);

    let command = drain(&registry, false);
    let outcome = rehearsed(&mut registry, command.clone());
    let Err(Rejected::Unsafe { concerns }) = &outcome else {
        panic!("{outcome:?}");
    };
    assert_eq!(concerns.len(), 2);
    assert_eq!(outcome, submitted(&mut registry, command));

    let command = drain(&registry, true);
    let next = Slot(registry.view().applied.0 + 1);
    let outcome = rehearsed(&mut registry, command.clone());
    assert_eq!(outcome, Ok(Applied::Drain { changed: next }));
    let state = registry.view().nodes[&NodeId(1)].state;
    assert_eq!(state, NodeState::Active);
    assert_eq!(outcome, submitted(&mut registry, command));
    let state = registry.view().nodes[&NodeId(1)].state;
    assert_eq!(state, NodeState::Draining);

    // One that comes at the end or after it is refused, and nobody waits
    // for its answer.
    let last = tick(&registry);
    hang(&memory, &mut registry, last);
    let request = registry.rehearse(tick(&registry));
    memory.fail_next();
    memory.pause(false);
    let events = until_halted(&mut registry);
    let refused = RegistryEvent::Refused {
        request,
        reason: SubmitError::Halted,
    };
    assert!(events.contains(&format!("{refused:?}")), "{events:?}");
    let request = registry.rehearse(tick(&registry));
    assert!(matches!(
        answer(&mut registry, request),
        RegistryEvent::Refused {
            reason: SubmitError::Halted,
            ..
        }
    ));
}

#[test]
fn commands_are_tried_out_one_by_one_beside_everything_else() {
    let memory = Memory::default();
    let engine = create(&memory, bootstrap(1, 1)).expect("created");
    let wakes = Arc::new(Count(AtomicUsize::new(0)));
    let (mut handle, mut worker) = connect(engine, wakes.clone().into()).expect("connected");
    let now = worker.deadline().unwrap_or(MonoTime::ZERO);
    let told = |handle: &mut Handle| {
        let events = std::iter::from_fn(|| handle.poll());
        let answers = events.filter_map(|event| match event {
            RegistryEvent::Completed { request, slot, .. } => Some(("completed", request, slot)),
            RegistryEvent::Rehearsed { request, slot, .. } => Some(("rehearsed", request, slot)),
            RegistryEvent::Refused { request, reason } => {
                assert_eq!(reason, SubmitError::Busy);
                Some(("busy", request, Slot(0)))
            }
            _ => None,
        });
        answers.collect::<Vec<_>>()
    };
    handle.submit(vec![boot(None, 1)]);
    assert!(worker.turn(None, now));
    assert_eq!(told(&mut handle).len(), 1);

    let command = Command::Tick {
        base_seq: handle.view().tick_seq,
        delta_ms: 10,
    };
    let tried: Vec<_> = (0..MAX_REHEARSALS)
        .map(|_| handle.rehearse(command.clone()))
        .collect();
    let refused = handle.rehearse(command.clone());
    assert_eq!(told(&mut handle), [("busy", refused, Slot(0))]);
    // Neither those nor the refused one take the place of anything else.
    let all: Vec<_> = (0..MAX_OPEN)
        .map(|_| handle.submit(vec![command.clone()]))
        .collect();
    assert_eq!(told(&mut handle), []);
    let refused = handle.submit(vec![command.clone()]);
    assert_eq!(told(&mut handle), [("busy", refused, Slot(0))]);

    // What is decided in a turn comes first, also in the state on which a
    // command is tried.
    let mut submitted = all;
    for (index, rehearsal) in tried.iter().enumerate() {
        let before = wakes.0.load(Ordering::SeqCst);
        assert!(worker.turn(None, now));
        // Nobody waits for the one that is tried to hear of the others.
        assert_eq!(wakes.0.load(Ordering::SeqCst), before + 2);
        let is_last = index + 1 == MAX_REHEARSALS;
        assert_eq!(worker.deadline() == Some(now), !is_last, "{index}");
        let slot = Slot(2 + index as u64);
        let completed = submitted.iter().map(|id| ("completed", *id, slot));
        let expected = completed.chain([("rehearsed", *rehearsal, slot)]);
        assert_eq!(told(&mut handle), expected.collect::<Vec<_>>());
        submitted = vec![handle.submit(vec![command.clone()])];
    }

    // An answer that nobody has read takes up room, among its own kind.
    let more: Vec<_> = (0..MAX_REHEARSALS)
        .map(|_| handle.rehearse(command.clone()))
        .collect();
    for _ in &more {
        assert!(worker.turn(None, now));
    }
    handle.rehearse(command.clone());
    let own = handle.submit(vec![command.clone()]);
    assert_eq!(
        told(&mut handle).last().map(|answer| answer.0),
        Some("busy")
    );

    // Nothing comes after the last turn, so all that wait are tried there.
    let last: Vec<_> = (0..MAX_REHEARSALS)
        .map(|_| handle.rehearse(command.clone()))
        .collect();
    handle.stop();
    assert!(!worker.turn(None, now));
    let answered: Vec<_> = told(&mut handle).iter().map(|answer| answer.1).collect();
    let expected: Vec<_> = std::iter::once(own).chain(last).collect();
    assert_eq!(answered, expected);
}

#[test]
fn no_slot_exceeds_the_payload_limit() {
    let memory = Memory::default();
    let engine = create(&memory, bootstrap(1, 1)).expect("created");
    let mut registry = LocalRegistry::start(engine, waker()).expect("started");
    booted(&mut registry, 1);
    let commands = vec![tick(&registry); MAX_PAYLOAD as usize / 17 + 1];
    let request = registry.submit(commands);
    let RegistryEvent::Refused { reason, .. } = answer(&mut registry, request) else {
        panic!("refused");
    };
    assert_eq!(reason, SubmitError::TooLarge { limit: MAX_PAYLOAD });
    // The limit holds for a slot too, however much waits for one.
    memory.pause(true);
    let commands = vec![tick(&registry); 523_000 / 17];
    let requests: Vec<_> = (0..4).map(|_| registry.submit(commands.clone())).collect();
    memory.pause(false);
    let slots = requests.into_iter().map(|request| {
        let RegistryEvent::Completed { slot, .. } = answer(&mut registry, request) else {
            panic!("completed");
        };
        slot
    });
    assert_eq!(slots.collect::<Vec<_>>(), [2, 3, 4, 5].map(Slot));
}

#[test]
fn a_failed_disk_halts_the_registry_and_answers_everyone() {
    for sync in [false, true] {
        let memory = Memory::default();
        let engine = create(&memory, bootstrap(1, 1)).expect("created");
        let mut registry = LocalRegistry::start(engine, waker()).expect("started");
        booted(&mut registry, 1);
        let before = registry.view();
        if sync {
            memory.fail_next_sync();
        } else {
            memory.fail_next();
        }
        let written = registry.submit(vec![tick(&registry)]);
        assert!(matches!(
            next(&mut registry),
            RegistryEvent::Unknown { request } if request == written
        ));
        assert!(matches!(
            next(&mut registry),
            RegistryEvent::Halted(HaltReason::Storage)
        ));
        // The last good state stays readable.
        assert!(Arc::ptr_eq(&registry.view(), &before));
        let submitted = registry.submit(vec![tick(&registry)]);
        let barrier = registry.read_barrier(MonoTime::ZERO);
        for request in [submitted, barrier] {
            assert!(matches!(
                next(&mut registry),
                RegistryEvent::Refused { request: id, reason: SubmitError::Halted } if id == request
            ));
        }
        assert!(poll(&mut registry).is_none());
    }
}

pub(super) fn started(memory: &Memory) -> LocalRegistry {
    let engine = create(memory, bootstrap(1, 1)).expect("created");
    LocalRegistry::start(engine, waker()).expect("started")
}

/// The events up to and including the halt, which has to be the last.
fn until_halted(registry: &mut LocalRegistry) -> Vec<String> {
    let mut events = Vec::new();
    loop {
        let event = next(registry);
        events.push(format!("{event:?}"));
        if matches!(event, RegistryEvent::Halted(_)) {
            assert!(poll(registry).is_none(), "something follows the halt");
            return events;
        }
    }
}

/// Submits until the thread hangs in a sync with at least one request that
/// it has not seen.
pub(super) fn hang(
    memory: &Memory,
    registry: &mut LocalRegistry,
    first: Command,
) -> [RequestId; 2] {
    memory.pause(true);
    let written = registry.submit(vec![first]);
    memory.wait_until_hanging();
    [written, registry.read_barrier(MonoTime::ZERO)]
}

#[test]
fn every_open_request_is_answered_before_the_halt() {
    let memory = Memory::default();
    let mut registry = started(&memory);
    let [written, barrier] = hang(&memory, &mut registry, boot(None, 1));
    memory.fail_next();
    memory.pause(false);
    assert_eq!(
        until_halted(&mut registry),
        [
            format!("Unknown {{ request: {written:?} }}"),
            format!("Refused {{ request: {barrier:?}, reason: Halted }}"),
            "Halted(Storage)".to_owned(),
        ]
    );
    // The halt is the reason now, whatever else would be one.
    for _ in 0..=MAX_OPEN {
        registry.submit(vec![tick(&registry)]);
        registry.read_barrier(MonoTime::ZERO);
    }
    while let Some(event) = poll(&mut registry) {
        assert!(
            matches!(
                event,
                RegistryEvent::Refused {
                    reason: SubmitError::Halted,
                    ..
                }
            ),
            "{event:?}"
        );
    }
}

#[test]
fn a_panic_leaves_no_request_open() {
    let memory = Memory::default();
    let mut registry = started(&memory);
    let [written, barrier] = hang(&memory, &mut registry, boot(None, 1));
    memory.panic_on_sync();
    memory.pause(false);
    assert_eq!(
        until_halted(&mut registry),
        [
            format!("Unknown {{ request: {written:?} }}"),
            format!("Unknown {{ request: {barrier:?} }}"),
            "Halted(Storage)".to_owned(),
        ]
    );
}

#[test]
fn what_the_thread_finds_last_can_be_polled_once_it_has_ended() {
    let (memory, rig) = lone_voter();
    let engine = open_as_seen(&memory, seat(2)).expect("opens");
    let mut registry = LocalRegistry::start(engine, waker()).expect("started");
    booted(&mut registry, 9);
    while registry.view().applied < Slot(1_023) {
        let request = registry.submit(vec![tick(&registry)]);
        answer(&mut registry, request);
    }
    while poll(&mut registry).is_some() {}

    // Another node tells of another state while the thread hangs, so nothing
    // comes of that before the handle is closed.
    memory.pause(true);
    let written = registry.submit(vec![tick(&registry)]);
    memory.wait_until_hanging();
    let from = rig.incarnation(3);
    let inbox = registry.inbox();
    let tell = |sha256| {
        let digest = Digest {
            generation: GENERATION,
            through: Slot(1_023),
            schema: FIRST_VERSION,
            sha256,
        };
        let health = Health {
            from,
            round: 1,
            applied: Slot(1_023),
            digests: vec![digest],
        };
        let origin = Origin {
            peer: PeerId {
                node: from.node,
                boot: Some(from.boot_slot),
            },
            class: LinkClass::Control,
            dialed: false,
            link: 0,
        };
        inbox.deliver(origin, RegistryMessage::Heartbeat(health));
    };
    tell([1; 32]);
    assert!(poll(&mut registry).is_none());
    let disk = memory.clone();
    let resumed = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        disk.pause(false);
    });
    registry.close();
    resumed.join().expect("no panic");

    let rest: Vec<_> = std::iter::from_fn(|| poll(&mut registry)).collect();
    let completed = |event: &RegistryEvent| matches!(event, RegistryEvent::Completed { request, .. } if *request == written);
    assert!(rest.iter().any(completed), "{rest:?}");
    let told = rest.iter().filter_map(|event| match event {
        RegistryEvent::DigestDiffers { node, theirs, .. } => Some((*node, theirs.sha256)),
        _ => None,
    });
    assert_eq!(told.collect::<Vec<_>>(), [(from.node, [1; 32])]);

    // Nothing works behind it any more, and it can be closed only once.
    tell([2; 32]);
    registry.close();
    assert!(poll(&mut registry).is_none());
    drop(registry);
    let engine = open_as_seen(&memory, seat(3)).expect("opens");
    assert!(engine.registry().applied() >= Some(Slot(1_024)));
}

#[test]
fn oversized_submissions_never_wait_for_the_disk() {
    let memory = Memory::default();
    let mut registry = started(&memory);
    booted(&mut registry, 1);
    let first = tick(&registry);
    hang(&memory, &mut registry, first);
    let oversized = vec![tick(&registry); MAX_PAYLOAD as usize / 17 + 1];
    for _ in 0..MAX_OPEN {
        let request = registry.submit(oversized.clone());
        // The disk still hangs, and no room is used up.
        assert!(matches!(
            poll(&mut registry),
            Some(RegistryEvent::Refused {
                request: id,
                reason: SubmitError::TooLarge { .. },
            }) if id == request
        ));
    }
    let request = registry.submit(vec![tick(&registry)]);
    memory.pause(false);
    assert!(matches!(
        answer(&mut registry, request),
        RegistryEvent::Completed { .. }
    ));
}

#[test]
fn a_host_that_does_not_poll_is_refused_more() {
    let memory = Memory::default();
    let mut registry = started(&memory);
    booted(&mut registry, 1);
    let wait_for = |registry: &LocalRegistry, slot| {
        let deadline = Instant::now() + Duration::from_secs(10);
        while registry.view().applied < Slot(slot) {
            assert!(Instant::now() < deadline, "slot {slot} never applied");
            thread::park_timeout(Duration::from_millis(1));
        }
    };
    let slot = registry.view().applied.0;
    // One slot each, all applied and answered, and nothing read.
    for index in 1..=MAX_OPEN as u64 {
        registry.submit(vec![tick(&registry)]);
        wait_for(&registry, slot + index);
    }
    let refused = registry.submit(vec![tick(&registry)]);
    let mut events = 0;
    loop {
        match poll(&mut registry).expect("the refusal is there") {
            RegistryEvent::Refused { request, reason } => {
                assert_eq!((request, reason), (refused, SubmitError::Busy));
                break;
            }
            _ => events += 1,
        }
    }
    // Every answer, and the last of the states.
    assert_eq!(events, MAX_OPEN + 1);
    // Reading made room.
    let request = registry.submit(vec![tick(&registry)]);
    assert!(matches!(
        answer(&mut registry, request),
        RegistryEvent::Completed { .. }
    ));
}

struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn a_refusal_wakes_the_host_like_any_other_event() {
    let engine = create(&Memory::default(), bootstrap(1, 1)).expect("created");
    let wakes = Arc::new(Count(AtomicUsize::new(0)));
    // The worker never runs, so nothing else can wake the host.
    let (mut handle, _worker) = connect(engine, wakes.clone().into()).expect("connected");
    assert!(handle.poll().is_none());
    let base_seq = handle.view().tick_seq;
    handle.submit(vec![Command::Tick {
        base_seq,
        delta_ms: 10,
    }]);
    assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
    assert!(matches!(handle.poll(), Some(RegistryEvent::Refused { .. })));
}

/// Leads to the inboxes of the other nodes, once they are there.
#[derive(Clone, Default)]
struct Post(Arc<Mutex<BTreeMap<NodeId, Inbox>>>);

struct Sender {
    from: NodeId,
    post: Post,
}

impl Outbox for Sender {
    fn send(&self, to: NodeId, class: LinkClass, message: RegistryMessage) -> bool {
        let origin = Origin {
            peer: PeerId {
                node: self.from,
                boot: None,
            },
            class,
            dialed: false,
            link: self.from.0,
        };
        let inboxes = self.post.0.lock().expect("inboxes");
        let inbox = inboxes.get(&to);
        inbox.is_some_and(|inbox| {
            inbox.deliver(origin, message);
            true
        })
    }

    fn reply(&self, _: Origin, _: RegistryMessage) -> bool {
        false
    }
}

/// A handle on a thread of its own for each of three voters.
fn three_threads(post: &Post) -> Vec<(Memory, LocalRegistry)> {
    let others = vec![plain_node(), plain_node()];
    let (group, view) = Group::found(bootstrap(3, 1), others, Vec::new()).expect("valid");
    let start = |(node, state): (&NodeId, &NodeView)| {
        let outbox = Box::new(Sender {
            from: *node,
            post: post.clone(),
        });
        let seed = [node.0 as u8; 32];
        let seat = Seat::new(group.genesis.clone(), state.replica, seed, outbox);
        let memory = Memory::default();
        let engine = group.join(memory.clone(), seat).expect("joined");
        let registry = LocalRegistry::start(engine, waker()).expect("started");
        let mut inboxes = post.0.lock().expect("inboxes");
        inboxes.insert(*node, registry.inbox());
        (memory, registry)
    };
    view.nodes.iter().map(start).collect()
}

#[test]
fn three_handles_agree_on_threads_of_their_own() {
    let post = Post::default();
    let mut nodes = three_threads(&post);
    for (index, (_, registry)) in nodes.iter_mut().enumerate() {
        let barrier = registry.read_barrier(MonoTime::ZERO);
        assert!(matches!(
            answer(registry, barrier),
            RegistryEvent::Barrier { .. }
        ));
        let node = NodeId(index as u64 + 1);
        let command = Command::Boot {
            generation: GENERATION,
            node,
            expected_prev: None,
            nonce: [index as u8 + 1; 16],
            binary_version: "0.1.0".to_owned(),
            max_cluster_version: 1,
        };
        let request = registry.submit(vec![command]);
        assert!(matches!(
            answer(registry, request),
            RegistryEvent::Completed { outcomes, .. } if outcomes[0].is_ok()
        ));
    }
    // One of them goes away, and its inbox stays behind.
    drop(nodes.pop());
    let (_, first) = &mut nodes[0];
    let request = first.submit(vec![tick(first)]);
    let RegistryEvent::Completed { slot, .. } = answer(first, request) else {
        panic!("two are enough");
    };
    let (_, second) = &mut nodes[1];
    let deadline = Instant::now() + Duration::from_secs(10);
    while second.view().applied < slot {
        assert!(Instant::now() < deadline, "never told");
        thread::park_timeout(Duration::from_millis(1));
    }
    assert_eq!(second.view().time_ms, 10);
}

#[test]
fn messages_do_not_pile_up_behind_a_disk_that_hangs() {
    let post = Post::default();
    let mut nodes = three_threads(&post);
    let (memory, registry) = &mut nodes[0];
    memory.pause(true);
    // The others decide its boot, and it hangs in the sync of what it hears.
    registry.submit(vec![boot(None, 1)]);
    memory.wait_until_hanging();
    let sender = Sender {
        from: NodeId(9),
        post: post.clone(),
    };
    let message = || RegistryMessage::Consensus(vec![0; 1 << 20].into());
    let inbox = registry.inbox();
    for _ in 0..100 {
        assert!(sender.send(NodeId(1), LinkClass::Control, message()));
    }
    let waiting = inbox.waiting_bytes();
    memory.pause(false);
    // Not one of them went beyond the limit.
    assert!((31 << 20..=32 << 20).contains(&waiting), "{waiting}");
    let deadline = Instant::now() + Duration::from_secs(10);
    while inbox.waiting_bytes() > 0 {
        assert!(Instant::now() < deadline, "never taken in");
        thread::park_timeout(Duration::from_millis(1));
    }
}

#[test]
fn a_newer_state_is_joined_past_what_is_not_about_the_older_one() {
    let mut rig = Rig::new(1, 1, 3);
    let older = rig.view();
    let slot = older.applied;
    rig.tick(10).expect("ticks");
    let newer = rig.view();
    let is_joined = |past: RegistryEvent| {
        let announced = RegistryEvent::Applied {
            view: Arc::clone(&older),
            changed: Changed::default(),
        };
        let mut events = [announced, past];
        let changed = Changed::default();
        let left = join_applied(events.iter_mut().rev(), Arc::clone(&newer), changed);
        let [RegistryEvent::Applied { view, .. }, _] = &events else {
            panic!("{events:?}");
        };
        let expected = if left.is_none() { &newer } else { &older };
        assert_eq!(view.applied, expected.applied);
        left.is_none()
    };
    let request = RequestId(1);
    let outcome = Err(Rejected::NotPermitted);
    assert!(is_joined(RegistryEvent::Leads(true)));
    assert!(is_joined(RegistryEvent::DialsFew(None)));
    assert!(is_joined(RegistryEvent::Unknown { request }));
    assert!(is_joined(RegistryEvent::Refused {
        request,
        reason: SubmitError::Busy,
    }));
    assert!(is_joined(RegistryEvent::Completed {
        request,
        slot,
        outcomes: vec![outcome.clone()],
    }));

    assert!(!is_joined(RegistryEvent::VotersHoldAll(true)));
    assert!(!is_joined(RegistryEvent::Barrier {
        request,
        started: MonoTime::ZERO,
        slot,
    }));
    assert!(!is_joined(RegistryEvent::Rehearsed {
        request,
        slot,
        outcome,
    }));
    assert!(!is_joined(RegistryEvent::Halted(HaltReason::Removed)));
}
