//! The client handle, on a real directory and on one that misbehaves.

use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Wake, Waker};
use std::thread::{self, Thread};
use std::time::{Duration, Instant};

use autobus_core::registry::{
    Applied, Command, HaltReason, RegistryClient, RegistryEvent, Rejected, RequestId, SubmitError,
};
use autobus_core::time::MonoTime;

use super::durable::Memory;
use super::*;
use crate::client::MAX_OPEN;
use crate::engine::Engine;
use crate::{LocalRegistry, OpenError};

struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn waker() -> Waker {
    Arc::new(Unpark(thread::current())).into()
}

/// The next event. It relies on the waker alone, so a missing wake-up shows
/// as a timeout.
fn next(registry: &mut LocalRegistry) -> RegistryEvent {
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        if let Some(event) = registry.poll() {
            return event;
        }
        thread::park_timeout(deadline.saturating_duration_since(Instant::now()));
        assert!(Instant::now() < deadline, "never woken");
    }
}

/// Skips to the event that answers `request`.
fn answer(registry: &mut LocalRegistry, request: RequestId) -> RegistryEvent {
    loop {
        let event = next(registry);
        match &event {
            RegistryEvent::Completed { request: id, .. }
            | RegistryEvent::Barrier { request: id, .. }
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

fn tick(registry: &LocalRegistry) -> Command {
    Command::Tick {
        base_seq: registry.view().tick_seq,
        delta_ms: 10,
    }
}

fn booted(registry: &mut LocalRegistry, nonce: u8) -> Incarnation {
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
struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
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

#[test]
fn a_registry_survives_restarts_on_a_real_directory() {
    let dir = Scratch::new("restart");
    assert!(matches!(
        LocalRegistry::open(&dir.0, waker()),
        Err(OpenError::Missing)
    ));
    let mut registry = LocalRegistry::create(&dir.0, bootstrap(1, 4), waker()).expect("created");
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
    assert!(registry.poll().is_none());

    // Submitted and never polled: dropping finishes it.
    registry.submit(vec![tick(&registry)]);
    drop(registry);
    assert!(matches!(
        LocalRegistry::create(&dir.0, bootstrap(1, 4), waker()),
        Err(OpenError::Exists)
    ));
    let mut registry = LocalRegistry::open(&dir.0, waker()).expect("opened");
    let view = registry.view();
    assert_eq!((view.time_ms, view.applied), (20, Slot(3)));
    assert_eq!(view.nodes[&NodeId(1)].boot, Some(first.boot_slot));

    // The old incarnation is on record, but this process has not booted.
    let request = registry.submit(vec![tick(&registry)]);
    assert!(matches!(
        answer(&mut registry, request),
        RegistryEvent::Refused {
            reason: SubmitError::NotBooted,
            ..
        }
    ));
    let second = booted(&mut registry, 2);
    assert!(second.boot_slot > first.boot_slot);
    let request = registry.submit(vec![tick(&registry)]);
    assert!(matches!(
        answer(&mut registry, request),
        RegistryEvent::Completed { outcomes, .. } if outcomes[0].is_ok()
    ));
}

#[test]
fn requests_that_wait_for_a_sync_share_the_next_slot() {
    let memory = Memory::default();
    let engine = Engine::create(memory.clone(), bootstrap(1, 1)).expect("created");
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
fn no_slot_exceeds_the_payload_limit() {
    let memory = Memory::default();
    let engine = Engine::create(memory.clone(), bootstrap(1, 1)).expect("created");
    let mut registry = LocalRegistry::start(engine, waker()).expect("started");
    booted(&mut registry, 1);
    let commands = vec![tick(&registry); 523_776 / 17 + 1];
    let request = registry.submit(commands);
    let RegistryEvent::Refused { reason, .. } = answer(&mut registry, request) else {
        panic!("refused");
    };
    assert_eq!(reason, SubmitError::TooLarge { limit: 523_776 });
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
        let engine = Engine::create(memory.clone(), bootstrap(1, 1)).expect("created");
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
        assert!(registry.poll().is_none());
    }
}

struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn a_refusal_wakes_the_host_like_any_other_event() {
    let engine = Engine::create(Memory::default(), bootstrap(1, 1)).expect("created");
    let wakes = Arc::new(Count(AtomicUsize::new(0)));
    let mut registry = LocalRegistry::start(engine, wakes.clone().into()).expect("started");
    assert!(registry.poll().is_none());
    registry.submit(vec![tick(&registry)]);
    assert_eq!(wakes.0.load(Ordering::SeqCst), 1);
    assert!(matches!(
        registry.poll(),
        Some(RegistryEvent::Refused { .. })
    ));
}
