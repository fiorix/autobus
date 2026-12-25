use super::*;
use crate::trace::{Event, JournalKind as Kind, Operation, Trace};
use std::io::ErrorKind;

fn started(disk: &Memory, trace: &Trace, cfg: Config) -> Store {
    let mut store = disk.open_traced(cfg, trace).unwrap();
    call(&mut store, StoreOp::BeginBoot(boot(1))).unwrap();
    store
}

fn flushed(store: &mut Store, n: u64) {
    call(store, append(n, n)).unwrap();
    call(store, StoreOp::Flush).unwrap();
}

fn has(events: &[Event], op: Operation, kind: Kind) -> bool {
    events
        .iter()
        .any(|e| e.io.operation == op && e.io.entries.contains(&kind) && e.result.is_ok())
}

// A later sync while releasing unused allocation can preserve even a
// failed flush. Startup must check those bytes without inferring a clean tail.
fn payload_survives(events: &[Event], power_loss: bool) -> bool {
    events.iter().any(|e| {
        e.io.path == FILE
            && e.result.is_ok()
            && if power_loss {
                e.io.operation == Operation::Sync
            } else {
                matches!(e.io.operation, Operation::Write(_))
            }
    })
}

// Observe the image at submission, after every IO and after polling, including
// the interval when a successful sync has yet to reach the caller.
fn steps(
    store: &mut Store,
    trace: &Trace,
    mut check: impl FnMut(&mut Store, &[Event], Option<StoreEvent>),
) -> Vec<Event> {
    let mut events = trace.take();
    check(store, &events, None);
    for _ in 0..100 {
        if !store.step(Worker::Flusher) {
            return events;
        }
        events.extend(trace.take());
        check(store, &events, None);
        while let Some(event) = store.poll() {
            check(store, &events, Some(event));
        }
        check(store, &events, None);
    }
    panic!("flusher never idle");
}

#[test]
fn only_the_selected_idle_sync_fails_across_checkpoint_rotations() {
    let disk = Memory::default();
    let trace = Trace::default();
    trace.inject_nth(2, Fault::MetaSync, |io| {
        io.operation == Operation::Sync && io.entries.contains(&Kind::Quiesced)
    });
    let cfg = Config {
        checkpoint_bytes: 1,
        ..config()
    };
    let mut store = started(&disk, &trace, cfg.clone());
    for n in 1..=2 {
        flushed(&mut store, n);
        store.advance(MonoTime::from_millis(n * 30_000), 0);
        let events = drive(&mut store);
        assert_eq!(events.contains(&StoreEvent::Halted), n == 2);
    }
    let events = trace.take();
    let syncs: Vec<_> = events
        .iter()
        .filter(|e| e.io.operation == Operation::Sync)
        .collect();
    assert!(syncs.iter().any(|e| e.io.path == "meta.checkpoint.tmp"));
    assert!(has(&events, Operation::Sync, Kind::Progress));
    let mut idle = 0;
    for e in syncs {
        idle += usize::from(e.io.entries.contains(&Kind::Quiesced));
        if idle == 2 {
            assert_eq!(e.fault, Some(Fault::MetaSync));
            assert_eq!(e.result, Err(ErrorKind::Other));
        } else {
            assert_eq!(e.fault, None);
            assert_eq!(e.result, Ok(0));
        }
    }
    assert_eq!(idle, 2);
    drop(store);
    disk.crash();
    let store = disk.open(cfg).unwrap();
    assert_eq!(store.startup().epochs[0].marker, Marker::Open);
}

#[test]
fn startup_can_stop_after_each_operation_and_restart_again() {
    let disk = Memory::default();
    let mut store = running(&disk);
    flushed(&mut store, 1);
    call(&mut store, fence()).unwrap();
    drop(store);
    disk.crash();
    let trace = Trace::default();
    let store = disk
        .after_process_loss()
        .open_traced(config(), &trace)
        .unwrap();
    let expected = trace.take();
    assert!(
        expected
            .iter()
            .any(|e| matches!(e.io.operation, Operation::Read(_)))
    );
    assert!(expected.iter().any(|e| e.io.operation == Operation::Sync));
    for stop in 0..=expected.len() {
        let image = disk.after_process_loss();
        assert!(matches!(image.open_until(config(), &trace, stop),
            Err(e) if e.kind() == ErrorKind::Interrupted));
        assert_eq!(trace.take(), &expected[..stop]);
        for power_loss in [false, true] {
            if power_loss {
                image.crash();
            }
            let reopened = image.after_process_loss().open(config()).unwrap();
            assert_eq!(
                reopened.startup(),
                store.startup(),
                "after {stop} operations"
            );
        }
    }
}

#[test]
fn an_idle_marker_needs_its_sync_and_matching_bytes() {
    let disk = Memory::default();
    let trace = Trace::default();
    let mut store = started(&disk, &trace, config());
    flushed(&mut store, 1);
    trace.take();
    store.advance(MonoTime::from_millis(30_000), 0);
    let mut unsynced = false;
    let mut synced = false;
    steps(&mut store, &trace, |_, events, _| {
        let written = has(events, Operation::WriteMeta, Kind::Quiesced);
        synced = has(events, Operation::Sync, Kind::Quiesced);
        unsynced |= written && !synced;
        for power_loss in [false, true] {
            for damaged in [false, true] {
                let image = disk.after_process_loss();
                if power_loss {
                    image.crash();
                }
                if damaged {
                    let payload = block::header_len(&image.bytes(FILE).unwrap()).unwrap();
                    image.corrupt(FILE, payload + 6, 1).unwrap();
                }
                let mut reopened = image.open(config()).unwrap();
                let epoch = &reopened.startup().epochs[0];
                // Recovery syncs complete frames that survived in the file cache.
                let idle = if power_loss { synced } else { written };
                assert_eq!(epoch.clean, idle && !damaged);
                assert_eq!(epoch.durable, off(u64::from(!damaged)));
                assert_eq!(
                    epoch.marker,
                    if idle {
                        Marker::Quiesced { tail: off(1) }
                    } else {
                        Marker::Open
                    }
                );
                call(&mut reopened, StoreOp::BeginBoot(boot(21))).unwrap();
                let tail = report(&mut reopened);
                assert_eq!(tail.clean, idle && !damaged);
                assert_eq!(tail.unavailable.contains(&range(1, 1)), damaged);
            }
        }
    });
    assert!(unsynced && synced);
}

#[test]
fn one_publish_per_flush_interval_syncs_progress_but_keeps_one_open_marker() {
    let disk = Memory::default();
    let trace = Trace::default();
    let cfg = Config {
        quiesce_after: Duration::from_secs(4),
        partition_bytes: 1 << 20,
        index_bytes: 1 << 20,
        ..config()
    };
    let mut store = started(&disk, &trace, cfg.clone());
    trace.take();
    let mut markers = Vec::new();
    let mut progress = 0;
    // Keep publishing past the idle threshold.
    for n in 1..=6 {
        let now = MonoTime::from_millis((n - 1) * 1000);
        let start = store.submit(append(n, n), now).unwrap();
        if n == 1 {
            assert!(matches!(start, Started::Pending(_)));
        } else {
            assert_eq!(start, Started::Ready(StoreReply::Stored { tail: off(n) }));
        }
        let mut durable = false;
        let mut opened = n > 1;
        let mut inspect = |_: &mut Store, events: &[Event], event: Option<StoreEvent>| {
            if let Some(StoreEvent::Complete { result, .. }) = &event {
                assert_eq!(*result, Ok(StoreReply::Stored { tail: off(1) }));
                assert!(has(events, Operation::Sync, Kind::Open));
                opened = true;
            }
            if let Some(StoreEvent::Durable { through, .. }) = event {
                assert_eq!(through, off(n));
                assert!(has(events, Operation::Sync, Kind::Progress));
                durable = true;
            }
            for power_loss in [false, true] {
                let image = disk.after_process_loss();
                if power_loss {
                    image.crash();
                }
                let reopened = image.open(cfg.clone()).unwrap();
                let open = opened
                    || has(
                        events,
                        if power_loss {
                            Operation::Sync
                        } else {
                            Operation::WriteMeta
                        },
                        Kind::Open,
                    );
                if !open {
                    assert!(reopened.startup().epochs.is_empty());
                    continue;
                }
                let epoch = &reopened.startup().epochs[0];
                assert_eq!(epoch.marker, Marker::Open);
                assert!(!epoch.clean);
                let payload = payload_survives(events, power_loss);
                assert_eq!(epoch.durable, off(if payload { n } else { n - 1 }));
            }
        };
        let mut events = steps(&mut store, &trace, &mut inspect);
        store.advance(MonoTime::from_millis(n * 1000), 0);
        events.extend(steps(&mut store, &trace, inspect));
        assert!(durable);
        for e in events {
            if e.io.operation == Operation::Sync {
                for kind in e.io.entries {
                    match kind {
                        Kind::Open | Kind::Quiesced => markers.push(kind),
                        Kind::Progress => progress += 1,
                        _ => {}
                    }
                }
            }
        }
    }
    assert_eq!(markers, [Kind::Open]);
    assert_eq!(progress, 6);
}

#[test]
fn neither_failed_flush_can_erase_a_fence_or_make_a_seal_clean() {
    for during_seal in [false, true] {
        let disk = Memory::default();
        let trace = Trace::default();
        let mut store = started(&disk, &trace, config());
        flushed(&mut store, 1);
        call(&mut store, append(2, 2)).unwrap();
        trace.take();
        disk.inject(Fault::DataSync);
        let first = if during_seal { fence() } else { StoreOp::Flush };
        store.submit(first, NOW).unwrap();
        let mut fence_replied = false;
        let mut fence_before_reply = false;
        let mut sealed = false;
        let events = steps(&mut store, &trace, |store, events, event| {
            let synced = has(events, Operation::Sync, Kind::Fence);
            fence_before_reply |= synced && !fence_replied;
            for power_loss in [false, true] {
                let image = disk.after_process_loss();
                if power_loss {
                    image.crash();
                }
                let fenced = if power_loss {
                    synced
                } else {
                    has(events, Operation::WriteMeta, Kind::Fence)
                };
                let mut reopened = image.open(config()).unwrap();
                let epoch = &reopened.startup().epochs[0];
                assert_eq!(epoch.fenced, fenced);
                assert!(!epoch.clean);
                let payload = payload_survives(events, power_loss);
                assert_eq!(epoch.durable, off(if payload { 2 } else { 1 }));
                call(&mut reopened, StoreOp::BeginBoot(boot(40))).unwrap();
                assert_eq!(
                    call(&mut reopened, append(3, 3)),
                    Err(if fenced {
                        StoreError::Fenced
                    } else {
                        StoreError::Stale
                    })
                );
                let tail = report(&mut reopened);
                assert!(!tail.clean);
                assert_eq!(call(&mut reopened, append(3, 3)), Err(StoreError::Fenced));
                assert_eq!(report(&mut reopened), tail);
            }
            if let Some(StoreEvent::Complete { result, .. }) = event {
                match result {
                    Err(StoreError::Io) if !during_seal => {
                        assert_eq!(call(store, append(3, 3)), Err(StoreError::Dirty));
                        store.submit(fence(), NOW).unwrap();
                    }
                    Ok(StoreReply::Fenced(_)) => {
                        assert!(synced);
                        fence_replied = true;
                        store.submit(seal(), NOW).unwrap();
                    }
                    Ok(StoreReply::Sealed(r)) => {
                        assert!(!r.clean);
                        assert_eq!(r.tail, off(1));
                        sealed = true;
                    }
                    other => panic!("unexpected completion {other:?}"),
                }
            }
        });
        let failed: Vec<_> = events.iter().filter(|e| e.fault.is_some()).collect();
        assert_eq!(failed.len(), 1);
        assert_eq!(failed[0].fault, Some(Fault::DataSync));
        assert!(failed[0].result.is_err());
        assert!(fence_before_reply && fence_replied && sealed);
    }
}

#[test]
fn the_trace_records_a_worker_panic_and_restores_the_pending_fault() {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    let disk = Memory::default();
    let trace = Trace::default();
    let mut store = started(&disk, &trace, config());
    call(&mut store, append(1, 1)).unwrap();
    disk.inject(Fault::MetaSync);
    trace.inject_nth(1, Fault::WritePanic, |io| {
        io.path == FILE && matches!(io.operation, Operation::Write(_))
    });
    assert!(catch_unwind(AssertUnwindSafe(|| call(&mut store, StoreOp::Flush))).is_err());
    let event = trace.take().pop().unwrap();
    assert_eq!(event.fault, Some(Fault::WritePanic));
    assert!(event.result.is_err());
    drop(store);
    assert!(disk.open_traced(config(), &trace).is_err());
    let event = trace.take().pop().unwrap();
    assert_eq!(event.io.operation, Operation::Sync);
    assert_eq!(event.fault, Some(Fault::MetaSync));
}

// What the start itself writes can take the last room there is.
#[test]
fn a_start_says_how_full_the_disk_is_once_the_journal_is_written() {
    for fills in [false, true] {
        let d = Memory::default();
        let mut s = running(&d);
        call(&mut s, append(1, 3)).unwrap();
        s.submit(StoreOp::Flush, NOW).unwrap();
        while damage::written(&d).is_empty() {
            assert!(s.step(Worker::Flusher));
        }
        drop(s);
        let d = d.after_process_loss();
        let (trace, disk) = (Trace::default(), d.clone());
        trace.before(move |io| {
            if io.entries.contains(&Kind::Rescanned) {
                disk.set_full(fills);
            }
            None
        });
        let s = d.open_traced(config(), &trace).unwrap();
        assert_eq!(s.startup().epochs[0].durable, off(3));
        assert_eq!(s.startup().full, fills);
    }
}
