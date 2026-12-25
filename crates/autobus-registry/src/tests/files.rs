//! The count of the calls to the disk.

use std::fs::{self, OpenOptions};
use std::path::PathBuf;
use std::process::Command as Process;
use std::sync::mpsc;
use std::task::Waker;
use std::thread;
use std::time::{Duration, Instant};

use autobus_core::disk::DiskWork;
use autobus_core::registry::{HaltReason, RegistryClient, RegistryEvent};
use autobus_core::time::MonoTime;

use super::client::Scratch;
use super::*;
use crate::LocalRegistry;
use crate::files::{Directory, Files};

/// Far longer than anything here takes that does not wait for the disk.
const PATIENCE: Duration = Duration::from_secs(10);

/// Waits until `done`, and says what never came if it does not.
fn until(what: &str, mut done: impl FnMut() -> bool) {
    let began = Instant::now();
    while !done() {
        assert!(began.elapsed() < PATIENCE, "{what}");
        thread::sleep(Duration::from_millis(1));
    }
}

#[test]
fn each_call_to_the_disk_counts_once() {
    let dir = Scratch::new("calls");
    let mut files = Directory::new(dir.0.clone());
    let calls = files.calls();
    let mut made = 0;
    let mut makes = |files: &mut Directory, what: &str, expected: u64, work: Operation| {
        work(files).expect(what);
        made += expected;
        let all = DiskWork {
            started: made,
            finished: made,
        };
        assert_eq!(calls.work(), all, "{what}");
    };
    makes(&mut files, "open and two writes", 3, |files| {
        files.create("new", &[b"one", b"two"])
    });
    makes(&mut files, "sync", 1, |files| files.sync("new"));
    makes(&mut files, "seek and write", 2, |files| {
        files.append("new", b"three")
    });
    makes(&mut files, "seek and write there", 2, |files| {
        files.write_at("new", 3, b"TWO")
    });
    makes(&mut files, "close and rename", 2, |files| {
        files.rename("new", "old")
    });
    makes(&mut files, "open, seek and write", 3, |files| {
        files.append("old", b"!")
    });
    makes(&mut files, "open and write", 2, |files| {
        files.create("new", &[b"next"])
    });
    makes(&mut files, "two closes and rename", 3, |files| {
        files.rename("new", "old")
    });
    makes(&mut files, "open and sync", 2, |files| files.sync("old"));
    makes(&mut files, "open, sync and close", 3, |files| {
        files.sync_dir()
    });
    // One that fails has returned as well.
    makes(&mut files, "an open that fails", 1, |files| {
        files.sync("gone").expect_err("no such file");
        Ok(())
    });
    drop(files);
    let closed = made + 1;
    assert_eq!(
        (calls.work().started, calls.work().finished),
        (closed, closed)
    );
}

type Operation = fn(&mut Directory) -> std::io::Result<()>;

/// A pipe in place of a file. Whoever opens it to write waits in the kernel
/// until this goes, also when it goes because the test failed.
struct Pipe(PathBuf);

impl Pipe {
    fn replace(name: PathBuf) -> Self {
        fs::remove_file(&name).expect("removed");
        let made = Process::new("mkfifo").arg(&name).status().expect("runs");
        assert!(made.success(), "no pipe");
        Self(name)
    }
}

impl Drop for Pipe {
    fn drop(&mut self) {
        // It waits for nobody itself if it opens both ends.
        let _ = OpenOptions::new().read(true).write(true).open(&self.0);
    }
}

fn boot() -> Command {
    Command::Boot {
        generation: GENERATION,
        node: NodeId(1),
        expected_prev: None,
        nonce: [1; 16],
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    }
}

#[test]
fn a_disk_that_does_not_answer_shows_and_holds_up_nobody() {
    let dir = Scratch::new("hangs");
    let genesis = || crate::genesis(GENERATION, ReplicaId(1));
    let waker = || Waker::noop().clone();
    let created = LocalRegistry::create(&dir.0, genesis(), bootstrap(1, 4), Box::new(()), waker())
        .expect("created");
    assert!(created.disk().started > 0 && !created.disk().owes());
    drop(created);
    let mut registry = LocalRegistry::open(&dir.0, genesis(), ReplicaId(1), Box::new(()), waker())
        .expect("opened");
    assert!(!registry.disk().owes());
    // The first thing it says, and nothing follows by itself.
    until("no word of the voters", || {
        matches!(registry.poll(), Some(RegistryEvent::VotersHoldAll(true)))
    });

    let pipe = Pipe::replace(dir.0.join("log"));
    let before = registry.disk();
    let written = registry.submit(vec![boot()]);
    until("no call to the disk", || registry.disk().owes());
    // It is the first one of the write, and it stays the last.
    let hangs = DiskWork {
        started: before.started + 1,
        ..before
    };
    assert_eq!(registry.disk(), hangs);

    let (done, answered) = mpsc::channel();
    thread::spawn(move || {
        let applied = registry.view().applied;
        let more = registry.submit(vec![boot()]);
        let barrier = registry.read_barrier(MonoTime::ZERO);
        let event = registry.poll().map(|event| format!("{event:?}"));
        let _ = done.send((registry, applied, [more, barrier], event));
    });
    let answered = answered.recv_timeout(PATIENCE);
    let (mut registry, applied, asked, event) = answered.expect("held up by the disk");
    assert_eq!((applied, event), (Slot(0), None));
    thread::sleep(Duration::from_millis(50));
    assert_eq!(registry.disk(), hangs);

    // The call returns, and the next one fails, because a pipe has no end to
    // write behind.
    drop(pipe);
    let mut events = Vec::new();
    until("no halt", || {
        events.extend(std::iter::from_fn(|| registry.poll()));
        matches!(events.last(), Some(RegistryEvent::Halted(_)))
    });
    // The thread closes its files after it has said why it stops.
    registry.close();
    assert!(!registry.disk().owes());
    let halted = events.pop();
    assert!(matches!(
        halted,
        Some(RegistryEvent::Halted(HaltReason::Storage))
    ));
    let answered = events.iter().map(|event| match event {
        RegistryEvent::Unknown { request } | RegistryEvent::Refused { request, .. } => *request,
        other => panic!("{other:?}"),
    });
    assert_eq!(answered.collect::<Vec<_>>(), [written, asked[0], asked[1]]);
}
