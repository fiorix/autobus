//! One node through many restarts, with the real binary on real files.
//!
//! Each round publishes a few records and then stops the node, gracefully
//! or with a kill, after a pause that sometimes lets the store flush and
//! sometimes does not. After every restart the whole queue is read back
//! and checked against what the publisher was told: order is kept, nothing
//! is delivered twice or with another body, what an epoch delivers is an
//! unbroken prefix of what was acknowledged in it, a graceful stop loses
//! nothing, every acknowledged record beyond that prefix is behind the
//! loss gap of its epoch, and what was released once is released the same
//! way ever after.
//!
//! Ignored by default: it needs a filesystem the store accepts under the
//! target directory, a free port and about half a minute. Run it with
//! `cargo test -p autobus --test node_restarts -- --ignored`.

#![cfg(target_os = "linux")]

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

const BIN: &str = env!("CARGO_BIN_EXE_autobus");
const QUEUE: &str = "orders";
const ROUNDS: u32 = 14;

// A small generator. The same seed replays the same rounds.
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_f491_4f6c_dd1d) % bound
    }
}

struct Node {
    child: Child,
    // What it has printed so far.
    said: Arc<Mutex<Vec<String>>>,
}

impl Node {
    // Starts the node and waits until it listens.
    fn start(data: &Path) -> Self {
        let mut child = Command::new(BIN)
            .args(["run", "--data"])
            .arg(data)
            .stderr(Stdio::piped())
            .spawn()
            .expect("the node starts");
        let stderr = child.stderr.take().expect("piped");
        let (ready, listening) = mpsc::channel();
        let said = Arc::new(Mutex::new(Vec::new()));
        let heard = Arc::clone(&said);
        // The pipe is drained for as long as the node lives, so the node
        // never blocks on a full one.
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if line.contains("listening on") {
                    let _ = ready.send(());
                } else {
                    eprintln!("node: {line}");
                }
                heard.lock().expect("lines").push(line);
            }
        });
        listening
            .recv_timeout(Duration::from_secs(20))
            .expect("the node listens");
        Self { child, said }
    }

    // The lines with `words` in them, once there are as many as `count`.
    fn said(&self, words: &str, count: usize) -> Vec<String> {
        let started = Instant::now();
        loop {
            let mut lines = self.said.lock().expect("lines").clone();
            lines.retain(|line| line.contains(words));
            if lines.len() >= count {
                return lines;
            }
            assert!(started.elapsed() < Duration::from_secs(20), "{words}");
            thread::sleep(Duration::from_millis(50));
        }
    }

    fn signal(&self, name: &str) {
        let id = self.child.id().to_string();
        let status = Command::new("kill").args([name, &id]).status();
        assert!(status.expect("kill runs").success());
    }

    fn stop_gracefully(mut self) {
        self.signal("-TERM");
        let exit = self.child.wait().expect("the node exits");
        assert!(exit.success(), "a graceful stop exits cleanly: {exit:?}");
    }

    fn kill(mut self) {
        self.child.kill().expect("the node is killed");
        self.child.wait().expect("the node is reaped");
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        // Only reached with the node still running when a check failed.
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Client {
    server: String,
    key: PathBuf,
}

impl Client {
    fn run(&self, args: &[&str]) -> Output {
        Command::new(BIN)
            .args(["--server", &self.server, "--key"])
            .arg(&self.key)
            .args(args)
            .output()
            .expect("the client runs")
    }

    // Publishes one record and returns the epoch and offset it was given.
    // A node listens before it is ready and turns a connection away with
    // a 503 until then. Nothing was sent on a connection that was never
    // made, so that refusal is asked again; any other failure is final.
    fn publish(&self, body: &str) -> (u64, u64) {
        position_of(&self.put(body, &[], |_| false))
    }

    // The same with an ID, for a node that may just have lost its proof of
    // contact and lets go of its clients. What became of a record that was
    // on its way then is unknown, and with its ID it can be sent again.
    fn publish_by_id(&self, body: &str) -> (u64, u64) {
        position_of(&self.put(body, &["--id", body], |out| out.status.code() == Some(5)))
    }

    fn put(&self, body: &str, id: &[&str], again: impl Fn(&Output) -> bool) -> String {
        let started = Instant::now();
        loop {
            let out = self.run(&[&["pub", QUEUE, body, "--json"], id].concat());
            let text = String::from_utf8_lossy(&out.stdout);
            let stderr = String::from_utf8_lossy(&out.stderr);
            if out.status.success() {
                return text.into_owned();
            }
            assert!(
                (stderr.contains("HTTP error: 503") || again(&out))
                    && started.elapsed() < Duration::from_secs(20),
                "publish of {body} failed: {text} {stderr}"
            );
            thread::sleep(Duration::from_millis(100));
        }
    }

    // Reads the queue from its oldest record to the release tip. Recovery
    // may still be running right after a restart, so a retryable refusal
    // is asked again for a while.
    fn read_all(&self) -> Vec<Item> {
        let started = Instant::now();
        loop {
            let out = self.run(&["read", QUEUE, "--format", "jsonl"]);
            if out.status.success() {
                let text = String::from_utf8_lossy(&out.stdout);
                return text.lines().map(item).collect();
            }
            assert!(
                started.elapsed() < Duration::from_secs(20),
                "read keeps failing: {}",
                String::from_utf8_lossy(&out.stderr)
            );
            thread::sleep(Duration::from_millis(100));
        }
    }

    // Reads until all of `wanted` is there and nothing else. A node that was
    // told of a record a moment later than others can still be without it.
    fn read_until(&self, wanted: &[Item]) {
        let started = Instant::now();
        loop {
            let found = self.read_all();
            if found == wanted {
                return;
            }
            assert!(started.elapsed() < Duration::from_secs(20), "{found:?}");
            thread::sleep(Duration::from_millis(100));
        }
    }

    // What the cluster says of the node `id`, once that is as `wanted`.
    fn look(&self, id: u64, wanted: &dyn Fn(&serde_json::Value) -> bool) -> serde_json::Value {
        let started = Instant::now();
        loop {
            let out = self.run(&["node", "list", "--json"]);
            let found: Option<serde_json::Value> = serde_json::from_slice(&out.stdout).ok();
            let nodes = found.as_ref().and_then(|found| found["nodes"].as_array());
            let node = nodes.and_then(|nodes| nodes.iter().find(|node| node["node_id"] == id));
            if let Some(node) = node.filter(|node| wanted(node)) {
                return node.clone();
            }
            assert!(started.elapsed() < Duration::from_secs(30), "{out:?}");
            thread::sleep(Duration::from_millis(100));
        }
    }
}

#[derive(Debug, PartialEq)]
enum Item {
    Record { at: (u64, u64), body: String },
    // A loss gap that resumes after the end of an epoch.
    Tail { epoch: u64 },
}

// The value of a string field of a flat JSON object.
fn field<'a>(line: &'a str, name: &str) -> Option<&'a str> {
    let start = line.find(&format!("\"{name}\":\""))? + name.len() + 4;
    let end = line[start..].find('"')?;
    Some(&line[start..start + end])
}

// Epoch and offset of a cursor `generation:epoch:offset`.
fn position(cursor: &str) -> (u64, u64) {
    let mut parts = cursor.split(':').skip(1);
    let mut number = || parts.next().and_then(|part| part.parse().ok());
    (number().expect("an epoch"), number().expect("an offset"))
}

// The same of the record that a publish answered with `text`.
fn position_of(text: &str) -> (u64, u64) {
    position(field(text, "cursor").expect("a cursor"))
}

fn item(line: &str) -> Item {
    match field(line, "type") {
        Some("record") => Item::Record {
            at: position(field(line, "cursor").expect("a cursor")),
            body: field(line, "data").expect("data").to_owned(),
        },
        Some("gap") => {
            assert_eq!(field(line, "gap"), Some("loss"), "{line}");
            let after = field(line, "next_after").expect("a cursor");
            let mut parts = after.split(':').skip(1);
            let epoch = parts.next().and_then(|part| part.parse().ok());
            assert_eq!(
                parts.next(),
                Some("end"),
                "only tails are lost here: {line}"
            );
            Item::Tail {
                epoch: epoch.expect("an epoch"),
            }
        }
        other => panic!("unexpected line {line}: {other:?}"),
    }
}

// Checks one read of the whole queue against what the publisher was told.
// `acked` maps each position to the body acknowledged there, `clean` says
// for each epoch whether it ended in a graceful stop, and `before` is the
// read taken after the restart before this one.
fn check(
    read: &[Item],
    acked: &BTreeMap<(u64, u64), String>,
    clean: &BTreeMap<u64, bool>,
    before: &[Item],
) {
    // What was released stays released, in the same place.
    assert!(
        read.starts_with(before),
        "an earlier read is no longer a prefix: {before:?} then {read:?}"
    );
    let mut last: Option<(u64, u64)> = None;
    let mut tails: Vec<u64> = Vec::new();
    let mut delivered: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for entry in read {
        match entry {
            Item::Record { at, body } => {
                assert!(
                    last.is_none_or(|before| before < *at),
                    "out of order: {read:?}"
                );
                assert!(
                    !tails.iter().any(|epoch| *epoch >= at.0),
                    "a record of epoch {} after its tail was reported lost: {read:?}",
                    at.0
                );
                // Every publish here was acknowledged before the next step,
                // so nothing unknown can appear.
                assert_eq!(acked.get(at), Some(body), "another body at {at:?}");
                last = Some(*at);
                delivered.entry(at.0).or_default().push(at.1);
            }
            Item::Tail { epoch } => {
                assert!(
                    last.is_none_or(|before| before.0 <= *epoch),
                    "a gap of epoch {epoch} after a later record: {read:?}"
                );
                assert!(
                    tails.last().is_none_or(|before| before < epoch),
                    "gaps out of order or repeated: {read:?}"
                );
                // A gap belongs to an epoch that was published into and
                // ended in a kill.
                assert_eq!(
                    clean.get(epoch),
                    Some(&false),
                    "a loss reported for epoch {epoch}, which did not end in a kill"
                );
                tails.push(*epoch);
            }
        }
    }
    // What an epoch delivers is an unbroken prefix of what was acknowledged
    // in it. A record that survives behind a missing one is a hole that
    // the gap at the end does not excuse.
    for (epoch, offsets) in &delivered {
        let prefix: Vec<u64> = (1..=offsets.len() as u64).collect();
        assert_eq!(*offsets, prefix, "epoch {epoch} has a hole: {read:?}");
    }
    for (at, body) in acked {
        let kept = delivered.get(&at.0).map_or(0, Vec::len) as u64;
        if at.1 <= kept {
            continue;
        }
        // An epoch that is still open, or was just superseded, may not be
        // released through this record yet. One that reports no loss and
        // is followed by a later epoch has silently dropped it.
        let passed =
            last.is_some_and(|reached| reached.0 > at.0) || tails.iter().any(|epoch| *epoch > at.0);
        assert!(
            tails.contains(&at.0) || !passed,
            "acknowledged {body} at {at:?} is neither read nor reported lost: {read:?}"
        );
        assert_ne!(
            clean.get(&at.0),
            Some(&true),
            "acknowledged {body} at {at:?} is missing after a graceful stop: {read:?}"
        );
    }
}

// Runs the node expecting it to refuse to start, and returns what it wrote
// to stderr. A node that starts serving instead is killed and fails the
// test, where waiting for it to exit would wait for ever.
fn refused(data: &Path) -> String {
    refused_with(data, &[])
}

fn refused_with(data: &Path, extra: &[&str]) -> String {
    let mut child = Command::new(BIN)
        .args(["run", "--data"])
        .arg(data)
        .args(extra)
        .stderr(Stdio::piped())
        .spawn()
        .expect("run starts");
    let started = Instant::now();
    loop {
        if let Some(status) = child.try_wait().expect("the node can be waited for") {
            let out = child.wait_with_output().expect("its output");
            let stderr = String::from_utf8_lossy(&out.stderr).into_owned();
            assert_eq!(status.code(), Some(1), "{stderr}");
            return stderr;
        }
        if started.elapsed() > Duration::from_secs(20) {
            let _ = child.kill();
            let out = child.wait_with_output().expect("its output");
            panic!("it still runs: {}", String::from_utf8_lossy(&out.stderr));
        }
        thread::sleep(Duration::from_millis(50));
    }
}

// A port that is free, and that no connection of anybody is given while a
// node that had it is down: systems hand out higher ones for that. Each call
// and each process begins its search at another place.
fn free_port() -> u16 {
    static CALLS: AtomicU16 = AtomicU16::new(0);
    let calls = CALLS.fetch_add(1, Ordering::Relaxed);
    let process = (std::process::id() % 1_000) as u16;
    let first = 20_000 + process * 10 + calls % 10;
    (first..32_768)
        .step_by(10)
        .find(|port| TcpListener::bind(("127.0.0.1", *port)).is_ok())
        .expect("a free port")
}

// A new one-node cluster in `dir`, and a client for it.
fn cluster(dir: &Path) -> (PathBuf, Client) {
    let _ = std::fs::remove_dir_all(dir);
    std::fs::create_dir_all(dir).expect("a directory");
    let data = dir.join("data");
    let key = dir.join("admin.nk");
    let address = format!("127.0.0.1:{}", free_port());
    let init = Command::new(BIN)
        .args(["init", "--shards", "2", "--replication", "1", "--data"])
        .arg(&data)
        .args([
            "--advertise",
            &format!("ws://{address}"),
            "--listen",
            &address,
        ])
        .arg("--admin-key-out")
        .arg(&key)
        .output()
        .expect("init runs");
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let client = Client {
        server: format!("ws://{address}"),
        key,
    };
    (data, client)
}

#[test]
#[ignore = "needs real files under the target directory, a free port and half a minute"]
fn acknowledged_records_survive_or_are_reported_lost_across_restarts() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-restarts-{}", std::process::id()));
    let (data, client) = cluster(&dir);

    let mut rng = Rng(0x5eed_0fa1_0c5e);
    let mut acked = BTreeMap::new();
    let mut clean = BTreeMap::new();
    let mut sent = 0;
    let mut before = Vec::new();
    for round in 0..ROUNDS {
        let node = Node::start(&data);
        let read = client.read_all();
        check(&read, &acked, &clean, &before);
        before = read;

        let mut epoch = None;
        for _ in 0..1 + rng.below(5) {
            sent += 1;
            let body = format!("record-{sent}");
            let at = client.publish(&body);
            assert!(
                acked.insert(at, body).is_none(),
                "position {at:?} acknowledged twice"
            );
            epoch = Some(at.0);
        }
        // Sometimes long enough for a flush, sometimes not.
        thread::sleep(Duration::from_millis(rng.below(1_600)));
        let graceful = rng.below(3) == 0 || round == ROUNDS - 1;
        if graceful {
            node.stop_gracefully();
        } else {
            node.kill();
        }
        clean.insert(epoch.expect("at least one publish"), graceful);
    }

    // After the last, graceful stop: everything settles and is read once
    // more.
    let node = Node::start(&data);
    let read = client.read_all();
    check(&read, &acked, &clean, &before);
    node.stop_gracefully();

    let losses = read
        .iter()
        .filter(|entry| matches!(entry, Item::Tail { .. }))
        .count();
    let records = read
        .iter()
        .filter(|entry| matches!(entry, Item::Record { .. }))
        .count();
    eprintln!(
        "{ROUNDS} rounds: {sent} acknowledged, {records} read back, {losses} epochs with a lost tail"
    );
    // A run in which nothing was ever lost, or everything was, checked
    // little.
    assert!(losses > 0 && records > 0);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "needs real files under the target directory and a free port"]
fn a_registry_that_ends_below_what_the_store_recorded_is_refused() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-registry-behind-{}", std::process::id()));
    let (data, client) = cluster(&dir);
    // The registry as init left it: the bootstrap and nothing else.
    let registry = data.join("registry");
    let early = dir.join("registry-as-initialised");
    std::fs::create_dir_all(&early).expect("a directory");
    let copy = |from: &Path, to: &Path| {
        for entry in std::fs::read_dir(from).expect("readable") {
            let entry = entry.expect("an entry");
            std::fs::copy(entry.path(), to.join(entry.file_name())).expect("copied");
        }
    };
    copy(&registry, &early);

    // One boot and one record: the store's journal now names slots the
    // early registry never applied.
    let node = Node::start(&data);
    client.publish("kept");
    node.stop_gracefully();

    std::fs::remove_dir_all(&registry).expect("removed");
    std::fs::create_dir_all(&registry).expect("a directory");
    copy(&early, &registry);
    // Two checks see this rollback: the store began a boot the registry
    // no longer holds, and its markers name slots the registry never
    // applied. The first one to look refuses.
    let stderr = refused(&data);
    assert!(
        stderr.contains("that the store began") || stderr.contains("the store has recorded slot"),
        "{stderr}"
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "needs real files under the target directory and a free port"]
fn a_registry_that_lost_the_boot_the_store_began_is_refused() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-boot-lost-{}", std::process::id()));
    let (data, client) = cluster(&dir);
    let registry = data.join("registry");
    let early = dir.join("registry-as-initialised");
    std::fs::create_dir_all(&early).expect("a directory");
    let copy = |from: &Path, to: &Path| {
        for entry in std::fs::read_dir(from).expect("readable") {
            let entry = entry.expect("an entry");
            std::fs::copy(entry.path(), to.join(entry.file_name())).expect("copied");
        }
    };
    copy(&registry, &early);

    // One boot, killed before anything is stored or fenced: the store has
    // begun a boot and no marker of it names a slot. The node is killed
    // only once it answers a read, which it does not before its boot is
    // through.
    let node = Node::start(&data);
    assert!(client.read_all().is_empty());
    node.kill();

    std::fs::remove_dir_all(&registry).expect("removed");
    std::fs::create_dir_all(&registry).expect("a directory");
    copy(&early, &registry);
    // Nothing is proposed on the way: a second attempt finds the same.
    for _ in 0..2 {
        let stderr = refused(&data);
        assert!(stderr.contains("that the store began"), "{stderr}");
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// The node has read the list of its starts and is about to add this one when the
// disk stops answering. It has to end, or nobody ever starts it again.
#[test]
#[ignore = "waits for the minute after which a disk counts as one that hangs"]
fn a_node_whose_disk_hangs_while_it_notes_its_start_ends_by_itself() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-note-hangs-{}", std::process::id()));
    let (data, client) = cluster(&dir);
    let file = data.join("starts");
    let made = Command::new("mkfifo").arg(&file).status();
    assert!(made.expect("mkfifo runs").success());

    let mut child = Command::new(BIN)
        .args(["run", "--data"])
        .arg(&data)
        .stderr(Stdio::piped())
        .spawn()
        .expect("run starts");
    let started = Instant::now();
    // The first read has its answer, and the next one waits for ever. If the
    // node ends before it reads at all, nothing waits for this thread.
    let answered = file.clone();
    thread::spawn(move || std::fs::write(answered, "autobus-starts 1\n"));
    let exit = loop {
        let exit = child.try_wait().expect("the node can be waited for");
        if exit.is_some() || started.elapsed() > Duration::from_secs(90) {
            break exit;
        }
        thread::sleep(Duration::from_millis(100));
    };
    let took = started.elapsed();
    let _ = child.kill();
    let out = child.wait_with_output().expect("its output");
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(exit.and_then(|status| status.code()), Some(1), "{stderr}");
    assert!(took > Duration::from_secs(55), "after {took:?}: {stderr}");
    let named = format!("the registry's log in {} answered nothing", data.display());
    assert!(stderr.contains(&named), "{stderr}");

    // Nothing of that is left once the disk answers.
    std::fs::remove_file(&file).expect("removed");
    let node = Node::start(&data);
    client.publish("after");
    node.stop_gracefully();
    let _ = std::fs::remove_dir_all(&dir);
}

// A read of a pipe that nobody writes to does not return, like one of a
// disk that hangs.
#[test]
#[ignore = "waits as long as a start does before it says something"]
fn a_start_that_waits_for_its_disk_says_so_and_can_be_stopped() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-start-hangs-{}", std::process::id()));
    let (data, _) = cluster(&dir);
    let file = data.join("node.json");
    std::fs::remove_file(&file).expect("removed");
    let made = Command::new("mkfifo").arg(&file).status();
    assert!(made.expect("mkfifo runs").success());

    let mut child = Command::new(BIN)
        .args(["run", "--data"])
        .arg(&data)
        .stderr(Stdio::piped())
        .spawn()
        .expect("run starts");
    let (say, said) = mpsc::channel();
    let stderr = child.stderr.take().expect("piped");
    let reader = thread::spawn(move || {
        for line in BufReader::new(stderr).lines().map_while(Result::ok) {
            let _ = say.send(line);
        }
    });
    let next = || said.recv_timeout(Duration::from_secs(20));
    let first = next().unwrap_or_default();
    let stopped = Command::new("kill")
        .arg("-TERM")
        .arg(child.id().to_string())
        .status();
    let last = next().unwrap_or_default();
    let started = Instant::now();
    let exit = loop {
        let exit = child.try_wait().expect("the node can be waited for");
        if exit.is_some() || started.elapsed() > Duration::from_secs(5) {
            break exit;
        }
        thread::sleep(Duration::from_millis(20));
    };
    let _ = child.kill();
    let _ = child.wait();
    let _ = reader.join();
    assert!(first.contains("still opening the store in"), "{first}");
    assert!(stopped.expect("kill runs").success());
    assert!(
        last.contains("while its store was still being opened"),
        "{last}"
    );
    assert_eq!(exit.and_then(|status| status.code()), Some(1));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "needs a filesystem the store accepts and a free port"]
fn a_stopped_node_can_be_looked_at_and_a_running_one_cannot() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-inspect-{}", std::process::id()));
    let (data, client) = cluster(&dir);
    let inspect = || {
        Command::new(BIN)
            .args(["local", "inspect", "--verify-crc", "--json", "--data"])
            .arg(&data)
            .output()
            .expect("inspect runs")
    };
    let node = Node::start(&data);
    for n in 0..20 {
        client.publish(&format!("a record to look at {n}"));
    }
    let refused = inspect();
    assert_eq!(refused.status.code(), Some(1));
    let why = String::from_utf8_lossy(&refused.stderr).into_owned();
    assert!(why.contains("a node is running on"), "{why}");
    node.stop_gracefully();

    let look = |code| -> serde_json::Value {
        let output = inspect();
        assert_eq!(output.status.code(), Some(code), "{output:?}");
        let why = String::from_utf8_lossy(&output.stderr).into_owned();
        assert_eq!(why.contains("damaged or gone"), code == 1, "{why}");
        serde_json::from_slice(&output.stdout).expect("one object")
    };
    let whole = look(0);
    assert_eq!(whole["store"]["stopped_cleanly"], true);
    // The store has one epoch for each shard, and one of them the records.
    let found = |json: &serde_json::Value| {
        let on_record = json["store"]["epochs"].as_array().cloned();
        let mut on_record = on_record.expect("epochs").into_iter();
        let at = on_record.position(|epoch| epoch["tail"] == 20);
        json["store"]["checked"]["epochs"][at.expect("the epoch with the records")].clone()
    };
    assert_eq!(found(&whole)["whole_through"], 20);
    assert_eq!(found(&whole)["damaged"], serde_json::json!([]));

    // One byte in the middle of a record.
    let file = data.join("log/p-00000001.data");
    let mut bytes = std::fs::read(&file).expect("readable");
    let at = bytes
        .windows(19)
        .position(|part| part == b"a record to look at");
    bytes[at.expect("the first record")] ^= 1;
    std::fs::write(&file, bytes).expect("written");
    let damaged = look(1);
    assert!(found(&damaged)["whole_through"].as_u64() < Some(20));
    assert_ne!(found(&damaged)["damaged"], serde_json::json!([]));
    // The quick look goes by the headers, and says so.
    let quick = Command::new(BIN)
        .args(["local", "inspect", "--data"])
        .arg(&data)
        .output()
        .expect("inspect runs");
    let text = String::from_utf8_lossy(&quick.stdout).into_owned();
    assert!(text.contains("records: not read"), "{text}");
    assert!(quick.status.success(), "{quick:?}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "needs real files under the target directory and a free port"]
fn an_admin_key_left_with_a_voter_counts_from_its_next_start_and_once() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-grant-{}", std::process::id()));
    let (data, client) = cluster(&dir);
    let seed = dir.join("second.nk");
    let made = client.run(&[
        "key",
        "gen",
        "--json",
        "--out",
        seed.to_str().expect("a path"),
    ]);
    assert!(made.status.success(), "{made:?}");
    let pubkey = field(&String::from_utf8_lossy(&made.stdout), "public_key").map(str::to_owned);
    let pubkey = pubkey.expect("a public key");
    let second = Client {
        server: client.server.clone(),
        key: seed,
    };
    // Whether the key can list keys, once the node admits clients.
    let is_admin = |client: &Client| {
        let started = Instant::now();
        loop {
            let out = client.run(&["key", "list", "--json"]);
            let stderr = String::from_utf8_lossy(&out.stderr);
            if out.status.success() || !stderr.contains("503") {
                return out.status.success();
            }
            assert!(started.elapsed() < Duration::from_secs(20), "{stderr}");
            thread::sleep(Duration::from_millis(100));
        }
    };
    let node = Node::start(&data);
    assert!(is_admin(&client) && !is_admin(&second));
    node.stop_gracefully();

    let left = Command::new(BIN)
        .args(["--json", "local", "add-admin-key", "--pubkey", &pubkey])
        .arg("--data")
        .arg(&data)
        .output()
        .expect("the command runs");
    assert!(left.status.success(), "{left:?}");
    let file = field(&String::from_utf8_lossy(&left.stdout), "file").map(PathBuf::from);
    let file = file.expect("a file");
    let copy = std::fs::read(&file).expect("it is there");
    let is_gone = || {
        let started = Instant::now();
        while file.exists() {
            assert!(started.elapsed() < Duration::from_secs(20), "it stays");
            thread::sleep(Duration::from_millis(50));
        }
    };
    let node = Node::start(&data);
    is_gone();
    assert!(is_admin(&second));
    // The first admin takes it back.
    let revoked = client.run(&["key", "revoke", &pubkey]);
    assert!(revoked.status.success(), "{revoked:?}");
    assert!(!is_admin(&second));
    node.stop_gracefully();

    // The file comes back, as after a crash before its removal was on disk.
    std::fs::write(&file, copy).expect("written");
    let node = Node::start(&data);
    is_gone();
    assert!(is_admin(&client) && !is_admin(&second));
    node.stop_gracefully();
    let _ = std::fs::remove_dir_all(&dir);
}

// A second node for the cluster in `dir`, and its URL.
fn join(dir: &Path, client: &Client) -> (PathBuf, String) {
    client.look(1, &|node| node["up"] == true);
    let token = client.run(&["token", "create", "--ttl", "10m", "--uses", "1"]);
    assert!(token.status.success(), "{token:?}");
    let token_file = dir.join("token");
    std::fs::write(&token_file, &token.stdout).expect("written");
    let data = dir.join("second");
    let (joined, url) = ask_to_join(&data, client, &token_file, &[]);
    assert!(joined.status.success(), "{joined:?}");
    (data, url)
}

// What becomes of a node in `data` that asks to join, and its URL.
fn ask_to_join(data: &Path, client: &Client, token: &Path, extra: &[&str]) -> (Output, String) {
    let address = format!("127.0.0.1:{}", free_port());
    let url = format!("ws://{address}");
    let joined = Command::new(BIN)
        .args(["join", "--seed", &client.server, "--advertise", &url])
        .args(["--listen", &address, "--data"])
        .arg(data)
        .arg("--token-file")
        .arg(token)
        .args(extra)
        .output()
        .expect("join runs");
    (joined, url)
}

fn copy(from: &Path, to: &Path) -> PathBuf {
    let copied = Command::new("cp").arg("-r").args([from, to]).status();
    assert!(copied.expect("cp runs").success());
    to.to_owned()
}

#[test]
#[ignore = "needs real files under the target directory and free ports"]
fn a_copy_of_a_node_does_not_start_whether_the_original_answers_or_not() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-copy-{}", std::process::id()));
    let (first, client) = cluster(&dir);
    let one = Node::start(&first);
    let (second, url) = join(&dir, &client);
    let through = Client {
        server: url,
        key: client.key.clone(),
    };
    let two = Node::start(&second);
    let at = through.publish("record-1");
    client.look(2, &|node| node["up"] == true);
    two.stop_gracefully();
    // A copy has all that the original has, and an address of its own.
    let twin = copy(&second, &dir.join("twin"));
    let two = Node::start(&second);
    client.look(2, &|node| node["up"] == true);
    one.stop_gracefully();
    let voter = copy(&first, &dir.join("voter"));
    let one = Node::start(&first);
    let boots =
        || [1, 2].map(|id| client.look(id, &|node| node["up"] == true)["boot_slot"].clone());
    let known = boots();
    assert!(known.iter().all(|slot| slot.is_u64()), "{known:?}");
    // Nobody takes an original for its copy, and it does not notice. The only
    // voter would let the other one in without a question.
    for copied in [&twin, &voter, &twin] {
        let elsewhere = format!("127.0.0.1:{}", free_port());
        let why = refused_with(copied, &["--listen", &elsewhere]);
        assert!(why.contains("runs elsewhere"), "{why}");
        assert_eq!(boots(), known);
        // Nor may it ever take a boot of its own for one of the original.
        assert!(!copied.join("starts").exists());
    }
    let items = [
        (at, "record-1"),
        (through.publish_by_id("record-2"), "record-2"),
    ];
    let items = items.map(|(at, body)| Item::Record {
        at,
        body: body.to_owned(),
    });
    through.read_until(&items);

    // Nobody answers there any more, and it is still no more than a copy.
    two.stop_gracefully();
    for _ in 0..2 {
        let why = refused_with(&twin, &[]);
        assert!(why.contains("has started as this node"), "{why}");
    }
    let two = Node::start(&second);
    let is_after = |last: &serde_json::Value| {
        client.look(2, &|node| node["up"] == true && node["boot_slot"] != *last)
    };
    let known = is_after(&known[1])["boot_slot"].clone();
    through.read_until(&items);
    // Its store knows of this start, so what says that it may not went before
    // it served anybody. A store that is set back alone is not let in by it.
    assert!(!second.join("starts").exists());
    // The original goes on after it was killed as well.
    two.kill();
    let two = Node::start(&second);
    is_after(&known);
    two.stop_gracefully();
    one.stop_gracefully();
    let _ = std::fs::remove_dir_all(&dir);
}

// Two histories of one cluster: its only voter was set back to a copy after
// the other node had heard of a later start.
#[test]
#[ignore = "needs real files under the target directory and free ports"]
fn a_node_does_not_go_on_from_a_snapshot_of_another_history() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-histories-{}", std::process::id()));
    let (first, client) = cluster(&dir);
    let one = Node::start(&first);
    let (second, url) = join(&dir, &client);
    let through = Client {
        server: url,
        key: client.key.clone(),
    };
    let two = Node::start(&second);
    let known = through.look(1, &|node| node["up"] == true)["boot_slot"].clone();
    client.look(2, &|node| node["up"] == true);
    one.stop_gracefully();
    let earlier = copy(&first, &dir.join("earlier"));
    let one = Node::start(&first);
    through.look(1, &|node| node["up"] == true && node["boot_slot"] != known);
    two.kill();
    one.kill();

    // More happens in the other history than the node has seen in this one.
    let one = Node::start(&earlier);
    client.look(1, &|node| node["up"] == true);
    for _ in 0..8 {
        let token = client.run(&["token", "create", "--ttl", "10m", "--uses", "1"]);
        assert!(token.status.success(), "{token:?}");
    }
    one.stop_gracefully();

    let recover = |what: &str, args: &[&dyn AsRef<OsStr>]| {
        let mut command = Command::new(BIN);
        command.args(["local", "recover-cluster", what]);
        command.args(args.iter().map(AsRef::as_ref));
        let out = command.output().expect("it runs");
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    };
    let made_of = |voter: &Path, name: &str| {
        let (snapshot, bundle) = (dir.join(format!("{name}.snapshot")), dir.join(name));
        let exported = Command::new(BIN)
            .args(["local", "snapshot-export", "--data"])
            .arg(voter)
            .arg("--out")
            .arg(&snapshot)
            .output()
            .expect("export runs");
        assert!(exported.status.success(), "{exported:?}");
        let args: [&dyn AsRef<OsStr>; 8] = [
            &"--data",
            &voter,
            &"--snapshot",
            &snapshot,
            &"--voters",
            &"1",
            &"--out",
            &bundle,
        ];
        let (made, why) = recover("prepare", &args);
        assert!(made, "{why}");
        bundle
    };
    let other = made_of(&earlier, "other");
    let (installed, why) = recover("install", &[&"--data", &second, &"--bundle", &other]);
    assert!(!installed);
    assert!(why.contains("different starts of node 1"), "{why}");
    let own = made_of(&first, "own");
    let (installed, why) = recover("install", &[&"--data", &second, &"--bundle", &own]);
    assert!(installed, "{why}");
    let _ = std::fs::remove_dir_all(&dir);
}

// The same with a node that wants another member ID, and nothing of its own
// registry is damaged.
#[test]
#[ignore = "needs real files under the target directory and free ports"]
fn a_node_with_another_history_gets_no_new_member_id() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-parted-{}", std::process::id()));
    let (first, client) = cluster(&dir);
    let one = Node::start(&first);
    let (second, url) = join(&dir, &client);
    let through = Client {
        server: url,
        key: client.key.clone(),
    };
    let rebind = || {
        let args = ["rebind-registry", "--seed", &client.server];
        let out = local(&args, &[("--data", &second)]);
        let why = String::from_utf8_lossy(&out.stderr).into_owned();
        (out.status.success(), why, out.stdout)
    };
    let two = Node::start(&second);
    let known = through.look(1, &|node| node["up"] == true)["boot_slot"].clone();
    let before = client.look(2, &|node| node["up"] == true);
    one.stop_gracefully();
    let earlier = copy(&first, &dir.join("earlier"));
    let one = Node::start(&first);
    through.look(1, &|node| node["up"] == true && node["boot_slot"] != known);
    two.stop_gracefully();

    // The cluster went on from what this node knows.
    client.look(2, &|node| node["up"] == false);
    let (is_done, why, told) = rebind();
    assert!(is_done && !why.contains("compared"), "{why}");
    let two = Node::start(&second);
    let now = client.look(2, &|node| node["up"] == true);
    assert_ne!(now["replica_id"], before["replica_id"]);
    two.stop_gracefully();

    // Nobody can say anything of what cannot be read, so it says up to where
    // it could.
    let told: serde_json::Value = serde_json::from_slice(&told).expect("one object");
    let log = Path::new(told["registry"].as_str().expect("a path")).join("log");
    let whole = std::fs::read(&log).expect("a log");
    std::fs::write(&log, &whole[..whole.len() / 2]).expect("written");
    client.look(2, &|node| node["up"] == false);
    let (is_done, why, _) = rebind();
    let is_told = why.contains("only be read up to slot") && why.contains("is a voter");
    assert!(is_done && is_told, "{why}");
    one.kill();

    // And here it did not, whether it is behind this node or has decided more.
    let read = |out: Output| -> serde_json::Value {
        serde_json::from_slice(&out.stdout).expect("one object")
    };
    let own = read(local(&["inspect"], &[("--data", &second)]));
    let knows = own["registry"]["applied_slot"].as_u64().expect("a slot");
    let one = Node::start(&earlier);
    client.look(1, &|node| node["up"] == true);
    let decided = || {
        let info = read(client.run(&["info", "--json"]));
        info["applied_slot"].as_u64().expect("a slot")
    };
    let refused = || {
        let (is_done, why, _) = rebind();
        assert!(!is_done);
        let is_told = why.contains("two histories") && why.contains("in the guide");
        assert!(is_told, "{why}");
    };
    let files = files_below(&second);
    assert!(decided() < knows, "the copy is not behind");
    refused();
    while decided() <= knows {
        let token = client.run(&["token", "create", "--ttl", "10m", "--uses", "1"]);
        assert!(token.status.success(), "{token:?}");
    }
    refused();
    assert_eq!(files_below(&second), files);
    let now = client.look(2, &|_| true);
    assert_eq!(now["replica_id"], before["replica_id"]);
    one.stop_gracefully();
    let _ = std::fs::remove_dir_all(&dir);
}

// A seed can take a node for blocked that has long been let in again, and learn
// that before it asks the cluster for the new ID. The histories of the two have
// not been compared then.
#[test]
#[ignore = "needs real files under the target directory and free ports"]
fn nobody_asks_a_seed_that_lags_for_a_new_member_id() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-lagging-seed-{}", std::process::id()));
    let (first, client) = cluster(&dir);
    let one = Node::start(&first);
    let (second, _) = join(&dir, &client);
    let two = Node::start(&second);
    let before = client.look(2, &|node| node["up"] == true);
    std::fs::create_dir(dir.join("more")).expect("a directory");
    let (third, seed) = join(&dir.join("more"), &client);
    let three = Node::start(&third);
    client.look(3, &|node| node["up"] == true);
    two.stop_gracefully();
    client.look(2, &|node| node["up"] == false);

    let admin = |args: &[&str]| {
        let out = client.run(args);
        assert!(out.status.success(), "{out:?}");
    };
    admin(&["node", "block", "2", "--force"]);
    let through = Client {
        server: seed.clone(),
        key: client.key.clone(),
    };
    through.look(2, &|node| node["state"] == "blocked");
    // The seed hears nothing of what comes now before the voter goes on.
    three.signal("-STOP");
    admin(&["node", "unblock", "2"]);
    one.signal("-STOP");
    three.signal("-CONT");
    let rebind = Command::new(BIN)
        .args(["local", "rebind-registry", "--seed", &seed, "--data"])
        .arg(&second)
        .stderr(Stdio::piped())
        .spawn()
        .expect("the command runs");
    thread::sleep(Duration::from_secs(3));
    one.signal("-CONT");
    let refused = rebind.wait_with_output().expect("it ends");
    let why = String::from_utf8_lossy(&refused.stderr).into_owned();
    let is_told = why.contains("knows, node 2 is blocked") && why.contains("Run this again");
    assert!(!refused.status.success() && is_told, "{why}");
    assert!(!second.join("rebind.json").exists());

    // Nobody is kept out for good by that.
    through.look(2, &|node| node["state"] == "active");
    let now = client.look(2, &|_| true);
    assert_eq!(now["replica_id"], before["replica_id"]);
    let out = local(
        &["rebind-registry", "--seed", &seed],
        &[("--data", &second)],
    );
    assert!(out.status.success(), "{out:?}");
    let two = Node::start(&second);
    let now = client.look(2, &|node| node["up"] == true);
    assert_ne!(now["replica_id"], before["replica_id"]);
    for node in [two, three, one] {
        node.stop_gracefully();
    }
    let _ = std::fs::remove_dir_all(&dir);
}

// How long every file below `dir` is, and when it was written to.
fn files_below(dir: &Path) -> BTreeMap<PathBuf, (u64, SystemTime)> {
    let mut files = BTreeMap::new();
    let mut dirs = vec![dir.to_path_buf()];
    while let Some(next) = dirs.pop() {
        for entry in std::fs::read_dir(&next).expect("a directory") {
            let path = entry.expect("an entry").path();
            let meta = path.metadata().expect("it is there");
            if meta.is_dir() {
                dirs.push(path);
            } else {
                let written = meta.modified().expect("a time");
                files.insert(path, (meta.len(), written));
            }
        }
    }
    files
}

// Runs one of the commands for a node that is stopped.
fn local(args: &[&str], paths: &[(&str, &Path)]) -> Output {
    let mut command = Command::new(BIN);
    command.args(["--json", "local"]).args(args);
    for (flag, path) in paths {
        command.arg(flag).arg(path);
    }
    command.output().expect("the command runs")
}

// Whoever recovers the cluster named only what is lost now, and has to see what
// else counts as lost.
#[test]
#[ignore = "needs real files under the target directory and free ports"]
fn a_new_generation_names_the_nodes_that_were_removed_before() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-removed-{}", std::process::id()));
    let (first, client) = cluster(&dir);
    let node = Node::start(&first);
    join(&dir, &client);
    let made = |name: &str| {
        let (snapshot, bundle) = (dir.join(format!("{name}.snapshot")), dir.join(name));
        let from = ("--data", &*first);
        let exported = local(&["snapshot-export"], &[from, ("--out", &snapshot)]);
        assert!(exported.status.success(), "{exported:?}");
        let made = local(
            &["recover-cluster", "prepare", "--voters", "1", "--force"],
            &[from, ("--snapshot", &snapshot), ("--out", &bundle)],
        );
        let said = String::from_utf8_lossy(&made.stderr).into_owned();
        assert!(made.status.success(), "{said}");
        said
    };
    node.stop_gracefully();
    let before = made("before");
    assert!(!before.contains("removed earlier"), "{before}");

    let node = Node::start(&first);
    client.look(1, &|node| node["up"] == true);
    for step in ["block", "remove"] {
        let done = client.run(&["node", step, "2", "--force"]);
        assert!(done.status.success(), "{done:?}");
    }
    node.stop_gracefully();
    let after = made("after");
    let line = after.lines().find(|line| line.contains("removed earlier"));
    let line = line.unwrap_or_else(|| panic!("no word of node 2: {after}"));
    assert!(line.ends_with(": 2"), "{line}");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "needs real files under the target directory and free ports"]
fn a_node_that_knows_more_than_a_new_generation_keeps_out_of_it() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-generation-{}", std::process::id()));
    let (ahead, client) = cluster(&dir);
    let node = Node::start(&ahead);
    let publish = |body: &str| {
        let answer = client.put(body, &[], |_| false);
        field(&answer, "stream").expect("a stream").to_owned()
    };
    let old_stream = publish("record-1");
    node.stop_gracefully();
    let behind = copy(&ahead, &dir.join("behind"));
    let node = Node::start(&ahead);
    client.publish("record-2");
    node.stop_gracefully();

    // The cluster goes on from the state that is older.
    let (snapshot, bundle) = (dir.join("snapshot"), dir.join("bundle"));
    let exported = local(
        &["snapshot-export"],
        &[("--data", &behind), ("--out", &snapshot)],
    );
    assert!(exported.status.success(), "{exported:?}");
    let prepare = |data: &Path| {
        local(
            &["recover-cluster", "prepare", "--voters", "1"],
            &[
                ("--data", data),
                ("--snapshot", &snapshot),
                ("--out", &bundle),
            ],
        )
    };
    let install = |data: &Path| {
        local(
            &["recover-cluster", "install"],
            &[("--data", data), ("--bundle", &bundle)],
        )
    };
    let refused = |output: Output| {
        let why = String::from_utf8_lossy(&output.stderr).into_owned();
        assert_eq!(output.status.code(), Some(1), "{why}");
        assert!(why.contains("and the snapshot ends at"), "{why}");
    };
    refused(prepare(&ahead));
    let made = prepare(&behind);
    assert!(made.status.success(), "{made:?}");
    refused(install(&ahead));
    let installed = install(&behind);
    assert!(installed.status.success(), "{installed:?}");

    // What was known is there, then every reader is told of the break, and
    // then comes what is new. The one that is left out cannot come back.
    let node = Node::start(&behind);
    client.look(1, &|node| node["up"] == true);
    let new_stream = publish("record-3");
    let why = refused_with(&ahead, &["--listen", &format!("127.0.0.1:{}", free_port())]);
    assert!(why.contains("runs elsewhere"), "{why}");
    let read = client.run(&["read", QUEUE, "--format", "jsonl"]);
    let read = String::from_utf8_lossy(&read.stdout).into_owned();
    let read = read.lines().map(serde_json::from_str);
    let read: Vec<serde_json::Value> = read.collect::<Result<_, _>>().expect("JSON lines");
    let [old, gap, new] = &read[..] else {
        panic!("two records and what is between them: {read:?}");
    };
    assert_eq!([&old["data"], &new["data"]], ["record-1", "record-3"]);
    assert_eq!(gap["reason"], "cluster_recovery", "{gap}");
    // The epochs count from the start again. So both records have the same
    // number, and only the whole position tells them apart.
    let begin = |line: &serde_json::Value, field: &str| {
        let position = line[field].as_str().expect("a position");
        let (generation, rest) = position.split_once(':').expect("a generation");
        (generation.to_owned(), rest.to_owned())
    };
    let (before, first) = begin(old, "cursor");
    let (after, same) = begin(new, "cursor");
    assert_eq!((old["seq"].as_u64(), first), (new["seq"].as_u64(), same));
    assert_ne!(before, after);
    // Whoever knows only the stream and the number can tell them apart as well.
    assert_ne!(old_stream, new_stream);
    assert_eq!(begin(gap, "next_after"), (after, "0:0".to_owned()));
    node.stop_gracefully();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "needs real files under the target directory and free ports"]
fn a_node_that_lost_its_registry_goes_on_as_the_same_node() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-rebind-{}", std::process::id()));
    let (first, client) = cluster(&dir);
    let one = Node::start(&first);
    let before: Vec<_> = (1..=5)
        .map(|n| (client.publish(&format!("record-{n}")), n))
        .collect();
    let (second, url) = join(&dir, &client);
    let text = |path: &Path| path.to_str().expect("a path").to_owned();
    let look = |wanted: &dyn Fn(&serde_json::Value) -> bool| client.look(2, wanted);
    let two = Node::start(&second);
    let known = look(&|node| node["up"] == true);
    let rebind_at = |seed: &str, data: &Path, ends_well: bool| {
        let out = Command::new(BIN)
            .args(["--json", "local", "rebind-registry", "--seed", seed])
            .args(["--data", &text(data)])
            .output()
            .expect("the command runs");
        assert_eq!(out.status.success(), ends_well, "{out:?}");
        out
    };
    let rebind = |ends_well| rebind_at(&client.server, &second, ends_well);
    // Not while it runs.
    rebind(false);
    two.stop_gracefully();
    // Nobody answers there. The node has its registry, so it has to compare
    // that first, and runs like before.
    let nobody = format!("ws://127.0.0.1:{}", free_port());
    let why = |out: Output| String::from_utf8_lossy(&out.stderr).into_owned();
    let refusal = why(rebind_at(&nobody, &second, false));
    assert!(refusal.contains("cannot compare"), "{refusal}");
    assert!(!second.join("rebind.json").exists());
    let two = Node::start(&second);
    look(&|node| node["up"] == true && node["replica_id"] == known["replica_id"]);
    two.stop_gracefully();

    let copy = |to: &str| copy(&second, &dir.join(to));
    let before_rebind = copy("before-rebind");
    let lost = second.join("registry");
    std::fs::remove_dir_all(&lost).expect("removed");
    let refusal = refused(&second);
    assert!(refusal.contains("rebind-registry"), "{refusal}");
    // Without it there is nothing to compare, and the node cannot know what
    // became of its request. This one has the same operation under way.
    rebind_at(&nobody, &second, false);
    let twin = copy("twin");
    let rebound = rebind(true);
    let note = String::from_utf8_lossy(&rebound.stderr).into_owned();
    let is_told = note.contains("nobody has compared") && note.contains("is a voter");
    assert!(is_told, "{note}");
    let rebound: serde_json::Value = serde_json::from_slice(&rebound.stdout).expect("one object");
    assert_eq!(rebound["node"], 2);
    assert_eq!(rebound["previous_replica"], known["replica_id"]);
    // The new one has a directory of its own, named after its replica too.
    let registry = Path::new(rebound["registry"].as_str().expect("a path"));
    let name = registry.file_name().and_then(|name| name.to_str());
    let end = format!("-{}", rebound["replica"]);
    assert!(name.is_some_and(|name| name.ends_with(&end)), "{rebound}");
    assert!(
        registry.starts_with(&second) && registry.is_dir(),
        "{rebound}"
    );
    assert_eq!(rebound["unused"], serde_json::json!([]));
    let two = Node::start(&second);
    let now = look(&|node| node["up"] == true);
    assert_eq!(now["replica_id"], rebound["replica"]);
    assert_ne!(now["replica_id"], known["replica_id"]);
    for same in ["key", "url", "voter", "state"] {
        assert_eq!(now[same], known[same], "{same}");
    }

    // It serves what there was and what comes.
    let through = Client {
        server: url,
        key: client.key.clone(),
    };
    let after = (through.publish_by_id("record-6"), 6);
    let items: Vec<_> = before.into_iter().chain([after]).collect();
    let items: Vec<_> = items
        .into_iter()
        .map(|(at, n)| Item::Record {
            at,
            body: format!("record-{n}"),
        })
        .collect();
    through.read_until(&items);
    // From here on it starts like any other node.
    two.stop_gracefully();
    let two = Node::start(&second);
    look(&|node| node["up"] == true && node["replica_id"] == now["replica_id"]);
    // A copy that asks for the same operation gets no answer to it, neither
    // while the node runs nor when it has stopped since.
    let refusal = why(rebind_at(&client.server, &twin, false));
    assert!(refusal.contains("runs elsewhere"), "{refusal}");
    two.stop_gracefully();
    look(&|node| node["up"] == false);
    let refusal = why(rebind_at(&client.server, &twin, false));
    assert!(refusal.contains("another start"), "{refusal}");
    // One from before that has its registry finds that its ID is retired.
    let refusal = refused(&before_rebind);
    assert!(refusal.contains("member ID"), "{refusal}");
    one.stop_gracefully();
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
#[ignore = "needs real files under the target directory and free ports"]
fn a_node_that_is_being_drained_lets_nobody_in_and_says_why() {
    const NOBODY: &str = "could not let it in";
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-drained-seed-{}", std::process::id()));
    let (first, client) = cluster(&dir);
    let one = Node::start(&first);
    let (second, _) = join(&dir, &client);
    let two = Node::start(&second);
    client.look(2, &|node| node["up"] == true);
    two.stop_gracefully();
    client.look(2, &|node| node["up"] == false);
    std::fs::remove_dir_all(second.join("registry")).expect("removed");
    let admin = |args: &[&str]| {
        let out = client.run(args);
        assert!(out.status.success(), "{out:?}");
        out.stdout
    };
    let token = dir.join("another-token");
    let made = admin(&["token", "create", "--ttl", "10m", "--uses", "1"]);
    std::fs::write(&token, made).expect("written");
    let rebind = || {
        let args = ["rebind-registry", "--seed", &client.server];
        local(&args, &[("--data", &second)])
    };

    // However often a node asks, there is one line.
    admin(&["node", "drain", "1", "--force"]);
    for _ in 0..3 {
        let out = rebind();
        assert!(!out.status.success(), "{out:?}");
    }
    let said = one.said(NOBODY, 1);
    assert_eq!(said.len(), 1, "{said:?}");
    let has = |line: &str, words: &[&str]| words.iter().all(|words| line.contains(words));
    let why = ["being drained", "`autobus node undrain 1`"];
    assert!(
        has(&said[0], &why) && has(&said[0], &["node 2 asked"]),
        "{said:?}"
    );

    // What the line names is a way out, and the next drain is another one.
    admin(&["node", "undrain", "1"]);
    let out = rebind();
    assert!(out.status.success(), "{out:?}");
    admin(&["node", "drain", "1", "--force"]);
    let third = dir.join("third");
    let mut urls = Vec::new();
    for _ in 0..3 {
        let _ = std::fs::remove_dir_all(&third);
        let (out, url) = ask_to_join(&third, &client, &token, &[]);
        assert!(!out.status.success(), "{out:?}");
        let told = String::from_utf8_lossy(&out.stderr);
        assert!(told.contains("is being drained"), "{told}");
        urls.push(url);
    }
    let said = one.said(NOBODY, 2);
    assert_eq!(said.len(), 2, "{said:?}");
    assert!(
        has(&said[1], &why) && has(&said[1], &[&urls[0]]),
        "{said:?}"
    );
    admin(&["node", "undrain", "1"]);
    let _ = std::fs::remove_dir_all(&third);
    let (out, _) = ask_to_join(&third, &client, &token, &[]);
    assert!(out.status.success(), "{out:?}");
    assert_eq!(one.said(NOBODY, 2).len(), 2);
    one.stop_gracefully();
    let _ = std::fs::remove_dir_all(&dir);
}

// Every file below `dir`, with what is in it.
fn files(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let mut found = BTreeMap::new();
    let mut todo = vec![dir.to_owned()];
    while let Some(next) = todo.pop() {
        for entry in std::fs::read_dir(&next).expect("readable") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                todo.push(path);
            } else {
                let whole = std::fs::read(&path).expect("readable");
                found.insert(path, whole);
            }
        }
    }
    found
}

// The cluster gives a new ID for good, so a copy that leads to the metadata of
// the original must not even ask for one.
#[test]
#[ignore = "needs real files under the target directory and free ports"]
fn a_node_with_separate_metadata_is_rebound_only_if_that_is_named() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-separate-{}", std::process::id()));
    let (first, client) = cluster(&dir);
    let one = Node::start(&first);
    client.look(1, &|node| node["up"] == true);
    let token = client.run(&["token", "create", "--ttl", "10m", "--uses", "1"]);
    assert!(token.status.success(), "{token:?}");
    let token_file = dir.join("token");
    std::fs::write(&token_file, &token.stdout).expect("written");
    let [data, meta, second, other] =
        ["second", "meta", "copy", "other"].map(|name| dir.join(name));
    let text = |path: &Path| path.to_str().expect("a path").to_owned();
    let named = ["--meta-dir", &text(&meta)];
    let (joined, _) = ask_to_join(&data, &client, &token_file, &named);
    assert!(joined.status.success(), "{joined:?}");
    let two = Node::start(&data);
    client.look(2, &|node| node["up"] == true);
    two.stop_gracefully();
    let before = client.look(2, &|node| node["up"] == false);
    copy(&data, &second);
    std::fs::create_dir(&other).expect("a directory");

    let rebind = |data: &Path, seed: &str, extra: &[&str]| {
        let args = ["rebind-registry", "--seed", seed];
        local(&[&args, extra].concat(), &[("--data", data)])
    };
    // This one only takes note of who comes.
    let nobody = TcpListener::bind("127.0.0.1:0").expect("a port");
    nobody.set_nonblocking(true).expect("it does not wait");
    let nobody_at = format!("ws://{}", nobody.local_addr().expect("an address"));
    let places = [&data, &meta, &second, &other];
    let must_name = format!(
        "add --meta-dir {}",
        meta.canonicalize().expect("a path").display()
    );
    let wrong = ["--meta-dir", &text(&other)];
    for data in [&second, &data] {
        for (extra, why) in [(&[][..], &*must_name), (&wrong, "conflicts with")] {
            for seed in [&client.server, &nobody_at] {
                // Not even a file to lock may appear.
                for place in places {
                    let _ = std::fs::remove_file(place.join("lock"));
                }
                let state = places.map(|place| files(place));
                let out = rebind(data, seed, extra);
                assert_eq!(out.status.code(), Some(1), "{extra:?}: {out:?}");
                assert!(out.stdout.is_empty(), "{extra:?}: {out:?}");
                let said = String::from_utf8_lossy(&out.stderr);
                assert!(said.contains(why), "{extra:?}: {said}");
                let is_same = places.map(|place| files(place)) == state;
                assert!(is_same, "{extra:?} changed something: {said}");
            }
        }
    }
    let came = nobody.accept().expect_err("nobody was asked for anything");
    assert_eq!(came.kind(), std::io::ErrorKind::WouldBlock);
    let now = client.look(2, &|_| true);
    assert_eq!(now["replica_id"], before["replica_id"]);

    let out = rebind(&data, &client.server, &named);
    assert!(out.status.success(), "{out:?}");
    let two = Node::start(&data);
    let now = client.look(2, &|node| node["up"] == true);
    assert_ne!(now["replica_id"], before["replica_id"]);
    two.stop_gracefully();
    one.stop_gracefully();
    let _ = std::fs::remove_dir_all(&dir);
}
