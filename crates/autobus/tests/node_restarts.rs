//! One node through many restarts, with the real binary on real files.
//!
//! Each round publishes a few records and then stops the node, gracefully
//! or with a kill, after a pause that sometimes lets the store flush and
//! sometimes does not. After every restart the whole queue is read back
//! and checked against what the publisher was told: order is kept, nothing
//! is delivered twice or with another body, a graceful stop loses nothing,
//! and every acknowledged record is either read or behind a loss gap of
//! its epoch.
//!
//! Ignored by default: it needs a filesystem the store accepts under the
//! target directory, a free port and about half a minute. Run it with
//! `cargo test -p autobus --test node_restarts -- --ignored`.

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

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
        // The pipe is drained for as long as the node lives, so the node
        // never blocks on a full one.
        thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if line.contains("listening on") {
                    let _ = ready.send(());
                } else {
                    eprintln!("node: {line}");
                }
            }
        });
        listening
            .recv_timeout(Duration::from_secs(20))
            .expect("the node listens");
        Self { child }
    }

    fn stop_gracefully(mut self) {
        let status = Command::new("kill")
            .arg("-TERM")
            .arg(self.child.id().to_string())
            .status()
            .expect("kill runs");
        assert!(status.success());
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
    fn publish(&self, body: &str) -> (u64, u64) {
        let out = self.run(&["pub", QUEUE, body, "--json"]);
        let text = String::from_utf8_lossy(&out.stdout);
        assert!(
            out.status.success(),
            "publish of {body} failed: {} {}",
            text,
            String::from_utf8_lossy(&out.stderr)
        );
        position(field(&text, "cursor").expect("a cursor"))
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
// `acked` maps each position to the body acknowledged there, and `clean`
// says for each epoch whether it ended in a graceful stop.
fn check(read: &[Item], acked: &BTreeMap<(u64, u64), String>, clean: &BTreeMap<u64, bool>) {
    let mut last: Option<(u64, u64)> = None;
    let mut tails = Vec::new();
    let mut delivered = BTreeMap::new();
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
                delivered.insert(*at, body);
            }
            Item::Tail { epoch } => {
                assert!(
                    last.is_none_or(|before| before.0 <= *epoch),
                    "a gap of epoch {epoch} after a later record: {read:?}"
                );
                assert!(!tails.contains(epoch), "the tail of {epoch} reported twice");
                assert_ne!(
                    clean.get(epoch),
                    Some(&true),
                    "epoch {epoch} ended in a graceful stop and still reports loss"
                );
                tails.push(*epoch);
            }
        }
    }
    for (at, body) in acked {
        if delivered.contains_key(at) {
            continue;
        }
        // An epoch that is still open, or was just superseded, may not be
        // released through this record yet. One that reports no loss and
        // is followed by a later record has silently dropped it.
        let passed = last.is_some_and(|reached| reached.0 > at.0);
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

#[test]
#[ignore = "needs real files under the target directory, a free port and half a minute"]
fn acknowledged_records_survive_or_are_reported_lost_across_restarts() {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("node-restarts-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).expect("a directory");
    let data = dir.join("data");
    let key = dir.join("admin.nk");
    // A port that was free a moment ago.
    let port = TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("a free port")
        .port();
    let address = format!("127.0.0.1:{port}");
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

    let mut rng = Rng(0x5eed_0fa1_0c5e);
    let mut acked = BTreeMap::new();
    let mut clean = BTreeMap::new();
    let mut sent = 0;
    let mut losses = 0;
    for round in 0..ROUNDS {
        let node = Node::start(&data);
        let read = client.read_all();
        check(&read, &acked, &clean);
        losses = read
            .iter()
            .filter(|entry| matches!(entry, Item::Tail { .. }))
            .count();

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
    check(&read, &acked, &clean);
    node.stop_gracefully();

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
