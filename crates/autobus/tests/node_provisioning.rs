//! What `init` and `run` refuse, with the real binary on real files.
//!
//! Nothing here serves a client: every case ends before a listener is
//! bound. The store is told to accept whatever filesystem holds the target
//! directory, since these cases are about files and exit codes, not about
//! durability.

#![cfg(target_os = "linux")]

use std::fs;
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use autobus_nats::nkey::NKeySeed;
use autobus_node::local::Export;

const BIN: &str = env!("CARGO_BIN_EXE_autobus");

// A fresh directory for one test.
fn scratch(name: &str) -> PathBuf {
    let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
        .join(format!("provisioning-{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).expect("a directory");
    dir
}

fn init(data: &Path, key: &Path, extra: &[&str]) -> Output {
    let mut command = Command::new(BIN);
    command
        .args(["init", "--allow-unsafe-fs", "--data"])
        .arg(data)
        .arg("--admin-key-out")
        .arg(key);
    // Later values of an option replace earlier ones only if given once, so
    // the defaults are added for what a case does not set itself.
    let defaults = [
        ("--advertise", "ws://127.0.0.1:7422"),
        ("--shards", "2"),
        ("--replication", "1"),
    ];
    for (flag, value) in defaults {
        if !extra.contains(&flag) {
            command.args([flag, value]);
        }
    }
    command.args(extra).output().expect("init runs")
}

fn run(data: &Path) -> Output {
    Command::new(BIN)
        .args(["run", "--allow-unsafe-fs", "--data"])
        .arg(data)
        .output()
        .expect("run runs")
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn is_empty_or_absent(dir: &Path) -> bool {
    fs::read_dir(dir).map_or(true, |mut entries| entries.next().is_none())
}

#[test]
fn init_refuses_a_bad_request_before_it_creates_anything() {
    let dir = scratch("bad-request");
    let data = dir.join("data");
    let key = dir.join("admin.nk");
    let inside = data.join("meta.ref");
    // The same reserved name, reached through a sibling directory.
    fs::create_dir_all(dir.join("spare")).expect("a directory");
    let aliased = dir.join("spare").join("..").join("data").join("meta.ref");
    let long_zone = "z".repeat(256);
    // Places a key file cannot be written to, each found before anything
    // is created.
    let no_parent = dir.join("missing").join("admin.nk");
    fs::write(dir.join("plain"), b"").expect("a file");
    let file_parent = dir.join("plain").join("admin.nk");
    let dangling = dir.join("dangling.nk");
    std::os::unix::fs::symlink(dir.join("nowhere"), &dangling).expect("a link");
    // The key would sit where the data directory has to be made.
    let above = dir.join("data");
    let cases: [(&str, Vec<&str>, &Path); 16] = [
        (
            "a replication the design does not have",
            vec!["--replication", "2"],
            &key,
        ),
        ("a role no node has", vec!["--roles", "storage,chef"], &key),
        (
            "a largest window that is no duration",
            vec!["--max-dedup-window", "soon"],
            &key,
        ),
        (
            "a largest window shorter than the one the cluster starts with",
            vec!["--max-dedup-window", "10s"],
            &key,
        ),
        (
            "a largest window that reaches the retention",
            vec!["--max-dedup-window", "72h"],
            &key,
        ),
        ("no shards", vec!["--shards", "0"], &key),
        (
            "an address without a scheme",
            vec!["--advertise", "n1.example.com"],
            &key,
        ),
        (
            "a port that is no number",
            vec!["--advertise", "ws://localhost:bad"],
            &key,
        ),
        ("an empty zone", vec!["--zone", ""], &key),
        (
            "a zone too long for the registry",
            vec!["--zone", &long_zone],
            &key,
        ),
        // A name the store itself uses later.
        ("an admin key inside the data directory", vec![], &inside),
        ("the same place under another spelling", vec![], &aliased),
        (
            "a key in a directory that does not exist",
            vec![],
            &no_parent,
        ),
        ("a key below a plain file", vec![], &file_parent),
        ("a key at a link that points nowhere", vec![], &dangling),
        ("a key where the data directory goes", vec![], &above),
    ];
    for (what, extra, key_out) in cases {
        let out = init(&data, key_out, &extra);
        assert_eq!(out.status.code(), Some(2), "{what}: {}", stderr(&out));
        assert!(is_empty_or_absent(&data), "{what} left files behind");
        assert!(!key_out.exists(), "{what} wrote a key");
    }
    // An admin key that exists is never written over.
    fs::write(&key, "kept").expect("a file");
    let out = init(&data, &key, &[]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    assert!(is_empty_or_absent(&data));
    assert_eq!(fs::read_to_string(&key).expect("still there"), "kept");
    fs::remove_file(&key).expect("removed");

    // After all those refusals the same directory still takes a good one.
    let out = init(&data, &key, &[]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(data.join("node.json").is_file());
    // And a second init of it is refused as a failure, not as bad usage.
    let out = init(&data, &dir.join("other.nk"), &[]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn an_init_that_was_interrupted_is_finished_by_the_next_one() {
    let dir = scratch("interrupted");
    let data = dir.join("data");
    let key = dir.join("admin.nk");
    let out = init(&data, &key, &[]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let first_node_key = fs::read(data.join("node.key")).expect("a node key");
    // The node file is published last. Without it the run before never
    // finished: the store, the node key and the registry it left belong
    // to a cluster that never came to be, and so does its admin key.
    fs::remove_file(data.join("node.json")).expect("removed");
    let out = init(&data, &key, &[]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    assert!(
        stderr(&out).contains("never written over"),
        "{}",
        stderr(&out)
    );
    assert!(!data.join("node.json").exists());
    // With the stale key out of the way the directory is finished, under
    // a new identity, and nothing of the earlier attempt is kept.
    fs::remove_file(&key).expect("removed");
    let out = init(&data, &key, &[]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(data.join("node.json").is_file());
    assert!(!data.join("node.json.tmp").exists());
    assert_ne!(
        fs::read(data.join("node.key")).expect("a node key"),
        first_node_key
    );
    // A finished directory is not initialised again.
    let out = init(&data, &dir.join("other.nk"), &[]);
    assert_eq!(out.status.code(), Some(1), "{}", stderr(&out));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn what_no_key_accounts_for_is_refused_and_left_alone() {
    let dir = scratch("unaccounted");
    let key = dir.join("admin.nk");
    // A real node seed, taken from a node made for the purpose.
    let made = dir.join("made");
    let out = init(&made, &dir.join("made.nk"), &[]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let text = fs::read_to_string(made.join("node.key")).expect("a node key");
    let seed = text
        .lines()
        .find(|line| !line.starts_with('#'))
        .expect("a seed")
        .to_owned();
    // A registry directory and nothing that says whose it is.
    let orphan = dir.join("orphan");
    fs::create_dir_all(orphan.join("registry")).expect("a directory");
    fs::write(orphan.join("registry").join("log"), "kept").expect("a file");
    // A node key that names no purpose, as a file put there by hand.
    let foreign = dir.join("foreign");
    fs::create_dir_all(&foreign).expect("a directory");
    fs::write(foreign.join("node.key"), format!("{seed}\n")).expect("a file");
    // A key that says the directory was being made into a node of some
    // cluster by a join that did not finish.
    let joining = dir.join("joining");
    fs::create_dir_all(&joining).expect("a directory");
    let line = format!(
        "# autobus node key, made to join cluster {}\n{seed}\n",
        "ab".repeat(16)
    );
    fs::write(joining.join("node.key"), &line).expect("a file");
    fs::create_dir_all(joining.join("registry")).expect("a directory");
    // A key that says it was made to create a cluster, as an init leaves
    // one that did not finish, and whose seed is cut short: it accounts
    // for nothing, and what lies beside it stays.
    let damaged = dir.join("damaged");
    fs::create_dir_all(damaged.join("registry").join("empty")).expect("a directory");
    fs::write(damaged.join("registry").join("log"), "kept").expect("a file");
    fs::write(
        damaged.join("node.key"),
        format!(
            "# autobus node key, made to create cluster {}\n{}\n",
            "cd".repeat(16),
            &seed[..seed.len() / 2]
        ),
    )
    .expect("a file");

    // A key with a purpose and two seeds: nobody can say which is the
    // node's.
    let doubled = dir.join("doubled");
    fs::create_dir_all(doubled.join("registry")).expect("a directory");
    fs::write(
        doubled.join("node.key"),
        format!(
            "# autobus node key, made to create cluster {}\n{seed}\n{seed}\n",
            "ef".repeat(16)
        ),
    )
    .expect("a file");

    for (what, data, word) in [
        (
            "a key with two seeds",
            &doubled,
            "nothing says what it belongs to",
        ),
        (
            "a registry without a key",
            &orphan,
            "nothing says what it belongs to",
        ),
        (
            "a key without a purpose",
            &foreign,
            "nothing says what it belongs to",
        ),
        ("an unfinished join", &joining, "unfinished join"),
        (
            "a key cut short",
            &damaged,
            "nothing says what it belongs to",
        ),
    ] {
        let before = listing(data);
        let out = init(data, &key, &[]);
        assert_eq!(out.status.code(), Some(2), "{what}: {}", stderr(&out));
        assert!(stderr(&out).contains(word), "{what}: {}", stderr(&out));
        // The store's own lock file aside, nothing was added, changed or
        // removed, and no admin key was written.
        assert_eq!(listing(data), before, "{what}");
        assert!(!key.exists(), "{what} wrote a key");
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn an_init_retried_without_its_metadata_directory_still_keeps_the_admin_key_out_of_it() {
    let dir = scratch("paired");
    let data = dir.join("data");
    let meta = dir.join("meta");
    let key = dir.join("admin.nk");
    let meta_arg = meta.to_str().expect("a path").to_owned();
    let out = init(&data, &key, &["--meta-dir", &meta_arg]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    // The run is cut short before its node file, and the data directory
    // remembers which metadata directory it was paired with.
    fs::remove_file(meta.join("node.json")).expect("removed");
    fs::remove_file(&key).expect("removed");
    let before = listing(&meta);
    // The retry names no metadata directory, and asks for its admin key
    // inside the one the first run used.
    let inside = meta.join("admin.nk");
    let out = init(&data, &inside, &[]);
    assert_eq!(out.status.code(), Some(2), "{}", stderr(&out));
    assert!(stderr(&out).contains("overlap"), "{}", stderr(&out));
    assert!(!inside.exists());
    assert_eq!(listing(&meta), before);
    // With the key outside, the retry finishes the node in the paired
    // directory.
    let out = init(&data, &key, &[]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    assert!(meta.join("node.json").is_file());
    let _ = fs::remove_dir_all(&dir);
}

// Everything below `dir`: every directory, also an empty one, and every
// file with its bytes. Only the store's own lock file, at the top, is
// left out.
fn listing(dir: &Path) -> Vec<(PathBuf, Option<Vec<u8>>)> {
    let mut found = Vec::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(next) = todo.pop() {
        for entry in fs::read_dir(&next).expect("readable") {
            let path = entry.expect("an entry").path();
            if path.is_dir() {
                found.push((path.clone(), None));
                todo.push(path);
            } else if path != dir.join("lock") {
                found.push((path.clone(), Some(fs::read(&path).expect("readable"))));
            }
        }
    }
    found.sort();
    found
}

fn inspect(data: &Path, extra: &[&str]) -> Output {
    Command::new(BIN)
        .args(["local", "inspect", "--data"])
        .arg(data)
        .args(extra)
        .output()
        .expect("inspect runs")
}

#[test]
fn a_look_into_a_node_changes_nothing_and_tells_what_it_cannot_read() {
    let dir = scratch("inspect");
    let (data, meta) = (dir.join("data"), dir.join("meta"));
    // Whatever is not a node stays as it is.
    fs::create_dir_all(&data).expect("a directory");
    for place in [&data, &dir.join("absent")] {
        let output = inspect(place, &[]);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        assert!(output.stdout.is_empty(), "{output:?}");
        assert!(stderr(&output).contains("not an initialised data directory"));
        assert!(is_empty_or_absent(place));
    }

    let meta_dir = meta.to_str().expect("a path");
    let made = init(&data, &dir.join("admin"), &["--meta-dir", meta_dir]);
    assert!(made.status.success(), "{made:?}");
    let before = [listing(&data), listing(&meta)];
    let look = |extra: &[&str]| {
        let output = inspect(&data, extra);
        let text = String::from_utf8(output.stdout).expect("text");
        assert_eq!([listing(&data), listing(&meta)], before);
        (output.status.code(), text)
    };
    let (code, text) = look(&[]);
    assert_eq!(code, Some(0), "{text}");
    for line in ["node: 1", "last_run: -", "missing_files: -"] {
        assert!(text.lines().any(|found| found == line), "{line}: {text}");
    }
    assert!(text.contains("records: not read"), "{text}");
    let (code, text) = look(&["--verify-crc"]);
    assert_eq!(code, Some(0), "{text}");
    assert!(text.contains("records: read and checked"), "{text}");
    let (code, text) = look(&["--verify-crc", "--json"]);
    assert_eq!(code, Some(0), "{text}");
    let json: serde_json::Value = serde_json::from_str(&text).expect("one object");
    assert_eq!(json["node"], 1);
    // True as well where the disk that the tests run on is almost full.
    assert!(json["store"]["checked"]["disk_full"].is_boolean(), "{json}");
    let registry = &json["registry"];
    assert_eq!(registry["refused"], serde_json::Value::Null);
    assert_eq!(registry["voters"], serde_json::json!(["1"]));
    assert_eq!(registry["nodes"][0]["state"], "active");
    assert_eq!(registry["cluster_id"], json["identity"]["cluster_id"]);

    // The rest can be seen if one of the two cannot be read.
    let node_file = meta.join("node.json");
    let whole = fs::read(&node_file).expect("readable");
    fs::write(&node_file, "{").expect("written");
    let output = inspect(&data, &["--json"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).expect("one object");
    assert!(json["identity"]["error"].is_string(), "{json}");
    assert_eq!(json["registry"], serde_json::Value::Null);
    assert_eq!(json["store"]["missing_files"], serde_json::json!([]));
    fs::write(&node_file, whole).expect("written");
    let _ = fs::remove_dir_all(&dir);
}

fn export(data: &Path, out: &Path, extra: &[&str]) -> Output {
    Command::new(BIN)
        .args(["local", "snapshot-export", "--data"])
        .arg(data)
        .arg("--out")
        .arg(out)
        .args(extra)
        .output()
        .expect("the export runs")
}

#[test]
fn a_registry_is_exported_whole_or_by_force() {
    let dir = scratch("export");
    let (data, file) = (dir.join("data"), dir.join("one.snapshot"));
    let made = init(&data, &dir.join("admin"), &[]);
    assert!(made.status.success(), "{made:?}");
    let before = listing(&data);
    let output = export(&data, &file, &["--json"]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).expect("one object");
    assert_eq!((&json["node"], &json["whole"]), (&1.into(), &true.into()));
    let bytes = fs::read(&file).expect("the file");
    let read = Export::from_file(&bytes).expect("whole");
    assert_eq!(read.state.through.0, json["slot"]);
    assert_eq!(read.to_file(), bytes);
    let mode = fs::metadata(&file).expect("the file").permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    // It never writes over a file, which can be the last good export.
    let again = export(&data, &file, &[]);
    assert_eq!(again.status.code(), Some(1), "{again:?}");
    assert_eq!(fs::read(&file).expect("the file"), bytes);
    // A file that is not as it was written is found out.
    for (what, damaged) in [
        (
            "a byte",
            [&bytes[..60], &[!bytes[60]], &bytes[61..]].concat(),
        ),
        ("the end", bytes[..bytes.len() - 1].to_vec()),
        ("most", bytes[..12].to_vec()),
        ("all", Vec::new()),
    ] {
        assert!(Export::from_file(&damaged).is_err(), "{what}");
    }

    // One byte of the log is damaged. What comes before it is still there.
    let log = data.join("registry/log");
    let mut damaged = fs::read(&log).expect("the log");
    let at = damaged.len() / 2;
    damaged[at] ^= 1;
    fs::write(&log, damaged).expect("written");
    let output = inspect(&data, &["--json"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let seen: serde_json::Value = serde_json::from_slice(&output.stdout).expect("one object");
    let why = seen["registry"]["refused"].as_str().expect("a reason");
    assert!(why.contains("corrupt registry"), "{why}");
    assert_eq!(seen["registry"]["voters"], serde_json::json!(["1"]));
    let other = dir.join("two.snapshot");
    let refused = export(&data, &other, &[]);
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    assert!(stderr(&refused).contains("--force"), "{refused:?}");
    assert!(!other.exists());
    let forced = export(&data, &other, &["--force"]);
    assert_eq!(forced.status.code(), Some(0), "{forced:?}");
    let left = Export::from_file(&fs::read(&other).expect("the file")).expect("whole");
    assert!(!left.is_whole);
    assert!(left.state.through <= read.state.through);
    assert_eq!(listing(&data).len(), before.len());
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn the_node_names_the_directory_of_its_registry() {
    let dir = scratch("named");
    let data = dir.join("data");
    let made = init(&data, &dir.join("admin"), &[]);
    assert!(made.status.success(), "{made:?}");
    let node_file = data.join("node.json");
    let whole = fs::read_to_string(&node_file).expect("readable");
    let named = |name: &str| {
        let changed = whole.replace(
            "\"registry\": \"registry\"",
            &format!("\"registry\": {name:?}"),
        );
        assert_ne!(changed, whole);
        fs::write(&node_file, changed).expect("written");
    };
    fs::rename(data.join("registry"), data.join("registry-7")).expect("renamed");
    named("registry-7");
    let output = inspect(&data, &["--json"]);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let json: serde_json::Value = serde_json::from_slice(&output.stdout).expect("one object");
    assert_eq!(json["registry"]["voters"], serde_json::json!(["1"]));

    // A path could name what is not the node's.
    for name in ["../data/registry-7", ""] {
        named(name);
        for output in [run(&data), inspect(&data, &[])] {
            assert_eq!(output.status.code(), Some(1), "{output:?}");
        }
        assert!(stderr(&run(&data)).contains("no name of a registry directory"));
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn the_registry_of_another_cluster_is_not_exported() {
    let dir = scratch("export-other");
    let (data, other) = (dir.join("data"), dir.join("other"));
    for (place, key) in [(&data, "admin"), (&other, "admin-2")] {
        let made = init(place, &dir.join(key), &[]);
        assert!(made.status.success(), "{made:?}");
    }
    fs::rename(data.join("registry"), dir.join("own")).expect("moved away");
    fs::rename(other.join("registry"), data.join("registry")).expect("moved in");
    let output = inspect(&data, &["--json"]);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let file = dir.join("snapshot");
    let refused = export(&data, &file, &["--force"]);
    assert_eq!(refused.status.code(), Some(1), "{refused:?}");
    assert!(!file.exists());
    let _ = fs::remove_dir_all(&dir);
}

fn add_admin_key(data: &Path, key: &str, extra: &[&str]) -> Output {
    Command::new(BIN)
        .args(["local", "add-admin-key", "--pubkey", key, "--data"])
        .arg(data)
        .args(extra)
        .output()
        .expect("add-admin-key runs")
}

#[test]
fn an_admin_key_waits_beside_a_voter_that_does_not_run() {
    let dir = scratch("grant");
    let (data, meta) = (dir.join("data"), dir.join("meta"));
    let key = NKeySeed::generate_user().public_key();
    let absent = add_admin_key(&data, &key, &[]);
    assert_eq!(absent.status.code(), Some(1), "{absent:?}");
    assert!(is_empty_or_absent(&data));

    let meta_dir = text(&meta);
    let admin = dir.join("admin");
    let made = init(&data, &admin, &["--meta-dir", meta_dir]);
    assert!(made.status.success(), "{made:?}");
    let named = ["--meta-dir", meta_dir];
    let with_json = [&named[..], &["--json"]].concat();
    let before = [listing(&data), listing(&meta)];
    // The seed of a key in its place, and somebody who is an admin anyway.
    let seed = NKeySeed::from_file(&admin).expect("the admin key");
    for (key, code, why) in [
        (seed.seed_string(), 2, "--pubkey"),
        (seed.public_key(), 1, "an admin already"),
    ] {
        let refused = add_admin_key(&data, &key, &named);
        assert_eq!(refused.status.code(), Some(code), "{refused:?}");
        assert!(stderr(&refused).contains(why), "{refused:?}");
        assert!(!stderr(&refused).contains(&seed.seed_string()));
        assert!(refused.stdout.is_empty(), "{refused:?}");
    }
    assert_eq!([listing(&data), listing(&meta)], before);

    let added = add_admin_key(&data, &key, &with_json);
    assert_eq!(added.status.code(), Some(0), "{added:?}");
    let json: serde_json::Value = serde_json::from_slice(&added.stdout).expect("one object");
    assert_eq!(json["node"], 1);
    assert_eq!(json["pubkey"], *key);
    assert_eq!(json["state"], "pending");
    let file = PathBuf::from(json["file"].as_str().expect("a path"));
    assert_eq!(file.parent(), Some(&*meta.join("grants")));
    let mode = |path: &Path| fs::metadata(path).expect("there").mode() & 0o777;
    assert_eq!((mode(&file), mode(&meta.join("grants"))), (0o600, 0o700));
    // Once more is the same grant. Nothing else has changed.
    let again = add_admin_key(&data, &key, &with_json);
    assert_eq!(again.stdout, added.stdout);
    fs::remove_dir_all(meta.join("grants")).expect("removed");
    assert_eq!([listing(&data), listing(&meta)], before);

    // Two at once write one, or the second one has to wait its turn.
    for _ in 0..6 {
        let both: Vec<_> = (0..2)
            .map(|_| {
                let (data, meta, key) = (data.clone(), meta.clone(), key.clone());
                std::thread::spawn(move || add_admin_key(&data, &key, &["--meta-dir", text(&meta)]))
            })
            .collect();
        let both = both.into_iter().map(|run| run.join().expect("it ran"));
        let (done, refused): (Vec<_>, Vec<_>) = both.partition(|run| run.status.success());
        assert!(!done.is_empty(), "{refused:?}");
        for run in refused {
            assert!(stderr(&run).contains("somebody else changes it"), "{run:?}");
        }
        let written = fs::read_dir(meta.join("grants")).expect("there").count();
        assert_eq!(written, 1);
        fs::remove_dir_all(meta.join("grants")).expect("removed");
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn a_ca_file_that_holds_no_certificate_is_refused_before_anything_opens() {
    let dir = scratch("ca");
    let data = dir.join("data");
    let key = dir.join("admin.nk");
    let out = init(&data, &key, &[]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let before = listing(&data);
    let empty = dir.join("empty.pem");
    fs::write(&empty, "not a certificate\n").expect("a file");
    for (what, file, word) in [
        (
            "a file that is not there",
            dir.join("missing.pem"),
            "the CA file",
        ),
        (
            "a file without a certificate",
            empty,
            "holds no PEM certificate",
        ),
    ] {
        let out = Command::new(BIN)
            .args(["--ca"])
            .arg(&file)
            .args(["run", "--allow-unsafe-fs", "--data"])
            .arg(&data)
            .output()
            .expect("run runs");
        assert_eq!(out.status.code(), Some(2), "{what}: {}", stderr(&out));
        assert!(stderr(&out).contains(word), "{what}: {}", stderr(&out));
        // The node was not started: nothing in its directory moved.
        assert_eq!(listing(&data), before, "{what}");
    }
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn run_leaves_a_directory_that_was_never_initialised_alone() {
    let dir = scratch("uninitialised");
    let data = dir.join("data");
    fs::create_dir_all(&data).expect("a directory");
    let out = run(&data);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        stderr(&out).contains("not an initialised"),
        "{}",
        stderr(&out)
    );
    // Not even a lock file: init can still take the directory.
    assert!(is_empty_or_absent(&data));
    let out = init(&data, &dir.join("admin.nk"), &[]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let _ = fs::remove_dir_all(&dir);
}

// Replaces directory `to` with a copy of the files in `from`.
fn replace_dir(from: &Path, to: &Path) {
    let _ = fs::remove_dir_all(to);
    fs::create_dir_all(to).expect("a directory");
    for entry in fs::read_dir(from).expect("readable") {
        let entry = entry.expect("an entry");
        fs::copy(entry.path(), to.join(entry.file_name())).expect("copied");
    }
}

#[test]
fn run_refuses_a_registry_or_a_node_key_that_is_not_its_own() {
    let dir = scratch("identity");
    let (ours, theirs) = (dir.join("a"), dir.join("b"));
    for (data, key) in [(&ours, "a.nk"), (&theirs, "b.nk")] {
        let out = init(data, &dir.join(key), &[]);
        assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    }
    let kept = dir.join("kept-registry");
    replace_dir(&ours.join("registry"), &kept);

    // The registry of another cluster beside this node's store. Both
    // clusters call their first node 1.
    replace_dir(&theirs.join("registry"), &ours.join("registry"));
    let out = run(&ours);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("another cluster"), "{}", stderr(&out));

    // Its own registry back, and another node's key.
    replace_dir(&kept, &ours.join("registry"));
    let own_key = fs::read(ours.join("node.key")).expect("a key");
    fs::copy(theirs.join("node.key"), ours.join("node.key")).expect("copied");
    let out = run(&ours);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("under its key"), "{}", stderr(&out));

    // No key at all.
    fs::remove_file(ours.join("node.key")).expect("removed");
    let out = run(&ours);
    assert_eq!(out.status.code(), Some(1));
    assert!(stderr(&out).contains("node.key"), "{}", stderr(&out));
    fs::write(ours.join("node.key"), own_key).expect("restored");
    let _ = fs::remove_dir_all(&dir);
}

fn prepare(data: &Path, snapshot: &Path, out: &Path, extra: &[&str]) -> Output {
    Command::new(BIN)
        .args(["local", "recover-cluster", "prepare", "--data"])
        .arg(data)
        .arg("--snapshot")
        .arg(snapshot)
        .arg("--out")
        .arg(out)
        .args(extra)
        .output()
        .expect("prepare runs")
}

fn install(data: &Path, bundle: &Path, extra: &[&str]) -> Output {
    Command::new(BIN)
        .args(["local", "recover-cluster", "install", "--data"])
        .arg(data)
        .arg("--bundle")
        .arg(bundle)
        .args(extra)
        .output()
        .expect("install runs")
}

// The value of a line of the answer.
fn told(output: &Output, name: &str) -> String {
    let text = String::from_utf8_lossy(&output.stdout).into_owned();
    let value = text
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(": "));
    value
        .unwrap_or_else(|| panic!("no {name} in {text}"))
        .to_owned()
}

// A node that has not run, and what it knows of its registry.
fn exported(dir: &Path, name: &str) -> (PathBuf, PathBuf) {
    let data = dir.join(name);
    let made = init(&data, &dir.join(format!("{name}.nk")), &[]);
    assert!(made.status.success(), "{}", stderr(&made));
    let snapshot = dir.join(format!("{name}.snapshot"));
    let written = export(&data, &snapshot, &[]);
    assert!(written.status.success(), "{}", stderr(&written));
    (data, snapshot)
}

// A node with separate metadata, a copy of its data directory, and a directory
// that has nothing to do with either. The copy leads to the metadata of the
// original, and whoever works on it must not change that.
struct Separate {
    dir: PathBuf,
    data: PathBuf,
    meta: PathBuf,
    copy: PathBuf,
    other: PathBuf,
}

impl Separate {
    fn new(name: &str) -> Self {
        let dir = scratch(name);
        let [data, meta, copy, other] =
            ["data", "meta", "copy", "other"].map(|name| dir.join(name));
        let made = init(&data, &dir.join("admin"), &["--meta-dir", text(&meta)]);
        assert!(made.status.success(), "{}", stderr(&made));
        let copied = Command::new("cp").arg("-a").args([&data, &copy]).status();
        assert!(copied.expect("cp runs").success());
        fs::create_dir(&other).expect("a directory");
        let meta = meta.canonicalize().expect("a path");
        Self {
            dir,
            data,
            meta,
            copy,
            other,
        }
    }

    // Checks that `command` changes nothing in any of the places. Not even a
    // file to lock may appear, so there is none before.
    fn stays(&self, what: &str, command: impl FnOnce() -> Output) -> Output {
        let places = [&self.data, &self.meta, &self.copy, &self.other];
        let state = || places.map(|place| (listing(place), place.join("lock").exists()));
        for place in places {
            let _ = fs::remove_file(place.join("lock"));
        }
        let before = state();
        let output = command();
        assert!(state() == before, "{what} changed something: {output:?}");
        output
    }

    // Checks that `command`, which is given the data directory and what to add,
    // refuses the node and its copy, with each of `flags`, until somebody has
    // named the metadata.
    fn refuses(&self, what: &str, flags: &[&str], command: &dyn Fn(&Path, &[&str]) -> Output) {
        let named = format!("add --meta-dir {}", self.meta.display());
        let wrong = ["--meta-dir", text(&self.other)];
        let flags = flags.iter().map(std::slice::from_ref);
        for flag in flags.chain([&[][..]]) {
            for (extra, why) in [(&[][..], &*named), (&wrong, "conflicts with")] {
                for data in [&self.copy, &self.data] {
                    let extra = [flag, extra].concat();
                    let what = format!("{what} {extra:?} in {}", data.display());
                    let output = self.stays(&what, || command(data, &extra));
                    assert_eq!(output.status.code(), Some(1), "{what}: {output:?}");
                    assert!(output.stdout.is_empty(), "{what}: {output:?}");
                    assert!(stderr(&output).contains(why), "{what}: {output:?}");
                }
            }
        }
    }
}

fn text(path: &Path) -> &str {
    path.to_str().expect("a path")
}

#[test]
fn a_new_generation_changes_separate_metadata_only_if_it_is_named() {
    let node = Separate::new("separate");
    let (dir, data) = (&node.dir, &node.data);
    let snapshot = dir.join("snapshot");
    let written = export(data, &snapshot, &[]);
    assert!(written.status.success(), "{}", stderr(&written));
    let bundle = dir.join("bundle");
    let voters = ["--voters", "1"];
    node.refuses("prepare", &["--force"], &|data, extra| {
        prepare(data, &snapshot, &bundle, &[&voters, extra].concat())
    });
    assert!(!bundle.exists());

    // The node itself goes on once somebody has said that it is meant.
    let named = ["--meta-dir", text(&node.meta)];
    let made = prepare(data, &snapshot, &bundle, &[voters, named].concat());
    assert!(made.status.success(), "{}", stderr(&made));
    node.refuses("install", &["--force"], &|data, extra| {
        install(data, &bundle, extra)
    });
    let installed = install(data, &bundle, &named);
    assert!(installed.status.success(), "{}", stderr(&installed));
    let registry = PathBuf::from(told(&installed, "registry"));
    assert_eq!(registry.parent(), Some(&*node.meta));
    assert_eq!(told(&installed, "generation"), told(&made, "generation"));

    // Without separate metadata there is none to name.
    let (plain, snapshot) = exported(dir, "plain");
    let before = listing(&plain);
    let bundle = dir.join("plain.bundle");
    let args = [voters, ["--meta-dir", text(&node.other)]].concat();
    let output = prepare(&plain, &snapshot, &bundle, &args);
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    assert!(stderr(&output).contains("conflicts with"), "{output:?}");
    assert_eq!(listing(&plain), before);
    let _ = fs::remove_dir_all(dir);
}

// Whoever wants to get into a copy must not let the key into the cluster.
#[test]
fn an_admin_key_gets_into_separate_metadata_only_if_it_is_named() {
    let node = Separate::new("separate-grant");
    let key = NKeySeed::generate_user().public_key();
    node.refuses("add-admin-key", &[], &|data, extra| {
        add_admin_key(data, &key, extra)
    });
    let added = add_admin_key(&node.data, &key, &["--meta-dir", text(&node.meta)]);
    assert!(added.status.success(), "{}", stderr(&added));
    let file = PathBuf::from(told(&added, "file"));
    assert_eq!(file.parent(), Some(&*node.meta.join("grants")));
    let _ = fs::remove_dir_all(&node.dir);
}

// These two only read, and need nobody to name anything.
#[test]
fn a_look_at_separate_metadata_makes_no_file_there() {
    let node = Separate::new("separate-look");
    for data in [&node.data, &node.copy] {
        let out = node.dir.join("snapshot");
        let looks: [(&str, &dyn Fn() -> Output); 3] = [
            ("inspect", &|| inspect(data, &[])),
            ("inspect whole", &|| inspect(data, &["--verify-crc"])),
            ("export", &|| export(data, &out, &[])),
        ];
        for (what, look) in looks {
            let output = node.stays(what, look);
            assert!(output.status.success(), "{what}: {output:?}");
        }
        fs::remove_file(&out).expect("the snapshot");
    }
    let _ = fs::remove_dir_all(&node.dir);
}

#[test]
fn a_node_goes_on_in_one_new_generation_and_in_no_other() {
    let dir = scratch("recover");
    let (data, snapshot) = exported(&dir, "one");
    let (stranger, _) = exported(&dir, "two");
    let before = listing(&data);
    let refused = |output: &Output, why: &str| {
        assert_eq!(output.status.code(), Some(1), "{why}");
        assert!(stderr(output).contains(why), "{why}: {}", stderr(output));
    };

    // A plan that cannot be carried out leaves nothing behind.
    let bundle = dir.join("bundle");
    let plans: [(&[&str], &str); 3] = [
        (&["--voters", "2"], "does not know node 2"),
        (&["--voters", "1,1"], "named twice"),
        (
            &["--voters", "1", "--confirm-destroyed-voters", "1"],
            "cannot both vote and be destroyed",
        ),
    ];
    for (plan, why) in plans {
        refused(&prepare(&data, &snapshot, &bundle, plan), why);
        assert!(!bundle.exists(), "{why}");
        assert_eq!(listing(&data), before, "{why}");
    }
    let voters = ["--voters", "1"];
    refused(
        &prepare(&stranger, &snapshot, &bundle, &voters),
        "another cluster",
    );
    assert!(!bundle.exists());

    // Two bundles are two clusters. So the second one is made only by force,
    // and then the first one is refused here.
    let made = prepare(&data, &snapshot, &bundle, &voters);
    assert!(made.status.success(), "{}", stderr(&made));
    assert!(stderr(&made).contains("fewer than three voters"));
    // Whoever makes one sees whom it lets in, and what it loses.
    let key = told(&made, "key");
    assert!(key.starts_with('U') && key.ends_with(" -"), "{key}");
    assert!(key.contains("admin"), "{key}");
    assert_eq!(told(&made, "shards_losing"), "-");
    assert_eq!(told(&made, "shards_doubtful"), "-");
    let second = dir.join("second");
    refused(
        &prepare(&data, &snapshot, &second, &voters),
        "was made here",
    );
    assert!(!second.exists());
    let forced = prepare(&data, &snapshot, &second, &["--voters", "1", "--force"]);
    assert!(forced.status.success(), "{}", stderr(&forced));
    let generation = told(&forced, "generation");
    assert_ne!(generation, told(&made, "generation"));
    refused(&install(&data, &bundle, &[]), "this is another");

    // One byte is enough for a bundle that nobody installs.
    let whole = fs::read(&second).expect("the bundle");
    let garbled = dir.join("garbled");
    for at in [0, whole.len() / 2, whole.len() - 1] {
        let mut bytes = whole.clone();
        bytes[at] ^= 1;
        fs::write(&garbled, &bytes).expect("a file");
        let output = install(&data, &garbled, &[]);
        assert_eq!(output.status.code(), Some(1), "byte {at}");
    }
    refused(&install(&stranger, &second, &[]), "another cluster");

    // What an install left that was cut off is in nobody's way.
    let left = data.join(format!("registry-{generation:.8}-1"));
    fs::create_dir_all(left.join("log")).expect("a directory");
    fs::write(left.join("log").join("half"), b"half").expect("a file");
    let installed = install(&data, &second, &[]);
    assert!(installed.status.success(), "{}", stderr(&installed));
    assert_eq!(told(&installed, "generation"), generation);
    assert_eq!(told(&installed, "repeat"), "false");
    assert_eq!(told(&installed, "registry"), left.display().to_string());
    assert!(!left.join("log").join("half").exists());
    let look = inspect(&data, &[]);
    assert!(look.status.success(), "{}", stderr(&look));
    assert!(String::from_utf8_lossy(&look.stdout).contains(&generation));

    // Again it changes nothing, and nothing leads to the other one.
    let after = listing(&data);
    let again = install(&data, &second, &[]);
    assert_eq!(told(&again, "repeat"), "true");
    for force in [&[][..], &["--force"]] {
        refused(&install(&data, &bundle, force), "it is in generation");
    }
    assert_eq!(listing(&data), after);
    let _ = fs::remove_dir_all(&dir);
}
