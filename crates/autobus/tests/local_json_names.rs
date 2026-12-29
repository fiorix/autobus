//! What the commands for a node that does not run print with `--json`.
//! Scripts read these names, so none may change.

#![cfg(target_os = "linux")]

use std::path::Path;
use std::process::Command;

use autobus_nats::nkey::NKeySeed;
use serde_json::Value;

const BIN: &str = env!("CARGO_BIN_EXE_autobus");

fn run(args: &[&str], paths: &[(&str, &Path)]) -> Vec<u8> {
    let mut command = Command::new(BIN);
    command.args(args);
    for (flag, path) in paths {
        command.arg(flag).arg(path);
    }
    let output = command.output().expect("it runs");
    assert!(output.status.success(), "{args:?}: {output:?}");
    output.stdout
}

fn local(args: &[&str], paths: &[(&str, &Path)]) -> Value {
    let args = [&["--json", "local"], args].concat();
    serde_json::from_slice(&run(&args, paths)).expect("one object")
}

// In the order of the alphabet.
fn names(json: &Value) -> Vec<&str> {
    let object = json.as_object().expect("an object");
    let mut names: Vec<_> = object.keys().map(String::as_str).collect();
    names.sort_unstable();
    names
}

#[test]
fn what_the_commands_for_a_node_that_does_not_run_print() {
    let dir = tempfile::tempdir().expect("a directory");
    let path = |name: &str| dir.path().join(name);
    let (data, snapshot, bundle) = (path("data"), path("snapshot"), path("bundle"));
    run(
        &[
            "init",
            "--allow-unsafe-fs",
            "--advertise=ws://127.0.0.1:7422",
            "--shards=1",
            "--replication=1",
        ],
        &[("--data", &data), ("--admin-key-out", &path("admin"))],
    );

    let exported = local(
        &["snapshot-export"],
        &[("--data", &data), ("--out", &snapshot)],
    );
    let known = [
        "file",
        "generation",
        "node",
        "slot",
        "state_sha256",
        "whole",
    ];
    assert_eq!(names(&exported), known);

    let prepared = local(
        &["recover-cluster", "prepare", "--voters=1"],
        &[
            ("--data", &data),
            ("--snapshot", &snapshot),
            ("--out", &bundle),
        ],
    );
    let known = [
        "blocked",
        "file",
        "generation",
        "keys",
        "old_voters",
        "others",
        "shards_doubtful",
        "shards_losing",
        "slot",
        "source_generation",
        "whole",
    ];
    assert_eq!(names(&prepared), known);
    assert_eq!(names(&prepared["keys"][0]), ["key", "name", "permissions"]);

    let installed = local(
        &["recover-cluster", "install"],
        &[("--data", &data), ("--bundle", &bundle)],
    );
    let known = ["generation", "node", "registry", "repeat", "replica"];
    assert_eq!(names(&installed), known);

    let key = NKeySeed::generate_user().public_key();
    let granted = local(&["add-admin-key", "--pubkey", &key], &[("--data", &data)]);
    let known = ["file", "grant_id", "node", "pubkey", "state"];
    assert_eq!(names(&granted), known);
    assert_eq!(granted["state"], "pending");
}
