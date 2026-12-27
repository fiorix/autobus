//! The words in the report on a plan, and the refusals by which an entry of
//! one is skipped. Scripts read the first, and nodes of other versions send
//! the second, so none may change.

#[path = "../../autobus-nats/tests/common/stub.rs"]
mod stub;

use std::collections::BTreeSet;
use std::fs;
use std::process::Command;
use std::sync::Arc;

use autobus_core::id::{
    ClientKey, ClusterId, Epoch, GenerationId, NodeId, Offset, Permissions, ReplicaId, Slot,
};
use autobus_core::position::LogPoint;
use autobus_core::registry::{
    Applied, ClusterView, KeyView, Phase, RegistryView, Rejected, ReviewedEnd, Settings,
};
use autobus_nats::{NKeySeed, Server, ServerConfig};
use serde_json::{Value, json};
use stub::{StubBackend, plain_node};

const CLUSTER: ClusterId = ClusterId([1; 16]);
const GENERATION: GenerationId = GenerationId([2; 16]);

// A cluster of one node, and that one is down.
fn state(admin: ClientKey) -> RegistryView {
    let known = KeyView {
        permissions: Permissions::ALL,
        name: None,
        by: None,
        changed: Slot(1),
    };
    let mut node = plain_node(3);
    node.up = false;
    RegistryView {
        applied: Slot(3),
        time_ms: 1,
        tick_seq: 1,
        cluster: Arc::new(ClusterView {
            cluster_id: CLUSTER,
            cluster_version: 1,
            generations: vec![GENERATION],
            begins: vec![Slot(0)],
            destroyed: BTreeSet::new(),
            admins_only: false,
            shard_count: 8,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(1)],
            elected: Slot(1),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new([(NodeId(3), node)].into()),
        keys: Arc::new([(admin, known)].into()),
        tokens: Arc::default(),
        shards: Vec::new(),
    }
}

#[tokio::test]
async fn what_became_of_each_entry_of_a_plan() {
    let answers = [
        (
            Ok(Applied::ForceEnd {
                version: 1,
                losses: Vec::new(),
            }),
            "applied",
        ),
        (Err(Rejected::UnknownEpoch), "skipped"),
        (
            Err(Rejected::WrongState {
                phase: Phase::Decided,
                version: Some(1),
            }),
            "skipped",
        ),
        (
            Err(Rejected::ReviewChanged {
                now: ReviewedEnd {
                    end: Offset::ZERO,
                    losses: Vec::new(),
                },
            }),
            "skipped",
        ),
        (
            Err(Rejected::Trimmed {
                floor: LogPoint {
                    generation: GENERATION,
                    epoch: Epoch::FIRST,
                    offset: Offset::ZERO,
                },
            }),
            "skipped",
        ),
        (Err(Rejected::Exhausted), "failed"),
        // Nothing after this one is tried.
        (Err(Rejected::NotPermitted), "failed"),
    ];
    let backend = StubBackend::new(CLUSTER, GENERATION);
    let admin = NKeySeed::generate_user();
    backend.grant_key(admin.client_key(), Permissions::ALL);
    backend.set_registry_view(Some(Arc::new(state(admin.client_key()))));
    let mut entries = Vec::new();
    for (shard, (answer, _)) in answers.iter().enumerate() {
        backend.script_admin(Ok(answer.clone()));
        entries.push(json!({
            "request_id": format!("{shard:032x}"),
            "generation": GENERATION.to_string(),
            "shard": shard,
            "epoch": 1,
            "expected_state": "fenced",
            "reviewed": { "end": 0, "losses": [{ "first": 1 }] },
            "surviving_ranges": [],
            "proposed_losses": [{ "first": 1 }],
            "gone": [format!("{GENERATION}:3:1")],
        }));
    }
    let dir = tempfile::tempdir().expect("a directory");
    let (key, plan) = (dir.path().join("admin.nk"), dir.path().join("plan.json"));
    fs::write(&key, admin.seed_string()).expect("written");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&key, fs::Permissions::from_mode(0o600)).expect("its own");
    }
    let contents = json!({
        "plan_version": 1,
        "cluster_id": CLUSTER.to_string(),
        "applied_slot": 3,
        "destroyed_node": format!("{GENERATION}:3:1"),
        "entries": entries,
    });
    fs::write(&plan, contents.to_string()).expect("written");

    let any = "127.0.0.1:0".parse().expect("an address");
    let server = Server::bind(any, backend, ServerConfig::default()).await;
    let (server, handle) = server.expect("a server");
    let url = format!("ws://{}", handle.local_addr());
    let server = tokio::spawn(server.run());
    let run = move || {
        Command::new(env!("CARGO_BIN_EXE_autobus"))
            .args(["--json", "--server", &url, "--key"])
            .arg(key)
            .args(["shard", "force-end", "--accept-loss", "--plan"])
            .arg(plan)
            .output()
    };
    let output = tokio::task::spawn_blocking(run).await;
    let output = output.expect("no panic").expect("it runs");
    server.abort();

    let report: Value = serde_json::from_slice(&output.stdout)
        .unwrap_or_else(|error| panic!("{error}: {output:?}"));
    let outcomes = report["outcomes"].as_array().expect("outcomes");
    assert_eq!(outcomes.len(), answers.len(), "{report}");
    for (outcome, (answer, known)) in outcomes.iter().zip(&answers) {
        assert_eq!(outcome["status"], *known, "{answer:?}: {outcome}");
    }
}
