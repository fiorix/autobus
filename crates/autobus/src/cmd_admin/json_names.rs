//! What the commands print with `--json` where that is not the answer of the
//! node as it came, and the file of a plan. The scripts of others read these
//! names, so none may change. An output that is new gets an example as well.

use serde_json::{from_value, json, to_value};

use super::*;

#[test]
fn small_outputs() {
    let key = KeyGenJsonOutput {
        public_key: "UA".into(),
        out: "file".into(),
    };
    assert_eq!(
        to_value(key).expect("JSON"),
        json!({ "public_key": "UA", "out": "file" })
    );
    let token = TokenCreateJsonOutput {
        token: "secret".into(),
        token_id: "id".into(),
        expires_ms: 1,
        uses: 2,
        roles: vec!["storage".into()],
    };
    assert_eq!(
        to_value(token).expect("JSON"),
        json!({
            "token": "secret",
            "token_id": "id",
            "expires_ms": 1,
            "uses": 2,
            "roles": ["storage"],
        })
    );
    let settings = ClusterSettingsInfo::from(&Settings::default());
    let known = json!({ "configured_slot": 1, "settings": settings });
    let config = ConfigGetJsonOutput {
        configured_slot: 1,
        settings,
    };
    assert_eq!(to_value(config).expect("JSON"), known);
}

#[test]
fn outputs_around_the_answer_of_a_node() {
    let mut answer = json!({ "dry_run": true, "node": 1, "expect": 2, "changed_slot": 3 });
    let drain = NodeDrainJsonOutput {
        response: from_value(answer.clone()).expect("an answer"),
        shards_to_give_up: Some(4),
    };
    let block = NodeBlockJsonOutput {
        response: from_value(answer.clone()).expect("an answer"),
        voter: true,
        note: Some("why".into()),
    };
    answer["shards_to_give_up"] = 4.into();
    assert_eq!(to_value(drain).expect("JSON"), answer);
    assert_eq!(
        to_value(block).expect("JSON"),
        json!({
            "dry_run": true,
            "node": 1,
            "expect": 2,
            "changed_slot": 3,
            "voter": true,
            "note": "why",
        })
    );

    let mut node = json!({
        "node_id": 1,
        "replica_id": 2,
        "previous_replica": 3,
        "key": "NA",
        "url": "ws://a",
        "zone": "z",
        "roles": ["storage"],
        "weight": 4,
        "state": "active",
        "changed_slot": 5,
        "full": true,
        "draining": true,
        "shards_to_give_up": 6,
        "up": true,
        "boot_slot": 7,
        "binary_version": "1.2.3",
        "max_cluster_version": 8,
        "stopped": true,
        "compared": true,
        "lacking_epochs": 9,
        "voter": true,
        "suspected_by": [
            { "reporter_node_id": 10, "reporter": "1.2", "seq": 11, "failed_paths": ["probe"] },
        ],
        "banned": ["1.3"],
        "destroyed": true,
    });
    let info = NodeInfoJsonOutput {
        applied_slot: 12,
        node: from_value(node.clone()).expect("a node"),
        sequencer_shards: 13,
        replica_shards: 14,
    };
    node["applied_slot"] = 12.into();
    node["sequencer_shards"] = 13.into();
    node["replica_shards"] = 14.into();
    assert_eq!(to_value(info).expect("JSON"), node);
}

#[test]
fn the_state_of_an_upgrade() {
    let upgrade = ClusterUpgradeFinalizeJsonOutput {
        dry_run: true,
        current_version: 1,
        target_version: 2,
        changed: true,
        nodes: vec![UpgradeNodeJsonOutput {
            node: 3,
            state: "active".into(),
            up: true,
            binary_version: Some("1.2.3".into()),
            max_cluster_version: Some(4),
            counts: true,
            blocking: true,
        }],
    };
    assert_eq!(
        to_value(upgrade).expect("JSON"),
        json!({
            "dry_run": true,
            "current_version": 1,
            "target_version": 2,
            "changed": true,
            "nodes": [{
                "node": 3,
                "state": "active",
                "up": true,
                "binary_version": "1.2.3",
                "max_cluster_version": 4,
                "counts": true,
                "blocking": true,
            }],
        })
    );
}

// Somebody makes it, looks at it and hands it in later, maybe with another
// version of this program.
#[test]
fn the_file_of_a_plan() {
    let range = |first, last| OffsetRangeInfo { first, last };
    let lost = |first, last| LossRangeInfo { first, last };
    let plan = ForceEndPlanFile {
        plan_version: FORCE_END_PLAN_VERSION,
        cluster_id: "c".into(),
        applied_slot: 1,
        destroyed_node: "2".into(),
        entries: vec![ForceEndPlanFileEntry {
            request_id: "r".into(),
            generation: "g".into(),
            shard: 3,
            epoch: 4,
            expected_state: "decided".into(),
            decision_version: Some(5),
            decided_end: Some(6),
            reviewed: Some(ReviewedEndInfo {
                end: 7,
                losses: vec![lost(8, Some(9))],
            }),
            loss_range: Some(range(10, 11)),
            surviving_ranges: vec![range(12, 13)],
            proposed_losses: vec![lost(14, None)],
            gone: vec!["2".into()],
            notes: vec!["look".into()],
        }],
        excluded: vec![ForceEndPlanExcluded {
            generation: "g".into(),
            shard: 15,
            epoch: 16,
            phase: "fenced".into(),
            reason: "no_fence".into(),
            detail: "why".into(),
        }],
    };
    let known = json!({
        "plan_version": 1,
        "cluster_id": "c",
        "applied_slot": 1,
        "destroyed_node": "2",
        "entries": [{
            "request_id": "r",
            "generation": "g",
            "shard": 3,
            "epoch": 4,
            "expected_state": "decided",
            "decision_version": 5,
            "decided_end": 6,
            "reviewed": { "end": 7, "losses": [{ "first": 8, "last": 9 }] },
            "loss_range": { "first": 10, "last": 11 },
            "surviving_ranges": [{ "first": 12, "last": 13 }],
            "proposed_losses": [{ "first": 14 }],
            "gone": ["2"],
            "notes": ["look"],
        }],
        "excluded": [{
            "generation": "g",
            "shard": 15,
            "epoch": 16,
            "phase": "fenced",
            "reason": "no_fence",
            "detail": "why",
        }],
    });
    assert_eq!(to_value(&plan).expect("JSON"), known);
    let read = parse_force_end_plan_file(known.to_string().as_bytes());
    assert_eq!(read, Ok(plan.clone()));

    for phase in ["closing", "fenced", "decided", "recovered"] {
        let mut plan = plan.clone();
        plan.cluster_id = "ab".repeat(16);
        plan.destroyed_node = format!("{}:2:1", "ab".repeat(16));
        plan.entries.clear();
        plan.excluded[0].generation = "ab".repeat(16);
        plan.excluded[0].phase = phase.into();
        let checked = validate_force_end_plan_file(&plan);
        assert!(checked.is_ok(), "{phase}: {:?}", checked.err());
    }
}

#[test]
fn the_report_on_a_plan() {
    let report = ForceEndPlanApplyReport {
        cluster_id: "c".into(),
        destroyed_node: "1".into(),
        total: 2,
        applied: 3,
        skipped: 4,
        failed: 5,
        outcomes: vec![ForceEndPlanItemOutcome {
            request_id: "r".into(),
            generation: "g".into(),
            shard: 6,
            epoch: 7,
            expected_state: "decided".into(),
            decision_version: Some(8),
            status: "applied".into(),
            resulting_phase: Some("recovered".into()),
            resulting_version: Some(9),
            detail: "how".into(),
        }],
    };
    assert_eq!(
        to_value(report).expect("JSON"),
        json!({
            "cluster_id": "c",
            "destroyed_node": "1",
            "total": 2,
            "applied": 3,
            "skipped": 4,
            "failed": 5,
            "outcomes": [{
                "request_id": "r",
                "generation": "g",
                "shard": 6,
                "epoch": 7,
                "expected_state": "decided",
                "decision_version": 8,
                "status": "applied",
                "resulting_phase": "recovered",
                "resulting_version": 9,
                "detail": "how",
            }],
        })
    );
}
