//! What `read` prints as lines of JSON. Scripts read these names and words, so
//! none may change.

use autobus_core::id::GenerationId;
use serde_json::{Value, json, to_value};

use super::*;

#[test]
fn a_record_and_a_gap() {
    let record = JsonlRecord {
        kind: "record",
        subject: "q",
        cursor: "c".into(),
        seq: 1,
        timestamp: "t",
        msg_id: Some("m"),
        headers: vec![("a", "b")],
        data: Some("text"),
        data_base64: Some("dA==".into()),
    };
    assert_eq!(
        to_value(record).expect("JSON"),
        json!({
            "type": "record",
            "subject": "q",
            "cursor": "c",
            "seq": 1,
            "timestamp": "t",
            "msg_id": "m",
            "headers": [["a", "b"]],
            "data": "text",
            "data_base64": "dA==",
        })
    );
    let gap = JsonlGap {
        kind: "gap",
        gap: "loss",
        next_after: "c".into(),
        reason: Some("why"),
    };
    assert_eq!(
        to_value(gap).expect("JSON"),
        json!({ "type": "gap", "gap": "loss", "next_after": "c", "reason": "why" })
    );
}

#[test]
fn the_kinds_of_gaps() {
    // One that is new does not compile here, and belongs into both places.
    let known = |kind| match kind {
        GapKind::Loss => "loss",
        GapKind::Trimmed => "trimmed",
    };
    for kind in [GapKind::Loss, GapKind::Trimmed] {
        let gap = VerifiedGap {
            kind,
            next_after: Cursor::GenerationStart(GenerationId([0xab; 16])),
            reason: None,
        };
        let mut line = Vec::new();
        emit_gap(&mut line, &gap, OutputFormat::Jsonl).expect("written");
        let line: Value = serde_json::from_slice(&line).expect("JSON");
        assert_eq!(line["type"], "gap");
        assert_eq!(line["gap"], known(kind));
    }
}
