//! What `pub --json` prints. Scripts read these names, so none may change.

use serde_json::json;

use super::*;

#[test]
fn the_answer_to_a_publish() {
    let output = PubJsonOutput {
        stream: "s",
        seq: 1,
        cursor: "c",
        duplicate: true,
    };
    assert_eq!(
        serde_json::to_value(output).expect("JSON"),
        json!({ "stream": "s", "seq": 1, "cursor": "c", "duplicate": true })
    );
}
