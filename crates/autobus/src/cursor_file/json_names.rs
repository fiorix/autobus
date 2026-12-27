//! The file that a reader goes on from. Another version of this program can
//! have written it, so no name in it may change.

use autobus_core::id::{Epoch, GenerationId, Offset};
use serde_json::{Value, json};

use super::*;

#[test]
fn a_cursor_file() {
    let dir = tempfile::tempdir().expect("a directory");
    let path = dir.path().join("cursor");
    let queue = QueueName::new("q").expect("valid");
    let cursor = Cursor::At {
        generation: GenerationId([0xab; 16]),
        epoch: Epoch::FIRST,
        offset: Offset::new(2).expect("valid"),
    };
    let known = json!({
        "version": 1,
        "cluster_id": "c",
        "queue": "q",
        "cursor": "abababababababababababababababab:1:2",
    });
    save_cursor_file(&path, "c", &queue, cursor).expect("written");
    let written = fs::read(&path).expect("readable");
    let written: Value = serde_json::from_slice(&written).expect("JSON");
    assert_eq!(written, known);
    fs::write(&path, known.to_string()).expect("written");
    let read = load_cursor_file(&path, "c", &queue).expect("it fits");
    assert_eq!(read, Some(cursor));
}
