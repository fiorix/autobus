//! Crash-safe JSON cursor file scoped to a cluster and queue.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use autobus_core::position::Cursor;
use autobus_core::queue::QueueName;
use serde::{Deserialize, Serialize};

const CURSOR_FILE_VERSION: u32 = 1;

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
struct CursorFileData {
    version: u32,
    cluster_id: String,
    queue: String,
    cursor: String,
}

/// Failure loading or validating a `--cursor-file`.
#[derive(Debug)]
pub enum CursorFileError {
    /// Invalid file content, schema version, cursor syntax or scope mismatch.
    Invalid(String),
    /// Filesystem I/O failure.
    Io(io::Error),
}

impl fmt::Display for CursorFileError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid(msg) => f.write_str(msg),
            Self::Io(err) => err.fmt(f),
        }
    }
}

impl std::error::Error for CursorFileError {}

/// Loads a cursor file if it exists, checking that its schema version,
/// `cluster_id` and `queue` match strictly.
pub fn load_cursor_file(
    path: &Path,
    expected_cluster_id: &str,
    expected_queue: &QueueName,
) -> Result<Option<Cursor>, CursorFileError> {
    if expected_cluster_id.is_empty() {
        return Err(CursorFileError::Invalid(
            "cannot validate cursor file without a cluster_id".into(),
        ));
    }
    let raw = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(CursorFileError::Io(err)),
    };
    let data: CursorFileData = serde_json::from_str(&raw).map_err(|e| {
        CursorFileError::Invalid(format!("invalid cursor file {}: {e}", path.display()))
    })?;
    if data.version != CURSOR_FILE_VERSION {
        return Err(CursorFileError::Invalid(format!(
            "unsupported cursor file version {} in {}",
            data.version,
            path.display()
        )));
    }
    if data.queue != expected_queue.as_str() {
        return Err(CursorFileError::Invalid(format!(
            "cursor file {} belongs to queue {:?}, not {:?}",
            path.display(),
            data.queue,
            expected_queue.as_str()
        )));
    }
    if data.cluster_id.is_empty() || data.cluster_id != expected_cluster_id {
        return Err(CursorFileError::Invalid(format!(
            "cursor file {} belongs to cluster {:?}, not {:?}",
            path.display(),
            data.cluster_id,
            expected_cluster_id
        )));
    }
    let cursor: Cursor = data.cursor.parse().map_err(|_| {
        CursorFileError::Invalid(format!(
            "malformed cursor {:?} in {}",
            data.cursor,
            path.display()
        ))
    })?;
    Ok(Some(cursor))
}

/// Atomically replaces `path` with a synced temporary file, rename and parent
/// directory sync. Refuses to write without a non-empty `cluster_id`.
pub fn save_cursor_file(
    path: &Path,
    cluster_id: &str,
    queue: &QueueName,
    cursor: Cursor,
) -> io::Result<()> {
    if cluster_id.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cannot save cursor file without a cluster_id",
        ));
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let data = CursorFileData {
        version: CURSOR_FILE_VERSION,
        cluster_id: cluster_id.to_owned(),
        queue: queue.as_str().to_owned(),
        cursor: cursor.to_string(),
    };
    let mut encoded =
        serde_json::to_vec(&data).map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    encoded.push(b'\n');

    let tmp_path = unique_temp_path(parent);
    let write_res = (|| -> io::Result<()> {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&tmp_path)?;
        file.write_all(&encoded)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp_path, path)?;
        let dir = File::open(parent)?;
        dir.sync_all()?;
        Ok(())
    })();

    if write_res.is_err() {
        let _ = fs::remove_file(&tmp_path);
    }
    write_res
}

fn unique_temp_path(parent: &Path) -> PathBuf {
    let mut rand_bytes = [0u8; 8];
    let _ = getrandom::fill(&mut rand_bytes);
    let suffix = u64::from_le_bytes(rand_bytes);
    parent.join(format!(
        ".autobus-cursor-{}-{suffix:016x}.tmp",
        std::process::id()
    ))
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{Epoch, GenerationId, Offset};
    use tempfile::tempdir;

    use super::*;

    #[test]
    fn saves_replaces_and_validates_scope() {
        let dir = tempdir().expect("tempdir");
        let path = dir.path().join("orders.cursor");
        let queue = QueueName::new("orders").expect("valid");
        let gen_id = GenerationId([0xab; 16]);
        let c1 = Cursor::At {
            generation: gen_id,
            epoch: Epoch::new(1).expect("epoch"),
            offset: Offset::new(10).expect("offset"),
        };
        let c2 = Cursor::At {
            generation: gen_id,
            epoch: Epoch::new(1).expect("epoch"),
            offset: Offset::new(25).expect("offset"),
        };

        assert_eq!(
            load_cursor_file(&path, "c1", &queue).expect("missing"),
            None
        );

        // Empty cluster_id is refused.
        assert!(save_cursor_file(&path, "", &queue, c1).is_err());

        save_cursor_file(&path, "c1", &queue, c1).expect("save c1");
        assert_eq!(
            load_cursor_file(&path, "c1", &queue).expect("load"),
            Some(c1)
        );

        save_cursor_file(&path, "c1", &queue, c2).expect("replace c2");
        assert_eq!(
            load_cursor_file(&path, "c1", &queue).expect("load"),
            Some(c2)
        );

        // Wrong queue or cluster must fail validation.
        let other_q = QueueName::new("payments").expect("valid");
        assert!(matches!(
            load_cursor_file(&path, "c1", &other_q),
            Err(CursorFileError::Invalid(_))
        ));
        assert!(matches!(
            load_cursor_file(&path, "c2", &queue),
            Err(CursorFileError::Invalid(_))
        ));

        // No leftover temp files.
        let count = fs::read_dir(dir.path()).expect("dir").count();
        assert_eq!(count, 1);
    }
}
