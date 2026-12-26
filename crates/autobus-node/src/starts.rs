//! The starts of a node that its store may not know of.
//!
//! The registry has the last boot of each node, and a store has the last one
//! that it began. If they differ, another process has run as this node since:
//! the store is a copy, or was set back, and lacks what that process
//! acknowledged. Only a node that was cut off between the two is no copy. So
//! each start leaves its nonce here right before it asks for its boot, and
//! they all go once the store has begun one, before the node takes part. If
//! they stayed, a store that was set back would pass for one that was cut off.

use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use crate::daemon::{Error, failed, hex, replace, sync_dir, unhex};

const FILE: &str = "starts";
const STAGED: &str = "starts.tmp";

// More starts in a row that got no further are not all on record. Each of them
// had reached a majority of the voters.
const KEPT: usize = 256;

/// The nonces that earlier starts of the node in `meta` left, oldest first.
pub(crate) fn read(meta: &Path) -> Result<Vec<[u8; 16]>, Error> {
    let path = meta.join(FILE);
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => String::new(),
        Err(error) => return Err(failed("read", &path, error)),
    };
    let known = text.lines().map(unhex).collect::<Option<_>>();
    known.ok_or_else(|| failed("read", &path, "it has a line that is no nonce"))
}

/// Adds `nonce`, that of the start under way.
pub(crate) fn note(meta: &Path, nonce: [u8; 16]) -> Result<(), Error> {
    let mut known = read(meta)?;
    known.drain(..(known.len() + 1).saturating_sub(KEPT));
    known.push(nonce);
    let text: String = known.iter().map(|nonce| hex(nonce) + "\n").collect();
    replace(&meta.join(STAGED), &meta.join(FILE), text.as_bytes())
}

/// Forgets all starts of the node in `meta`: its store has begun a boot.
pub(crate) fn forget(meta: &Path) -> Result<(), Error> {
    let path = meta.join(FILE);
    match fs::remove_file(&path) {
        Ok(()) => sync_dir(meta),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(failed("remove", &path, error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_start_is_known_until_the_store_has_begun_a_boot() {
        let dir = std::env::temp_dir().join(format!("autobus-starts-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir(&dir).expect("a directory");
        let read = || read(&dir).expect("readable");
        let add = |nonce: u8| note(&dir, [nonce; 16]).expect("written");
        assert!(read().is_empty());
        add(1);
        add(2);
        assert_eq!(read(), [[1; 16], [2; 16]]);
        // One that was cut off while it wrote left the others as they were.
        fs::write(dir.join(STAGED), "half").expect("a file");
        add(3);
        assert_eq!(read(), [[1; 16], [2; 16], [3; 16]]);
        forget(&dir).expect("removed");
        forget(&dir).expect("nothing to remove");
        assert!(read().is_empty());

        for nonce in 0..=u8::MAX {
            add(nonce);
        }
        add(7);
        let known = read();
        assert_eq!(known.len(), KEPT);
        assert_eq!(known[0], [1; 16]);
        assert_eq!(known[KEPT - 2..], [[u8::MAX; 16], [7; 16]]);

        fs::write(dir.join(FILE), "0102\n").expect("a file");
        let error = super::read(&dir).expect_err("refused").to_string();
        assert!(error.contains("no nonce"), "{error}");
        let _ = fs::remove_dir_all(&dir);
    }
}
