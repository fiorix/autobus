//! The starts of a node that its store may not know of.
//!
//! The registry has the last boot of each node, and a store has the last one
//! that it began. If they differ, another process has run as this node since:
//! the store is a copy, or was set back, and lacks what that process
//! acknowledged. Only a node that was cut off between the two is no copy. So
//! each start leaves its nonce here right before it asks for its boot, and
//! they all go once the store has begun one, before the node takes part. If
//! they stayed, a store that was set back would pass for one that was cut off.
//!
//! This file outlives a backup that is unpacked over the directory. So beside
//! each nonce is the last boot that the store knew of, and the start excuses
//! only a store that still knows of that one as the last.

use std::fs;
use std::io::ErrorKind;
use std::path::Path;

use autobus_core::id::{Incarnation, Slot};

use crate::core::Start;
use crate::daemon::{Error, failed, hex, replace, sync_dir, unhex};

const FILE: &str = "starts";
const STAGED: &str = "starts.tmp";

// More starts in a row that got no further are not all on record. Each of them
// had reached a majority of the voters.
const KEPT: usize = 256;

// What stands for the last boot of a store that has begun none.
const NONE: &str = "none";

/// What earlier starts of the node in `meta` left, oldest first.
pub(crate) fn read(meta: &Path) -> Result<Vec<Start>, Error> {
    let path = meta.join(FILE);
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => String::new(),
        Err(error) => return Err(failed("read", &path, error)),
    };
    let known = text.lines().map(parse).collect::<Option<_>>();
    known.ok_or_else(|| {
        let why = "it has a line that is no start. This file lists the starts of the node that were \
                   cut off before its store knew of them, and no record is lost if it is deleted. \
                   The node then goes on, unless its last start was one of those: the cluster \
                   takes it for a copy of itself in that case, and a new node has to join in its \
                   place";
        failed("read", &path, why)
    })
}

/// Whether `nonce` is that of an earlier start of the node in `meta` with this
/// very store, whose last boot is `last`.
pub(crate) fn has(meta: &Path, last: Option<Incarnation>, nonce: [u8; 16]) -> Result<bool, Error> {
    let after = last.map(|boot| boot.boot_slot);
    Ok(read(meta)?.contains(&Start { after, nonce }))
}

/// Adds `start`, the one under way.
pub(crate) fn note(meta: &Path, start: Start) -> Result<(), Error> {
    // Those of another store stay: it can be put back.
    let mut known = read(meta)?;
    known.drain(..(known.len() + 1).saturating_sub(KEPT));
    known.push(start);
    let text: String = known.iter().map(line).collect();
    replace(&meta.join(STAGED), &meta.join(FILE), text.as_bytes())
}

fn line(start: &Start) -> String {
    let after = start.after.map(|slot| slot.0.to_string());
    let after = after.as_deref().unwrap_or(NONE);
    format!("{after} {}\n", hex(&start.nonce))
}

fn parse(line: &str) -> Option<Start> {
    let (after, nonce) = line.split_once(' ')?;
    let after = match after {
        NONE => None,
        slot => Some(Slot(slot.parse().ok()?)),
    };
    let nonce = unhex(nonce)?;
    Some(Start { after, nonce })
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
    use autobus_core::id::{GenerationId, NodeId};

    use super::*;

    #[test]
    fn a_start_is_known_until_the_store_has_begun_a_boot() {
        let dir = std::env::temp_dir().join(format!("autobus-starts-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir(&dir).expect("a directory");
        let start = |after: Option<u64>, nonce: u8| Start {
            after: after.map(Slot),
            nonce: [nonce; 16],
        };
        let read = || read(&dir).expect("readable");
        let add = |nonce: u8| note(&dir, start(Some(9), nonce)).expect("written");
        assert!(read().is_empty());
        note(&dir, start(None, 1)).expect("written");
        add(2);
        assert_eq!(read(), [start(None, 1), start(Some(9), 2)]);
        // Each is one of the store that it began with, and of no other.
        let has = |last: Option<u64>, nonce: u8| {
            let last = last.map(|slot| Incarnation {
                generation: GenerationId([9; 16]),
                node: NodeId(1),
                boot_slot: Slot(slot),
            });
            super::has(&dir, last, [nonce; 16]).expect("readable")
        };
        assert!(has(None, 1) && has(Some(9), 2));
        assert!(!has(Some(9), 1) && !has(None, 2) && !has(Some(8), 2) && !has(Some(9), 3));
        // One that was cut off while it wrote left the others as they were.
        fs::write(dir.join(STAGED), "half").expect("a file");
        add(3);
        let three = [start(None, 1), start(Some(9), 2), start(Some(9), 3)];
        assert_eq!(read(), three);
        forget(&dir).expect("removed");
        forget(&dir).expect("nothing to remove");
        assert!(read().is_empty());

        for nonce in 0..=u8::MAX {
            add(nonce);
        }
        add(7);
        let known = read();
        assert_eq!(known.len(), KEPT);
        assert_eq!(known[0], start(Some(9), 1));
        let last = [start(Some(9), u8::MAX), start(Some(9), 7)];
        assert_eq!(known[KEPT - 2..], last);

        let nonce = hex(&[7; 16]);
        for bad in [
            "9 0102",
            &nonce,
            &format!("x {nonce}"),
            &format!(" {nonce}"),
        ] {
            fs::write(dir.join(FILE), format!("{bad}\n")).expect("a file");
            let error = super::read(&dir).expect_err("refused").to_string();
            assert!(error.contains("no start"), "{bad}: {error}");
            // Whoever reads that has to find the file and know what to do.
            let path = dir.join(FILE).display().to_string();
            assert!(error.contains(&path), "{error}");
            assert!(error.contains("if it is deleted"), "{error}");
        }
        let _ = fs::remove_dir_all(&dir);
    }
}
