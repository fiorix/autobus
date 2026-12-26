//! The starts of a node that its store may not know of.
//!
//! The registry has the last boot of each node, and a store has the last one
//! that it began. If they differ, another process has run as this node since:
//! the store is a copy, or was set back, and lacks what that process
//! acknowledged. Only a node that was cut off between the two is no copy. So
//! each start leaves its nonce here before it asks for its boot, and they all
//! go once the store has begun one. If they stayed, a store that was set back
//! would pass for one that was cut off.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use crate::daemon::{Error, failed, hex, replace, sync_dir, unhex};

const FILE: &str = "starts";
const STAGED: &str = "starts.tmp";

// More starts in a row that never got so far are not all still on their way.
const KEPT: usize = 256;

pub(crate) struct Starts {
    dir: PathBuf,
    known: Vec<[u8; 16]>,
}

impl Starts {
    /// Reads what earlier starts of the node in `meta` left.
    pub(crate) fn read(meta: &Path) -> Result<Self, Error> {
        let path = meta.join(FILE);
        let text = match fs::read_to_string(&path) {
            Ok(text) => text,
            Err(error) if error.kind() == ErrorKind::NotFound => String::new(),
            Err(error) => return Err(failed("read", &path, error)),
        };
        let known = text.lines().map(unhex).collect::<Option<_>>();
        Ok(Self {
            dir: meta.to_owned(),
            known: known.ok_or_else(|| failed("read", &path, "it has a line that is no nonce"))?,
        })
    }

    /// Adds `nonce`, that of this start, and returns those before it.
    pub(crate) fn add(mut self, nonce: [u8; 16]) -> Result<Vec<[u8; 16]>, Error> {
        let excess = (self.known.len() + 1).saturating_sub(KEPT);
        self.known.drain(..excess);
        let all = self.known.iter().chain([&nonce]);
        let text: String = all.map(|nonce| hex(nonce) + "\n").collect();
        let path = self.dir.join(FILE);
        replace(&self.dir.join(STAGED), &path, text.as_bytes())?;
        Ok(self.known)
    }
}

/// Forgets all starts of the node in `meta`: its store has begun a boot.
pub(crate) fn settle(meta: &Path) -> Result<(), Error> {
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
        let add = |nonce: u8| {
            let starts = Starts::read(&dir).expect("readable");
            starts.add([nonce; 16]).expect("written")
        };
        assert!(add(1).is_empty());
        assert_eq!(add(2), [[1; 16]]);
        // One that was cut off while it wrote left the others as they were.
        fs::write(dir.join(STAGED), "half").expect("a file");
        assert_eq!(add(3), [[1; 16], [2; 16]]);
        settle(&dir).expect("removed");
        settle(&dir).expect("nothing to remove");
        assert!(add(4).is_empty());

        for nonce in 0..=u8::MAX {
            add(nonce);
        }
        let known = add(7);
        assert_eq!(known.len(), KEPT - 1);
        assert_eq!(known.last(), Some(&[u8::MAX; 16]));

        fs::write(dir.join(FILE), "0102\n").expect("a file");
        let error = Starts::read(&dir).err().expect("refused").to_string();
        assert!(error.contains("no nonce"), "{error}");
        let _ = fs::remove_dir_all(&dir);
    }
}
