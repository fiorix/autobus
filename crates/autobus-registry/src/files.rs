//! The file operations the registry log is built from.
//!
//! They are kept this small so that tests can fail any one of them and cut
//! the power after any one of them.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::PathBuf;

/// Files of one directory. Nothing is durable before the sync that covers
/// it: [`sync`](Self::sync) for content, [`sync_dir`](Self::sync_dir) for
/// names.
pub(crate) trait Files {
    /// The content of `name`, or `None` if there is no such file.
    fn read(&mut self, name: &'static str) -> io::Result<Option<Vec<u8>>>;
    /// Creates or empties `name` and writes `parts` one after the other.
    fn create(&mut self, name: &'static str, parts: &[&[u8]]) -> io::Result<()>;
    /// Writes `bytes` at the end of `name`.
    fn append(&mut self, name: &'static str, bytes: &[u8]) -> io::Result<()>;
    /// Replaces the bytes of `name` from `at` on by `bytes`.
    fn write_at(&mut self, name: &'static str, at: u64, bytes: &[u8]) -> io::Result<()>;
    fn sync(&mut self, name: &'static str) -> io::Result<()>;
    /// Replaces `to` with `from`.
    fn rename(&mut self, from: &'static str, to: &'static str) -> io::Result<()>;
    fn sync_dir(&mut self) -> io::Result<()>;
}

/// A directory of the local filesystem.
#[derive(Debug)]
pub(crate) struct Directory {
    path: PathBuf,
    /// Files written before. Every slot writes to the same two.
    open: BTreeMap<&'static str, File>,
}

impl Directory {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            open: BTreeMap::new(),
        }
    }

    fn file(&mut self, name: &'static str) -> io::Result<&mut File> {
        Ok(match self.open.entry(name) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let path = self.path.join(name);
                entry.insert(OpenOptions::new().write(true).open(path)?)
            }
        })
    }

    fn write(&mut self, name: &'static str, at: SeekFrom, bytes: &[u8]) -> io::Result<()> {
        let file = self.file(name)?;
        file.seek(at)?;
        file.write_all(bytes)
    }
}

impl Files for Directory {
    fn read(&mut self, name: &'static str) -> io::Result<Option<Vec<u8>>> {
        match fs::read(self.path.join(name)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn create(&mut self, name: &'static str, parts: &[&[u8]]) -> io::Result<()> {
        let mut file = File::create(self.path.join(name))?;
        for part in parts {
            file.write_all(part)?;
        }
        self.open.insert(name, file);
        Ok(())
    }

    fn append(&mut self, name: &'static str, bytes: &[u8]) -> io::Result<()> {
        self.write(name, SeekFrom::End(0), bytes)
    }

    fn write_at(&mut self, name: &'static str, at: u64, bytes: &[u8]) -> io::Result<()> {
        self.write(name, SeekFrom::Start(at), bytes)
    }

    fn sync(&mut self, name: &'static str) -> io::Result<()> {
        self.file(name)?.sync_data()
    }

    fn rename(&mut self, from: &'static str, to: &'static str) -> io::Result<()> {
        self.open.remove(from);
        self.open.remove(to);
        fs::rename(self.path.join(from), self.path.join(to))
    }

    fn sync_dir(&mut self) -> io::Result<()> {
        File::open(&self.path)?.sync_all()
    }
}
