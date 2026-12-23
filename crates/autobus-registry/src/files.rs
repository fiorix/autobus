//! The file operations the registry log is built from.
//!
//! They are kept this small so that tests can fail any one of them and cut
//! the power after any one of them.

use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom, Write};
use std::path::PathBuf;

/// Files of one directory. Nothing is durable before the sync that covers
/// it: [`sync`](Self::sync) for content, [`sync_dir`](Self::sync_dir) for
/// names.
pub(crate) trait Files {
    /// The content of `name`, or `None` if there is no such file.
    fn read(&mut self, name: &'static str) -> io::Result<Option<Vec<u8>>>;
    /// Creates or empties `name` and writes `bytes`.
    fn create(&mut self, name: &'static str, bytes: &[u8]) -> io::Result<()>;
    /// Writes `bytes` at the end of `name`.
    fn append(&mut self, name: &'static str, bytes: &[u8]) -> io::Result<()>;
    fn sync(&mut self, name: &'static str) -> io::Result<()>;
    /// Replaces `to` with `from`.
    fn rename(&mut self, from: &'static str, to: &'static str) -> io::Result<()>;
    fn sync_dir(&mut self) -> io::Result<()>;
}

/// A directory of the local filesystem.
#[derive(Debug)]
pub(crate) struct Directory {
    path: PathBuf,
    /// The file written last, kept open because nearly every operation is
    /// an append to the same log.
    open: Option<(&'static str, File)>,
}

impl Directory {
    pub fn new(path: PathBuf) -> Self {
        Self { path, open: None }
    }

    fn file(&mut self, name: &'static str) -> io::Result<&mut File> {
        let file = match self.open.take() {
            Some((open, file)) if open == name => file,
            _ => OpenOptions::new().write(true).open(self.path.join(name))?,
        };
        Ok(&mut self.open.insert((name, file)).1)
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

    fn create(&mut self, name: &'static str, bytes: &[u8]) -> io::Result<()> {
        let mut file = File::create(self.path.join(name))?;
        file.write_all(bytes)?;
        self.open = Some((name, file));
        Ok(())
    }

    fn append(&mut self, name: &'static str, bytes: &[u8]) -> io::Result<()> {
        let file = self.file(name)?;
        file.seek(SeekFrom::End(0))?;
        file.write_all(bytes)
    }

    fn sync(&mut self, name: &'static str) -> io::Result<()> {
        self.file(name)?.sync_data()
    }

    fn rename(&mut self, from: &'static str, to: &'static str) -> io::Result<()> {
        self.open = None;
        fs::rename(self.path.join(from), self.path.join(to))
    }

    fn sync_dir(&mut self) -> io::Result<()> {
        File::open(&self.path)?.sync_all()
    }
}
