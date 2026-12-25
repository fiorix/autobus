//! The file operations the registry log is built from.
//!
//! They are kept this small so that tests can fail any one of them and cut
//! the power after any one of them.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use autobus_core::disk::DiskCalls;

/// Files of one directory, to be read.
pub(crate) trait Reads {
    /// The content of `name`, or `None` if there is no such file.
    fn read(&mut self, name: &'static str) -> Option<Content>;
}

/// What a file holds, as far as it can be read.
#[derive(Debug)]
pub(crate) struct Content {
    pub bytes: Vec<u8>,
    /// Why there is no more, if the file goes on or nobody can tell.
    pub error: Option<io::Error>,
}

impl Content {
    fn of(path: &Path) -> Option<Self> {
        let mut bytes = Vec::new();
        // What came before an error stays in there.
        let read = File::open(path).and_then(|mut file| file.read_to_end(&mut bytes));
        match read {
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            read => Some(Self {
                bytes,
                error: read.err(),
            }),
        }
    }
}

/// Files of one directory. Nothing is durable before the sync that covers
/// it: [`sync`](Self::sync) for content, [`sync_dir`](Self::sync_dir) for
/// names.
pub(crate) trait Files: Reads {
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
///
/// It counts its calls into the kernel, each on its own, because any of them
/// can wait for a disk that no longer answers. Reads are left out: they only
/// happen while a registry is opened, when nobody looks at the count.
#[derive(Debug)]
pub(crate) struct Directory {
    path: PathBuf,
    calls: Arc<DiskCalls>,
    /// Files written before. Every slot writes to the same two.
    open: BTreeMap<&'static str, OpenFile>,
}

impl Directory {
    pub fn new(path: PathBuf) -> Self {
        Self {
            path,
            calls: Arc::default(),
            open: BTreeMap::new(),
        }
    }

    /// The count of the calls. It can be read while one of them waits.
    pub fn calls(&self) -> Arc<DiskCalls> {
        self.calls.clone()
    }

    fn file(&mut self, name: &'static str) -> io::Result<&mut OpenFile> {
        Ok(match self.open.entry(name) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let path = self.path.join(name);
                let open = || OpenOptions::new().write(true).open(path);
                entry.insert(OpenFile::new(&self.calls, open)?)
            }
        })
    }

    fn write(&mut self, name: &'static str, at: SeekFrom, bytes: &[u8]) -> io::Result<()> {
        let file = self.file(name)?;
        file.call(|mut file| file.seek(at))?;
        file.write_all(bytes)
    }
}

impl Reads for Directory {
    fn read(&mut self, name: &'static str) -> Option<Content> {
        Content::of(&self.path.join(name))
    }
}

impl Files for Directory {
    fn create(&mut self, name: &'static str, parts: &[&[u8]]) -> io::Result<()> {
        let path = self.path.join(name);
        let mut file = OpenFile::new(&self.calls, || File::create(path))?;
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
        self.file(name)?.call(File::sync_data)
    }

    fn rename(&mut self, from: &'static str, to: &'static str) -> io::Result<()> {
        self.open.remove(from);
        self.open.remove(to);
        let (from, to) = (self.path.join(from), self.path.join(to));
        self.calls.count(|| fs::rename(from, to))
    }

    fn sync_dir(&mut self) -> io::Result<()> {
        OpenFile::new(&self.calls, || File::open(&self.path))?.call(File::sync_all)
    }
}

/// A directory that is only looked at. Nothing here can change it.
#[derive(Debug)]
pub(crate) struct Untouched(pub PathBuf);

impl Reads for Untouched {
    fn read(&mut self, name: &'static str) -> Option<Content> {
        Content::of(&self.0.join(name))
    }
}

/// A directory with nothing in it.
impl Reads for () {
    fn read(&mut self, _: &'static str) -> Option<Content> {
        None
    }
}

/// Files that take every change for made and throw it away, for a start that
/// is to leave nothing behind. A start reads nothing that it wrote.
pub(crate) struct Discarding<F>(pub F);

impl<F: Reads> Reads for Discarding<F> {
    fn read(&mut self, name: &'static str) -> Option<Content> {
        self.0.read(name)
    }
}

impl<F: Reads> Files for Discarding<F> {
    fn create(&mut self, _: &'static str, _: &[&[u8]]) -> io::Result<()> {
        Ok(())
    }

    fn append(&mut self, _: &'static str, _: &[u8]) -> io::Result<()> {
        Ok(())
    }

    fn write_at(&mut self, _: &'static str, _: u64, _: &[u8]) -> io::Result<()> {
        Ok(())
    }

    fn sync(&mut self, _: &'static str) -> io::Result<()> {
        Ok(())
    }

    fn rename(&mut self, _: &'static str, _: &'static str) -> io::Result<()> {
        Ok(())
    }

    fn sync_dir(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// An open file, all of whose calls into the kernel are counted.
#[derive(Debug)]
struct OpenFile {
    calls: Arc<DiskCalls>,
    /// Gone only once it is being dropped.
    file: Option<File>,
}

impl OpenFile {
    fn new(calls: &Arc<DiskCalls>, open: impl FnOnce() -> io::Result<File>) -> io::Result<Self> {
        let file = calls.count(open)?;
        Ok(Self {
            calls: calls.clone(),
            file: Some(file),
        })
    }

    /// `call` makes one call into the kernel.
    fn call<T>(&self, call: impl FnOnce(&File) -> io::Result<T>) -> io::Result<T> {
        let file = self.file.as_ref().expect("only its drop closes the file");
        self.calls.count(|| call(file))
    }
}

impl Write for OpenFile {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.call(|mut file| file.write(bytes))
    }

    /// Nothing is held back here.
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// A filesystem may have to write when a file is closed.
impl Drop for OpenFile {
    fn drop(&mut self) {
        let file = self.file.take();
        self.calls.count(|| drop(file));
    }
}
