//! Operation boundaries of a manual disk. Use one [Trace] per [Memory].
//! A selector sees the operation before it touches the image. The driver
//! can collect its outcome even if it drops the store before polling it.

use std::io::{self, ErrorKind};
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, Mutex, MutexGuard};

use super::{Fault, Memory};
use crate::block::Home;
#[cfg(test)]
use crate::inspect::{Look, Report, inspect};
use crate::io::{AlignedBuf, Backend, Device, Reads, Transfer};
use crate::journal::{self, Entry};
use crate::{Config, Store};

/// The kinds in one journal frame, in append order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum JournalKind {
    /// Begin a new node incarnation.
    Boot,
    /// Open admission for a member.
    Open,
    /// Checkpoint flushed tails and confirmed file lengths.
    Progress,
    /// Record a fully flushed idle member.
    Quiesced,
    /// Stop admission permanently for the member.
    Fence,
    /// Record the tail report after fencing.
    Sealed,
    /// Record a verified repair receipt.
    Verified,
    /// Recover a registry dependency from a copied block.
    CopyScan,
    /// Record a completed copy and its file lengths.
    Installed,
    /// Finish a clean shutdown.
    Clean,
    /// Recover tails and file lengths from the payload scan.
    Rescanned,
    /// Give up files and epochs of which all is trimmed.
    Dropped,
    /// Forget files that are gone for good.
    Removed,
}

impl From<Entry> for JournalKind {
    fn from(entry: Entry) -> Self {
        match entry {
            Entry::Boot(..) => Self::Boot,
            Entry::Open(..) => Self::Open,
            Entry::Progress { .. } => Self::Progress,
            Entry::Quiesced(..) => Self::Quiesced,
            Entry::Fence(..) => Self::Fence,
            Entry::Sealed(..) => Self::Sealed,
            Entry::Verified(_) => Self::Verified,
            Entry::CopyScan(_) => Self::CopyScan,
            Entry::Installed { .. } => Self::Installed,
            Entry::Clean(..) => Self::Clean,
            Entry::Rescanned { .. } => Self::Rescanned,
            Entry::Dropped { .. } => Self::Dropped,
            Entry::Removed(_) => Self::Removed,
        }
    }
}

/// A request to the disk. A rename names its destination here.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Operation {
    /// List data partitions.
    Partitions,
    /// Read the file length.
    Len,
    /// Measure allocated space.
    Allocated,
    /// Check for allocation beyond the end of the file.
    HasSlack,
    /// Set the file length in bytes.
    Truncate(u64),
    /// Read an aligned buffer at the byte offset.
    Read(u64),
    /// Write an aligned buffer at the byte offset.
    Write(u64),
    /// Reserve space starting at the byte offset.
    Preallocate(u64),
    /// Read a metadata file.
    ReadMeta,
    /// Write or append metadata.
    WriteMeta,
    /// Rename the file to this destination.
    Rename(String),
    /// Sync a file.
    Sync,
    /// Remove a file.
    Remove,
    /// Sync a directory.
    SyncDir,
    /// Measure the size of the disk.
    Capacity,
    /// Check the disk space reserve.
    Full,
    /// Measure the free space above the reserve.
    Headroom,
}

/// A request as seen before the disk acts on it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Io {
    /// File or directory relative to the store, with "." for metadata.
    pub path: String,
    /// Which operation, with the offset for positional IO.
    pub operation: Operation,
    /// Entries on a journal append and the sync that follows it.
    /// Empty for a checkpoint, replacement or journal base.
    pub entries: Vec<JournalKind>,
}

/// A completed request. Short transfers report the actual byte count.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Event {
    /// The request the selector saw.
    pub io: Io,
    /// The fault that actually fired, including a previously armed fault.
    pub fault: Option<Fault>,
    /// A byte count for transfers, zero for other successful operations.
    /// An injected panic records an Other error before unwinding resumes.
    pub result: Result<usize, ErrorKind>,
}

type Selector = Box<dyn FnMut(&Io) -> Option<Fault> + Send>;

#[derive(Default)]
struct Log {
    events: Vec<Event>,
    select: Option<Selector>,
}

/// A recording shared with a store opened by [Memory::open_traced].
#[derive(Default, Clone)]
pub struct Trace(Arc<Mutex<Log>>);

impl Trace {
    fn log(&self) -> MutexGuard<'_, Log> {
        self.0.lock().expect("trace selector panicked")
    }

    /// Takes completed operations in order, leaving the selector in place.
    pub fn take(&self) -> Vec<Event> {
        std::mem::take(&mut self.log().events)
    }

    /// Replace the selector. Called before each operation, including during
    /// open. A selected fault applies to that operation alone. The selector
    /// must not call back into this trace. A previously armed [Memory::inject]
    /// fault is deferred for the selected operation.
    pub fn before(&self, select: impl FnMut(&Io) -> Option<Fault> + Send + 'static) {
        self.log().select = Some(Box::new(select));
    }

    /// Select a fault once, on the nth matching operation from now (one-based).
    pub fn inject_nth(
        &self,
        mut n: usize,
        fault: Fault,
        mut matches: impl FnMut(&Io) -> bool + Send + 'static,
    ) {
        assert!(n > 0);
        self.before(move |io| {
            if n == 0 || !matches(io) {
                return None;
            }
            n -= 1;
            (n == 0).then_some(fault)
        });
    }
}

struct Traced {
    disk: Memory,
    trace: Trace,
    state: Mutex<State>,
}

// Per open. An interrupted append must not label a sync in the next boot.
struct State {
    journal: Vec<JournalKind>,
    // Opening is synchronous. Once interrupted, even a best-effort index
    // rebuild that catches an IO error can no longer change the image.
    remaining: Option<usize>,
}

impl Memory {
    /// Fork the image at a step boundary as if the process had stopped.
    /// The new disk keeps cached writes and has no owner or armed fault.
    /// Call [Memory::crash] on the fork to discard unsynced writes as well.
    pub fn after_process_loss(&self) -> Memory {
        let mut image = self.image().clone();
        image.owner = Default::default();
        image.fault = None;
        Memory(Arc::new(Mutex::new(image)))
    }

    /// Open the same manual store as [Memory::open], tracing from startup.
    pub fn open_traced(&self, config: Config, trace: &Trace) -> io::Result<Store> {
        self.open_with_trace(config, trace, None)
    }

    /// Interrupt open after exactly this many disk operations. A longer
    /// budget than open needs leaves the store running normally. On
    /// interruption, call [Memory::crash] for power loss or reopen directly
    /// for process loss with the file cache intact.
    pub fn open_until(
        &self,
        config: Config,
        trace: &Trace,
        operations: usize,
    ) -> io::Result<Store> {
        self.open_with_trace(config, trace, Some(operations))
    }

    #[cfg(test)]
    pub(crate) fn inspect_traced(&self, look: Look, trace: &Trace) -> io::Result<Report> {
        let device = Traced {
            disk: self.clone(),
            trace: trace.clone(),
            state: Mutex::new(State {
                journal: Vec::new(),
                remaining: None,
            }),
        };
        inspect(&device, None, look)
    }

    fn open_with_trace(
        &self,
        config: Config,
        trace: &Trace,
        limit: Option<usize>,
    ) -> io::Result<Store> {
        let device = Arc::new(Traced {
            disk: self.clone(),
            trace: trace.clone(),
            state: Mutex::new(State {
                journal: Vec::new(),
                remaining: limit,
            }),
        });
        let result = self.open_on(config, Device(device.clone()));
        if device.state().remaining.take() == Some(0) {
            return Err(ErrorKind::Interrupted.into());
        }
        result
    }
}

impl Traced {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().expect("manual disk state poisoned")
    }

    fn run<T>(
        &self,
        path: &str,
        operation: Operation,
        apply: impl FnOnce(&Memory) -> io::Result<T>,
    ) -> io::Result<T> {
        self.attempt(path, operation, apply, |_| 0)
    }

    fn attempt<T>(
        &self,
        path: &str,
        operation: Operation,
        apply: impl FnOnce(&Memory) -> io::Result<T>,
        count: impl FnOnce(&T) -> usize,
    ) -> io::Result<T> {
        let entries = {
            let mut state = self.state();
            if let Some(left) = &mut state.remaining {
                *left = left.checked_sub(1).ok_or(ErrorKind::Interrupted)?;
            }
            match operation {
                Operation::WriteMeta if path == "meta.journal" => state.journal.clone(),
                Operation::Sync if path == "meta.journal" => std::mem::take(&mut state.journal),
                _ => Vec::new(),
            }
        };
        let io = Io {
            path: path.to_owned(),
            operation,
            entries,
        };
        let selected = self
            .trace
            .log()
            .select
            .as_mut()
            .and_then(|select| select(&io));
        let mut image = self.disk.image();
        let saved = image.fault;
        let armed = selected.or(saved);
        image.fault = armed;
        drop(image);
        // The manual backend drops its image lock before an injected panic.
        // Restore any pending fault and publish the outcome even in that case.
        let result = catch_unwind(AssertUnwindSafe(|| apply(&self.disk)));
        let mut image = self.disk.image();
        let fault = armed.filter(|_| image.fault.is_none());
        if selected.is_some() {
            image.fault = saved;
        }
        drop(image);
        let event = Event {
            io,
            fault,
            result: match &result {
                Ok(outcome) => outcome.as_ref().map(count).map_err(io::Error::kind),
                Err(_) => Err(ErrorKind::Other),
            },
        };
        self.trace.log().events.push(event);
        result.unwrap_or_else(|panic| resume_unwind(panic))
    }

    fn transfer(
        &self,
        path: &str,
        op: Operation,
        buf: AlignedBuf,
        f: impl FnOnce(AlignedBuf) -> Transfer,
    ) -> Transfer {
        let mut slot = Some(buf);
        let result = self.attempt(
            path,
            op,
            |_| {
                let (buf, result) = f(slot.take().expect("single transfer"));
                slot = Some(buf);
                result
            },
            |n| *n,
        );
        (slot.expect("transfer returns its buffer"), result)
    }
}

impl Reads for Traced {
    fn home(&self) -> Home {
        self.disk.home()
    }
    fn alignment(&self) -> usize {
        self.disk.alignment()
    }
    fn partitions(&self) -> io::Result<Vec<u64>> {
        self.run("log", Operation::Partitions, Memory::partitions)
    }
    fn len(&self, path: &str) -> io::Result<u64> {
        self.run(path, Operation::Len, |d| d.len(path))
    }
    fn allocated(&self, path: &str) -> io::Result<u64> {
        self.run(path, Operation::Allocated, |d| d.allocated(path))
    }
    fn has_slack(&self, path: &str) -> io::Result<bool> {
        self.run(path, Operation::HasSlack, |d| d.has_slack(path))
    }
    fn read_at(&self, path: &str, offset: u64, buf: AlignedBuf) -> Transfer {
        self.transfer(path, Operation::Read(offset), buf, |b| {
            self.disk.read_at(path, offset, b)
        })
    }
    fn read_meta(&self, path: &str) -> io::Result<Vec<u8>> {
        self.attempt(path, Operation::ReadMeta, |d| d.read_meta(path), Vec::len)
    }
    fn capacity(&self) -> io::Result<u64> {
        self.run("log", Operation::Capacity, |d| d.capacity())
    }
    fn full(&self, growth: u64, recovering: bool) -> io::Result<bool> {
        self.run("log", Operation::Full, |d| d.full(growth, recovering))
    }
    fn headroom(&self) -> io::Result<u64> {
        self.run("log", Operation::Headroom, |d| d.headroom())
    }
}

impl Backend for Traced {
    fn truncate(&self, path: &str, len: u64) -> io::Result<()> {
        self.run(path, Operation::Truncate(len), |d| d.truncate(path, len))
    }
    fn write_at(&self, path: &str, offset: u64, buf: AlignedBuf) -> Transfer {
        self.transfer(path, Operation::Write(offset), buf, |b| {
            self.disk.write_at(path, offset, b)
        })
    }
    fn preallocate(&self, path: &str, offset: u64, len: u64) -> io::Result<()> {
        self.run(path, Operation::Preallocate(offset), |d| {
            d.preallocate(path, offset, len)
        })
    }
    fn write_meta(&self, path: &str, bytes: &[u8], append: bool) -> io::Result<()> {
        if path == "meta.journal" && append {
            self.state().journal = journal::appended(bytes)
                .into_iter()
                .map(JournalKind::from)
                .collect();
        }
        self.attempt(
            path,
            Operation::WriteMeta,
            |d| d.write_meta(path, bytes, append),
            |_| bytes.len(),
        )
    }
    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        self.run(from, Operation::Rename(to.to_owned()), |d| {
            d.rename(from, to)
        })
    }
    fn sync_data(&self, path: &str) -> io::Result<()> {
        self.run(path, Operation::Sync, |d| d.sync_data(path))
    }
    fn remove(&self, path: &str) -> io::Result<()> {
        self.run(path, Operation::Remove, |d| d.remove(path))
    }
    fn sync_dir(&self, log: bool) -> io::Result<()> {
        self.run(if log { "log" } else { "." }, Operation::SyncDir, |d| {
            d.sync_dir(log)
        })
    }
}
