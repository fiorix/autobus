//! Blocking device operations used by the flusher and the read pool.

use std::future::{Future, poll_fn};
use std::io::{self, Error, ErrorKind};
use std::ops::{Deref, DerefMut};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use autobus_core::disk::StoreWork;

use crate::block::Home;
use crate::numbers::Syncs;

pub(crate) const PAGE: usize = 4096;

pub(crate) fn invalid(reason: impl Into<String>) -> Error {
    Error::new(ErrorKind::InvalidData, reason.into())
}

pub(crate) fn context(operation: &str, path: &str, e: Error) -> Error {
    Error::new(e.kind(), format!("{operation} {path}: {e}"))
}

// Keep the original allocation for deallocation. Moving the Vec never
// changes the address of its interior, aligned slice.
#[derive(Default)]
pub(crate) struct AlignedBuf {
    bytes: Vec<u8>,
    start: usize,
    len: usize,
}

impl AlignedBuf {
    /// The memory that one of this length takes.
    pub fn allocated(len: usize, align: usize) -> usize {
        len.saturating_add(align - 1)
    }

    pub fn new(len: usize, align: usize) -> io::Result<Self> {
        let mut buf = Self::default();
        buf.refill(len, align, |bytes| bytes.resize(bytes.len() + len, 0))?;
        Ok(buf)
    }

    /// Makes this as long as `len` and has `write` append as much. That goes to
    /// the memory that is here already, if there is enough of it.
    pub fn refill(
        &mut self,
        len: usize,
        align: usize,
        write: impl FnOnce(&mut Vec<u8>),
    ) -> io::Result<()> {
        if !align.is_power_of_two() || align < PAGE || len == 0 || !len.is_multiple_of(align) {
            return Err(invalid("invalid direct IO size or alignment"));
        }
        let size = Self::allocated(len, align);
        (self.start, self.len) = (0, 0);
        self.bytes.clear();
        self.bytes.try_reserve_exact(size).map_err(Error::other)?;
        let at = self.bytes.as_ptr().addr();
        let start = at.wrapping_neg() & (align - 1);
        self.bytes.resize(start, 0);
        write(&mut self.bytes);
        // With more than it has room for it would be somewhere else now.
        if self.bytes.len() != start + len || self.bytes.as_ptr().addr() != at {
            return Err(invalid("not as many bytes as were announced"));
        }
        (self.start, self.len) = (start, len);
        Ok(())
    }

    /// What it takes, however much of that is in use.
    pub fn memory(&self) -> usize {
        self.bytes.capacity()
    }
}

impl Deref for AlignedBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &self.bytes[self.start..][..self.len]
    }
}
impl DerefMut for AlignedBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.bytes[self.start..][..self.len]
    }
}

pub(crate) type Transfer = (AlignedBuf, io::Result<usize>);

/// What changes nothing on the disks. Whoever has only this cannot write.
pub(crate) trait Reads: Send + Sync {
    /// The store that these files are of.
    fn home(&self) -> Home;
    fn alignment(&self) -> usize;
    fn partitions(&self) -> io::Result<Vec<u64>>;
    fn len(&self, path: &str) -> io::Result<u64>;
    /// Physical bytes including allocation past EOF.
    fn allocated(&self, path: &str) -> io::Result<u64>;
    fn has_slack(&self, _path: &str) -> io::Result<bool> {
        Ok(false)
    }
    fn read_at(&self, path: &str, offset: u64, buf: AlignedBuf) -> Transfer;
    fn read_meta(&self, path: &str) -> io::Result<Vec<u8>>;
    /// Size of the disk that holds the data.
    fn capacity(&self) -> io::Result<u64>;
    fn full(&self, growth: u64, recovering: bool) -> io::Result<bool>;
    /// Bytes that can still be allocated before the disk counts as full,
    /// with all accepted writes on it.
    fn headroom(&self) -> io::Result<u64>;
}

pub(crate) trait Backend: Reads {
    fn truncate(&self, path: &str, len: u64) -> io::Result<()>;
    fn write_at(&self, path: &str, offset: u64, buf: AlignedBuf) -> Transfer;
    fn preallocate(&self, path: &str, offset: u64, len: u64) -> io::Result<()>;
    fn write_meta(&self, path: &str, bytes: &[u8], append: bool) -> io::Result<()>;
    fn rename(&self, from: &str, to: &str) -> io::Result<()>;
    fn sync_data(&self, path: &str) -> io::Result<()>;
    /// Removes a file, or does nothing where there is none.
    fn remove(&self, path: &str) -> io::Result<()>;
    // Only file-backed devices retain writer handles for deferred errors.
    fn discard_handles(&self) {}
    fn discard_index(&self, _path: &str) {}
    fn sync_dir(&self, log: bool) -> io::Result<()>;
    /// What was asked of the disks. A device that cannot hang owes nothing.
    fn disks(&self) -> StoreWork {
        StoreWork::default()
    }
    /// How long its syncs took. A device that has no clock counts none.
    fn syncs(&self) -> Syncs {
        Syncs::default()
    }
    /// The same files for threads that do only this, if their calls are
    /// counted apart from those of the thread that writes.
    fn only(&self, _role: Role) -> Option<Device> {
        None
    }
}

/// What a thread beside the one that writes does with the files.
#[derive(Clone, Copy)]
pub(crate) enum Role {
    Read,
    Remove,
    Check,
}

#[derive(Clone)]
pub(crate) struct Device(pub Arc<dyn Backend>);

impl Deref for Device {
    type Target = dyn Backend;
    fn deref(&self) -> &Self::Target {
        self.0.as_ref()
    }
}

/// One allocation per reader, grown on demand and reused for both files.
#[derive(Default)]
pub(crate) struct ReadSlot(Option<AlignedBuf>);

impl ReadSlot {
    pub fn read(&mut self, d: &Device, path: &str, offset: u64, len: usize) -> io::Result<&[u8]> {
        let buf = self.room(d, len)?;
        Ok(self.0.insert(d.reads().read_into(path, offset, buf)?))
    }

    /// `None` is a span the disk does not give back.
    pub fn probe(
        &mut self,
        d: &Device,
        path: &str,
        offset: u64,
        len: usize,
    ) -> io::Result<Option<&[u8]>> {
        let buf = self.room(d, len)?;
        let bytes = d.reads().probe_into(path, offset, buf)?;
        Ok(bytes.map(|buf| &**self.0.insert(buf)))
    }

    /// The memory that it keeps for the next read.
    pub fn bytes(&self) -> usize {
        self.0.as_ref().map_or(0, AlignedBuf::memory)
    }

    /// Gives the memory back if it is more than `most`.
    pub fn shrink(&mut self, most: usize) {
        if self.bytes() > most {
            self.0 = None;
        }
    }

    /// What was read last.
    pub fn last(&self) -> &[u8] {
        self.0.as_deref().unwrap_or(&[])
    }

    fn room(&mut self, d: &Device, len: usize) -> io::Result<AlignedBuf> {
        match self.0.take() {
            Some(mut buf) if len <= buf.bytes.len() - buf.start => {
                buf.len = len;
                Ok(buf)
            }
            _ => AlignedBuf::new(len, d.alignment()),
        }
    }
}

impl Device {
    pub fn only(&self, role: Role) -> Device {
        self.0.only(role).unwrap_or_else(|| self.clone())
    }

    pub fn reads(&self) -> &dyn Reads {
        self.0.as_ref()
    }

    pub fn read(&self, path: &str, offset: u64, len: usize) -> io::Result<AlignedBuf> {
        self.reads().read(path, offset, len)
    }

    pub fn write(&self, path: &str, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let mut buf = AlignedBuf::new(bytes.len(), self.alignment())?;
        buf.copy_from_slice(bytes);
        self.write_all(path, offset, buf).1
    }

    /// Gives the memory back, for the next one.
    pub fn write_all(
        &self,
        path: &str,
        offset: u64,
        buf: AlignedBuf,
    ) -> (AlignedBuf, io::Result<()>) {
        let len = buf.len();
        let (buf, n) = self.write_at(path, offset, buf);
        let written = match n {
            Ok(n) if n == len => Ok(()),
            Ok(_) => Err(Error::new(
                ErrorKind::WriteZero,
                format!("short write {path} at {offset}"),
            )),
            Err(e) => Err(context("write", path, e)),
        };
        (buf, written)
    }
}

impl dyn Reads + '_ {
    pub fn read(&self, path: &str, offset: u64, len: usize) -> io::Result<AlignedBuf> {
        self.read_into(path, offset, AlignedBuf::new(len, self.alignment())?)
    }

    // A bad sector makes just this span unavailable. Configuration,
    // allocation and access failures must still stop startup, and say
    // nothing of the bytes to a store that runs.
    pub fn probe(&self, path: &str, offset: u64, len: usize) -> io::Result<Option<AlignedBuf>> {
        self.probe_into(path, offset, AlignedBuf::new(len, self.alignment())?)
    }

    // One call can bring less than it was asked for, also where the file
    // goes on. It is over when a call brings nothing more.
    fn read_on(&self, path: &str, offset: u64, mut buf: AlignedBuf) -> Transfer {
        let (start, len) = (buf.start, buf.len);
        let mut got = 0;
        // Direct IO begins at a sector, so a part of one is read again.
        let mut from = 0;
        let result = loop {
            let (back, result) = self.read_at(path, offset + from as u64, buf);
            buf = back;
            let through = match result {
                Ok(n) => from + n,
                Err(e) => break Err(e),
            };
            if through == len || through <= got {
                break Ok(through.max(got));
            }
            got = through;
            from = got - got % self.alignment();
            buf.start = start + from;
            buf.len = len - from;
        };
        buf.start = start;
        buf.len = len;
        (buf, result)
    }

    fn probe_into(
        &self,
        path: &str,
        offset: u64,
        buf: AlignedBuf,
    ) -> io::Result<Option<AlignedBuf>> {
        let len = buf.len();
        let (buf, result) = self.read_on(path, offset, buf);
        match result {
            Ok(n) if n == len => Ok(Some(buf)),
            Ok(_) => {
                eprintln!("short read {path} at {offset}");
                Ok(None)
            }
            #[cfg(target_os = "linux")]
            Err(e) if e.raw_os_error() == Some(libc::EIO) => {
                eprintln!("read {path} at {offset}: {e}");
                Ok(None)
            }
            #[cfg(not(target_os = "linux"))]
            Err(e) if e.kind() == ErrorKind::InvalidData => {
                eprintln!("read {path} at {offset}: {e}");
                Ok(None)
            }
            Err(e) => Err(context("read", path, e)),
        }
    }

    fn read_into(&self, path: &str, offset: u64, buf: AlignedBuf) -> io::Result<AlignedBuf> {
        let len = buf.len();
        let (buf, n) = self.read_on(path, offset, buf);
        if n.map_err(|e| context("read", path, e))? != len {
            return Err(Error::new(
                ErrorKind::UnexpectedEof,
                format!("short read {path} at {offset}"),
            ));
        }
        Ok(buf)
    }
}

// Worker futures have exactly one suspension point per device operation.
// The deterministic driver can lose power between any two of them.
pub(crate) async fn step() {
    let mut yielded = false;
    poll_fn(|_| {
        if std::mem::replace(&mut yielded, true) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await
}

pub(crate) fn poll<F: Future + ?Sized>(work: Pin<&mut F>) -> Poll<F::Output> {
    work.poll(&mut Context::from_waker(Waker::noop()))
}

pub(crate) fn finish<F: Future>(work: F) -> F::Output {
    let mut work = std::pin::pin!(work);
    loop {
        if let Poll::Ready(output) = poll(work.as_mut()) {
            return output;
        }
    }
}

/// Operations needed before the host can even open the registry.
#[cfg(target_os = "linux")]
pub(crate) trait Directories {
    type Guard;
    fn detect_fs(path: &std::path::Path) -> io::Result<bool>;
    fn lock_dir(path: &std::path::Path) -> io::Result<Self::Guard>;
}
