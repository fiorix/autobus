//! A disk image shared with the deterministic driver.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{self, Error, ErrorKind};
use std::sync::{Arc, Mutex, MutexGuard, Weak};

use crate::block::Home;
use crate::inspect::{Look, Report, inspect};
use crate::io::{AlignedBuf, Backend, PAGE, Reads, Transfer, invalid};

#[cfg(any(test, feature = "testing"))]
pub mod trace;

/// A one-shot failure of the next matching operation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Write and persist only this many bytes of the next payload block.
    Tear(usize),
    /// Fail one index write, leaving the payload untouched.
    IndexWrite,
    /// Fail a payload allocation with an actual out-of-space error.
    NoSpace,
    /// Write only a prefix of a journal or checkpoint append.
    MetaTear(usize),
    /// Fail the next payload sync.
    DataSync,
    /// Fail the next journal or checkpoint sync.
    MetaSync,
    /// Fail the next parent directory sync.
    DirectorySync,
    /// Keep the full length of an append, with zeros after this prefix.
    MetaZeros(usize),
    /// Leave a zero byte in an otherwise complete unconfirmed block.
    DataTear(usize),
    /// Fail a data read covering this file offset, and the next one that does.
    /// One alone counts for nothing.
    ReadError(u64),
    /// Fail three of them: one of a part of a block, and both looks at the
    /// whole of it.
    ReadLost(u64),
    /// Fail only one data read covering this file offset.
    ReadGlitch(u64),
    /// Bring a wrong byte for this file offset in one data read.
    ReadFlip(u64),
    /// Refuse a data read covering this file offset, for a reason that says
    /// nothing of the bytes.
    ReadRefused(u64),
    /// Panic in the next payload reader.
    ReadPanic,
    /// Panic in the next payload writer.
    WritePanic,
    /// Fail to remove a file, which stays, after so many that go.
    Remove(u32),
    /// Panic in the next removal.
    RemovePanic,
    /// Positional reads bring less than they were asked for.
    ShortReads {
        /// The most bytes that one of them brings.
        most: usize,
        /// How many of them do.
        times: u32,
    },
}

#[derive(Clone, Default)]
struct Image {
    current: BTreeMap<String, Vec<u8>>,
    allocated: BTreeMap<String, u64>,
    stable: BTreeMap<String, Vec<u8>>,
    log_names: BTreeSet<String>,
    // Data files and indexes that were removed since the last crash. Nobody may
    // ask for one: their names do not come back.
    removed: BTreeSet<String>,
    rename: Option<(String, String)>,
    fault: Option<Fault>,
    full: bool,
    // Not a byte is left, until a data file goes.
    filled: bool,
    capacity: Option<u64>,
    // The ID of the store.
    id: [u8; 16],
    // What it can be read in, if that is more than usual.
    steps: Option<usize>,
    headroom: Option<u64>,
    owner: Weak<()>,
}

impl Image {
    fn take(&mut self, fault: Fault) -> bool {
        if self.fault != Some(fault) {
            return false;
        }
        self.fault = None;
        true
    }

    fn touch(&self, name: &str) {
        assert!(!self.removed.contains(name), "{name} was removed");
    }

    // Whether there is room for more in the file.
    fn grow(&self, name: &str, end: usize) -> io::Result<()> {
        let len = self.current.get(name).map_or(0, Vec::len);
        if self.filled && end > len {
            return Err(Error::new(ErrorKind::StorageFull, name.to_owned()));
        }
        Ok(())
    }

    fn write(&mut self, name: &str, at: usize, data: &[u8]) {
        self.touch(name);
        let bytes = self.current.entry(name.into()).or_default();
        bytes.resize(bytes.len().max(at + data.len()), 0);
        bytes[at..][..data.len()].copy_from_slice(data);
    }

    fn sync(&mut self, path: &str) -> io::Result<()> {
        let bytes = self.current.get(path).ok_or_else(|| missing(path))?.clone();
        self.stable.insert(path.to_string(), bytes);
        Ok(())
    }
}

fn missing(path: &str) -> Error {
    Error::new(ErrorKind::NotFound, path.to_owned())
}

/// Persistent in-memory files. Clone the handle to inject faults or reopen
/// the same image. Drop the old driver before simulating a crash.
#[derive(Default, Clone)]
pub struct Memory(Arc<Mutex<Image>>);

impl Memory {
    fn image(&self) -> MutexGuard<'_, Image> {
        self.0
            .lock()
            .expect("memory disk operations do not panic while holding the lock")
    }

    pub(crate) fn lock_dir(&self) -> io::Result<Arc<()>> {
        let mut image = self.image();
        if image.owner.upgrade().is_some() {
            return Err(Error::new(
                ErrorKind::WouldBlock,
                "lock memory store: already open",
            ));
        }
        let guard = Arc::new(());
        image.owner = Arc::downgrade(&guard);
        Ok(guard)
    }

    /// Another disk with the same on it, which no store has open.
    pub fn copy(&self) -> Self {
        let mut image = self.image().clone();
        image.owner = Weak::new();
        Self(Arc::new(Mutex::new(image)))
    }

    /// Looks into the store on this disk, without a change to it.
    pub fn inspect(&self, look: Look) -> io::Result<Report> {
        let _guard = self.lock_dir()?;
        inspect(self, None, look)
    }

    // Every byte and every name, with what of it a crash would leave.
    #[cfg(test)]
    pub(crate) fn everything(&self) -> impl PartialEq + use<> {
        let i = self.image();
        let files = (i.current.clone(), i.stable.clone(), i.log_names.clone());
        (
            files,
            i.allocated.clone(),
            i.removed.clone(),
            i.rename.clone(),
        )
    }

    /// Replaces the pending fault. Other operations pass through normally.
    pub fn inject(&self, fault: Fault) {
        self.image().fault = Some(fault);
    }
    /// Whether the fault still waits for its operation.
    pub fn is_armed(&self) -> bool {
        self.image().fault.is_some()
    }
    /// Takes the pending fault back.
    pub fn disarm(&self) {
        self.image().fault = None;
    }
    /// Simulates crossing the free space reserve.
    pub fn set_full(&self, full: bool) {
        self.image().full = full;
    }
    /// Leaves not a byte on the disk. The next data file that is removed
    /// makes room again.
    pub fn fill(&self) {
        self.image().filled = true;
    }
    /// Makes room again where [`Self::fill`] left none.
    pub fn make_room(&self) {
        self.image().filled = false;
    }
    /// Makes this another store. A new image has an ID of zeros.
    #[cfg(test)]
    pub(crate) fn set_id(&self, id: [u8; 16]) {
        self.image().id = id;
    }
    /// Has the disk refuse reads in smaller steps than these.
    #[cfg(test)]
    pub(crate) fn set_steps(&self, bytes: usize) {
        self.image().steps = Some(bytes);
    }
    /// Sets the size of the disk. A new image has no end.
    pub fn set_capacity(&self, bytes: u64) {
        self.image().capacity = Some(bytes);
    }
    /// Sets the free space above the reserve. A new image has no end.
    pub fn set_headroom(&self, bytes: u64) {
        self.image().headroom = Some(bytes);
    }
    /// Discards unsynced writes and uncommitted checkpoint renames.
    pub fn crash(&self) {
        let mut i = self.image();
        let names = i.log_names.clone();
        i.stable
            .retain(|path, _| !path.starts_with("log/") || names.contains(path));
        i.current = i.stable.clone();
        i.allocated.clear();
        i.removed.clear();
        i.rename = None;
        i.fault = None;
    }
    /// Has the disk keep some of the removals that nobody has synced yet. A
    /// crash brings the other files back.
    pub fn settle_removals(&self, mut keeps: impl FnMut(&str) -> bool) {
        let mut i = self.image();
        for path in i.removed.clone() {
            if i.log_names.contains(&path) && keeps(&path) {
                i.log_names.remove(&path);
            }
        }
    }
    /// Returns a copy of a file, relative to META or under log/ for DATA.
    pub fn bytes(&self, path: &str) -> Option<Vec<u8>> {
        self.image().current.get(path).cloned()
    }
    /// Flips bits in an existing byte on both the live and stable images.
    pub fn corrupt(&self, path: &str, at: usize, mask: u8) -> io::Result<()> {
        let mut i = self.image();
        let byte = i
            .current
            .get_mut(path)
            .and_then(|b| b.get_mut(at))
            .ok_or_else(|| missing(path))?;
        *byte ^= mask;
        if let Some(byte) = i.stable.get_mut(path).and_then(|b| b.get_mut(at)) {
            *byte ^= mask;
        }
        Ok(())
    }
}

impl Reads for Memory {
    fn home(&self) -> Home {
        Home::of(self.image().id)
    }
    fn alignment(&self) -> usize {
        self.image().steps.unwrap_or(PAGE)
    }
    fn partitions(&self) -> io::Result<Vec<u64>> {
        let mut ids: Vec<_> = self
            .image()
            .current
            .keys()
            .filter_map(|p| {
                p.strip_prefix("log/p-")?
                    .strip_suffix(".data")?
                    .parse()
                    .ok()
            })
            .collect();
        ids.sort_unstable();
        Ok(ids)
    }
    fn len(&self, path: &str) -> io::Result<u64> {
        self.image()
            .current
            .get(path)
            .map(|v| v.len() as u64)
            .ok_or_else(|| missing(path))
    }
    fn allocated(&self, path: &str) -> io::Result<u64> {
        let i = self.image();
        let len = i.current.get(path).ok_or_else(|| missing(path))?.len() as u64;
        Ok(len.max(i.allocated.get(path).copied().unwrap_or(0)))
    }
    fn has_slack(&self, path: &str) -> io::Result<bool> {
        Ok(self.allocated(path)? > self.len(path)?)
    }
    fn read_at(&self, path: &str, offset: u64, mut buf: AlignedBuf) -> Transfer {
        // Direct IO on a real disk refuses the same.
        let steps = self.alignment();
        let aligned = |n: usize| n.is_multiple_of(steps);
        if !aligned(offset as usize) || !aligned(buf.len()) || !aligned(buf.as_ptr().addr()) {
            return (buf, Err(invalid("misaligned direct IO")));
        }
        let mut i = self.image();
        if i.take(Fault::ReadPanic) {
            drop(i);
            panic!("injected read panic");
        }
        if path.ends_with(".data") {
            if let Some(Fault::ReadRefused(at)) = i.fault
                && (offset..offset + buf.len() as u64).contains(&at)
            {
                i.fault = None;
                let error = Error::new(ErrorKind::PermissionDenied, format!("refused {path}"));
                return (buf, Err(error));
            }
            if let Some(Fault::ReadLost(at) | Fault::ReadError(at) | Fault::ReadGlitch(at)) =
                i.fault
                && (offset..offset + buf.len() as u64).contains(&at)
            {
                i.fault = match i.fault {
                    Some(Fault::ReadLost(_)) => Some(Fault::ReadError(at)),
                    Some(Fault::ReadError(_)) => Some(Fault::ReadGlitch(at)),
                    _ => None,
                };
                #[cfg(target_os = "linux")]
                let error = Error::from_raw_os_error(libc::EIO);
                #[cfg(not(target_os = "linux"))]
                let error = Error::new(
                    ErrorKind::InvalidData,
                    format!("unreadable sector {path} at {at}"),
                );
                return (buf, Err(error));
            }
        }
        let most = match i.fault {
            Some(Fault::ShortReads { most, times }) => {
                let left = times.checked_sub(2);
                i.fault = left.map(|n| Fault::ShortReads { most, times: n + 1 });
                most
            }
            _ => usize::MAX,
        };
        i.touch(path);
        let Some(data) = i.current.get(path) else {
            return (buf, Err(missing(path)));
        };
        let slice = data.get(offset as usize..).unwrap_or_default();
        let n = buf.len().min(slice.len()).min(most);
        buf[..n].copy_from_slice(&slice[..n]);
        if let Some(Fault::ReadFlip(at)) = i.fault
            && path.ends_with(".data")
            && (offset..offset + n as u64).contains(&at)
        {
            buf[(at - offset) as usize] ^= 0x80;
            i.fault = None;
        }
        (buf, Ok(n))
    }
    fn read_meta(&self, path: &str) -> io::Result<Vec<u8>> {
        self.bytes(path).ok_or_else(|| missing(path))
    }
    fn capacity(&self) -> io::Result<u64> {
        Ok(self.image().capacity.unwrap_or(u64::MAX))
    }
    fn full(&self, _: u64, _: bool) -> io::Result<bool> {
        let i = self.image();
        Ok(i.full || i.filled)
    }
    fn headroom(&self) -> io::Result<u64> {
        let i = self.image();
        Ok(if i.full || i.filled {
            0
        } else {
            i.headroom.unwrap_or(u64::MAX)
        })
    }
}

impl Backend for Memory {
    fn truncate(&self, path: &str, len: u64) -> io::Result<()> {
        let mut i = self.image();
        i.allocated.remove(path);
        i.current
            .entry(path.into())
            .or_default()
            .resize(len as usize, 0);
        Ok(())
    }
    fn write_at(&self, path: &str, offset: u64, buf: AlignedBuf) -> Transfer {
        let mut i = self.image();
        if path.ends_with(".data") {
            if i.take(Fault::WritePanic) {
                drop(i);
                panic!("injected write panic");
            }
            if let Some(Fault::DataTear(at)) = i.fault {
                i.fault = None;
                i.write(path, offset as usize, &buf);
                if at < buf.len() {
                    i.write(path, offset as usize + at, &[0]);
                }
                i.sync(path).expect("block was written");
                return (buf, Err(Error::other(format!("torn block {path}"))));
            }
        }
        if path.ends_with(".index") && i.take(Fault::IndexWrite) {
            return (buf, Err(Error::other(format!("write {path}"))));
        }
        if path.ends_with(".data")
            && let Some(Fault::Tear(n)) = i.fault.take_if(|v| matches!(v, Fault::Tear(_)))
        {
            let n = n.min(buf.len());
            i.write(path, offset as usize, &buf[..n]);
            return (buf, i.sync(path).map(|_| n));
        }
        let n = buf.len();
        if let Err(e) = i.grow(path, offset as usize + n) {
            return (buf, Err(e));
        }
        i.write(path, offset as usize, &buf);
        (buf, Ok(n))
    }
    fn preallocate(&self, path: &str, offset: u64, len: u64) -> io::Result<()> {
        let mut i = self.image();
        if path.ends_with(".data") && i.take(Fault::NoSpace) {
            return Err(Error::new(ErrorKind::StorageFull, path.to_string()));
        }
        i.touch(path);
        i.grow(path, (offset + len) as usize)?;
        i.current.entry(path.into()).or_default();
        let bytes = i.allocated.entry(path.into()).or_default();
        *bytes = (*bytes).max(offset + len);
        Ok(())
    }
    fn write_meta(&self, path: &str, bytes: &[u8], append: bool) -> io::Result<()> {
        let mut i = self.image();
        if !append {
            i.current.remove(path);
        }
        let at = i.current.get(path).map_or(0, Vec::len);
        i.grow(path, at + bytes.len())?;
        if path == "meta.journal"
            && append
            && let Some(Fault::MetaZeros(n)) = i.fault
        {
            i.fault = None;
            let mut data = bytes.to_vec();
            data[n.min(bytes.len())..].fill(0);
            i.write(path, at, &data);
            i.sync(path)?;
            return Err(Error::other(format!("unwritten tail {path}")));
        }
        if let Some(Fault::MetaTear(n)) = i.fault.take_if(|v| matches!(v, Fault::MetaTear(_))) {
            i.write(path, at, &bytes[..n.min(bytes.len())]);
            i.sync(path)?;
            return Err(Error::other(format!("torn write {path}")));
        }
        i.write(path, at, bytes);
        Ok(())
    }
    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let mut i = self.image();
        let bytes = i.current.remove(from).ok_or_else(|| missing(from))?;
        i.current.insert(to.into(), bytes);
        i.rename = Some((from.into(), to.into()));
        Ok(())
    }
    fn sync_data(&self, path: &str) -> io::Result<()> {
        let mut i = self.image();
        if (path.ends_with(".data") && i.take(Fault::DataSync))
            || (!path.starts_with("log/") && i.take(Fault::MetaSync))
        {
            return Err(Error::other(format!("failed sync {path}")));
        }
        i.sync(path)
    }
    fn remove(&self, path: &str) -> io::Result<()> {
        let mut i = self.image();
        if i.take(Fault::RemovePanic) {
            drop(i);
            panic!("injected removal panic");
        }
        if i.take(Fault::Remove(0)) {
            return Err(Error::other(format!("remove {path}")));
        }
        if let Some(Fault::Remove(left)) = &mut i.fault {
            *left -= 1;
        }
        if i.current.remove(path).is_some() {
            i.allocated.remove(path);
            if path.starts_with("log/") {
                i.removed.insert(path.into());
            }
            i.filled &= !path.ends_with(".data");
        }
        Ok(())
    }
    fn sync_dir(&self, log: bool) -> io::Result<()> {
        let mut i = self.image();
        if i.take(Fault::DirectorySync) {
            return Err(Error::other("directory sync failed"));
        }
        if log {
            i.log_names = i
                .current
                .keys()
                .filter(|p| p.starts_with("log/"))
                .cloned()
                .collect();
        }
        if !log && let Some((from, to)) = i.rename.take() {
            let data = i.stable.remove(&from).ok_or_else(|| missing(&from))?;
            i.stable.insert(to, data);
        }
        Ok(())
    }
}
