//! A disk in memory that can fail any operation and lose power after any.

use std::collections::BTreeMap;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use crate::files::{Content, Files, Reads};

/// What a power cut leaves of bytes that were written and never synced.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Unsynced {
    Lost,
    Half,
    Zeroed,
    Kept,
}

/// The bytes of a file. Blocks of zeros are left out: there are many in a
/// boundary, and some tests keep thousands of disks at once.
#[derive(Clone, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
struct Sparse {
    len: usize,
    blocks: BTreeMap<usize, Vec<u8>>,
}

impl Sparse {
    const BLOCK: usize = 512;

    fn write(&mut self, mut at: usize, mut bytes: &[u8]) {
        self.len = self.len.max(at + bytes.len());
        while !bytes.is_empty() {
            let (index, from) = (at / Self::BLOCK, at % Self::BLOCK);
            let (part, rest) = bytes.split_at(bytes.len().min(Self::BLOCK - from));
            let zeros = || vec![0; Self::BLOCK];
            let block = self.blocks.entry(index).or_insert_with(zeros);
            block[from..][..part.len()].copy_from_slice(part);
            if block.iter().all(|byte| *byte == 0) {
                self.blocks.remove(&index);
            }
            (at, bytes) = (at + part.len(), rest);
        }
    }

    fn to_vec(&self) -> Vec<u8> {
        let mut bytes = vec![0; self.len];
        for (index, block) in &self.blocks {
            let rest = &mut bytes[index * Self::BLOCK..];
            let len = rest.len().min(Self::BLOCK);
            rest[..len].copy_from_slice(&block[..len]);
        }
        bytes
    }
}

impl From<&[u8]> for Sparse {
    fn from(bytes: &[u8]) -> Self {
        let mut sparse = Self::default();
        sparse.write(0, bytes);
        sparse
    }
}

#[derive(Clone, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Inode {
    live: Sparse,
    durable: Sparse,
    /// A sync failed. Later ones claim success without writing the pages
    /// that failed, as Linux does.
    poisoned: bool,
}

impl Inode {
    pub fn synced(content: impl AsRef<[u8]>) -> Self {
        let content = Sparse::from(content.as_ref());
        Self {
            live: content.clone(),
            durable: content,
            poisoned: false,
        }
    }
}

/// Where `new` differs from the shorter `old`.
fn differences(old: &[u8], new: &[u8]) -> Vec<usize> {
    const BLOCK: usize = 4_096;
    let blocks = old.chunks(BLOCK).zip(new.chunks(BLOCK)).enumerate();
    let changed = blocks.filter(|(_, (old, new))| !new.starts_with(old));
    let bytes = changed.flat_map(|(block, (old, new))| {
        let bytes = old.iter().zip(new).enumerate();
        let differ = bytes.filter(|(_, (old, new))| old != new);
        differ.map(move |(at, _)| block * BLOCK + at)
    });
    bytes.collect()
}

#[derive(Clone, Debug, Default, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct Disk {
    pub inodes: Vec<Inode>,
    pub names: BTreeMap<&'static str, usize>,
    pub durable_names: BTreeMap<&'static str, usize>,
    /// How many changed something so far.
    pub operations: usize,
    /// Which of them fails, counted from zero.
    pub fail_at: Option<usize>,
}

impl Disk {
    /// Counts an operation that changes something and tells whether it is
    /// the one to fail.
    fn fails(&mut self) -> bool {
        self.operations += 1;
        Some(self.operations - 1) == self.fail_at
    }

    fn inode(&mut self, name: &str) -> io::Result<&mut Inode> {
        let index = self.names.get(name).copied();
        let index = index.ok_or(io::Error::from(io::ErrorKind::NotFound))?;
        Ok(&mut self.inodes[index])
    }

    pub fn after_power_cut(&self, unsynced: Unsynced, names_survive: bool) -> Self {
        let disk = self.clone().without_orphans();
        let inodes = disk.inodes.iter().map(|inode| {
            if inode.durable == inode.live {
                return Inode {
                    poisoned: false,
                    ..inode.clone()
                };
            }
            let (old, new) = (inode.durable.to_vec(), inode.live.to_vec());
            // Nothing here makes a file shorter.
            let (changed, added) = (differences(&old, &new), &new[old.len()..]);
            let mut content = old.clone();
            match unsynced {
                Unsynced::Lost => {}
                Unsynced::Kept => content.clone_from(&new),
                Unsynced::Zeroed => {
                    for at in changed {
                        content[at] = 0;
                    }
                    content.resize(new.len(), 0);
                }
                Unsynced::Half => {
                    let half = (changed.len() + added.len()) / 2;
                    for at in changed.iter().take(half) {
                        content[*at] = new[*at];
                    }
                    let more = half.saturating_sub(changed.len());
                    content.extend_from_slice(&added[..more]);
                }
            }
            Inode::synced(content)
        });
        let names = if names_survive {
            disk.names.clone()
        } else {
            disk.durable_names.clone()
        };
        let disk = Self {
            inodes: inodes.collect(),
            durable_names: names.clone(),
            names,
            operations: 0,
            fail_at: None,
        };
        disk.without_orphans()
    }

    /// Drops the content no name leads to, so that disks that look the same
    /// are equal.
    fn without_orphans(self) -> Self {
        let mut disk = Self {
            inodes: Vec::new(),
            names: BTreeMap::new(),
            durable_names: BTreeMap::new(),
            ..self
        };
        let mut moved = BTreeMap::new();
        for (old, new) in [
            (&self.names, &mut disk.names),
            (&self.durable_names, &mut disk.durable_names),
        ] {
            for (name, index) in old {
                let to = *moved.entry(*index).or_insert_with(|| {
                    disk.inodes.push(self.inodes[*index].clone());
                    disk.inodes.len() - 1
                });
                new.insert(*name, to);
            }
        }
        disk
    }
}

#[cfg(test)]
impl Disk {
    pub fn after_restart(&self) -> Self {
        Self {
            operations: 0,
            fail_at: None,
            ..self.clone()
        }
        .without_orphans()
    }

    pub fn file(&self, name: &str) -> Vec<u8> {
        self.inodes[self.names[name]].live.to_vec()
    }

    /// A disk with these files, all of them synced.
    pub fn of(files: &[(&'static str, &[u8])]) -> Self {
        let names = files.iter().enumerate().map(|(at, (name, _))| (*name, at));
        let names: BTreeMap<_, _> = names.collect();
        Self {
            inodes: files.iter().map(|(_, file)| Inode::synced(file)).collect(),
            durable_names: names.clone(),
            names,
            ..Self::default()
        }
    }

    /// `self`, all of it synced, with other content in one file.
    pub fn with_file(&self, name: &str, content: impl AsRef<[u8]>) -> Self {
        let mut disk = self.after_power_cut(Unsynced::Kept, true);
        let index = disk.names[name];
        disk.inodes[index] = Inode::synced(content);
        disk
    }
}

/// A disk that outlives the registry on it. While paused, a sync blocks.
#[derive(Clone, Debug, Default)]
pub(crate) struct Memory(Arc<(Mutex<Disk>, Gate, AtomicBool)>);

#[derive(Debug, Default)]
struct Gate {
    /// Whether it is closed, and how many wait at it.
    state: Mutex<(bool, usize)>,
    changed: Condvar,
}

impl Gate {
    fn wait(&self) {
        let mut state = self.state.lock().expect("gate");
        state.1 += 1;
        self.changed.notify_all();
        while state.0 {
            state = self.changed.wait(state).expect("gate");
        }
        state.1 -= 1;
    }
}

#[cfg(test)]
impl Gate {
    fn close(&self, closed: bool) {
        self.state.lock().expect("gate").0 = closed;
        self.changed.notify_all();
    }

    fn wait_for_someone(&self) {
        let mut state = self.state.lock().expect("gate");
        while state.1 == 0 {
            state = self.changed.wait(state).expect("gate");
        }
    }
}

impl Memory {
    pub fn new(disk: Disk) -> Self {
        let memory = Self::default();
        *memory.disk() = disk;
        memory
    }

    pub fn disk(&self) -> MutexGuard<'_, Disk> {
        self.0.0.lock().expect("disk")
    }
}

#[cfg(test)]
impl Memory {
    pub fn content(&self, name: &str) -> Vec<u8> {
        self.disk().file(name)
    }

    pub fn pause(&self, paused: bool) {
        self.0.1.close(paused);
    }

    /// Returns once a sync waits for the pause to end.
    pub fn wait_until_hanging(&self) {
        self.0.1.wait_for_someone();
    }

    /// Makes every later sync panic.
    pub fn panic_on_sync(&self) {
        self.0.2.store(true, Ordering::SeqCst);
    }

    pub fn fail_next(&self) {
        let mut disk = self.disk();
        disk.fail_at = Some(disk.operations);
    }

    /// Fails the sync after the next append.
    pub fn fail_next_sync(&self) {
        let mut disk = self.disk();
        disk.fail_at = Some(disk.operations + 1);
    }
}

fn failure() -> io::Error {
    io::Error::other("injected")
}

impl Reads for Memory {
    fn read(&mut self, name: &'static str) -> Option<Content> {
        let mut disk = self.disk();
        let inode = disk.inode(name).ok()?;
        Some(Content {
            bytes: inode.live.to_vec(),
            error: None,
        })
    }
}

impl Files for Memory {
    fn create(&mut self, name: &'static str, parts: &[&[u8]]) -> io::Result<()> {
        let bytes = parts.concat();
        let mut disk = self.disk();
        let fails = disk.fails();
        let written = if fails { bytes.len() / 2 } else { bytes.len() };
        disk.inodes.push(Inode {
            live: bytes[..written].into(),
            ..Inode::default()
        });
        let index = disk.inodes.len() - 1;
        disk.names.insert(name, index);
        if fails { Err(failure()) } else { Ok(()) }
    }

    fn append(&mut self, name: &'static str, bytes: &[u8]) -> io::Result<()> {
        let mut disk = self.disk();
        let fails = disk.fails();
        let written = if fails { bytes.len() / 2 } else { bytes.len() };
        let live = &mut disk.inode(name)?.live;
        live.write(live.len, &bytes[..written]);
        if fails { Err(failure()) } else { Ok(()) }
    }

    fn write_at(&mut self, name: &'static str, at: u64, bytes: &[u8]) -> io::Result<()> {
        let mut disk = self.disk();
        let fails = disk.fails();
        let written = if fails { bytes.len() / 2 } else { bytes.len() };
        let live = &mut disk.inode(name)?.live;
        assert!(at as usize + bytes.len() <= live.len, "behind the end");
        live.write(at as usize, &bytes[..written]);
        if fails { Err(failure()) } else { Ok(()) }
    }

    fn sync(&mut self, name: &'static str) -> io::Result<()> {
        self.0.1.wait();
        assert!(!self.0.2.load(Ordering::SeqCst), "injected panic");
        let mut disk = self.disk();
        let fails = disk.fails();
        let inode = disk.inode(name)?;
        inode.poisoned |= fails;
        if fails {
            return Err(failure());
        }
        if !inode.poisoned {
            inode.durable = inode.live.clone();
        }
        Ok(())
    }

    fn rename(&mut self, from: &'static str, to: &'static str) -> io::Result<()> {
        let mut disk = self.disk();
        if disk.fails() {
            return Err(failure());
        }
        let index = disk.names.remove(from);
        let index = index.ok_or(io::Error::from(io::ErrorKind::NotFound))?;
        disk.names.insert(to, index);
        Ok(())
    }

    fn sync_dir(&mut self) -> io::Result<()> {
        let mut disk = self.disk();
        if disk.fails() {
            return Err(failure());
        }
        disk.durable_names = disk.names.clone();
        Ok(())
    }
}

/// Every distinct disk that can be found after whatever wrote to `disk`
/// stopped.
#[cfg(test)]
pub(crate) fn aftermaths(disk: &Disk) -> Vec<(String, Disk)> {
    let mut all = vec![("process restart".to_owned(), disk.after_restart())];
    for unsynced in [
        Unsynced::Lost,
        Unsynced::Half,
        Unsynced::Zeroed,
        Unsynced::Kept,
    ] {
        for names in [false, true] {
            let disk = disk.after_power_cut(unsynced, names);
            if all.iter().all(|(_, other)| *other != disk) {
                all.push((format!("{unsynced:?}, names {names}"), disk));
            }
        }
    }
    all
}
