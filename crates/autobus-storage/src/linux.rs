//! Linux storage and exclusive ownership of the paired directories.

mod provision;
pub use provision::ProvisionLock;

use std::collections::BTreeMap;
use std::ffi::OsStr;
use std::fs::{self, File, OpenOptions, TryLockError};
use std::io::{self, Error, ErrorKind, Read, Write};
use std::mem::MaybeUninit;
use std::os::fd::AsRawFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{FileExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::Waker;
use std::time::Instant;

use autobus_core::disk::{DiskCalls, StoreWork};
use autobus_core::id::NodeId;
use crc32c::crc32c;

use crate::block::Home;
use crate::inspect::{Look, Report, inspect};
use crate::io::{
    AlignedBuf, Backend, Device, Directories, PAGE, Reads, Role, Transfer, context, invalid,
};
use crate::journal::{Journal, check_number};
use crate::numbers::Syncs;
use crate::threaded::Threaded;
use crate::{Config, Store};

trait At<T> {
    fn at(self, action: &str, path: &Path) -> io::Result<T>;
}
impl<T> At<T> for io::Result<T> {
    fn at(self, action: &str, path: &Path) -> io::Result<T> {
        self.map_err(|e| context(action, &path.display().to_string(), e))
    }
}

struct Pair {
    data: PathBuf,
    meta: PathBuf,
    locks: Vec<File>,
    running: AtomicBool,
}

/// Exclusive DATA and META locks. Acquire before opening the registry.
/// Keep the guard through shutdown. The worker threads also retain the
/// locks until their last IO completes.
pub struct StoreLock {
    pair: Arc<Pair>,
    node: NodeId,
    id: [u8; 16],
}

/// DATA and META, held for somebody who only reads. Nothing in them changes,
/// not even the lock files. Several can hold them at a time, but not while a
/// node runs on them, and none can start until all are done.
///
/// A copy can lack a lock file, and then nothing keeps a node out. So call
/// [`check`](Self::check) once all is read that the store does not read, such
/// as the registry.
pub struct ReadLock {
    pair: Arc<Pair>,
    node: NodeId,
    id: [u8; 16],
    // The lock file of each directory, unless there was none.
    held: Vec<(PathBuf, Option<Inode>)>,
}

// The device and the number of a file.
type Inode = (u64, u64);

const STORE_MAGIC: &[u8; 8] = b"ABSTORE1";

// The number of the format is the last digit. Who is of another one says so,
// however long that is.
fn check_store_id(path: &Path, bytes: &[u8]) -> io::Result<()> {
    check_number(bytes, STORE_MAGIC, 1).at("read", path)
}

pub(crate) fn store_id_bytes(node: NodeId, id: [u8; 16]) -> Vec<u8> {
    let mut bytes = STORE_MAGIC.to_vec();
    bytes.extend_from_slice(&node.0.to_le_bytes());
    bytes.extend_from_slice(&id);
    bytes.extend_from_slice(&crc32c(&bytes).to_le_bytes());
    bytes
}

// Even a short first write must match the known parts of the format,
// including any checksum bytes that reached disk.
fn store_id_prefix(bytes: &[u8]) -> bool {
    if bytes.len() < STORE_MAGIC.len() {
        return STORE_MAGIC.starts_with(bytes);
    }
    bytes.starts_with(STORE_MAGIC)
        && (bytes.len() <= 32 || crc32c(&bytes[..32]).to_le_bytes().starts_with(&bytes[32..]))
}

fn sync_dir(path: &Path) -> io::Result<()> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .at("sync directory", path)
}
fn create_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut f = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .at("create", path)?;
    f.write_all(bytes)
        .and_then(|()| f.sync_all())
        .at("persist", path)
}
fn canonical(path: &Path, create: bool) -> io::Result<PathBuf> {
    if create {
        fs::create_dir_all(path).at("create directory", path)?;
    }
    let path = path.canonicalize().at("resolve", path)?;
    if create && let Some(parent) = path.parent() {
        sync_dir(parent)?;
    }
    Ok(path)
}

impl Pair {
    fn acquire(
        data: &Path,
        create: bool,
        allow: bool,
        resolve_meta: impl FnOnce(&Path) -> io::Result<PathBuf>,
    ) -> io::Result<Arc<Self>> {
        let lock = |path: &Path| {
            if !allow && !Linux::detect_fs(path)? {
                return Err(invalid(format!(
                    "unsupported filesystem for {}",
                    path.display()
                )));
            }
            Linux::lock_dir(path)
        };
        let data = canonical(data, create)?;
        // A provisioning attempt may still be publishing meta.ref.
        // Resolve the pair only after its writer has released DATA.
        let mut locks = vec![lock(&data)?];
        let meta = resolve_meta(&data)?;
        if data != meta {
            locks.push(lock(&meta)?);
        }
        Ok(Arc::new(Self {
            data,
            meta,
            locks,
            running: AtomicBool::new(false),
        }))
    }

    fn on_one_disk(&self) -> io::Result<bool> {
        let data = self.data.metadata().at("stat", &self.data)?.dev();
        let meta = self.meta.metadata().at("stat", &self.meta)?.dev();
        Ok(data == meta)
    }
}

// The metadata directory of a store that was there before.
fn paired(data: &Path, meta: Option<&Path>) -> io::Result<PathBuf> {
    let reference = data.join("meta.ref");
    let paired = match fs::read(&reference) {
        Ok(raw) => canonical(Path::new(OsStr::from_bytes(&raw)), false)?,
        Err(e) if e.kind() == ErrorKind::NotFound => data.to_path_buf(),
        Err(e) => return Err(e).at("read", &reference),
    };
    if let Some(path) = meta
        && canonical(path, false)? != paired
    {
        return Err(invalid(format!(
            "metadata directory conflicts with {}",
            reference.display()
        )));
    }
    Ok(paired)
}

fn identity(data: &Path) -> io::Result<(NodeId, [u8; 16])> {
    let path = data.join("store.id");
    let bytes = fs::read(&path).at("read", &path)?;
    check_store_id(&path, &bytes)?;
    if bytes.len() != 36 || !store_id_prefix(&bytes) {
        return Err(invalid(format!("invalid {}", path.display())));
    }
    let node = NodeId(u64::from_le_bytes(
        bytes[8..16].try_into().expect("checked node length"),
    ));
    let id = bytes[16..32].try_into().expect("checked store id length");
    Ok((node, id))
}

// Shared, and by a file that is only read. One that is not there was never
// locked by a node that still runs.
fn lock_to_read(dir: &Path) -> io::Result<Option<File>> {
    let path = dir.join("lock");
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW)
        .open(&path)
    {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        file => file.at("open", &path)?,
    };
    match file.try_lock_shared() {
        Ok(()) => Ok(Some(file)),
        Err(TryLockError::WouldBlock) => Err(Error::new(
            ErrorKind::WouldBlock,
            format!("a node is running on {}", dir.display()),
        )),
        Err(TryLockError::Error(e)) => Err(e).at("lock", &path),
    }
}

impl ReadLock {
    /// Holds the two directories of a store, without a change to them. Its
    /// filesystems can be any, also without direct IO.
    ///
    /// Fails with [`ErrorKind::WouldBlock`] while a node runs on it, or
    /// anything else that writes there.
    pub fn open(data: &Path, meta: Option<&Path>) -> io::Result<Self> {
        let data = canonical(data, false)?;
        let (mut held, mut locks) = (Vec::new(), Vec::new());
        let mut hold = |dir: &Path| -> io::Result<()> {
            let lock = lock_to_read(dir)?;
            let inode = lock.as_ref().map(File::metadata).transpose();
            let inode = inode.at("stat the lock of", dir)?;
            held.push((dir.to_owned(), inode.map(|of| (of.dev(), of.ino()))));
            locks.extend(lock);
            Ok(())
        };
        hold(&data)?;
        let meta = paired(&data, meta)?;
        if data != meta {
            hold(&meta)?;
        }
        let (node, id) = identity(&data)?;
        let running = AtomicBool::new(false);
        let pair = Arc::new(Pair {
            data,
            meta,
            locks,
            running,
        });
        Ok(Self {
            pair,
            node,
            id,
            held,
        })
    }

    /// Whether what was read since [`open`](Self::open) is of one piece. Fails
    /// with [`ErrorKind::WouldBlock`] if a node can have run meanwhile, also
    /// one that has stopped again.
    pub fn check(&self) -> io::Result<()> {
        for (dir, held) in &self.held {
            let path = dir.join("lock");
            let now = match fs::symlink_metadata(&path) {
                Err(e) if e.kind() == ErrorKind::NotFound => None,
                found => Some(found.at("stat", &path)?),
            };
            // Whoever starts makes the file if it is not there, and nobody
            // removes it.
            if now.map(|of| (of.dev(), of.ino())) != *held {
                return Err(Error::new(
                    ErrorKind::WouldBlock,
                    format!("a node was started on {} meanwhile", dir.display()),
                ));
            }
        }
        Ok(())
    }

    /// Locally generated identity of this data directory.
    pub fn store_id(&self) -> [u8; 16] {
        self.id
    }

    /// Node ID paired with this store.
    pub fn node_id(&self) -> NodeId {
        self.node
    }

    /// Canonical directory containing node.json and the registry.
    pub fn meta_dir(&self) -> &Path {
        &self.pair.meta
    }

    /// Looks into the store, and [checks](Self::check) that nobody changed it
    /// meanwhile. It takes `config` for nothing but the limits that say when
    /// the disk is full.
    pub fn inspect(&self, config: Config, look: Look) -> io::Result<Report> {
        let report = inspect(&self.reads(config)?, Some(self.node), look);
        // Such a node is also why something can have been missing.
        self.check()?;
        report
    }

    fn reads(&self, config: Config) -> io::Result<impl Reads + use<>> {
        let path = self.pair.data.join("store.id");
        let align = alignment(&File::open(&path).at("open", &path)?)?;
        let shared = self.pair.on_one_disk()?;
        let mut files = Files::new(self.pair.clone(), self.id, align, shared, config);
        files.only_read = true;
        let files = Arc::new(files);
        Ok(Linux { files, role: None })
    }
}

impl StoreLock {
    /// Creates an empty store and a random store ID. The host persists
    /// that ID together with the node ID in node.json.
    pub fn create(
        data: &Path,
        meta: Option<&Path>,
        node: NodeId,
        allow_unsafe_fs: bool,
    ) -> io::Result<Self> {
        let pair = Pair::acquire(data, true, allow_unsafe_fs, |data| match meta {
            Some(path) => canonical(path, true),
            None => Ok(data.to_path_buf()),
        })?;
        for path in [
            pair.data.join("store.id"),
            pair.data.join("meta.ref"),
            pair.data.join("meta.ref.tmp"),
            pair.data.join("log"),
            pair.meta.join("node.json"),
            pair.meta.join("meta.journal"),
            pair.meta.join("meta.head"),
            pair.meta.join("meta.checkpoint"),
        ] {
            if path.try_exists().at("check", &path)? {
                return Err(Error::new(
                    ErrorKind::AlreadyExists,
                    format!("store already exists at {}", path.display()),
                ));
            }
        }
        if pair.data != pair.meta {
            provision::persist_reference(&pair)?;
        }
        Self::initialize(pair, node)
    }

    fn initialize(pair: Arc<Pair>, node: NodeId) -> io::Result<Self> {
        let mut id = [0; 16];
        File::open("/dev/urandom")
            .at("open", Path::new("/dev/urandom"))?
            .read_exact(&mut id)
            .at("read store id from", Path::new("/dev/urandom"))?;
        create_file(&pair.data.join("store.id"), &store_id_bytes(node, id))?;
        let log = pair.data.join("log");
        fs::create_dir_all(&log).at("create", &log)?;
        sync_dir(&pair.data)?;
        let guard = Self { pair, node, id };
        Journal::init(&guard.device(Config::default())?)?;
        Ok(guard)
    }

    /// The metadata directory of the store in `data`, if it has a separate
    /// one. Takes no lock and changes nothing.
    ///
    /// Fails as [`StoreLock::open`] does if `meta` names another directory
    /// than the one that the store uses.
    pub fn separate_meta(data: &Path, meta: Option<&Path>) -> io::Result<Option<PathBuf>> {
        let data = canonical(data, false)?;
        let meta = paired(&data, meta)?;
        Ok((meta != data).then_some(meta))
    }

    /// Locks a previously initialized store. An omitted metadata path is
    /// resolved from DATA/meta.ref. Check identity before registry use.
    pub fn open(data: &Path, meta: Option<&Path>, allow_unsafe_fs: bool) -> io::Result<Self> {
        let pair = Pair::acquire(data, false, allow_unsafe_fs, |data| paired(data, meta))?;
        let (node, id) = identity(&pair.data)?;
        Ok(Self { pair, node, id })
    }
    /// Locally generated identity of this data directory.
    pub fn store_id(&self) -> [u8; 16] {
        self.id
    }
    /// Node ID paired with this store.
    pub fn node_id(&self) -> NodeId {
        self.node
    }
    /// Canonical directory containing node.json and the registry.
    pub fn meta_dir(&self) -> &Path {
        &self.pair.meta
    }

    // Nobody else gets any before these are dropped.
    fn files(&self, config: Config) -> io::Result<Files> {
        let align = alignment(&self.pair.locks[0])?;
        let shared = self.pair.on_one_disk()?;
        if self.pair.running.swap(true, Ordering::AcqRel) {
            return Err(Error::other("store already running"));
        }
        Ok(Files::new(
            self.pair.clone(),
            self.id,
            align,
            shared,
            config,
        ))
    }

    pub(crate) fn device(&self, config: Config) -> io::Result<Device> {
        let files = Arc::new(self.files(config)?);
        Ok(Device(Arc::new(Linux { files, role: None })))
    }

    /// Looks into the store as [`ReadLock::inspect`] does, for somebody who
    /// is about to change what lies beside it. No node and nobody else who
    /// looks can come in between, as long as this lock is held.
    ///
    /// Fails while the store runs on this lock.
    pub fn inspect(&self, config: Config, look: Look) -> io::Result<Report> {
        inspect(&self.reads(config)?, Some(self.node), look)
    }

    fn reads(&self, config: Config) -> io::Result<impl Reads + use<>> {
        let mut files = self.files(config)?;
        files.only_read = true;
        let files = Arc::new(files);
        Ok(Linux { files, role: None })
    }

    /// Checks node.json identity, verifies history, then starts the
    /// flusher and readers. A wake means the host should drain poll().
    pub fn start(
        &self,
        expected_node: NodeId,
        expected_id: [u8; 16],
        config: Config,
        waker: Waker,
    ) -> io::Result<Store> {
        if self.node != expected_node || self.id != expected_id {
            return Err(invalid("DATA/store.id disagrees with META/node.json"));
        }
        let d = self.device(config.clone())?;
        Store::open(d, config, Some(expected_node), |writer| {
            Ok(Box::new(Threaded::new(writer, waker)?))
        })
    }
}

struct Linux {
    files: Arc<Files>,
    // What the thread that has this does, unless it is the one that writes.
    role: Option<Role>,
}

struct Files {
    pair: Arc<Pair>,
    home: Home,
    align: usize,
    config: Config,
    shared: bool,
    // Nobody writes, so a filesystem without direct IO will do.
    only_read: bool,
    // Sync the same open file description that performed the writes,
    // including metadata appends, to observe deferred writeback errors.
    writing: Mutex<BTreeMap<String, Arc<File>>>,
    // By who asks and what for, also where one disk has it all.
    writes: DiskCalls,
    reads: DiskCalls,
    removals: DiskCalls,
    journal: DiskCalls,
    syncs: Mutex<Syncs>,
}
impl Files {
    fn new(pair: Arc<Pair>, id: [u8; 16], align: usize, shared: bool, config: Config) -> Self {
        Self {
            pair,
            home: Home::of(id),
            align,
            config,
            shared,
            only_read: false,
            writing: Mutex::default(),
            writes: DiskCalls::default(),
            reads: DiskCalls::default(),
            removals: DiskCalls::default(),
            journal: DiskCalls::default(),
            syncs: Mutex::default(),
        }
    }
}
impl Drop for Files {
    fn drop(&mut self) {
        self.pair.running.store(false, Ordering::Release);
    }
}

pub(super) fn fstatfs(f: &File) -> io::Result<libc::statfs> {
    let mut stats = MaybeUninit::uninit();
    // SAFETY: f stays open and the kernel initializes the entire statfs on success.
    if unsafe { libc::fstatfs(f.as_raw_fd(), stats.as_mut_ptr()) } != 0 {
        return Err(Error::last_os_error());
    }
    // SAFETY: fstatfs succeeded.
    Ok(unsafe { stats.assume_init() })
}

// Mountinfo can omit data= when the mode matches the superblock default,
// which can itself be writeback. Per-device options include the default.
pub(super) fn check_ext4(dev: libc::dev_t, sys_block: &Path, proc_ext4: &Path) -> io::Result<()> {
    let device = format!("{}:{}", libc::major(dev), libc::minor(dev));
    let link = sys_block.join(&device);
    let target = fs::read_link(&link).at("read device link", &link)?;
    let name = target
        .file_name()
        .ok_or_else(|| invalid(format!("missing device name in {}", link.display())))?;
    let path = proc_ext4.join(name).join("options");
    let options = fs::read(&path).at(&format!("read device {device} options from"), &path)?;
    let mut modes = options
        .split(|&b| b == b'\n')
        .filter(|line| line.starts_with(b"data="));
    let reason = match (modes.next(), modes.next()) {
        (Some(b"data=ordered" | b"data=journal"), None) => return Ok(()),
        (Some(b"data=writeback"), None) => "unsafe data=writeback",
        (None, _) => "missing data mode",
        (Some(_), _) => "unknown or ambiguous data mode",
    };
    Err(invalid(format!(
        "{reason} for device {device} in {}",
        path.display()
    )))
}

fn alignment(file: &File) -> io::Result<usize> {
    let mut info = MaybeUninit::uninit();
    // SAFETY: the fd is live, the empty C string is terminated and info
    // points to writable statx storage for the duration of the call.
    let rc = unsafe {
        libc::statx(
            file.as_raw_fd(),
            c"".as_ptr(),
            libc::AT_EMPTY_PATH,
            libc::STATX_DIOALIGN,
            info.as_mut_ptr(),
        )
    };
    if rc != 0 {
        return Ok(PAGE);
    }
    // SAFETY: the syscall succeeded. Only fields in stx_mask are used.
    let info = unsafe { info.assume_init() };
    let mut align = PAGE;
    if info.stx_mask & libc::STATX_DIOALIGN != 0 {
        align = align
            .max(info.stx_dio_mem_align as usize)
            .max(info.stx_dio_offset_align as usize);
    }
    if !align.is_power_of_two() {
        return Err(invalid("unsupported direct IO alignment"));
    }
    Ok(align)
}

impl Directories for Linux {
    type Guard = File;
    fn detect_fs(path: &Path) -> io::Result<bool> {
        let dir = File::open(path).at("open directory", path)?;
        let stats = fstatfs(&dir).at("fstatfs", path)?;
        // It has a sign with glibc and none with musl.
        match stats.f_type as libc::c_long {
            libc::EXT4_SUPER_MAGIC => {
                let dev = dir.metadata().at("read device of", path)?.dev();
                check_ext4(dev, Path::new("/sys/dev/block"), Path::new("/proc/fs/ext4"))
                    .at("check ext4 data mode for", path)?;
                Ok(true)
            }
            libc::TMPFS_MAGIC
            | libc::OVERLAYFS_SUPER_MAGIC
            | libc::NFS_SUPER_MAGIC
            | libc::FUSE_SUPER_MAGIC => Ok(false),
            _ => Ok(true),
        }
    }
    fn lock_dir(dir: &Path) -> io::Result<File> {
        let path = dir.join("lock");
        let file = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&path)
            .at("open", &path)?;
        file.try_lock().map_err(Error::from).at("lock", &path)?;
        Ok(file)
    }
}

// A file or directory, and the count of what it is for, unless it is part of
// a call that is counted as a whole.
struct Place<'a> {
    path: PathBuf,
    calls: Option<&'a DiskCalls>,
}

impl Place<'_> {
    fn count<T>(&self, call: impl FnOnce() -> T) -> T {
        match self.calls {
            Some(calls) => calls.count(call),
            None => call(),
        }
    }
    // By way of the cache if need be and `cached` allows it.
    fn read(&self, offset: u64, buf: &mut AlignedBuf, cached: bool) -> io::Result<usize> {
        let open = |action, flags| {
            self.call(action, |path| {
                OpenOptions::new()
                    .read(true)
                    .custom_flags(flags | libc::O_NOFOLLOW)
                    .open(path)
            })
        };
        let file = match open("open for direct IO", libc::O_DIRECT) {
            Err(e) if cached && e.kind() == ErrorKind::InvalidInput => open("open", 0)?,
            file => file?,
        };
        self.validate_io(&file, offset, buf)?;
        retry_interrupted(|| self.count(|| file.read_at(buf, offset)))
    }
    // One call into the kernel. Each is counted by itself, so that a disk
    // that is only slow is seen to answer.
    fn call<T>(&self, action: &str, call: impl FnOnce(&Path) -> io::Result<T>) -> io::Result<T> {
        let result = self.count(|| call(&self.path));
        result.at(action, &self.path)
    }
    fn metadata(&self) -> io::Result<fs::Metadata> {
        self.call("stat", Path::metadata)
    }
    fn sync_dir(&self) -> io::Result<()> {
        let dir = self.call("open directory", |path| File::open(path))?;
        self.call("sync directory", |_| dir.sync_all())
    }
    // Bytes in all, and those that are free.
    fn sizes(&self) -> io::Result<(u64, u64)> {
        let dir = self.call("open directory", |path| File::open(path))?;
        let s = self.call("fstatfs", |_| fstatfs(&dir))?;
        Ok((
            s.f_blocks.saturating_mul(s.f_bsize as u64),
            s.f_bavail.saturating_mul(s.f_bsize as u64),
        ))
    }
    fn validate_io(&self, f: &File, offset: u64, buf: &AlignedBuf) -> io::Result<()> {
        let align = self.count(|| alignment(f))?;
        if !offset.is_multiple_of(align as u64)
            || !buf.len().is_multiple_of(align)
            || !(buf.as_ptr() as usize).is_multiple_of(align)
        {
            return Err(invalid("misaligned direct IO"));
        }
        Ok(())
    }
}

impl Linux {
    fn data(&self, path: PathBuf) -> Place<'_> {
        let calls = match self.role {
            None => Some(&self.files.writes),
            Some(Role::Read) => Some(&self.files.reads),
            Some(Role::Remove) => Some(&self.files.removals),
            // A bad spot that nobody has asked for is no reason to give the
            // disk up, and what goes on here must not hide a read that hangs.
            Some(Role::Check) => None,
        };
        Place { path, calls }
    }
    fn meta(&self, path: PathBuf) -> Place<'_> {
        let calls = Some(&self.files.journal);
        Place { path, calls }
    }
    fn place(&self, name: &str) -> Place<'_> {
        if name.starts_with("log/") {
            self.data(self.files.pair.data.join(name))
        } else {
            self.meta(self.files.pair.meta.join(name))
        }
    }
    fn writer(&self, name: &str) -> io::Result<Arc<File>> {
        let mut writing = self
            .files
            .writing
            .lock()
            .map_err(|_| Error::other("file table poisoned"))?;
        if let Some(f) = writing.get(name) {
            return Ok(f.clone());
        }
        let f = self.place(name).call("open for direct IO", |path| {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW | libc::O_DIRECT)
                .open(path)
        })?;
        let file = Arc::new(f);
        writing.insert(name.to_owned(), file.clone());
        Ok(file)
    }
}

fn retry_interrupted<T>(mut op: impl FnMut() -> io::Result<T>) -> io::Result<T> {
    loop {
        match op() {
            Err(e) if e.kind() == ErrorKind::Interrupted => continue,
            result => return result,
        }
    }
}

impl Reads for Linux {
    fn home(&self) -> Home {
        self.files.home
    }
    fn alignment(&self) -> usize {
        self.files.align
    }
    // This and the reading of metadata are for a store that opens. Nobody
    // looks at the counts by then.
    fn partitions(&self) -> io::Result<Vec<u64>> {
        let path = self.files.pair.data.join("log");
        let mut parts = Vec::new();
        for item in fs::read_dir(&path).at("list", &path)? {
            let item = item.at("list", &path)?;
            let name = item.file_name();
            let Some(text) = name
                .to_str()
                .and_then(|s| s.strip_prefix("p-"))
                .and_then(|s| s.strip_suffix(".data"))
            else {
                continue;
            };
            let id = text
                .parse::<u64>()
                .map_err(|_| invalid(format!("invalid partition {}", item.path().display())))?;
            if id == 0
                || format!("{id:08}") != text
                || !item.file_type().at("stat", &item.path())?.is_file()
            {
                return Err(invalid(format!(
                    "invalid partition {}",
                    item.path().display()
                )));
            }
            parts.push(id);
        }
        parts.sort_unstable();
        Ok(parts)
    }
    fn len(&self, name: &str) -> io::Result<u64> {
        Ok(self.place(name).metadata()?.len())
    }
    fn allocated(&self, name: &str) -> io::Result<u64> {
        let m = self.place(name).metadata()?;
        Ok(m.blocks().saturating_mul(512))
    }
    fn has_slack(&self, name: &str) -> io::Result<bool> {
        let m = self.place(name).metadata()?;
        Ok(m.blocks().saturating_mul(512) > m.len())
    }
    fn read_at(&self, name: &str, offset: u64, mut buf: AlignedBuf) -> Transfer {
        let place = self.place(name);
        let cached = self.files.only_read;
        // Several threads share this count. Memory answers all but the last
        // step, which must not look like a disk that goes on.
        let result = if matches!(self.role, Some(Role::Read)) {
            let path = place.path.clone();
            place.count(|| Place { path, calls: None }.read(offset, &mut buf, cached))
        } else {
            place.read(offset, &mut buf, cached)
        };
        (buf, result)
    }
    fn read_meta(&self, name: &str) -> io::Result<Vec<u8>> {
        let path = self.place(name).path;
        fs::read(&path).at("read", &path)
    }
    fn capacity(&self) -> io::Result<u64> {
        Ok(self.data(self.files.pair.data.clone()).sizes()?.0)
    }
    fn full(&self, extra: u64, recovering: bool) -> io::Result<bool> {
        let space = self.space()?;
        let threshold = if recovering {
            space.reserve.saturating_add(space.growth)
        } else {
            space.reserve
        };
        Ok(space.free.saturating_sub(extra) <= threshold || !space.metadata)
    }
    fn headroom(&self) -> io::Result<u64> {
        Ok(self.space()?.left())
    }
}

impl Backend for Linux {
    fn truncate(&self, name: &str, len: u64) -> io::Result<()> {
        let place = self.place(name);
        let file = place.call("open", |path| {
            OpenOptions::new()
                .write(true)
                .custom_flags(libc::O_NOFOLLOW)
                .open(path)
        })?;
        place.call("truncate", |_| file.set_len(len))?;
        self.files
            .writing
            .lock()
            .map_err(|_| Error::other("file table poisoned"))?
            .insert(name.into(), Arc::new(file));
        Ok(())
    }
    fn write_at(&self, name: &str, offset: u64, buf: AlignedBuf) -> Transfer {
        let result = (|| {
            let file = self.writer(name)?;
            let place = self.place(name);
            place.validate_io(&file, offset, &buf)?;
            retry_interrupted(|| place.count(|| file.write_at(&buf, offset)))
        })();
        (buf, result)
    }
    fn preallocate(&self, name: &str, offset: u64, len: u64) -> io::Result<()> {
        let f = self.writer(name)?;
        let offset = i64::try_from(offset).map_err(|_| invalid("allocation offset overflow"))?;
        let len = i64::try_from(len).map_err(|_| invalid("allocation length overflow"))?;
        let place = self.place(name);
        let preallocate = || {
            // SAFETY: the file remains open and the offsets fit the kernel ABI.
            if unsafe { libc::fallocate(f.as_raw_fd(), libc::FALLOC_FL_KEEP_SIZE, offset, len) }
                != 0
            {
                return Err(Error::last_os_error());
            }
            Ok(())
        };
        retry_interrupted(|| place.count(preallocate)).at("preallocate", &place.path)
    }
    fn write_meta(&self, name: &str, bytes: &[u8], append: bool) -> io::Result<()> {
        let place = self.place(name);
        let mut f = place.call("open", |path| {
            OpenOptions::new()
                .write(true)
                .append(append)
                .create(!append)
                .truncate(!append)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(path)
        })?;
        place.call("write", |_| f.write_all(bytes))?;
        self.files
            .writing
            .lock()
            .map_err(|_| Error::other("file table poisoned"))?
            .insert(name.into(), Arc::new(f));
        Ok(())
    }
    fn rename(&self, from: &str, to: &str) -> io::Result<()> {
        let from = self.place(from).path;
        self.place(to).call("install", |to| fs::rename(from, to))
    }
    fn sync_data(&self, name: &str) -> io::Result<()> {
        let place = self.place(name);
        let file = self
            .files
            .writing
            .lock()
            .map_err(|_| Error::other("file table poisoned"))?
            .remove(name);
        let f = match file {
            Some(f) => f,
            None => Arc::new(place.call("open for sync", |path| File::open(path))?),
        };
        let is_data = name.starts_with("log/");
        let start = Instant::now();
        let result = place.call("sync", |_| {
            if is_data || name == "meta.journal" {
                f.sync_data()
            } else {
                f.sync_all()
            }
        });
        let took = start.elapsed();
        let mut syncs = self.files.syncs.lock().unwrap_or_else(|e| e.into_inner());
        match is_data {
            true => syncs.data.observe(took),
            false => syncs.journal.observe(took),
        }
        result
    }
    fn remove(&self, name: &str) -> io::Result<()> {
        // The space of a file is free only once nobody has it open.
        self.discard_index(name);
        let place = self.place(name);
        match place.call("remove", |path| fs::remove_file(path)) {
            Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
            result => result,
        }
    }
    fn discard_index(&self, path: &str) {
        if let Ok(mut files) = self.files.writing.lock() {
            files.remove(path);
        }
    }
    fn discard_handles(&self) {
        if let Ok(mut files) = self.files.writing.lock() {
            files.clear();
        }
    }
    fn sync_dir(&self, log: bool) -> io::Result<()> {
        if log {
            self.data(self.files.pair.data.join("log")).sync_dir()
        } else {
            self.meta(self.files.pair.meta.clone()).sync_dir()
        }
    }
    fn disks(&self) -> StoreWork {
        StoreWork {
            writes: self.files.writes.work(),
            reads: self.files.reads.work(),
            removals: self.files.removals.work(),
            journal: self.files.journal.work(),
        }
    }
    fn syncs(&self) -> Syncs {
        let syncs = self.files.syncs.lock();
        syncs.unwrap_or_else(|e| e.into_inner()).clone()
    }
    fn only(&self, role: Role) -> Option<Device> {
        let files = self.files.clone();
        let role = Some(role);
        Some(Device(Arc::new(Self { files, role })))
    }
}

pub(crate) struct Space {
    // Free once both buffers are on disk.
    free: u64,
    reserve: u64,
    growth: u64,
    // A metadata device of its own has room.
    metadata: bool,
}

impl Space {
    pub fn new(cfg: &Config, shared: bool, (capacity, free): (u64, u64), metadata: bool) -> Self {
        let growth = cfg
            .allocation_step
            .saturating_mul(2)
            .saturating_add(cfg.segment_bytes as u64);
        let meta = if shared { cfg.meta_reserve } else { 0 };
        let reserve =
            (capacity / 100 * u64::from(cfg.reserve_pct)).max(growth.saturating_add(meta));
        // A probe may finish after a whole swap, with the other buffer
        // already full. Neither buffer can be refused by the writer.
        let pending = (cfg.buffer_bytes as u64)
            .saturating_mul(2)
            .saturating_add(cfg.allocation_step);
        Self {
            free: free.saturating_sub(pending),
            reserve,
            growth,
            metadata,
        }
    }

    pub fn left(&self) -> u64 {
        if self.metadata {
            self.free.saturating_sub(self.reserve)
        } else {
            0
        }
    }
}

impl Linux {
    fn space(&self) -> io::Result<Space> {
        let (cfg, pair, shared) = (&self.files.config, &self.files.pair, self.files.shared);
        let data = self.data(pair.data.clone()).sizes()?;
        let metadata = shared || self.meta(pair.meta.clone()).sizes()?.1 > cfg.meta_reserve;
        Ok(Space::new(cfg, shared, data, metadata))
    }
}

// Made without a program: until it runs, its process holds the locks of
// all tests that go on beside this one.
#[cfg(test)]
pub(crate) fn mkfifo(path: &Path) -> io::Result<()> {
    let name = std::ffi::CString::new(path.as_os_str().as_encoded_bytes())?;
    // SAFETY: the name is terminated and lives until the call returns.
    if unsafe { libc::mkfifo(name.as_ptr(), 0o600) } != 0 {
        return Err(Error::last_os_error()).at("make a pipe", path);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    // The files of /proc refuse it as other filesystems do.
    #[test]
    fn a_look_reads_where_there_is_no_direct_io_and_a_store_does_not() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target")
            .join(format!("autobus-cached-{}", std::process::id()));
        let file = "/proc/version";
        let read = |d: &dyn Reads| {
            let buf = AlignedBuf::new(PAGE, d.alignment()).unwrap();
            let (buf, result) = d.read_at(file, 0, buf);
            result.map(|n| buf[..n].to_vec())
        };
        let lock = StoreLock::create(&root, None, NodeId(1), false).unwrap();
        let error = read(lock.device(Config::default()).unwrap().reads()).unwrap_err();
        assert!(error.to_string().contains("direct IO"), "{error}");
        let bytes = read(&lock.reads(Config::default()).unwrap()).unwrap();
        assert_eq!(bytes, fs::read(file).unwrap());
        drop(lock);
        let look = ReadLock::open(&root, None).unwrap();
        let bytes = read(&look.reads(Config::default()).unwrap()).unwrap();
        assert_eq!(bytes, fs::read(file).unwrap());
        fs::remove_dir_all(&root).unwrap();
    }

    // Calls that are made uncounted, or for the other disk, change the
    // numbers.
    #[test]
    fn each_call_to_a_disk_is_counted_for_what_it_is_for() {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../target")
            .join(format!("autobus-calls-{}", std::process::id()));
        let (data, meta) = (root.join("data"), root.join("meta"));
        let lock = StoreLock::create(&data, Some(&meta), NodeId(1), false).unwrap();
        // As if the metadata had a disk of its own.
        let shared = false;
        let files = Arc::new(Files::new(
            lock.pair.clone(),
            lock.id,
            PAGE,
            shared,
            Config::default(),
        ));
        let d = Linux { files, role: None };
        let reader = d.only(Role::Read).unwrap();
        let remover = d.only(Role::Remove).unwrap();
        let checker = d.only(Role::Check).unwrap();
        let page = || AlignedBuf::new(PAGE, PAGE).unwrap();
        let (one, two) = ("log/p-00000001.data", "log/p-00000002.data");
        let mut last = [0; 4];
        let mut counts = |what: &str, expected: [u64; 4], call: &dyn Fn() -> io::Result<()>| {
            call().unwrap();
            let work = d.disks();
            let work = [work.writes, work.reads, work.journal, work.removals];
            assert!(work.iter().all(|work| !work.owes()), "{what}");
            let now = work.map(|work| work.started);
            let made = std::array::from_fn(|at| now[at] - last[at]);
            assert_eq!(made, expected, "{what}");
            last = now;
        };
        let writes = |calls| [calls, 0, 0, 0];
        let journal = |calls| [0, 0, calls, 0];
        // Direct IO also asks how it has to be aligned.
        counts("open and write", writes(3), &|| {
            d.write_at(one, 0, page()).1.map(drop)
        });
        counts("write", writes(2), &|| {
            d.write_at(one, 4096, page()).1.map(drop)
        });
        counts("preallocate", writes(1), &|| d.preallocate(one, 0, 16384));
        counts("open and preallocate", writes(2), &|| {
            d.preallocate(two, 0, 4096)
        });
        counts("open and read", writes(3), &|| {
            d.read_at(one, 0, page()).1.map(drop)
        });
        counts("read for a reader", [0, 1, 0, 0], &|| {
            reader.read_at(one, 0, page()).1.map(drop)
        });
        counts("read to look for damage", [0; 4], &|| {
            checker.read_at(one, 0, page()).1.map(drop)
        });
        counts("fail to read for a reader", [0, 1, 0, 0], &|| {
            let read = reader.read_at("log/none", 0, page()).1;
            assert_eq!(read.unwrap_err().kind(), ErrorKind::NotFound);
            Ok(())
        });
        counts("length", writes(1), &|| d.len(one).map(drop));
        counts("allocation", writes(1), &|| d.allocated(one).map(drop));
        counts("slack", writes(1), &|| d.has_slack(one).map(drop));
        counts("open and truncate", writes(2), &|| d.truncate(one, 4096));
        counts("sync", writes(1), &|| d.sync_data(one));
        counts("open and sync", writes(2), &|| d.sync_data(one));
        counts("open and sync the files", writes(2), &|| d.sync_dir(true));
        counts("size", writes(2), &|| d.capacity().map(drop));
        counts("space", [2, 0, 2, 0], &|| d.full(0, false).map(drop));
        counts("room", [2, 0, 2, 0], &|| d.headroom().map(drop));
        // Also one that is open for the writer, and one that is gone.
        counts("write for the last time", writes(2), &|| {
            d.write_at(two, 0, page()).1.map(drop)
        });
        for _ in 0..2 {
            counts("remove", [0, 0, 0, 1], &|| remover.remove(two));
            assert!(d.files.writing.lock().unwrap().get(two).is_none());
        }
        counts("open and sync for a remover", [0, 0, 0, 2], &|| {
            remover.sync_dir(true)
        });
        counts("open and append", journal(2), &|| {
            d.write_meta("meta.journal", b"", true)
        });
        counts("sync the journal", journal(1), &|| {
            d.sync_data("meta.journal")
        });
        counts("open and write metadata", journal(2), &|| {
            d.write_meta("a.tmp", b"a", false)
        });
        counts("open and sync metadata", journal(3), &|| {
            d.sync_data("a.tmp")?;
            d.sync_data("a.tmp")
        });
        counts("rename", journal(1), &|| d.rename("a.tmp", "a"));
        counts("open and sync the metadata directory", journal(2), &|| {
            d.sync_dir(false)
        });
        drop((reader, remover));
        drop(d);
        drop(lock);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn retry_only_interrupted_calls() {
        let mut calls = 0;
        let count = retry_interrupted(|| {
            calls += 1;
            if calls == 1 {
                Err(Error::from(io::ErrorKind::Interrupted))
            } else {
                Ok(7)
            }
        })
        .unwrap();
        assert_eq!((count, calls), (7, 2));
        let err = retry_interrupted::<()>(|| Err(Error::from_raw_os_error(libc::EIO))).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(libc::EIO));
    }
}
