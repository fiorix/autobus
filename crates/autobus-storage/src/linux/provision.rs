//! Exclusive ownership before the registry has assigned a node ID.

use std::ffi::OsStr;
use std::fs::{self, Metadata};
use std::io::{self, Error, ErrorKind};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use autobus_core::id::NodeId;

use super::{
    At, Pair, StoreLock, canonical, check_store_id, create_file, store_id_prefix, sync_dir,
};
use crate::journal::{Journal, check_format};

/// Holds both store locks while an init or join obtains its identity.
/// Keep the key, registry and snapshot under this guard. Publish
/// `node.json` last, under the returned [`StoreLock`].
pub struct ProvisionLock {
    pair: Arc<Pair>,
}

impl ProvisionLock {
    /// Locks a new or unfinished store. With separate metadata this
    /// persists its path before the caller can write a join key. A retry
    /// can omit `meta` once that pairing is complete.
    ///
    /// Refuses a published node, a conflicting pair, payload files or
    /// journal evidence of a boot. Leaves the node key and registry to
    /// the caller, including on a retry. In a shared directory use
    /// `node.key.tmp` and `node.json.tmp` for staged files and keep
    /// the registry's working files under `registry/`.
    pub fn acquire(data: &Path, meta: Option<&Path>, allow_unsafe_fs: bool) -> io::Result<Self> {
        let pair = Pair::acquire(data, true, allow_unsafe_fs, |data| {
            absent(&data.join("node.json"))?;
            resolve(data, meta)
        })?;
        validate(&pair)?;
        if pair.data != pair.meta {
            persist_reference(&pair)?;
        }
        Ok(Self { pair })
    }

    /// The canonical directory for the key, registry and node file.
    pub fn meta_dir(&self) -> &Path {
        &self.pair.meta
    }

    /// Creates a fresh store ID and empty journal without releasing
    /// either lock. Only the store's own unfinished files are replaced.
    pub fn create(self, node: NodeId) -> io::Result<StoreLock> {
        let pair = self.pair;
        validate(&pair)?;
        if pair.data != pair.meta {
            let path = pair.data.join("meta.ref");
            if small_file(&path)?.as_deref() != Some(pair.meta.as_os_str().as_bytes()) {
                return Err(occupied(&path));
            }
        }
        // Never truncate through an existing inode. A crash at any
        // point still leaves only empty or initial files for a retry.
        for path in [pair.data.join("store.id"), pair.meta.join("meta.journal")] {
            if metadata(&path)?.is_some() {
                fs::remove_file(&path).at("remove unfinished file", &path)?;
            }
        }
        StoreLock::initialize(pair, node)
    }
}

fn occupied(path: &Path) -> Error {
    Error::new(
        ErrorKind::AlreadyExists,
        format!("cannot provision over {}", path.display()),
    )
}

fn metadata(path: &Path) -> io::Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(info) => Ok(Some(info)),
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).at("inspect", path),
    }
}

fn absent(path: &Path) -> io::Result<()> {
    if metadata(path)?.is_some() {
        return Err(occupied(path));
    }
    Ok(())
}

// Only identity files, path references and the initial journal frame
// can belong to an unfinished store. Never read a running log into RAM.
fn small_file(path: &Path) -> io::Result<Option<Vec<u8>>> {
    let Some(info) = metadata(path)? else {
        return Ok(None);
    };
    if !info.is_file() || info.nlink() != 1 || info.len() > libc::PATH_MAX as u64 {
        return Err(occupied(path));
    }
    fs::read(path).at("read", path).map(Some)
}

fn resolve(data: &Path, requested: Option<&Path>) -> io::Result<PathBuf> {
    let reference = data.join("meta.ref");
    let Some(bytes) = small_file(&reference)? else {
        return match requested {
            Some(path) => canonical(path, true),
            None => Ok(data.to_path_buf()),
        };
    };
    let saved = Path::new(OsStr::from_bytes(&bytes));
    if saved.is_absolute() && saved.try_exists().at("check", saved)? {
        let paired = canonical(saved, false)?;
        if paired == data
            || requested
                .map(|p| canonical(p, false))
                .transpose()?
                .is_some_and(|p| p != paired)
        {
            return Err(occupied(&reference));
        }
        return Ok(paired);
    }
    // An older creator wrote the path directly before creating log/.
    // Only an explicit matching path can complete a short first write.
    let Some(path) = requested else {
        return Err(occupied(&reference));
    };
    let path = canonical(path, false)?;
    if path == data || !path.as_os_str().as_bytes().starts_with(&bytes) {
        return Err(occupied(&reference));
    }
    absent(&data.join("log"))?;
    Ok(path)
}

pub(super) fn persist_reference(pair: &Pair) -> io::Result<()> {
    let path = pair.data.join("meta.ref");
    let bytes = pair.meta.as_os_str().as_bytes();
    let tmp = pair.data.join("meta.ref.tmp");
    if small_file(&path)?.as_deref() == Some(bytes) {
        absent(&tmp)?;
    } else {
        if let Some(part) = small_file(&tmp)? {
            if !bytes.starts_with(&part) {
                return Err(occupied(&tmp));
            }
            fs::remove_file(&tmp).at("remove incomplete reference", &tmp)?;
        }
        create_file(&tmp, bytes)?;
        fs::rename(&tmp, &path).at("publish metadata reference", &path)?;
    }
    sync_dir(&pair.data)
}

fn validate(pair: &Pair) -> io::Result<()> {
    let data = &pair.data;
    let meta = &pair.meta;
    absent(&data.join("node.json"))?;
    for entry in fs::read_dir(data).at("list", data)? {
        let path = entry.at("read directory entry", data)?.path();
        let name = path.file_name().and_then(OsStr::to_str);
        let known = match name {
            Some("lock" | "store.id" | "log") => true,
            Some("meta.ref" | "meta.ref.tmp") => data != meta,
            Some("meta.journal" | "node.key" | "node.key.tmp" | "node.json.tmp" | "registry") => {
                data == meta
            }
            _ => false,
        };
        if !known && !meta.starts_with(&path) {
            return Err(occupied(&path));
        }
    }
    for name in [
        "node.json",
        "meta.head",
        "meta.checkpoint",
        "meta.checkpoint.tmp",
        "meta.journal.tmp",
    ] {
        absent(&meta.join(name))?;
    }
    if data != meta {
        for name in ["store.id", "meta.ref", "log"] {
            absent(&meta.join(name))?;
        }
    }
    let log = data.join("log");
    if let Some(info) = metadata(&log)?
        && (!info.is_dir() || fs::read_dir(&log).at("list", &log)?.next().is_some())
    {
        return Err(occupied(&log));
    }
    let id = data.join("store.id");
    if let Some(bytes) = small_file(&id)? {
        check_store_id(&id, &bytes)?;
        if !store_id_prefix(&bytes) {
            return Err(occupied(&id));
        }
    }
    let journal = meta.join("meta.journal");
    if let Some(bytes) = small_file(&journal)? {
        check_format(&bytes).at("read", &journal)?;
        if !Journal::initial_prefix(&bytes) {
            return Err(occupied(&journal));
        }
    }
    Ok(())
}
