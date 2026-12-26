//! Directories of nodes for tests, on a real disk.

use std::fs;
use std::path::{Path, PathBuf};

use autobus_core::id::Roles;

use crate::daemon::{InitOptions, init};

/// A directory that goes with this.
pub(crate) struct Scratch(pub PathBuf);

impl Scratch {
    pub fn empty(name: &str) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
        let dir = root.join(format!("autobus-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).expect("a directory");
        Self(dir)
    }

    /// One with a cluster of one node, which never ran.
    pub fn with_a_node(name: &str) -> Self {
        let place = Self::empty(name);
        let made = init(&InitOptions {
            data: place.data(),
            meta: None,
            advertise: "ws://127.0.0.1:7422".to_owned(),
            admin_key_out: place.0.join("admin.nk"),
            listen: "127.0.0.1:7422".parse().expect("an address"),
            metrics_listen: None,
            shards: 1,
            replication: 1,
            zone: None,
            roles: Roles::ALL,
            max_dedup_window_ms: None,
            allow_unsafe_fs: true,
        });
        made.expect("a node");
        place
    }

    /// The data directory of the node, which has its metadata as well.
    pub fn data(&self) -> PathBuf {
        self.0.join("data")
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
