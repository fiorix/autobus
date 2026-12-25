//! A look at a node that does not run. Nothing in its directories changes.

use std::path::{Path, PathBuf};

use autobus_core::id::NodeId;
pub use autobus_storage::inspect;
use autobus_storage::{Config, ReadLock};

use self::inspect::{Look, Report};
use crate::daemon::{Error, failed, hex, is_initialised, read_node_file};

/// Who a node is by its own record. For all else the registry counts.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Identity {
    /// The cluster.
    pub cluster: String,
    /// The recovery generation that it ran in last.
    pub generation: String,
    /// Its member ID in consensus.
    pub replica: u32,
    /// The URL that it was set up with. The registry can have another one.
    pub advertise: String,
}

/// What is in the directories of a node.
#[derive(Debug)]
pub struct Inspection {
    /// The node that the store belongs to.
    pub node: NodeId,
    /// The ID of the store, in hex.
    pub store_id: String,
    /// The directory with the metadata.
    pub meta: PathBuf,
    /// What the node has on record of itself.
    pub identity: Result<Identity, Error>,
    /// What is in its store.
    pub store: Result<Report, Error>,
}

/// Looks into the store below `data`. No node can start on it meanwhile.
///
/// Fails if a node runs there, or if there is none. What is damaged beyond
/// that is told in its place, so that the rest can still be seen.
pub fn inspect(data: &Path, look: Look) -> Result<Inspection, Error> {
    if !is_initialised(data) {
        return Err(failed("inspect", data, "not an initialised data directory"));
    }
    let lock = ReadLock::open(data, None).map_err(|error| failed("inspect", data, error))?;
    let meta = lock.meta_dir().to_path_buf();
    let store_id = hex(&lock.store_id());
    let identity = read_node_file(&meta, lock.node_id(), &store_id);
    let store = lock.inspect(Config::default(), look);
    Ok(Inspection {
        node: lock.node_id(),
        store_id,
        meta,
        identity: identity.map(|node| Identity {
            cluster: node.cluster_id,
            generation: node.generation,
            replica: node.replica,
            advertise: node.advertise,
        }),
        store: store.map_err(|error| failed("read the store in", data, error)),
    })
}
