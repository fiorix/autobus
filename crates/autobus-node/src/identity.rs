//! What a node has on record of itself, beside its store and its registry.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use autobus_core::id::{GenerationId, NodeId, ReplicaId};
use autobus_core::registry::{Genesis, RegistryView};
use autobus_nats::peer::NodeSigner;
use serde::{Deserialize, Serialize};

use crate::daemon::{Error, failed, replace, sync_dir};
use crate::format::from_json;

pub(crate) const NODE_FILE: &str = "node.json";
/// The node file while it is being written. The store knows this name as
/// one a provisioning run may leave behind.
pub(crate) const NODE_FILE_TMP: &str = "node.json.tmp";
pub(crate) const NODE_FILE_FORMAT: u32 = 3;
pub(crate) const NODE_KEY_FILE: &str = "node.key";
/// The registry directory of a node that was just made. The store knows this
/// name too.
pub(crate) const REGISTRY_DIR: &str = "registry";

// The node's local record of who it is. The registry is the authority for
// everything else.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct NodeFile {
    pub(crate) format: u32,
    pub(crate) node_id: u64,
    pub(crate) cluster_id: String,
    pub(crate) generation: String,
    pub(crate) store_id: String,
    pub(crate) listen: String,
    // Where the node shows its numbers. It shows them nowhere without it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) metrics_listen: Option<String>,
    pub(crate) advertise: String,
    // The directory of the registry, below that of the metadata. It has a
    // name of its own in each generation and for each member ID, so that a
    // node goes from one to the next with the rename of this file.
    pub(crate) registry: String,
    // The node's member id in consensus, and the configuration every
    // member of the generation started from. A node that joined received
    // both from its seed; neither can be derived later.
    pub(crate) replica: u32,
    pub(crate) consensus: ConsensusFile,
}

impl NodeFile {
    /// What consensus started from in the generation that the node ran in
    /// last. `None` if the file names none.
    pub(crate) fn genesis(&self) -> Option<Genesis> {
        let generation = self.generation.parse().ok()?;
        Some(self.consensus.genesis(generation))
    }

    /// Where its registry is.
    pub(crate) fn registry_dir(&self, meta: &Path) -> PathBuf {
        meta.join(&self.registry)
    }

    /// Has the node go on as `replica` of the generation of `genesis`, with
    /// the registry that `fill` writes into the empty directory it is given.
    /// Cut off at any point, the node is what it was.
    pub(crate) fn move_to(
        &mut self,
        meta: &Path,
        genesis: &Genesis,
        replica: ReplicaId,
        fill: impl FnOnce(&Path) -> Result<(), String>,
    ) -> Result<(), Error> {
        let generation = genesis.generation.to_string();
        let name = format!("{REGISTRY_DIR}-{generation:.8}-{replica}");
        let dir = meta.join(&name);
        if name == self.registry {
            return Err(failed("create", &dir, "it is the registry of the node now"));
        }
        // An earlier run can have been cut off here. Nothing uses what it left.
        match fs::remove_dir_all(&dir) {
            Err(error) if error.kind() != ErrorKind::NotFound => {
                return Err(failed("remove", &dir, error));
            }
            _ => fs::create_dir(&dir).map_err(|error| failed("create", &dir, error))?,
        }
        sync_dir(meta)?;
        fill(&dir).map_err(|why| failed("create the registry in", &dir, why))?;
        self.generation = generation;
        self.consensus = ConsensusFile::of(genesis);
        self.replica = replica.0;
        self.registry = name;
        self.publish(meta)
    }

    /// Makes this what the node has on record of itself, whole or not at all.
    pub(crate) fn publish(&self, meta: &Path) -> Result<(), Error> {
        let path = meta.join(NODE_FILE);
        let json = serde_json::to_vec_pretty(self);
        let json = json.map_err(|error| failed("write", &path, error))?;
        replace(&meta.join(NODE_FILE_TMP), &path, &json)
    }

    /// Whether `view` is of the cluster that this node belongs to. The
    /// registry sits beside the store and can be swapped for another one, in
    /// which the same node ID exists too.
    pub(crate) fn is_of(&self, view: &RegistryView) -> bool {
        let cluster = &view.cluster;
        let mut generations = cluster.generations.iter();
        cluster.cluster_id.to_string() == self.cluster_id
            && generations.any(|generation| generation.to_string() == self.generation)
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ConsensusFile {
    voters: Vec<u32>,
    leader_order: Vec<u32>,
    max_entry_bytes: u32,
    max_message_bytes: u32,
}

impl ConsensusFile {
    pub(crate) fn of(genesis: &Genesis) -> Self {
        Self {
            voters: genesis.voters.iter().map(|replica| replica.0).collect(),
            leader_order: genesis
                .leader_order
                .iter()
                .map(|replica| replica.0)
                .collect(),
            max_entry_bytes: genesis.max_entry_bytes,
            max_message_bytes: genesis.max_message_bytes,
        }
    }

    fn genesis(&self, generation: GenerationId) -> Genesis {
        Genesis {
            generation,
            voters: self.voters.iter().copied().map(ReplicaId).collect(),
            leader_order: self.leader_order.iter().copied().map(ReplicaId).collect(),
            max_entry_bytes: self.max_entry_bytes,
            max_message_bytes: self.max_message_bytes,
        }
    }
}

// A name and not a path: what it names can be removed one day.
pub(crate) fn is_registry_name(name: &str) -> bool {
    let rest = name.strip_prefix(REGISTRY_DIR);
    rest.is_some_and(|rest| {
        rest.bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
    })
}

/// Reads what a node has on record of itself. It must describe the same node
/// as the store: one that was moved under another identity is refused before
/// anything goes by it.
pub(crate) fn read_node_file(meta: &Path, node: NodeId, store_id: &str) -> Result<NodeFile, Error> {
    let path = meta.join(NODE_FILE);
    let bytes = fs::read(&path).map_err(|error| failed("read", &path, error))?;
    let file: NodeFile =
        from_json(&bytes, NODE_FILE_FORMAT).map_err(|why| failed("read", &path, why))?;
    if NodeId(file.node_id) != node || file.store_id != store_id {
        let why = "the store does not belong to this node";
        return Err(failed("open", &path, why));
    }
    if !is_registry_name(&file.registry) {
        let why = format!("{:?} is no name of a registry directory", file.registry);
        return Err(failed("read", &path, why));
    }
    Ok(file)
}

/// Reads the key of the node.
pub(crate) fn read_signer(meta: &Path) -> Result<NodeSigner, Error> {
    let path = meta.join(NODE_KEY_FILE);
    let seed = fs::read_to_string(&path).map_err(|error| failed("read", &path, error))?;
    let seed = seed_line(&seed).ok_or_else(|| failed("parse", &path, "it holds no key"))?;
    NodeSigner::from_seed(seed).map_err(|error| failed("parse", &path, error))
}

/// The seed in a node key file: its one line that is not a comment. A
/// file with none, or with more than one, is not a key this node made.
pub(crate) fn seed_line(text: &str) -> Option<&str> {
    let mut lines = text
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'));
    let seed = lines.next()?;
    lines.next().is_none().then_some(seed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::assert_fixed;

    #[test]
    fn the_file_of_a_node_is_what_version_1_wrote() {
        let text = r#"{
  "format": 3,
  "node_id": 2,
  "cluster_id": "01010101010101010101010101010101",
  "generation": "02020202020202020202020202020202",
  "store_id": "03030303030303030303030303030303",
  "listen": "127.0.0.1:8080",
  "metrics_listen": "127.0.0.1:9090",
  "advertise": "wss://two.example",
  "registry": "registry-02020202-4",
  "replica": 4,
  "consensus": {
    "voters": [
      1,
      4
    ],
    "leader_order": [
      4,
      1
    ],
    "max_entry_bytes": 524288,
    "max_message_bytes": 1048576
  }
}"#;
        assert_fixed::<NodeFile>(NODE_FILE_FORMAT, text);
        let without = text.replace("  \"metrics_listen\": \"127.0.0.1:9090\",\n", "");
        assert_ne!(without, text);
        assert_fixed::<NodeFile>(NODE_FILE_FORMAT, &without);
    }

    #[test]
    fn a_registry_directory_is_named_and_not_a_path() {
        for name in ["registry", "registry-0a1b2c3d-7"] {
            assert!(is_registry_name(name), "{name}");
        }
        for name in [
            "",
            ".",
            "log",
            "registry/..",
            "registry/../..",
            "/registry",
            "registry\n",
        ] {
            assert!(!is_registry_name(name), "{name:?}");
        }
    }
}
