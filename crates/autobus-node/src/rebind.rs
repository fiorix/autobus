//! A node whose registry is lost or cannot be read, and that goes on as the
//! same node under a new member ID in consensus.
//!
//! The operation that asks for the ID is on the disk before anybody hears of
//! it, and the ID is the node's own with the rename of its record. However
//! often this is cut off and begun again, it ends in one ID.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};

use autobus_core::id::{ClusterId, NodeId, ReplicaId, Slot};
use autobus_core::registry::Genesis;
use autobus_core::wire::{JoinRefusal, RebindRequest, SeedRequest};
use autobus_nats::peer::{JoinError, JoinOutcome, NodeSigner, dial_join};
use autobus_registry::{Admitted, LocalRegistry, Snapshot};
use autobus_storage::inspect::Look;
use autobus_storage::{Config, StoreLock};
use serde::{Deserialize, Serialize};

use crate::daemon::{
    Error, JOIN_WAIT, ca_bundle, failed, hex, is_initialised, pull, random, replace, sync_dir,
    unhex,
};
use crate::identity::{
    ConsensusFile, NodeFile, REGISTRY_DIR, is_registry_name, read_node_file, read_signer,
};

const REBIND_FILE: &str = "rebind.json";
const REBIND_FILE_TMP: &str = "rebind.json.tmp";
const FORMAT: u32 = 1;

/// What a seed gave a node that asked for a new member ID.
struct Given {
    node: NodeId,
    replica: ReplicaId,
    genesis: Genesis,
    through: Slot,
    snapshot: Snapshot,
}

/// Why a node has no new member ID.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Denied {
    /// The cluster gave none for this operation. The node is what it was.
    No(String),
    /// It may have given one. Only the same operation finds out.
    Unknown(String),
}

/// A node with a new member ID.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Rebound {
    /// The node.
    pub node: NodeId,
    /// The member ID that it had.
    pub previous: u32,
    /// The one it has now.
    pub replica: u32,
    /// The directory of its registry.
    pub registry: PathBuf,
    /// Every other directory of a registry beside it, which nothing uses any
    /// more.
    pub unused: Vec<PathBuf>,
}

// The operation, from before it is asked for until the node has its answer.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct RebindFile {
    format: u32,
    operation: String,
    generation: String,
    previous: u32,
}

struct Claim {
    meta: PathBuf,
    file: RebindFile,
    operation: [u8; 16],
}

impl Claim {
    // The operation that `node` has under way below `meta`, if there is one.
    // It ends with the generation that it was asked for in: the registry that
    // the node got for the next one knows it by the ID that it has.
    fn find(meta: &Path, node: &NodeFile) -> Result<Option<Self>, Error> {
        let path = meta.join(REBIND_FILE);
        let bytes = match fs::read(&path) {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            bytes => bytes.map_err(|error| failed("read", &path, error))?,
        };
        let file: RebindFile =
            serde_json::from_slice(&bytes).map_err(|error| failed("parse", &path, error))?;
        if file.format != FORMAT {
            let why = format!("unsupported format {}", file.format);
            return Err(failed("read", &path, why));
        }
        let operation = unhex(&file.operation);
        let operation = operation.ok_or_else(|| failed("read", &path, "it names no operation"))?;
        let claim = Self {
            meta: meta.to_path_buf(),
            file,
            operation,
        };
        if claim.file.generation != node.generation {
            claim.end()?;
            return Ok(None);
        }
        Ok(Some(claim))
    }

    // Begins one, and has it on the disk before it returns.
    fn begin(meta: &Path, node: &NodeFile) -> Result<Self, Error> {
        let operation = random()?;
        let file = RebindFile {
            format: FORMAT,
            operation: hex(&operation),
            generation: node.generation.clone(),
            previous: node.replica,
        };
        let path = meta.join(REBIND_FILE);
        let json = serde_json::to_vec_pretty(&file);
        let json = json.map_err(|error| failed("write", &path, error))?;
        replace(&meta.join(REBIND_FILE_TMP), &path, &json)?;
        Ok(Self {
            meta: meta.to_path_buf(),
            file,
            operation,
        })
    }

    // Whether the node has the ID that it asked for.
    fn is_through(&self, node: &NodeFile) -> bool {
        self.file.previous != node.replica
    }

    fn end(self) -> Result<(), Error> {
        let path = self.meta.join(REBIND_FILE);
        fs::remove_file(&path).map_err(|error| failed("remove", &path, error))?;
        sync_dir(&self.meta)
    }
}

/// Refuses to run a node that has asked for a new member ID and does not have
/// it. The cluster may have given it one, and then takes nothing from the old.
pub(crate) fn settle(meta: &Path, node: &NodeFile) -> Result<(), Error> {
    match Claim::find(meta, node)? {
        None => Ok(()),
        Some(claim) if claim.is_through(node) => claim.end(),
        Some(claim) => Err(failed(
            "run the node in",
            &claim.meta,
            "it has asked for a new member ID and has no answer yet: \
             run local rebind-registry again",
        )),
    }
}

/// Has the node below `data`, which does not run, go on under a new member ID
/// that the cluster gives it through the node at `seed`.
///
/// It keeps its store, and with that everything it has promised about records.
/// What it promised in consensus is lost with its registry, so the cluster
/// gives a voter none. Cut off at any point, this is finished by the next one.
pub async fn rebind(data: &Path, seed: &str, ca: Option<&Path>) -> Result<Rebound, Error> {
    let ca = ca_bundle(ca)?;
    let ask =
        async |signer: &NodeSigner, request| ask_seed(seed, ca.as_deref(), signer, request).await;
    rebind_with(data, ask).await
}

async fn ask_seed(
    seed: &str,
    ca: Option<&[u8]>,
    signer: &NodeSigner,
    request: RebindRequest,
) -> Result<Given, Denied> {
    let asked = dial_join(seed, signer, SeedRequest::Rebind(request), ca, JOIN_WAIT).await;
    let answer = asked.map_err(|error| {
        let why = format!("{seed}: {error}");
        match error {
            // It was not asked for anything.
            JoinError::Config(_)
            | JoinError::WrongCluster { .. }
            | JoinError::BadSignature
            | JoinError::Rejected(_) => Denied::No(why),
            _ => Denied::Unknown(why),
        }
    })?;
    match answer {
        JoinOutcome::Refused(JoinRefusal::Retry) => Err(Denied::Unknown(format!(
            "{seed} cannot reach the registry now, or did not hear what became of it"
        ))),
        JoinOutcome::Refused(refusal) => Err(Denied::No(format!(
            "{seed} refused it: {}",
            refusal_text(refusal)
        ))),
        JoinOutcome::Admitted {
            node,
            replica,
            genesis,
            through,
            link,
        } => {
            let snapshot = pull(link, through).await.map_err(|error| {
                Denied::Unknown(format!("read the registry from {seed}: {error}"))
            })?;
            Ok(Given {
                node,
                replica,
                genesis,
                through,
                snapshot,
            })
        }
    }
}

fn refusal_text(refusal: JoinRefusal) -> String {
    match refusal {
        JoinRefusal::WrongCluster => "it is a node of another cluster".to_owned(),
        JoinRefusal::Unknown => "the cluster has no such node under this key".to_owned(),
        JoinRefusal::Blocked => "the node is blocked or removed".to_owned(),
        JoinRefusal::OtherGeneration => {
            "the cluster runs in another generation than this node did".to_owned()
        }
        JoinRefusal::StillVotes => {
            "the node votes, and what it promised as a voter is lost: demote it first, \
             through another node"
                .to_owned()
        }
        JoinRefusal::StillRuns => {
            "the node counts as up: it runs elsewhere, or the others have yet to notice \
             that it stopped"
                .to_owned()
        }
        JoinRefusal::OtherBoot => {
            "the cluster knows another start of this node as the last than its store does: \
             the store was set back, or is an old copy, and cannot go on as this node"
                .to_owned()
        }
        JoinRefusal::Rebound { replica, .. } => {
            format!("the node has got member ID {replica} since, and this is an old copy of it")
        }
        JoinRefusal::Retry
        | JoinRefusal::Token
        | JoinRefusal::NotReachable { .. }
        | JoinRefusal::Joined
        | JoinRefusal::Pinned { .. } => "it answered something else".to_owned(),
    }
}

// The same with whatever `ask` gets from the cluster.
async fn rebind_with(
    data: &Path,
    ask: impl AsyncFnOnce(&NodeSigner, RebindRequest) -> Result<Given, Denied>,
) -> Result<Rebound, Error> {
    let refused = |why: &str| failed("rebind the registry in", data, why);
    if !is_initialised(data) {
        return Err(refused("not an initialised data directory"));
    }
    let lock = StoreLock::open(data, None, true);
    let lock = lock.map_err(|error| failed("open the store in", data, error))?;
    let meta = lock.meta_dir().to_path_buf();
    let mut node = read_node_file(&meta, lock.node_id(), &hex(&lock.store_id()))?;
    let (claim, is_new) = match Claim::find(&meta, &node)? {
        Some(claim) => (claim, false),
        None => (Claim::begin(&meta, &node)?, true),
    };
    let previous = claim.file.previous;
    if claim.is_through(&node) {
        claim.end()?;
        return Ok(rebound(&meta, &node, previous));
    }
    let cluster = node.cluster_id.parse();
    let cluster: ClusterId = cluster.map_err(|_| refused("its cluster is not one"))?;
    let genesis = node.genesis();
    let genesis = genesis.ok_or_else(|| refused("its generation is not one"))?;
    let generation = genesis.generation;
    let signer = read_signer(&meta)?;
    let store = lock.inspect(Config::default(), Look::Headers);
    let store = store.map_err(|error| failed("read the store in", data, error))?;
    let request = RebindRequest {
        cluster,
        generation,
        node: lock.node_id(),
        previous: ReplicaId(previous),
        operation: claim.operation,
        last_boot: store.last_boot,
    };
    let given = match ask(&signer, request.clone()).await {
        Ok(given) => given,
        Err(Denied::No(why)) => {
            // An operation of an earlier run may have been carried out, and
            // the no can have another reason, such as a node that was blocked
            // since. Without the operation nobody would learn the ID.
            if is_new {
                claim.end()?;
            }
            return Err(refused(&why));
        }
        Err(Denied::Unknown(why)) => {
            return Err(refused(&format!("{why}. Run this again to find out")));
        }
    };
    if given.node != lock.node_id() || given.genesis.generation != generation {
        return Err(refused("the seed answered for another node or generation"));
    }
    if given.replica == request.previous {
        return Err(refused("the seed gave it the member ID that it had"));
    }

    // One that a run before this one was cut off in. Nothing ever used it.
    let name = format!("{REGISTRY_DIR}-{:.8}-{}", node.generation, given.replica);
    let dir = meta.join(&name);
    match fs::remove_dir_all(&dir) {
        Err(error) if error.kind() != ErrorKind::NotFound => {
            return Err(failed("remove", &dir, error));
        }
        _ => fs::create_dir(&dir).map_err(|error| failed("create", &dir, error))?,
    }
    sync_dir(&meta)?;
    let consensus = ConsensusFile::of(&given.genesis);
    let itself = Admitted {
        cluster,
        key: signer.node_key(),
        node: given.node,
        replica: given.replica,
        genesis: given.genesis,
        through: given.through,
        last_boot: store.last_boot,
    };
    LocalRegistry::join(&dir, itself, given.snapshot)
        .map_err(|error| failed("create the registry in", &dir, format!("{error:?}")))?;
    node.replica = given.replica.0;
    node.registry = name;
    node.consensus = consensus;
    node.publish(&meta)?;
    claim.end()?;
    Ok(rebound(&meta, &node, previous))
}

fn rebound(meta: &Path, node: &NodeFile, previous: u32) -> Rebound {
    let registry = node.registry_dir(meta);
    let entries = fs::read_dir(meta).into_iter().flatten().flatten();
    let mut unused: Vec<PathBuf> = entries
        .map(|entry| entry.path())
        .filter(|path| {
            let name = path.file_name().and_then(|name| name.to_str());
            *path != registry && path.is_dir() && name.is_some_and(is_registry_name)
        })
        .collect();
    unused.sort();
    Rebound {
        node: NodeId(node.node_id),
        previous,
        replica: node.replica,
        registry,
        unused,
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use autobus_core::id::{GenerationId, Roles};

    use super::*;
    use crate::daemon::{InitOptions, init};

    struct Scratch(PathBuf);

    impl Scratch {
        // A directory with a node that never ran.
        fn with_a_node(name: &str) -> Self {
            let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target");
            let dir = root.join(format!("autobus-rebind-{name}-{}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            fs::create_dir_all(&dir).expect("a directory");
            let made = init(&InitOptions {
                data: dir.join("data"),
                meta: None,
                advertise: "ws://127.0.0.1:7422".to_owned(),
                admin_key_out: dir.join("admin.nk"),
                listen: "127.0.0.1:7422".parse().expect("an address"),
                shards: 1,
                replication: 1,
                zone: None,
                roles: Roles::ALL,
                max_dedup_window_ms: None,
                allow_unsafe_fs: true,
            });
            made.expect("a node");
            Self(dir)
        }

        fn data(&self) -> PathBuf {
            self.0.join("data")
        }

        fn claim(&self) -> Option<RebindFile> {
            let file = fs::read(self.data().join(REBIND_FILE)).ok()?;
            Some(serde_json::from_slice(&file).expect("readable"))
        }

        fn node(&self) -> NodeFile {
            let lock = StoreLock::open(&self.data(), None, true).expect("a store");
            let id = hex(&lock.store_id());
            read_node_file(&self.data(), lock.node_id(), &id).expect("a node")
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    async fn an_operation_is_on_the_disk_before_it_is_asked_for_and_until_there_is_an_answer() {
        let place = Scratch::with_a_node("claim");
        let asked = RefCell::new(Vec::new());
        let rebind = async |denied: Denied| {
            let ask = async |_: &NodeSigner, request: RebindRequest| {
                let claim = place.claim().expect("it is on the disk");
                assert_eq!(claim.operation, hex(&request.operation));
                assert_eq!(request.previous, ReplicaId(claim.previous));
                assert_eq!(request.last_boot, None);
                asked.borrow_mut().push(request.operation);
                Err(denied)
            };
            let refused = rebind_with(&place.data(), ask).await;
            refused.expect_err("there is no answer").to_string()
        };
        // A no to the first question ends it, and the node runs as before.
        let why = rebind(Denied::No("the node votes".to_owned())).await;
        assert!(why.contains("the node votes"), "{why}");
        assert_eq!(place.claim(), None);
        settle(&place.data(), &place.node()).expect("nothing is under way");
        // Without an answer the node does not run, whatever is said later.
        for denied in [
            Denied::Unknown("timed out".to_owned()),
            Denied::No("the node votes".to_owned()),
            Denied::Unknown("timed out".to_owned()),
        ] {
            rebind(denied).await;
            let why = settle(&place.data(), &place.node()).expect_err("under way");
            assert!(why.to_string().contains("rebind-registry"), "{why}");
        }
        let asked = asked.into_inner();
        assert_ne!(asked[0], asked[1]);
        assert!(asked[2..].iter().all(|again| *again == asked[1]));
    }

    #[tokio::test]
    async fn an_answer_that_was_taken_in_ends_the_operation_wherever_it_was_cut_off() {
        let place = Scratch::with_a_node("taken");
        let begin = || {
            let mut node = place.node();
            Claim::begin(&place.data(), &node).expect("written");
            node.replica += 1;
            node.publish(&place.data()).expect("written");
            node
        };
        // The start of the node ends it.
        let node = begin();
        settle(&place.data(), &node).expect("it has its ID");
        assert_eq!(place.claim(), None);
        // So does the command, and asks for no other ID.
        let node = begin();
        let ask = async |_: &NodeSigner, _: RebindRequest| panic!("nothing is to be asked");
        let rebound = rebind_with(&place.data(), ask).await.expect("done before");
        assert_eq!(rebound.replica, node.replica);
        assert_eq!(rebound.previous, node.replica - 1);
        assert_eq!(rebound.unused, Vec::<PathBuf>::new());
        assert_eq!(place.claim(), None);
        // One from before a recovery of the cluster is over as well, and the
        // next one is another.
        let mut node = place.node();
        let old = Claim::begin(&place.data(), &node).expect("written");
        node.generation = GenerationId([9; 16]).to_string();
        node.publish(&place.data()).expect("written");
        settle(&place.data(), &node).expect("it is over");
        assert_eq!(place.claim(), None);
        replace(
            &place.data().join(REBIND_FILE_TMP),
            &place.data().join(REBIND_FILE),
            &serde_json::to_vec(&old.file).expect("text"),
        )
        .expect("written");
        let ask = async |_: &NodeSigner, request: RebindRequest| {
            assert_ne!(request.operation, old.operation);
            assert_eq!(request.generation, GenerationId([9; 16]));
            Err(Denied::Unknown("timed out".to_owned()))
        };
        let refused = rebind_with(&place.data(), ask).await;
        refused.expect_err("there is no answer");
    }
}
