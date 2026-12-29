//! What can be done with a node that does not run. A look or an export changes
//! nothing in its directories.

use std::io::{self, ErrorKind};
use std::path::{Path, PathBuf};

use autobus_core::codec::{Decode, Encode};
use autobus_core::codec_struct;
use autobus_core::id::{ClientKey, NodeId, Permissions, ReplicaId};
use autobus_core::registry::{Genesis, NodeState, RegistryView};
use autobus_core::wire::Digest;
pub use autobus_registry::Inspection as Registry;
use autobus_registry::Refusal;
pub use autobus_storage::inspect;
use autobus_storage::{Config, ReadLock, StoreLock};
use bytes::Bytes;
use sha2::{Digest as _, Sha256};

use self::inspect::{Look, Report};
use crate::daemon::{Error, failed, hex, is_initialised, write_private};
use crate::format::another;
use crate::grants::Voucher;
use crate::identity::{NodeFile, read_node_file, read_signer};
pub use crate::rebind::{Compared, Rebound, rebind};
pub use crate::recover::{Bundle, Installed, Preparation, Prepared, install, prepare};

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
    /// What its registry holds, and why it would not open. Nobody can look
    /// into it without the record of the node.
    pub registry: Option<Registry>,
    /// Whether that is the registry of another cluster or another node.
    pub is_strange: bool,
    /// What is in its store.
    pub store: Result<Report, Error>,
}

impl Inspection {
    /// Why a start of the node would not open its registry, if that is known
    /// and it would not.
    pub fn registry_refusal(&self) -> Option<String> {
        let registry = self.registry.as_ref()?;
        match &registry.refusal {
            Some(refusal) => Some(refusal_text(refusal)),
            None => self.is_strange.then(|| STRANGE.to_owned()),
        }
    }
}

pub(crate) const UNUSED: &str = "not an initialised data directory";
pub(crate) const STRANGE: &str = "it belongs to another cluster or another node";

pub(crate) fn refusal_text(refusal: &Refusal) -> String {
    match refusal.place {
        Some(place) => format!("{}, in {} at {}", refusal.error, place.file, place.offset),
        None => refusal.error.to_string(),
    }
}

// What a node that does not run has on record of itself, and where.
pub(crate) struct Itself {
    pub(crate) node: NodeId,
    store_id: String,
    pub(crate) meta: PathBuf,
    pub(crate) file: Result<NodeFile, Error>,
}

impl Itself {
    pub(crate) fn read(node: NodeId, store_id: [u8; 16], meta: &Path) -> Self {
        let store_id = hex(&store_id);
        Self {
            node,
            file: read_node_file(meta, node, &store_id),
            store_id,
            meta: meta.to_path_buf(),
        }
    }

    // What the registry of the node holds, and whether it is that of another.
    pub(crate) fn look(&self, file: &NodeFile, genesis: &Genesis) -> (Registry, bool) {
        let dir = file.registry_dir(&self.meta);
        let found = autobus_registry::inspect(&dir, genesis, ReplicaId(file.replica));
        let strange = found.view.as_deref().is_some_and(|view| {
            // Without a refusal the registry is open to exactly one member. A
            // damaged one can end before it knew of any.
            let nobody = found.refusal.is_none();
            found.node.map_or(nobody, |node| node != self.node) || !file.is_of(view)
        });
        (found, strange)
    }

    // The same for somebody who goes by nothing else. The error says why
    // nobody can.
    fn registry(&self) -> Result<(Registry, Genesis), String> {
        let file = self.file.as_ref().map_err(ToString::to_string)?;
        let genesis = file.genesis();
        let genesis = genesis.ok_or("the generation of the node is not one")?;
        match self.look(file, &genesis) {
            (_, true) => Err(STRANGE.to_owned()),
            (found, false) => Ok((found, genesis)),
        }
    }
}

// The lock on a node that does not run. No node can start there while this is
// held, and others can look as well.
struct Stopped {
    lock: ReadLock,
    itself: Itself,
}

impl Stopped {
    fn open(data: &Path) -> Result<Self, Error> {
        if !is_initialised(data) {
            return Err(failed("inspect", data, UNUSED));
        }
        let lock = ReadLock::open(data, None).map_err(|error| failed("inspect", data, error))?;
        let itself = Itself::read(lock.node_id(), lock.store_id(), lock.meta_dir());
        Ok(Self { lock, itself })
    }

    // Whether nobody has changed what was read so far. A copy of a node can
    // lack the lock files, and then nothing keeps one from starting on it.
    fn check(&self, data: &Path) -> Result<(), Error> {
        let whole = self.lock.check();
        whole.map_err(|error| failed("read", data, error))
    }
}

// Takes the lock on the node below `data`, which does not run, for a command
// that changes it. `meta` is the directory of its metadata, as far as somebody
// named it. If it is a separate one and nobody did, nothing is locked: they may
// not know that it changes, and in a copy it is that of the original.
pub(crate) fn lock_to_change(data: &Path, meta: Option<&Path>) -> io::Result<StoreLock> {
    let refused = |why: String| Err(io::Error::new(ErrorKind::InvalidInput, why));
    if !is_initialised(data) {
        return refused(UNUSED.to_owned());
    }
    // Before the lock, which makes a file where there is none.
    if let (Some(separate), None) = (StoreLock::separate_meta(data, meta)?, meta) {
        return refused(unnamed(data, &separate));
    }
    // What nobody named is in `data`, or it is not opened.
    StoreLock::open(data, Some(meta.unwrap_or(data)), true)
}

// It names the danger first: whoever only does what the end says changes the
// original of a copy.
fn unnamed(data: &Path, meta: &Path) -> String {
    let (data, meta) = (data.display(), meta.display());
    format!(
        "its metadata is in {meta}, and this changes it there. If {data} is a copy, that is still \
         the metadata of the original node: copy what is in it into {data} as well, and then \
         remove {data}/meta.ref. Only if you mean the node that uses it, add --meta-dir {meta}"
    )
}

/// Looks into the store and the registry below `data`. No node can start on
/// them meanwhile.
///
/// Fails if a node runs there, or if there is none. What is damaged beyond
/// that is told in its place, so that the rest can still be seen.
pub fn inspect(data: &Path, look: Look) -> Result<Inspection, Error> {
    let stopped = Stopped::open(data)?;
    let itself = &stopped.itself;
    let known = itself.file.as_ref().ok();
    let genesis = known.and_then(|file| Some((file, file.genesis()?)));
    let registry = genesis.map(|(file, genesis)| itself.look(file, &genesis));
    let (registry, is_strange) = registry.unzip();
    let store = stopped.lock.inspect(Config::default(), look);
    stopped.check(data)?;
    let itself = stopped.itself;
    Ok(Inspection {
        node: itself.node,
        meta: itself.meta,
        store_id: itself.store_id,
        identity: itself.file.map(|node| Identity {
            cluster: node.cluster_id,
            generation: node.generation,
            replica: node.replica,
            advertise: node.advertise,
        }),
        registry,
        is_strange: is_strange.unwrap_or(false),
        store: store.map_err(|error| failed("read the store in", data, error)),
    })
}

/// The state of a registry in a file, to start a new generation from when the
/// voters of the old one are lost.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Export {
    /// The node that it was taken from.
    pub node: NodeId,
    /// What consensus started from in its generation.
    pub genesis: Genesis,
    /// The digest of the state, and the slot that it covers.
    pub state: Digest,
    /// What the node compared with others before, the oldest first.
    pub digests: Vec<Digest>,
    /// Whether the registry would open. If not, more can have been decided
    /// than is in here.
    pub is_whole: bool,
    /// The state, as one node sends it to another.
    pub snapshot: Bytes,
}

codec_struct!(Export {
    node,
    genesis,
    state,
    digests,
    is_whole,
    snapshot
});

const EXPORT_MAGIC: &[u8; 8] = b"ABSNAP02";
const SUM: usize = 32;

impl Export {
    /// The contents of the file.
    pub fn to_file(&self) -> Vec<u8> {
        seal_file(EXPORT_MAGIC, self)
    }

    /// Reads such a file. The error says what is wrong with it.
    pub fn from_file(bytes: &[u8]) -> Result<Self, String> {
        open_file(EXPORT_MAGIC, "snapshot of a registry", bytes)
    }
}

/// A file that an operator carries from one node to another: what it is, its
/// contents, and the checksum of both.
pub(crate) fn seal_file(magic: &[u8; 8], contents: &impl Encode) -> Vec<u8> {
    let mut bytes = magic.to_vec();
    contents.encode(&mut bytes);
    let sum: [u8; SUM] = Sha256::digest(&bytes).into();
    bytes.extend(sum);
    bytes
}

/// Reads what [`seal_file`] made. The error says what is wrong with it, and
/// calls it `name`.
pub(crate) fn open_file<T: Decode>(magic: &[u8; 8], name: &str, bytes: &[u8]) -> Result<T, String> {
    let Some(rest) = bytes.strip_prefix(magic) else {
        // The last two characters are the format, and the others the kind.
        let format = |of: &[u8]| str::from_utf8(of.get(6..8)?).ok()?.parse().ok();
        let is_kind = bytes.starts_with(&magic[..6]);
        let found = format(bytes).filter(|_| is_kind).zip(format(magic));
        return Err(found.map_or_else(
            || format!("it is no {name}"),
            |(found, known)| another(found, known),
        ));
    };
    let (body, sum) = rest.split_last_chunk::<SUM>().ok_or("it ends too early")?;
    let covered = &bytes[..magic.len() + body.len()];
    if <[u8; SUM]>::from(Sha256::digest(covered)) != *sum {
        return Err("its checksum does not match".to_owned());
    }
    T::from_slice(body).map_err(|error| error.to_string())
}

/// Writes the state of the registry below `data` to the new file `out`.
///
/// A registry that would not open is only exported with `force`: what is left
/// of it can be the best there is, but more can have been decided.
pub fn export(data: &Path, out: &Path, force: bool) -> Result<Export, Error> {
    let stopped = Stopped::open(data)?;
    let refused = |why: String| failed("export the registry in", data, why);
    let (found, genesis) = stopped.itself.registry().map_err(refused)?;
    if let Some(refusal) = found.refusal.as_ref().filter(|_| !force) {
        let why = refusal_text(refusal);
        return Err(refused(format!(
            "{why}. More can have been decided than what is left; --force exports that"
        )));
    }
    let taken = found.export().map_err(|error| refused(error.to_string()))?;
    stopped.check(data)?;
    let export = Export {
        node: stopped.itself.node,
        genesis,
        state: taken.state,
        digests: found.digests,
        is_whole: found.refusal.is_none(),
        snapshot: taken.bytes,
    };
    write_private(out, &export.to_file())?;
    Ok(export)
}

/// An admin key that waits for the next start of a node.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Granted {
    /// The node that lets it in.
    pub node: NodeId,
    /// The ID of the grant, in hex.
    pub grant_id: String,
    /// The file that has it until then.
    pub file: PathBuf,
}

/// Has the node below `data` let `key` in as an admin on its next start. For
/// a cluster of which every admin key is lost.
///
/// Only a voter is believed. Whether this node is one goes by the registry it
/// has, which can be behind the cluster. `meta` has to name the directory of
/// its metadata, if that is another one.
pub fn add_admin_key(data: &Path, meta: Option<&Path>, key: ClientKey) -> Result<Granted, Error> {
    let refused = |why: String| failed("add an admin key to", data, why);
    // Nobody else writes one meanwhile, and the registry stays as it is read.
    let lock = lock_to_change(data, meta).map_err(|error| {
        refused(match error.kind() {
            ErrorKind::WouldBlock => "a node runs there, or somebody else changes it".to_owned(),
            _ => error.to_string(),
        })
    })?;
    let itself = Itself::read(lock.node_id(), lock.store_id(), lock.meta_dir());
    let (found, genesis) = itself.registry().map_err(refused)?;
    if let Some(refusal) = &found.refusal {
        return Err(refused(refusal_text(refusal)));
    }
    let node = itself.node;
    let view = found.view.as_deref();
    let view = view.ok_or_else(|| refused("its registry holds nothing".into()))?;
    let signer = read_signer(&itself.meta)?;
    if let Some(why) = no_voucher(view, node) {
        return Err(refused(why.to_owned()));
    }
    if view.nodes.get(&node).map(|known| known.key) != Some(signer.node_key()) {
        return Err(refused(
            "its registry has the node under another key".into(),
        ));
    }
    if view.permissions(&key).contains(Permissions::ADMIN) {
        return Err(refused("the key is that of an admin already".into()));
    }
    let voucher = Voucher {
        cluster: view.cluster.cluster_id,
        generation: genesis.generation,
        node,
        signer: &signer,
    };
    let grant = voucher.write(&itself.meta, key, view.applied)?;
    Ok(Granted {
        node,
        grant_id: hex(&grant.id),
        file: grant.path,
    })
}

// Why the others would not take the word of `node` for an admin key.
fn no_voucher(view: &RegistryView, node: NodeId) -> Option<&'static str> {
    let Some(known) = view.nodes.get(&node) else {
        return Some("its registry does not know the node");
    };
    if known.state != NodeState::Active {
        return Some("the node is not active in the cluster");
    }
    let voters = &view.cluster.voters;
    (!voters.contains(&known.replica)).then_some("the node is not a voter; ask one that is")
}
