//! A node on disk: creating the first one of a cluster, joining a cluster
//! as another, and running a node until it is told to stop.

use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::future::Future;
use std::io::Write;
use std::net::SocketAddr;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, PoisonError};
use std::task::Waker;
use std::time::Duration;

use autobus_core::disk::Disk;
use autobus_core::id::{
    ClientKey, ClusterId, GenerationId, Incarnation, JoinToken, NodeId, Paths, Permissions,
    ReplicaId, Roles, Slot,
};
use autobus_core::ingress::{
    AdminError, Backend, NotReady, Publish, PublishAck, PublishError, PublishInfo, ReadBatch,
    ReadError, ReadRequest, ServerInfo,
};
use autobus_core::peer::{LinkClass, PeerId, PeerMessage};
use autobus_core::queue::QueueName;
use autobus_core::registry::{
    Bootstrap, Genesis, HaltReason, MAX_SHARDS, RegistryClient, RegistryView, Rejected, Settings,
};
use autobus_core::store::LocalStore;
use autobus_core::time::MonoTime;
use autobus_core::wire::{JoinRefusal, JoinRequest, SeedRequest};
use autobus_nats::peer::{
    JoinError, JoinLink, JoinOutcome, NodeSigner, PeerAcceptor, PeerConfig, PeerHandle, dial_join,
    peer_transport, probe_peer,
};
use autobus_nats::{IngressHandle, NKeySeed, Server, ServerConfig};
use autobus_registry::{
    Admitted, LocalRegistry, OpenError, PullError, SCHEMA_VERSION, Snapshot, SnapshotPull, genesis,
};
use autobus_shard::sequencer::Limits;
use autobus_storage::{ProvisionLock, StoreLock};

use crate::core::{Alert, Config, Core, Status};
use crate::disk::SILENT;
use crate::grants::{Voucher, hand_in};
use crate::host::{Edge, Handle, Host, Readiness, SystemClock, Wakeup};
use crate::identity::{
    ConsensusFile, NODE_FILE, NODE_FILE_FORMAT, NODE_FILE_TMP, NODE_KEY_FILE, NodeFile,
    REGISTRY_DIR, read_node_file, read_signer, seed_line,
};
use crate::peers::{self, Wire};
use crate::rebind;
use crate::starts::{self, Record};

// The node key while it is being written. The store knows this name too.
const NODE_KEY_TMP: &str = "node.key.tmp";
// The first line of a node key file says what the directory was being
// made into when the key was written. A directory without a node file
// is finished, or cleared, only by the operation that line names.
const KEY_FOR_CREATE: &str = "# autobus node key, made to create cluster ";
const KEY_FOR_JOIN: &str = "# autobus node key, made to join cluster ";
// The registry's own bounds on what a node says of itself. A request that
// breaks them would be refused only after files were written.
const MAX_URL: usize = 2_048;
const MAX_ZONE: usize = 255;
// The store's own mark of an initialised data directory.
const STORE_ID_FILE: &str = "store.id";
/// The first node of a cluster. The registry gives it this identity when
/// it applies the bootstrap.
const FIRST_NODE: NodeId = NodeId(1);
/// Its member id in consensus, which the bootstrap gives it as well.
const FIRST_REPLICA: ReplicaId = ReplicaId(1);
/// How long clients are given to notice a graceful stop.
const CLIENT_CLOSE_JITTER: Duration = Duration::from_millis(250);
/// How often the daemon looks whether the node still admits clients.
const READY_LOOK: Duration = Duration::from_millis(50);
/// How many lines about single links wait to be said, where every link
/// is to be named. One that does not fit is dropped.
const LINK_NOTICES: usize = 64;
/// How often the daemon looks at what it has to tell whoever started it.
const STATE_LOOK: Duration = Duration::from_millis(250);
/// The shortest the daemon sleeps before it looks whether the node still
/// admits clients.
const READY_SOONEST: Duration = Duration::from_millis(1);
/// How long the client edge is given to end after it is told to.
const EDGE_STOP_WAIT: Duration = Duration::from_secs(5);
/// How long a failed node waits for its store and registry to close.
const TEARDOWN_WAIT: Duration = Duration::from_secs(5);
/// How long a joining node waits for its seed to admit it. The seed
/// reaches the registry and dials back within this.
pub(crate) const JOIN_WAIT: Duration = Duration::from_secs(30);
/// The largest registry that a node takes from a seed, whose word is all that
/// it has. An epoch takes about 500 bytes, so this is room for 130 of them in the
/// history of each of 65,536 shards.
const MAX_SNAPSHOT: u64 = 4 << 30;
/// How long one message of the snapshot may take either way.
const JOIN_STEP: Duration = Duration::from_secs(10);
/// How many connections a joining node accepts while it waits for its
/// seed to dial back. Nobody else has a reason to come.
const JOIN_CONNECTIONS: usize = 8;

/// Why a node could not be created or run.
#[derive(Debug)]
pub struct Error {
    message: String,
    usage: bool,
}

impl Error {
    fn new(message: String) -> Self {
        Self {
            message,
            usage: false,
        }
    }

    // What was asked for cannot be done as asked, and nothing was touched.
    fn usage(message: String) -> Self {
        Self {
            message,
            usage: true,
        }
    }

    /// Whether the arguments were at fault, with nothing created or
    /// changed. A caller reports that as an invalid invocation.
    pub fn is_usage(&self) -> bool {
        self.usage
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for Error {}

pub(crate) fn failed(what: &str, path: &Path, error: impl fmt::Display) -> Error {
    Error::new(format!("{what} {}: {error}", path.display()))
}

// What a node says that cannot follow the cluster, whether it finds that out
// from the others or from its own directory.
fn too_old(needed: u32) -> String {
    format!(
        "the cluster runs with version {needed}, and this binary supports no version after \
         {SCHEMA_VERSION}: start the node with a newer one"
    )
}

pub(crate) fn not_opened(dir: &Path, error: &OpenError) -> Error {
    let why = match error {
        OpenError::Unsupported { needed } => too_old(*needed),
        OpenError::Missing | OpenError::Corrupt(_) => format!(
            "{error}. autobus local rebind-registry has the node go on with another one, if it \
             does not vote"
        ),
        _ => error.to_string(),
    };
    failed("open the registry in", dir, why)
}

/// What `init` needs to create a cluster of one node.
#[derive(Clone, Debug)]
pub struct InitOptions {
    /// The data directory. It must be empty or absent.
    pub data: PathBuf,
    /// A separate metadata directory, if the node keeps one.
    pub meta: Option<PathBuf>,
    /// The URL other nodes and clients reach this node at.
    pub advertise: String,
    /// Where to write the seed of the first admin key. It must not exist.
    pub admin_key_out: PathBuf,
    /// The address the node listens on.
    pub listen: SocketAddr,
    /// The address of this machine where the node shows its numbers, if it
    /// does.
    pub metrics_listen: Option<SocketAddr>,
    /// Number of shards, fixed for the life of the cluster.
    pub shards: u32,
    /// Replicas per epoch: 1 or 3.
    pub replication: u8,
    /// The zone of this node.
    pub zone: Option<String>,
    /// The roles of this node.
    pub roles: Roles,
    /// The largest deduplication window the cluster can ever be set to,
    /// in milliseconds, or `None` for the window it starts with.
    pub max_dedup_window_ms: Option<u64>,
    /// Accept a filesystem the store would otherwise refuse.
    pub allow_unsafe_fs: bool,
}

/// What `join` needs to make a node of an existing cluster.
#[derive(Clone, Debug)]
pub struct JoinOptions {
    /// The data directory. It must be empty, absent, or left by a join
    /// that did not finish.
    pub data: PathBuf,
    /// A separate metadata directory, if the node keeps one.
    pub meta: Option<PathBuf>,
    /// The URL of a node of the cluster to join through.
    pub seed: String,
    /// The URL other nodes and clients reach this node at. The seed
    /// dials it before it admits the node.
    pub advertise: String,
    /// The token an admin created for this join.
    pub token: JoinToken,
    /// The address the node listens on.
    pub listen: SocketAddr,
    /// The address of this machine where the node shows its numbers, if it
    /// does.
    pub metrics_listen: Option<SocketAddr>,
    /// The zone of this node.
    pub zone: Option<String>,
    /// The roles it asks for.
    pub roles: Roles,
    /// Accept a filesystem the store would otherwise refuse.
    pub allow_unsafe_fs: bool,
    /// A file of PEM certificates to trust for a `wss://` seed, in place
    /// of the public roots.
    pub ca: Option<PathBuf>,
}

/// What `run` needs to serve an initialised node.
#[derive(Clone, Debug)]
pub struct RunOptions {
    /// The data directory.
    pub data: PathBuf,
    /// The metadata directory, if it is given and not left to the data
    /// directory to name.
    pub meta: Option<PathBuf>,
    /// Overrides the listen address recorded at init.
    pub listen: Option<SocketAddr>,
    /// Overrides the address for the numbers of the node recorded at init.
    pub metrics_listen: Option<SocketAddr>,
    /// Accept a filesystem the store would otherwise refuse.
    pub allow_unsafe_fs: bool,
    /// The most bytes of files that the store holds, and lets grow, for
    /// writes behind an epoch that is not recovered. Zero refuses such
    /// writes. Without it the disk sets the limit.
    pub max_pinned_partition_bytes: Option<u64>,
    /// How large a file of the store gets before the next one begins.
    /// Without it the size of the disk decides.
    pub partition_bytes: Option<u64>,
    /// How long a file of the store takes records before the next one
    /// begins. Without it, an hour.
    pub partition_span: Option<Duration>,
    /// The percentage of its time that the disk may spend on looking for
    /// damaged records, or `None` for the default. Zero turns that off.
    pub disk_check_percent: Option<u8>,
    /// A file of PEM certificates to trust for `wss://` links to other
    /// nodes, in place of the public roots.
    pub ca: Option<PathBuf>,
    /// Say every link that comes up or goes down, not only the ones
    /// that fail.
    pub verbose: bool,
}

pub(crate) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The bytes that [`hex`] made `text` of.
pub(crate) fn unhex<const N: usize>(text: &str) -> Option<[u8; N]> {
    let digits = text.as_bytes();
    if digits.len() != 2 * N {
        return None;
    }
    let mut bytes = [0; N];
    for (byte, pair) in bytes.iter_mut().zip(digits.chunks_exact(2)) {
        let digit = |at: usize| char::from(pair[at]).to_digit(16);
        *byte = u8::try_from(digit(0)? << 4 | digit(1)?).ok()?;
    }
    Some(bytes)
}

/// Whether somebody set a node up in this directory.
pub(crate) fn is_initialised(data: &Path) -> bool {
    data.join(STORE_ID_FILE).is_file()
}

pub(crate) fn random<const N: usize>() -> Result<[u8; N], Error> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|error| Error::new(format!("no random bytes: {error}")))?;
    Ok(bytes)
}

// Where the admin key will be written, checked as far as it can be before
// anything exists: the directory is there, and the name is free. A link
// counts as taken even when it points nowhere, because the file is made
// with `create_new`, which refuses it.
fn key_place(path: &Path) -> Result<PathBuf, Error> {
    let path = std::path::absolute(path).map_err(|error| failed("resolve", path, error))?;
    let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
        return Err(Error::usage(format!(
            "{} names no file for the admin key",
            path.display()
        )));
    };
    let parent = match parent.canonicalize() {
        Ok(real) if real.is_dir() => real,
        _ => {
            return Err(Error::usage(format!(
                "{} is not an existing directory: the admin key needs one to be written into",
                parent.display()
            )));
        }
    };
    let place = parent.join(name);
    if fs::symlink_metadata(&place).is_ok() {
        return Err(Error::usage(format!(
            "{} exists: the admin key is never written over a file",
            place.display()
        )));
    }
    Ok(place)
}

// Where `path` really is: links and parent components are followed as far
// as the path exists, so that two spellings of one place compare equal.
// What does not exist yet is taken as written below the last directory
// that does.
fn resolved(path: &Path) -> Result<PathBuf, Error> {
    let path = std::path::absolute(path).map_err(|error| failed("resolve", path, error))?;
    let mut existing = path.as_path();
    let mut rest = Vec::new();
    loop {
        match existing.canonicalize() {
            Ok(real) => return Ok(rest.iter().rev().fold(real, |at, part| at.join(part))),
            Err(_) => {
                let (Some(parent), Some(name)) = (existing.parent(), existing.file_name()) else {
                    return Err(Error::usage(format!(
                        "{} cannot be resolved",
                        path.display()
                    )));
                };
                rest.push(name.to_owned());
                existing = parent;
            }
        }
    }
}

pub(crate) fn sync_dir(dir: &Path) -> Result<(), Error> {
    File::open(dir)
        .and_then(|dir| dir.sync_all())
        .map_err(|error| failed("sync directory", dir, error))
}

// Writes a file that must not exist yet, readable by its owner only, and
// syncs it and its directory.
pub(crate) fn write_private(path: &Path, contents: &[u8]) -> Result<(), Error> {
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
        .map_err(|error| failed("create", path, error))?;
    file.write_all(contents)
        .and_then(|()| file.sync_all())
        .map_err(|error| failed("write", path, error))?;
    match path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        Some(parent) => sync_dir(parent),
        None => sync_dir(Path::new(".")),
    }
}

// Has `path` hold `contents`, whole or not at all. A run that was cut off can
// have left `staged` behind, and nothing went by that.
pub(crate) fn replace(staged: &Path, path: &Path, contents: &[u8]) -> Result<(), Error> {
    remove_staged(staged)?;
    write_private(staged, contents)?;
    fs::rename(staged, path).map_err(|error| failed("publish", path, error))?;
    path.parent().map_or(Ok(()), sync_dir)
}

fn remove_staged(staged: &Path) -> Result<(), Error> {
    match fs::remove_file(staged) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            Err(failed("remove", staged, error))
        }
        _ => Ok(()),
    }
}

// The certificates to trust for outgoing `wss://` connections, if a
// file of them was named. The transport parses them when it first
// dials. A file that cannot hold one is found here, before anything is
// opened or dialed: a node that started with it would dial for ever
// and reach nobody.
pub(crate) fn ca_bundle(path: Option<&Path>) -> Result<Option<Vec<u8>>, Error> {
    let Some(path) = path else {
        return Ok(None);
    };
    let pem = fs::read(path)
        .map_err(|error| Error::usage(format!("the CA file {}: {error}", path.display())))?;
    let marker = b"-----BEGIN CERTIFICATE-----";
    if !pem.windows(marker.len()).any(|window| window == marker) {
        return Err(Error::usage(format!(
            "the CA file {} holds no PEM certificate",
            path.display()
        )));
    }
    Ok(Some(pem))
}

// What a directory that holds a key and no node file was being made
// into.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Purpose {
    Create(ClusterId),
    Join(ClusterId),
}

impl Purpose {
    fn line(self) -> String {
        match self {
            Self::Create(cluster) => format!("{KEY_FOR_CREATE}{cluster}"),
            Self::Join(cluster) => format!("{KEY_FOR_JOIN}{cluster}"),
        }
    }

    fn of(line: &str) -> Option<Self> {
        let cluster = |text: &str| text.trim().parse::<ClusterId>().ok();
        match (
            line.strip_prefix(KEY_FOR_CREATE),
            line.strip_prefix(KEY_FOR_JOIN),
        ) {
            (Some(text), _) => cluster(text).map(Self::Create),
            (_, Some(text)) => cluster(text).map(Self::Join),
            _ => None,
        }
    }
}

// What an unfinished directory holds of an earlier attempt: the purpose
// its key names and the key's seed, or nothing. Files without a key that
// says what they belong to are an error, and so is a key that says
// nothing: neither is touched.
fn earlier_attempt(meta: &Path) -> Result<Option<(Purpose, String)>, Error> {
    let key_path = meta.join(NODE_KEY_FILE);
    let unknown = |what: &Path| {
        Error::usage(format!(
            "{} is there and nothing says what it belongs to: nothing was removed. \
             Use an empty directory, or remove this one yourself if it holds no node",
            what.display()
        ))
    };
    let text = match fs::read_to_string(&key_path) {
        Ok(text) => text,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // No key was ever published here, so no attempt got far
            // enough to make anything else. Only a name that is plainly
            // not there counts as absent: one that cannot be looked at
            // may be there.
            for name in [REGISTRY_DIR, NODE_FILE_TMP] {
                let path = meta.join(name);
                match fs::symlink_metadata(&path) {
                    Ok(_) => return Err(unknown(&path)),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => return Err(failed("look at", &path, error)),
                }
            }
            return Ok(None);
        }
        Err(error) => return Err(failed("read", &key_path, error)),
    };
    // The key has to be whole before it accounts for anything: a line
    // that says what the directory was for, and one seed that is a
    // node's. A file that is less than that is left alone with all it
    // would otherwise have let this run remove.
    let purpose = text.lines().next().and_then(Purpose::of);
    let seed = seed_line(&text).filter(|seed| NodeSigner::from_seed(seed).is_ok());
    match (purpose, seed) {
        (Some(purpose), Some(seed)) => Ok(Some((purpose, seed.to_owned()))),
        _ => Err(unknown(&key_path)),
    }
}

// Removes what an attempt left besides its key: the staged node file
// and the registry. Only called for an attempt whose key names it.
fn clear_attempt(meta: &Path) -> Result<(), Error> {
    for leftover in [NODE_FILE_TMP, NODE_KEY_TMP] {
        let path = meta.join(leftover);
        match fs::remove_file(&path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(failed("remove", &path, error)),
        }
    }
    let registry_dir = meta.join(REGISTRY_DIR);
    match fs::remove_dir_all(&registry_dir) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(failed("remove", &registry_dir, error)),
    }
}

// Makes a new node key and publishes it with the purpose it was made
// for: written and synced under its staging name, then given its final
// name without ever replacing a key that is there. Returns the seed.
fn publish_key(meta: &Path, purpose: Purpose) -> Result<String, Error> {
    let seed = nkeys::KeyPair::new_server()
        .seed()
        .map_err(|error| Error::new(format!("node key has no seed: {error}")))?;
    let staged = meta.join(NODE_KEY_TMP);
    // A staged key is the rest of a write that was cut short. Nothing
    // was ever done under it.
    remove_staged(&staged)?;
    write_private(&staged, format!("{}\n{seed}\n", purpose.line()).as_bytes())?;
    let key_path = meta.join(NODE_KEY_FILE);
    // A link fails where a rename would replace.
    fs::hard_link(&staged, &key_path).map_err(|error| failed("publish", &key_path, error))?;
    fs::remove_file(&staged).map_err(|error| failed("remove", &staged, error))?;
    sync_dir(meta)?;
    Ok(seed)
}

/// Creates a cluster of one node in `options.data`: the store, the node's
/// key, the first admin key and the registry with its bootstrap entry.
pub fn init(options: &InitOptions) -> Result<(), Error> {
    let data = &options.data;
    // Everything that can be wrong with the request is found before
    // anything is created: a failed init must not leave a directory that
    // a corrected one then refuses as used.
    if !matches!(options.replication, 1 | 3) {
        return Err(Error::usage(format!(
            "replication must be 1 or 3, not {}",
            options.replication
        )));
    }
    // The registry takes no window shorter than the one the cluster
    // starts with, and none that reaches its retention.
    let defaults = Settings::default();
    if let Some(window) = options.max_dedup_window_ms
        && !(defaults.dedup_window_ms..defaults.retention_ms).contains(&window)
    {
        return Err(Error::usage(format!(
            "the largest deduplication window must be at least {} s and less than {} h, \
             not {window} ms",
            defaults.dedup_window_ms / 1_000,
            defaults.retention_ms / 3_600_000
        )));
    }
    if options.shards == 0 || options.shards > MAX_SHARDS {
        return Err(Error::usage(format!(
            "shards must be between 1 and {MAX_SHARDS}, not {}",
            options.shards
        )));
    }
    if client_address(&options.advertise).is_none() || options.advertise.len() > MAX_URL {
        return Err(Error::usage(format!(
            "advertise must be a ws:// or wss:// URL with a host, at most {MAX_URL} bytes, not {}",
            options.advertise
        )));
    }
    if options
        .zone
        .as_ref()
        .is_some_and(|zone| zone.is_empty() || zone.len() > MAX_ZONE)
    {
        return Err(Error::usage(format!(
            "a zone is between 1 and {MAX_ZONE} bytes"
        )));
    }
    let key_out = key_place(&options.admin_key_out)?;
    // The store owns every name in its directories, some of them only
    // created later. And a key file where a directory of the node is to
    // be would keep that directory from being made.
    let owned = [Some(data), options.meta.as_ref()];
    for dir in owned.into_iter().flatten() {
        let dir_place = resolved(dir)?;
        if key_out.starts_with(&dir_place) || dir_place.starts_with(&key_out) {
            return Err(Error::usage(format!(
                "{} and {} overlap: the admin key belongs outside the node's directories",
                key_out.display(),
                dir.display()
            )));
        }
    }
    fs::create_dir_all(data).map_err(|error| failed("create", data, error))?;
    // Both directories are locked before anything is written, so two
    // runs exclude each other. The lock is given for a new directory and
    // for one that an earlier init left unfinished: no node file was
    // published and the store has seen no boot. Such a directory is
    // finished here, with a new identity. One that holds a node is
    // refused.
    let guard = ProvisionLock::acquire(data, options.meta.as_deref(), options.allow_unsafe_fs)
        .map_err(|error| failed("initialise", data, error))?;
    let meta = guard.meta_dir().to_path_buf();
    // The metadata directory may be one an earlier run paired with this
    // data directory, and not one this request names. The admin key must
    // stay out of it as well.
    let meta_place = resolved(&meta)?;
    if key_out.starts_with(&meta_place) || meta_place.starts_with(&key_out) {
        return Err(Error::usage(format!(
            "{} and {} overlap: the admin key belongs outside the node's directories",
            key_out.display(),
            meta.display()
        )));
    }
    // What an interrupted init left belongs to a cluster that never came
    // to be: its key says so, and it goes with everything made under it.
    // Anything else is somebody else's and is not touched.
    let registry_dir = meta.join(REGISTRY_DIR);
    match earlier_attempt(&meta)? {
        None => {}
        Some((Purpose::Create(_), _)) => {
            // The key goes last, and only once the removal of the rest
            // is on disk: a cut must not leave the rest behind with
            // nothing that says whose it was.
            clear_attempt(&meta)?;
            sync_dir(&meta)?;
            let key_path = meta.join(NODE_KEY_FILE);
            fs::remove_file(&key_path).map_err(|error| failed("remove", &key_path, error))?;
            sync_dir(&meta)?;
        }
        Some((Purpose::Join(cluster), _)) => {
            return Err(Error::usage(format!(
                "{} holds an unfinished join of cluster {cluster}: finish it with join, \
                 or remove the directory yourself",
                data.display()
            )));
        }
    }

    let admin = NKeySeed::generate_user();
    let cluster_id = ClusterId(random()?);
    let node_seed = publish_key(&meta, Purpose::Create(cluster_id))?;
    let node_public = NodeSigner::from_seed(&node_seed)
        .map_err(|error| Error::new(format!("node key does not decode: {error}")))?
        .node_key();
    let generation = GenerationId(random()?);
    let settings = Settings {
        replication: options.replication,
        ..Settings::default()
    };
    let bootstrap = Bootstrap {
        cluster_id,
        generation,
        cluster_version: SCHEMA_VERSION,
        shard_count: options.shards,
        max_payload: 1 << 20,
        max_dedup_window_ms: options
            .max_dedup_window_ms
            .unwrap_or(settings.dedup_window_ms),
        settings,
        node_key: node_public,
        url: options.advertise.clone(),
        zone: options.zone.clone(),
        roles: options.roles,
        weight: 1,
        admin_key: admin.client_key(),
    };
    fs::create_dir(&registry_dir).map_err(|error| failed("create", &registry_dir, error))?;
    sync_dir(&meta)?;
    // Creating the registry writes and syncs the bootstrap entry. Dropping
    // the handle waits for that.
    // The first node is the first voter, alone, and reaches nobody.
    let consensus = genesis(generation, FIRST_REPLICA);
    let registry = LocalRegistry::create(
        &registry_dir,
        consensus.clone(),
        bootstrap,
        Box::new(()),
        Waker::noop().clone(),
    )
    .map_err(|error| {
        failed(
            "create the registry in",
            &registry_dir,
            format!("{error:?}"),
        )
    })?;
    drop(registry);

    // The store is made once the node's identity is known, still under
    // both locks. Then the admin key, which is the one thing written
    // outside the node's directories: a run interrupted after it leaves a
    // key for a cluster that does not exist, and the next run says so.
    let lock = guard
        .create(FIRST_NODE)
        .map_err(|error| failed("create the store in", data, error))?;
    write_private(
        &options.admin_key_out,
        format!("{}\n", admin.seed_string()).as_bytes(),
    )?;

    let node = NodeFile {
        format: NODE_FILE_FORMAT,
        node_id: FIRST_NODE.0,
        registry: REGISTRY_DIR.to_owned(),
        cluster_id: cluster_id.to_string(),
        generation: generation.to_string(),
        store_id: hex(&lock.store_id()),
        listen: options.listen.to_string(),
        metrics_listen: options.metrics_listen.map(|address| address.to_string()),
        advertise: options.advertise.clone(),
        replica: FIRST_REPLICA.0,
        consensus: ConsensusFile::of(&consensus),
    };
    // The node file is published last, whole or not at all: a directory
    // without it was never fully initialised, and init may finish it.
    node.publish(&meta)
}

// What a node that is still joining tells a client that finds its
// listener: nothing is served here yet.
struct Joining(ServerInfo);

impl Backend for Joining {
    fn server_info(&self) -> ServerInfo {
        self.0.clone()
    }

    fn is_ready(&self) -> bool {
        false
    }

    async fn authorize(&self, _: ClientKey) -> Result<Permissions, NotReady> {
        Err(NotReady)
    }

    async fn publish(&self, _: Publish) -> Result<PublishAck, PublishError> {
        Err(PublishError::ShardUnavailable)
    }

    async fn publish_info(&self, _: QueueName) -> Result<PublishInfo, PublishError> {
        Err(PublishError::ShardUnavailable)
    }

    async fn read(&self, _: ReadRequest) -> Result<ReadBatch, ReadError> {
        Err(ReadError::Unavailable)
    }
}

// The listener of a joining node. It is ended when this is dropped.
struct Listening(tokio::task::JoinHandle<std::io::Result<()>>);

impl Drop for Listening {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// What the seed gave a node it admitted.
struct Admission {
    node: NodeId,
    replica: ReplicaId,
    genesis: Genesis,
    through: Slot,
    snapshot: Snapshot,
}

/// Makes a node of an existing cluster in `options.data`: the node's
/// key, its admission through the seed, the registry as the seed holds
/// it, and the store. The node is then started with [`run`].
///
/// A join that was interrupted is finished by the next one under the
/// same key. The cluster admits a key once, so that takes no further use
/// of the token.
pub async fn join(options: &JoinOptions) -> Result<(), Error> {
    let data = &options.data;
    let ca = ca_bundle(options.ca.as_deref())?;
    for (name, url) in [("advertise", &options.advertise), ("seed", &options.seed)] {
        if client_address(url).is_none() || url.len() > MAX_URL {
            return Err(Error::usage(format!(
                "{name} must be a ws:// or wss:// URL with a host, at most {MAX_URL} bytes, not {url}"
            )));
        }
    }
    if options
        .zone
        .as_ref()
        .is_some_and(|zone| zone.is_empty() || zone.len() > MAX_ZONE)
    {
        return Err(Error::usage(format!(
            "a zone is between 1 and {MAX_ZONE} bytes"
        )));
    }
    fs::create_dir_all(data).map_err(|error| failed("create", data, error))?;
    // Both directories are locked before anything is written. The lock
    // is given for a new directory and for one that no node was ever
    // published in: such a directory never ran.
    let guard = ProvisionLock::acquire(data, options.meta.as_deref(), options.allow_unsafe_fs)
        .map_err(|error| failed("join in", data, error))?;
    let meta = guard.meta_dir().to_path_buf();
    // The key of an earlier join of the same cluster is kept: the
    // cluster may have pinned it already, and gives the same identity
    // for it again. Whatever else that attempt left was never opened by
    // a running node, because it published no node file, and is read
    // anew. A key made for anything else, and files that no key
    // accounts for, are somebody else's: nothing of them is touched.
    let registry_dir = meta.join(REGISTRY_DIR);
    let key_path = meta.join(NODE_KEY_FILE);
    let cluster = options.token.cluster;
    let node_seed = match earlier_attempt(&meta)? {
        None => publish_key(&meta, Purpose::Join(cluster))?,
        Some((Purpose::Join(earlier), seed)) if earlier == cluster => {
            // The attempt before may have ended before its key was
            // synced. The cluster may know the key by now, so it is made
            // to last before anything else is done, the removal of what
            // that attempt left included.
            File::open(&key_path)
                .and_then(|key| key.sync_all())
                .map_err(|error| failed("sync", &key_path, error))?;
            sync_dir(&meta)?;
            clear_attempt(&meta)?;
            seed
        }
        Some((Purpose::Join(earlier), _)) => {
            return Err(Error::usage(format!(
                "{} holds an unfinished join of cluster {earlier}, and this token is for \
                 cluster {cluster}: finish that join with a token of its cluster, or remove \
                 the directory yourself",
                data.display()
            )));
        }
        Some((Purpose::Create(earlier), _)) => {
            return Err(Error::usage(format!(
                "{} holds an unfinished init of cluster {earlier}: finish it with init, \
                 or remove the directory yourself",
                data.display()
            )));
        }
    };
    let signer =
        NodeSigner::from_seed(&node_seed).map_err(|error| failed("parse", &key_path, error))?;

    // The seed dials the advertised address before it admits the node,
    // and expects the node's key to answer there. Nothing else is served
    // while the node joins.
    let info = ServerInfo {
        server_id: format!("{}-joining", options.token.cluster),
        server_name: "autobus-joining".to_owned(),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        cluster_id: options.token.cluster,
        max_payload: 0,
        connect_urls: Vec::new(),
    };
    let edge = ServerConfig {
        peer: Some(PeerAcceptor::probe_only(signer.clone(), JOIN_CONNECTIONS)),
        ..ServerConfig::default()
    };
    let listen = options.listen;
    let (server, ingress) = Server::bind(listen, Arc::new(Joining(info)), edge)
        .await
        .map_err(|error| Error::new(format!("listen on {listen}: {error}")))?;
    // The listener ends with the join, also with one that is given up
    // half way: left behind it would hold the port.
    let mut serving = Listening(tokio::spawn(server.run()));
    let admitted = admission(options, &signer, ca.as_deref()).await;
    ingress.shutdown();
    // The port has to be free when this returns: whoever runs the node
    // next binds it at once. A listener that does not end by itself is
    // cut off, and its end is waited for all the same.
    if tokio::time::timeout(EDGE_STOP_WAIT, &mut serving.0)
        .await
        .is_err()
    {
        serving.0.abort();
        let _ = (&mut serving.0).await;
    }
    drop(serving);
    let admitted = admitted?;

    // The registry first, whole or not at all. Then the store, which
    // needs the node's identity, and last the node file: a directory
    // without it was never a node, and a join may finish it.
    fs::create_dir(&registry_dir).map_err(|error| failed("create", &registry_dir, error))?;
    sync_dir(&meta)?;
    let generation = admitted.genesis.generation;
    // The registry checks what the seed sent against what this node
    // knows of itself: the cluster from its token and its own key never
    // come from the seed's answer.
    let itself = Admitted {
        cluster,
        key: signer.node_key(),
        node: admitted.node,
        replica: admitted.replica,
        genesis: admitted.genesis.clone(),
        through: admitted.through,
        last_boot: None,
    };
    LocalRegistry::join(&registry_dir, itself, admitted.snapshot).map_err(|error| match error {
        // Nothing was written. Another snapshot may fit.
        OpenError::Unfit(why) => Error::new(format!(
            "{} sent a registry this node cannot start from ({why}): \
             join again, here or through another node",
            options.seed
        )),
        OpenError::Unsupported { needed } => {
            failed("create the registry in", &registry_dir, too_old(needed))
        }
        other => failed("create the registry in", &registry_dir, other),
    })?;
    let lock = guard
        .create(admitted.node)
        .map_err(|error| failed("create the store in", data, error))?;
    let node = NodeFile {
        format: NODE_FILE_FORMAT,
        node_id: admitted.node.0,
        registry: REGISTRY_DIR.to_owned(),
        cluster_id: options.token.cluster.to_string(),
        generation: generation.to_string(),
        store_id: hex(&lock.store_id()),
        listen: options.listen.to_string(),
        metrics_listen: options.metrics_listen.map(|address| address.to_string()),
        advertise: options.advertise.clone(),
        replica: admitted.replica.0,
        consensus: ConsensusFile::of(&admitted.genesis),
    };
    node.publish(&meta)
}

// Asks the seed for admission and reads the registry from it.
async fn admission(
    options: &JoinOptions,
    signer: &NodeSigner,
    ca: Option<&[u8]>,
) -> Result<Admission, Error> {
    let seed = &options.seed;
    let request = JoinRequest {
        cluster: options.token.cluster,
        token: options.token.token,
        secret: options.token.secret,
        url: options.advertise.clone(),
        zone: options.zone.clone(),
        roles: options.roles,
    };
    let outcome = dial_join(seed, signer, SeedRequest::Join(request), ca, JOIN_WAIT)
        .await
        .map_err(|error| Error::new(format!("join through {seed}: {error}")))?;
    let (node, replica, genesis, through, link) = match outcome {
        JoinOutcome::Admitted {
            node,
            replica,
            genesis,
            through,
            link,
        } => (node, replica, genesis, through, link),
        JoinOutcome::Refused(refusal) => {
            let why = match refusal {
                JoinRefusal::Token => {
                    "the token is unknown, expired or used up, its secret is wrong, \
                     or it does not allow these roles"
                        .to_owned()
                }
                JoinRefusal::WrongCluster => "the token is for another cluster".to_owned(),
                JoinRefusal::NotReachable { url } => {
                    format!("the seed did not reach this node at {url} under its key")
                }
                JoinRefusal::Blocked => "this node's key is banned".to_owned(),
                JoinRefusal::Retry => {
                    "the seed cannot reach the registry now, or is being drained, and its log \
                     says which: ask another node, or this one again later"
                        .to_owned()
                }
                JoinRefusal::Joined => {
                    "this key belongs to a node that has run before: it has its registry \
                     and does not join again"
                        .to_owned()
                }
                JoinRefusal::Pinned { url, zone, roles } => format!(
                    "this node was admitted before as {url}, zone {}, roles {}: \
                     join again as it was admitted, or have an admin change the node first",
                    zone.as_deref().unwrap_or("-"),
                    autobus_nats::roles_to_strings(roles).join(",")
                ),
                JoinRefusal::Unknown
                | JoinRefusal::OtherGeneration
                | JoinRefusal::StillVotes
                | JoinRefusal::StillRuns
                | JoinRefusal::OtherBoot { .. }
                | JoinRefusal::Rebound { .. } => "it answered something else".to_owned(),
            };
            return Err(Error::new(format!("{seed} refused the join: {why}")));
        }
    };
    let snapshot = pull(link, through)
        .await
        .map_err(|error| Error::new(format!("read the registry from {seed}: {error}")))?;
    Ok(Admission {
        node,
        replica,
        genesis,
        through,
        snapshot,
    })
}

/// Why there is no snapshot from a seed.
#[derive(Debug)]
pub(crate) enum NotPulled {
    /// It has none that covers the slot that was asked for.
    Gone,
    Failed(String),
}

impl fmt::Display for NotPulled {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Gone => PullError::Gone.fmt(f),
            Self::Failed(why) => f.write_str(why),
        }
    }
}

impl From<PullError> for NotPulled {
    fn from(error: PullError) -> Self {
        match error {
            PullError::Gone => Self::Gone,
            error => Self::Failed(error.to_string()),
        }
    }
}

fn from_seed(now: MonoTime, through: Slot) -> SnapshotPull {
    SnapshotPull::new(now, 1, through).at_most(MAX_SNAPSHOT)
}

/// Reads a snapshot of the registry that covers `through` over `link`. There is
/// no limit for the whole of it, but one for each part: a large registry takes
/// long over a slow line, and would keep the node out for good otherwise.
pub(crate) async fn pull(mut link: JoinLink, through: Slot) -> Result<Snapshot, NotPulled> {
    let clock = SystemClock::start();
    let mut pull = from_seed(clock.now(), through);
    loop {
        let ask = pull.poll(clock.now())?;
        if let Some(ask) = ask {
            link.send(PeerMessage::Registry(ask), JOIN_STEP)
                .await
                .map_err(|error| NotPulled::Failed(error.to_string()))?;
        }
        let wait = pull
            .deadline()
            .saturating_since(clock.now())
            .max(Duration::from_millis(1));
        match link.recv(wait).await {
            Ok(PeerMessage::Registry(answer)) => {
                if let Some(snapshot) = pull.receive(clock.now(), answer)? {
                    return Ok(snapshot);
                }
            }
            // Nothing else is expected here, and nothing else is used.
            Ok(_) => {}
            // No answer in time: the pull asks again, or gives up.
            Err(JoinError::Timeout) => {}
            Err(error) => return Err(NotPulled::Failed(error.to_string())),
        }
    }
}

impl Edge for IngressHandle {
    fn changed(&self, key: ClientKey) {
        self.revoke_key(key);
    }

    fn moved(&self, urls: &[String]) {
        self.update_connect_urls(urls.to_vec());
    }
}

// The client address a node advertises, as `host:port`.
fn client_address(url: &str) -> Option<String> {
    let (scheme, rest) = url.split_once("://")?;
    let authority = rest.split('/').next()?;
    let default_port = match scheme {
        "wss" => 443,
        "ws" => 80,
        _ => return None,
    };
    // A bracketed IPv6 address keeps its colons; anything after the
    // bracket, or after the one colon of a name, must be a port.
    let (host, port) = match authority.strip_prefix('[') {
        Some(bracketed) => {
            let (address, after) = bracketed.split_once(']')?;
            let port = match after {
                "" => None,
                _ => Some(after.strip_prefix(':')?),
            };
            (format!("[{address}]"), port)
        }
        None => match authority.split_once(':') {
            Some((host, port)) => (host.to_owned(), Some(port)),
            None => (authority.to_owned(), None),
        },
    };
    if host.is_empty() || host == "[]" {
        return None;
    }
    let port = match port {
        Some(port) => port.parse::<u16>().ok()?,
        None => default_port,
    };
    Some(format!("{host}:{port}"))
}

// Where clients can go. A node that is blocked or removed takes none.
pub(crate) fn connect_urls(view: &RegistryView) -> Vec<String> {
    let nodes = view.nodes.values();
    nodes
        .filter(|node| node.state.is_member())
        .filter_map(|node| client_address(&node.url))
        .collect()
}

/// Runs the node in `options.data` until `shutdown` completes, then stops
/// it gracefully. `notify` is told the address the node listens on as soon
/// as it is bound, and when a stop takes the registry's majority away.
pub async fn run(
    options: RunOptions,
    shutdown: impl Future<Output = ()>,
    notify: impl Fn(Notice),
) -> Result<(), Error> {
    let data = &options.data;
    let ca = ca_bundle(options.ca.as_deref())?;
    // Opening the store creates its lock file. A directory that was never
    // initialised is left as it is, so that init can still take it.
    if !is_initialised(data) {
        return Err(failed(
            "run",
            data,
            "not an initialised data directory: run init first",
        ));
    }
    let lock = StoreLock::open(data, options.meta.as_deref(), options.allow_unsafe_fs)
        .map_err(|error| failed("open the store in", data, error))?;
    let meta = lock.meta_dir().to_path_buf();
    let node_path = meta.join(NODE_FILE);
    let node_id = lock.node_id();
    let node = read_node_file(&meta, node_id, &hex(&lock.store_id()))?;
    rebind::settle(&meta, &node)?;
    let listen = match options.listen {
        Some(listen) => listen,
        None => node
            .listen
            .parse()
            .map_err(|error| failed("parse the listen address in", &node_path, error))?,
    };
    let metrics_listen =
        match (options.metrics_listen, &node.metrics_listen) {
            (Some(address), _) => Some(address),
            (None, Some(recorded)) => Some(recorded.parse().map_err(|error| {
                failed("parse the address for the metrics in", &node_path, error)
            })?),
            (None, None) => None,
        };

    let wakeup = Wakeup::default();
    let clock = SystemClock::start();
    let registry_dir = node.registry_dir(&meta);
    let consensus = node
        .genesis()
        .ok_or_else(|| failed("read", &node_path, "its generation is not one"))?;
    // The registry opens before the links exist, which start from its
    // view. Until they are bound to it, it reaches nobody.
    let wire = Wire::default();
    let registry = LocalRegistry::open(
        &registry_dir,
        consensus.clone(),
        ReplicaId(node.replica),
        Box::new(wire.clone()),
        wakeup.waker(),
    )
    .map_err(|error| not_opened(&registry_dir, &error))?;
    let inbox = registry.inbox();
    let view = registry.view();
    // Before the store is started or anything is proposed, the registry must
    // be the one this node was made for and must know this node by its own
    // key.
    if !node.is_of(&view) {
        return Err(failed(
            "open the registry in",
            &registry_dir,
            "it belongs to another cluster than this node",
        ));
    }
    let signer = read_signer(&meta)?;
    if view.nodes.get(&node_id).map(|known| known.key) != Some(signer.node_key()) {
        return Err(failed(
            "open the registry in",
            &registry_dir,
            "it does not hold this node under its key",
        ));
    }
    // Somebody who holds this node's key where the cluster looks for the node
    // is the original, and this is a copy of it. Two of them must not vote,
    // and nobody else asks before a voter does. It is asked while the store
    // is read. That nobody answers proves nothing, and the voter that passes
    // the boot on asks once more.
    let url = view.nodes[&node_id].url.clone();
    let asked = {
        let (url, ca, key) = (url.clone(), ca.clone(), signer.node_key());
        tokio::spawn(
            async move { probe_peer(&url, Some(key), ca.as_deref(), peers::PROBE_WAIT).await },
        )
    };
    let usual = autobus_storage::Config::default();
    let storage = autobus_storage::Config {
        shards: view.cluster.shard_count,
        max_payload: view.cluster.max_payload,
        max_pinned_partition_bytes: options.max_pinned_partition_bytes,
        partition_bytes: options.partition_bytes.unwrap_or(usual.partition_bytes),
        partition_age: options.partition_span.unwrap_or(usual.partition_age),
        check_pct: options.disk_check_percent.unwrap_or(usual.check_pct),
        ..usual
    };
    let store = lock
        .start(node_id, lock.store_id(), storage, wakeup.waker())
        .map_err(|error| failed("start the store in", data, error))?;
    // The store records the registry slot each of its markers relied on.
    // A registry that has applied less than that has lost history, and
    // with one voter there is nobody to catch up from: the node must not
    // propose anything on top of it.
    // The store also remembers the last boot it began. A registry that
    // does not know that boot, or shows an older one, has lost it, even
    // if no marker of the store names a later slot.
    if let Some(last) = store.startup().last_boot
        && !holds_boot(&view, last)
    {
        return Err(failed(
            "open the registry in",
            &registry_dir,
            format!(
                "it does not hold the boot at slot {} that the store began",
                last.boot_slot.0
            ),
        ));
    }
    let recorded = store.startup().highest_slot;
    if recorded > view.applied {
        return Err(failed(
            "open the registry in",
            &registry_dir,
            format!(
                "it ends at slot {} and the store has recorded slot {}",
                view.applied.0, recorded.0
            ),
        ));
    }

    if let Ok(Ok(_)) = asked.await {
        return Err(failed("run", data, runs_elsewhere(&url)));
    }

    let nonce = random()?;
    let config = Config {
        node: node_id,
        nonce,
        unsettled: starts::read(&meta)?,
        binary_version: env!("CARGO_PKG_VERSION").to_owned(),
        max_cluster_version: SCHEMA_VERSION,
        limits: Limits::default(),
        admission_budget_ms: 100,
        shutdown_seal_grace_ms: 5_000,
    };
    let info = ServerInfo {
        server_id: format!("{}-{}", view.cluster.cluster_id, node_id),
        server_name: format!("autobus-{node_id}"),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        cluster_id: view.cluster.cluster_id,
        max_payload: view.cluster.max_payload,
        connect_urls: connect_urls(&view),
    };
    let cluster_id = view.cluster.cluster_id;
    let core = Core::new(config, store, registry, clock);
    let (host, handle) = Host::new(core, wakeup, clock, info, connect_urls);
    // The links to the other nodes. They dial whom the view names, admit
    // whom it allows, and serve the same listener as the clients. A peer
    // that names a registry slot this node has not applied is checked
    // against a view that is proved current first.
    let local = PeerId {
        node: node_id,
        boot: None,
    };
    // What is wrong with one of these files is no reason not to run.
    let voucher = Voucher {
        cluster: cluster_id,
        generation: consensus.generation,
        node: node_id,
        signer: &signer,
    };
    let (grants, wrong) = match voucher.read(&meta) {
        Ok(found) => found,
        Err(error) => (Vec::new(), vec![error]),
    };
    for error in wrong {
        notify(Notice::KeyIgnored(error.to_string()));
    }
    let mut links = PeerConfig::new(signer, Arc::clone(&view), local);
    links.ca_pem = ca;
    let (asking, wired) = (handle.clone(), wire.clone());
    let opened = Arc::clone(&view);
    links.catch_up = Some(Arc::new(move |_| {
        let known = asking.view().unwrap_or_else(|| Arc::clone(&opened));
        let (handle, patience) = (asking.clone(), wired.patience(&known, node_id));
        Box::pin(async move {
            let found = tokio::time::timeout(patience, handle.registry()).await;
            found.ok()?.ok()
        })
    }));
    let (dialer, peer, receivers, acceptor) = peer_transport(links);
    wire.bind(peer.clone());
    handle.set_dial(Box::new(peer.clone()));
    let (link_notices, mut link_noticed) = tokio::sync::mpsc::channel(LINK_NOTICES);
    let desk = peers::Desk::new(
        handle.clone(),
        peer.clone(),
        cluster_id,
        consensus,
        clock,
        link_notices.clone(),
    );
    let said = peers::Said {
        notices: link_notices,
        every_link: options.verbose,
    };
    let refused = peers::Refused::default();
    let (links, events) = peers::fit(
        peer.clone(),
        receivers,
        inbox,
        desk,
        clock,
        said,
        Arc::clone(&refused),
    );
    let record = Arc::new(Record::new(&meta));
    let host = host.with_links(Box::new(links), events);
    let host = host.with_records({
        let record = Arc::clone(&record);
        Arc::new(move |errand| record.carry_out(errand))
    });
    let edge = ServerConfig {
        peer: Some(acceptor),
        metrics_listen,
        ..ServerConfig::default()
    };
    let listener = tokio::net::TcpListener::bind(listen)
        .await
        .map_err(|error| Error::new(format!("listen on {listen}: {error}")))?;
    let (server, ingress) = Server::from_listener(listener, Arc::new(handle.clone()), edge)
        .map_err(|error| match metrics_listen {
            Some(address) => Error::new(format!("show the metrics on {address}: {error}")),
            None => Error::new(format!("listen on {listen}: {error}")),
        })?;
    let host = host.with_edge(Box::new(ingress.clone()));
    if let Some(address) = ingress.metrics_addr() {
        notify(Notice::Metrics(address));
    }
    notify(Notice::Listening(ingress.local_addr()));
    let mut serving = tokio::spawn(server.run());
    // The loop has a thread of its own. With many shards a round can take
    // seconds, and what it wakes, such as the task that writes to a link, would
    // wait for its end on the thread that they shared.
    let runtime = tokio::runtime::Handle::current();
    let mut running = tokio::task::spawn_blocking(move || runtime.block_on(host.run()));
    let mut dialing = tokio::spawn(dialer.run());
    // A node that stops admitting clients lets go of the ones it has: it
    // may be cut off from the cluster, and they are better served
    // elsewhere. Peers keep their links.
    let watching = tokio::spawn({
        let (handle, ingress) = (handle.clone(), ingress.clone());
        async move {
            let mut let_go = LetGo::default();
            loop {
                let found = handle.readiness();
                if let_go.due(found) {
                    ingress.close_all_clients(CLIENT_CLOSE_JITTER);
                }
                // No later than the moment the last proof runs out.
                let left = found.left.unwrap_or(READY_LOOK);
                tokio::time::sleep(left.clamp(READY_SOONEST, READY_LOOK)).await;
            }
        }
    });

    // The node runs until it is asked to stop, stops by itself, or loses
    // its client edge. Whatever is still up is then brought down in order.
    // Meanwhile whoever started it is told what changes: this task looks
    // at the state and says it itself, so that nothing it has to say can
    // be lost on the way.
    let mut told = Told::default();
    let mut look = tokio::time::interval(STATE_LOOK);
    // A look that was missed is not made up for: the next one finds the
    // same state.
    look.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let granting = hand_in(grants, |grant| handle.grant(grant), &notify);
    let mut granted = false;
    tokio::pin!(shutdown, granting);
    let ended = loop {
        tokio::select! {
            // An end goes before anything there is to say, and what has
            // to be said before what is said for convenience.
            biased;
            () = &mut shutdown => break Ended::Asked,
            core = &mut running => break Ended::Core(core),
            edge = &mut serving => break Ended::Edge(edge),
            _ = look.tick() => {
                told.look(&handle, &peer, &refused, node.node_id, clock.now(), &notify);
            }
            () = &mut granting, if !granted => granted = true,
            Some(notice) = link_noticed.recv() => notify(notice),
        }
    };
    // When the voters that stay up are no majority, nothing can be decided
    // until enough of them run again. Without a view nothing is known of
    // that, and nothing is said.
    let warn = || {
        if let Some(view) = handle.view()
            && leaves_no_majority(&view, ReplicaId(node.replica))
        {
            notify(Notice::StoppingMajority);
        }
    };
    let (core, edge) = match ended {
        Ended::Asked => {
            notify(Notice::Stopping);
            warn();
            // Clients first, so nothing new is admitted, then the node.
            ingress.close_all_clients(CLIENT_CLOSE_JITTER);
            handle.stop();
            (running.await, None)
        }
        // The node stopped or halted by itself.
        Ended::Core(core) => {
            warn();
            (core, None)
        }
        // Without its listener the node serves nobody. It stops cleanly
        // and the failure is reported.
        Ended::Edge(edge) => {
            warn();
            handle.stop();
            (running.await, Some(edge))
        }
    };
    watching.abort();
    // What the node had to say when it ended is said before its end is.
    told.alerts(&handle, &notify);
    // The links go once the node has stopped: a graceful stop hands its
    // epochs over through them.
    peer.shutdown();
    if tokio::time::timeout(EDGE_STOP_WAIT, &mut dialing)
        .await
        .is_err()
    {
        dialing.abort();
    }
    ingress.shutdown();
    let core = match core {
        Ok(core) => core,
        // The node's own task died. The listener goes down with it before
        // the failure is reported: left behind it would hold the port with
        // nothing to serve.
        Err(error) => {
            // Unless the edge had already ended: its task is finished and
            // must not be waited for again.
            if edge.is_none()
                && tokio::time::timeout(EDGE_STOP_WAIT, &mut serving)
                    .await
                    .is_err()
            {
                serving.abort();
            }
            return Err(Error::new(format!("the node task failed: {error}")));
        }
    };
    let edge_failure = match edge {
        Some(Ok(Ok(()))) => Some("the client edge stopped by itself".to_owned()),
        Some(Ok(Err(error))) => Some(format!("the client edge failed: {error}")),
        Some(Err(error)) => Some(format!("the client edge task failed: {error}")),
        // A peer that will not let go of its connection does not keep the
        // process: the store is already closed, so nothing is lost by
        // leaving.
        None => match tokio::time::timeout(EDGE_STOP_WAIT, &mut serving).await {
            Ok(Ok(Ok(()))) => None,
            Ok(Ok(Err(error))) => Some(format!("the client edge failed: {error}")),
            Ok(Err(error)) => Some(format!("the client edge task failed: {error}")),
            Err(_) => {
                serving.abort();
                None
            }
        },
    };
    let status = core.status();
    // The store and the registry close before the locks are released.
    // What the node still has to tell is handed over on the way, each
    // time before something is waited for: what it holds already, then
    // what the registry found while the node was stopping, once the
    // registry has ended. Neither waits for the store.
    let recorded = Arc::clone(&record);
    let close = move |say: &dyn Fn(Vec<Alert>)| {
        let mut core = core;
        say(core.take_alerts());
        say(core.last_alerts());
        drop(core);
        recorded.close();
        drop(lock);
    };
    let (wait, cause) = teardown(status);
    if !torn_down(wait, close, &notify).await {
        // The locks stay with the teardown that is still running. They
        // go when it ends or when the process does, never before the
        // store is through.
        return Err(Error::new(match hung(cause, data, &meta) {
            Some(hung) => {
                let held = if meta == *data {
                    data.display().to_string()
                } else {
                    format!("{} and {}", data.display(), meta.display())
                };
                format!("{hung}. Until it answers, a new start can find {held} in use")
            }
            None => format!("the node ended as {cause:?} and its store did not close"),
        }));
    }
    // What the node had to have on record says more than that it stopped.
    if let Some(error) = record.failure() {
        return Err(error);
    }
    match (status, edge_failure) {
        (Status::Stopped, None) => Ok(()),
        (Status::Stopped, Some(failure)) => Err(Error::new(failure)),
        (Status::BootUnresolved, _) => Err(Error::new(
            "the node was stopped before the registry said what became of its boot: \
             it never served, and its next start replaces a boot that may be on record"
                .to_owned(),
        )),
        (Status::Halted(HaltReason::Removed), _) => Err(Error::new(
            "an operator removed this node from the cluster, so it stopped. \
             It can join again only as a new node, with empty data directories \
             and a join token"
                .to_owned(),
        )),
        (Status::Halted(HaltReason::Rebound { replica }), _) => Err(Error::new(format!(
            "the cluster gave this node the member ID {} in place of {}, and takes nothing from \
             the old one. If local rebind-registry was cut off in {}, run it again to finish it. \
             If the node goes on elsewhere, this is an old copy of it and must not run",
            replica.0,
            node.replica,
            data.display(),
        ))),
        (Status::Halted(HaltReason::Superseded { by }), _) => Err(Error::new(format!(
            "another process has started as this node, at slot {}, and {} knows nothing of it. If \
             this directory is a copy or a restored backup, it must never run: join a new node with \
             empty directories in its place. If it is the original, a copy of it was started. That \
             one has records of its own only if it was ever ready",
            by.0,
            data.display(),
        ))),
        (Status::Halted(HaltReason::BootRefused), _) => Err(Error::new(format!(
            "the registry takes no start from this node: it does not know the last one that {} \
             has on record, or not the node. The registry was set back, or the directory belongs \
             to another history of the cluster, and what is in it must not be served",
            data.display(),
        ))),
        (Status::Halted(HaltReason::UnsupportedVersion { needed }), _) => {
            Err(Error::new(too_old(needed)))
        }
        (Status::Halted(HaltReason::RunsElsewhere { .. }), _) => {
            let view = handle.view();
            let known = view.as_ref().and_then(|view| view.nodes.get(&node_id));
            let url = known.map_or(&url, |known| &known.url);
            Err(failed("run", data, runs_elsewhere(url)))
        }
        (other, _) => Err(Error::new(
            hung(other, data, &meta).unwrap_or_else(|| format!("the node ended as {other:?}")),
        )),
    }
}

fn runs_elsewhere(url: &str) -> String {
    format!(
        "this node runs elsewhere: a process with its key answers at {url}. If this is a copy or \
         a restored backup, it must never run. If the node was moved here, stop the other one first"
    )
}

// How long a node that ended as `status` waits for its store and registry
// to close, and what it ended as if they do not.
//
// A node that failed may have done so because of the disk, and is given a
// few seconds. One that stopped has closed its store. What can still take
// time is the registry's log: it is given as long as any disk is that has
// stopped answering.
fn teardown(status: Status) -> (Duration, Status) {
    match status {
        Status::Stopped => {
            let disk = Disk::Registry;
            (SILENT, Status::Halted(HaltReason::DiskStuck { disk }))
        }
        failed => (TEARDOWN_WAIT, failed),
    }
}

// Whether `last` is in the history of this registry. The node can have booted
// again since: it shows the last boot of each node, whatever its generation.
fn holds_boot(view: &RegistryView, last: Incarnation) -> bool {
    let known = view.nodes.get(&last.node).and_then(|node| node.boot);
    known >= Some(last.boot_slot)
        && view.cluster.generation_at(last.boot_slot) == Some(last.generation)
}

// What an operator is told of a node that ended because a disk hangs.
fn hung(status: Status, data: &Path, meta: &Path) -> Option<String> {
    let Status::Halted(HaltReason::DiskStuck { disk }) = status else {
        return None;
    };
    let (what, place) = match disk {
        Disk::Records => ("the records", data),
        Disk::Journal => ("the store's journal", meta),
        Disk::Registry => ("the registry's log", meta),
    };
    Some(format!(
        "the disk with {what} in {} answered nothing for a minute, so the node stopped. \
         Look at the disk before it is started again",
        place.display()
    ))
}

// Runs `close` on a thread of its own and waits for it at most `wait`.
// Returns whether it ended. Closing joins the workers of the store and of
// the registry, and a device that stopped answering can keep one for
// ever. A node that is through does not hang on that as well. A close
// that is still running keeps whatever it owns.
//
// What the close has to tell on the way it hands to the function it is
// given, and that is told at once: a close that never ends keeps none of
// it back.
async fn torn_down(
    wait: Duration,
    close: impl FnOnce(&dyn Fn(Vec<Alert>)) + Send + 'static,
    notify: &impl Fn(Notice),
) -> bool {
    let (say, mut said) = tokio::sync::mpsc::unbounded_channel::<Vec<Alert>>();
    let (done, finished) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        close(&|alerts| {
            let _ = say.send(alerts);
        });
        let _ = done.send(());
    });
    let tell = |alerts: Vec<Alert>| {
        for alert in alerts {
            notify(Notice::Alert(alert));
        }
    };
    let ending = async {
        // The channel ends when the close has returned, or when its
        // thread died.
        while let Some(alerts) = said.recv().await {
            tell(alerts);
        }
        finished.await.is_ok()
    };
    match tokio::time::timeout(wait, ending).await {
        Ok(ended) => ended,
        // The wait ran out. A batch may have been handed over at that
        // very moment, after the last look at the channel: it is told
        // all the same.
        Err(_) => {
            for alerts in left_behind(&mut said).await {
                tell(alerts);
            }
            false
        }
    }
}

// What was handed over and not taken yet when the wait is given up. From
// here on nothing more is accepted, and nothing is waited for: a batch
// that is still on its way stays behind.
async fn left_behind(
    said: &mut tokio::sync::mpsc::UnboundedReceiver<Vec<Alert>>,
) -> Vec<Vec<Alert>> {
    said.close();
    // Outside the budget a task is given: within it the channel may
    // answer that nothing is there yet when something is.
    tokio::task::unconstrained(std::future::poll_fn(|context| {
        let mut batches = Vec::new();
        while let std::task::Poll::Ready(Some(alerts)) = said.poll_recv(context) {
            batches.push(alerts);
        }
        std::task::Poll::Ready(batches)
    }))
    .await
}

// Which clients were let go. Clients are admitted under a gain of
// readiness and have to go when it is lost. Looks are apart, and what
// happened between two of them is read from the count of gains: every
// gain but one that holds now is over, whether or not a look fell into
// it.
#[derive(Default)]
struct LetGo {
    // The latest gain whose clients were let go.
    through: u64,
}

impl LetGo {
    // Whether clients may be connected that were admitted under a gain
    // that is over. All clients are closed at once, so those of a gain
    // that began since the last look go with them, and dial again.
    fn due(&mut self, found: Readiness) -> bool {
        let over = match found.left {
            Some(_) => found.gains.saturating_sub(1),
            None => found.gains,
        };
        let due = over > self.through;
        self.through = self.through.max(over);
        due
    }
}

// What was last said of whether the node admits clients.
#[derive(Default)]
struct ReadyLog {
    // Whether the last word was that it does.
    ready: bool,
    // The gains that are accounted for in what was said.
    gains: u64,
}

impl ReadyLog {
    // What there is to say, in order: `true` for ready. Each gain since
    // the last look is said, with the loss that came before it, so that
    // the log has every time clients were admitted, however short.
    fn changes(&mut self, found: Readiness) -> Vec<bool> {
        let mut say = Vec::new();
        for _ in self.gains..found.gains {
            if self.ready {
                say.push(false);
            }
            say.push(true);
            self.ready = true;
        }
        self.gains = self.gains.max(found.gains);
        if self.ready && found.left.is_none() {
            say.push(false);
            self.ready = false;
        }
        say
    }
}

// What whoever started the node was last told of its state.
#[derive(Default)]
struct Told {
    ready: ReadyLog,
    // Whether only admins were let in at the last look.
    admins_only: bool,
    links: peers::LinkLog,
    nodes: peers::NodeLog,
    // Whether new connections reach too few nodes to count against any.
    few: bool,
}

impl Told {
    fn look(
        &mut self,
        handle: &Handle,
        peer: &PeerHandle,
        refused: &peers::Refused,
        me: u64,
        now: MonoTime,
        notify: &impl Fn(Notice),
    ) {
        self.alerts(handle, notify);
        let view = handle.view();
        let admins_only = view
            .as_ref()
            .map_or(self.admins_only, |view| view.cluster.admins_only);
        for admits in self.admits(handle.readiness(), admins_only) {
            notify(Notice::Admits(admits));
        }
        if let Some(view) = view {
            let links = peers::links(peer, &view, NodeId(me));
            for notice in self.links.changes(&links) {
                notify(notice);
            }
            let refused = refused
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone();
            let changes = self
                .nodes
                .changes(&view, NodeId(me), &refused, self.few, now);
            changes.into_iter().for_each(notify);
        }
    }

    // Who was let in since the last look, in order.
    fn admits(&mut self, found: Readiness, admins_only: bool) -> Vec<Admits> {
        let was_ready = self.ready.ready;
        let all = match admins_only {
            true => Admits::Admins,
            false => Admits::Clients,
        };
        let changes = self.ready.changes(found).into_iter();
        let mut say: Vec<Admits> = changes
            .map(|ready| if ready { all } else { Admits::Nobody })
            .collect();
        if was_ready && say.is_empty() && self.admins_only != admins_only {
            say.push(all);
        }
        self.admins_only = admins_only;
        say
    }

    fn alerts(&mut self, handle: &Handle, notify: &impl Fn(Notice)) {
        for alert in handle.take_alerts() {
            if let Alert::DialsFew(reached) = alert {
                self.few = reached.is_some();
            }
            notify(Notice::Alert(alert));
        }
    }
}

/// What a running node tells whoever started it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Notice {
    /// The client edge is bound to this address.
    Listening(SocketAddr),
    /// The numbers of the node are shown at this address.
    Metrics(SocketAddr),
    /// A stop was asked for. The node lets its clients go, hands over
    /// what it leads and then ends.
    Stopping,
    /// The node stops or has ended, and without it the voters that are up
    /// are no majority.
    StoppingMajority,
    /// Links with another node of the cluster cannot be made. The node
    /// keeps trying. It says so once for each kind of failure, and again
    /// when the kind changes.
    LinkFailed {
        /// The other node.
        node: NodeId,
        /// The classes of link that fail in this way.
        classes: Vec<LinkClass>,
        /// Whether they are the links this node dials, or the ones the
        /// other node dials.
        dialed: bool,
        /// What the last attempt ran into.
        reason: String,
    },
    /// Every link with a node of which `LinkFailed` was said is up.
    LinkUp(NodeId),
    /// The cluster counts a node as down from now on. It leads nothing then,
    /// and other nodes take its place, also where its links live.
    NodeDown {
        /// The node.
        node_id: NodeId,
        /// Whether that is this node.
        is_own: bool,
        /// Why it does.
        why: Downtime,
    },
    /// A node of which `NodeDown` was said is up again.
    NodeUp {
        /// The node.
        node_id: NodeId,
        /// Whether that is this node.
        is_own: bool,
    },
    /// New connections to a node fail, although its links live.
    Unreachable {
        /// The node.
        node_id: NodeId,
        /// What the last one ran into.
        reason: String,
    },
    /// A link came up or went down. Said only when asked for: a
    /// cluster that forms or a node that restarts makes many of them.
    Link {
        /// The other node.
        node: NodeId,
        /// The class of the link.
        class: LinkClass,
        /// Whether this node dialed, or was dialed.
        dialed: bool,
        /// Whether it came up.
        up: bool,
    },
    /// Something that the node goes on in spite of, and that an operator
    /// has to look at.
    Alert(Alert),
    /// An admin key that an operator left with this node is on record. It
    /// may have been before, and may have been revoked since.
    KeyTaken {
        /// The key.
        key: ClientKey,
        /// Why its file is still there. The next start removes it.
        error: Option<String>,
    },
    /// An admin key that an operator left with this node does not count, also
    /// not with the next start.
    KeyRefused {
        /// The key.
        key: ClientKey,
        /// What speaks against it.
        reason: Rejected,
        /// Why its file is still there. The next start tries it once more.
        error: Option<String>,
    },
    /// A file with an admin key was not read, or is not one that this node
    /// wrote. It stays where it is.
    KeyIgnored(String),
    /// Whom the node lets in from now on.
    Admits(Admits),
    /// A node asked to come in through this one, which could not let it, and
    /// told it to ask again. Said once for each kind of reason, whoever asks
    /// and however often. It is said again after a node came in, or if none
    /// ran into it for a while.
    LetsNobodyIn {
        /// The node that asked.
        asker: Asker,
        /// The reason. It lies with this node.
        why: SeedFault,
    },
}

/// A node that asks to come in through another one, by what it says of itself.
/// None of it needs to be true.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Asker {
    /// One that joins.
    New {
        /// The URL it asks to be known by, as it came.
        url: String,
    },
    /// One of the cluster that lost its registry and asks for a new member ID.
    Known(NodeId),
}

/// Why a node cannot let another one in.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum SeedFault {
    /// It is being drained. The registry takes a node only on the word of one
    /// that stays.
    Draining {
        /// This node.
        node: NodeId,
    },
    /// The registry did not take its word for another reason.
    Refused(Rejected),
    /// It could not ask the registry, or did not hear what became of it.
    Registry(AdminError),
    /// It did not get done in time.
    Slow,
    /// It is letting in as many as it can at once.
    Busy,
    /// What the registry holds of the node that asked changed meanwhile.
    Changed,
}

/// Why a node counts as down.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Downtime {
    /// It said goodbye.
    Stopped,
    /// An operator blocked it.
    Blocked,
    /// Voters have reported it.
    Suspected {
        /// The voters. A majority of them takes a node down.
        voters: Vec<NodeId>,
        /// What does not work, by any of their reports.
        failed: Paths,
    },
}

/// Whom a node lets in.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Admits {
    /// Clients with any key that counts.
    Clients,
    /// Admins, and nobody else: the cluster was recovered, and no admin has
    /// let the clients in again.
    Admins,
    /// Nobody: the node cannot show, or no longer, that it is in contact with
    /// a majority of the voters, or is on its way down.
    Nobody,
}

// Whether the registry is left without a majority of its voters once the
// node with member id `leaving` stops: this node votes, and the other
// voters the view shows as up are too few.
fn leaves_no_majority(view: &RegistryView, leaving: ReplicaId) -> bool {
    // A change that takes effect with the next slot is what the next
    // decision is made by.
    let voters = match &view.cluster.change {
        Some(change)
            if change
                .effective
                .is_some_and(|slot| slot.0 <= view.applied.0 + 1) =>
        {
            &change.voters
        }
        _ => &view.cluster.voters,
    };
    if !voters.contains(&leaving) {
        return false;
    }
    let staying = view
        .nodes
        .values()
        .filter(|node| node.replica != leaving && node.up && voters.contains(&node.replica))
        .count();
    staying < voters.len() / 2 + 1
}

// What ended the wait of a running node.
enum Ended<C, E> {
    Asked,
    Core(C),
    Edge(E),
}

#[cfg(test)]
mod tests {
    use autobus_core::registry::{ClusterView, VoterChange};
    use autobus_core::wire::RegistryMessage;
    use bytes::Bytes;

    use super::*;

    #[test]
    fn a_seed_cannot_send_more_than_any_registry_takes() {
        let part = |total| RegistryMessage::SnapshotPart {
            read: 1,
            through: Slot(9),
            total,
            sha256: [7; 32],
            offset: 0,
            bytes: Bytes::from_static(&[1; 9]),
        };
        let announce = |total| {
            let mut pull = from_seed(MonoTime::ZERO, Slot(7));
            pull.receive(MonoTime::ZERO, part(total)).err()
        };
        assert_eq!(announce(4 << 30), None);
        assert_eq!(announce((4 << 30) + 1), Some(PullError::TooLarge));
    }

    #[test]
    fn a_registry_has_to_have_the_last_boot_of_the_store_in_its_history() {
        let [old, new, other] = [1, 2, 3].map(|id| GenerationId([id; 16]));
        let boot = |generation, slot| Incarnation {
            generation,
            node: NodeId(1),
            boot_slot: Slot(slot),
        };
        // The new generation begins with slot 41.
        let mut view = cluster(&[1], None);
        view.cluster = Arc::new(ClusterView {
            generations: vec![old, new],
            begins: vec![Slot(1), Slot(41)],
            ..(*view.cluster).clone()
        });
        let mut holds = |known: Option<u64>, last| {
            let nodes = Arc::make_mut(&mut view.nodes);
            let node = nodes.get_mut(&NodeId(1)).expect("the first node");
            node.boot = known.map(Slot);
            holds_boot(&view, last)
        };
        // A later one can have been proposed by a start that did not get on.
        assert!(holds(Some(50), boot(new, 50)));
        assert!(holds(Some(55), boot(new, 50)));
        assert!(!holds(Some(49), boot(new, 50)));
        assert!(!holds(None, boot(new, 50)));
        // The same goes for a node that has not run in the new generation,
        // and for one that has.
        assert!(holds(Some(30), boot(old, 30)));
        assert!(holds(Some(50), boot(old, 30)));
        assert!(!holds(Some(29), boot(old, 30)));
        // The old generation had more slots, and this history does not know
        // what was in them.
        assert!(!holds(Some(50), boot(old, 41)));
        assert!(!holds(Some(50), boot(new, 40)));
        // Nothing leads from a generation that the registry never had.
        assert!(!holds(Some(50), boot(other, 30)));
    }

    fn ready(gains: u64) -> Readiness {
        Readiness {
            left: Some(Duration::from_secs(1)),
            gains,
        }
    }

    fn unready(gains: u64) -> Readiness {
        Readiness { left: None, gains }
    }

    #[test]
    fn clients_of_a_gain_that_nobody_saw_are_let_go() {
        // A node that never admitted anybody has nobody to let go.
        let mut let_go = LetGo::default();
        assert!(!let_go.due(unready(0)));
        // It is ready at one look and the next: its clients stay.
        assert!(!let_go.due(ready(1)));
        assert!(!let_go.due(ready(1)));
        // It is not at the next: they go, once.
        assert!(let_go.due(unready(1)));
        assert!(!let_go.due(unready(1)));
        // Between two looks that find it not ready it was ready for a
        // moment, and a client came in that sends nothing: it goes too.
        assert!(let_go.due(unready(2)));
        assert!(!let_go.due(unready(2)));
        // Ready again, with nothing lost since: nobody goes.
        assert!(!let_go.due(ready(3)));
        // Lost and gained again between two looks that find it ready:
        // the clients of the gain that is over go.
        assert!(let_go.due(ready(4)));
        assert!(!let_go.due(ready(4)));
        // Two gains came and went unseen, and a third holds.
        assert!(let_go.due(ready(7)));
        assert!(!let_go.due(ready(7)));
        assert!(let_go.due(unready(7)));
    }

    #[test]
    fn the_log_has_every_time_clients_were_admitted() {
        let mut log = ReadyLog::default();
        assert!(log.changes(unready(0)).is_empty());
        assert_eq!(log.changes(ready(1)), [true]);
        assert!(log.changes(ready(1)).is_empty());
        assert_eq!(log.changes(unready(1)), [false]);
        assert!(log.changes(unready(1)).is_empty());
        // A gain that came and went between two looks.
        assert_eq!(log.changes(unready(2)), [true, false]);
        assert_eq!(log.changes(ready(3)), [true]);
        // A loss that came and went between two looks.
        assert_eq!(log.changes(ready(4)), [false, true]);
        // Lost, gained and lost again.
        assert_eq!(log.changes(unready(5)), [false, true, false]);
        // Two gains came and went between two looks: both are said.
        assert_eq!(log.changes(unready(7)), [true, false, true, false]);
        assert_eq!(log.changes(ready(9)), [true, false, true]);
    }

    #[test]
    fn whoever_runs_a_node_hears_whom_it_lets_in() {
        use Admits::{Admins, Clients, Nobody};
        let mut told = Told::default();
        // A recovered cluster, in which no admin has looked at anything yet.
        assert!(told.admits(unready(0), true).is_empty());
        assert_eq!(told.admits(ready(1), true), [Admins]);
        assert!(told.admits(ready(1), true).is_empty());
        assert_eq!(told.admits(ready(1), false), [Clients]);
        assert!(told.admits(ready(1), false).is_empty());
        assert_eq!(told.admits(unready(1), false), [Nobody]);
        // It is let in while the node is not ready, and said once it is.
        let mut told = Told::default();
        assert_eq!(told.admits(unready(1), true), [Admins, Nobody]);
        assert!(told.admits(unready(1), false).is_empty());
        assert_eq!(told.admits(ready(2), false), [Clients]);
        // Both in one look.
        let mut told = Told::default();
        assert_eq!(told.admits(ready(1), true), [Admins]);
        assert_eq!(told.admits(ready(2), false), [Nobody, Clients]);
    }

    // A cluster whose nodes 1 to 3 are up, with `voters`, and a change
    // of them if one is recorded.
    fn cluster(voters: &[u32], change: Option<VoterChange>) -> RegistryView {
        let bootstrap = Bootstrap {
            cluster_id: ClusterId([1; 16]),
            generation: GenerationId([2; 16]),
            cluster_version: SCHEMA_VERSION,
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            node_key: autobus_core::id::NodeKey([1; 32]),
            url: "ws://n1".to_owned(),
            zone: None,
            roles: Roles::ALL,
            weight: 1,
            admin_key: ClientKey([9; 32]),
        };
        let more = autobus_registry::TestNode {
            roles: Roles::ALL,
            weight: 1,
            zone: None,
        };
        let registry = autobus_registry::Registry::with_nodes(bootstrap, vec![more.clone(), more])
            .expect("a cluster");
        let mut view = (*registry.view().expect("a view")).clone();
        let mut nodes = (*view.nodes).clone();
        for node in nodes.values_mut() {
            node.up = true;
        }
        view.nodes = Arc::new(nodes);
        view.cluster = Arc::new(ClusterView {
            voters: voters.iter().copied().map(ReplicaId).collect(),
            change,
            ..(*view.cluster).clone()
        });
        view
    }

    #[test]
    fn the_stop_warning_counts_the_voters_that_stay_up() {
        // Three voters, all up: one may go.
        let view = cluster(&[1, 2, 3], None);
        assert!(!leaves_no_majority(&view, ReplicaId(1)));
        // With one of the others away, the second to go takes the
        // majority with it.
        let mut short = view.clone();
        let mut nodes = (*short.nodes).clone();
        nodes
            .values_mut()
            .find(|node| node.replica == ReplicaId(3))
            .expect("the third")
            .up = false;
        short.nodes = Arc::new(nodes);
        assert!(leaves_no_majority(&short, ReplicaId(1)));
        // A node without a vote takes nothing with it.
        let alone = cluster(&[1], None);
        assert!(leaves_no_majority(&alone, ReplicaId(1)));
        assert!(!leaves_no_majority(&alone, ReplicaId(2)));
        // One voter is about to be three: the next slot is decided by
        // the three, and the old voter may go.
        let applied = alone.applied;
        let growing = |effective| {
            cluster(
                &[1],
                Some(VoterChange {
                    requested: applied,
                    voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
                    effective,
                    cancelled: false,
                }),
            )
        };
        assert!(!leaves_no_majority(
            &growing(Some(Slot(applied.0 + 1))),
            ReplicaId(1)
        ));
        // Until then the one voter decides alone.
        assert!(leaves_no_majority(
            &growing(Some(Slot(applied.0 + 2))),
            ReplicaId(1)
        ));
        assert!(leaves_no_majority(&growing(None), ReplicaId(1)));
    }

    #[tokio::test]
    async fn a_close_that_ends_is_waited_for() {
        assert!(torn_down(TEARDOWN_WAIT, |_| {}, &|_| {}).await);
    }

    #[test]
    fn a_node_that_stopped_waits_for_its_registry_like_for_any_disk() {
        let disk = Disk::Registry;
        let stuck = Status::Halted(HaltReason::DiskStuck { disk });
        assert_eq!(teardown(Status::Stopped), (Duration::from_secs(60), stuck));
        let failed = Status::Halted(HaltReason::Storage);
        assert_eq!(teardown(failed), (Duration::from_secs(5), failed));
    }

    // A state that differs from that of node `other`.
    fn differs(other: u64) -> Alert {
        let digest = |sha256| autobus_core::wire::Digest {
            generation: autobus_core::id::GenerationId([1; 16]),
            through: autobus_core::id::Slot(7),
            schema: 1,
            sha256,
        };
        Alert::DigestDiffers {
            node: NodeId(other),
            own: digest([1; 32]),
            theirs: digest([2; 32]),
        }
    }

    #[tokio::test]
    async fn what_was_handed_over_when_the_wait_ran_out_is_not_left_behind() {
        let (say, mut said) = tokio::sync::mpsc::unbounded_channel();
        say.send(vec![differs(2)]).expect("open");
        say.send(vec![differs(3)]).expect("open");
        let left = left_behind(&mut said).await;
        assert_eq!(left, [vec![differs(2)], vec![differs(3)]]);
        // Nothing more is taken, and nothing is there twice.
        assert!(say.send(vec![differs(4)]).is_err());
        assert!(left_behind(&mut said).await.is_empty());
    }

    #[tokio::test]
    async fn what_a_close_has_to_tell_is_told_though_it_never_ends() {
        let alert = differs(2);
        let (release, held) = std::sync::mpsc::channel::<()>();
        let batch = vec![alert];
        // The registry has ended and handed over what it found. The
        // store does not close.
        let stuck = move |say: &dyn Fn(Vec<Alert>)| {
            say(batch);
            let _ = held.recv();
        };
        let told = std::cell::RefCell::new(Vec::new());
        let wait = Duration::from_millis(200);
        let ended = torn_down(wait, stuck, &|notice| told.borrow_mut().push(notice)).await;
        assert!(!ended);
        assert_eq!(told.into_inner(), [Notice::Alert(alert)]);
        drop(release);
    }

    // Time is virtual here, so the wait runs out without a real second
    // passing. It only suits a close that never ends: virtual time also
    // runs ahead of a thread that is about to finish.
    #[tokio::test(start_paused = true)]
    async fn a_close_that_never_ends_is_waited_for_only_so_long() {
        let (release, held) = std::sync::mpsc::channel::<()>();
        let stuck = move |_: &dyn Fn(Vec<Alert>)| {
            let _ = held.recv();
        };
        assert!(!torn_down(TEARDOWN_WAIT, stuck, &|_| {}).await);
        drop(release);
    }

    #[test]
    fn an_operator_is_told_which_disk_hangs() {
        let (data, meta) = (Path::new("/srv/data"), Path::new("/ssd/meta"));
        for (disk, start) in [
            (Disk::Records, "the disk with the records in /srv/data "),
            (
                Disk::Journal,
                "the disk with the store's journal in /ssd/meta ",
            ),
            (
                Disk::Registry,
                "the disk with the registry's log in /ssd/meta ",
            ),
        ] {
            let status = Status::Halted(HaltReason::DiskStuck { disk });
            let said = hung(status, data, meta).expect("a disk that hangs");
            assert!(said.starts_with(start), "{said}");
        }
        for other in [Status::Stopped, Status::Halted(HaltReason::Storage)] {
            assert_eq!(hung(other, data, meta), None);
        }
    }

    #[test]
    fn client_addresses_carry_a_port() {
        let address = |url| client_address(url);
        assert_eq!(
            address("wss://n1.example.com").as_deref(),
            Some("n1.example.com:443")
        );
        assert_eq!(
            address("wss://n1.example.com:8443/x").as_deref(),
            Some("n1.example.com:8443")
        );
        assert_eq!(
            address("ws://127.0.0.1:7422").as_deref(),
            Some("127.0.0.1:7422")
        );
        assert_eq!(address("ws://[::1]:7422").as_deref(), Some("[::1]:7422"));
        assert_eq!(address("ws://[::1]").as_deref(), Some("[::1]:80"));
        assert_eq!(address("http://n1"), None);
        assert_eq!(address("n1.example.com"), None);
        // What follows the host must be a port.
        assert_eq!(address("ws://localhost:bad"), None);
        assert_eq!(address("ws://localhost:70000"), None);
        assert_eq!(address("ws://[::1]bad"), None);
        assert_eq!(address("ws://:7422"), None);
        assert_eq!(address("ws://"), None);
    }
}
