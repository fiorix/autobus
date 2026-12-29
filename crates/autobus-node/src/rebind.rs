//! A node whose registry is lost or cannot be read, and that goes on as the
//! same node under a new member ID in consensus.
//!
//! The operation that asks for the ID is on the disk before anybody hears of
//! it, and the ID is the node's own with the rename of its record. However
//! often this is cut off and begun again, it ends in one ID.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{ClusterId, Incarnation, NodeId, ReplicaId, Slot};
use autobus_core::registry::{Genesis, RegistryView};
use autobus_core::wire::{JoinRefusal, RebindRequest, SeedRequest};
use autobus_nats::peer::{
    HandshakeReject, JoinError, JoinOutcome, NodeSigner, RegistryReader, dial_join, dial_registry,
};
use autobus_registry::{
    Admitted, Departure, Inspection, LocalRegistry, OpenError, SCHEMA_VERSION, Snapshot,
};
use autobus_storage::Config;
use autobus_storage::inspect::Look;
use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use crate::daemon::{
    Error, JOIN_WAIT, NotPulled, ca_bundle, failed, hex, pull, random, replace, sync_dir, unhex,
};
use crate::format::from_json;
use crate::identity::{NodeFile, is_registry_name, read_node_file, read_signer};
use crate::local::lock_to_change;
use crate::starts;

const REBIND_FILE: &str = "rebind.json";
const REBIND_FILE_TMP: &str = "rebind.json.tmp";
const FORMAT: u32 = 1;

/// By when the last link for the comparison of two registries has to stand. What
/// is read over it has limits of its own.
const COMPARE_WAIT: Duration = Duration::from_secs(60);
/// How often a seed is asked again that has not applied what the node has, a
/// second apart. One that only lags behind is through long before that.
const MAX_WAITS: u32 = 10;

/// What to do about a registry that this binary cannot read. A later one reads
/// whatever an earlier one wrote.
const NEWER: &str = "Run this with a newer version of autobus";

/// Why there is no registry of a seed to compare that of the node with.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Unread {
    /// The seed has none that covers the slot that was asked for.
    Behind,
    /// The seed gives this node no link, and never will.
    Refused(String),
    /// Another try or another seed may do better.
    Failed(String),
}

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
    /// It has another boot of the node as the last, with this nonce, and gave
    /// none on the word of this store.
    OtherBoot(Incarnation, [u8; 16]),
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
    /// What of the old registry was compared with that of the cluster. `None`
    /// if an earlier run got the member ID and was cut off after that, since
    /// nobody noted it.
    pub compared: Option<Compared>,
}

/// How much of the registry that a node had was compared with that of the
/// cluster, before the node went on with the latter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Compared {
    /// All of it.
    Whole,
    /// What comes through this slot. The rest cannot be read.
    Through(Slot),
    /// There is none of this node that can be read.
    Nothing,
}

// The operation, from before it is asked for until the node has its answer.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct RebindFile {
    format: u32,
    operation: String,
    // Whose operation it is. Member IDs alone do not tell: with that of
    // another node, this one would look as if it was through.
    store_id: String,
    generation: String,
    previous: u32,
    // The last boot of the node, if that is one its store does not know of.
    // Whoever repeats the operation with that store has to name the same.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    late_boot: Option<LateBoot>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct LateBoot {
    generation: String,
    slot: u64,
    // The last boot that the store knew of. If it knows of another one now,
    // the node ran since, or the store was set back.
    after: Option<u64>,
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
            from_json(&bytes, FORMAT).map_err(|why| failed("read", &path, why))?;
        let operation = unhex(&file.operation);
        let operation = operation.ok_or_else(|| failed("read", &path, "it names no operation"))?;
        if file.store_id != node.store_id {
            let why = "it is of another node. Nothing of this one is lost if it is deleted";
            return Err(failed("read", &path, why));
        }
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
            store_id: node.store_id.clone(),
            generation: node.generation.clone(),
            previous: node.replica,
            late_boot: None,
        };
        let claim = Self {
            meta: meta.to_path_buf(),
            file,
            operation,
        };
        claim.write()?;
        Ok(claim)
    }

    fn write(&self) -> Result<(), Error> {
        let path = self.meta.join(REBIND_FILE);
        let json = serde_json::to_vec_pretty(&self.file);
        let json = json.map_err(|error| failed("write", &path, error))?;
        replace(&self.meta.join(REBIND_FILE_TMP), &path, &json)
    }

    // The boot of `node` that the operation goes by in place of `after`, the
    // last one that its store knows of.
    fn late_boot(&self, node: NodeId, after: Option<Slot>) -> Option<Incarnation> {
        let late = self.file.late_boot.as_ref()?;
        if late.after.map(Slot) != after {
            return None;
        }
        Some(Incarnation {
            generation: late.generation.parse().ok()?,
            node,
            boot_slot: Slot(late.slot),
        })
    }

    fn go_by(&mut self, late: Incarnation, after: Option<Slot>) -> Result<(), Error> {
        self.file.late_boot = Some(LateBoot {
            generation: late.generation.to_string(),
            slot: late.boot_slot.0,
            after: after.map(|slot| slot.0),
        });
        self.write()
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

/// Ends the operation of a node that has the member ID it asked for.
///
/// One without an answer stays, and does not keep the node from running. If
/// the cluster never gave it an ID, it is what it was. If it did, the node
/// finds that on record before it boots, and ends.
pub(crate) fn settle(meta: &Path, node: &NodeFile) -> Result<(), Error> {
    let claim = Claim::find(meta, node)?;
    let through = claim.filter(|claim| claim.is_through(node));
    through.map_or(Ok(()), Claim::end)
}

/// Has the node below `data`, which does not run, go on under a new member ID
/// that the cluster gives it through the node at `seed`.
///
/// It keeps its store, and with that everything it has promised about records.
/// What it promised in consensus is lost with its registry, so the cluster
/// gives a voter none. Cut off at any point, this is finished by the next one.
///
/// If the registry that it has can still be read, that of the seed has to go on
/// from it. Otherwise the two are of two histories, and the records that the
/// node holds are not all of the one that it would go on with. Then nothing is
/// asked of the cluster, and nothing below `data` changes.
///
/// `meta` has to name the directory of its metadata, if that is another one.
/// Until then nobody is asked for anything.
pub async fn rebind(
    data: &Path,
    meta: Option<&Path>,
    seed: &str,
    ca: Option<&Path>,
) -> Result<Rebound, Error> {
    let ca = ca_bundle(ca)?;
    let ca = ca.as_deref();
    let read = async |signer: &NodeSigner, reader, at_least, by| {
        read_seed(seed, ca, signer, reader, at_least, by).await
    };
    let ask = async |signer: &NodeSigner, request| ask_seed(seed, ca, signer, request).await;
    rebind_with(data, meta, read, ask).await
}

// Reads the registry of the seed over a link that has to stand by the time `by`.
async fn read_seed(
    seed: &str,
    ca: Option<&[u8]>,
    signer: &NodeSigner,
    reader: RegistryReader,
    at_least: Slot,
    by: Instant,
) -> Result<Snapshot, Unread> {
    let wait = by.saturating_duration_since(Instant::now()).min(JOIN_WAIT);
    let link = dial_registry(seed, signer, reader, ca, wait).await;
    let link = link.map_err(|error| match error {
        JoinError::Rejected(why) => no_link(seed, reader.node, why),
        JoinError::Timeout => Unread::Failed(format!("{seed} did not answer in time")),
        error => Unread::Failed(format!("{seed}: {error}")),
    })?;
    let sent = pull(link, at_least).await;
    sent.map_err(|error| match error {
        NotPulled::Gone => Unread::Behind,
        error => Unread::Failed(format!("read the registry from {seed}: {error}")),
    })
}

// What it means that the seed gives `node` no link. If it lags, a node that it
// takes for blocked or does not know can be in the cluster by now.
fn no_link(seed: &str, node: NodeId, why: HandshakeReject) -> Unread {
    let refused =
        |refusal| Unread::Refused(format!("{seed} refused it: {}", refusal_text(refusal)));
    match why {
        HandshakeReject::NodeBlocked => {
            Unread::Failed(format!("as far as {seed} knows, node {node} is blocked"))
        }
        HandshakeReject::UnknownNode => Unread::Failed(format!(
            "as far as {seed} knows, there is no node {node} in the cluster"
        )),
        HandshakeReject::NodeRemoved { .. } => Unread::Refused(format!(
            "{seed} refused it: the node was removed from the cluster"
        )),
        HandshakeReject::BadSignature => refused(JoinRefusal::Unknown),
        HandshakeReject::GenerationMismatch { .. } => refused(JoinRefusal::OtherGeneration),
        HandshakeReject::ClusterMismatch => refused(JoinRefusal::WrongCluster),
        why => Unread::Failed(format!("{seed}: {why}")),
    }
}

// Why another run could read more of the registry in `dir` than there is in `old`,
// and what it takes. Damage is no such reason, and neither is a layout that is no
// longer read: this is the way out of both.
fn has_more(old: &Inspection, dir: &Path) -> Option<String> {
    let refusal = old.refusal.as_ref()?;
    let is_later = match &refusal.error {
        OpenError::Format { found, readable } => found > readable.end(),
        OpenError::Unsupported { .. } => true,
        _ => old.schema.is_some_and(|schema| schema > SCHEMA_VERSION),
    };
    let way_on = match refusal.error {
        OpenError::Io(_) => format!(
            "See that it can be read, and run this again. If the disk has lost it, move {} away \
             first",
            dir.display()
        ),
        _ if is_later => NEWER.to_owned(),
        _ => return None,
    };
    Some(format!(
        "cannot read its registry, which may be whole: {}. Nothing has changed. {way_on}",
        crate::local::refusal_text(refusal)
    ))
}

// Whether the cluster goes on from the registry in `old`, as far as that can
// be read and the seed can tell. `read` asks the seed for its own, which has to
// cover the slot that is named, over a link that stands by the time named.
//
// Whatever keeps the two from being compared ends it, also what the seed says
// of the node. It may lag, and learn better before it is asked for a new ID.
async fn compare(
    old: &Inspection,
    genesis: &Genesis,
    applied: Slot,
    read: impl AsyncFn(Slot, Instant) -> Result<Snapshot, Unread>,
) -> Result<(), String> {
    let by = Instant::now() + COMPARE_WAIT;
    let judge = |sent: &Snapshot| sent.goes_on_from(old, genesis);
    let failed = |unread| {
        Err(match unread {
            Unread::Refused(why) => format!("{why}. Nothing has changed"),
            Unread::Failed(why) => format!(
                "cannot compare its registry with that of the seed: {why}. Nothing has changed. \
                 Run this again, or name another node"
            ),
            Unread::Behind => "cannot compare its registry with that of the seed, which has \
                               none to send now. Nothing has changed. Run this again, or name \
                               another node"
                .to_owned(),
        })
    };
    match read(applied, by).await {
        Ok(sent) => return judge(&sent).map_err(told),
        Err(Unread::Behind) => {}
        Err(unread) => return failed(unread),
    }
    // Voters that were set back are behind this node for as long as it takes
    // them to decide as much again. What they have by now can prove it.
    let behind = match read(Slot(0), by).await {
        Ok(sent) => match judge(&sent) {
            Err(why @ Departure::Later { .. }) => why,
            result => return result.map_err(told),
        },
        Err(unread) => return failed(unread),
    };
    let second = Duration::from_secs(1);
    for _ in 0..MAX_WAITS {
        if by <= Instant::now() + second {
            break;
        }
        tokio::time::sleep(second).await;
        match read(applied, by).await {
            Ok(sent) => return judge(&sent).map_err(told),
            Err(Unread::Behind) => {}
            Err(unread) => return failed(unread),
        }
    }
    Err(told(behind))
}

fn told(why: Departure) -> String {
    match why {
        Departure::Later { applied, through } => format!(
            "its registry goes to slot {applied}, and that of the seed only to {through}, so \
             nobody can tell whether the two are of one history. If the seed has yet to catch \
             up, name another node, best a voter. If the voters were set back to an old copy, \
             see \"Two histories\" in the guide. The directory stays as it is"
        ),
        Departure::Unreadable(error) => {
            format!("cannot read the registry that the seed sent: {error}. Nothing has changed")
        }
        why => format!(
            "its registry and that of the seed are of two histories: {why}. The directory stays \
             as it is. See \"Two histories\" in the guide"
        ),
    }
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
            "{seed} cannot reach the registry now, did not hear what became of it, or is being \
             drained, and its log says which. If it is being drained, name another node as the \
             seed"
        ))),
        JoinOutcome::Refused(JoinRefusal::OtherBoot {
            last: Some((last, nonce)),
        }) => Err(Denied::OtherBoot(last, nonce)),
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

const OTHER_BOOT: &str = "the cluster knows another start of this node as the last than its store \
                          does: the store was set back, or is an old copy, and cannot go on as \
                          this node";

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
        JoinRefusal::OtherBoot { .. } => OTHER_BOOT.to_owned(),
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

// The same with whatever `read` and `ask` get from the cluster.
async fn rebind_with(
    data: &Path,
    meta: Option<&Path>,
    read: impl AsyncFn(&NodeSigner, RegistryReader, Slot, Instant) -> Result<Snapshot, Unread>,
    ask: impl AsyncFn(&NodeSigner, RebindRequest) -> Result<Given, Denied>,
) -> Result<Rebound, Error> {
    let refused = |why: &str| failed("rebind the registry in", data, why);
    let lock = lock_to_change(data, meta).map_err(|error| refused(&error.to_string()))?;
    let meta = lock.meta_dir().to_path_buf();
    let mut node = read_node_file(&meta, lock.node_id(), &hex(&lock.store_id()))?;
    let claim = match Claim::find(&meta, &node)? {
        Some(claim) if claim.is_through(&node) => {
            let previous = claim.file.previous;
            claim.end()?;
            return Ok(rebound(&meta, &node, previous, None));
        }
        claim => claim,
    };
    let cluster = node.cluster_id.parse();
    let cluster: ClusterId = cluster.map_err(|_| refused("its cluster is not one"))?;
    let genesis = node.genesis();
    let genesis = genesis.ok_or_else(|| refused("its generation is not one"))?;
    let generation = genesis.generation;
    let signer = read_signer(&meta)?;
    let store = lock.inspect(Config::default(), Look::Headers);
    let store = store.map_err(|error| failed("read the store in", data, error))?;
    let after = store.last_boot.map(|boot| boot.boot_slot);

    // An operation that is under way says nothing of whether this was done.
    let dir = node.registry_dir(&meta);
    let old = autobus_registry::inspect(&dir, &genesis, ReplicaId(node.replica));
    // The cluster gives a new ID for good. So it is not asked as long as somebody
    // can still find out that the two are of two histories.
    if let Some(why) = has_more(&old, &dir) {
        return Err(refused(&why));
    }
    // One of another node or cluster says no more of this one than none does.
    let is_own = |view: &Arc<RegistryView>| {
        node.is_of(view) && old.node.is_none_or(|known| known == lock.node_id())
    };
    let applied = old.view.as_ref().filter(|view| is_own(view));
    let applied = applied.map(|view| view.applied);
    if let Some(applied) = applied {
        let reader = RegistryReader {
            cluster,
            generation,
            node: lock.node_id(),
            applied,
        };
        let read = async |at_least, by| read(&signer, reader, at_least, by).await;
        let compared = compare(&old, &genesis, applied, read).await;
        compared.map_err(|why| refused(&why))?;
    }

    let (mut claim, is_new) = match claim {
        Some(claim) => (claim, false),
        None => (Claim::begin(&meta, &node)?, true),
    };
    let previous = claim.file.previous;
    let mut request = RebindRequest {
        cluster,
        generation,
        node: lock.node_id(),
        previous: ReplicaId(previous),
        operation: claim.operation,
        last_boot: claim.late_boot(lock.node_id(), after).or(store.last_boot),
    };
    let mut answer = ask(&signer, request.clone()).await;
    // A process of this node can have been cut off after its boot was applied
    // and before its store knew of it. That is no copy, and it left its nonce.
    if let Err(Denied::OtherBoot(late, nonce)) = answer
        && request.last_boot.map(|boot| boot.boot_slot) < Some(late.boot_slot)
        && starts::has(&meta, store.last_boot, nonce)?
    {
        claim.go_by(late, after)?;
        request.last_boot = Some(late);
        answer = ask(&signer, request.clone()).await;
    }
    let given = match answer {
        Ok(given) => given,
        Err(denied @ (Denied::No(_) | Denied::OtherBoot(..))) => {
            let why = match denied {
                Denied::No(why) => why,
                _ => OTHER_BOOT.to_owned(),
            };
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
    // The voters can have been set back since the first look.
    let compared = match applied {
        Some(applied) => {
            let same = given.snapshot.goes_on_from(&old, &given.genesis);
            same.map_err(|why| refused(&told(why)))?;
            match old.refusal {
                None => Compared::Whole,
                Some(_) => Compared::Through(applied),
            }
        }
        None => Compared::Nothing,
    };

    let itself = Admitted {
        cluster,
        key: signer.node_key(),
        node: given.node,
        replica: given.replica,
        genesis: given.genesis.clone(),
        through: given.through,
        last_boot: request.last_boot,
    };
    node.move_to(&meta, &given.genesis, given.replica, |dir| {
        let joined = LocalRegistry::join(dir, itself, given.snapshot);
        joined.map_err(|error| error.to_string())
    })?;
    claim.end()?;
    Ok(rebound(&meta, &node, previous, Some(compared)))
}

fn rebound(meta: &Path, node: &NodeFile, previous: u32, compared: Option<Compared>) -> Rebound {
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
        compared,
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;
    use std::collections::BTreeMap;

    use autobus_core::id::GenerationId;
    use autobus_core::registry::{Applied, Command, RegistryClient, RegistryEvent};
    use autobus_registry::SCHEMA_VERSION;
    use autobus_storage::StoreLock;

    use super::*;
    use crate::core::Start;
    use crate::format::assert_fixed;
    use crate::scratch::Scratch;

    #[test]
    fn the_file_of_an_operation_is_what_version_1_wrote() {
        let text = r#"{
  "format": 1,
  "operation": "01010101010101010101010101010101",
  "store_id": "04040404040404040404040404040404",
  "generation": "02020202020202020202020202020202",
  "previous": 3,
  "late_boot": {
    "generation": "02020202020202020202020202020202",
    "slot": 70,
    "after": null
  }
}"#;
        assert_fixed::<RebindFile>(FORMAT, text);
        let (before, _) = text.split_once(",\n  \"late_boot\"").expect("it is there");
        assert_fixed::<RebindFile>(FORMAT, &format!("{before}\n}}"));
    }

    impl Scratch {
        fn node_id(&self) -> NodeId {
            let lock = StoreLock::open(&self.data(), None, true).expect("a store");
            lock.node_id()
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

    // A node that has lost its registry, so that there is nothing to compare.
    fn without_a_registry(name: &str) -> Scratch {
        let place = Scratch::with_a_node(name);
        let dir = place.node().registry_dir(&place.data());
        fs::remove_dir_all(dir).expect("removed");
        place
    }

    async fn no_need(
        _: &NodeSigner,
        _: RegistryReader,
        _: Slot,
        _: Instant,
    ) -> Result<Snapshot, Unread> {
        panic!("there is nothing to compare it with")
    }

    // The registry of a node that has the only vote, and that starts with one
    // nonce after the other. Each start takes a slot.
    fn starts_with(dir: &Path, file: &NodeFile, nonces: &[u8]) {
        let genesis = file.genesis().expect("a generation");
        let generation = genesis.generation;
        let replica = ReplicaId(file.replica);
        let waker = std::task::Waker::noop().clone();
        let registry = LocalRegistry::open(dir, genesis, replica, Box::new(()), waker);
        let mut registry = registry.expect("it opens");
        for nonce in nonces {
            let node = NodeId(file.node_id);
            let boot = Command::Boot {
                generation,
                node,
                expected_prev: registry.view().nodes[&node].boot,
                nonce: [*nonce; 16],
                binary_version: "0.1.0".to_owned(),
                max_cluster_version: SCHEMA_VERSION,
            };
            registry.submit(vec![boot]);
            let until = std::time::Instant::now() + Duration::from_secs(60);
            let outcomes = loop {
                match registry.poll() {
                    Some(RegistryEvent::Completed { outcomes, .. }) => break outcomes,
                    Some(_) => {}
                    None => std::thread::sleep(Duration::from_millis(1)),
                }
                assert!(std::time::Instant::now() < until, "no answer");
            };
            assert!(matches!(outcomes[..], [Ok(Applied::Boot { .. })]));
        }
    }

    fn copy_dir(from: &Path, to: &Path) {
        fs::create_dir(to).expect("a new directory");
        for (name, contents) in tree(from) {
            fs::write(to.join(name), contents).expect("written");
        }
    }

    // Every file below `dir`, by its path from there.
    fn tree(dir: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
        let mut files = BTreeMap::new();
        let mut dirs = vec![dir.to_path_buf()];
        while let Some(next) = dirs.pop() {
            for entry in fs::read_dir(&next).expect("a directory") {
                let path = entry.expect("an entry").path();
                if path.is_dir() {
                    dirs.push(path);
                    continue;
                }
                let name = path.strip_prefix(dir).expect("below it").to_path_buf();
                files.insert(name, fs::read(&path).expect("a file"));
            }
        }
        files
    }

    // A node whose registry knows of some starts, and what seeds have that know
    // of others.
    struct Branches {
        place: Scratch,
        fork: PathBuf,
    }

    impl Branches {
        fn new(name: &str) -> Self {
            let place = Scratch::with_a_node(name);
            let fork = place.0.join("fork");
            let dir = place.node().registry_dir(&place.data());
            copy_dir(&dir, &fork);
            starts_with(&dir, &place.node(), &[1, 2, 3]);
            Self { place, fork }
        }

        fn sent(&self, nonces: &[u8]) -> Snapshot {
            let (dir, file) = (self.place.0.join("seed"), self.place.node());
            copy_dir(&self.fork, &dir);
            starts_with(&dir, &file, nonces);
            let genesis = file.genesis().expect("a generation");
            let seen = autobus_registry::inspect(&dir, &genesis, ReplicaId(file.replica));
            fs::remove_dir_all(&dir).expect("removed");
            seen.export().expect("it opens").sent()
        }

        // What becomes of it if the seed has one after the other of `seen`, a
        // second apart. Without an error the cluster was asked, and the disk
        // had an operation by then.
        async fn rebind(&self, seen: &[Snapshot]) -> Result<(), String> {
            let begin = tokio::time::Instant::now();
            let read = async |_: &NodeSigner, reader: RegistryReader, at_least, _| {
                assert_eq!(reader.applied, Slot(3));
                let now = begin.elapsed().as_secs() as usize;
                let has = seen.get(now).or(seen.last()).expect("something");
                match has.through() >= at_least {
                    true => Ok(has.clone()),
                    false => Err(Unread::Behind),
                }
            };
            let is_asked = RefCell::new(false);
            let ask = async |_: &NodeSigner, _: RebindRequest| {
                is_asked.replace(true);
                Err(Denied::No("the node votes".to_owned()))
            };
            let before = tree(&self.place.data());
            let refused = rebind_with(&self.place.data(), None, read, ask).await;
            let why = refused.expect_err("it votes").to_string();
            assert_eq!(tree(&self.place.data()), before, "{why}");
            match is_asked.into_inner() {
                true => Ok(()),
                false => Err(why),
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_node_is_told_if_the_cluster_does_not_go_on_from_what_it_knows() {
        let branches = Branches::new("rebind-branches");
        let begin = tokio::time::Instant::now();
        for same in [&[1, 2, 3][..], &[1, 2, 3, 4, 5]] {
            let asked = branches.rebind(&[branches.sent(same)]).await;
            assert_eq!(asked, Ok(()), "{same:?}");
        }
        // The voters were set back, and have decided more since, or less. There
        // is nothing to wait for.
        for other in [&[1, 2, 9, 8][..], &[1, 9], &[9]] {
            let refused = branches.rebind(&[branches.sent(other)]).await;
            let why = refused.expect_err("another history");
            let is_told = why.contains("two histories") && why.contains("in the guide");
            assert!(is_told, "{other:?}: {why}");
        }
        assert_eq!(begin.elapsed(), Duration::ZERO);

        // A seed that lags behind gets there. If it was set back it shows once
        // it has decided something else.
        let sent = |nonces: &[u8]| branches.sent(nonces);
        let gets_there = [sent(&[1]), sent(&[1, 2]), sent(&[1, 2, 3, 4])];
        assert_eq!(branches.rebind(&gets_there).await, Ok(()));
        let parts = [sent(&[1]), sent(&[1]), sent(&[1, 9, 8])];
        let why = branches.rebind(&parts).await.expect_err("another history");
        assert!(why.contains("two histories: "), "{why}");
        // One that stays where it is can be either, and nobody waits for long.
        let begin = tokio::time::Instant::now();
        let why = branches.rebind(&[sent(&[1])]).await.expect_err("behind");
        assert!(why.contains("slot 3") && why.contains("only to 1"), "{why}");
        assert!(why.contains("name another node"), "{why}");
        let waited = begin.elapsed().as_secs();
        assert_eq!(waited, u64::from(MAX_WAITS));
    }

    #[tokio::test]
    async fn what_can_be_read_of_a_damaged_registry_counts_and_nothing_else() {
        let branches = Branches::new("rebind-damaged");
        let (data, node) = (branches.place.data(), branches.place.node());
        let other = branches.sent(&[1, 9, 8, 7]);
        let log = node.registry_dir(&data).join("log");
        let whole = fs::read(&log).expect("a log");
        let seen = |data: &Path| {
            let genesis = node.genesis().expect("a generation");
            let dir = node.registry_dir(data);
            autobus_registry::inspect(&dir, &genesis, ReplicaId(node.replica))
        };
        let mut applied = Vec::new();
        for len in (0..whole.len()).rev().step_by(64) {
            fs::write(&log, &whole[..len]).expect("written");
            let seen = seen(&data);
            assert!(seen.refusal.is_some(), "at {len}");
            let known = seen.view.map(|view| view.applied);
            applied.push(known);
            let read = async |_: &NodeSigner, reader: RegistryReader, _, _| {
                assert_eq!(Some(reader.applied), known);
                Ok(other.clone())
            };
            let ask = async |_: &NodeSigner, _: RebindRequest| Err(Denied::No("asked".to_owned()));
            let why = rebind_with(&data, None, read, ask)
                .await
                .expect_err("it ends");
            let why = why.to_string();
            let is_told = why.contains("two histories");
            assert_eq!(is_told, known >= Some(Slot(2)), "{known:?}: {why}");
            assert_eq!(why.ends_with("asked"), !is_told, "{known:?}: {why}");
        }
        applied.dedup();
        assert_eq!(applied, [2, 1, 0].map(|slot| Some(Slot(slot))));
        // Without any there is nothing to compare, so nothing is read.
        fs::remove_dir_all(node.registry_dir(&data)).expect("removed");
        let read = async |_: &NodeSigner, _: RegistryReader, _, _| panic!("there is none");
        let ask = async |_: &NodeSigner, _: RebindRequest| Err(Denied::No("asked".to_owned()));
        let why = rebind_with(&data, None, read, ask)
            .await
            .expect_err("it ends");
        assert!(why.to_string().ends_with("asked"), "{why}");
    }

    // It can be whole, and hold what proves that the seed is of another history.
    #[tokio::test]
    async fn a_registry_that_only_this_run_cannot_read_is_not_given_up() {
        let place = Scratch::with_a_node("rebind-unreadable");
        let (data, dir) = (place.data(), place.node().registry_dir(&place.data()));
        let named = dir.canonicalize().expect("a directory");
        starts_with(&dir, &place.node(), &[1, 2, 3]);
        let ask = async |_: &NodeSigner, _: RebindRequest| panic!("nothing is to be asked");
        for is_under_way in [false, true] {
            if is_under_way {
                Claim::begin(&data, &place.node()).expect("written");
            }
            for name in ["log", "boundary", "snapshot"] {
                let file = dir.join(name);
                let whole = fs::read(&file).expect("a file");
                let refuses = async |reason: &str, way_on: &str| {
                    let before = tree(&data);
                    let why = rebind_with(&data, None, no_need, ask)
                        .await
                        .expect_err("unread");
                    let why = why.to_string();
                    let is_told = why.contains(reason) && why.contains("Nothing has changed");
                    assert!(is_told && why.contains(way_on), "{name}: {why}");
                    assert_eq!(tree(&data), before);
                };
                // As a later version would lay it out.
                let mut other = whole.clone();
                let format = other[8..12].try_into().expect("a number");
                let format = u32::from_le_bytes(format) + 1;
                other[8..12].copy_from_slice(&format.to_le_bytes());
                other[12..16].copy_from_slice(&(!format).to_le_bytes());
                fs::write(&file, other).expect("written");
                refuses(&format!("files are in format {format}"), NEWER).await;
                // Nobody can read a directory like a file.
                fs::remove_file(&file).expect("removed");
                fs::create_dir(&file).expect("created");
                refuses("may be whole", &format!("move {} away", named.display())).await;
                fs::remove_dir(&file).expect("removed");
                fs::write(&file, whole).expect("written");
            }
        }
    }

    #[test]
    fn only_damage_is_a_reason_to_go_on_without_the_rest_of_a_registry() {
        let more = |schema, error| {
            let mut old = Inspection::default();
            old.schema = schema;
            old.refusal = Some(autobus_registry::Refusal { error, place: None });
            has_more(&old, Path::new("registry"))
        };
        let (now, later) = (Some(SCHEMA_VERSION), Some(SCHEMA_VERSION + 1));
        let needed = SCHEMA_VERSION + 1;
        let format = |found| {
            let readable = 38..=38;
            OpenError::Format { found, readable }
        };
        for (schema, error) in [
            (now, OpenError::Unsupported { needed }),
            (later, OpenError::Unsupported { needed }),
            (later, OpenError::Corrupt("the log")),
            (now, format(39)),
            (None, format(41)),
        ] {
            let why = more(schema, error).expect("a newer version reads more");
            assert!(why.ends_with(NEWER), "{why}");
        }
        assert_eq!(more(now, format(37)), None);
        assert_eq!(more(None, format(1)), None);
        assert_eq!(more(now, OpenError::Corrupt("the log")), None);
        assert_eq!(more(None, OpenError::Corrupt("the log")), None);
        assert_eq!(more(None, OpenError::Missing), None);
        assert_eq!(
            has_more(&Inspection::default(), Path::new("registry")),
            None
        );
    }

    // What a seed says of the node may be long over, and it learns that before
    // it asks the cluster for a new ID. So nobody asks it for one.
    #[tokio::test]
    async fn nothing_is_asked_of_a_seed_that_cannot_be_compared_with() {
        let branches = Branches::new("rebind-unread");
        let data = branches.place.data();
        let other = GenerationId([7; 16]);
        let link = |why| no_link("ws://seed", NodeId(1), why);
        let again = "Run this again, or name another node";
        let cases = [
            (Unread::Failed("timed out".to_owned()), "timed out", again),
            (Unread::Behind, "which has none to send now", again),
            (
                link(HandshakeReject::NodeBlocked),
                "as far as ws://seed knows, node 1 is blocked",
                again,
            ),
            (
                link(HandshakeReject::UnknownNode),
                "as far as ws://seed knows, there is no node 1",
                again,
            ),
            (link(HandshakeReject::BootBanned), "ws://seed: ", again),
            (
                link(HandshakeReject::NodeRemoved {
                    slot: Slot(4),
                    signature: [0; 64],
                }),
                "refused it: the node was removed",
                "",
            ),
            (
                link(HandshakeReject::BadSignature),
                "refused it: the cluster has no such node under this key",
                "",
            ),
            (
                link(HandshakeReject::GenerationMismatch {
                    local: other,
                    remote: other,
                }),
                "refused it: the cluster runs in another generation",
                "",
            ),
            (
                link(HandshakeReject::ClusterMismatch),
                "refused it: it is a node of another cluster",
                "",
            ),
        ];
        let ask = async |_: &NodeSigner, _: RebindRequest| panic!("nothing is to be asked");
        // An operation that was under way before stays as it is.
        for is_under_way in [false, true] {
            if is_under_way {
                Claim::begin(&data, &branches.place.node()).expect("written");
            }
            let before = tree(&data);
            for (unread, reason, way_on) in &cases {
                let read = async |_: &NodeSigner, _: RegistryReader, _, _| Err(unread.clone());
                let why = rebind_with(&data, None, read, ask)
                    .await
                    .expect_err("no seed");
                let why = why.to_string();
                let is_told = why.contains(reason) && why.contains("Nothing has changed");
                assert!(is_told && !why.contains("histories"), "{why}");
                assert_eq!(why.contains(again), *way_on == again, "{why}");
                assert!(why.ends_with(way_on), "{why}");
                assert_eq!(tree(&data), before);
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_comparison_ends_whatever_a_seed_does_that_was_behind() {
        let branches = Branches::new("rebind-slow");
        let data = branches.place.data();
        let ask = async |_: &NodeSigner, _: RebindRequest| panic!("nothing is to be asked");
        let first = branches.sent(&[1]);
        // It falls silent. That does not say that it is still behind.
        let count = RefCell::new(0);
        let read = async |_: &NodeSigner, _: RegistryReader, at_least, _| {
            *count.borrow_mut() += 1;
            match at_least {
                Slot(0) => Ok(first.clone()),
                _ if *count.borrow() < 5 => Err(Unread::Behind),
                _ => Err(Unread::Failed("it does not answer any more".to_owned())),
            }
        };
        let why = rebind_with(&data, None, read, ask)
            .await
            .expect_err("no answer");
        let why = why.to_string();
        let is_told = why.contains("cannot compare") && why.contains("does not answer any more");
        assert!(is_told && !why.contains("only to"), "{why}");
        assert_eq!(count.into_inner(), 5);

        // It takes long for everything, and there is one limit for all of it.
        let begin = Instant::now();
        let read = async |_: &NodeSigner, _: RegistryReader, at_least, by| {
            let until = Instant::now() + Duration::from_secs(19);
            tokio::time::sleep_until(until.min(by)).await;
            match at_least {
                _ if until > by => Err(Unread::Failed("timed out".to_owned())),
                Slot(0) => Ok(first.clone()),
                _ => Err(Unread::Behind),
            }
        };
        let why = rebind_with(&data, None, read, ask)
            .await
            .expect_err("too slow");
        assert!(why.to_string().contains("cannot compare"), "{why}");
        assert_eq!(begin.elapsed(), COMPARE_WAIT);
    }

    #[tokio::test]
    async fn a_seed_that_says_nothing_is_not_waited_for_beyond_the_limit() {
        let place = Scratch::with_a_node("rebind-silent");
        let signer = read_signer(&place.data()).expect("a key");
        let mute = tokio::net::TcpListener::bind("127.0.0.1:0").await;
        let mute = mute.expect("a port");
        let seed = format!("ws://{}", mute.local_addr().expect("an address"));
        let reader = RegistryReader {
            cluster: ClusterId([1; 16]),
            generation: GenerationId([1; 16]),
            node: NodeId(1),
            applied: Slot(3),
        };
        let begin = Instant::now();
        let by = begin + Duration::from_secs(1);
        let read = read_seed(&seed, None, &signer, reader, Slot(3), by).await;
        let late = format!("{seed} did not answer in time");
        let is_told = matches!(&read, Err(Unread::Failed(why)) if *why == late);
        assert!(is_told, "{:?}", read.err());
        assert!(begin.elapsed() < JOIN_WAIT / 2);
    }

    // The answer to the first request got lost, and the cluster went on.
    #[tokio::test]
    async fn an_operation_that_is_under_way_is_compared_and_asked_for_again() {
        let branches = Branches::new("rebind-again");
        let place = &branches.place;
        let claim = Claim::begin(&place.data(), &place.node()).expect("written");
        let ask = async |_: &NodeSigner, request: RebindRequest| {
            assert_eq!(request.operation, claim.operation);
            Err(Denied::Unknown("timed out".to_owned()))
        };
        let rebind = async |nonces: &[u8]| {
            let sent = branches.sent(nonces);
            let read = async |_: &NodeSigner, _: RegistryReader, _, _| Ok(sent.clone());
            let why = rebind_with(&place.data(), None, read, ask).await;
            assert_eq!(place.claim().as_ref(), Some(&claim.file));
            why.expect_err("no answer").to_string()
        };
        let why = rebind(&[1, 2, 3, 4, 5, 6]).await;
        assert!(why.contains("timed out"), "{why}");
        let why = rebind(&[1, 2, 9, 8, 7, 6]).await;
        assert!(why.contains("two histories"), "{why}");
    }

    // The voters were set back between the look and the answer.
    #[tokio::test]
    async fn the_registry_that_comes_with_the_new_id_is_compared_as_well() {
        let branches = Branches::new("rebind-late-branch");
        let (data, node) = (branches.place.data(), branches.place.node());
        let before = tree(&data);
        let (same, other) = (branches.sent(&[1, 2, 3, 4]), branches.sent(&[1, 2, 9, 8]));
        let read = async |_: &NodeSigner, _: RegistryReader, _, _| Ok(same.clone());
        let ask = async |_: &NodeSigner, request: RebindRequest| {
            let snapshot = other.clone();
            Ok(Given {
                node: request.node,
                replica: ReplicaId(request.previous.0 + 1),
                genesis: node.genesis().expect("a generation"),
                through: snapshot.through(),
                snapshot,
            })
        };
        let why = rebind_with(&data, None, read, ask).await;
        let why = why.expect_err("another history").to_string();
        assert!(why.contains("two histories"), "{why}");
        let mut after = tree(&data);
        assert!(after.remove(Path::new(REBIND_FILE)).is_some());
        assert_eq!(after, before);
    }

    #[tokio::test]
    async fn an_operation_is_on_the_disk_before_it_is_asked_for_and_until_there_is_an_answer() {
        let place = without_a_registry("rebind-claim");
        let asked = RefCell::new(Vec::new());
        let rebind = async |denied: Denied| {
            let ask = async |_: &NodeSigner, request: RebindRequest| {
                let claim = place.claim().expect("it is on the disk");
                assert_eq!(claim.operation, hex(&request.operation));
                assert_eq!(request.previous, ReplicaId(claim.previous));
                assert_eq!(request.last_boot, None);
                asked.borrow_mut().push(request.operation);
                Err(denied.clone())
            };
            let refused = rebind_with(&place.data(), None, no_need, ask).await;
            refused.expect_err("there is no answer").to_string()
        };
        // A no to the first question ends it, and the node runs as before.
        let why = rebind(Denied::No("the node votes".to_owned())).await;
        assert!(why.contains("the node votes"), "{why}");
        assert_eq!(place.claim(), None);
        settle(&place.data(), &place.node()).expect("nothing is under way");
        // Without an answer it stays, whatever is said later. The node can
        // run all the same: what it has on record then says what it is.
        for denied in [
            Denied::Unknown("timed out".to_owned()),
            Denied::No("the node votes".to_owned()),
            Denied::Unknown("timed out".to_owned()),
        ] {
            rebind(denied).await;
            let claim = place.claim();
            settle(&place.data(), &place.node()).expect("it can run");
            assert!(claim.is_some() && place.claim() == claim);
        }
        let asked = asked.into_inner();
        assert_ne!(asked[0], asked[1]);
        assert!(asked[2..].iter().all(|again| *again == asked[1]));
    }

    #[tokio::test]
    async fn a_boot_that_the_store_does_not_know_of_is_taken_from_a_start_of_this_node() {
        let place = without_a_registry("rebind-late");
        let late = Incarnation {
            generation: GenerationId([9; 16]),
            node: place.node_id(),
            boot_slot: Slot(20),
        };
        // The cluster has that one as the last, and what comes of a request
        // that names it is not heard.
        let rebind = async || {
            let asked = RefCell::new(Vec::new());
            let ask = async |_: &NodeSigner, request: RebindRequest| {
                asked.borrow_mut().push(request.last_boot);
                Err(match request.last_boot {
                    Some(last) if last == late => Denied::Unknown("timed out".to_owned()),
                    _ => Denied::OtherBoot(late, [7; 16]),
                })
            };
            let refused = rebind_with(&place.data(), None, no_need, ask).await;
            let why = refused.expect_err("there is no answer").to_string();
            (asked.into_inner(), why)
        };
        // Nobody here asked for it, so this is a copy.
        let note = |after: Option<u64>, nonce| {
            let after = after.map(Slot);
            let nonce = [nonce; 16];
            starts::note(&place.data(), Start { after, nonce }).expect("written");
        };
        note(None, 6);
        let (asked, why) = rebind().await;
        assert_eq!(asked, [None]);
        assert!(why.contains("an old copy"), "{why}");
        assert_eq!(place.claim(), None);
        // Somebody did, with a store that had begun a boot. This one has not,
        // so it is one from before that.
        note(Some(12), 7);
        let (asked, why) = rebind().await;
        assert_eq!(asked, [None]);
        assert!(why.contains("an old copy"), "{why}");
        note(None, 7);
        assert_eq!(rebind().await.0, [None, Some(late)]);
        // The operation may be through by that name, so it keeps to it.
        starts::forget(&place.data()).expect("removed");
        assert_eq!(rebind().await.0, [Some(late)]);
        // It does not if the store has begun a boot since, or is another one.
        let mut claim = place.claim().expect("it is under way");
        claim.late_boot.as_mut().expect("it has one").after = Some(12);
        let text = serde_json::to_vec(&claim).expect("text");
        fs::write(place.data().join(REBIND_FILE), text).expect("written");
        assert_eq!(rebind().await.0, [None]);
    }

    #[tokio::test]
    async fn an_answer_that_was_taken_in_ends_the_operation_wherever_it_was_cut_off() {
        let place = without_a_registry("rebind-taken");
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
        let rebound = rebind_with(&place.data(), None, no_need, ask)
            .await
            .expect("done before");
        assert_eq!(rebound.replica, node.replica);
        assert_eq!(rebound.previous, node.replica - 1);
        assert_eq!(rebound.unused, Vec::<PathBuf>::new());
        assert_eq!(rebound.compared, None);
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
        let refused = rebind_with(&place.data(), None, no_need, ask).await;
        refused.expect_err("there is no answer");
    }

    #[tokio::test]
    async fn an_operation_of_another_node_is_neither_carried_on_nor_ended() {
        let place = without_a_registry("rebind-foreign");
        let node = place.node();
        let other = NodeFile {
            store_id: hex(&[4; 16]),
            replica: node.replica + 1,
            ..node.clone()
        };
        Claim::begin(&place.data(), &other).expect("written");
        let claim = place.claim();
        let ask = async |_: &NodeSigner, _: RebindRequest| panic!("nothing is to be asked");
        let errors = [
            settle(&place.data(), &node).expect_err("not its own"),
            rebind_with(&place.data(), None, no_need, ask)
                .await
                .expect_err("not its own"),
        ];
        for error in errors.map(|error| error.to_string()) {
            assert!(error.contains("of another node"), "{error}");
        }
        assert_eq!(place.claim(), claim);
    }
}
