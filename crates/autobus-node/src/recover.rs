//! A new generation for a cluster whose voters are lost for good.
//!
//! One node makes it from the state of the old registry, and every node that
//! is left takes in the same file. What a node promised about records stays in
//! its store. So a node that knows of anything later than that state is not
//! let in: the new generation would deny what it promised since.
//!
//! Two of these made from one state are two clusters that both have its name
//! and its history. Nobody can see that from one directory. What the commands
//! do is to leave a mark where one was made, to name every node that could
//! begin another one, and to take in none beside another.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use autobus_core::codec_struct;
use autobus_core::id::{GenerationId, Incarnation, NodeId, NodeKey, ReplicaId, ShardId, Slot};
use autobus_core::registry::{EpochView, Genesis, NodeState, RegistryView};
use autobus_core::wire::Digest;
use autobus_registry::{LocalRegistry, Plan, descends, last_start, rewrite, view_of};
use autobus_storage::inspect::{Look, Report};
use autobus_storage::{Config, StoreLock};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::daemon::{Error, failed, is_initialised, random, replace, sync_dir, write_private};
use crate::format::from_json;
use crate::identity::{NodeFile, read_signer};
use crate::local::{Export, Itself, Registry, STRANGE, UNUSED, open_file, refusal_text, seal_file};
use crate::starts;

const BUNDLE_MAGIC: &[u8; 8] = b"ABNGEN01";

/// A new generation, as every node that is left takes it in.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Bundle {
    /// What consensus started from in the old generation.
    pub source_genesis: Genesis,
    /// The digest of the old state, and the slot that it covers.
    pub source: Digest,
    /// The older ones that its node had kept, the oldest first.
    pub digests: Vec<Digest>,
    /// The old state, as one node sends it to another.
    pub original: Bytes,
    /// The nodes that an operator declared destroyed.
    pub destroyed: Vec<NodeId>,
    /// What consensus starts from in the new generation.
    pub genesis: Genesis,
    /// The digest of the new state.
    pub state: Digest,
    /// The new state.
    pub snapshot: Bytes,
}

codec_struct!(Bundle {
    source_genesis,
    source,
    digests,
    original,
    destroyed,
    genesis,
    state,
    snapshot
});

impl Bundle {
    // Whether the parts belong together. The sum in the file only says that
    // they are as they were written.
    fn check(&self) -> Result<(Source<'_>, Arc<RegistryView>), String> {
        let source = Source::open(
            &self.original,
            &self.source_genesis,
            self.source,
            &self.digests,
        )?;
        let made = view_of(&self.snapshot, &self.genesis);
        let (state, view) = made.map_err(|error| format!("the registry in it: {error}"))?;
        if state != self.state || state.through != self.source.through {
            return Err("the registry in it is not the one it names".to_owned());
        }
        let (old, new) = (&source.view.cluster, &view.cluster);
        let next = self.genesis.generation;
        let follows = !old.generations.contains(&next)
            && new.generations.split_last() == Some((&next, &old.generations[..]));
        if new.cluster_id != old.cluster_id || !follows {
            return Err("the registry in it does not follow the one that it names".to_owned());
        }
        let mut destroyed = self.destroyed.iter();
        if !destroyed.all(|node| new.destroyed.contains(node)) {
            return Err("the registry in it does not have the destroyed nodes as such".to_owned());
        }
        Ok((source, view))
    }

    /// The contents of the file.
    pub fn to_file(&self) -> Vec<u8> {
        seal_file(BUNDLE_MAGIC, self)
    }

    /// Reads such a file. The error says what is wrong with it.
    pub fn from_file(bytes: &[u8]) -> Result<Self, String> {
        open_file(BUNDLE_MAGIC, "bundle of a new generation", bytes)
    }
}

/// What `prepare` is told.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Preparation {
    /// The directory of a node that is left.
    pub data: PathBuf,
    /// The directory of its metadata. It has to be named if it is another one.
    pub meta: Option<PathBuf>,
    /// The state of the old registry, as [`export`](crate::local::export)
    /// wrote it.
    pub snapshot: PathBuf,
    /// The new file for the bundle.
    pub out: PathBuf,
    /// The voters of the new generation, in the order in which they lead.
    pub voters: Vec<NodeId>,
    /// The nodes that will never come back.
    pub destroyed: Vec<NodeId>,
    /// Goes on although the registry of the node cannot be read to its end, or
    /// another new generation was made here before.
    pub force: bool,
}

/// What was prepared, and what an operator has to look at before it is
/// installed.
#[derive(Debug)]
pub struct Prepared {
    /// The new generation.
    pub generation: GenerationId,
    /// The one that it follows.
    pub source_generation: GenerationId,
    /// The last slot of the old registry that is known.
    pub through: Slot,
    /// Whether the registry that the state was taken from would have opened.
    /// If not, more can have been decided than what is known.
    pub is_whole: bool,
    /// Old voters that nobody declared destroyed and that are not to vote,
    /// also those of a change that was under way. The new generation must not
    /// start while one of them runs in the old one.
    pub old_voters: Vec<NodeId>,
    /// The other nodes that nobody declared destroyed and that are not to vote.
    /// From each of them another new generation could be made.
    pub others: Vec<NodeId>,
    /// The shards of which only destroyed nodes had some records, or nodes that
    /// were removed earlier. Those are lost, and every reader is told where.
    pub losing: Vec<ShardId>,
    /// The shards that may lose the last records of an epoch as well, because
    /// it has no end on record and a member of it is destroyed, or because the
    /// voters that are lost may have ended it.
    pub doubtful: Vec<ShardId>,
    /// The registry that the new generation begins with. Of every key and
    /// block it has what was known at that slot, and not what was changed
    /// after it. It has no token.
    pub view: Arc<RegistryView>,
}

/// Makes a new generation from the state of the old registry, and writes it to
/// a new file.
///
/// It has an ID that no other one has. So this is done once for a cluster, and
/// every node that is left installs the same file. The node below `data` keeps
/// in mind that it was done.
pub fn prepare(options: &Preparation) -> Result<Prepared, Error> {
    let Preparation { data, snapshot, .. } = options;
    let bytes = fs::read(snapshot).map_err(|error| failed("read", snapshot, error))?;
    let unfit = |why: String| failed("recover the cluster from", snapshot, why);
    let export = Export::from_file(&bytes).map_err(unfit)?;
    drop(bytes);
    let source = Source::open(
        &export.snapshot,
        &export.genesis,
        export.state,
        &export.digests,
    );
    let source = source.map_err(unfit)?;

    // The node that prepares it is one that will install it.
    let meta = options.meta.as_deref();
    let stopped = Stopped::open(data, meta, "prepare a new generation in")?;
    let refused = |why: String| failed("prepare a new generation in", data, why);
    let file = stopped.itself.file.as_ref();
    let file = file.map_err(|error| refused(error.to_string()))?;
    let ours = export.genesis.generation;
    let old = (&export.snapshot, &export.genesis);
    stopped
        .fits(&source, old, file, options.force)
        .map_err(refused)?;
    let meta = &stopped.itself.meta;
    let mark = Mark::find(meta)?.filter(|mark| mark.is_of(ours));
    if let Some(mark) = mark.filter(|_| !options.force) {
        return Err(refused(format!(
            "generation {} was made here from the same one, in {}. Every node has to install \
             that one, and two of them are two clusters. With --force another one is made, if \
             the first is installed nowhere",
            mark.generation, mark.bundle
        )));
    }

    let plan = Plan {
        generation: GenerationId(random()?),
        voters: options.voters.clone(),
        destroyed: options.destroyed.iter().copied().collect(),
    };
    let made = rewrite(&export.snapshot, &export.genesis, &plan);
    let made = made.map_err(|error| unfit(error.to_string()))?;
    let node = stopped.itself.node;
    if goes_on_as(&made.view, node, stopped.key).is_none() {
        return Err(refused(OUT.to_owned()));
    }
    let (old_voters, others) = source.beside(&plan);
    let (losing, doubtful) = losses(&source.view, &made.view);
    drop(source);
    let bundle = Bundle {
        source_genesis: export.genesis,
        source: export.state,
        digests: export.digests,
        original: export.snapshot,
        destroyed: plan.destroyed.iter().copied().collect(),
        genesis: made.genesis,
        state: made.state,
        snapshot: made.snapshot,
    };
    bundle.check().map_err(unfit)?;
    // The mark comes first: without it nobody would know of the file.
    let before = Mark::find(meta)?;
    let mark = Mark::new(ours, plan.generation, &options.out);
    mark.write(meta)?;
    if let Err(error) = write_private(&options.out, &bundle.to_file()) {
        match before {
            Some(before) => before.write(meta)?,
            None => Mark::remove(meta)?,
        }
        return Err(error);
    }
    Ok(Prepared {
        generation: plan.generation,
        source_generation: bundle.source_genesis.generation,
        through: bundle.source.through,
        is_whole: export.is_whole,
        old_voters,
        others,
        losing,
        doubtful,
        view: made.view,
    })
}

/// A node that is in the new generation.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Installed {
    /// The node.
    pub node: NodeId,
    /// The generation that it runs in from now on.
    pub generation: GenerationId,
    /// Its member ID there.
    pub replica: ReplicaId,
    /// The directory of its registry.
    pub registry: PathBuf,
    /// It was in this generation before, and nothing was changed.
    pub is_repeat: bool,
}

/// Has the node below `data`, which does not run, go on in the generation of
/// `bundle`. Cut off at any point, this is finished by the next one. `meta` has
/// to name the directory of its metadata, if that is another one.
///
/// With `force` it does so although the registry of the node cannot be read to
/// its end, or another new generation was made there.
pub fn install(
    data: &Path,
    meta: Option<&Path>,
    bundle: &Path,
    force: bool,
) -> Result<Installed, Error> {
    let bytes = fs::read(bundle).map_err(|error| failed("read", bundle, error))?;
    let unfit = |why: String| failed("install", bundle, why);
    let made = Bundle::from_file(&bytes).map_err(unfit)?;
    drop(bytes);
    let generation = made.genesis.generation;
    let (source, view) = made.check().map_err(unfit)?;

    let stopped = Stopped::open(data, meta, "install a new generation in")?;
    let refused = |why: String| failed("install a new generation in", data, why);
    let node = stopped.itself.node;
    let meta = stopped.itself.meta.clone();
    let file = stopped.itself.file.as_ref();
    let mut file = file.map_err(|error| refused(error.to_string()))?.clone();
    let installed = |file: &NodeFile, is_repeat| Installed {
        node,
        generation,
        replica: ReplicaId(file.replica),
        registry: file.registry_dir(&meta),
        is_repeat,
    };
    if file.generation == generation.to_string() {
        stopped.has(&made, view, &file).map_err(refused)?;
        return Ok(installed(&file, true));
    }

    let old = (&made.original, &made.source_genesis);
    stopped.fits(&source, old, &file, force).map_err(refused)?;
    let mark = Mark::find(&meta)?.filter(|mark| mark.is_of(made.source_genesis.generation));
    let mark = mark.filter(|mark| mark.generation != generation.to_string());
    if let Some(mark) = mark.filter(|_| !force) {
        return Err(refused(format!(
            "generation {} was made here from the same one, in {}, and this is another: the two \
             are two clusters. With --force this one is installed, if the other is so nowhere",
            mark.generation, mark.bundle
        )));
    }
    let replica = goes_on_as(&view, node, stopped.key).ok_or_else(|| refused(OUT.to_owned()))?;
    file.move_to(&meta, &made.genesis, replica, |dir| {
        let recovered = LocalRegistry::recover(dir, &made.genesis, &made.snapshot, replica);
        recovered.map_err(|error| error.to_string())
    })?;
    Ok(installed(&file, false))
}

const OUT: &str = "the node takes no part in the new generation: it was destroyed or removed";

// Who `node` is in the state `view` that a new generation begins with, if it
// has a place there. One that is only blocked has: it waits until an admin
// lets it in again, as in any generation, and epochs can need what it holds.
fn goes_on_as(view: &RegistryView, node: NodeId, key: NodeKey) -> Option<ReplicaId> {
    let known = view.nodes.get(&node).filter(|known| known.key == key)?;
    let is_out = known.state == NodeState::Removed || view.cluster.destroyed.contains(&node);
    (!is_out).then_some(known.replica)
}

const MARK_FILE: &str = "recovery.json";
const MARK_FILE_TMP: &str = "recovery.json.tmp";
const MARK_FORMAT: u32 = 1;

// That a new generation was made in this directory, and where it was put.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
struct Mark {
    format: u32,
    source_generation: String,
    generation: String,
    bundle: String,
}

impl Mark {
    fn new(source: GenerationId, generation: GenerationId, bundle: &Path) -> Self {
        Self {
            format: MARK_FORMAT,
            source_generation: source.to_string(),
            generation: generation.to_string(),
            bundle: bundle.display().to_string(),
        }
    }

    fn is_of(&self, source: GenerationId) -> bool {
        self.source_generation == source.to_string()
    }

    fn find(meta: &Path) -> Result<Option<Self>, Error> {
        let path = meta.join(MARK_FILE);
        let bytes = match fs::read(&path) {
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(None),
            bytes => bytes.map_err(|error| failed("read", &path, error))?,
        };
        let mark = from_json(&bytes, MARK_FORMAT).map_err(|why| failed("read", &path, why))?;
        Ok(Some(mark))
    }

    fn write(&self, meta: &Path) -> Result<(), Error> {
        let path = meta.join(MARK_FILE);
        let json = serde_json::to_vec_pretty(self);
        let json = json.map_err(|error| failed("write", &path, error))?;
        replace(&meta.join(MARK_FILE_TMP), &path, &json)
    }

    fn remove(meta: &Path) -> Result<(), Error> {
        let path = meta.join(MARK_FILE);
        fs::remove_file(&path).map_err(|error| failed("remove", &path, error))?;
        sync_dir(meta)
    }
}

// The state that a new generation is made of.
struct Source<'a> {
    state: Digest,
    digests: &'a [Digest],
    view: Arc<RegistryView>,
}

// The shards that lose something in the state `after`, which a new generation
// begins with, and those that may lose more. `before` is the last state of the
// generation that ended.
pub(crate) fn losses(before: &RegistryView, after: &RegistryView) -> (Vec<ShardId>, Vec<ShardId>) {
    let version = |epoch: &EpochView| epoch.decision.as_ref().map(|decision| decision.version);
    let is_doubtful = |epoch: &Arc<EpochView>| {
        let mut members = epoch.replicas.iter().map(|member| member.node);
        let lacks_one = members.any(|node| after.cluster.destroyed.contains(&node));
        // One that may have lost something said so already.
        let answers = &mut epoch.evidence.members.iter();
        let tails = &mut answers.filter_map(|member| member.tail.as_ref());
        let is_damaged = tails.any(|tail| !tail.clean);
        epoch.decision.is_none() && (lacks_one || is_damaged || !epoch.was_open())
    };
    let losing = before.shards.iter().zip(&after.shards);
    let losing = losing.filter(|(was, is)| {
        let mut epochs = was.epochs.iter().zip(&is.epochs);
        epochs.any(|(was, is)| version(was) != version(is))
    });
    let doubtful = after.shards.iter();
    let doubtful = doubtful.filter(|shard| shard.epochs.iter().any(is_doubtful));
    (
        losing.map(|(_, is)| is.shard).collect(),
        doubtful.map(|shard| shard.shard).collect(),
    )
}

impl<'a> Source<'a> {
    fn open(
        snapshot: &Bytes,
        genesis: &Genesis,
        named: Digest,
        digests: &'a [Digest],
    ) -> Result<Self, String> {
        let (state, view) = view_of(snapshot, genesis).map_err(|error| error.to_string())?;
        if state != named {
            return Err("the registry in it is not the one it names".to_owned());
        }
        Ok(Self {
            state,
            digests,
            view,
        })
    }

    // The nodes that the plan does not name: those that can have voted, and the
    // others that have a place in the cluster, also if they are blocked.
    fn beside(&self, plan: &Plan) -> (Vec<NodeId>, Vec<NodeId>) {
        let cluster = &self.view.cluster;
        let next = cluster.change.iter().flat_map(|change| &change.voters);
        let voters: BTreeSet<ReplicaId> = cluster.voters.iter().chain(next).copied().collect();
        let is_named = |id: &NodeId| plan.voters.contains(id) || plan.destroyed.contains(id);
        let left = self.view.nodes.iter().filter(|(id, _)| !is_named(id));
        let (old, others): (Vec<_>, Vec<_>) =
            left.partition(|(_, node)| voters.contains(&node.replica));
        let others = others
            .into_iter()
            .filter(|(id, node)| goes_on_as(&self.view, **id, node.key).is_some());
        (
            old.into_iter().map(|(id, _)| *id).collect(),
            others.map(|(id, _)| *id).collect(),
        )
    }

    // Whether what a node has comes from the history that ends in this state,
    // and is not later than it. The error says why not. `late` is a boot of the
    // node that its store need not know of.
    fn covers(
        &self,
        node: NodeId,
        key: NodeKey,
        store: &Report,
        late: Option<Slot>,
        registry: Option<&Registry>,
    ) -> Result<(), String> {
        let through = self.state.through;
        let later = |what: &str, slot: Slot| {
            Err(format!(
                "{what} knows of slot {slot}, and the snapshot ends at {through}: a new \
                 generation has to begin with the latest state that any node has left"
            ))
        };
        let known = self.view.nodes.get(&node);
        let known = known.ok_or("the cluster of the snapshot has no such node")?;
        if known.key != key {
            return Err("the cluster of the snapshot knows the node by another key".to_owned());
        }
        // A copy can name a later one than the journal, if the last run ended
        // before it was put on record. The next start would find it.
        let found = store.checked.as_ref();
        let found = found.map_or(Slot(0), |found| found.startup.highest_slot);
        let highest = found.max(store.highest_slot);
        if highest > through {
            return later("its store", highest);
        }
        let last = store.last_boot;
        if let Some(last) = last.filter(|last| last.boot_slot > through) {
            return later("its store", last.boot_slot);
        }
        // It can have taken part in this generation without a start in it.
        let known = self.view.incarnation(node);
        let slot = |boot: Option<Incarnation>| boot.map(|boot| boot.boot_slot);
        let is_late = late.is_some() && late == slot(known) && slot(last) < late;
        if last != known && !is_late {
            return Err(format!(
                "its store ran last in {}, and the last start that the cluster knows is {}: it \
                 was set back, or it is of another history",
                or_none(last),
                or_none(known)
            ));
        }
        let Some(registry) = registry else {
            return Ok(());
        };
        if let Some(applied) = registry.view.as_ref().map(|view| view.applied)
            && applied > through
        {
            return later("its registry", applied);
        }
        // The state of the last slot counts as well: the node can have
        // stopped where somebody else kept a digest.
        let last = registry.export().ok().map(|export| export.state);
        let theirs = registry.digests.iter().copied().chain(last);
        match self.differs(theirs) {
            None => Ok(()),
            Some(slot) => Err(format!(
                "its registry and the snapshot differ in slot {slot}: one of the two is damaged, \
                 or they are of two histories"
            )),
        }
    }

    // A slot after which `theirs` and this history had another state.
    fn differs(&self, theirs: impl IntoIterator<Item = Digest>) -> Option<Slot> {
        let place = |digest: &Digest| (digest.generation, digest.through, digest.schema);
        let ours = self.digests.iter().chain([&self.state]);
        let ours: BTreeMap<_, _> = ours.map(|digest| (place(digest), digest.sha256)).collect();
        let mut theirs = theirs.into_iter();
        let other = theirs.find(|digest| {
            let ours = ours.get(&place(digest));
            ours.is_some_and(|sha256| *sha256 != digest.sha256)
        });
        other.map(|digest| digest.through)
    }
}

// What somebody is told who may not know that the metadata in `meta` changes as
// well. It names the danger first: whoever only does what the end says changes
// the original of a copy.
fn unnamed(data: &Path, meta: &Path) -> String {
    let (data, meta) = (data.display(), meta.display());
    format!(
        "its metadata is in {meta}, and this changes it there. If {data} is a copy, that is still \
         the metadata of the original node: copy what is in it into {data} as well, and then \
         remove {data}/meta.ref. Only if you mean the node that uses it, add --meta-dir {meta}"
    )
}

fn or_none(boot: Option<Incarnation>) -> String {
    boot.map_or_else(
        || "none".to_owned(),
        |boot| format!("slot {} of generation {}", boot.boot_slot, boot.generation),
    )
}

// A node that does not run and is about to change.
struct Stopped {
    itself: Itself,
    key: NodeKey,
    store: Report,
    _lock: StoreLock,
}

impl Stopped {
    // `meta` is the directory of the metadata, as far as somebody named it.
    fn open(data: &Path, meta: Option<&Path>, doing: &str) -> Result<Self, Error> {
        if !is_initialised(data) {
            return Err(failed(doing, data, UNUSED));
        }
        let refused = |error| failed(doing, data, error);
        // Before the lock, which makes a file where there is none.
        let separate = StoreLock::separate_meta(data, meta).map_err(refused)?;
        if let (Some(separate), None) = (separate, meta) {
            return Err(failed(doing, data, unnamed(data, &separate)));
        }
        // What nobody named is in `data`, or it is not opened.
        let meta = meta.unwrap_or(data);
        let lock = StoreLock::open(data, Some(meta), true).map_err(refused)?;
        let itself = Itself::read(lock.node_id(), lock.store_id(), lock.meta_dir());
        let store = lock.inspect(Config::default(), Look::Records);
        Ok(Self {
            key: read_signer(&itself.meta)?.node_key(),
            store: store.map_err(|error| failed("read the store in", data, error))?,
            itself,
            _lock: lock,
        })
    }

    // Whether this node can go on from `source`, which was read from `old`.
    fn fits(
        &self,
        source: &Source<'_>,
        old: (&Bytes, &Genesis),
        file: &NodeFile,
        force: bool,
    ) -> Result<(), String> {
        let cluster = &source.view.cluster;
        if file.cluster_id != cluster.cluster_id.to_string() {
            return Err("it is of another cluster than the snapshot".to_owned());
        }
        // Slots go on from one generation to the next. So those of a node that
        // missed one say nothing of what it knows and the others do not.
        let generation = source.state.generation;
        if file.generation != generation.to_string() {
            return Err(format!(
                "it is in generation {}, and the snapshot is of {generation}. If that followed \
                 this one, the node has to install it first. If this one was made from the same \
                 state as another, the two are two clusters",
                file.generation
            ));
        }
        let registry = self.registry(file)?;
        // As far as it goes it is compared all the same.
        if let Some(refusal) = registry.refusal.as_ref().filter(|_| !force) {
            return Err(format!(
                "its registry cannot be read to its end ({}), so nobody knows whether it has \
                 something later than the snapshot. With --force what can be read has to do",
                refusal_text(refusal)
            ));
        }
        let late = self.late_boot(old).map_err(|error| error.to_string())?;
        source.covers(
            self.itself.node,
            self.key,
            &self.store,
            late,
            Some(&registry),
        )?;
        // It can have been away for so long that no digest tells. If it never
        // applied anything, it contradicts nothing.
        if registry.view.is_none() {
            return Ok(());
        }
        descends(&registry, old.0, old.1).map_err(|why| {
            format!(
                "its registry does not lead to the snapshot: {why}. One of the two was set back, \
                 or they are of two histories"
            )
        })
    }

    // The last boot of this node in the state of `old`, if a process of its own
    // asked for that with this store and was cut off before the store knew of
    // it.
    fn late_boot(&self, old: (&Bytes, &Genesis)) -> Result<Option<Slot>, Error> {
        // What cannot be read is refused elsewhere, and excuses nothing.
        let last = last_start(old.0, old.1, self.itself.node).ok().flatten();
        let Some((slot, nonce)) = last else {
            return Ok(None);
        };
        let is_ours = starts::has(&self.itself.meta, self.store.last_boot, nonce)?;
        Ok(is_ours.then_some(slot))
    }

    // Whether this node, which is in the generation of `made`, got it from
    // there.
    fn has(&self, made: &Bundle, view: Arc<RegistryView>, file: &NodeFile) -> Result<(), String> {
        let registry = self.registry(file)?;
        if let Some(refusal) = &registry.refusal {
            return Err(format!(
                "it is in this generation, and its registry does not open: {}. autobus local \
                 rebind-registry has it go on with another one, if it does not vote",
                refusal_text(refusal)
            ));
        }
        let begun = Source {
            state: made.state,
            digests: &[],
            view,
        };
        // There are digests only from the first one on that it kept itself.
        let is_same = file.genesis().as_ref() == Some(&made.genesis);
        match begun.differs(registry.digests.iter().copied()) {
            None if is_same => Ok(()),
            _ => Err("it is in a generation of this name that began otherwise".to_owned()),
        }
    }

    fn registry(&self, file: &NodeFile) -> Result<Registry, String> {
        let genesis = file.genesis();
        let genesis = genesis.ok_or("the generation of the node is not one")?;
        match self.itself.look(file, &genesis) {
            (_, true) => Err(format!("its registry: {STRANGE}")),
            (registry, false) => Ok(registry),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::task::Waker;
    use std::thread;
    use std::time::{Duration, Instant};

    use autobus_core::id::{ClientKey, ClusterId, Roles};
    use autobus_core::registry::{
        Applied, Bootstrap, Command, RegistryClient as _, RegistryEvent, Settings, VoterChange,
    };
    use autobus_core::store::Startup;
    use autobus_registry::{SCHEMA_VERSION, ScriptedRegistry, TestNode};
    use autobus_storage::inspect::Checked;

    use super::*;
    use crate::core::Start;
    use crate::daemon::hex;
    use crate::format::{another, assert_fixed};
    use crate::local::export;
    use crate::scratch::Scratch;

    const GENERATION: GenerationId = GenerationId([1; 16]);

    fn view() -> Arc<RegistryView> {
        let bootstrap = Bootstrap {
            cluster_id: ClusterId([2; 16]),
            generation: GENERATION,
            cluster_version: 1,
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: Settings::default().dedup_window_ms,
            settings: Settings::default(),
            node_key: NodeKey([1; 32]),
            url: "wss://node-1.test".to_owned(),
            zone: None,
            roles: Roles::ALL,
            weight: 1,
            admin_key: ClientKey([3; 32]),
        };
        let other = TestNode {
            roles: Roles::ALL,
            weight: 1,
            zone: None,
        };
        let registry = ScriptedRegistry::new(bootstrap, vec![other.clone(); 2], vec![other]);
        registry.expect("a cluster").view()
    }

    fn digest(through: Slot, first: u8) -> Digest {
        let mut sha256 = [7; 32];
        sha256[0] = first;
        Digest {
            generation: GENERATION,
            through,
            schema: 1,
            sha256,
        }
    }

    // A store that ran last in the start of `boot`.
    fn store(node: NodeId, boot: Option<Slot>, highest: Slot) -> Report {
        Report {
            last_boot: boot.map(|boot_slot| Incarnation {
                generation: GENERATION,
                node,
                boot_slot,
            }),
            clean_shutdown: false,
            highest_slot: highest,
            generations_left: Vec::new(),
            epochs: Vec::new(),
            copies: Vec::new(),
            floors: Vec::new(),
            journal_cut: 0,
            files: Vec::new(),
            missing_files: Vec::new(),
            checked: None,
        }
    }

    fn checked(highest_slot: Slot) -> Checked {
        Checked {
            startup: Startup {
                last_boot: None,
                clean_shutdown: false,
                highest_slot,
                full: false,
                epochs: Vec::new(),
                copies: Vec::new(),
            },
            missing_copies: Vec::new(),
            unknown_files: Vec::new(),
            repairs: Vec::new(),
        }
    }

    #[test]
    fn only_a_node_that_knows_of_nothing_later_goes_on_from_a_snapshot() {
        let mut view = view();
        let node = NodeId(2);
        let (boot, end) = (Slot(50), Slot(60));
        let nodes = &mut Arc::make_mut(&mut view).nodes;
        let known = Arc::make_mut(nodes).get_mut(&node);
        let known = known.expect("it was admitted");
        known.boot = Some(boot);
        let key = known.key;
        let source = Source {
            state: digest(end, 0),
            digests: &[],
            view: Arc::clone(&view),
        };
        let covers = |node, key, store: Report| source.covers(node, key, &store, None, None);
        for highest in [boot, end] {
            assert_eq!(covers(node, key, store(node, Some(boot), highest)), Ok(()));
        }
        // A copy names a later slot than the journal does.
        let mut ahead = store(node, Some(boot), boot);
        ahead.checked = Some(checked(Slot(end.0 + 1)));
        let refusal = covers(node, key, ahead).expect_err("a later copy");
        assert!(refusal.contains("latest state"), "{refusal}");
        // The cluster was recovered once before, and the node has not run
        // since. A start of that slot in the new generation never was.
        let next = GenerationId([9; 16]);
        let mut second = (*view).clone();
        let cluster = Arc::make_mut(&mut second.cluster);
        cluster.generations.push(next);
        cluster.begins.push(Slot(boot.0 + 1));
        let second = Source {
            state: Digest {
                generation: next,
                ..digest(end, 0)
            },
            digests: &[],
            view: Arc::new(second),
        };
        let old = store(node, Some(boot), end);
        assert_eq!(second.covers(node, key, &old, None, None), Ok(()));
        let mut other = old;
        other.last_boot = other.last_boot.map(|boot| Incarnation {
            generation: next,
            ..boot
        });
        let refusal = second.covers(node, key, &other, None, None);
        assert!(refusal.expect_err("another history").contains("set back"));
        let later = Slot(end.0 + 1);
        for (why, node, key, store) in [
            ("no such node", NodeId(9), key, store(node, Some(boot), end)),
            (
                "another key",
                node,
                NodeKey([9; 32]),
                store(node, Some(boot), end),
            ),
            ("latest state", node, key, store(node, Some(boot), later)),
            ("latest state", node, key, store(node, Some(later), end)),
            // Set back to before it ran, or to an earlier start, or a start
            // that the cluster never had.
            ("set back", node, key, store(node, None, end)),
            (
                "set back",
                node,
                key,
                store(node, Some(Slot(boot.0 - 1)), end),
            ),
            (
                "set back",
                node,
                key,
                store(node, Some(Slot(boot.0 + 1)), end),
            ),
        ] {
            let refusal = covers(node, key, store).expect_err(why);
            assert!(refusal.contains(why), "{refusal}");
        }
        // The node asked for that boot itself and was cut off before its store
        // knew of it. That excuses an older store, and no other.
        let late = |last, late| {
            let store = store(node, last, end);
            source.covers(node, key, &store, Some(late), None)
        };
        let before = Slot(boot.0 - 1);
        assert_eq!(late(None, boot), Ok(()));
        assert_eq!(late(Some(before), boot), Ok(()));
        for (last, found) in [(Some(before), before), (Some(Slot(boot.0 + 1)), boot)] {
            let refusal = late(last, found).expect_err("set back");
            assert!(refusal.contains("set back"), "{refusal}");
        }
    }

    // Has the registry of the node below `data` know of a start that its store
    // does not know of.
    fn boot(data: &Path, nonce: [u8; 16]) {
        let stopped = Stopped::open(data, None, "start").expect("it does not run");
        let itself = &stopped.itself;
        let file = itself.file.as_ref().expect("a node");
        let genesis = file.genesis().expect("a generation");
        let boot = Command::Boot {
            generation: genesis.generation,
            node: itself.node,
            expected_prev: None,
            nonce,
            binary_version: "0.1.0".to_owned(),
            max_cluster_version: SCHEMA_VERSION,
        };
        let (dir, replica) = (file.registry_dir(&itself.meta), ReplicaId(file.replica));
        let waker = Waker::noop().clone();
        let registry = LocalRegistry::open(&dir, genesis, replica, Box::new(()), waker);
        let mut registry = registry.expect("it opens");
        registry.submit(vec![boot]);
        let until = Instant::now() + Duration::from_secs(60);
        let outcomes = loop {
            match registry.poll() {
                Some(RegistryEvent::Completed { outcomes, .. }) => break outcomes,
                Some(_) => {}
                None => thread::sleep(Duration::from_millis(1)),
            }
            assert!(Instant::now() < until, "no answer");
        };
        let applied = matches!(&outcomes[..], [Ok(Applied::Boot { .. })]);
        assert!(applied, "{outcomes:?}");
    }

    #[test]
    fn only_a_start_of_the_store_that_is_there_excuses_that_it_lacks_the_last_boot() {
        let place = Scratch::with_a_node("recover-late");
        let (data, nonce) = (place.data(), [7; 16]);
        boot(&data, nonce);
        let [snapshot, bundle] = ["snapshot", "bundle"].map(|name| place.0.join(name));
        export(&data, &snapshot, false).expect("exported");
        let only_its_own = |attempt: &dyn Fn() -> Result<(), Error>| {
            for left in [
                None,
                // Of another start, and of a store that knew of an earlier boot.
                Some((None, [8; 16])),
                Some((Some(Slot(1)), nonce)),
            ] {
                starts::forget(&data).expect("removed");
                if let Some((after, nonce)) = left {
                    starts::note(&data, Start { after, nonce }).expect("written");
                }
                let why = attempt().expect_err("a store that was set back");
                let why = why.to_string();
                assert!(why.contains("it was set back"), "{left:?}: {why}");
            }
            let after = None;
            starts::note(&data, Start { after, nonce }).expect("written");
            attempt().expect("a start of this node");
        };
        let options = Preparation {
            data: data.clone(),
            meta: None,
            snapshot,
            out: bundle.clone(),
            voters: vec![NodeId(1)],
            destroyed: Vec::new(),
            force: false,
        };
        only_its_own(&|| prepare(&options).map(drop));
        only_its_own(&|| install(&data, None, &bundle, false).map(drop));
    }

    #[test]
    fn a_node_takes_in_one_bundle_whose_parts_belong_together() {
        let place = Scratch::with_a_node("recover-parts");
        let data = place.data();
        let [snapshot, bundle, other] = ["snapshot", "bundle", "other"].map(|n| place.0.join(n));
        export(&data, &snapshot, false).expect("exported");
        let options = Preparation {
            data: data.clone(),
            meta: None,
            snapshot,
            out: bundle.clone(),
            voters: vec![NodeId(1)],
            destroyed: Vec::new(),
            force: false,
        };
        prepare(&options).expect("prepared");
        let made = Bundle::from_file(&fs::read(&bundle).expect("a file")).expect("a bundle");
        let refused = |change: &dyn Fn(&mut Bundle), why: &str| {
            let mut changed = made.clone();
            change(&mut changed);
            fs::write(&other, changed.to_file()).expect("written");
            let error = install(&data, None, &other, false)
                .expect_err(why)
                .to_string();
            assert!(error.contains(why), "{error}");
        };
        let why = "does not have the destroyed nodes";
        refused(&|made| made.destroyed.push(NodeId(2)), why);
        assert!(
            !install(&data, None, &bundle, false)
                .expect("installed")
                .is_repeat
        );
        assert!(
            install(&data, None, &bundle, false)
                .expect("the same")
                .is_repeat
        );
        // The registry has kept no digest yet that would tell the two apart.
        let why = "began otherwise";
        refused(&|made| made.genesis.max_entry_bytes -= 1, why);
    }

    #[test]
    fn a_registry_that_is_a_generation_further_is_not_that_of_the_node() {
        let place = Scratch::with_a_node("recover-further");
        let stopped = Stopped::open(&place.data(), None, "look at").expect("no node runs");
        let mut file = stopped.itself.file.as_ref().expect("a node").clone();
        let mut view = Arc::unwrap_or_clone(view());
        file.cluster_id = view.cluster.cluster_id.to_string();
        file.generation = GENERATION.to_string();
        assert!(file.is_of(&view));
        Arc::make_mut(&mut view.cluster)
            .generations
            .push(GenerationId([9; 16]));
        assert!(!file.is_of(&view));
        file.generation = GenerationId([9; 16]).to_string();
        assert!(file.is_of(&view));
    }

    #[test]
    fn two_histories_differ_where_both_kept_a_digest() {
        let kept = [digest(Slot(100), 1), digest(Slot(200), 2)];
        let source = Source {
            state: digest(Slot(250), 3),
            digests: &kept,
            view: view(),
        };
        for same in [
            vec![],
            vec![digest(Slot(200), 2), digest(Slot(250), 3)],
            // Nobody can tell anything of a slot that only one has.
            vec![digest(Slot(150), 9), digest(Slot(200), 2)],
            // Written by a binary that writes it in another way.
            vec![Digest {
                schema: 2,
                ..digest(Slot(200), 9)
            }],
        ] {
            assert_eq!(source.differs(same), None);
        }
        for (slot, digests) in [
            (100, vec![digest(Slot(100), 2), digest(Slot(200), 2)]),
            (250, vec![digest(Slot(200), 2), digest(Slot(250), 9)]),
        ] {
            assert_eq!(source.differs(digests), Some(Slot(slot)));
        }
    }

    #[test]
    fn a_node_that_nobody_names_is_told() {
        let source = Source {
            state: digest(Slot(100), 0),
            digests: &[],
            view: view(),
        };
        let beside = |voters: &[u64], destroyed: &[u64]| {
            source.beside(&Plan {
                generation: GenerationId([9; 16]),
                voters: voters.iter().copied().map(NodeId).collect(),
                destroyed: destroyed.iter().copied().map(NodeId).collect(),
            })
        };
        let nodes = |ids: &[u64]| -> Vec<NodeId> { ids.iter().copied().map(NodeId).collect() };
        assert_eq!(beside(&[4], &[2, 3]), (nodes(&[1]), nodes(&[])));
        assert_eq!(beside(&[1], &[2, 3]), (nodes(&[]), nodes(&[4])));
        assert_eq!(beside(&[4], &[]), (nodes(&[1, 2, 3]), nodes(&[])));
        // One that was to vote soon can vote by now.
        let mut view = view();
        let next = view.nodes[&NodeId(4)].replica;
        let cluster = &mut Arc::make_mut(&mut view).cluster;
        Arc::make_mut(cluster).change = Some(VoterChange {
            requested: Slot(90),
            voters: vec![next],
            effective: None,
            cancelled: false,
        });
        let source = Source { view, ..source };
        let plan = Plan {
            generation: GenerationId([9; 16]),
            voters: nodes(&[1]),
            destroyed: [NodeId(2), NodeId(3)].into(),
        };
        assert_eq!(source.beside(&plan), (nodes(&[4]), nodes(&[])));
    }

    #[test]
    fn a_node_that_is_only_blocked_has_a_place_in_the_new_generation() {
        let (node, key) = (NodeId(4), view().nodes[&NodeId(4)].key);
        let with = |state, destroyed: &[NodeId]| {
            let mut view = view();
            let state_of = Arc::make_mut(&mut view);
            let nodes = Arc::make_mut(&mut state_of.nodes);
            nodes.get_mut(&node).expect("node 4").state = state;
            let cluster = Arc::make_mut(&mut state_of.cluster);
            cluster.destroyed = destroyed.iter().copied().collect();
            view
        };
        let replica = view().nodes[&node].replica;
        for state in [NodeState::Active, NodeState::Draining, NodeState::Blocked] {
            let found = goes_on_as(&with(state, &[NodeId(2)]), node, key);
            assert_eq!(found, Some(replica), "{state:?}");
            // An operator has to know of it.
            let source = Source {
                state: digest(Slot(100), 0),
                digests: &[],
                view: with(state, &[]),
            };
            let plan = Plan {
                generation: GenerationId([9; 16]),
                voters: vec![NodeId(1)],
                destroyed: [NodeId(2), NodeId(3)].into(),
            };
            assert_eq!(source.beside(&plan), (Vec::new(), vec![node]), "{state:?}");
        }
        // It is blocked as well, and that is for good.
        let destroyed = with(NodeState::Blocked, &[node]);
        assert_eq!(goes_on_as(&destroyed, node, key), None);
        assert_eq!(goes_on_as(&with(NodeState::Removed, &[]), node, key), None);
        // Another node that got the same number, and one that came later.
        let active = with(NodeState::Active, &[]);
        assert_eq!(goes_on_as(&active, node, NodeKey([7; 32])), None);
        assert_eq!(goes_on_as(&active, NodeId(9), key), None);
    }

    #[test]
    fn the_mark_is_what_version_1_wrote() {
        let text = r#"{
  "format": 1,
  "source_generation": "01010101010101010101010101010101",
  "generation": "02020202020202020202020202020202",
  "bundle": "/srv/new.bundle"
}"#;
        assert_fixed::<Mark>(MARK_FORMAT, text);
    }

    #[test]
    fn a_snapshot_is_the_file_that_version_1_wrote() {
        let genesis = Genesis {
            generation: GENERATION,
            voters: vec![ReplicaId(1), ReplicaId(2)],
            leader_order: vec![ReplicaId(2), ReplicaId(1)],
            max_entry_bytes: 1 << 19,
            max_message_bytes: 1 << 20,
        };
        let export = Export {
            node: NodeId(2),
            genesis,
            state: digest(Slot(100), 0),
            digests: vec![digest(Slot(50), 1)],
            is_whole: true,
            snapshot: Bytes::from_static(b"state"),
        };
        let file = export.to_file();
        // As with the bundle below.
        assert_eq!(file[..8], *b"ABSNAP02");
        assert_eq!(
            hex(&file[file.len() - 32..]),
            "c56c5e152d9b9574031f9c85b699f9e80306619a97b945b30bb62dd92bf0bb64"
        );
        assert_eq!(Export::from_file(&file), Ok(export));
    }

    #[test]
    fn a_bundle_comes_back_from_its_file_and_is_no_snapshot() {
        let genesis = Genesis {
            generation: GENERATION,
            voters: vec![ReplicaId(1)],
            leader_order: vec![ReplicaId(1)],
            max_entry_bytes: 1 << 19,
            max_message_bytes: 1 << 20,
        };
        let bundle = Bundle {
            source_genesis: genesis.clone(),
            source: digest(Slot(100), 0),
            digests: vec![digest(Slot(50), 1)],
            original: Bytes::from_static(b"old"),
            destroyed: vec![NodeId(2)],
            genesis,
            state: digest(Slot(100), 2),
            snapshot: Bytes::from_static(b"new"),
        };
        let file = bundle.to_file();
        // The files of version 1 are read by every later one. If this fails,
        // the bundle needs a new format, or the change goes back.
        assert_eq!(file[..8], *b"ABNGEN01");
        assert_eq!(
            hex(&file[file.len() - 32..]),
            "ceaa91fcc35ed04305c0b0a3de7246e2034435fe8d1c63bfb82a9d2950fa1f15"
        );
        assert_eq!(Bundle::from_file(&file), Ok(bundle));
        let other = Export::from_file(&file).expect_err("another kind of file");
        assert_eq!(other, "it is no snapshot of a registry");
        let mut later = file.clone();
        later[..8].copy_from_slice(b"ABNGEN02");
        let named = Bundle::from_file(&later).expect_err("another format");
        assert_eq!(named, another(2, 1));
        for at in 0..file.len() {
            let mut damaged = file.clone();
            damaged[at] ^= 1;
            Bundle::from_file(&damaged).expect_err("damaged");
            Bundle::from_file(&file[..at]).expect_err("cut");
        }
    }
}
