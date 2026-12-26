//! A new generation for a cluster whose voters are lost for good.
//!
//! One node makes it from the state of the old registry, and every node that
//! is left takes in the same file. What a node promised about records stays in
//! its store. So a node that knows of anything later than that state is not
//! let in: the new generation would deny what it promised since.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::pending::{Plan, recover, rewrite, view_of};
use autobus_core::codec_struct;
use autobus_core::id::{GenerationId, NodeId, NodeKey, ReplicaId, Slot};
use autobus_core::registry::{Genesis, RegistryView};
use autobus_core::wire::Digest;
use autobus_storage::inspect::{Look, Report};
use autobus_storage::{Config, StoreLock};
use bytes::Bytes;

use crate::daemon::{Error, failed, is_initialised, random, write_private};
use crate::identity::{NodeFile, read_signer};
use crate::local::{Export, Itself, Registry, STRANGE, UNUSED, open_file, seal_file};

const BUNDLE_MAGIC: &[u8; 8] = b"ABNEWGEN";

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
    /// The state of the old registry, as [`export`](crate::local::export)
    /// wrote it.
    pub snapshot: PathBuf,
    /// The new file for the bundle.
    pub out: PathBuf,
    /// The voters of the new generation, in the order in which they lead.
    pub voters: Vec<NodeId>,
    /// The nodes that will never come back.
    pub destroyed: Vec<NodeId>,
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
    /// Old voters that nobody declared destroyed and that are not to vote. The
    /// new generation must not start while one of them runs in the old one.
    pub old_voters: Vec<NodeId>,
    /// The registry that the new generation begins with. Of every key, token
    /// and block it has what was known at that slot, and not what was changed
    /// after it.
    pub view: Arc<RegistryView>,
}

/// Makes a new generation from the state of the old registry, and writes it to
/// a new file.
///
/// It has an ID that no other one has. So this is done once for a cluster, and
/// every node that is left installs the same file.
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
    let stopped = Stopped::open(data, "prepare a new generation in")?;
    let refused = |why: String| failed("prepare a new generation in", data, why);
    let file = stopped.itself.file.as_ref();
    let file = file.map_err(|error| refused(error.to_string()))?;
    stopped.fits(&source, file).map_err(refused)?;

    let plan = Plan {
        generation: GenerationId(random()?),
        voters: options.voters.clone(),
        destroyed: options.destroyed.iter().copied().collect(),
    };
    let made = rewrite(&export.snapshot, &export.genesis, &plan);
    let made = made.map_err(|error| unfit(error.to_string()))?;
    let old_voters = source.voters_beside(&plan);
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
    write_private(&options.out, &bundle.to_file())?;
    Ok(Prepared {
        generation: plan.generation,
        source_generation: bundle.source_genesis.generation,
        through: bundle.source.through,
        is_whole: export.is_whole,
        old_voters,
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
/// `bundle`. Cut off at any point, this is finished by the next one.
pub fn install(data: &Path, bundle: &Path) -> Result<Installed, Error> {
    let bytes = fs::read(bundle).map_err(|error| failed("read", bundle, error))?;
    let unfit = |why: String| failed("install", bundle, why);
    let made = Bundle::from_file(&bytes).map_err(unfit)?;
    drop(bytes);
    let generation = made.genesis.generation;

    let stopped = Stopped::open(data, "install a new generation in")?;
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
        return Ok(installed(&file, true));
    }

    let source = Source::open(
        &made.original,
        &made.source_genesis,
        made.source,
        &made.digests,
    );
    stopped
        .fits(&source.map_err(unfit)?, &file)
        .map_err(refused)?;
    let (state, view) = view_of(&made.snapshot, &made.genesis)
        .map_err(|error| unfit(format!("the registry in it: {error}")))?;
    if state != made.state {
        return Err(unfit("the registry in it is not the one it names".into()));
    }
    let known = view.nodes.get(&node);
    let known = known.filter(|known| known.state.is_member());
    let known = known.ok_or_else(|| {
        refused("the node takes no part in the new generation: it is blocked or destroyed".into())
    })?;
    file.move_to(&meta, &made.genesis, known.replica, |dir| {
        let recovered = recover(dir, &made.genesis, &made.snapshot, known.replica);
        recovered.map_err(|error| error.to_string())
    })?;
    Ok(installed(&file, false))
}

// The state that a new generation is made of.
struct Source<'a> {
    state: Digest,
    digests: &'a [Digest],
    view: Arc<RegistryView>,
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

    fn voters_beside(&self, plan: &Plan) -> Vec<NodeId> {
        let named: BTreeSet<NodeId> = plan.voters.iter().chain(&plan.destroyed).copied().collect();
        let voters = &self.view.cluster.voters;
        let nodes = self.view.nodes.iter();
        nodes
            .filter(|(id, node)| voters.contains(&node.replica) && !named.contains(id))
            .map(|(id, _)| *id)
            .collect()
    }

    // Whether what a node has comes from the history that ends in this state,
    // and is not later than it. The error says why not.
    fn covers(
        &self,
        node: NodeId,
        key: NodeKey,
        store: &Report,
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
        if store.highest_slot > through {
            return later("its store", store.highest_slot);
        }
        let last = store.last_boot.map(|boot| boot.boot_slot);
        if last > Some(through) {
            return later("its store", last.unwrap_or(through));
        }
        if last != known.boot {
            return Err(format!(
                "its store ran last in the start of slot {}, and the cluster knows that of slot \
                 {}: it was set back, or it is of another history",
                or_none(last),
                or_none(known.boot)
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

fn or_none(slot: Option<Slot>) -> String {
    slot.map_or_else(|| "none".to_owned(), |slot| slot.to_string())
}

// A node that does not run and is about to change.
struct Stopped {
    itself: Itself,
    key: NodeKey,
    store: Report,
    _lock: StoreLock,
}

impl Stopped {
    fn open(data: &Path, doing: &str) -> Result<Self, Error> {
        if !is_initialised(data) {
            return Err(failed(doing, data, UNUSED));
        }
        let lock = StoreLock::open(data, None, true).map_err(|error| failed(doing, data, error))?;
        let itself = Itself::read(lock.node_id(), lock.store_id(), lock.meta_dir());
        let store = lock.inspect(Config::default(), Look::Headers);
        Ok(Self {
            key: read_signer(&itself.meta)?.node_key(),
            store: store.map_err(|error| failed("read the store in", data, error))?,
            itself,
            _lock: lock,
        })
    }

    // Whether this node can go on from `source`.
    fn fits(&self, source: &Source<'_>, file: &NodeFile) -> Result<(), String> {
        if !file.is_of(&source.view) {
            return Err(
                "it is of another cluster than the snapshot, or in a later generation".to_owned(),
            );
        }
        let genesis = file.genesis();
        let genesis = genesis.ok_or("the generation of the node is not one")?;
        // What is left of a registry that does not open counts as far as it
        // goes. The node gets another one.
        let registry = match self.itself.look(file, &genesis) {
            (_, true) => return Err(format!("its registry: {STRANGE}")),
            (registry, false) => registry,
        };
        source.covers(self.itself.node, self.key, &self.store, Some(&registry))
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{ClientKey, ClusterId, Incarnation, Roles};
    use autobus_core::registry::{Bootstrap, Settings};
    use autobus_registry::{ScriptedRegistry, TestNode};

    use super::*;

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
        let covers = |node, key, store: Report| source.covers(node, key, &store, None);
        for highest in [boot, end] {
            assert_eq!(covers(node, key, store(node, Some(boot), highest)), Ok(()));
        }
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
    fn an_old_voter_that_nobody_names_is_told() {
        let source = Source {
            state: digest(Slot(100), 0),
            digests: &[],
            view: view(),
        };
        let beside = |voters: &[u64], destroyed: &[u64]| {
            source.voters_beside(&Plan {
                generation: GenerationId([9; 16]),
                voters: voters.iter().copied().map(NodeId).collect(),
                destroyed: destroyed.iter().copied().map(NodeId).collect(),
            })
        };
        assert_eq!(beside(&[4], &[2, 3]), [NodeId(1)]);
        assert_eq!(beside(&[1], &[2, 3]), []);
        assert_eq!(beside(&[4], &[]), [NodeId(1), NodeId(2), NodeId(3)]);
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
        assert_eq!(Bundle::from_file(&file), Ok(bundle));
        Export::from_file(&file).expect_err("another kind of file");
        for at in 0..file.len() {
            let mut damaged = file.clone();
            damaged[at] ^= 1;
            Bundle::from_file(&damaged).expect_err("damaged");
            Bundle::from_file(&file[..at]).expect_err("cut");
        }
    }
}
