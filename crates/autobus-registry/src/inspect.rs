//! A look into the registry of a node that does not run, without a change to
//! it.

use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use autobus_core::id::{NodeId, ReplicaId, Slot};
use autobus_core::registry::{Genesis, RegistryView};
use autobus_core::wire::Digest;
use bytes::Bytes;
use sha2::{Digest as _, Sha256};

use crate::OpenError;
use crate::consensus::Checkpoint;
use crate::engine::{Engine, Seat, restore};
use crate::files::{Discarding, Reads, Untouched};
use crate::log::{Found, Log, Refusal, Tip, Torn};
use crate::machine::Registry;
use crate::state::SCHEMA_VERSION;
use crate::transfer::Snapshot;

/// What the directory of a registry holds, as far as it can be read.
///
/// If a start would go well, this is what it would find. Otherwise
/// [`refusal`](Self::refusal) says why not, and the rest is what the files
/// prove up to there. The state is then one that the registry was in, and
/// more can have been decided since.
#[derive(Debug, Default)]
pub struct Inspection {
    /// The version of the format in which the log is written. `None` if its
    /// first bytes do not verify.
    pub format: Option<u32>,
    /// The version of the schema in which the checkpoint is written, also if
    /// this binary does not know it.
    pub schema: Option<u32>,
    /// The last slot that the state on the disk covers. What came after it is
    /// applied one by one, by a look as by a start.
    pub checkpoint: Option<Slot>,
    /// The state after everything that is known to be decided. Its
    /// [`applied`](RegistryView::applied) is the last slot of that. It names
    /// the cluster, the generations, the voters and every node.
    pub view: Option<Arc<RegistryView>>,
    /// The node that the state knows by the replica that was asked for.
    pub node: Option<NodeId>,
    /// The digests that nodes compare with each other, the oldest first. They
    /// are only of slots behind the checkpoint, so there can be none at all.
    /// With [`inspect_at`] also those that were asked for.
    pub digests: Vec<Digest>,
    /// The start of a record at the end of the log. It does not keep the
    /// registry from being opened.
    pub torn: Option<Torn>,
    /// Why a start would fail. Without a place, everything in the files
    /// verifies, and it is what they say that does not fit: the genesis that
    /// was asked for, this binary, or the slot behind the last one applied.
    pub refusal: Option<Refusal>,
    pub(crate) held: Option<Held>,
}

/// What an export is made of.
#[derive(Debug)]
pub(crate) struct Held {
    pub registry: Registry,
    /// The state of consensus. It is of a later slot than the registry if that
    /// could not apply one.
    pub core: Bytes,
    genesis: Genesis,
    replica: ReplicaId,
}

/// A registry at one slot, to be kept in a file.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Export {
    /// The digest of the state. Two nodes that applied the same slots have
    /// the same.
    pub state: Digest,
    /// The SHA-256 of [`bytes`](Self::bytes).
    pub sha256: [u8; 32],
    /// The state, and what consensus needs to go on from it. Nodes send each
    /// other the same.
    pub bytes: Bytes,
}

#[cfg(any(test, feature = "testing"))]
impl Export {
    /// The same as another node would be sent it.
    pub fn sent(&self) -> Snapshot {
        let snapshot = Snapshot::from_bytes(self.state.through, &self.bytes);
        snapshot.expect("what was exported decodes")
    }
}

/// Looks into the registry in `dir`, which the caller has locked against a
/// node that starts. `genesis` and `replica` are what the node keeps for
/// [`LocalRegistry::open`](crate::LocalRegistry::open).
///
/// Nothing in `dir` changes, and nothing is sent. It takes as long as a start
/// and as much memory.
pub fn inspect(dir: &Path, genesis: &Genesis, replica: ReplicaId) -> Inspection {
    inspect_at(dir, genesis, replica, BTreeSet::new())
}

/// [`inspect`] with the digests after `slots` among the
/// [`digests`](Inspection::digests), apart from those before the checkpoint
/// and after the last slot. So the state where another node has stopped can be
/// compared with the one that this node had there.
pub fn inspect_at(
    dir: &Path,
    genesis: &Genesis,
    replica: ReplicaId,
    slots: BTreeSet<Slot>,
) -> Inspection {
    look(Untouched(dir.into()), genesis, replica, slots)
}

pub(crate) fn look(
    mut files: impl Reads,
    genesis: &Genesis,
    replica: ReplicaId,
    slots: BTreeSet<Slot>,
) -> Inspection {
    let mut found = Found::default();
    let tip = found.read(&mut files);
    let mut inspection = Inspection {
        format: found.format,
        torn: found.torn,
        ..Inspection::default()
    };
    let mut refused = None;
    if let Some(contents) = &found.contents {
        let checkpoint = Checkpoint::from_bytes(&contents.snapshot).ok();
        if let Some(checkpoint) = &checkpoint {
            (inspection.schema, inspection.checkpoint) = Registry::heading(&checkpoint.state);
        }
        // Nobody hears from this replica, so its choices need no secret.
        let seat = Seat::new(genesis.clone(), replica, [0; 32], Box::new(()));
        let log = Log::at(Discarding(files), *tip.as_ref().unwrap_or(&Tip::NOWHERE));
        let (parts, result) = match Engine::read(log, contents, seat) {
            Ok(mut engine) => {
                engine.ask(slots);
                let mut result = engine.catch_up();
                // What comes next takes the files for whole.
                if result.is_ok() && tip.is_ok() {
                    result = engine.go_on();
                }
                (Some(engine.into_parts()), result)
            }
            Err(error) => {
                let alone = checkpoint.and_then(|checkpoint| {
                    let registry = restore(&checkpoint.state, SCHEMA_VERSION).ok()?;
                    Some((registry, checkpoint.core))
                });
                (alone, Err(error))
            }
        };
        refused = result.err().map(Refusal::from);
        inspection.held = parts.map(|(registry, core)| Held {
            registry,
            core,
            genesis: genesis.clone(),
            replica,
        });
    }
    // If the files are damaged, that is why they do not say all.
    inspection.refusal = tip.err().or(refused);
    if let Some(Held { registry, .. }) = &inspection.held {
        let nodes = |view: &RegistryView| {
            let mut nodes = view.nodes.iter();
            nodes.find_map(|(id, node)| (node.replica == replica).then_some(*id))
        };
        inspection.view = registry.view();
        inspection.node = inspection.view.as_deref().and_then(nodes);
        let digests = registry.digests();
        inspection.digests = digests.filter_map(|d| registry.to_tell(d)).collect();
    }
    inspection
}

impl Inspection {
    /// The state as it was found, for another registry to start from. It was
    /// read back the way another node would.
    ///
    /// It is also there if a start would fail, and then ends where the
    /// [`view`](Self::view) does. Whoever exports that has to know that more
    /// was decided. Costs a few passes over the state.
    pub fn export(&self) -> Result<Export, OpenError> {
        let held = self.held.as_ref().ok_or(OpenError::Missing)?;
        let through = held.registry.applied().ok_or(OpenError::Missing)?;
        let snapshot = Snapshot {
            through,
            state: held.registry.snapshot().into(),
            core: held.core.clone(),
        };
        let digest = held.registry.digest_now();
        let digest = digest.and_then(|digest| held.registry.to_tell(digest));
        let state = digest.ok_or(OpenError::Missing)?;
        let bytes = snapshot.to_bytes();
        drop(snapshot);

        let read = Snapshot::from_bytes(through, &bytes);
        let read = read.ok_or(OpenError::Unfit("it does not decode"))?;
        if receive(read, &held.genesis, held.replica, SCHEMA_VERSION)?.digest() != state.sha256 {
            return Err(OpenError::Unfit("it reads as something else"));
        }
        Ok(Export {
            state,
            sha256: Sha256::digest(&bytes).into(),
            bytes,
        })
    }
}

/// Starts `replica` from `snapshot`, without a disk, as a binary that can follow
/// a cluster up to the version `latest`.
pub(crate) fn receive(
    snapshot: Snapshot,
    genesis: &Genesis,
    replica: ReplicaId,
    latest: u32,
) -> Result<Registry, OpenError> {
    let mut seat = Seat::new(genesis.clone(), replica, [0; 32], Box::new(()));
    seat.latest = latest;
    let engine = Engine::receive(Discarding(()), seat, snapshot)?;
    if engine.agrees_on_voters() {
        Ok(engine.into_parts().0)
    } else {
        Err(OpenError::Unfit("it names other voters than consensus"))
    }
}
