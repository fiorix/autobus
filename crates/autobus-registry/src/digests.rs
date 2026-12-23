//! Whether other nodes got to the same state as this one.

use std::collections::BTreeMap;

use autobus_core::id::{NodeId, Slot};
use autobus_core::wire::Digest;

/// How many digests of another node are looked at. None keeps more.
const MAX_REPORTED: usize = 4;

/// What other nodes said last about their states.
#[derive(Debug, Default)]
pub(crate) struct Digests {
    reported: BTreeMap<NodeId, Vec<Digest>>,
    /// The latest slot at which a node was found to differ. The same digests
    /// are reported many times.
    told: BTreeMap<NodeId, Slot>,
}

impl Digests {
    pub fn report(&mut self, node: NodeId, digests: &[Digest]) {
        let digests = digests.iter().copied().take(MAX_REPORTED);
        self.reported.insert(node, digests.collect());
    }

    /// Whether so many of `voters` differ from `own`, the digests of this
    /// node, that this one is taken for the damaged one. One or two voters
    /// have no majority against a single node, so there any difference
    /// counts.
    pub fn is_outvoted(&self, own: &[Digest], voters: &[NodeId]) -> bool {
        own.iter().any(|own| {
            let differs = |voter: &&NodeId| self.differing(own, **voter).is_some();
            let against = voters.iter().filter(differs).count();
            2 * against > voters.len() || voters.len() <= 2 && against > 0
        })
    }

    /// The digests of this node and of `node` that differ, each pair once.
    /// `own` holds the oldest first.
    pub fn news(&mut self, own: &[Digest], node: NodeId) -> Vec<(Digest, Digest)> {
        let told = self.told.get(&node).copied();
        let later = own.iter().filter(|own| told < Some(own.through));
        let pairs: Vec<_> = later
            .filter_map(|own| Some((*own, self.differing(own, node)?)))
            .collect();
        if let Some((own, _)) = pairs.last() {
            self.told.insert(node, own.through);
        }
        pairs
    }

    /// The digest of `node` that contradicts `own`: another state at the
    /// same slot.
    fn differing(&self, own: &Digest, node: NodeId) -> Option<Digest> {
        let key = |digest: &Digest| (digest.generation, digest.through, digest.schema);
        let mut reported = self.reported.get(&node)?.iter();
        let same = reported.find(|theirs| key(theirs) == key(own))?;
        (same.sha256 != own.sha256).then_some(*same)
    }
}
