//! Whether other nodes got to the same state as this one.

use std::collections::BTreeMap;

use autobus_core::id::{Incarnation, NodeId, Slot};
use autobus_core::registry::RegistryView;
use autobus_core::wire::Digest;

/// How many digests of another node are looked at. None keeps more.
const MAX_REPORTED: usize = 4;

/// What other nodes said about their states.
#[derive(Debug, Default)]
pub(crate) struct Digests {
    reports: BTreeMap<NodeId, Report>,
    /// The differences that were told, for as long as this node keeps its
    /// own side of them. The same digests are reported many times.
    told: BTreeMap<NodeId, Vec<Difference>>,
    /// The state that everything in here was compared with.
    compared: Option<Slot>,
}

/// The digest of this node and the one of another for the same slot.
pub(crate) type Difference = (Digest, Digest);

/// What one boot of a node said.
#[derive(Debug)]
struct Report {
    boot: Slot,
    digests: Vec<Reported>,
}

#[derive(Debug)]
struct Reported {
    digest: Digest,
    /// Whether the node still had it when it last spoke. What it no longer
    /// has says nothing about its state, but this node may get to that slot
    /// only later, and then the difference has to be told.
    held: bool,
}

/// What came of a comparison.
#[derive(Debug, Default, Eq, PartialEq)]
pub(crate) struct Comparison {
    /// What was not told before.
    pub news: Vec<(NodeId, Difference)>,
    /// Whether so many voters differ from this node that it is taken for the
    /// damaged one.
    pub is_outvoted: bool,
}

impl Digests {
    /// Takes the digests that `from` has now, the oldest first.
    pub fn report(&mut self, from: Incarnation, digests: &[Digest]) {
        let report = self.reports.entry(from.node).or_insert(Report {
            boot: from.boot_slot,
            digests: Vec::new(),
        });
        // A message of an earlier process can still arrive.
        if from.boot_slot < report.boot {
            return;
        }
        if from.boot_slot > report.boot {
            report.boot = from.boot_slot;
            report.digests.clear();
        }
        let latest = &digests[digests.len().saturating_sub(MAX_REPORTED)..];
        for old in &mut report.digests {
            old.held = false;
        }
        report
            .digests
            .retain(|old| latest.iter().all(|new| key(new) != key(&old.digest)));
        report.digests.extend(latest.iter().map(|digest| Reported {
            digest: *digest,
            held: true,
        }));
        report.digests.sort_by_key(|reported| key(&reported.digest));
        let excess = report.digests.len().saturating_sub(MAX_REPORTED);
        report.digests.drain(..excess);
        self.compared = None;
    }

    /// Compares `own`, the digests of this node, with what the others said.
    /// `None` if neither those nor the state changed since the last time.
    ///
    /// Only the boots that `view` shows count. What an earlier one held may
    /// be mended by now.
    pub fn compare(&mut self, own: &[Digest], view: &RegistryView) -> Option<Comparison> {
        if self.compared == Some(view.applied) {
            return None;
        }
        self.compared = Some(view.applied);
        // A later boot than the view shows is one that this node has yet to
        // apply.
        self.reports.retain(|id, report| {
            let node = view.nodes.get(id);
            node.is_some_and(|node| node.boot <= Some(report.boot))
        });
        self.told.retain(|_, told| {
            told.retain(|(ours, _)| own.contains(ours));
            !told.is_empty()
        });

        let mut news = Vec::new();
        let mut against: BTreeMap<_, usize> = BTreeMap::new();
        let voters = &view.cluster.voters;
        for (id, report) in &self.reports {
            let Some(node) = view.nodes.get(id).filter(|n| n.boot == Some(report.boot)) else {
                continue;
            };
            for theirs in &report.digests {
                let same = |ours: &&Digest| key(ours) == key(&theirs.digest);
                let Some(ours) = own.iter().find(same) else {
                    continue;
                };
                if ours.sha256 == theirs.digest.sha256 {
                    continue;
                }
                let told = self.told.entry(*id).or_default();
                if !told.contains(&(*ours, theirs.digest)) {
                    told.push((*ours, theirs.digest));
                    news.push((*id, (*ours, theirs.digest)));
                }
                if theirs.held && voters.contains(&node.replica) {
                    *against.entry(key(ours)).or_default() += 1;
                }
            }
        }
        // One or two voters have no majority against a single node, so there
        // any difference counts.
        let is_enough = |against| 2 * against > voters.len() || voters.len() <= 2;
        Some(Comparison {
            news,
            is_outvoted: against.into_values().any(is_enough),
        })
    }
}

/// Digests that differ in this are of different states anyway.
fn key(digest: &Digest) -> (Slot, u32, [u8; 16]) {
    (digest.through, digest.schema, digest.generation.0)
}
