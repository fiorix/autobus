//! Whether other nodes got to the same state as this one.

use std::collections::{BTreeMap, BTreeSet};

use autobus_core::id::{Incarnation, NodeId, Slot};
use autobus_core::registry::RegistryView;
use autobus_core::wire::Digest;

use crate::view::is_banned;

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
    /// The latest slot that it had applied when it spoke.
    applied: Slot,
    digests: Vec<Reported>,
}

#[derive(Debug)]
struct Reported {
    digest: Digest,
    /// Whether the node still had it at the latest slot. What it no longer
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
    /// Takes the digests that `from` had when it had applied `applied`, the
    /// oldest first.
    ///
    /// Its messages come over two links, so an earlier one can arrive last.
    /// It may still tell of a difference, but not of what the node holds.
    pub fn report(&mut self, from: Incarnation, applied: Slot, digests: &[Digest]) {
        let new = || Report {
            boot: from.boot_slot,
            applied,
            digests: Vec::new(),
        };
        let report = self.reports.entry(from.node).or_insert_with(new);
        // Nor does an earlier process say anything about this one.
        if from.boot_slot < report.boot {
            return;
        }
        if from.boot_slot > report.boot {
            *report = new();
        }
        let is_latest = applied >= report.applied;
        if is_latest {
            report.applied = applied;
            for old in &mut report.digests {
                old.held = false;
            }
        }
        for digest in &digests[digests.len().saturating_sub(MAX_REPORTED)..] {
            let mut known = report.digests.iter_mut();
            match known.find(|known| known.digest == *digest) {
                Some(known) => known.held |= is_latest,
                None => report.digests.push(Reported {
                    digest: *digest,
                    held: is_latest,
                }),
            }
        }
        report.digests.sort_by_key(|reported| key(&reported.digest));
        let excess = report.digests.len().saturating_sub(MAX_REPORTED);
        report.digests.drain(..excess);
        self.compared = None;
    }

    /// Compares `own`, the digests of this node, with what the others said.
    /// `None` if neither those nor the state changed since the last time.
    ///
    /// Only the boots that `view` shows count. What an earlier one held may
    /// be mended by now. A difference to a banned one is told, but counts
    /// neither against this node nor as a voter less.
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
        let mut against: BTreeMap<_, BTreeSet<NodeId>> = BTreeMap::new();
        let voters = &view.cluster.voters;
        for (id, report) in &self.reports {
            let Some(node) = view.nodes.get(id).filter(|n| n.boot == Some(report.boot)) else {
                continue;
            };
            let counts = node.state.is_member() && !is_banned(node, report.boot);
            let votes = voters.contains(&node.replica) && counts;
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
                if theirs.held && votes {
                    against.entry(key(ours)).or_default().insert(*id);
                }
            }
        }
        // One or two voters have no majority against a single node, so there
        // any difference counts.
        let is_enough =
            |against: BTreeSet<_>| 2 * against.len() > voters.len() || voters.len() <= 2;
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
