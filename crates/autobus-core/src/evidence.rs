//! What the evidence of a closed epoch says.
//!
//! Apply decides on these rules, the recovery coordinator proposes by
//! them, and whoever advises an operator shows what they give. Each rule
//! is here once, over the types of the seam, so that the three cannot
//! disagree. Nothing here changes any state.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use crate::id::{GenerationId, Incarnation, NodeId, Offset};
use crate::range::{LossRange, OffsetRange, intersect, union, without};
use crate::registry::{
    EpochView, Location, MemberEvidence, Phase, RegistryView, Rejected, ReviewedEnd, SealAnswer,
    StopEvidence, TailReport,
};

/// What a member of an epoch says for its end.
#[derive(Clone, Copy, Debug)]
pub struct Word<'a> {
    /// The node of the member.
    pub node: NodeId,
    /// Its tail, if it has reported one.
    pub tail: Option<&'a TailReport>,
    /// Whether the process that is the member said so itself, and not a later
    /// one of its node.
    pub is_own: bool,
    /// How far it held every record for certain: what it proved durable, what
    /// was committed and what is trimmed.
    pub proven: Offset,
}

/// The end that the words of the members that count give an epoch, which
/// began with `members` of them.
///
/// The clean tail of a member itself is enough, because it holds every record
/// that all members accepted; the lowest needs the least repair.
///
/// A later process of its node says what it finds on its disk, and that can be
/// a copy of the disk from before the last records. Such a copy is clean where
/// the epoch had been quiet for a while, or is not known there yet. So one of
/// these is not enough, unless the epoch had no other member. Where one is of
/// a copy, the lowest but one has every record. One that ends before what its
/// member held for certain is a copy and does not count at all: it is no
/// reason to believe a single other one, which can be of a copy as well.
///
/// Without either every member has to report, and what they hold is put
/// together: all copies come from one sequencer, so they agree. The end is the
/// last record that any of them has. What none of them has before it is lost,
/// and so is whatever followed it, which nobody knows. With no member at all
/// everything is lost.
///
/// What is trimmed, through `floor`, is neither held nor lost: the end is
/// never below it, and a loss begins after it.
///
/// Voters apply this, so it belongs to the format of the registry.
///
/// # Errors
///
/// The members without a report, in the order given, if no clean tail is
/// enough.
pub fn end_of(
    floor: Offset,
    members: usize,
    words: &[Word<'_>],
) -> Result<ReviewedEnd, Vec<NodeId>> {
    let clean = |is_own| {
        let said = words.iter().filter(move |word| word.is_own == is_own);
        said.filter_map(|word| {
            let tail = word.tail.filter(|tail| tail.clean)?;
            Some((tail.tail, word.proven))
        })
    };
    let own = clean(true).map(|(tail, _)| tail).min();
    let no_known_copy = clean(false).filter(|(tail, proven)| tail >= proven);
    let mut later: Vec<Offset> = no_known_copy.map(|(tail, _)| tail).collect();
    later.sort_unstable();
    let doubted = usize::from(members > 1);
    if let Some(end) = own.or(later.get(doubted).copied()) {
        return Ok(ReviewedEnd {
            end: end.max(floor),
            losses: Vec::new(),
        });
    }
    end_within(floor, Offset::MAX, words)
}

/// An epoch whose generation is over, and which had no end by the state that
/// the next one began with. The nodes that were lost with the generation may
/// have fixed one, and nobody is left to say so.
#[derive(Clone, Copy, Debug)]
pub struct CutOff {
    /// What is trimmed.
    pub floor: Offset,
    /// The highest commit on record.
    pub committed: Offset,
    /// Whether it was still open by that state.
    pub was_open: bool,
    /// How many members it began with.
    pub members: usize,
}

impl CutOff {
    /// The end that the words of the members that are left give it.
    ///
    /// If it was still open and all that it began with are there, it ends as
    /// any other. An end takes the word of a member, given after the epoch
    /// was superseded. A member that gave one in that generation knows of
    /// more than the next, and is kept out of it. So none of these did, and
    /// no end was fixed. A word given in a later generation, whose end is
    /// lost as well, is the same again if a member is clean: it goes by this
    /// rule, and by the same tails. If none is, a disk that reads more than
    /// it did before can bring back what was held for lost. A member can also
    /// be back with a copy of its disk from before it gave a word. What comes
    /// back then was behind that end, so nobody was told that it is stored.
    ///
    /// If it was superseded, an end can have been fixed. With all of them
    /// there and clean it was not below the lowest tail. It can have been
    /// above, and read up to there, so what followed is lost. The lowest can
    /// be of a copy of the disk and end before what is proved. Then it says
    /// nothing.
    ///
    /// Otherwise it ends with what is proved. What some member knew as
    /// committed was in the epoch wherever its end was, so it stays. What a
    /// member has behind that may have been discarded, and comes back for
    /// nobody. It may as well have been kept and read, so all of it is lost,
    /// however far it went.
    ///
    /// A member that is silent could prove more. So every one has to report,
    /// also beside a clean tail.
    ///
    /// Voters apply this, so it belongs to the format of the registry.
    ///
    /// # Errors
    ///
    /// The members without a report, in the order given.
    pub fn end(&self, words: &[Word<'_>]) -> Result<ReviewedEnd, Vec<NodeId>> {
        let reports = || words.iter().filter_map(|word| word.tail);
        if self.was_open && reports().count() == self.members {
            return end_of(self.floor, self.members, words);
        }
        let known = reports().map(|tail| tail.committed).max();
        let proved = known.map_or(self.committed, |known| known.max(self.committed));
        let clean = reports().filter(|tail| tail.clean).map(|tail| tail.tail);
        if clean.clone().count() == self.members
            && let Some(end) = clean.min().filter(|end| *end >= proved)
        {
            let end = end.max(self.floor);
            let rest = end.next().and_then(LossRange::unknown_tail);
            return Ok(ReviewedEnd {
                end,
                losses: rest.into_iter().collect(),
            });
        }
        end_within(self.floor, proved, words)
    }
}

// The end by what all members hold together, up to `limit`.
fn end_within(
    floor: Offset,
    limit: Offset,
    words: &[Word<'_>],
) -> Result<ReviewedEnd, Vec<NodeId>> {
    let silent = words.iter().filter(|word| word.tail.is_none());
    let missing: Vec<NodeId> = silent.map(|word| word.node).collect();
    if !missing.is_empty() {
        return Err(missing);
    }
    let counts = OffsetRange::after(floor, limit);
    let reports = words.iter().filter_map(|word| word.tail);
    let held = reports.flat_map(TailReport::held);
    let held = union(held.filter_map(|held| intersect(held, counts?)).collect());
    let end = held.last().map_or(floor, OffsetRange::last);
    let all: Vec<OffsetRange> = OffsetRange::after(floor, end).into_iter().collect();
    let holes = without(&all, &held).into_iter().map(LossRange::bounded);
    let rest = end.next().and_then(LossRange::unknown_tail);
    Ok(ReviewedEnd {
        end,
        losses: holes.chain(rest).collect(),
    })
}

impl TailReport {
    /// What the member holds: its prefix above the floor it knew, and what
    /// it has beyond a hole.
    pub fn held(&self) -> Vec<OffsetRange> {
        let prefix = OffsetRange::after(self.floor, self.tail);
        let all = prefix.into_iter().chain(self.beyond.iter().copied());
        union(all.collect())
    }

    /// Whether all that is held by this report is held by `known` too, but not
    /// the other way. Of two dirty reports of one boot it is the later one
    /// then: what is damaged does not come back.
    pub fn has_less(&self, known: &Self) -> bool {
        let (less, more) = (self.held(), known.held());
        less != more && without(&less, &more).is_empty()
    }
}

impl RegistryView {
    /// What [`EpochView::review`] says of `epoch` in this state. The nodes
    /// that were destroyed before the cluster was recovered are given up, in
    /// addition to those in `gone`.
    ///
    /// # Errors
    ///
    /// Those of [`EpochView::review`].
    pub fn review(
        &self,
        epoch: &EpochView,
        gone: &BTreeSet<NodeId>,
    ) -> Result<ReviewedEnd, Rejected> {
        let gone = gone.union(&self.cluster.destroyed).copied().collect();
        epoch.review(&gone, self.active_generation())
    }
}

impl MemberEvidence {
    /// Whether the process that is `member` reported the tail itself.
    pub fn is_own(&self, member: Incarnation) -> bool {
        self.reported_by == Some(member.boot_slot)
    }

    /// This evidence with `answer` of the same member added, where the epoch
    /// is trimmed through `floor` and the member is proven durable through
    /// `durable`.
    ///
    /// The first fence stays: the refusal is permanent and a repeat adds
    /// nothing. Of the tails that of the latest boot stays, whichever comes
    /// first. An earlier one can say more, where a record was lost since,
    /// and less, where one could not be read for a while. Of two of the same
    /// boot the one that is not clean stays, since a boot that found damage
    /// is never clean again, and of two of those the one with fewer records,
    /// since it can only find more. Whether the answer counts at all is not
    /// looked at: that takes the epoch's members, their boots and the bans.
    ///
    /// A later boot can say that it is clean with less than there was, or
    /// after a dirty tail, as its disk can be a copy from before. That is what
    /// the node has now, so it stands, and [`end_of`] weighs it. It also
    /// stands if it says the same as the member itself did, whose word counts
    /// for more. Otherwise the word of a boot between the two could come late
    /// and pass for the latest.
    ///
    /// # Errors
    ///
    /// [`Rejected::Contradiction`] naming the member, for a tail that cannot
    /// be true, by itself or after the one on record.
    pub fn merged(
        &self,
        floor: Offset,
        durable: Offset,
        answer: &SealAnswer,
    ) -> Result<Self, Rejected> {
        let mut merged = self.clone();
        merged.fence = self.fence.or(Some(answer.fence));
        let Some(said) = &answer.tail else {
            return Ok(merged);
        };
        let member = answer.fence.member;
        let refused = Rejected::Contradiction { node: member.node };
        let boot = Some(answer.fence.answered_by.boot_slot);
        let is_own = |boot| boot == Some(member.boot_slot);
        let proven = if is_own(boot) {
            durable.max(floor)
        } else {
            Offset::ZERO
        };
        let said = sound(floor, proven, said).ok_or(refused.clone())?;
        // Both have to be true, each in its boot, whichever comes first.
        let order = boot.cmp(&self.reported_by);
        let is_true = self.tail.as_ref().is_none_or(|known| match order {
            Ordering::Greater => can_follow(known, is_own(self.reported_by), &said),
            Ordering::Less => can_follow(&said, is_own(boot), known),
            Ordering::Equal => can_be_of_one(known, &said),
        });
        if !is_true {
            return Err(refused);
        }
        let is_later = |known: &TailReport| match order {
            Ordering::Equal => !said.clean && (known.clean || said.has_less(known)),
            _ => order.is_gt(),
        };
        if self.tail.as_ref().is_none_or(is_later) {
            merged.tail = Some(said);
            merged.reported_by = boot;
        }
        Ok(merged)
    }
}

impl EpochView {
    /// Whether the record of this epoch would change if `answer` were
    /// applied on its own.
    ///
    /// A proposal is worth making only for an answer that says something
    /// new, and one refused answer refuses all that are proposed with it.
    /// So each answer is held against the record by itself, and not
    /// against others that wait to be proposed. As for
    /// [`MemberEvidence::merged`], bans and boots are the caller's to look
    /// at.
    ///
    /// # Errors
    ///
    /// Why apply would refuse it: [`Rejected::NotMember`], or
    /// [`Rejected::Contradiction`], which can name another member than the
    /// one that answered, where the answer carries a commit above the clean
    /// tail that the other one reported itself.
    pub fn would_learn(&self, answer: &SealAnswer) -> Result<bool, Rejected> {
        let member = answer.fence.member;
        let Some(at) = self.replicas.iter().position(|known| *known == member) else {
            return Err(Rejected::NotMember { node: member.node });
        };
        let known = self.evidence.members.get(at).cloned().unwrap_or_default();
        let durable = self.durable.get(at).copied().unwrap_or(Offset::ZERO);
        let merged = self.record_with([answer])?.members.swap_remove(at);
        let reported = answer.tail.as_ref().map_or(Offset::ZERO, |t| t.committed);
        // What a report verified or knew as committed is proven for good,
        // also where it adds nothing to the tail on record. Past a fixed
        // end it means nothing.
        let end = self.decision.as_ref().map(|decision| decision.end);
        let within = |proven: Offset| end.map_or(proven, |end| proven.min(end));
        let proven = answer.tail.as_ref().map_or(Offset::ZERO, |t| t.tail);
        let raised = within(proven) > durable || within(reported) > self.committed_prefix;
        Ok(merged != known || raised)
    }

    // What is on record with `answers` added, as apply adds them.
    fn record_with<'a>(
        &self,
        answers: impl IntoIterator<Item = &'a SealAnswer>,
    ) -> Result<Record, Rejected> {
        let mut record = Record {
            members: self.evidence.members.clone(),
            durable: self.durable.clone(),
            committed: self.committed_prefix,
        };
        let count = self.replicas.len();
        record.members.resize_with(count, MemberEvidence::default);
        record.durable.resize(count, Offset::ZERO);
        for answer in answers {
            let member = answer.fence.member;
            let Some(at) = self.replicas.iter().position(|known| *known == member) else {
                return Err(Rejected::NotMember { node: member.node });
            };
            let durable = &mut record.durable[at];
            record.members[at] = record.members[at].merged(self.floor, *durable, answer)?;
            if let Some(tail) = &answer.tail {
                *durable = tail.tail.max(*durable);
                record.committed = record.committed.max(tail.committed);
            }
        }
        // The clean tail of a member itself holds everything that was
        // committed.
        for (known, member) in record.members.iter().zip(&self.replicas) {
            let own = known.tail.as_ref().filter(|_| known.is_own(*member));
            if own.is_some_and(|tail| tail.clean && tail.tail < record.committed) {
                return Err(Rejected::Contradiction { node: member.node });
            }
        }
        Ok(record)
    }

    /// The end that this epoch would get in the generation `active` if
    /// `answers` were put on record now, with the members in `gone` given up.
    ///
    /// # Errors
    ///
    /// Why apply would refuse one of them, as for
    /// [`would_learn`](Self::would_learn), or
    /// [`Rejected::IncompleteEvidence`] with the members that have to report
    /// first.
    pub fn end_with<'a>(
        &self,
        answers: impl IntoIterator<Item = &'a SealAnswer>,
        gone: &BTreeSet<NodeId>,
        active: Option<GenerationId>,
    ) -> Result<ReviewedEnd, Rejected> {
        self.end_by(&self.record_with(answers)?, gone, active)
    }

    // The end by what `record` says of each member.
    fn end_by(
        &self,
        record: &Record,
        gone: &BTreeSet<NodeId>,
        active: Option<GenerationId>,
    ) -> Result<ReviewedEnd, Rejected> {
        let held = self.floor.max(record.committed);
        let known = record.members.iter().zip(&record.durable);
        let members = self.replicas.iter().zip(known);
        let words: Vec<Word<'_>> = members
            .filter(|(member, _)| !gone.contains(&member.node))
            .map(|(member, (known, durable))| Word {
                node: member.node,
                tail: known.tail.as_ref(),
                is_own: known.is_own(*member),
                proven: held.max(*durable),
            })
            .collect();
        let end = if self.is_cut_off(active) {
            let cut_off = CutOff {
                floor: self.floor,
                committed: record.committed,
                was_open: self.was_open(),
                members: self.replicas.len(),
            };
            cut_off.end(&words)
        } else {
            end_of(self.floor, self.replicas.len(), &words)
        };
        end.map_err(|missing| Rejected::IncompleteEvidence { missing })
    }

    /// Whether the generation of this epoch was over before an end of it was
    /// on record, where `active` is the present one. The next generation goes
    /// on from a snapshot, and what the old voters decided after that is
    /// lost. An end of this epoch can be among it.
    pub fn is_cut_off(&self, active: Option<GenerationId>) -> bool {
        self.decision.is_none() && active.is_some_and(|active| active != self.key.generation)
    }

    /// Whether this epoch was open in the state that the generation after its
    /// own began with.
    pub fn was_open(&self) -> bool {
        matches!(
            self.evidence.stop,
            Some(StopEvidence::Recovery { was_open: true, .. })
        )
    }

    /// The end that a forced end would fix from the evidence on record in the
    /// generation `active`, with the members in `gone` given up. No losses
    /// means that a member that is left holds everything. An epoch that is
    /// [cut off](Self::is_cut_off) ends by [`CutOff::end`]. Of a state ask
    /// [`RegistryView::review`], which knows whom else to give up.
    ///
    /// An operator who names the lost members vouches for the rest, so
    /// even beside a clean tail each of those has to have reported.
    ///
    /// # Errors
    ///
    /// [`Rejected::WrongState`] unless the epoch is fenced and has no end
    /// yet. [`Rejected::IncompleteEvidence`] with the members that are
    /// neither in `gone` nor have reported their tail.
    pub fn review(
        &self,
        gone: &BTreeSet<NodeId>,
        active: Option<GenerationId>,
    ) -> Result<ReviewedEnd, Rejected> {
        if self.phase != Phase::Fenced {
            return Err(Rejected::WrongState {
                phase: self.phase,
                version: self.decision.as_ref().map(|decision| decision.version),
            });
        }
        let record = self.record_with([])?;
        let members = self.replicas.iter().zip(&record.members);
        let silent = members.filter(|(_, known)| known.tail.is_none());
        let missing: Vec<NodeId> = silent
            .map(|(member, _)| member.node)
            .filter(|node| !gone.contains(node))
            .collect();
        if !missing.is_empty() {
            return Err(Rejected::IncompleteEvidence { missing });
        }
        self.end_by(&record, gone, active)
    }

    /// The copies that are on record of an epoch whose end is fixed. Any
    /// of them can be gone by now, and there can be others that nobody
    /// told of.
    ///
    /// A member counts with what it holds by its latest report, whatever
    /// the end was fixed from: it can have lost a record since, or be heard
    /// only now. One that never reported may still hold what it once proved
    /// durable. What was copied since is in no report. Nothing that is
    /// trimmed counts.
    pub fn copies(&self) -> Vec<Location> {
        let end = self.decision.as_ref().map(|decision| decision.end);
        let Some(kept) = OffsetRange::after(self.floor, end.unwrap_or(Offset::MAX)) else {
            return Vec::new();
        };
        let mut copies = self.locations.clone();
        for (member, durable) in self.replicas.iter().zip(&self.durable) {
            let node = member.node;
            let known = self.evidence_of(node);
            let held = match known.and_then(|known| known.tail.as_ref()) {
                Some(tail) => tail.held(),
                None => Vec::from_iter(OffsetRange::after(Offset::ZERO, *durable)),
            };
            copies.extend(held.into_iter().map(|range| Location { node, range }));
        }
        copies.retain_mut(|copy| match intersect(copy.range, kept) {
            Some(range) => {
                copy.range = range;
                true
            }
            None => false,
        });
        copies
    }

    /// The nodes that may still hold a record of `range`, by the
    /// [`copies`](Self::copies) on record. All of them have to be named as
    /// gone before the range can be declared lost.
    pub fn may_hold(&self, range: OffsetRange) -> BTreeSet<NodeId> {
        let copies = self.copies().into_iter();
        copies
            .filter(|copy| intersect(copy.range, range).is_some())
            .map(|copy| copy.node)
            .collect()
    }
}

// What is on record of the members of an epoch, in their order.
struct Record {
    members: Vec<MemberEvidence>,
    durable: Vec<Offset>,
    committed: Offset,
}

// `said` with its ranges joined, or `None` where it cannot be true of a store
// that holds all through `proven`, in an epoch that is trimmed through `floor`.
fn sound(floor: Offset, proven: Offset, said: &TailReport) -> Option<TailReport> {
    let mut above: Vec<OffsetRange> = Vec::new();
    above.extend(&said.beyond);
    above.extend(&said.unavailable);
    above.sort_unstable();
    let disjoint = above
        .windows(2)
        .all(|pair| pair[0].last() < pair[1].first());
    let above_tail = above.iter().all(|range| range.first() > said.tail);
    // A range that touches the tail would have extended it.
    let after_hole = said
        .beyond
        .iter()
        .all(|range| Some(range.first()) > said.tail.next());
    // A store learns of a floor from the registry, so it knows none that is
    // not on record. A report that starts above that lacks records it
    // should hold.
    let from_floor = said.floor <= floor.min(said.tail);
    let sized = (said.tail == said.floor) == (said.retained_bytes == 0);
    // Stores accept no hole, so a clean tail has nothing above it, and it
    // cannot end below what is held for certain.
    let whole = !said.clean || (above.is_empty() && proven <= said.tail);
    (disjoint && above_tail && after_hole && from_floor && sized && whole).then(|| TailReport {
        beyond: union(said.beyond.clone()),
        unavailable: union(said.unavailable.clone()),
        ..said.clone()
    })
}

// Whether a later boot of a member can have said this after an `earlier` one,
// which was the member itself if `is_own`.
//
// A fenced member accepts nothing more, so no later boot has more than a clean
// tail of the member. It can have less, on a damaged disk or on a copy of it,
// and be clean on a copy where the member was not. A copy holds nobody to what
// it said before.
fn can_follow(earlier: &TailReport, is_own: bool, later: &TailReport) -> bool {
    !(is_own && earlier.clean) || last_held(later) <= earlier.tail
}

// Whether one boot can have said both, in whichever order they come.
//
// One that was clean has no more after that, but it can come to lack what is
// trimmed since. Its tail is then the floor.
fn can_be_of_one(one: &TailReport, other: &TailReport) -> bool {
    match (one.clean, other.clean) {
        (true, true) => one.tail == other.tail,
        (true, false) => last_held(other) <= one.tail.max(other.floor),
        (false, true) => last_held(one) <= other.tail.max(one.floor),
        (false, false) => true,
    }
}

// A copy from before a trim has records that nobody else lists any more. So
// what a clean tail is held against is the last record and not all of them.
fn last_held(said: &TailReport) -> Offset {
    let beyond = said.beyond.last();
    beyond.map_or(said.tail, |range| range.last())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::id::{ClusterId, Epoch, EpochKey, Incarnation, ShardId, Slot};
    use crate::registry::{ClusterView, Decision, EpochEvidence, FenceReceipt, Settings};

    fn offset(value: u64) -> Offset {
        Offset::new(value).expect("offset")
    }

    fn range(first: u64, last: u64) -> OffsetRange {
        OffsetRange::new(offset(first), offset(last)).expect("range")
    }

    fn key() -> EpochKey {
        EpochKey {
            generation: GenerationId([1; 16]),
            shard: ShardId(0),
            epoch: Epoch::new(1).expect("epoch"),
        }
    }

    fn boot(node: u64, slot: u64) -> Incarnation {
        Incarnation {
            generation: GenerationId([1; 16]),
            node: NodeId(node),
            boot_slot: Slot(slot),
        }
    }

    // Of an epoch that was superseded before.
    fn cut_off(floor: u64, committed: u64, members: usize) -> CutOff {
        CutOff {
            floor: offset(floor),
            committed: offset(committed),
            was_open: false,
            members,
        }
    }

    // A state in which `generation` is active, with `destroyed` gone.
    fn state(generation: GenerationId, destroyed: &[u64]) -> RegistryView {
        let cluster = ClusterView {
            cluster_id: ClusterId([1; 16]),
            cluster_version: 1,
            generations: vec![generation],
            begins: vec![Slot(1)],
            destroyed: destroyed.iter().copied().map(NodeId).collect(),
            admins_only: false,
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: Vec::new(),
            elected: Slot(1),
            change: None,
            rebalance: None,
        };
        RegistryView {
            applied: Slot(20),
            time_ms: 0,
            tick_seq: 0,
            cluster: Arc::new(cluster),
            nodes: Arc::default(),
            keys: Arc::default(),
            tokens: Arc::default(),
            shards: Vec::new(),
        }
    }

    fn report(clean: bool, tail: u64) -> TailReport {
        TailReport {
            clean,
            floor: Offset::ZERO,
            tail: offset(tail),
            beyond: Vec::new(),
            unavailable: Vec::new(),
            committed: Offset::ZERO,
            retained_bytes: 100 * tail,
            newest_ms: 0,
        }
    }

    // What `node` answers, which was assigned at slot `node`.
    fn answer(node: u64, tail: Option<TailReport>) -> SealAnswer {
        SealAnswer {
            fence: FenceReceipt {
                key: key(),
                member: boot(node, node),
                answered_by: boot(node, node),
                applied: Slot(20),
            },
            tail,
        }
    }

    // The same from a later boot of the node, at `slot`.
    fn answer_of(node: u64, slot: u64, tail: TailReport) -> SealAnswer {
        let mut answer = answer(node, Some(tail));
        answer.fence.answered_by = boot(node, slot);
        answer
    }

    // A fenced epoch of nodes 1 to 3 with these answers on record.
    fn fenced(answers: &[SealAnswer]) -> EpochView {
        let mut members = vec![MemberEvidence::default(); 3];
        for answer in answers {
            let at = answer.fence.member.node.0 as usize - 1;
            members[at] = members[at]
                .merged(Offset::ZERO, Offset::ZERO, answer)
                .expect("no contradiction");
        }
        let tail = |known: &MemberEvidence| known.tail.as_ref().map_or(Offset::ZERO, |t| t.tail);
        EpochView {
            key: key(),
            sequencer: boot(1, 1),
            replicas: (1..=3).map(|node| boot(node, node)).collect(),
            dedup_window_ms: 0,
            created: Slot(8),
            floor: Offset::ZERO,
            superseded: Some(Slot(9)),
            phase: Phase::Fenced,
            last_transition_ms: 0,
            fenced: Vec::new(),
            committed_prefix: Offset::ZERO,
            durable: members.iter().map(tail).collect(),
            decision: None,
            stopped: false,
            recovered: None,
            locations: Vec::new(),
            lacking: Vec::new(),
            evidence: Arc::new(EpochEvidence {
                members,
                ..EpochEvidence::default()
            }),
        }
    }

    // What the first members say, each of them itself.
    fn words<'a>(tails: impl IntoIterator<Item = Option<&'a TailReport>>) -> Vec<Word<'a>> {
        let numbered = (1..).map(NodeId).zip(tails);
        let own = numbered.map(|(node, tail)| Word {
            node,
            tail,
            is_own: true,
            proven: Offset::ZERO,
        });
        own.collect()
    }

    fn kept(end: u64) -> ReviewedEnd {
        ReviewedEnd {
            end: offset(end),
            losses: Vec::new(),
        }
    }

    fn lost_after(end: u64) -> ReviewedEnd {
        ReviewedEnd {
            end: offset(end),
            losses: vec![LossRange::unknown_tail(offset(end + 1)).expect("tail")],
        }
    }

    #[test]
    fn an_end_is_the_lowest_clean_tail_or_the_longest_of_all() {
        let (clean5, clean7) = (report(true, 5), report(true, 7));
        let (dirty4, dirty9) = (report(false, 4), report(false, 9));
        let nodes = |tails: [Option<&TailReport>; 3]| end_of(Offset::ZERO, 3, &words(tails));
        // A clean tail holds everything that was accepted, so nothing is
        // lost, whatever the others hold or do not say.
        assert_eq!(nodes([Some(&clean7), Some(&clean5), None]), Ok(kept(5)));
        assert_eq!(
            nodes([Some(&dirty4), Some(&dirty9), Some(&dirty4)]),
            Ok(lost_after(9))
        );
        assert_eq!(
            nodes([None, Some(&dirty9), None]),
            Err(vec![NodeId(1), NodeId(3)])
        );
        assert_eq!(end_of(Offset::ZERO, 3, &[]), Ok(lost_after(0)));
    }

    #[test]
    fn a_clean_tail_that_can_be_of_a_copy_takes_another_one() {
        let (clean0, clean5, clean7) = (report(true, 0), report(true, 5), report(true, 7));
        let (dirty4, dirty9) = (report(false, 4), report(false, 9));
        let end = |members, said: &[(bool, Option<&TailReport>)]| {
            let mut words = words(said.iter().map(|(_, tail)| *tail));
            for (word, (is_own, _)) in words.iter_mut().zip(said) {
                word.is_own = *is_own;
            }
            end_of(Offset::ZERO, members, &words)
        };
        let (own, later) = (true, false);
        // The word of a member itself counts, whatever a copy says.
        let said = [(later, Some(&clean0)), (own, Some(&clean7)), (own, None)];
        assert_eq!(end(3, &said), Ok(kept(7)));
        let said = [
            (later, Some(&clean0)),
            (own, Some(&clean7)),
            (own, Some(&clean5)),
        ];
        assert_eq!(end(3, &said), Ok(kept(5)));
        // One alone waits for the others.
        for clean in [&clean0, &clean5] {
            let said = [(later, Some(clean)), (own, None), (later, Some(&dirty9))];
            assert_eq!(end(3, &said), Err(vec![NodeId(2)]));
        }
        // Of two one is no copy, and that is the higher at the least.
        let mut said = [
            (later, Some(&clean5)),
            (later, None),
            (later, Some(&clean7)),
        ];
        assert_eq!(end(3, &said), Ok(kept(7)));
        // With a third the lowest but one is enough, in whatever order.
        said[1].1 = Some(&clean0);
        assert_eq!(end(3, &said), Ok(kept(5)));
        said[1].1 = Some(&clean5);
        assert_eq!(end(3, &said), Ok(kept(5)));
        let said = [(later, Some(&clean0)), (later, Some(&clean0))];
        assert_eq!(end(2, &said), Ok(kept(0)));
        // If the others have crashed it is put together, and can lack some.
        let said = [
            (later, Some(&clean5)),
            (own, Some(&dirty9)),
            (later, Some(&dirty4)),
        ];
        assert_eq!(end(3, &said), Ok(lost_after(9)));
        let said = [(later, Some(&clean5)), (later, Some(&dirty4))];
        assert_eq!(end(2, &said), Ok(lost_after(5)));
        // The other member is given up, so nobody can say what it had.
        assert_eq!(end(2, &said[..1]), Ok(lost_after(5)));
        // There never was another.
        assert_eq!(end(1, &said[..1]), Ok(kept(5)));
    }

    #[test]
    fn a_tail_below_what_is_proven_is_of_a_copy_and_does_not_count() {
        let (clean3, clean7) = (report(true, 3), report(true, 7));
        let dirty4 = report(false, 4);
        let end = |members, proven, tails: &[Option<&TailReport>]| {
            let mut words = words(tails.iter().copied());
            for word in &mut words {
                word.is_own = false;
                word.proven = offset(proven);
            }
            end_of(Offset::ZERO, members, &words)
        };
        let two = [Some(&clean3), Some(&clean7), None];
        assert_eq!(end(3, 3, &two), Ok(kept(7)));
        // The other one alone can be of a copy as well.
        assert_eq!(end(3, 4, &two), Err(vec![NodeId(3)]));
        let three = [Some(&clean7), Some(&clean3), Some(&clean3)];
        assert_eq!(end(3, 3, &three), Ok(kept(3)));
        assert_eq!(end(3, 4, &three), Ok(lost_after(7)));
        let three = [Some(&clean7), Some(&clean3), Some(&clean7)];
        assert_eq!(end(3, 4, &three), Ok(kept(7)));
        assert_eq!(end(2, 4, &two[..2]), Ok(lost_after(7)));
        // Neither has what there was, so somebody else has to say it.
        assert_eq!(end(3, 8, &two), Err(vec![NodeId(3)]));
        let all = [Some(&clean3), Some(&clean7), Some(&dirty4)];
        assert_eq!(end(3, 8, &all), Ok(lost_after(7)));
        assert_eq!(end(1, 4, &[Some(&clean3)]), Ok(lost_after(3)));
    }

    #[test]
    fn a_copy_that_is_known_as_one_is_not_among_the_two() {
        let (copy, other) = (report(true, 6), report(true, 5));
        let more = report(true, 7);
        let end = |proven, others: &[&TailReport]| {
            let tails = std::iter::once(&copy).chain(others.iter().copied());
            let mut words = words(tails.map(Some));
            for word in &mut words {
                word.is_own = false;
            }
            words[0].proven = offset(proven);
            end_of(Offset::ZERO, 3, &words)
        };
        assert_eq!(end(6, &[&other]), Ok(kept(6)));
        // The third is given up. What is left is put together.
        assert_eq!(end(7, &[&other]), Ok(lost_after(6)));
        assert_eq!(end(6, &[&other, &more]), Ok(kept(6)));
        assert_eq!(end(7, &[&other, &more]), Ok(kept(7)));
    }

    #[test]
    fn after_its_generation_an_epoch_ends_with_what_is_known_as_committed() {
        let knows = |clean, tail, committed| TailReport {
            committed: offset(committed),
            ..report(clean, tail)
        };
        let nodes = |floor, committed, tails: [Option<&TailReport>; 3]| {
            // A fourth member was destroyed.
            cut_off(floor, committed, 4).end(&words(tails))
        };
        // All that are left have five, clean, and one heard that three were
        // committed. The end can have been anywhere from there on.
        let (clean, heard) = (knows(true, 5, 2), knows(true, 5, 3));
        let all = [Some(&clean), Some(&heard), Some(&clean)];
        assert_eq!(nodes(0, 0, all), Ok(lost_after(3)));
        // The registry can have heard more than any of them.
        assert_eq!(nodes(0, 4, all), Ok(lost_after(4)));
        // One that is silent may have heard more as well.
        let one = [None, Some(&heard), Some(&clean)];
        assert_eq!(nodes(0, 0, one), Err(vec![NodeId(1)]));
        // What was committed and is on no disk any more is lost with the
        // rest, in the middle or at the end.
        let mut holed = knows(false, 1, 4);
        holed.beyond = vec![range(3, 5)];
        let short = knows(false, 1, 1);
        let found = nodes(0, 0, [Some(&holed), Some(&short), Some(&short)]);
        let rest = LossRange::unknown_tail(offset(5)).expect("tail");
        let hole = LossRange::bounded(range(2, 2));
        let losses = vec![hole, rest];
        let end = offset(4);
        assert_eq!(found, Ok(ReviewedEnd { end, losses }));
        let found = nodes(0, 4, [Some(&short); 3]);
        assert_eq!(found, Ok(lost_after(1)));
        // What is trimmed is not lost, and nobody has to hold it.
        assert_eq!(nodes(3, 3, all), Ok(lost_after(3)));
        assert_eq!(nodes(4, 3, all), Ok(lost_after(4)));
        assert_eq!(cut_off(2, 9, 1).end(&[]), Ok(lost_after(2)));
        // One of the clean ones is a copy and ends before what is proved. The
        // others have that.
        let (short, whole) = (knows(true, 2, 0), knows(true, 5, 3));
        let known = cut_off(0, 0, 3);
        let end = known.end(&words([Some(&short), Some(&whole), Some(&whole)]));
        assert_eq!(end, Ok(lost_after(3)));
        // An epoch that was open is no exception.
        let two = words([Some(&clean), Some(&heard)]);
        let mut opened = cut_off(0, 0, 3);
        opened.was_open = true;
        assert_eq!(opened.end(&two), Ok(lost_after(3)));
    }

    #[test]
    fn after_its_generation_an_epoch_keeps_what_all_its_members_hold() {
        let knows = |clean, tail| TailReport {
            committed: offset(3),
            ..report(clean, tail)
        };
        let (nine, seven, eight) = (knows(true, 9), knows(true, 7), knows(true, 8));
        let end = |was_open, floor, tails: [Option<&TailReport>; 3]| {
            let known = CutOff {
                was_open,
                ..cut_off(floor, 0, 3)
            };
            known.end(&words(tails))
        };
        let all = [Some(&nine), Some(&seven), Some(&eight)];
        assert_eq!(end(true, 0, all), Ok(kept(7)));
        // If it was superseded, somebody may have read the eighth.
        assert_eq!(end(false, 0, all), Ok(lost_after(7)));
        // What is trimmed stays so.
        assert_eq!(end(true, 8, all), Ok(kept(8)));
        assert_eq!(end(false, 8, all), Ok(lost_after(8)));
        // One that crashed. The others settle it, if no end was fixed.
        let dirty = knows(false, 7);
        let crashed = [Some(&nine), Some(&dirty), Some(&eight)];
        assert_eq!(end(true, 0, crashed), Ok(kept(8)));
        assert_eq!(end(false, 0, crashed), Ok(lost_after(3)));
        // All of them did, as when the power goes: what one of them holds
        // is kept, and there can have been more.
        let (more, less) = (knows(false, 9), knows(false, 4));
        let crashed = [Some(&more), Some(&dirty), Some(&less)];
        assert_eq!(end(true, 0, crashed), Ok(lost_after(9)));
        assert_eq!(end(false, 0, crashed), Ok(lost_after(3)));
        // One that says nothing may know better.
        for was_open in [true, false] {
            for other in [&eight, &dirty] {
                let found = end(was_open, 0, [Some(&nine), None, Some(other)]);
                assert_eq!(found, Err(vec![NodeId(2)]));
            }
        }
    }

    #[test]
    fn what_the_members_hold_is_put_together() {
        // Four records. Each member lacks some, and reports what it has
        // beyond the first hole.
        let holds = |tail: u64, beyond: &[(u64, u64)]| {
            let mut report = report(false, tail);
            report.beyond = beyond.iter().map(|(a, b)| range(*a, *b)).collect();
            report
        };
        let end = |reports: [TailReport; 3]| {
            end_of(Offset::ZERO, 3, &words(reports.iter().map(Some))).expect("all have reported")
        };
        let without = |lost: &[(u64, u64)], last: u64| {
            let rest = LossRange::unknown_tail(offset(last + 1)).expect("tail");
            let holes = lost.iter().map(|(a, b)| LossRange::bounded(range(*a, *b)));
            ReviewedEnd {
                end: offset(last),
                losses: holes.chain([rest]).collect(),
            }
        };
        // Another record is damaged on each disk: nothing is lost.
        let one_each = [
            holds(0, &[(2, 4)]),
            holds(1, &[(3, 4)]),
            holds(2, &[(4, 4)]),
        ];
        assert_eq!(end(one_each), without(&[], 4));
        // Nobody has the first. The others are kept, and it is a gap.
        let same = || holds(0, &[(2, 4)]);
        assert_eq!(end([same(), same(), same()]), without(&[(1, 1)], 4));
        // Two holes, and copies of different length.
        let mixed = [holds(1, &[(4, 4)]), holds(0, &[]), holds(1, &[(7, 9)])];
        assert_eq!(end(mixed), without(&[(2, 3), (5, 6)], 9));
        // A clean tail is the end whatever the others have beside it.
        let clean = [report(true, 2), holds(0, &[(2, 4)]), holds(1, &[(3, 4)])];
        assert_eq!(end(clean), kept(2));
    }

    #[test]
    fn the_report_of_the_latest_boot_counts_whichever_comes_first() {
        // The first boot held eight records. The second could not read the
        // last four, and names none as lost. The third reads them again,
        // but for the sixth.
        let mut holed = report(false, 5);
        holed.beyond = vec![range(7, 8)];
        holed.unavailable = vec![range(6, 6)];
        let said = [report(false, 8), report(false, 4), holed];
        let orders = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        for order in orders {
            let mut known = MemberEvidence::default();
            let mut latest = 0;
            // Each of them comes a second time.
            for at in order.into_iter().chain(order) {
                let boot = at as u64 + 1;
                known = known
                    .merged(
                        Offset::ZERO,
                        Offset::ZERO,
                        &answer_of(1, boot, said[at].clone()),
                    )
                    .expect("no contradiction");
                latest = latest.max(at);
                assert_eq!(known.tail.as_ref(), Some(&said[latest]), "{order:?}");
                assert_eq!(known.reported_by, Some(Slot(latest as u64 + 1)));
            }
        }
        // A boot that has found damage is never clean again, and what it
        // finds later is more of it. So whichever of its words comes first,
        // the one with the least stays.
        let holed = |holes: &[u64]| {
            let mut said = report(false, holes[0] - 1);
            said.unavailable = holes.iter().map(|at| range(*at, *at)).collect();
            let above = [range(holes[0] + 1, 8)];
            said.beyond = without(&above, &said.unavailable);
            said
        };
        let (whole, one, two) = (report(true, 8), holed(&[4]), holed(&[4, 6]));
        let least = holed(&[2, 4, 6]);
        for (said, stays) in [
            ([&whole, &one], &one),
            ([&one, &whole], &one),
            ([&one, &two], &two),
            ([&two, &one], &two),
            ([&least, &two], &least),
            ([&two, &least], &least),
        ] {
            let both = said.iter().fold(MemberEvidence::default(), |known, said| {
                let answer = answer_of(1, 5, (*said).clone());
                let merged = known.merged(Offset::ZERO, Offset::ZERO, &answer);
                merged.expect("no contradiction")
            });
            assert_eq!(both.tail.as_ref(), Some(stays));
            assert_eq!(both.reported_by, Some(Slot(5)));
        }
        // The fence of the first answer stays, and one without a tail takes
        // none away and is no report.
        let mut fence = answer(1, None);
        fence.fence.answered_by = boot(1, 15);
        let known = MemberEvidence::default()
            .merged(Offset::ZERO, Offset::ZERO, &answer_of(1, 5, one))
            .expect("the first");
        assert_eq!(known.merged(Offset::ZERO, Offset::ZERO, &fence), Ok(known));
        let fenced = MemberEvidence::default().merged(Offset::ZERO, Offset::ZERO, &fence);
        let expected = MemberEvidence {
            fence: Some(fence.fence),
            ..MemberEvidence::default()
        };
        assert_eq!(fenced, Ok(expected));
    }

    #[test]
    fn a_later_boot_cannot_have_more_than_the_clean_tail_of_the_member() {
        let refused = Err(Rejected::Contradiction { node: NodeId(1) });
        // What a boot of the first member said, and then another. Its own is
        // the first.
        let (own, later) = (1, 5);
        let after = |(first, known): (u64, TailReport), (second, said): (u64, TailReport)| {
            MemberEvidence::default()
                .merged(Offset::ZERO, Offset::ZERO, &answer_of(1, first, known))
                .expect("the first")
                .merged(Offset::ZERO, Offset::ZERO, &answer_of(1, second, said))
        };
        let tail = |merged: Result<MemberEvidence, Rejected>| {
            merged.expect("no contradiction").tail.expect("a tail")
        };
        let mut above = report(false, 8);
        above.beyond = vec![range(10, 12)];
        for said in [report(true, 9), report(false, 9), above] {
            let known = (own, report(true, 8));
            assert_eq!(after(known, (later, said)), refused);
        }
        for said in [report(false, 8), report(false, 6)] {
            let known = (own, report(true, 8));
            assert_eq!(tail(after(known, (later, said.clone()))), said);
        }
        // What an earlier boot said was true then: that it was clean, or
        // held more, is no contradiction to a dirty tail.
        for said in [report(true, 8), report(false, 9)] {
            for boot in [own, 4] {
                let known = (later, report(false, 6));
                assert_eq!(tail(after(known, (boot, said.clone()))), report(false, 6));
            }
        }
        // But none has more than the member itself, also where that report
        // comes late.
        let known = (later, report(true, 6));
        assert_eq!(after(known, (own, report(true, 5))), refused);
        let known = (later, report(false, 9));
        assert_eq!(after(known, (own, report(true, 8))), refused);
        // Two reports of one boot may come in either order. The one that is
        // not clean stays, and no order makes these two true.
        for boot in [own, later] {
            let whole = || (boot, report(true, 8));
            for said in [report(true, 9), report(true, 7), report(false, 9)] {
                assert_eq!(after(whole(), (boot, said.clone())), refused);
                assert_eq!(after((boot, said), whole()), refused);
            }
            let damaged = || (boot, report(false, 6));
            assert_eq!(tail(after(whole(), damaged())), report(false, 6));
            assert_eq!(tail(after(damaged(), whole())), report(false, 6));
        }
        // A clean tail below what the member proved durable is none.
        let short = answer(1, Some(report(true, 3)));
        assert_eq!(
            MemberEvidence::default().merged(Offset::ZERO, offset(4), &short),
            refused
        );
    }

    #[test]
    fn a_later_boot_on_a_copy_of_the_disk_is_not_refused() {
        let after = |first: &SealAnswer, second: &SealAnswer| {
            MemberEvidence::default()
                .merged(Offset::ZERO, Offset::ZERO, first)
                .and_then(|known| known.merged(Offset::ZERO, Offset::ZERO, second))
                .expect("no contradiction")
        };
        let short = |clean| answer_of(1, 5, report(clean, 3));
        // It says less than the member itself did, or is clean where the disk
        // was not any more. Either way that is what the node has now, whichever
        // comes first.
        for before in [report(true, 8), report(false, 6)] {
            let own = answer(1, Some(before));
            for clean in [true, false] {
                for said in [after(&own, &short(clean)), after(&short(clean), &own)] {
                    assert_eq!(said.reported_by, Some(Slot(5)));
                    assert_eq!(said.tail, Some(report(clean, 3)));
                }
            }
        }
        // When its own disk is back, that counts.
        for clean in [true, false] {
            let back = answer_of(1, 6, report(clean, 8));
            for said in [after(&short(true), &back), after(&back, &short(true))] {
                assert_eq!(said.reported_by, Some(Slot(6)));
                assert_eq!(said.tail, Some(report(clean, 8)));
            }
        }
        // It can be from before a trim that the member knew of.
        let mut trimmed = report(true, 8);
        trimmed.floor = offset(5);
        let trimmed = answer(1, Some(trimmed));
        for clean in [true, false] {
            let said = MemberEvidence::default()
                .merged(offset(5), Offset::ZERO, &trimmed)
                .and_then(|known| known.merged(offset(5), Offset::ZERO, &short(clean)));
            let said = said.expect("no contradiction");
            assert_eq!(said.tail, Some(report(clean, 3)));
        }
        // It can end before what is proven, and stays on record as it is.
        let known = MemberEvidence::default().merged(offset(4), offset(6), &short(true));
        assert_eq!(known.expect("no contradiction").tail, Some(report(true, 3)));
    }

    #[test]
    fn a_commit_above_the_tail_of_a_copy_leaves_the_end_to_the_others() {
        let short = answer_of(1, 5, report(true, 3));
        let mut heard = report(true, 5);
        heard.committed = offset(4);
        let none = BTreeSet::new();
        let active = Some(key().generation);
        let third = Rejected::IncompleteEvidence {
            missing: vec![NodeId(3)],
        };
        // The word of the other member itself is enough. A later process of
        // its node is one of two, and the copy is not the second.
        for (boot, expected) in [(2, Ok(kept(5))), (6, Err(third))] {
            let heard = answer_of(2, boot, heard.clone());
            for said in [[&short, &heard], [&heard, &short]] {
                let epoch = fenced(&[said[0].clone()]);
                assert_eq!(epoch.would_learn(said[1]), Ok(true));
                assert_eq!(epoch.end_with(said, &none, active), expected);
            }
        }
        // One alone says no end, and the member itself cannot have said that.
        let epoch = fenced(&[short]);
        let missing = vec![NodeId(2), NodeId(3)];
        assert_eq!(
            epoch.end_with([], &none, active),
            Err(Rejected::IncompleteEvidence { missing })
        );
        let epoch = fenced(&[answer(1, Some(report(true, 3)))]);
        let heard = answer(2, Some(heard));
        let refused = Rejected::Contradiction { node: NodeId(1) };
        assert_eq!(epoch.would_learn(&heard), Err(refused.clone()));
        assert_eq!(epoch.end_with([&heard], &none, active), Err(refused));
    }

    #[test]
    fn two_words_of_later_boots_say_no_end_below_what_is_proven() {
        let clean = |node, boot, tail| answer_of(node, boot, report(true, tail));
        let end = |edit: fn(&mut EpochView), said: &[SealAnswer]| {
            let mut epoch = fenced(&[]);
            epoch.durable = Vec::new();
            edit(&mut epoch);
            epoch.end_with(said, &BTreeSet::new(), Some(key().generation))
        };
        let two = [clean(1, 5, 3), clean(2, 5, 5)];
        assert_eq!(end(|_| (), &two), Ok(kept(5)));
        let third = Err(Rejected::IncompleteEvidence {
            missing: vec![NodeId(3)],
        });
        // What is committed or trimmed was held by all of them.
        assert_eq!(end(|epoch| epoch.committed_prefix = offset(6), &two), third);
        for floor in [5, 6] {
            let edit: fn(&mut EpochView) = match floor {
                5 => |epoch| epoch.floor = offset(5),
                _ => |epoch| epoch.floor = offset(6),
            };
            assert_eq!(end(edit, &two), third);
        }
        // What a member proved durable was held by that one, which has a copy
        // now if it ends before that. The other one can have one too.
        let durable = |epoch: &mut EpochView| epoch.durable = vec![offset(0), offset(6)];
        assert_eq!(end(durable, &two), third);
        // An earlier word of the same node proves it too.
        let mut said = vec![two[0].clone(), clean(2, 4, 6), two[1].clone()];
        assert_eq!(end(|_| (), &said), third);
        // Of two that are not known to have one, one has none.
        said.push(clean(3, 5, 4));
        assert_eq!(end(|_| (), &said), Ok(kept(4)));
    }

    #[test]
    fn the_latest_boot_has_the_word_in_whatever_order_they_come() {
        // The member itself, a copy of its disk, and its disk again.
        let own = answer(1, Some(report(true, 5)));
        let copy = answer_of(1, 5, report(true, 2));
        let back = answer_of(1, 6, report(true, 5));
        for said in [
            [&own, &copy, &back],
            [&own, &back, &copy],
            [&copy, &own, &back],
            [&copy, &back, &own],
            [&back, &own, &copy],
            [&back, &copy, &own],
        ] {
            let epoch = fenced(&said.map(Clone::clone));
            let known = &epoch.evidence.members[0];
            assert_eq!(known.reported_by, Some(Slot(6)));
            assert_eq!(known.tail, Some(report(true, 5)));
        }
        // By itself the member says the end, and a later boot waits.
        let none = BTreeSet::new();
        let end =
            |answers: &[SealAnswer]| fenced(answers).end_with([], &none, Some(key().generation));
        assert_eq!(end(std::slice::from_ref(&own)), Ok(kept(5)));
        let missing = vec![NodeId(2), NodeId(3)];
        assert_eq!(
            end(&[own, back]),
            Err(Rejected::IncompleteEvidence { missing })
        );
    }

    #[test]
    fn a_boot_that_was_clean_can_lack_what_is_trimmed_since() {
        let clean = answer_of(1, 5, report(true, 1));
        let after = |floor: u64, tail: u64| {
            let mut said = report(false, tail);
            said.floor = offset(floor);
            said.retained_bytes = u64::from(tail > floor);
            let said = answer_of(1, 5, said);
            let merged = |first, second| {
                let known = MemberEvidence::default().merged(offset(floor), Offset::ZERO, first)?;
                known.merged(offset(floor), Offset::ZERO, second)
            };
            let (one, other) = (merged(&clean, &said), merged(&said, &clean));
            assert_eq!(one.is_ok(), other.is_ok());
            one.is_ok()
        };
        assert!(after(3, 3));
        // It got nothing above that.
        assert!(!after(3, 4));
        assert!(!after(0, 3));
    }

    #[test]
    fn a_report_must_be_true_of_itself() {
        let refused = |edit: fn(&mut TailReport)| {
            let mut tail = report(false, 4);
            edit(&mut tail);
            let merged = MemberEvidence::default().merged(
                Offset::ZERO,
                Offset::ZERO,
                &answer(1, Some(tail)),
            );
            assert_eq!(merged, Err(Rejected::Contradiction { node: NodeId(1) }));
        };
        // A range that touches the tail, overlapping ones, one below the
        // tail, a floor nobody trimmed to, and a size without records.
        refused(|tail| tail.beyond = vec![range(5, 6)]);
        refused(|tail| {
            tail.beyond = vec![range(7, 9)];
            tail.unavailable = vec![range(9, 10)];
        });
        refused(|tail| tail.unavailable = vec![range(3, 3)]);
        refused(|tail| tail.floor = offset(1));
        refused(|tail| tail.tail = Offset::ZERO);
        refused(|tail| {
            tail.clean = true;
            tail.unavailable = vec![range(5, 6)];
        });
    }

    #[test]
    fn what_is_trimmed_is_neither_held_nor_lost() {
        let floor = offset(10);
        let holds = |from: u64, tail: u64, beyond: &[(u64, u64)]| {
            let mut report = report(false, tail);
            report.floor = offset(from);
            report.retained_bytes = 100 * (tail - from);
            report.beyond = beyond.iter().map(|(a, b)| range(*a, *b)).collect();
            report
        };
        let end = |reports: &[TailReport]| {
            end_of(floor, 3, &words(reports.iter().map(Some))).expect("all have reported")
        };
        // Damage below the floor, seen by a member that did not know of the
        // floor, is no hole. Neither is what the one that knew does not tell.
        let enough = [holds(0, 3, &[(8, 20)]), holds(10, 15, &[])];
        assert_eq!(end(&enough), lost_after(20));
        // Nobody has the first record above it.
        let holed = [holds(0, 3, &[(12, 20)]), holds(10, 10, &[(13, 14)])];
        let mut expected = lost_after(20);
        expected.losses.insert(0, LossRange::bounded(range(11, 11)));
        assert_eq!(end(&holed), expected);
        // With nothing left above it the loss begins right after it, also
        // where nobody can be asked.
        assert_eq!(end(&[holds(0, 3, &[]), holds(4, 9, &[])]), lost_after(10));
        assert_eq!(end(&[]), lost_after(10));
        assert_eq!(end(&[report(true, 10)]), kept(10));
    }

    #[test]
    fn a_store_knows_no_floor_that_is_not_on_record() {
        let merged = |floor: u64, report: TailReport| {
            MemberEvidence::default().merged(offset(floor), Offset::ZERO, &answer(1, Some(report)))
        };
        let told = |from: u64, tail: u64, bytes: u64| {
            let mut report = report(true, tail);
            report.floor = offset(from);
            report.retained_bytes = bytes;
            report
        };
        for (floor, from, tail, bytes) in [(10, 10, 10, 0), (10, 4, 12, 7), (10, 0, 12, 900)] {
            let merged = merged(floor, told(from, tail, bytes));
            assert!(merged.is_ok(), "{floor} {from} {tail} {bytes}: {merged:?}");
        }
        // One ahead of the registry, a tail below the floor, and a size that
        // cannot be.
        for (floor, from, tail, bytes) in [
            (9, 10, 12, 200),
            (10, 10, 9, 100),
            (10, 10, 10, 1),
            (10, 4, 12, 0),
        ] {
            let refused = Err(Rejected::Contradiction { node: NodeId(1) });
            assert_eq!(merged(floor, told(from, tail, bytes)), refused);
        }
        // Every member held what is trimmed. One whose records are damaged
        // there may end before it, but none that is clean does.
        let mut short = told(0, 5, 500);
        let refused = Err(Rejected::Contradiction { node: NodeId(1) });
        assert_eq!(merged(10, short.clone()), refused);
        short.clean = false;
        assert!(merged(10, short).is_ok());
        // A later boot tells of less, as the floor has risen since.
        let known = merged(10, told(0, 12, 900)).expect("the first");
        let mut later = told(10, 12, 200);
        later.clean = false;
        let known = known.merged(offset(10), Offset::ZERO, &answer_of(1, 15, later.clone()));
        assert_eq!(known.expect("it follows").tail, Some(later));
    }

    #[test]
    fn a_copy_of_what_is_trimmed_does_not_count() {
        let mut epoch = fenced(&[answer(1, Some(report(false, 9)))]);
        epoch.durable[2] = offset(4);
        epoch.locations = vec![
            Location {
                node: NodeId(4),
                range: range(2, 6),
            },
            Location {
                node: NodeId(5),
                range: range(1, 5),
            },
        ];
        epoch.floor = offset(5);
        let copy = |node, first, last| Location {
            node: NodeId(node),
            range: range(first, last),
        };
        assert_eq!(epoch.copies(), [copy(4, 6, 6), copy(1, 6, 9)]);
        assert_eq!(epoch.may_hold(range(1, 5)), BTreeSet::new());
    }

    #[test]
    fn an_answer_is_news_only_while_the_record_lacks_it() {
        // Ranges that touch are one on record, however they were sent.
        let mut split = report(false, 4);
        split.unavailable = vec![range(5, 6), range(7, 9)];
        split.beyond = vec![range(20, 22), range(23, 24)];
        let split = answer(1, Some(split));
        let fence = answer(2, None);
        let empty = fenced(&[]);
        assert_eq!(empty.would_learn(&split), Ok(true));
        assert_eq!(empty.would_learn(&fence), Ok(true));
        let epoch = fenced(&[split.clone(), fence.clone()]);
        assert_eq!(epoch.would_learn(&split), Ok(false));
        assert_eq!(epoch.would_learn(&fence), Ok(false));
        // That a later boot says the same is news, since nothing earlier
        // counts from then on. So are a tail for a fence and a shorter tail,
        // also one in the name of the same boot. What it said before is not.
        let mut again = split.clone();
        again.fence.answered_by = boot(1, 15);
        assert_eq!(epoch.would_learn(&again), Ok(true));
        let tail = answer(2, Some(report(false, 1)));
        assert_eq!(epoch.would_learn(&tail), Ok(true));
        let shorter = report(false, 3);
        assert_eq!(
            epoch.would_learn(&answer_of(1, 15, shorter.clone())),
            Ok(true)
        );
        let shorter = answer(1, Some(shorter));
        assert_eq!(epoch.would_learn(&shorter), Ok(true));
        let mut epoch = fenced(&[split.clone(), fence, shorter]);
        epoch.durable[0] = offset(4);
        assert_eq!(epoch.would_learn(&split), Ok(false));
        // An earlier boot adds nothing to the tail, and still proves how
        // far the member once was durable and what was committed.
        let mut epoch = fenced(&[answer_of(1, 15, report(false, 4))]);
        let mut longer = report(false, 8);
        longer.committed = offset(6);
        let longer = answer(1, Some(longer));
        assert_eq!(epoch.would_learn(&longer), Ok(true));
        epoch.durable[0] = offset(8);
        assert_eq!(epoch.would_learn(&longer), Ok(true));
        epoch.committed_prefix = offset(6);
        assert_eq!(epoch.would_learn(&longer), Ok(false));
        epoch.durable[0] = offset(7);
        assert_eq!(epoch.would_learn(&longer), Ok(true));
        // Another boot than the one that was assigned is no member.
        let mut stranger = split;
        stranger.fence.member = boot(1, 15);
        let refused = Err(Rejected::NotMember { node: NodeId(1) });
        assert_eq!(epoch.would_learn(&stranger), refused);
    }

    #[test]
    fn a_commit_above_a_clean_tail_contradicts_the_member_with_that_tail() {
        let epoch = fenced(&[answer(2, Some(report(true, 5)))]);
        let mut higher = report(false, 7);
        higher.committed = offset(6);
        // Node 1 answers, and node 2 is the one that cannot be right.
        assert_eq!(
            epoch.would_learn(&answer(1, Some(higher))),
            Err(Rejected::Contradiction { node: NodeId(2) })
        );
    }

    #[test]
    fn a_review_needs_the_word_of_every_member_that_is_not_given_up() {
        let gone = |nodes: &[u64]| nodes.iter().copied().map(NodeId).collect::<BTreeSet<_>>();
        let missing = |nodes: &[u64]| {
            Err(Rejected::IncompleteEvidence {
                missing: nodes.iter().copied().map(NodeId).collect(),
            })
        };
        let active = Some(key().generation);
        let epoch = fenced(&[answer(1, Some(report(false, 4))), answer(2, None)]);
        assert_eq!(epoch.review(&gone(&[]), active), missing(&[2, 3]));
        assert_eq!(epoch.review(&gone(&[3]), active), missing(&[2]));
        assert_eq!(epoch.review(&gone(&[2, 3]), active), Ok(lost_after(4)));
        assert_eq!(epoch.review(&gone(&[1, 2, 3]), active), Ok(lost_after(0)));
        // One that was destroyed is given up without a word.
        let without = state(key().generation, &[3, 7]);
        assert_eq!(without.review(&epoch, &gone(&[])), missing(&[2]));
        assert_eq!(without.review(&epoch, &gone(&[2])), Ok(lost_after(4)));
        // A clean tail does not excuse a member that says nothing.
        let mut epoch = fenced(&[answer(1, Some(report(true, 4)))]);
        assert_eq!(epoch.review(&gone(&[3]), active), missing(&[2]));
        epoch.phase = Phase::Closing;
        let refused = Err(Rejected::WrongState {
            phase: Phase::Closing,
            version: None,
        });
        assert_eq!(epoch.review(&gone(&[2, 3]), active), refused);
    }

    #[test]
    fn a_review_knows_whether_the_generation_is_over() {
        let next = Some(GenerationId([2; 16]));
        let tails = [9, 7, 8].map(|tail| report(true, tail));
        let answers: Vec<_> = (1..)
            .zip(tails)
            .map(|(node, tail)| answer(node, Some(tail)))
            .collect();
        let mut epoch = fenced(&answers);
        epoch.committed_prefix = offset(6);
        let kept = ReviewedEnd {
            end: offset(7),
            losses: Vec::new(),
        };
        let nobody = BTreeSet::new();
        let same = Some(key().generation);
        assert_eq!(epoch.review(&nobody, same), Ok(kept.clone()));
        let without = state(GenerationId([2; 16]), &[1]);
        // It was superseded before, as far as anybody can tell.
        assert!(!epoch.was_open());
        assert_eq!(epoch.review(&nobody, next), Ok(lost_after(7)));
        assert_eq!(without.review(&epoch, &nobody), Ok(lost_after(6)));
        let mut known = EpochEvidence::clone(&epoch.evidence);
        known.stop = Some(StopEvidence::Recovery {
            generation: GenerationId([2; 16]),
            was_open: true,
        });
        epoch.evidence = Arc::new(known);
        assert!(epoch.was_open());
        assert_eq!(epoch.review(&nobody, next), Ok(kept));
        assert_eq!(without.review(&epoch, &nobody), Ok(lost_after(6)));
        assert!(epoch.is_cut_off(next));
        assert!(!epoch.is_cut_off(Some(key().generation)) && !epoch.is_cut_off(None));
        // An end that is on record stands.
        epoch.decision = Some(Decision {
            decided_at: Slot(30),
            version: 0,
            end: offset(7),
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: None,
        });
        assert!(!epoch.is_cut_off(next));
    }

    #[test]
    fn whoever_is_listed_or_was_silent_may_hold_a_range() {
        // Node 1 is a source of 1:9, node 4 got a copy of 5:6, and node 3
        // never reported but proved 7 durable once.
        let mut epoch = fenced(&[
            answer(1, Some(report(false, 9))),
            answer(2, Some(report(false, 2))),
        ]);
        let copy = |node, range| Location {
            node: NodeId(node),
            range,
        };
        epoch.phase = Phase::Decided;
        epoch.durable[2] = offset(7);
        epoch.locations = vec![copy(4, range(5, 6))];
        epoch.decision = Some(Decision {
            decided_at: Slot(30),
            version: 0,
            end: offset(9),
            losses: Vec::new(),
            sources: vec![copy(1, range(1, 9)), copy(2, range(1, 2))],
            retained_bytes: Some(900),
        });
        let nodes = |range| {
            epoch
                .may_hold(range)
                .iter()
                .map(|n| n.0)
                .collect::<Vec<_>>()
        };
        assert_eq!(nodes(range(1, 1)), [1, 2, 3]);
        assert_eq!(nodes(range(6, 7)), [1, 3, 4]);
        assert_eq!(nodes(range(8, 9)), [1]);
        assert_eq!(nodes(range(10, 12)), Vec::<u64>::new());
    }

    #[test]
    fn what_a_member_has_past_the_end_is_no_news() {
        // The end is the lower of two clean tails, and nobody is recorded
        // to have proved more than that.
        let long = answer(1, Some(report(true, 7)));
        let mut epoch = fenced(&[long.clone(), answer(2, Some(report(true, 5)))]);
        epoch.phase = Phase::Decided;
        epoch.decision = Some(Decision {
            version: 0,
            decided_at: Slot(30),
            end: offset(5),
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: Some(500),
        });
        epoch.durable = vec![offset(5), offset(5), Offset::ZERO];
        assert_eq!(epoch.would_learn(&long), Ok(false));
        // That it has less is.
        let shorter = answer_of(1, 15, report(false, 4));
        assert_eq!(epoch.would_learn(&shorter), Ok(true));
        // A commit past the end still contradicts the clean tail there.
        let mut told = report(false, 7);
        told.committed = offset(7);
        let refused = Err(Rejected::Contradiction { node: NodeId(2) });
        assert_eq!(epoch.would_learn(&answer(3, Some(told))), refused);
    }

    #[test]
    fn a_source_that_has_lost_a_record_since_does_not_hold_it() {
        // The end was fixed from the clean tail of node 1. Then it lost the
        // fifth record, and said so when it was asked again.
        let mut epoch = fenced(&[answer(1, Some(report(true, 7)))]);
        epoch.phase = Phase::Decided;
        epoch.decision = Some(Decision {
            decided_at: Slot(30),
            version: 0,
            end: offset(7),
            losses: Vec::new(),
            sources: vec![Location {
                node: NodeId(1),
                range: range(1, 7),
            }],
            retained_bytes: Some(700),
        });
        let only = BTreeSet::from([NodeId(1)]);
        assert_eq!(epoch.may_hold(range(5, 5)), only);
        let mut holed = report(false, 4);
        holed.beyond = vec![range(6, 7)];
        holed.unavailable = vec![range(5, 5)];
        let said = answer_of(1, 15, holed);
        assert_eq!(epoch.would_learn(&said), Ok(true));
        let record = &mut Arc::make_mut(&mut epoch.evidence).members[0];
        *record = record
            .merged(Offset::ZERO, offset(0), &said)
            .expect("it can be");
        assert_eq!(epoch.would_learn(&said), Ok(false));
        assert_eq!(epoch.may_hold(range(5, 5)), BTreeSet::new());
        for held in [range(1, 4), range(4, 5), range(6, 6)] {
            assert_eq!(epoch.may_hold(held), only, "{held}");
        }
        // A copy that was made since is no part of its report, and a member
        // that never reported has what it proved.
        let copy = |node, first, last| Location {
            node: NodeId(node),
            range: range(first, last),
        };
        epoch.locations = vec![copy(1, 5, 5)];
        epoch.durable[2] = offset(3);
        let known = [copy(1, 5, 5), copy(1, 1, 4), copy(1, 6, 7), copy(3, 1, 3)];
        assert_eq!(epoch.copies(), known);
        assert_eq!(epoch.may_hold(range(5, 5)), only);
        let both = BTreeSet::from([NodeId(1), NodeId(3)]);
        assert_eq!(epoch.may_hold(range(3, 4)), both);
        // Heard only now, it is no source. It holds what it says, as far as
        // the epoch goes.
        let late = answer(3, Some(report(true, 9)));
        let record = &mut Arc::make_mut(&mut epoch.evidence).members[2];
        *record = record
            .merged(Offset::ZERO, offset(3), &late)
            .expect("it can be");
        assert_eq!(epoch.may_hold(range(5, 5)), both);
        assert_eq!(epoch.copies().last(), Some(&copy(3, 1, 7)));
    }
}
