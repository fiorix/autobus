//! Deterministic apply: the way of a superseded epoch from closing to
//! recovered, and what an operator declares lost or gives up.
//!
//! What the evidence says of a member and of the end is stated in
//! `autobus_core::evidence`, for apply and for whoever proposes by it. Here
//! it is merged into a copy of the epoch, which replaces the original only
//! once the whole command is valid.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use autobus_core::codec::Encode;
use autobus_core::evidence::{CutOff, Word, end_of};
use autobus_core::id::{
    ClientKey, EpochKey, GenerationId, Incarnation, Member, NodeId, Offset, Slot,
};
use autobus_core::range::{LossRange, OffsetRange, intersect, retained, union, without};
use autobus_core::registry::{
    Applied, Command, CommitReport, DurableReport, FenceReceipt, Location, MemberEvidence, Outcome,
    Phase, Rejected, RepairReceipt, ReviewedEnd, SealAnswer, StopEvidence,
};
use sha2::{Digest, Sha256};

use crate::apply::{Changes, MAX_REASON};
use crate::state::{
    Abandonment, AdminResult, Copies, DecisionState, EpochState, Fence, Forced, MAX_ADMIN_RESULTS,
    MemberState, Receipt, State,
};
use crate::view::epoch_view;

/// Where an epoch sits in the state.
#[derive(Clone, Copy)]
pub(crate) struct Place {
    pub shard: usize,
    pub epoch: usize,
}

impl State {
    pub(crate) fn locate(&self, key: EpochKey) -> Result<Place, Rejected> {
        let shard = self.shard(key.shard).ok_or(Rejected::UnknownEpoch)?;
        let epoch = shard
            .position(key)
            .ok_or_else(|| self.why_missing(shard, key))?;
        Ok(Place {
            shard: key.shard.0 as usize,
            epoch,
        })
    }

    pub(crate) fn epoch(&self, at: Place) -> &EpochState {
        &self.shards[at.shard].epochs[at.epoch]
    }

    /// A copy of `key` to merge evidence into, if it is in one of `phases`.
    fn draft(&self, key: EpochKey, phases: &[Phase]) -> Result<(Place, EpochState), Rejected> {
        let at = self.locate(key)?;
        let epoch = self.epoch(at);
        if phases.contains(&epoch.phase) {
            Ok((at, epoch.clone()))
        } else {
            Err(epoch.wrong_state())
        }
    }

    /// Stores `epoch`. What was told before changes nothing, and nobody has
    /// to look at the shard again. The end of an open epoch goes past this, as
    /// all that comes with it is of processes that run.
    fn commit(&mut self, at: Place, epoch: EpochState, slot: Slot, changes: &mut Changes) {
        let before = &self.shards[at.shard].epochs[at.epoch];
        if epoch != **before {
            let before = Arc::clone(before);
            self.ask_to_compare(slot, &before, &epoch, changes);
            changes.shards.insert(epoch.key.shard);
            self.shards[at.shard].epochs[at.epoch] = Arc::new(epoch);
        }
    }

    /// Moves `epoch` to `phase`, or refreshes it there, and stores it.
    fn transition(
        &mut self,
        at: Place,
        mut epoch: EpochState,
        phase: Phase,
        slot: Slot,
        changes: &mut Changes,
    ) {
        epoch.phase = phase;
        epoch.last_transition_ms = self.clock.time_ms;
        if phase == Phase::Recovered {
            epoch.recovered.get_or_insert(slot);
        }
        let decided_at = epoch.decision.as_ref().map(|d| d.decided_at);
        self.commit(at, epoch, slot, changes);
        let shard = &mut self.shards[at.shard];
        shard.last_decision = shard.last_decision.max(decided_at);
        shard.settle(slot);
    }

    fn merge_answers(
        &self,
        epoch: &mut EpochState,
        slot: Slot,
        answers: &[SealAnswer],
    ) -> Result<(), Rejected> {
        let mut answers: Vec<&SealAnswer> = answers.iter().collect();
        answers.sort_by_key(|a| a.fence.member);
        if has_duplicates(answers.iter().map(|a| a.fence.member.node)) {
            return Err(Rejected::Invalid);
        }
        for answer in answers {
            self.check_fence(epoch, slot, &answer.fence)?;
            let (key, floor) = (epoch.key, epoch.floor);
            let member = epoch.member_mut(answer.fence.member)?;
            let merged = member.evidence(key).merged(floor, member.durable, answer)?;
            member.fence = merged.fence.map(|fence| Fence {
                answered_by: fence.answered_by,
                applied: fence.applied,
            });
            member.tail = merged.tail;
            member.reported_by = merged.reported_by;
            if let Some(tail) = &answer.tail {
                member.durable = member.durable.max(tail.tail);
                epoch.committed = epoch.committed.max(tail.committed);
            }
        }
        epoch.check_commit()
    }

    fn check_fence(
        &self,
        epoch: &EpochState,
        slot: Slot,
        fence: &FenceReceipt,
    ) -> Result<(), Rejected> {
        let (member, by) = (fence.member, fence.answered_by);
        if fence.key != epoch.key {
            return Err(Rejected::Invalid);
        }
        if epoch.member(member.node).map(|m| m.replica) != Some(member) {
            return Err(Rejected::NotMember { node: member.node });
        }
        self.require_heard(by)?;
        // A restart keeps the store, so any boot from the assigned one
        // through the current one can have synced the fence, also in a later
        // generation.
        let same_store = self.is_of_history(by)
            && by.node == member.node
            && by.boot_slot >= member.boot_slot
            && self
                .incarnation(by.node)
                .is_some_and(|current| by.boot_slot <= current.boot_slot);
        let after_supersession =
            epoch.superseded.is_some_and(|at| at <= fence.applied) && fence.applied < slot;
        if same_store && after_supersession {
            Ok(())
        } else {
            Err(Rejected::Contradiction { node: member.node })
        }
    }

    /// Puts on record what members answer. An end that is fixed stays,
    /// whatever they say. But a member takes back what it has lost since,
    /// and one that was not heard before is known to hold what it says.
    pub(crate) fn fenced(
        &mut self,
        slot: Slot,
        key: EpochKey,
        answers: &[SealAnswer],
        changes: &mut Changes,
    ) -> Outcome {
        let phases = [Phase::Closing, Phase::Fenced, Phase::Decided];
        let (at, mut epoch) = self.draft(key, &phases)?;
        if answers.is_empty() {
            return Err(Rejected::Invalid);
        }
        self.merge_answers(&mut epoch, slot, answers)?;
        epoch.cap_progress();
        let phase = epoch.phase.max(Phase::Fenced);
        if epoch.phase == phase {
            self.commit(at, epoch, slot, changes);
        } else {
            self.transition(at, epoch, phase, slot, changes);
        }
        Ok(Applied::Fenced { phase })
    }

    pub(crate) fn seal_clean(
        &mut self,
        slot: Slot,
        key: EpochKey,
        answers: &[SealAnswer],
        commits: &[CommitReport],
        changes: &mut Changes,
    ) -> Outcome {
        let (at, mut epoch) = self.draft(key, &[Phase::Closing, Phase::Fenced])?;
        // The voters that were lost can have ended it elsewhere. So its end
        // is not only a matter of what its members say.
        if key.generation != self.generation() {
            return Err(Rejected::Invalid);
        }
        self.merge_answers(&mut epoch, slot, answers)?;
        self.merge_progress(&mut epoch, commits, &[])?;
        // Recovery in one step skips the repair that would verify the
        // copies, so an earlier answer cannot stand in for a current one,
        // and neither can that of a boot that is over or of a node that is
        // out: its disk can have lost since what it called clean.
        let mut speakers: Vec<Incarnation> = answers.iter().map(|a| a.fence.answered_by).collect();
        speakers.sort_unstable();
        for speaker in speakers {
            self.require_current(speaker)?;
        }
        let clean: BTreeSet<NodeId> = answers
            .iter()
            .filter(|a| a.tail.as_ref().is_some_and(|tail| tail.clean))
            .map(|a| a.fence.member.node)
            .collect();
        // One that has found damage stays on record with that, whatever else
        // comes in its name.
        let not_clean =
            |m: &&MemberState| !clean.contains(&m.replica.node) || m.clean_tail().is_none();
        let missing: Vec<NodeId> = epoch
            .members
            .iter()
            .filter(not_clean)
            .map(|m| m.replica.node)
            .collect();
        if !missing.is_empty() {
            return Err(Rejected::IncompleteEvidence { missing });
        }
        let found = epoch.end_without(&BTreeSet::new(), self.generation())?;
        let end = found.end;
        // Nobody repairs anything after this, so all have to hold it by what
        // they say now. What is on record of a member can be more, if its
        // disk is a copy by now. If all of them end before what is proven,
        // the rest is lost, and none has the whole epoch.
        let is_lossy = !found.losses.is_empty();
        let is_short =
            |a: &&SealAnswer| is_lossy || a.tail.as_ref().is_none_or(|tail| tail.tail < end);
        let short = answers.iter().filter(is_short);
        let mut missing: Vec<NodeId> = short.map(|a| a.fence.member.node).collect();
        if !missing.is_empty() {
            missing.sort_unstable();
            return Err(Rejected::IncompleteEvidence { missing });
        }
        epoch.decide(slot, found, &BTreeSet::new());
        epoch.locations = epoch.history_copies(end);
        self.transition(at, epoch, Phase::Recovered, slot, changes);
        Ok(Applied::SealClean {
            decided_at: slot,
            end,
        })
    }

    pub(crate) fn decided(
        &mut self,
        slot: Slot,
        key: EpochKey,
        answers: &[SealAnswer],
        commits: &[CommitReport],
        durable: &[DurableReport],
        changes: &mut Changes,
    ) -> Outcome {
        let (at, mut epoch) = self.draft(key, &[Phase::Closing, Phase::Fenced])?;
        self.merge_answers(&mut epoch, slot, answers)?;
        self.merge_progress(&mut epoch, commits, durable)?;
        let destroyed = self.cluster.destroyed();
        let found = epoch.end_without(&destroyed, self.generation())?;
        let applied = Applied::Decided {
            decided_at: slot,
            version: 0,
            end: found.end,
            losses: found.losses.clone(),
            repair: epoch.decide(slot, found, &destroyed),
        };
        self.transition(at, epoch, Phase::Decided, slot, changes);
        Ok(applied)
    }

    pub(crate) fn advance_proven(
        &mut self,
        slot: Slot,
        key: EpochKey,
        commits: &[CommitReport],
        durable: &[DurableReport],
        changes: &mut Changes,
    ) -> Outcome {
        let phases = [Phase::Closing, Phase::Fenced, Phase::Decided];
        let (at, mut epoch) = self.draft(key, &phases)?;
        self.merge_progress(&mut epoch, commits, durable)?;
        epoch.cap_progress();
        let applied = Applied::AdvanceProven {
            committed_prefix: epoch.committed,
            durable_prefix: epoch.durable_prefix(),
            repair: epoch.repair(),
        };
        self.commit(at, epoch, slot, changes);
        Ok(applied)
    }

    pub(crate) fn stop_sequencer(
        &mut self,
        slot: Slot,
        key: EpochKey,
        sequencer: Incarnation,
        evidence: &StopEvidence,
        changes: &mut Changes,
    ) -> Outcome {
        // Before anything else, so that nobody whose word does not count is
        // told that a stop is on record already.
        match evidence {
            StopEvidence::Operator { key, reason } => {
                self.require_admin(key)?;
                check_reason(reason)?;
                // It is all the proof there is that the sequencer stopped.
                if reason.is_empty() {
                    return Err(Rejected::Invalid);
                }
            }
            StopEvidence::ProcessExited { attested_by } => self.require_heard(*attested_by)?,
            StopEvidence::Stopped { .. } => {}
            // Whoever carries out a recovery puts that on record there.
            StopEvidence::Recovery { .. } => return Err(Rejected::Invalid),
        }
        let phases = [
            Phase::Closing,
            Phase::Fenced,
            Phase::Decided,
            Phase::Recovered,
        ];
        let (at, mut epoch) = self.draft(key, &phases)?;
        epoch.require_sequencer(epoch.key, sequencer)?;
        match evidence {
            StopEvidence::Stopped {
                key,
                sequencer,
                committed,
            } => {
                epoch.require_sequencer(*key, *sequencer)?;
                self.require_heard(*sequencer)?;
                // The commit is final, so there is only one. It counts even
                // if the stop was proven in another way before.
                match epoch.final_commit {
                    Some(earlier) if earlier == *committed => return Ok(Applied::StopSequencer),
                    Some(_) => {
                        return Err(Rejected::Contradiction {
                            node: sequencer.node,
                        });
                    }
                    None => epoch.final_commit = Some(*committed),
                }
                epoch.committed = epoch.committed.max(*committed);
                epoch.check_commit()?;
                epoch.cap_progress();
            }
            _ if epoch.stop.is_some() => return Ok(Applied::StopSequencer),
            StopEvidence::ProcessExited { attested_by } => {
                if attested_by.node != sequencer.node {
                    return Err(Rejected::Invalid);
                }
                self.require_current(*attested_by)?;
                // The boot that ran the sequencer cannot attest its own
                // exit.
                if attested_by.boot_slot <= sequencer.boot_slot {
                    return Err(Rejected::Contradiction {
                        node: sequencer.node,
                    });
                }
            }
            StopEvidence::Operator { .. } | StopEvidence::Recovery { .. } => {}
        }
        epoch.stop.get_or_insert_with(|| evidence.clone());
        self.commit(at, epoch, slot, changes);
        Ok(Applied::StopSequencer)
    }

    /// Puts copies on record, while the epoch still waits for others and
    /// once it is recovered: a member that was away then can be back with
    /// all it had. It only ever adds, so neither the order nor the number of
    /// times that a copy is told of makes a difference.
    pub(crate) fn repaired(
        &mut self,
        slot: Slot,
        key: EpochKey,
        receipts: &[RepairReceipt],
        changes: &mut Changes,
    ) -> Outcome {
        let (at, mut epoch) = self.draft(key, &[Phase::Decided, Phase::Recovered])?;
        let Some(decision) = &epoch.decision else {
            return Err(epoch.wrong_state());
        };
        if receipts.is_empty() {
            return Err(Rejected::Invalid);
        }
        let told = self.check_receipts(&epoch, decision, receipts)?;
        epoch.add_copies(told);
        self.commit(at, epoch, slot, changes);
        Ok(Applied::Repaired)
    }

    pub(crate) fn recovered(
        &mut self,
        slot: Slot,
        key: EpochKey,
        decided_at: Slot,
        version: u32,
        receipts: &[RepairReceipt],
        changes: &mut Changes,
    ) -> Outcome {
        let (at, mut epoch) = self.draft(key, &[Phase::Decided])?;
        let decision = epoch.decision.as_ref();
        let Some(decision) =
            decision.filter(|d| (d.decided_at, d.version) == (decided_at, version))
        else {
            return Err(epoch.wrong_state());
        };
        let receipts = self.check_receipts(&epoch, decision, receipts)?;
        // Only what is vouched for now counts, and not what is on record.
        let copies: Vec<Copies> = receipts.iter().flat_map(Receipt::copies).collect();
        let need = u32::try_from(epoch.members.len()).unwrap_or(u32::MAX);
        for stretch in epoch.repair() {
            if let Some((range, have)) = first_shortfall(stretch, &copies, need) {
                return Err(Rejected::InsufficientCopies { range, have, need });
            }
        }
        // The old sequencer could still commit a lost message, and its ID
        // would then be reused before the wait it is owed.
        let lossy = !decision.losses.is_empty();
        if lossy && epoch.stop.is_none() {
            return Err(Rejected::StopRequired);
        }

        // What was put on record before stays. It can lie where no copy is
        // asked for any more, because more was proven since.
        let history = epoch.history_copies(epoch.repair_from());
        epoch.locations.extend(history);
        epoch.add_copies(receipts);
        let window_ms = epoch.dedup_window_ms;
        let shard = &mut self.shards[at.shard];
        if lossy {
            shard.owe_id_hold(window_ms);
        }
        self.transition(at, epoch, Phase::Recovered, slot, changes);
        Ok(Applied::Recovered {
            all_recovered: !self.shards[at.shard].has_unresolved(),
        })
    }

    /// What `receipts` prove, one entry per holder. All holders are current,
    /// so there is one holder per node.
    fn check_receipts(
        &self,
        epoch: &EpochState,
        decision: &DecisionState,
        receipts: &[RepairReceipt],
    ) -> Result<Vec<Receipt>, Rejected> {
        let mut receipts: Vec<&RepairReceipt> = receipts.iter().collect();
        receipts.sort_by_key(|r| (r.holder, r.key, r.decided_at));
        let mut proven: BTreeMap<Incarnation, Vec<OffsetRange>> = BTreeMap::new();
        for receipt in receipts {
            if (receipt.key, receipt.decided_at) != (epoch.key, decision.decided_at) {
                return Err(Rejected::Invalid);
            }
            self.require_current(receipt.holder)?;
            let ranges = &receipt.ranges;
            if ranges.iter().any(|range| range.last() > decision.end) {
                return Err(Rejected::Contradiction {
                    node: receipt.holder.node,
                });
            }
            if !ranges.is_empty() {
                proven.entry(receipt.holder).or_default().extend(ranges);
            }
        }
        let receipts = proven.into_iter().map(|(holder, ranges)| Receipt {
            holder,
            ranges: union(ranges),
        });
        Ok(receipts.collect())
    }

    pub(crate) fn force_end(
        &mut self,
        slot: Slot,
        command: &Command,
        changes: &mut Changes,
    ) -> Outcome {
        let Command::ForceEnd {
            request_id,
            by,
            key,
            expect,
            range,
            reviewed,
            gone,
            answers,
            accept_loss,
            reason,
        } = command
        else {
            return Err(Rejected::Invalid);
        };
        self.require_admin(by)?;
        let request = Request::new(*by, *request_id, command);
        if let Some(outcome) = self.earlier_result(&request) {
            return outcome;
        }
        if !accept_loss {
            return Err(Rejected::Invalid);
        }
        check_reason(reason)?;
        // Without a fence a member could still complete a store above any
        // end chosen here.
        let phases = [Phase::Fenced, Phase::Decided, Phase::Recovered];
        let (at, mut epoch) = self.draft(*key, &phases)?;
        if (epoch.phase, epoch.version()) != (expect.phase, expect.version) {
            return Err(epoch.wrong_state());
        }
        let mut holders = gone.clone();
        holders.sort_unstable();
        if has_duplicates(holders.iter().map(|h| h.node)) {
            return Err(Rejected::Invalid);
        }
        // A destroyed node may well have been blocked first. Nothing else
        // ends an epoch that waits for it.
        for holder in &holders {
            self.require_last_boot(*holder)?;
        }
        let mut gone: BTreeSet<NodeId> = holders.iter().map(|h| h.node).collect();
        if answers.iter().any(|a| gone.contains(&a.fence.member.node)) {
            return Err(Rejected::Invalid);
        }
        gone.extend(self.cluster.destroyed());
        epoch.forced.push(Forced {
            slot,
            by: *by,
            range: *range,
            gone: holders,
            reason: reason.clone(),
        });

        let phase = match (epoch.phase, range, reviewed) {
            (Phase::Fenced, None, Some(reviewed)) => {
                self.merge_answers(&mut epoch, slot, answers)?;
                // An admin who names the lost members vouches for the rest,
                // so even a clean tail does not excuse a silent one.
                epoch.require_tails(&gone)?;
                let found = epoch.end_without(&gone, self.generation())?;
                if found != *reviewed {
                    return Err(Rejected::ReviewChanged { now: found });
                }
                epoch.decide(slot, found, &gone);
                Phase::Decided
            }
            (Phase::Decided | Phase::Recovered, Some(range), None) if answers.is_empty() => {
                if epoch.phase == Phase::Recovered && epoch.stop.is_none() {
                    return Err(Rejected::StopRequired);
                }
                epoch.declare_lost(*range, &gone)?;
                epoch.phase
            }
            _ => return Err(Rejected::Invalid),
        };
        let applied = Applied::ForceEnd {
            version: epoch.version().unwrap_or(0),
            losses: epoch.losses().to_vec(),
        };
        if phase == Phase::Recovered {
            // Released history shrank, so retries of the lost messages can
            // no longer be recognized.
            self.shards[at.shard].owe_id_hold(epoch.dedup_window_ms);
        }
        self.transition(at, epoch, phase, slot, changes);
        self.keep_result(request, applied.clone());
        Ok(applied)
    }

    /// Gives up an epoch that nobody can close any more, with every record
    /// in it. Its incarnations are banned: they could still accept writes,
    /// and no fence says that they do not.
    pub(crate) fn abandon_epoch(
        &mut self,
        slot: Slot,
        command: &Command,
        changes: &mut Changes,
    ) -> Outcome {
        let Command::AbandonEpoch {
            request_id,
            by,
            key,
            sequencer,
            members,
            waive_order,
            accept_loss,
            reason,
        } = command
        else {
            return Err(Rejected::Invalid);
        };
        self.require_admin(by)?;
        let request = Request::new(*by, *request_id, command);
        if let Some(outcome) = self.earlier_result(&request) {
            return outcome;
        }
        if !waive_order || !accept_loss {
            return Err(Rejected::Invalid);
        }
        check_reason(reason)?;
        // With the fence of a single member no write of the epoch can
        // succeed any more, and an end can be found or forced.
        let (at, mut epoch) = self.draft(*key, &[Phase::Closing])?;
        epoch.require_sequencer(*key, *sequencer)?;
        epoch.require_members(members)?;

        let banned: BTreeSet<Incarnation> = epoch.incarnations().collect();
        let banned: Vec<Incarnation> = banned.into_iter().collect();
        let all: BTreeSet<NodeId> = epoch.nodes().collect();
        epoch.decide(slot, epoch.end_without(&all, self.generation())?, &all);
        epoch.stop.get_or_insert_with(|| StopEvidence::Operator {
            key: *by,
            reason: reason.clone(),
        });
        epoch.abandoned = Some(Abandonment {
            slot,
            by: *by,
            banned: banned.clone(),
            reason: reason.clone(),
        });
        // The ban comes first. It can close the next epoch of the shard as
        // well, and then the wait for message IDs has to begin after that.
        self.ban(slot, &banned, changes);
        self.shards[at.shard].owe_id_hold(epoch.dedup_window_ms);
        self.transition(at, epoch, Phase::Recovered, slot, changes);
        let applied = Applied::AbandonEpoch { banned };
        self.keep_result(request, applied.clone());
        Ok(applied)
    }

    /// Bans `incarnations`. One that is the current boot of its node is down
    /// from now on.
    fn ban(&mut self, slot: Slot, incarnations: &[Incarnation], changes: &mut Changes) {
        for incarnation in incarnations {
            if let Some(node) = self.nodes.get_mut(&incarnation.node) {
                node.banned.insert(*incarnation);
                changes.nodes.insert(incarnation.node);
            }
        }
        let nodes: Vec<NodeId> = incarnations.iter().map(|i| i.node).collect();
        self.count_reports(slot, &nodes, changes);
    }

    /// What the same request of an admin was answered before, or that it was
    /// another one under the same identifier.
    fn earlier_result(&self, request: &Request) -> Option<Outcome> {
        let name = (request.by, request.id);
        let mut results = self.admin_results.iter();
        let earlier = results.find(|result| (result.by, result.request_id) == name)?;
        Some(if earlier.command == request.command {
            Ok(earlier.applied.clone())
        } else {
            Err(Rejected::NonceConflict)
        })
    }

    fn keep_result(&mut self, request: Request, applied: Applied) {
        if self.admin_results.len() >= MAX_ADMIN_RESULTS {
            self.admin_results.remove(0);
        }
        self.admin_results.push(AdminResult {
            by: request.by,
            request_id: request.id,
            command: request.command,
            applied,
        });
    }

    /// Merges what a sequencer and members said of their progress.
    fn merge_progress(
        &self,
        epoch: &mut EpochState,
        commits: &[CommitReport],
        durable: &[DurableReport],
    ) -> Result<(), Rejected> {
        let sequencers = commits.iter().map(|report| report.sequencer);
        let members = durable.iter().map(|report| report.member.replica);
        if sequencers.chain(members).any(|by| self.is_shut_out(by)) {
            return Err(Rejected::NotPermitted);
        }
        epoch.merge_durable(durable)?;
        epoch.merge_commits(commits)
    }
}

/// A request of an admin, by what tells its repeats from another one.
struct Request {
    by: ClientKey,
    id: [u8; 16],
    /// SHA-256 of the canonical command.
    command: [u8; 32],
}

impl Request {
    fn new(by: ClientKey, id: [u8; 16], command: &Command) -> Self {
        Self {
            by,
            id,
            command: Sha256::digest(canonical(command).to_bytes()).into(),
        }
    }
}

impl EpochState {
    /// Whether an abandonment is the way this epoch ended, and everything is
    /// as that left it. Nothing changes it afterwards, so all of it has to
    /// be there: a loss that is missing would never be told to a reader. It
    /// needs a stop like any loss.
    pub(crate) fn is_abandoned_as(&self, abandonment: &Abandonment) -> bool {
        let owners: BTreeSet<Incarnation> = self.incarnations().collect();
        let nothing_left = self.end_without(&self.nodes().collect(), self.key.generation);
        let decision = nothing_left.map(|found| DecisionState {
            decided_at: abandonment.slot,
            version: 0,
            end: found.end,
            losses: found.losses,
            sources: Vec::new(),
            retained_bytes: Some(0),
            newest_ms: 0,
        });
        self.recovered == Some(abandonment.slot)
            && decision.is_ok_and(|decision| self.decision == Some(decision))
            && self.members.iter().all(|member| member.fence.is_none())
            && self.locations.is_empty()
            && self.receipts.is_empty()
            && self.forced.is_empty()
            && abandonment.banned.iter().eq(&owners)
            && check_reason(&abandonment.reason).is_ok()
    }

    pub(crate) fn wrong_state(&self) -> Rejected {
        Rejected::WrongState {
            phase: self.phase,
            version: self.version(),
        }
    }

    fn nodes(&self) -> impl Iterator<Item = NodeId> {
        self.members.iter().map(|m| m.replica.node)
    }

    fn member_mut(&mut self, replica: Incarnation) -> Result<&mut MemberState, Rejected> {
        self.members
            .iter_mut()
            .find(|m| m.replica == replica)
            .ok_or(Rejected::NotMember { node: replica.node })
    }

    /// Requires a statement by `sequencer` about `key` to be about this
    /// epoch. One incarnation sequences many shards, so its name alone does
    /// not say which.
    fn require_sequencer(&self, key: EpochKey, sequencer: Incarnation) -> Result<(), Rejected> {
        if (key, sequencer) == (self.key, self.sequencer) {
            Ok(())
        } else if self.names(sequencer.node) {
            Err(Rejected::Invalid)
        } else {
            Err(Rejected::NotMember {
                node: sequencer.node,
            })
        }
    }

    fn merge_commits(&mut self, commits: &[CommitReport]) -> Result<(), Rejected> {
        let mut named: Vec<_> = commits.iter().map(|r| (r.key, r.sequencer)).collect();
        named.sort_unstable();
        for (key, sequencer) in named {
            self.require_sequencer(key, sequencer)?;
        }
        let reported = commits.iter().map(|report| report.committed).max();
        self.committed = self.committed.max(reported.unwrap_or(Offset::ZERO));
        self.check_commit()
    }

    pub(crate) fn merge_durable(&mut self, reports: &[DurableReport]) -> Result<(), Rejected> {
        let mut reports = reports.to_vec();
        reports.sort_unstable_by_key(|r| r.member);
        for Member {
            key,
            sequencer,
            replica,
        } in reports.iter().map(|r| r.member)
        {
            let member = self
                .member(replica.node)
                .ok_or(Rejected::NotMember { node: replica.node })?;
            if (key, sequencer, replica) != (self.key, self.sequencer, member.replica) {
                return Err(Rejected::Invalid);
            }
        }
        if has_duplicates(reports.iter().map(|r| r.member.replica.node)) {
            return Err(Rejected::Invalid);
        }
        for report in reports {
            let member = self.member_mut(report.member.replica)?;
            if member
                .own_clean_tail()
                .is_some_and(|tail| tail < report.through)
            {
                return Err(Rejected::Contradiction {
                    node: report.member.replica.node,
                });
            }
            member.durable = member.durable.max(report.through);
        }
        Ok(())
    }

    /// Requires `named` to be all the members, whatever their order.
    fn require_members(&self, named: &[Incarnation]) -> Result<(), Rejected> {
        let mut named = named.to_vec();
        named.sort_unstable();
        if has_duplicates(named.iter().map(|member| member.node)) {
            return Err(Rejected::Invalid);
        }
        let known = |named: &Incarnation| self.members.iter().any(|m| m.replica == *named);
        if let Some(stranger) = named.iter().find(|named| !known(named)) {
            return Err(Rejected::NotMember {
                node: stranger.node,
            });
        }
        let is_named = |node: &NodeId| named.iter().any(|member| member.node == *node);
        let missing: Vec<NodeId> = self.nodes().filter(|node| !is_named(node)).collect();
        if missing.is_empty() {
            Ok(())
        } else {
            Err(Rejected::IncompleteEvidence { missing })
        }
    }

    /// Rules on a commit proven above the clean tail of a member itself. The
    /// sequencer committed only what every member had accepted, and such a
    /// tail holds all of that, so one of the two statements is false. Capping
    /// the commit at the tail would drop acknowledged records without a gap.
    ///
    /// The clean tail of a later process can end below it: its disk can be a
    /// copy from before.
    fn check_commit(&self) -> Result<(), Rejected> {
        let committed = self.committed;
        let short = |m: &&MemberState| m.own_clean_tail().is_some_and(|tail| tail < committed);
        match self.members.iter().find(short) {
            Some(member) => Err(Rejected::Contradiction {
                node: member.replica.node,
            }),
            None => Ok(()),
        }
    }

    /// Once the end is fixed, progress beyond it means nothing.
    fn cap_progress(&mut self) {
        let Some(decision) = &self.decision else {
            return;
        };
        self.committed = self.committed.min(decision.end);
        for member in &mut self.members {
            member.durable = member.durable.min(decision.end);
        }
    }

    /// Requires a tail report from every member not in `gone`.
    fn require_tails(&self, gone: &BTreeSet<NodeId>) -> Result<(), Rejected> {
        let silent = self.members.iter().filter(|m| m.tail.is_none());
        let missing: Vec<NodeId> = silent
            .map(|m| m.replica.node)
            .filter(|node| !gone.contains(node))
            .collect();
        if missing.is_empty() {
            Ok(())
        } else {
            Err(Rejected::IncompleteEvidence { missing })
        }
    }

    /// The end that the tail reports of the members not in `gone` give in the
    /// generation `active`. The same as [`EpochView::review`] says of it.
    ///
    /// [`EpochView::review`]: autobus_core::registry::EpochView::review
    fn end_without(
        &self,
        gone: &BTreeSet<NodeId>,
        active: GenerationId,
    ) -> Result<ReviewedEnd, Rejected> {
        let counted = self
            .members
            .iter()
            .filter(|m| !gone.contains(&m.replica.node));
        let words: Vec<_> = counted
            .map(|m| Word {
                node: m.replica.node,
                tail: m.tail.as_ref(),
                is_own: m.is_own(),
                proven: self.committed.max(self.floor).max(m.durable),
            })
            .collect();
        let end = if self.decision.is_none() && self.key.generation != active {
            let cut_off = CutOff {
                floor: self.floor,
                committed: self.committed,
                was_open: matches!(
                    self.stop,
                    Some(StopEvidence::Recovery { was_open: true, .. })
                ),
                members: self.members.len(),
            };
            cut_off.end(&words)
        } else {
            end_of(self.floor, self.members.len(), &words)
        };
        end.map_err(|missing| Rejected::IncompleteEvidence { missing })
    }

    /// Fixes the end. Returns the stretches that need verified copies.
    fn decide(
        &mut self,
        slot: Slot,
        found: ReviewedEnd,
        gone: &BTreeSet<NodeId>,
    ) -> Vec<OffsetRange> {
        let mut sources = Vec::new();
        let mut newest_ms = 0;
        // The tail that goes on least behind the end, or ends there.
        let mut nearest = None;
        for member in &self.members {
            let node = member.replica.node;
            let Some(tail) = member.tail.as_ref().filter(|_| !gone.contains(&node)) else {
                continue;
            };
            let held = tail.held().into_iter();
            sources.extend(held.map(|range| Copies { node, range }));
            newest_ms = tail.newest_ms.max(newest_ms);
            if tail.tail >= found.end {
                let size = (tail.tail, Reverse(tail.retained_bytes));
                nearest = Some(nearest.map_or(size, |other| size.min(other)));
            }
        }
        let size = nearest.map(|(_, Reverse(bytes))| bytes);
        let retained_bytes = if found.end == self.floor {
            Some(0)
        } else {
            size
        };
        let stretches = retained(self.floor, found.end, &found.losses);
        self.decision = Some(DecisionState {
            decided_at: slot,
            version: 0,
            end: found.end,
            losses: found.losses,
            sources: clip(&normalize(sources), &stretches),
            retained_bytes,
            newest_ms,
        });
        self.cap_progress();
        self.repair()
    }

    /// Everything the decided epoch retains.
    pub(crate) fn retained(&self) -> Vec<OffsetRange> {
        self.decision
            .as_ref()
            .map(|d| retained(self.floor, d.end, &d.losses))
            .unwrap_or_default()
    }

    /// The copies of the retained records through `through` that members
    /// are on record with: what each holds by its latest report, or what it
    /// had proved durable if it never gave one. A copy can be gone by now.
    /// Whoever wants it finds out and asks the next one. Whom an operator
    /// gave up to fix the end is left out, like its report.
    fn history_copies(&self, through: Offset) -> Vec<Copies> {
        let ended = self.forced.iter().filter(|f| f.range.is_none());
        let gone: BTreeSet<NodeId> = ended.flat_map(|f| &f.gone).map(|g| g.node).collect();
        let mut copies = Vec::new();
        for member in &self.members {
            let node = member.replica.node;
            if gone.contains(&node) {
                continue;
            }
            let held = match &member.tail {
                Some(tail) => tail.held(),
                None => OffsetRange::after(Offset::ZERO, member.durable)
                    .into_iter()
                    .collect(),
            };
            copies.extend(held.into_iter().map(|range| Copies { node, range }));
        }
        let stretches = retained(self.floor, through, self.losses());
        clip(&normalize(copies), &stretches)
    }

    /// Adds what `told` proves of the retained records to the receipts and
    /// the locations.
    fn add_copies(&mut self, told: Vec<Receipt>) {
        let stretches = self.retained();
        let mut proven: BTreeMap<Incarnation, Vec<OffsetRange>> = BTreeMap::new();
        for receipt in told {
            let kept = clip(&receipt.copies().collect::<Vec<_>>(), &stretches);
            if !kept.is_empty() {
                let ranges = proven.entry(receipt.holder).or_default();
                ranges.extend(kept.iter().map(|copy| copy.range));
                self.locations.extend(kept);
            }
        }
        for receipt in self.receipts.drain(..) {
            let ranges = proven.entry(receipt.holder).or_default();
            ranges.extend(receipt.ranges);
        }
        let receipts = proven.into_iter().map(|(holder, ranges)| Receipt {
            holder,
            ranges: union(ranges),
        });
        self.receipts = receipts.collect();
        self.locations = normalize(std::mem::take(&mut self.locations));
    }

    /// Whether the locations lie in what is retained, in order and joined
    /// where they touch.
    pub(crate) fn has_sound_locations(&self) -> bool {
        let kept = clip(&self.locations, &self.retained());
        normalize(kept) == self.locations
    }

    /// Whether the receipts are in order, one of each holder, and none
    /// without a range.
    pub(crate) fn has_sound_receipts(&self) -> bool {
        let mut holders = self.receipts.windows(2);
        let mut receipts = self.receipts.iter();
        holders.all(|pair| pair[0].holder < pair[1].holder)
            && receipts.all(|receipt| {
                !receipt.ranges.is_empty() && union(receipt.ranges.clone()) == receipt.ranges
            })
    }

    /// Adds `range` to the losses of a decided epoch.
    ///
    /// Apply cannot test whether a copy survives. It requires the operator
    /// to name every node for which there is evidence of one.
    fn declare_lost(
        &mut self,
        range: OffsetRange,
        gone: &BTreeSet<NodeId>,
    ) -> Result<(), Rejected> {
        let wrong_state = self.wrong_state();
        let Some(decision) = &self.decision else {
            return Err(wrong_state);
        };
        // What is trimmed is gone, and not lost.
        if range.first() <= self.floor {
            return Err(Rejected::Trimmed {
                floor: self.point(self.floor),
            });
        }
        let overlaps = |loss: &LossRange| {
            loss.first() <= range.last() && loss.last().is_none_or(|last| range.first() <= last)
        };
        if range.last() > decision.end || decision.losses.iter().any(overlaps) {
            return Err(Rejected::Invalid);
        }
        let holders = epoch_view(self).may_hold(range);
        let missing: Vec<NodeId> = holders.difference(gone).copied().collect();
        if !missing.is_empty() {
            return Err(Rejected::IncompleteEvidence { missing });
        }
        self.lose(&[range])
    }

    /// Declares lost what only nodes in `destroyed` have on record. What
    /// nobody has on record is left as it is, and an epoch without an end
    /// gets its losses with that.
    pub(crate) fn give_up(&mut self, destroyed: &BTreeSet<NodeId>) -> Result<(), Rejected> {
        let copies = epoch_view(self).copies().into_iter();
        let (theirs, others): (Vec<_>, Vec<_>) =
            copies.partition(|copy| destroyed.contains(&copy.node));
        let ranges = |copies: Vec<Location>| union(copies.iter().map(|copy| copy.range).collect());
        let only_theirs = without(&ranges(theirs), &ranges(others));
        let retained = self.retained();
        let in_retained = |range: &OffsetRange| {
            Vec::from_iter(retained.iter().filter_map(|kept| intersect(*kept, *range)))
        };
        let lost: Vec<OffsetRange> = only_theirs.iter().flat_map(in_retained).collect();
        if self.decision.is_none() || lost.is_empty() {
            return Ok(());
        }
        self.lose(&lost)
    }

    /// Adds `ranges`, all of them retained, to the losses. Together they make
    /// one new version of the decision.
    fn lose(&mut self, ranges: &[OffsetRange]) -> Result<(), Rejected> {
        let wrong_state = self.wrong_state();
        let decision = self.decision.as_mut().ok_or(wrong_state)?;
        decision.version = decision.version.checked_add(1).ok_or(Rejected::Exhausted)?;
        decision
            .losses
            .extend(ranges.iter().copied().map(LossRange::bounded));
        decision.losses.sort_unstable();
        self.withdraw();
        Ok(())
    }

    /// Takes back the copies of what is no longer retained.
    pub(crate) fn withdraw(&mut self) {
        let stretches = self.retained();
        if let Some(decision) = &mut self.decision {
            decision.sources = clip(&decision.sources, &stretches);
        }
        self.locations = clip(&self.locations, &stretches);
    }
}

impl Receipt {
    fn copies(&self) -> impl Iterator<Item = Copies> {
        let node = self.holder.node;
        self.ranges.iter().map(move |range| Copies {
            node,
            range: *range,
        })
    }
}

impl MemberState {
    /// What is on record of this member of `key`.
    pub(crate) fn evidence(&self, key: EpochKey) -> MemberEvidence {
        MemberEvidence {
            fence: self.fence.map(|fence| FenceReceipt {
                key,
                member: self.replica,
                answered_by: fence.answered_by,
                applied: fence.applied,
            }),
            tail: self.tail.clone(),
            reported_by: self.reported_by,
        }
    }

    /// Whether the process that is the member reported the tail itself.
    fn is_own(&self) -> bool {
        self.reported_by == Some(self.replica.boot_slot)
    }

    /// The clean tail that the member reported itself. It has all that is
    /// proven of the member, and that of a later process of its node need not.
    pub(crate) fn own_clean_tail(&self) -> Option<Offset> {
        self.clean_tail().filter(|_| self.is_own())
    }

    fn clean_tail(&self) -> Option<Offset> {
        self.tail
            .as_ref()
            .filter(|tail| tail.clean)
            .map(|tail| tail.tail)
    }
}

/// `command` with every set it holds in one order, so that a retry is the
/// same request however its lists were collected.
fn canonical(command: &Command) -> Command {
    let mut command = command.clone();
    match &mut command {
        Command::ForceEnd { gone, answers, .. } => {
            gone.sort_unstable();
            for tail in answers.iter_mut().filter_map(|a| a.tail.as_mut()) {
                tail.beyond.sort_unstable();
                tail.unavailable.sort_unstable();
            }
            answers.sort_by_cached_key(Encode::to_bytes);
        }
        Command::AbandonEpoch { members, .. } => members.sort_unstable(),
        _ => {}
    }
    command
}

/// Whether two adjacent items of an ordered sequence are equal.
fn has_duplicates(items: impl Iterator<Item = NodeId>) -> bool {
    let mut last = None;
    for item in items {
        if last.replace(item) == Some(item) {
            return true;
        }
    }
    false
}

/// Requires what an operator stated to fit the record. It may be nothing.
fn check_reason(reason: &str) -> Result<(), Rejected> {
    if reason.len() <= MAX_REASON {
        Ok(())
    } else {
        Err(Rejected::Invalid)
    }
}

/// The parts of `copies` inside `stretches`, in the order of `copies`.
fn clip(copies: &[Copies], stretches: &[OffsetRange]) -> Vec<Copies> {
    copies
        .iter()
        .flat_map(|copy| {
            stretches.iter().filter_map(|stretch| {
                Some(Copies {
                    node: copy.node,
                    range: intersect(copy.range, *stretch)?,
                })
            })
        })
        .collect()
}

/// Sorts `copies` and joins the ranges of one node that touch, so that a
/// node covers each offset at most once.
fn normalize(mut copies: Vec<Copies>) -> Vec<Copies> {
    copies.sort_unstable();
    let mut joined: Vec<Copies> = Vec::with_capacity(copies.len());
    for copy in copies {
        if let Some(last) = joined.last_mut()
            && last.node == copy.node
            && last
                .range
                .last()
                .next()
                .is_none_or(|next| copy.range.first() <= next)
        {
            let end = last.range.last().max(copy.range.last());
            if let Some(range) = OffsetRange::new(last.range.first(), end) {
                last.range = range;
            }
        } else {
            joined.push(copy);
        }
    }
    joined
}

/// The first part of `stretch` that fewer than `need` nodes hold, and how
/// many do. `copies` must be normalized.
fn first_shortfall(
    stretch: OffsetRange,
    copies: &[Copies],
    need: u32,
) -> Option<(OffsetRange, u32)> {
    // Copies that start, and copies that ended just before, each offset.
    let mut edges: BTreeMap<Offset, (u32, u32)> = BTreeMap::new();
    edges.insert(stretch.first(), (0, 0));
    for held in copies.iter().filter_map(|c| intersect(c.range, stretch)) {
        edges.entry(held.first()).or_default().0 += 1;
        if let Some(next) = held.last().next() {
            edges.entry(next).or_default().1 += 1;
        }
    }
    let mut have = 0;
    let mut edges = edges.into_iter().peekable();
    while let Some((first, (started, ended))) = edges.next() {
        if first > stretch.last() {
            break;
        }
        have = have + started - ended;
        if have < need {
            let next = edges.peek().map(|(next, _)| next.get() - 1);
            let last = next.and_then(Offset::new).unwrap_or(stretch.last());
            return OffsetRange::new(first, last.min(stretch.last())).map(|range| (range, have));
        }
    }
    None
}
