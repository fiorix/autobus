//! Deterministic apply: the way of a superseded epoch from closing to
//! recovered, and what an operator declares lost or gives up.
//!
//! The end, the loss and the repair range are derived here from recorded
//! and supplied evidence. Evidence is merged into a copy of the epoch,
//! which replaces the original only once the whole command is valid.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use autobus_core::codec::Encode;
use autobus_core::id::{ClientKey, EpochKey, Incarnation, Member, NodeId, Offset, Slot};
use autobus_core::range::{LossRange, OffsetRange, retained};
use autobus_core::registry::{
    Applied, Command, CommitReport, DurableReport, FenceReceipt, Outcome, Phase, Rejected,
    RepairReceipt, SealAnswer, StopEvidence, TailReport,
};
use sha2::{Digest, Sha256};

use crate::apply::{Changes, MAX_REASON};
use crate::state::{
    Abandonment, AdminResult, Copies, DecisionState, EpochState, Fence, Forced, MAX_ADMIN_RESULTS,
    MemberState, Receipt, State,
};

/// Where an epoch sits in the state.
#[derive(Clone, Copy)]
pub(crate) struct Place {
    pub shard: usize,
    pub epoch: usize,
}

/// What the evidence says about the end of an epoch.
struct End {
    offset: Offset,
    losses: Vec<LossRange>,
}

impl End {
    /// The end at `offset` of an epoch that can have held more.
    fn unknown_after(offset: Offset) -> Self {
        let lost = offset.next().and_then(LossRange::unknown_tail);
        Self {
            offset,
            losses: lost.into_iter().collect(),
        }
    }
}

impl State {
    pub(crate) fn locate(&self, key: EpochKey) -> Result<Place, Rejected> {
        let shard = self.shard(key.shard).ok_or(Rejected::UnknownEpoch)?;
        let epoch = shard.position(key).ok_or(Rejected::UnknownEpoch)?;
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

    fn commit(&mut self, at: Place, epoch: EpochState, changes: &mut Changes) {
        changes.shards.insert(epoch.key.shard);
        self.shards[at.shard].epochs[at.epoch] = Arc::new(epoch);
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
        self.commit(at, epoch, changes);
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
            let member = epoch.member_mut(answer.fence.member)?;
            // The refusal of an epoch is permanent, so the first receipt
            // stays and a repeat adds nothing.
            member.fence.get_or_insert(Fence {
                answered_by: answer.fence.answered_by,
                applied: answer.fence.applied,
            });
            if let Some(tail) = &answer.tail {
                member.merge_tail(tail)?;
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
        self.require_unbanned(by)?;
        // A restart keeps the store, so any boot from the assigned one
        // through the current one can have synced the fence.
        let same_store = by.generation == member.generation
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

    pub(crate) fn fenced(
        &mut self,
        slot: Slot,
        key: EpochKey,
        answers: &[SealAnswer],
        changes: &mut Changes,
    ) -> Outcome {
        let (at, mut epoch) = self.draft(key, &[Phase::Closing, Phase::Fenced])?;
        if answers.is_empty() {
            return Err(Rejected::Invalid);
        }
        self.merge_answers(&mut epoch, slot, answers)?;
        if epoch.phase == Phase::Closing {
            self.transition(at, epoch, Phase::Fenced, slot, changes);
        } else {
            self.commit(at, epoch, changes);
        }
        Ok(Applied::Fenced {
            phase: Phase::Fenced,
        })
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
        self.merge_answers(&mut epoch, slot, answers)?;
        self.merge_progress(&mut epoch, commits, &[])?;
        // Recovery in one step skips the repair that would verify the
        // copies, so an earlier answer cannot stand in for a current one.
        let clean: BTreeSet<NodeId> = answers
            .iter()
            .filter(|a| a.tail.as_ref().is_some_and(|tail| tail.clean))
            .map(|a| a.fence.member.node)
            .collect();
        let missing: Vec<NodeId> = epoch.nodes().filter(|node| !clean.contains(node)).collect();
        if !missing.is_empty() {
            return Err(Rejected::IncompleteEvidence { missing });
        }
        let end = epoch.find_end(&BTreeSet::new())?;
        let offset = end.offset;
        epoch.decide(slot, end, &BTreeSet::new());
        epoch.locations = epoch.history_copies(offset);
        self.transition(at, epoch, Phase::Recovered, slot, changes);
        Ok(Applied::SealClean {
            decided_at: slot,
            end: offset,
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
        let end = epoch.find_end(&BTreeSet::new())?;
        let applied = Applied::Decided {
            decided_at: slot,
            version: 0,
            end: end.offset,
            losses: end.losses.clone(),
            repair: epoch.decide(slot, end, &BTreeSet::new()),
        };
        self.transition(at, epoch, Phase::Decided, slot, changes);
        Ok(applied)
    }

    pub(crate) fn advance_proven(
        &mut self,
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
        self.commit(at, epoch, changes);
        Ok(applied)
    }

    pub(crate) fn stop_sequencer(
        &mut self,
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
            StopEvidence::ProcessExited { attested_by } => self.require_unbanned(*attested_by)?,
            StopEvidence::Stopped { .. } => {}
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
                self.require_unbanned(*sequencer)?;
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
            StopEvidence::Operator { .. } => {}
        }
        epoch.stop.get_or_insert_with(|| evidence.clone());
        self.commit(at, epoch, changes);
        Ok(Applied::StopSequencer)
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
        let copies: Vec<Copies> = receipts
            .iter()
            .flat_map(|receipt| {
                let node = receipt.holder.node;
                receipt.ranges.iter().map(move |range| Copies {
                    node,
                    range: *range,
                })
            })
            .collect();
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

        let mut locations = epoch.history_copies(epoch.repair_from());
        locations.extend(clip(&copies, &epoch.retained()));
        epoch.locations = normalize(locations);
        epoch.receipts = receipts;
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
        let gone: BTreeSet<NodeId> = holders.iter().map(|h| h.node).collect();
        if answers.iter().any(|a| gone.contains(&a.fence.member.node)) {
            return Err(Rejected::Invalid);
        }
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
                let end = epoch.find_end(&gone)?;
                if (end.offset, &end.losses) != (reviewed.end, &reviewed.losses) {
                    return Err(Rejected::ReviewChanged { end: end.offset });
                }
                epoch.decide(slot, end, &gone);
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
        let nobody_left = epoch.nodes().collect();
        epoch.decide(slot, End::unknown_after(Offset::ZERO), &nobody_left);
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
        if sequencers.chain(members).any(|by| self.is_banned(by)) {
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
        let end = End::unknown_after(Offset::ZERO);
        let decision = DecisionState {
            decided_at: abandonment.slot,
            version: 0,
            end: end.offset,
            losses: end.losses,
            sources: Vec::new(),
            retained_bytes: 0,
        };
        self.recovered == Some(abandonment.slot)
            && self.decision == Some(decision)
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
                .clean_tail()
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

    /// Rules on a commit proven above a clean tail. The sequencer committed
    /// only what every member had accepted, and a clean tail holds all of
    /// that, so one of the two statements is false. Capping the commit at
    /// the tail would drop acknowledged records without a gap.
    fn check_commit(&self) -> Result<(), Rejected> {
        let committed = self.committed;
        let short = |m: &&MemberState| m.clean_tail().is_some_and(|tail| tail < committed);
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

    /// Derives the end from the tail reports of every member not in `gone`.
    ///
    /// One clean tail is enough, because it holds every record that all
    /// members accepted; the lowest needs the least repair. Without one,
    /// every member has to answer before the longest verified prefix can
    /// stand for the epoch, and what followed it is unknown.
    fn find_end(&self, gone: &BTreeSet<NodeId>) -> Result<End, Rejected> {
        let members = || {
            self.members
                .iter()
                .filter(|m| !gone.contains(&m.replica.node))
        };
        if let Some(offset) = members().filter_map(MemberState::clean_tail).min() {
            return Ok(End {
                offset,
                losses: Vec::new(),
            });
        }
        self.require_tails(gone)?;
        let offset = members()
            .filter_map(|m| m.tail.as_ref())
            .map(|tail| tail.tail)
            .max()
            .unwrap_or(Offset::ZERO);
        Ok(End::unknown_after(offset))
    }

    /// Fixes the end. Returns the stretches that need verified copies.
    fn decide(&mut self, slot: Slot, end: End, gone: &BTreeSet<NodeId>) -> Vec<OffsetRange> {
        let mut sources = Vec::new();
        let mut retained_bytes = 0;
        for member in &self.members {
            let node = member.replica.node;
            let Some(tail) = member.tail.as_ref().filter(|_| !gone.contains(&node)) else {
                continue;
            };
            let prefix = OffsetRange::after(Offset::ZERO, tail.tail);
            let held = prefix.into_iter().chain(tail.beyond.iter().copied());
            sources.extend(held.map(|range| Copies { node, range }));
            if tail.tail == end.offset {
                retained_bytes = retained_bytes.max(tail.retained_bytes);
            }
        }
        let stretches = retained(Offset::ZERO, end.offset, &end.losses);
        self.decision = Some(DecisionState {
            decided_at: slot,
            version: 0,
            end: end.offset,
            losses: end.losses,
            sources: clip(&normalize(sources), &stretches),
            retained_bytes,
        });
        self.cap_progress();
        self.repair()
    }

    /// Everything the decided epoch retains.
    fn retained(&self) -> Vec<OffsetRange> {
        self.decision
            .as_ref()
            .map(|d| retained(Offset::ZERO, d.end, &d.losses))
            .unwrap_or_default()
    }

    /// The copies of the retained records through `through` that members
    /// verified when they answered the seal.
    fn history_copies(&self, through: Offset) -> Vec<Copies> {
        self.decision
            .as_ref()
            .map(|d| clip(&d.sources, &retained(Offset::ZERO, through, &d.losses)))
            .unwrap_or_default()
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
        let Some(decision) = &mut self.decision else {
            return Err(wrong_state);
        };
        let overlaps = |loss: &LossRange| {
            loss.first() <= range.last() && loss.last().is_none_or(|last| range.first() <= last)
        };
        if range.last() > decision.end || decision.losses.iter().any(overlaps) {
            return Err(Rejected::Invalid);
        }
        let listed = decision
            .sources
            .iter()
            .chain(&self.locations)
            .filter(|copies| intersect(copies.range, range).is_some())
            .map(|copies| copies.node);
        // A member that never reported its tail may still hold what it once
        // proved durable.
        let silent = self
            .members
            .iter()
            .filter(|m| m.tail.is_none() && m.durable >= range.first())
            .map(|m| m.replica.node);
        let missing: BTreeSet<NodeId> = listed
            .chain(silent)
            .filter(|node| !gone.contains(node))
            .collect();
        if !missing.is_empty() {
            return Err(Rejected::IncompleteEvidence {
                missing: missing.into_iter().collect(),
            });
        }
        decision.version = decision.version.checked_add(1).ok_or(Rejected::Exhausted)?;
        decision.losses.push(LossRange::bounded(range));
        decision.losses.sort_unstable();
        let stretches = retained(Offset::ZERO, decision.end, &decision.losses);
        decision.sources = clip(&decision.sources, &stretches);
        self.locations = clip(&self.locations, &stretches);
        Ok(())
    }
}

impl MemberState {
    fn clean_tail(&self) -> Option<Offset> {
        self.tail
            .as_ref()
            .filter(|tail| tail.clean)
            .map(|tail| tail.tail)
    }

    /// Records a tail report after checking it against itself and against
    /// what the member said before.
    fn merge_tail(&mut self, tail: &TailReport) -> Result<(), Rejected> {
        let contradiction = Rejected::Contradiction {
            node: self.replica.node,
        };
        let mut tail = tail.clone();
        tail.beyond.sort_unstable();
        tail.unavailable.sort_unstable();
        let mut above: Vec<OffsetRange> = Vec::new();
        above.extend(&tail.beyond);
        above.extend(&tail.unavailable);
        above.sort_unstable();
        let disjoint = above
            .windows(2)
            .all(|pair| pair[0].last() < pair[1].first());
        let above_tail = above.iter().all(|range| range.first() > tail.tail);
        // A range that touches the tail would have extended it.
        let after_hole = tail
            .beyond
            .first()
            .is_none_or(|range| Some(range.first()) > tail.tail.next());
        // Nothing is trimmed, so a report that starts above zero is missing
        // records it should hold.
        let from_start = tail.floor == Offset::ZERO;
        let sized = (tail.tail == Offset::ZERO) == (tail.retained_bytes == 0);
        // Stores accept no hole, so a clean tail has nothing above it, and
        // it cannot end below what the member proved durable.
        let whole = !tail.clean || (above.is_empty() && self.durable <= tail.tail);
        // A fenced member accepts nothing more: a clean tail never moves,
        // damage can only shorten it, and nothing makes a dirty one clean.
        let repeats = match &self.tail {
            Some(earlier) if earlier.clean => {
                tail.tail == earlier.tail || (!tail.clean && tail.tail < earlier.tail)
            }
            Some(_) => !tail.clean,
            None => true,
        };
        if !(disjoint && above_tail && after_hole && from_start && sized && whole && repeats) {
            return Err(contradiction);
        }
        self.durable = self.durable.max(tail.tail);
        self.tail = Some(match &self.tail {
            Some(earlier) => withdraw(earlier, tail),
            None => tail,
        });
        Ok(())
    }
}

/// `later` without anything that `earlier` or it says is damaged or gone.
///
/// Reports carry no order, so the later one can be a delayed copy from
/// before the damage. A fenced member gains no records, and what it verifies
/// again it can prove with a repair receipt.
fn withdraw(earlier: &TailReport, later: TailReport) -> TailReport {
    let held = |report: &TailReport| {
        let prefix = OffsetRange::after(Offset::ZERO, report.tail);
        union(
            prefix
                .into_iter()
                .chain(report.beyond.iter().copied())
                .collect(),
        )
    };
    let mut withdrawn = without(&held(earlier), &held(&later));
    withdrawn.extend(&earlier.unavailable);
    withdrawn.extend(&later.unavailable);
    let withdrawn = union(withdrawn);
    let mut beyond = without(&held(&later), &withdrawn);
    let from_start = beyond.first().map(OffsetRange::first) == Offset::ZERO.next();
    let tail = if from_start {
        beyond.remove(0).last()
    } else {
        Offset::ZERO
    };
    TailReport {
        clean: later.clean,
        floor: later.floor,
        tail,
        beyond,
        unavailable: withdrawn,
        committed: earlier.committed.max(later.committed),
        // Between two reported tails the size is unknown. The larger one
        // can only shrink the write budget.
        retained_bytes: if tail == Offset::ZERO {
            0
        } else if tail == earlier.tail {
            earlier.retained_bytes
        } else {
            later.retained_bytes
        },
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

fn intersect(a: OffsetRange, b: OffsetRange) -> Option<OffsetRange> {
    OffsetRange::new(a.first().max(b.first()), a.last().min(b.last()))
}

/// `ranges` in ascending order, with those that touch joined.
fn union(mut ranges: Vec<OffsetRange>) -> Vec<OffsetRange> {
    ranges.sort_unstable();
    let mut joined: Vec<OffsetRange> = Vec::with_capacity(ranges.len());
    for range in ranges {
        let touching = joined
            .last()
            .filter(|last| last.last().next().is_none_or(|next| range.first() <= next));
        match touching.and_then(|t| OffsetRange::new(t.first(), t.last().max(range.last()))) {
            Some(whole) => {
                joined.pop();
                joined.push(whole);
            }
            None => joined.push(range),
        }
    }
    joined
}

/// The parts of `ranges` outside `holes`. Both must be ascending and
/// disjoint, and so is the result.
fn without(ranges: &[OffsetRange], holes: &[OffsetRange]) -> Vec<OffsetRange> {
    let mut left = Vec::new();
    for range in ranges {
        let mut rest = Some(*range);
        for hole in holes {
            let Some(whole) = rest.filter(|rest| intersect(*rest, *hole).is_some()) else {
                continue;
            };
            let below = hole.first().get().checked_sub(1).and_then(Offset::new);
            left.extend(below.and_then(|below| OffsetRange::new(whole.first(), below)));
            let above = hole.last().next();
            rest = above.and_then(|above| OffsetRange::new(above, whole.last()));
        }
        left.extend(rest);
    }
    left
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
