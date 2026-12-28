//! What an engine does for the registries of other nodes, and they for it.

use std::cmp::Ordering;
use std::time::Duration;

use autobus_core::id::{NodeId, ReplicaId, Slot};
use autobus_core::peer::{LinkClass, Origin, PeerId};
use autobus_core::registry::{
    Changed, Command, HaltReason, NodeView, Proposal, ProposalId, RegistryEvent, RegistryView,
    SubmitError,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{RegistryMessage, RelayRefusal};
use bytes::Bytes;

use super::{Engine, Failure, Open, Submission, refused};
use crate::consensus::{member, mono_time};
use crate::files::Files;
use crate::inspect::receive;
use crate::log::OpenError;
use crate::machine::{Registry, read_proposal};
use crate::record::{Fate, Settled};
use crate::relay::{Known, Name, Verdict, check_sender};
use crate::transfer::{Snapshot, SnapshotPull, Wanted};

/// How long a change of the voters that could not be proposed waits.
const DRIVE_AGAIN: Duration = Duration::from_secs(1);

/// What a voter can put to consensus about who votes.
struct Drive {
    /// The slot that recorded the change.
    of: Slot,
    voters: Vec<ReplicaId>,
}

impl<F: Files> Engine<F> {
    /// Answers what other nodes sent. Every slot handed out so far has to be
    /// applied, so that the state and that of the replica belong together.
    pub(super) fn read_letters(
        &mut self,
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), HaltReason> {
        for (origin, message) in std::mem::take(&mut self.letters) {
            // It can have been shut out after it sent this, or in this turn.
            if !belongs(&origin, &message) || self.registry.is_shut_out(origin.peer) {
                continue;
            }
            match message {
                RegistryMessage::Relay { id, proposal } => {
                    if let Err(refusal) = self.carry(origin, id, proposal, events) {
                        self.answer(origin, id, Err(refusal));
                    }
                }
                RegistryMessage::Relayed { id, result } => {
                    self.relayed(origin.peer.node, &id, result, events)?;
                }
                RegistryMessage::SnapshotRead {
                    read,
                    through,
                    at_least,
                    offset,
                    max_bytes,
                } => {
                    let wanted = Wanted {
                        read,
                        through,
                        at_least,
                        offset,
                        max_bytes,
                    };
                    // To make one costs a pass over everything.
                    let is_far_enough = self.registry.applied() >= Some(at_least);
                    let latest = || is_far_enough.then(|| latest(&self.registry, &self.replica))?;
                    let part = self.offer.answer(self.now, &wanted, latest);
                    self.outbox.reply(origin, part);
                }
                RegistryMessage::SnapshotPart { .. } | RegistryMessage::SnapshotGone { .. } => {
                    self.fetched(origin.peer.node, message);
                }
                RegistryMessage::Heartbeat(_)
                | RegistryMessage::HeartbeatSeen(_)
                | RegistryMessage::Probe(_)
                | RegistryMessage::ProbeSeen(_) => self.hear(origin, &message),
                RegistryMessage::Rebound { replica } => {
                    if replica > ReplicaId(self.replica.id().0) {
                        return Err(HaltReason::Rebound { replica });
                    }
                }
                RegistryMessage::Consensus(_) => {}
            }
        }
        Ok(())
    }

    /// Puts the proposal of another node to consensus, or says why not.
    fn carry(
        &mut self,
        origin: Origin,
        id: ProposalId,
        payload: Bytes,
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), RelayRefusal> {
        if !self.replica.is_member() {
            return Err(RelayRefusal::NotVoter);
        }
        // Once decided, it would stop every voter that cannot decode it.
        let (Ok(proposal), Some(view)) = (self.proposal_in(&payload), self.registry.view()) else {
            return Err(RelayRefusal::Unknown);
        };
        // What this node knows of a proposal is for its sender alone.
        check_sender(origin.peer, id, &proposal, &view)?;
        // The sender has read of an update that this voter has yet to apply.
        // Before that the entry would stop whoever runs the binary from before.
        if proposal.version > view.cluster.cluster_version {
            return Err(RelayRefusal::Busy);
        }
        // If this voter has not read of the boot yet, it knows nothing of
        // what that process proposed either.
        let boot = view.nodes.get(&origin.peer.node).and_then(|n| n.boot);
        if proposal.from.is_some() && boot == origin.peer.boot {
            match self.registry.fate(&proposal) {
                Fate::Open => {}
                Fate::Settled(settled) => {
                    self.answer(origin, id, Ok(settled.slot));
                    return Ok(());
                }
                Fate::Lost => return Err(RelayRefusal::Unknown),
            }
        }
        match self.carried.look_up(origin, &id, &payload) {
            Known::No => {}
            Known::Pending => return Ok(()),
            Known::Conflict => return Err(RelayRefusal::Unknown),
            Known::Full => return Err(RelayRefusal::Busy),
        }
        if let Some((node, boot)) = replaced(&proposal, &view)? {
            let name = (origin.peer.node, id);
            if self.carried.is_refused(&name, boot) {
                return Err(RelayRefusal::Running { boot });
            }
            let probe = self.next_probe;
            self.next_probe += 1;
            events.push(RegistryEvent::ProbeNode {
                probe,
                node: origin.peer.node,
                url: node.url.clone(),
                key: node.key,
            });
            let hold = (probe, boot);
            self.carried.hold(self.now, origin, id, payload, hold);
            return Ok(());
        }
        self.carried.propose(self.now, origin, id, &payload);
        self.submitted
            .push(Submission::carried(origin.peer.node, id, payload));
        Ok(())
    }

    /// Takes the answer to a `ProbeNode`, for the boot that waits for it or
    /// for the voter that wants to know who can be reached. Only the process
    /// that was looked for is proof that it still runs. If another one has
    /// taken its place, the boot that expects it is rejected wherever it
    /// applies.
    pub fn probed(&mut self, now: MonoTime, probe: u64, answer: Option<PeerId>) {
        self.now = self.now.max(now);
        let Some((name, boot)) = self.carried.held(probe) else {
            return self.contact.liveness.dialed(probe, answer);
        };
        let runs = answer.is_some_and(|peer| peer.node == name.0 && peer.boot == Some(boot));
        if !runs {
            return self.release(&name);
        }
        let view = self.registry.view();
        let current = |node| view.as_ref()?.nodes.get(&node)?.boot;
        self.carried.refuse(&name, boot, current);
        if let Some(origin) = self.carried.forget(&name) {
            self.answer(origin, name.1, Err(RelayRefusal::Running { boot }));
        }
    }

    /// Lets a boot go on after the process that it replaces was looked for.
    fn release(&mut self, name: &Name) {
        if let Some(payload) = self.carried.release(self.now, name) {
            self.submitted
                .push(Submission::carried(name.0, name.1, payload));
        }
    }

    pub(super) fn answer(
        &self,
        origin: Origin,
        id: ProposalId,
        result: Result<Slot, RelayRefusal>,
    ) {
        self.outbox
            .reply(origin, RegistryMessage::Relayed { id, result });
    }

    fn relayed(
        &mut self,
        voter: NodeId,
        id: &ProposalId,
        result: Result<Slot, RelayRefusal>,
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), HaltReason> {
        match self.errands.answered(self.now, voter, id, result) {
            // A node without a vote asks for news only now and then. This
            // makes it ask at once.
            Some(Verdict::Decided) => {
                let _ = self.call(|replica, now| replica.read_barrier(now));
            }
            Some(Verdict::Running { boot }) => {
                self.errands.remove(id);
                events.extend(self.open.remove(id).map(|open| RegistryEvent::Refused {
                    request: open.request,
                    reason: SubmitError::Running { boot },
                }));
            }
            Some(Verdict::TooOld { need }) => {
                return Err(HaltReason::UnsupportedVersion { needed: need });
            }
            None => {}
        }
        Ok(())
    }

    /// What this voter could put to consensus now for the recorded change of
    /// the voters. If that was called off, it is a change to the voters that
    /// there are, after which consensus ignores all that were proposed
    /// before.
    ///
    /// A change waits until every new voter is up, was heard here and has
    /// caught up: without them it could not be undone. If one leaves, that
    /// goes for more than half of the others, and what was decided before
    /// the present voters has to be safe without it.
    fn ready_change(&self) -> Option<Drive> {
        let view = self.registry.view()?;
        let change = view.cluster.change.as_ref()?;
        let present = &view.cluster.voters;
        let is_possible = change.cancelled || self.impossible != Some(change.requested);
        let is_open = change.effective.is_none() && is_possible;
        // Consensus takes a change for one of the voters that it knows by
        // then, so one that only an old state shows as open could undo what
        // came after it.
        if !is_open || self.driving.is_some() || !self.replica.is_member() || !self.is_level() {
            return None;
        }
        let liveness = &self.contact.liveness;
        let next = self.registry.next_slot();
        let has_caught_up = |voter: &&ReplicaId| {
            member(**voter) == self.replica.id()
                || view.nodes.iter().any(|(id, node)| {
                    node.replica == **voter
                        && node.up
                        && liveness.has_caught_up(self.now, *id, change.requested, next)
                })
        };
        let voters = if change.cancelled {
            present
        } else {
            &change.voters
        };
        let mut new = voters.iter().filter(|voter| !present.contains(voter));
        let may_leave = || {
            let ready = voters.iter().filter(has_caught_up).count();
            self.voters_hold_all() && 2 * ready > voters.len()
        };
        let is_ready = new.all(|voter| has_caught_up(&voter))
            && (present.iter().all(|voter| voters.contains(voter)) || may_leave());
        is_ready.then(|| Drive {
            of: change.requested,
            voters: voters.clone(),
        })
    }

    /// When this voter puts the change to consensus that waits, if it could.
    /// The leader does so at once. But it may be the one that cannot reach a
    /// new voter, so the others follow, one after the other. If two of them
    /// do, consensus ignores the second.
    pub(super) fn drives_from(&self) -> Option<MonoTime> {
        let change = self.ready_change()?;
        let since = self.ready.filter(|(of, _)| *of == change.of);
        let since = since.map_or(self.now, |(_, since)| since);
        let rank = u32::try_from(self.voters_before()?.len()).unwrap_or(u32::MAX);
        let turn = since + self.patience().saturating_mul(rank);
        Some(turn.min(self.leads_from()?).max(self.drive_from))
    }

    /// Puts the recorded change of the voters to consensus when it is time.
    /// If something else is decided first, it is dropped there and comes
    /// again.
    pub(super) fn drive_change(&mut self) {
        let Some(change) = self.ready_change() else {
            return;
        };
        if self.ready.is_none_or(|(of, _)| of != change.of) {
            self.ready = Some((change.of, self.now));
        }
        if self.drives_from().is_none_or(|at| at > self.now) {
            return;
        }
        let voters: Vec<_> = change.voters.iter().copied().map(member).collect();
        let order = voters.clone();
        match self.call(|replica, now| replica.propose_reconfiguration(now, voters, order)) {
            Ok(id) => self.driving = Some(id),
            // Apply records nothing of the kind.
            Err(quepaxa::Error::InvalidMembership(_)) => self.impossible = Some(change.of),
            Err(_) => self.drive_from = self.now + DRIVE_AGAIN,
        }
    }

    /// Sends whatever is due to other nodes.
    pub(super) fn send_due(&mut self) {
        let now = self.now;
        if self.errands.deadline().is_some_and(|at| at <= now) {
            let voters = self.other_voters();
            self.errands.run(now, &voters, |to, id, proposal| {
                let message = RegistryMessage::Relay { id, proposal };
                self.outbox.send(to, LinkClass::Control, message)
            });
        }
        if let Some((from, pull)) = &mut self.pull {
            match pull.poll(now) {
                Ok(Some(request)) => {
                    self.outbox.send(*from, LinkClass::Bulk, request);
                }
                Ok(None) => {}
                // The replica asks again if it still needs one.
                Err(_) => self.pull = None,
            }
        }
        self.offer.expire(now);
    }

    /// Starts to read a snapshot from `peer`, which no longer has the slots
    /// that this replica needs.
    pub(super) fn fetch(&mut self, peer: quepaxa::NodeId, through: Slot) {
        let Some(node) = self.node_of(peer) else {
            return;
        };
        // Whoever answers at all is better than somebody who may be gone.
        let stays = |(source, pull): &(NodeId, SnapshotPull)| *source == node || !pull.falters();
        if !self.pull.as_ref().is_some_and(stays) {
            let pull = SnapshotPull::new(self.now, self.next_read, through);
            self.next_read = self.next_read.wrapping_add(1);
            self.pull = Some((node, pull));
        }
    }

    fn fetched(&mut self, from: NodeId, message: RegistryMessage) {
        let Some((source, pull)) = &mut self.pull else {
            return;
        };
        if *source != from {
            return;
        }
        match pull.receive(self.now, message) {
            Ok(None) => {}
            Ok(Some(snapshot)) => {
                self.arrived = Some((from, snapshot));
                self.pull = None;
            }
            Err(_) => self.pull = None,
        }
    }

    /// Has what a transfer brings arrive without one.
    #[cfg(test)]
    pub(crate) fn bring(&mut self, from: NodeId, snapshot: Snapshot) {
        self.arrived = Some((from, snapshot));
    }

    /// Goes on from the snapshot of node `from`, unless the log has caught
    /// up in the meantime.
    pub(super) fn install(
        &mut self,
        from: NodeId,
        snapshot: Snapshot,
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), Failure> {
        let own = self.registry.applied();
        if own >= Some(snapshot.through) {
            return Ok(());
        }
        // It is tried out before anything changes here. The version comes first
        // in that: with a later one the consensus state can be of a kind that
        // this binary does not read, and it is not damaged then.
        let replica = ReplicaId(self.replica.id().0);
        let latest = self.registry.latest();
        let registry = match receive(snapshot.clone(), &self.genesis, replica, latest) {
            Ok(registry) if self.can_follow(&registry) => registry,
            Ok(other) => {
                // One of a later generation can go on from here, and is no
                // other history. This is asked for again and again, and stays
                // the same.
                if let Some(own) = own
                    && other.comes_from(&self.registry).is_err()
                    && self.strangers.insert(from)
                {
                    let theirs = snapshot.through;
                    events.push(RegistryEvent::OtherHistory {
                        node: from,
                        own,
                        theirs,
                    });
                }
                return Ok(());
            }
            Err(OpenError::Unsupported { needed }) => {
                return Err(HaltReason::UnsupportedVersion { needed }.into());
            }
            // The other node is damaged, or of another cluster.
            _ => return Ok(()),
        };
        let through = quepaxa::Slot(snapshot.through.0);
        let is_newer = self
            .replica
            .can_install_snapshot(through, &snapshot.core)
            .unwrap_or(false);
        if !is_newer {
            return Ok(());
        }
        self.registry = registry;
        #[cfg(test)]
        self.trail.applied(&self.registry);
        let changed = Changed {
            all: true,
            ..Changed::default()
        };
        self.announce(changed, events);
        // Any of the slots that were skipped may hold one of these. If the
        // state knows of none, a copy that comes later is the first.
        for (id, payload) in self.errands.all() {
            match self.fate(&payload) {
                Fate::Open => {}
                Fate::Settled(settled) => self.conclude(&id, Some(settled), events),
                Fate::Lost => self.conclude(&id, None, events),
            }
        }
        // An older snapshot of this node has nothing left to replace.
        self.snapshot = None;
        self.written = super::Written::default();
        let core = snapshot.core.clone();
        self.replacement = Some(snapshot);
        let installed = self
            .call(|replica, now| replica.install_snapshot(now, through, core))
            .map_err(refused)?;
        if installed {
            Ok(())
        } else {
            Err(HaltReason::Storage.into())
        }
    }

    /// Whether `other` is a later state of this registry, in its generation.
    fn can_follow(&self, other: &Registry) -> bool {
        let generation = |registry: &Registry| registry.view()?.active_generation();
        other.comes_from(&self.registry).is_ok() && generation(other) == generation(&self.registry)
    }

    /// A proposal that may be decided in one of the next slots.
    fn proposal_in(&self, payload: &Bytes) -> Result<Proposal, HaltReason> {
        let (next, latest) = (self.registry.next_slot(), self.registry.latest());
        read_proposal(next, payload, latest)
    }

    /// What the state tells of a proposal whose slot this node did not see.
    pub(super) fn fate(&self, payload: &Bytes) -> Fate {
        self.proposal_in(payload)
            .map_or(Fate::Lost, |proposal| self.registry.fate(&proposal))
    }

    /// Ends a proposal of this node with what became of it, or with `None`
    /// if that cannot be found out.
    pub(super) fn conclude(
        &mut self,
        id: &ProposalId,
        settled: Option<Settled>,
        events: &mut Vec<RegistryEvent>,
    ) {
        self.errands.remove(id);
        if let Some(Open { request, .. }) = self.open.remove(id) {
            events.push(match settled {
                Some(Settled { slot, outcomes }) => RegistryEvent::Completed {
                    request,
                    slot,
                    outcomes,
                },
                None => RegistryEvent::Unknown { request },
            });
        }
    }

    /// The nodes that vote, without this one and with the leader first.
    pub(super) fn other_voters(&self) -> Vec<NodeId> {
        let members = self.replica.members();
        let others = members.iter().filter(|m| m.id != self.replica.id());
        others.filter_map(|m| self.node_of(m.id)).collect()
    }

    /// The member ID that this node has by now, if its own state shows that it
    /// got another one than the one that this process runs with.
    pub(super) fn successor(&self) -> Option<ReplicaId> {
        let own = ReplicaId(self.replica.id().0);
        let view = self.registry.view()?;
        let mut nodes = view.nodes.values();
        let node = nodes.find(|node| node.rebind.is_some_and(|last| last.previous == own))?;
        Some(node.replica)
    }

    pub(super) fn node_of(&self, replica: quepaxa::NodeId) -> Option<NodeId> {
        let view = self.registry.view()?;
        let mut nodes = view.nodes.iter();
        nodes
            .find(|(_, node)| member(node.replica) == replica)
            .map(|(id, _)| *id)
    }

    /// From when on this voter leads if none of those before it says
    /// anything until then. `None` if it is no voter.
    pub(super) fn leads_from(&self) -> Option<MonoTime> {
        let patience = self.patience();
        // A voter that does not lead has little to say in consensus.
        let heard = |voter: quepaxa::MemberView| {
            let node = self.node_of(voter.id);
            let health = node.and_then(|node| self.contact.liveness.last_heard(node));
            voter.last_heard.map(mono_time).max(health)
        };
        let before = self.voters_before()?.into_iter();
        let silent = before.map(|voter| heard(voter).unwrap_or(MonoTime::ZERO) + patience);
        Some(silent.max().unwrap_or(MonoTime::ZERO))
    }

    /// The voters that lead rather than this one. One that is not up comes
    /// after all that are: most voters cannot reach it, so whatever it led
    /// would wait, and one that is shut out counts as down for good. `None`
    /// if this node is no voter, or shut out itself.
    fn voters_before(&self) -> Option<Vec<quepaxa::MemberView>> {
        if !self.replica.is_member() {
            return None;
        }
        let view = self.registry.view()?;
        let is_down = |id| {
            let mut nodes = view.nodes.values();
            !nodes.any(|node| node.up && member(node.replica) == id)
        };
        let own = |node: &&NodeView| member(node.replica) == self.replica.id();
        let own = view.nodes.values().find(own);
        if own.is_some_and(|node| !node.state.is_member()) {
            return None;
        }
        let members = self.replica.members();
        let own = members.iter().position(|m| m.id == self.replica.id());
        let own = (is_down(self.replica.id()), own);
        let ranked = members.into_iter().enumerate();
        let before = ranked.filter(|(at, m)| (is_down(m.id), Some(*at)) < own);
        Some(before.map(|(_, member)| member).collect())
    }

    /// How long another node may be silent before it counts as gone.
    pub(super) fn patience(&self) -> Duration {
        let view = self.registry.view();
        Duration::from_millis(view.map_or(0, |view| view.cluster.settings.node_timeout_ms))
    }
}

/// The node that `proposal` boots and the boot that it replaces, if the
/// process of that may still run.
fn replaced<'a>(
    proposal: &Proposal,
    view: &'a RegistryView,
) -> Result<Option<(&'a NodeView, Slot)>, RelayRefusal> {
    let [
        Command::Boot {
            node,
            expected_prev,
            ..
        },
    ] = proposal.commands.as_slice()
    else {
        return Ok(None);
    };
    // A node that was admitted just now can be unknown here for a moment.
    let node = view.nodes.get(node).ok_or(RelayRefusal::Busy)?;
    match node.boot.cmp(expected_prev) {
        // The sender has read more of the log. Until this voter has, it
        // does not know whom to look for.
        Ordering::Less => Err(RelayRefusal::Busy),
        Ordering::Equal => Ok(node.boot.map(|boot| (node, boot))),
        // It replaces nobody any more: it is a copy of the current boot or
        // is rejected.
        Ordering::Greater => Ok(None),
    }
}

/// Whether `message` may arrive on the link of `origin`. A node sends what
/// it asks for and reports on links that it dialed, and an answer comes back
/// on the same one.
fn belongs(origin: &Origin, message: &RegistryMessage) -> bool {
    let (class, dialed) = match message {
        RegistryMessage::Relay { .. }
        | RegistryMessage::Heartbeat(_)
        | RegistryMessage::Probe(_) => (LinkClass::Control, false),
        RegistryMessage::Relayed { .. }
        | RegistryMessage::HeartbeatSeen(_)
        | RegistryMessage::ProbeSeen(_) => (LinkClass::Control, true),
        RegistryMessage::SnapshotRead { .. } => (LinkClass::Bulk, false),
        RegistryMessage::SnapshotPart { .. } | RegistryMessage::SnapshotGone { .. } => {
            (LinkClass::Bulk, true)
        }
        // Its class depends on what is inside, and that of the answer on it.
        RegistryMessage::Consensus(_) => (origin.class, false),
        RegistryMessage::Rebound { .. } => (origin.class, true),
    };
    (origin.class, origin.dialed) == (class, dialed)
}

pub(super) fn latest(registry: &Registry, replica: &quepaxa::Replica) -> Option<Snapshot> {
    registry.applied().map(|through| Snapshot {
        through,
        state: registry.snapshot().into(),
        core: replica.core_state(),
    })
}
