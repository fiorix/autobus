//! What an engine does for the registries of other nodes, and they for it.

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

use super::{Engine, Failure, Submission, refused};
use crate::consensus::{member, mono_time};
use crate::files::Files;
use crate::machine::{Registry, SnapshotError, decode_proposal};
use crate::relay::{Known, Verdict, check_sender};
use crate::transfer::{Snapshot, SnapshotPull, Wanted};

/// How long a change of the voters that could not be proposed waits.
const DRIVE_AGAIN: Duration = Duration::from_secs(1);

impl<F: Files> Engine<F> {
    /// Answers what other nodes sent. Every slot handed out so far has to be
    /// applied, so that the state and that of the replica belong together.
    pub(super) fn read_letters(
        &mut self,
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), HaltReason> {
        for (origin, message) in std::mem::take(&mut self.letters) {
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
                    let latest = || latest(&self.registry, &self.replica);
                    let part = self.offer.answer(self.now, &wanted, latest);
                    self.outbox.reply(origin, part);
                }
                RegistryMessage::SnapshotPart { .. } | RegistryMessage::SnapshotGone { .. } => {
                    self.fetched(origin.peer.node, message);
                }
                RegistryMessage::Consensus(_)
                | RegistryMessage::Heartbeat(_)
                | RegistryMessage::HeartbeatSeen(_)
                | RegistryMessage::Probe(_)
                | RegistryMessage::ProbeSeen(_) => {}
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
        match self.carried.look_up(origin, &id, &payload) {
            Known::No => {}
            Known::Pending => return Ok(()),
            Known::Decided(slot) => {
                self.answer(origin, id, Ok(slot));
                return Ok(());
            }
            Known::Conflict => return Err(RelayRefusal::WrongSender),
            Known::Full => return Err(RelayRefusal::Busy),
        }
        // Once decided, it would stop every voter that cannot decode it.
        let (Ok(proposal), Some(view)) = (
            decode_proposal(self.registry.next_slot(), &payload),
            self.registry.view(),
        ) else {
            return Err(RelayRefusal::Unknown);
        };
        check_sender(origin.peer, id, &proposal, &view)?;
        if let Some((node, state)) = booting(&proposal, &view)? {
            let probe = self.next_probe;
            self.next_probe += 1;
            events.push(RegistryEvent::ProbeNode {
                probe,
                node,
                url: state.url.clone(),
                key: state.key,
            });
            let until = self.now + self.patience();
            self.carried.hold(origin, id, payload, probe, until);
            return Ok(());
        }
        let until = self.now + self.patience();
        self.carried.propose(origin, id, &payload, until);
        self.submitted.push(Submission::carried(id, payload));
        Ok(())
    }

    /// Takes the answer to a `ProbeNode`. Only a process that shows the
    /// boot on record is proof that it still runs.
    pub fn probed(&mut self, now: MonoTime, probe: u64, answer: Option<PeerId>) {
        self.now = self.now.max(now);
        let Some((id, node)) = self.carried.held(probe) else {
            return;
        };
        let view = self.registry.view();
        let current = view.and_then(|view| view.nodes.get(&node)?.boot);
        match (answer, current) {
            (Some(peer), Some(boot)) if peer.node == node && peer.boot == Some(boot) => {
                if let Some(origin) = self.carried.forget(&id) {
                    self.answer(origin, id, Err(RelayRefusal::Running { boot }));
                }
            }
            _ => self.release(&id),
        }
    }

    /// Lets a boot go on after the process that it replaces was looked for.
    pub(super) fn release(&mut self, id: &ProposalId) {
        let until = self.now + self.patience();
        if let Some(payload) = self.carried.release(id, until) {
            self.submitted.push(Submission::carried(*id, payload));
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
            Some(Verdict::Unclear) => self.give_up(id, events),
            Some(Verdict::TooOld { need }) => {
                return Err(HaltReason::UnsupportedVersion { needed: need });
            }
            None => {}
        }
        Ok(())
    }

    /// The voters after the change that this voter has to put to consensus,
    /// if there is one. It waits until every new one is up: without them it
    /// could not be undone.
    pub(super) fn new_voters(&self) -> Option<Vec<quepaxa::NodeId>> {
        let view = self.registry.view()?;
        let change = view.cluster.change.as_ref()?;
        let leads = self.leads_from().is_some_and(|at| at <= self.now);
        if !leads || self.driving.is_some() || change.effective.is_some() {
            return None;
        }
        let is_ready = |voter: &ReplicaId| {
            view.cluster.voters.contains(voter)
                || view.nodes.values().any(|n| n.replica == *voter && n.up)
        };
        let ready = change.voters.iter().all(is_ready);
        ready.then(|| change.voters.iter().copied().map(member).collect())
    }

    /// Puts the recorded change of the voters to consensus. If something
    /// else is decided first, it is dropped there and comes again.
    pub(super) fn drive_change(&mut self) {
        if self.drive_from > self.now {
            return;
        }
        let Some(voters) = self.new_voters() else {
            return;
        };
        let order = voters.clone();
        match self.call(|replica, now| replica.propose_reconfiguration(now, voters, order)) {
            Ok(id) => self.driving = Some(id),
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
            self.next_read += 1;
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
                self.arrived = Some(snapshot);
                self.pull = None;
            }
            Err(_) => self.pull = None,
        }
    }

    /// Goes on from the snapshot of another node, unless the log has caught
    /// up in the meantime.
    pub(super) fn install(
        &mut self,
        snapshot: Snapshot,
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), Failure> {
        let through = quepaxa::Slot(snapshot.through.0);
        let is_newer = self
            .replica
            .can_install_snapshot(through, &snapshot.core)
            .unwrap_or(false);
        if !is_newer {
            return Ok(());
        }
        let registry = match Registry::from_snapshot(&snapshot.state) {
            Ok(registry) if registry.applied() == Some(snapshot.through) => registry,
            Err(SnapshotError::Unsupported { needed }) => {
                return Err(HaltReason::UnsupportedVersion { needed }.into());
            }
            // The other node is damaged. This one is not.
            _ => return Ok(()),
        };
        self.registry = registry;
        #[cfg(test)]
        self.trail.applied(&self.registry);
        let changed = Changed {
            all: true,
            ..Changed::default()
        };
        self.announce(changed, events);
        // Any of the slots that were skipped may hold one of these. A second
        // copy could still be decided, and its outcome would not be the
        // first.
        for id in self.errands.take() {
            self.give_up(&id, events);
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

    /// Ends a proposal of this node whose fate it cannot find out.
    pub(super) fn give_up(&mut self, id: &ProposalId, events: &mut Vec<RegistryEvent>) {
        self.errands.remove(id);
        if let Some(open) = self.open.remove(id) {
            events.push(RegistryEvent::Unknown {
                request: open.request,
            });
        }
    }

    /// The nodes that vote, without this one and with the leader first.
    pub(super) fn other_voters(&self) -> Vec<NodeId> {
        let members = self.replica.members();
        let others = members.iter().filter(|m| m.id != self.replica.id());
        others.filter_map(|m| self.node_of(m.id)).collect()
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
        if !self.replica.is_member() {
            return None;
        }
        let patience = self.patience();
        let members = self.replica.members();
        let before = members.iter().take_while(|m| m.id != self.replica.id());
        let silent = before.map(|m| m.last_heard.map_or(MonoTime::ZERO, mono_time) + patience);
        Some(silent.max().unwrap_or(MonoTime::ZERO))
    }

    /// How long another node may be silent before it counts as gone.
    pub(super) fn patience(&self) -> Duration {
        let view = self.registry.view();
        Duration::from_millis(view.map_or(0, |view| view.cluster.settings.node_timeout_ms))
    }
}

/// The node whose boot `proposal` asks for, if an earlier process of it may
/// still run.
fn booting<'a>(
    proposal: &Proposal,
    view: &'a RegistryView,
) -> Result<Option<(NodeId, &'a NodeView)>, RelayRefusal> {
    let [Command::Boot { node, .. }] = proposal.commands.as_slice() else {
        return Ok(None);
    };
    // A node that was admitted just now can be unknown here for a moment.
    let state = view.nodes.get(node).ok_or(RelayRefusal::Busy)?;
    Ok(state.boot.map(|_| (*node, state)))
}

pub(super) fn latest(registry: &Registry, replica: &quepaxa::Replica) -> Option<Snapshot> {
    registry.applied().map(|through| Snapshot {
        through,
        state: registry.snapshot().into(),
        core: replica.core_state(),
    })
}
