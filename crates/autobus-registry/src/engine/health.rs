//! What this node and others tell each other of themselves, and what a voter
//! makes of the silence of a node.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use autobus_core::codec::Encode;
use autobus_core::id::{Incarnation, NodeId, Slot};
use autobus_core::peer::{LinkClass, Origin};
use autobus_core::registry::{
    Command, HaltReason, Proposal, ProposalId, Reached, RegistryEvent, RegistryView,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Digest, Health, RegistryMessage};

use super::{Engine, Submission};
use crate::digests::Digests;
use crate::files::Files;
use crate::liveness::Liveness;
use crate::voters::most_hold_all;

/// How many nodes are reported in one proposal. That is far below what a slot
/// takes.
const MAX_REPORTS: usize = 1_000;

/// The part of an engine that deals with how the nodes are.
#[derive(Default)]
pub(super) struct Contact {
    pub liveness: Liveness,
    /// The nonce of the last boot that was asked for here. Whether this
    /// process is the current boot of its node shows by it.
    pub process: Option<[u8; 16]>,
    /// Numbers the proposals of this process, its client's and its own.
    pub next_proposal: Arc<AtomicU64>,
    owed: Vec<Owed>,
    /// What the client was told last of new connections that reach too few.
    dials_few: Option<Reached>,
    /// The latest slot that each other node said to have applied. What it
    /// said once holds for good, because it was durable there.
    applied: BTreeMap<NodeId, Slot>,
    /// When something last came from each other node.
    pub heard: BTreeMap<NodeId, MonoTime>,
    /// The round to send with this turn.
    round: Option<u64>,
    digests: Digests,
}

/// The answer to a heartbeat or a probe.
struct Owed {
    origin: Origin,
    kind: fn(Health) -> RegistryMessage,
    round: u64,
}

impl<F: Files> Engine<F> {
    /// The boot of this process, once it has applied.
    fn incarnation(&self) -> Option<Incarnation> {
        self.registry.boot_of(self.node()?, self.contact.process?)
    }

    /// Has the liveness follow the state.
    pub(super) fn observe(&mut self) {
        if let Some(view) = self.registry.view() {
            let me = self.incarnation();
            self.contact.liveness.observe(self.now, me, &view);
        }
    }

    /// Takes what another node says of itself. Answers wait for the end of
    /// the turn, because what they tell has to be durable.
    pub(super) fn hear(&mut self, origin: Origin, message: &RegistryMessage) {
        let (RegistryMessage::Heartbeat(health)
        | RegistryMessage::HeartbeatSeen(health)
        | RegistryMessage::Probe(health)
        | RegistryMessage::ProbeSeen(health)) = message
        else {
            return;
        };
        let generation = self.registry.view().and_then(|v| v.active_generation());
        let speaker = generation.and_then(|generation| origin.peer.incarnation(generation));
        // Only the link proves who speaks.
        if speaker != Some(health.from) {
            return;
        }
        let applied = &mut self.contact.applied;
        let applied = applied.entry(origin.peer.node).or_default();
        *applied = health.applied.max(*applied);
        let Contact { liveness, owed, .. } = &mut self.contact;
        let answer = |kind| Owed {
            origin,
            kind,
            round: health.round,
        };
        match message {
            RegistryMessage::Heartbeat(_) => {
                liveness.heartbeat(self.now, health);
                owed.push(answer(RegistryMessage::HeartbeatSeen));
            }
            RegistryMessage::Probe(_) => owed.push(answer(RegistryMessage::ProbeSeen)),
            RegistryMessage::ProbeSeen(_) => liveness.answered(self.now, health),
            _ => {}
        }
        let digests = &mut self.contact.digests;
        digests.report(health.from, health.applied, &health.digests);
    }

    /// Tells of every node that got to another state, and stops if it has to
    /// be this one that is wrong. Either side of a comparison can come last:
    /// what another node says, or the slot, voters and boots here.
    pub(super) fn compare_digests(
        &mut self,
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), HaltReason> {
        let Some(view) = self.registry.view() else {
            return Ok(());
        };
        let own: Vec<_> = self.own_digests().collect();
        let Some(comparison) = self.contact.digests.compare(&own, &view) else {
            return Ok(());
        };
        self.counted.digests_differ += comparison.news.len() as u64;
        let news = comparison.news.into_iter();
        events.extend(
            news.map(|(node, (own, theirs))| RegistryEvent::DigestDiffers { node, own, theirs }),
        );
        if comparison.is_outvoted {
            return Err(HaltReason::DigestMismatch);
        }
        Ok(())
    }

    pub(super) fn own_digests(&self) -> impl Iterator<Item = Digest> + '_ {
        let digests = self.registry.digests();
        digests.filter_map(|digest| self.registry.to_tell(digest))
    }

    /// Whether more than half of the voters hold every slot before the one
    /// that they began with, as far as this node was told.
    pub(super) fn voters_hold_all(&self) -> bool {
        let Some(view) = self.registry.view() else {
            return false;
        };
        let own = self.node();
        most_hold_all(&view, |id| {
            if own == Some(id) {
                Some(view.applied)
            } else {
                self.contact.applied.get(&id).copied()
            }
        })
    }

    /// How many voters said anything within the time after which a node counts
    /// as gone. This one hears itself.
    pub(super) fn voters_heard(&self, view: &RegistryView) -> usize {
        let (own, patience) = (self.node(), self.patience());
        let is_heard = |id: &NodeId| {
            let last = self.contact.heard.get(id);
            own == Some(*id) || last.is_some_and(|last| *last + patience > self.now)
        };
        voters(view).iter().filter(|id| is_heard(id)).count()
    }

    /// Begins a round if one is due, and proposes what a voter has to report.
    pub(super) fn look_after_others(&mut self, events: &mut Vec<RegistryEvent>) {
        let (Some(me), Some(view)) = (self.incarnation(), self.registry.view()) else {
            return;
        };
        self.contact.round = self.contact.liveness.next_round(self.now);
        self.contact.liveness.dial(self.now, |id| {
            let probe = self.next_probe;
            self.next_probe += 1;
            // No node ever leaves the view.
            let node = &view.nodes[&id];
            events.push(RegistryEvent::ProbeNode {
                probe,
                node: id,
                url: node.url.clone(),
                key: node.key,
            });
            probe
        });
        let commands = self.contact.liveness.poll(self.now, me, &view);
        for commands in commands.chunks(MAX_REPORTS) {
            self.report(me, &view, commands.to_vec());
        }
        let few = self.contact.liveness.too_few();
        if let Some(few) = few.filter(|few| *few != self.contact.dials_few) {
            self.contact.dials_few = few;
            events.push(RegistryEvent::DialsFew(few));
        }
    }

    /// Proposes `commands` in the name of this process. Nobody waits for the
    /// outcome, the state shows it.
    fn report(&mut self, me: Incarnation, view: &RegistryView, commands: Vec<Command>) {
        let Some(process) = self.contact.process else {
            return;
        };
        let proposal = Proposal {
            version: view.cluster.cluster_version,
            id: ProposalId {
                process,
                // Only the numbers matter, and nothing else goes with them.
                seq: self.contact.next_proposal.fetch_add(1, Ordering::Relaxed),
            },
            from: Some(me),
            commands,
        };
        self.submitted.push(Submission {
            id: proposal.id,
            payload: proposal.to_bytes().into(),
            boots: false,
            sender: None,
        });
    }

    /// Sends the answers that are owed and the round that has begun. What
    /// this node says to have applied is durable by now.
    pub(super) fn tell_health(&mut self) {
        let owed = std::mem::take(&mut self.contact.owed);
        let round = self.contact.round.take();
        let (Some(from), Some(view)) = (self.incarnation(), self.registry.view()) else {
            return;
        };
        let digests: Vec<_> = self.own_digests().collect();
        let health = |round| Health {
            from,
            round,
            applied: view.applied,
            digests: digests.clone(),
        };
        for answer in owed {
            let message = (answer.kind)(health(answer.round));
            self.outbox.reply(answer.origin, message);
        }
        let Some(round) = round else {
            return;
        };
        let send = |to, message| self.outbox.send(to, LinkClass::Control, message);
        for id in voters(&view).into_iter().filter(|id| *id != from.node) {
            send(id, RegistryMessage::Heartbeat(health(round)));
        }
        for id in self.contact.liveness.probed() {
            send(id, RegistryMessage::Probe(health(round)));
        }
    }
}

fn voters(view: &RegistryView) -> Vec<NodeId> {
    let nodes = view.nodes.iter();
    let voters = nodes.filter(|(_, node)| view.cluster.voters.contains(&node.replica));
    voters.map(|(id, _)| *id).collect()
}
