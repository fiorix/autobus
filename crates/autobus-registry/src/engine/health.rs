//! What this node and others tell each other of themselves, and what a voter
//! makes of the silence of a node.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use autobus_core::codec::Encode;
use autobus_core::id::{Incarnation, NodeId};
use autobus_core::peer::{LinkClass, Origin};
use autobus_core::registry::{Command, HaltReason, Proposal, ProposalId, RegistryView};
use autobus_core::wire::{Digest, Health, RegistryMessage};

use super::{Barrier, Engine, Submission};
use crate::files::Files;
use crate::liveness::Liveness;
use crate::state::SCHEMA_VERSION;

/// How many digests of another node are looked at. None keeps more.
const DIGESTS: usize = 4;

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
    /// The round to send with this turn.
    round: Option<u64>,
    /// What every node said last about its state.
    digests: BTreeMap<NodeId, Vec<Digest>>,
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
    pub(super) fn hear(
        &mut self,
        origin: Origin,
        message: &RegistryMessage,
    ) -> Result<(), HaltReason> {
        let (RegistryMessage::Heartbeat(health)
        | RegistryMessage::HeartbeatSeen(health)
        | RegistryMessage::Probe(health)
        | RegistryMessage::ProbeSeen(health)) = message
        else {
            return Ok(());
        };
        let view = self.registry.view();
        let generation = view.as_ref().and_then(|view| view.active_generation());
        let speaker = generation.and_then(|generation| origin.peer.incarnation(generation));
        // Only the link proves who speaks.
        let Some(view) = view.filter(|_| speaker == Some(health.from)) else {
            return Ok(());
        };
        let (now, next) = (self.now, self.registry.next_slot());
        let Contact { liveness, owed, .. } = &mut self.contact;
        let answer = |kind| Owed {
            origin,
            kind,
            round: health.round,
        };
        match message {
            RegistryMessage::Heartbeat(_) => {
                liveness.heartbeat(now, health, next);
                owed.push(answer(RegistryMessage::HeartbeatSeen));
            }
            RegistryMessage::Probe(_) => owed.push(answer(RegistryMessage::ProbeSeen)),
            RegistryMessage::ProbeSeen(_) => liveness.answered(now, health, next),
            _ => {}
        }
        let digests = health.digests.iter().copied().take(DIGESTS).collect();
        self.contact.digests.insert(health.from.node, digests);
        if self.is_outvoted(&view) {
            return Err(HaltReason::DigestMismatch);
        }
        Ok(())
    }

    fn digests(&self) -> impl Iterator<Item = Digest> + '_ {
        let generation = self.registry.view().and_then(|v| v.active_generation());
        let digests = self.registry.digests();
        digests.filter_map(move |digest| {
            Some(Digest {
                generation: generation?,
                through: digest.slot,
                schema: SCHEMA_VERSION,
                sha256: digest.sha256,
            })
        })
    }

    /// Whether so many voters got to another state in the same slot that
    /// this node is taken for the damaged one. One or two voters have no
    /// majority against a single node, so there any difference counts.
    fn is_outvoted(&self, view: &RegistryView) -> bool {
        let voters = &view.cluster.voters;
        let reported: Vec<_> = self
            .contact
            .digests
            .iter()
            .filter(|(id, _)| {
                let node = view.nodes.get(id);
                node.is_some_and(|node| voters.contains(&node.replica))
            })
            .map(|(_, digests)| digests)
            .collect();
        self.digests().any(|own| {
            let differs = |digests: &&&Vec<Digest>| digests.iter().any(|d| differ(&own, d));
            let against = reported.iter().filter(differs).count();
            2 * against > voters.len() || voters.len() <= 2 && against > 0
        })
    }

    /// Begins a round if one is due, and proposes what a voter has to report.
    pub(super) fn look_after_others(&mut self) {
        let (Some(me), Some(view)) = (self.incarnation(), self.registry.view()) else {
            return;
        };
        self.contact.round = self.contact.liveness.next_round(self.now);
        if !self.replica.is_member() {
            return;
        }
        if self.contact.round.is_some()
            && let Ok(barrier) = self.call(|replica, now| replica.read_barrier(now))
        {
            let own = Barrier {
                request: None,
                started: self.now,
                until: self.now + self.patience(),
            };
            self.barriers.insert(barrier, own);
        }
        let commands = self.contact.liveness.poll(self.now, me, &view);
        if !commands.is_empty() {
            self.report(me, &view, commands);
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
        let digests: Vec<_> = self.digests().collect();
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
        for (id, node) in view.nodes.iter() {
            if *id != from.node && view.cluster.voters.contains(&node.replica) {
                send(*id, RegistryMessage::Heartbeat(health(round)));
            }
        }
        for id in self.contact.liveness.probed() {
            send(id, RegistryMessage::Probe(health(round)));
        }
    }
}

/// Whether two nodes got to different states where they must not.
fn differ(own: &Digest, other: &Digest) -> bool {
    let key = |digest: &Digest| (digest.generation, digest.through, digest.schema);
    key(own) == key(other) && own.sha256 != other.sha256
}
