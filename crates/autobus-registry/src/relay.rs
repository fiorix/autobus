//! Proposals that reach consensus through the voter of another node.
//!
//! A node that has no vote hands its proposals to one that has. A booting
//! voter does so with its boot, because only somebody else can find out
//! whether the process that it replaces still runs. The outcome is read from
//! the log by the node that asked, never from the answer.

use std::collections::{BTreeMap, VecDeque};
use std::time::Duration;

use autobus_core::id::{NodeId, Slot};
use autobus_core::peer::{Origin, PeerId};
use autobus_core::registry::{Command, Proposal, ProposalId, RegistryView};
use autobus_core::time::MonoTime;
use autobus_core::wire::RelayRefusal;
use bytes::Bytes;
use sha2::{Digest, Sha256};

/// How long a voter may take to answer before the next one is asked.
const RETRY: Duration = Duration::from_secs(1);
/// Proposals of other nodes that may wait here at once.
const MAX_CARRIED: usize = 256;
/// Decided proposals that are remembered, in case the answer got lost.
const DECIDED_KEPT: usize = 256;

/// The proposals of this node that other voters put to consensus for it.
#[derive(Debug, Default)]
pub(crate) struct Errands(BTreeMap<ProposalId, Errand>);

#[derive(Debug)]
struct Errand {
    payload: Bytes,
    /// Who is still to be asked in this round, the best first.
    round: VecDeque<NodeId>,
    /// Everyone who was asked and may have proposed it.
    asked: Vec<NodeId>,
    /// How often it was sent and nobody refused it for that.
    pending: u32,
    /// When the next voter is asked, or `None` once one has decided it.
    next: Option<MonoTime>,
}

/// What the answer of a voter means for an errand.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Verdict {
    /// It is in the log, which this node has yet to read that far.
    Decided,
    /// The process that the booting one replaces still runs, and nobody
    /// proposed this.
    Running { boot: Slot },
    /// The same, but somebody else may have proposed this.
    Unclear,
    /// This binary is too old for the cluster.
    TooOld { need: u32 },
}

impl Errands {
    pub fn add(&mut self, now: MonoTime, id: ProposalId, payload: Bytes) {
        let errand = Errand {
            payload,
            round: VecDeque::new(),
            asked: Vec::new(),
            pending: 0,
            next: Some(now),
        };
        self.0.insert(id, errand);
    }

    /// Notes that `payload` was decided under the name `id`. Returns whether
    /// that is what this node asked for. Anybody can use a name, so the
    /// content has to be the same.
    pub fn complete(&mut self, id: &ProposalId, payload: &Bytes) -> bool {
        let is_it = self.0.get(id).is_some_and(|e| e.payload == payload);
        if is_it {
            self.0.remove(id);
        }
        is_it
    }

    /// Forgets a proposal that is given up on.
    pub fn remove(&mut self, id: &ProposalId) {
        self.0.remove(id);
    }

    /// Forgets all of them.
    pub fn take(&mut self) -> impl Iterator<Item = ProposalId> + use<> {
        std::mem::take(&mut self.0).into_keys()
    }

    pub fn deadline(&self) -> Option<MonoTime> {
        self.0.values().filter_map(|errand| errand.next).min()
    }

    /// Asks the next voter wherever that is due. `voters` holds the other
    /// voters, the best first, and `send` returns whether a link exists.
    pub fn run(
        &mut self,
        now: MonoTime,
        voters: &[NodeId],
        mut send: impl FnMut(NodeId, ProposalId, Bytes) -> bool,
    ) {
        let due = |errand: &Errand| errand.next.is_some_and(|at| at <= now);
        for (id, errand) in self.0.iter_mut().filter(|(_, errand)| due(errand)) {
            errand.next = Some(now + RETRY);
            if errand.round.is_empty() {
                errand.round.extend(voters);
            }
            while let Some(voter) = errand.round.pop_front() {
                if send(voter, *id, errand.payload.clone()) {
                    errand.pending += 1;
                    if !errand.asked.contains(&voter) {
                        errand.asked.push(voter);
                    }
                    break;
                }
            }
        }
    }

    /// Takes the answer of `voter`. Without a verdict the errand goes on.
    pub fn answered(
        &mut self,
        now: MonoTime,
        voter: NodeId,
        id: &ProposalId,
        result: Result<Slot, RelayRefusal>,
    ) -> Option<Verdict> {
        let errand = self.0.get_mut(id)?;
        // Once it is decided nothing else that is said can be true.
        if !errand.asked.contains(&voter) || errand.next.is_none() {
            return None;
        }
        match result {
            Ok(_) => {
                errand.next = None;
                Some(Verdict::Decided)
            }
            Err(RelayRefusal::Running { boot }) => Some(if errand.pending == 1 {
                Verdict::Running { boot }
            } else {
                Verdict::Unclear
            }),
            Err(RelayRefusal::VersionTooOld { need }) => Some(Verdict::TooOld { need }),
            // It did not propose this. The others are asked at once, and
            // after the last of them there is a pause.
            Err(RelayRefusal::NotVoter | RelayRefusal::Busy | RelayRefusal::WrongSender) => {
                errand.asked.retain(|asked| *asked != voter);
                errand.pending -= 1;
                if !errand.round.is_empty() {
                    errand.next = Some(now);
                }
                None
            }
            Err(RelayRefusal::Unknown) => None,
        }
    }
}

/// The proposals of other nodes that this voter puts to consensus.
#[derive(Debug, Default)]
pub(crate) struct Carried {
    all: BTreeMap<ProposalId, Carry>,
    /// Those that are decided, oldest first.
    decided: VecDeque<ProposalId>,
}

#[derive(Debug)]
struct Carry {
    origin: Origin,
    sha256: [u8; 32],
    stage: Stage,
}

#[derive(Debug)]
enum Stage {
    /// A boot that waits until somebody has tried to reach the process that
    /// it replaces.
    Held {
        probe: u64,
        payload: Bytes,
        until: MonoTime,
    },
    Proposed {
        until: MonoTime,
    },
    Decided(Slot),
}

/// What to do with a proposal that another node handed over.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Known {
    /// It is new here.
    No,
    /// It is on its way already.
    Pending,
    Decided(Slot),
    /// The name belongs to a proposal with other content.
    Conflict,
    /// Too many others wait.
    Full,
}

impl Carried {
    /// Looks up `payload` by its name. If it is on its way, the answer goes
    /// to `origin` from now on.
    pub fn look_up(&mut self, origin: Origin, id: &ProposalId, payload: &Bytes) -> Known {
        let Some(carry) = self.all.get_mut(id) else {
            let waiting = self.all.len() - self.decided.len();
            return if waiting < MAX_CARRIED {
                Known::No
            } else {
                Known::Full
            };
        };
        if carry.sha256 != hash(payload) {
            return Known::Conflict;
        }
        carry.origin = origin;
        match carry.stage {
            Stage::Decided(slot) => Known::Decided(slot),
            _ => Known::Pending,
        }
    }

    /// Notes a proposal that is handed to consensus now.
    pub fn propose(&mut self, origin: Origin, id: ProposalId, payload: &Bytes, until: MonoTime) {
        let carry = Carry {
            origin,
            sha256: hash(payload),
            stage: Stage::Proposed { until },
        };
        self.all.insert(id, carry);
    }

    /// Notes a boot that waits for the answer to `probe`.
    pub fn hold(
        &mut self,
        origin: Origin,
        id: ProposalId,
        payload: Bytes,
        probe: u64,
        until: MonoTime,
    ) {
        let carry = Carry {
            origin,
            sha256: hash(&payload),
            stage: Stage::Held {
                probe,
                payload,
                until,
            },
        };
        self.all.insert(id, carry);
    }

    /// The boot that waits for the answer to `probe`.
    pub fn held(&self, probe: u64) -> Option<(ProposalId, NodeId)> {
        let held =
            |carry: &Carry| matches!(carry.stage, Stage::Held { probe: p, .. } if p == probe);
        let (id, carry) = self.all.iter().find(|(_, carry)| held(carry))?;
        Some((*id, carry.origin.peer.node))
    }

    /// Lets a boot go on to consensus, and returns what to propose.
    pub fn release(&mut self, id: &ProposalId, until: MonoTime) -> Option<Bytes> {
        let carry = self.all.get_mut(id)?;
        let Stage::Held { payload, .. } = &mut carry.stage else {
            return None;
        };
        let payload = std::mem::take(payload);
        carry.stage = Stage::Proposed { until };
        Some(payload)
    }

    /// Notes that `slot` holds `payload` under the name `id`. The first slot
    /// counts, whoever proposed it. Returns where the answer goes, if this
    /// is what another node asked for.
    pub fn decide(&mut self, id: &ProposalId, payload: &Bytes, slot: Slot) -> Option<Origin> {
        let carry = self.all.get_mut(id)?;
        if matches!(carry.stage, Stage::Decided(_)) || carry.sha256 != hash(payload) {
            return None;
        }
        carry.stage = Stage::Decided(slot);
        let origin = carry.origin;
        self.decided.push_back(*id);
        if self.decided.len() > DECIDED_KEPT
            && let Some(oldest) = self.decided.pop_front()
        {
            self.all.remove(&oldest);
        }
        Some(origin)
    }

    /// Forgets a proposal that is not decided. Returns where the answer
    /// goes.
    pub fn forget(&mut self, id: &ProposalId) -> Option<Origin> {
        let decided = |carry: &Carry| matches!(carry.stage, Stage::Decided(_));
        if self.all.get(id).is_none_or(decided) {
            return None;
        }
        self.all.remove(id).map(|carry| carry.origin)
    }

    pub fn deadline(&self) -> Option<MonoTime> {
        self.all.values().filter_map(Carry::until).min()
    }

    /// Boots that waited long enough for an answer.
    pub fn overdue(&self, now: MonoTime) -> Vec<ProposalId> {
        let overdue = |carry: &Carry| match carry.stage {
            Stage::Held { until, .. } => until <= now,
            _ => false,
        };
        let all = self.all.iter().filter(|(_, carry)| overdue(carry));
        all.map(|(id, _)| *id).collect()
    }

    /// Forgets what was not decided in time. Nobody waits for it any more.
    pub fn expire(&mut self, now: MonoTime) {
        self.all.retain(|_, carry| match carry.stage {
            Stage::Proposed { until } => until > now,
            _ => true,
        });
    }
}

impl Carry {
    fn until(&self) -> Option<MonoTime> {
        match self.stage {
            Stage::Held { until, .. } | Stage::Proposed { until } => Some(until),
            Stage::Decided(_) => None,
        }
    }
}

fn hash(payload: &Bytes) -> [u8; 32] {
    Sha256::digest(payload).into()
}

/// Checks that `peer` may have `proposal` proposed under the name `id`.
/// Apply takes the sender from the proposal, and only the link proves it.
pub(crate) fn check_sender(
    peer: PeerId,
    id: ProposalId,
    proposal: &Proposal,
    view: &RegistryView,
) -> Result<(), RelayRefusal> {
    let speaks = match (proposal.from, proposal.commands.as_slice()) {
        (Some(from), _) => {
            Some(from.generation) == view.active_generation()
                && from.node == peer.node
                && Some(from.boot_slot) == peer.boot
        }
        // A process that has no boot yet may ask for its own and for
        // nothing else.
        (None, [Command::Boot { node, .. }]) => *node == peer.node && peer.boot.is_none(),
        (None, _) => false,
    };
    if !speaks || proposal.id != id {
        return Err(RelayRefusal::WrongSender);
    }
    let need = view.cluster.cluster_version;
    match proposal.commands.as_slice() {
        [
            Command::Boot {
                max_cluster_version,
                ..
            },
        ] if *max_cluster_version < need => Err(RelayRefusal::VersionTooOld { need }),
        _ => Ok(()),
    }
}
