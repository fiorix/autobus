//! Proposals that reach consensus through the voter of another node.
//!
//! A node that has no vote hands its proposals to one that has. A booting
//! voter does so with its boot, because only somebody else can find out
//! whether the process that it replaces still runs. The node that asked reads
//! the outcome from the log, or from the state after a snapshot, and never
//! from the answer. A proposal can reach the log through several voters, and
//! apply sees to it that only the first copy acts.

use std::collections::VecDeque;
use std::collections::btree_map::{BTreeMap, Entry};
use std::time::Duration;

use autobus_core::id::{NodeId, Slot};
use autobus_core::peer::{Origin, PeerId};
use autobus_core::registry::{Command, Proposal, ProposalId, RegistryView};
use autobus_core::time::MonoTime;
use autobus_core::wire::RelayRefusal;
use bytes::Bytes;
use sha2::{Digest, Sha256};

use crate::dials::HOST_WAIT;
use crate::metrics::{Repeated, Trouble};

/// How long a voter may take to answer before the next one is asked.
const RETRY: Duration = Duration::from_secs(1);
/// Proposals of other nodes that may wait here at once.
const MAX_CARRIED: usize = 256;
/// Processes that were refused, of nodes that have not booted since.
const MAX_REFUSED: usize = 256;

/// The proposals of this node that other voters put to consensus for it.
#[derive(Debug, Default)]
pub(crate) struct Errands {
    open: BTreeMap<ProposalId, Errand>,
    /// How often another try was made with one, and why.
    repeated: Repeated,
}

#[derive(Debug)]
struct Errand {
    payload: Bytes,
    /// Who is still to be asked in this round, the best first.
    round: VecDeque<NodeId>,
    /// Everyone who was asked and may have proposed it.
    asked: Vec<NodeId>,
    /// What came of the last try, if there was one.
    last: Option<Last>,
    /// When the next voter is asked, or `None` once one has decided it.
    next: Option<MonoTime>,
}

#[derive(Clone, Copy, Debug)]
enum Last {
    /// This voter was asked and has not answered.
    Asked(NodeId),
    Failed(Trouble),
}

/// What the answer of a voter means for an errand.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Verdict {
    /// It is in the log, which this node has yet to read that far.
    Decided,
    /// The process that the booting one replaces still runs.
    Running { boot: Slot },
    /// This binary is too old for the cluster.
    TooOld { need: u32 },
}

impl Errands {
    pub fn add(&mut self, now: MonoTime, id: ProposalId, payload: Bytes) {
        let errand = Errand {
            payload,
            round: VecDeque::new(),
            asked: Vec::new(),
            last: None,
            next: Some(now),
        };
        self.open.insert(id, errand);
    }

    /// Notes that `payload` was decided under the name `id`. Returns whether
    /// that is what this node asked for. Anybody can use a name, so the
    /// content has to be the same.
    pub fn complete(&mut self, id: &ProposalId, payload: &Bytes) -> bool {
        let is_it = self.open.get(id).is_some_and(|e| e.payload == payload);
        if is_it {
            self.open.remove(id);
        }
        is_it
    }

    /// Forgets a proposal that is given up on.
    pub fn remove(&mut self, id: &ProposalId) {
        self.open.remove(id);
    }

    /// All of them, with what they say.
    pub fn all(&self) -> Vec<(ProposalId, Bytes)> {
        let all = self.open.iter();
        all.map(|(id, errand)| (*id, errand.payload.clone()))
            .collect()
    }

    pub fn repeated(&self) -> Repeated {
        self.repeated
    }

    pub fn deadline(&self) -> Option<MonoTime> {
        self.open.values().filter_map(|errand| errand.next).min()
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
        for (id, errand) in self.open.iter_mut().filter(|(_, errand)| due(errand)) {
            match errand.last.replace(Last::Failed(Trouble::NoLink)) {
                Some(Last::Asked(_)) => self.repeated.count(Trouble::NoAnswer),
                Some(Last::Failed(trouble)) => self.repeated.count(trouble),
                None => {}
            }
            errand.next = Some(now + RETRY);
            if errand.round.is_empty() {
                errand.round.extend(voters);
            }
            while let Some(voter) = errand.round.pop_front() {
                if send(voter, *id, errand.payload.clone()) {
                    if !errand.asked.contains(&voter) {
                        errand.asked.push(voter);
                    }
                    errand.last = Some(Last::Asked(voter));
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
        let errand = self.open.get_mut(id)?;
        // Once it is decided nothing else that is said can be true.
        if !errand.asked.contains(&voter) || errand.next.is_none() {
            return None;
        }
        let is_awaited = matches!(errand.last, Some(Last::Asked(last)) if last == voter);
        match result {
            Ok(_) => {
                errand.next = None;
                Some(Verdict::Decided)
            }
            // That process has signed for it after this one asked, so there
            // are two. Another voter can have a copy of this and propose it
            // all the same. Then the other process ends as well, which is
            // better than that this one goes on with what it has.
            Err(RelayRefusal::Running { boot }) => Some(Verdict::Running { boot }),
            Err(RelayRefusal::VersionTooOld { need }) => Some(Verdict::TooOld { need }),
            // It did not propose this. The others are asked at once, and
            // after the last of them there is a pause. One whose time was up
            // says nothing about the voter that was asked since.
            Err(
                refusal @ (RelayRefusal::NotVoter | RelayRefusal::Busy | RelayRefusal::WrongSender),
            ) => {
                errand.asked.retain(|asked| *asked != voter);
                if is_awaited {
                    errand.last = Some(Last::Failed(match refusal {
                        RelayRefusal::Busy => Trouble::Busy,
                        _ => Trouble::Refused,
                    }));
                    if !errand.round.is_empty() {
                        errand.next = Some(now);
                    }
                }
                None
            }
            Err(RelayRefusal::Unknown) => {
                if is_awaited {
                    errand.last = Some(Last::Failed(Trouble::Refused));
                }
                None
            }
        }
    }
}

/// Who handed a proposal over and what they call it. Two nodes can use the
/// same name, and neither may get in the way of the other.
pub(crate) type Name = (NodeId, ProposalId);

/// The proposals of other nodes that this voter puts to consensus. It knows
/// them only while they are on their way. What came of them is in the state.
#[derive(Debug, Default)]
pub(crate) struct Carried {
    all: BTreeMap<Name, Carry>,
    refused: BTreeMap<(NodeId, [u8; 16]), Refusal>,
}

#[derive(Debug)]
struct Carry {
    /// Where the answer goes: the link that it came on last.
    origin: Origin,
    sha256: [u8; 32],
    stage: Stage,
    /// When this stage began.
    since: MonoTime,
}

#[derive(Debug)]
enum Stage {
    /// A boot that waits until the host has tried to reach the process that
    /// it replaces, which is `boot` of the same node.
    Held {
        probe: u64,
        boot: Slot,
        payload: Bytes,
    },
    Proposed,
}

impl Carry {
    /// When this stage has taken too long, if `patience` is how long another
    /// node may be silent.
    fn until(&self, patience: Duration) -> MonoTime {
        self.since
            + match self.stage {
                Stage::Held { .. } => HOST_WAIT,
                Stage::Proposed => patience,
            }
    }
}

/// A process whose boot was turned down, because `boot` of the same node still
/// ran.
#[derive(Debug)]
struct Refusal {
    boot: Slot,
    /// This and every earlier submission of the process are refused.
    seq: u64,
}

/// What to do with a proposal that another node handed over.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Known {
    /// It is new here.
    No,
    /// It is on its way already.
    Pending,
    /// The name belongs to a proposal with other content.
    Conflict,
    /// Too many others wait.
    Full,
}

impl Carried {
    /// Looks up what the sender of `origin` calls `id`. If it is on its way,
    /// the answer goes to `origin` from now on. Only call this for what that
    /// sender may say.
    pub fn look_up(&mut self, origin: Origin, id: &ProposalId, payload: &Bytes) -> Known {
        let is_full = self.all.len() >= MAX_CARRIED;
        match self.all.get_mut(&(origin.peer.node, *id)) {
            Some(carry) if carry.sha256 != hash(payload) => Known::Conflict,
            Some(carry) => {
                carry.origin = origin;
                Known::Pending
            }
            None if is_full => Known::Full,
            None => Known::No,
        }
    }

    /// Notes a proposal that is handed to consensus now.
    pub fn propose(&mut self, now: MonoTime, origin: Origin, id: ProposalId, payload: &Bytes) {
        self.add(now, origin, id, payload, Stage::Proposed);
    }

    /// Notes a boot that waits for the answer to `probe`, which looks for
    /// the process of `boot`.
    pub fn hold(
        &mut self,
        now: MonoTime,
        origin: Origin,
        id: ProposalId,
        payload: Bytes,
        (probe, boot): (u64, Slot),
    ) {
        let stage = Stage::Held {
            probe,
            boot,
            payload: payload.clone(),
        };
        self.add(now, origin, id, &payload, stage);
    }

    fn add(
        &mut self,
        now: MonoTime,
        origin: Origin,
        id: ProposalId,
        payload: &Bytes,
        stage: Stage,
    ) {
        let carry = Carry {
            origin,
            sha256: hash(payload),
            stage,
            since: now,
        };
        self.all.insert((origin.peer.node, id), carry);
    }

    /// The boot that waits for the answer to `probe`, and the one that it
    /// replaces.
    pub fn held(&self, probe: u64) -> Option<(Name, Slot)> {
        self.all.iter().find_map(|(name, carry)| match carry.stage {
            Stage::Held { probe: p, boot, .. } if p == probe => Some((*name, boot)),
            _ => None,
        })
    }

    /// Lets a boot go on to consensus, and returns what to propose.
    pub fn release(&mut self, now: MonoTime, name: &Name) -> Option<Bytes> {
        let carry = self.all.get_mut(name)?;
        match std::mem::replace(&mut carry.stage, Stage::Proposed) {
            Stage::Held { payload, .. } => {
                carry.since = now;
                Some(payload)
            }
            Stage::Proposed => None,
        }
    }

    /// Notes that `payload` is decided, whoever proposed it. Returns where
    /// the answer goes, if this is what another node asked for.
    pub fn settle(&mut self, name: &Name, payload: &Bytes) -> Option<Origin> {
        let is_it = self.all.get(name)?.sha256 == hash(payload);
        is_it.then(|| self.forget(name))?
    }

    /// Forgets a proposal. Returns where the answer goes.
    pub fn forget(&mut self, name: &Name) -> Option<Origin> {
        self.all.remove(name).map(|carry| carry.origin)
    }

    /// Turns down a boot because `boot` of the same node still runs, for
    /// good: a copy that comes later finds this, unless there are too many to
    /// remember. `current` tells the boot of a node, because once `boot` is
    /// replaced nothing that expects it can apply.
    pub fn refuse(
        &mut self,
        (node, id): &Name,
        boot: Slot,
        current: impl Fn(NodeId) -> Option<Slot>,
    ) {
        let process = (*node, id.process);
        if self.refused.len() >= MAX_REFUSED && !self.refused.contains_key(&process) {
            self.refused
                .retain(|(node, _), refusal| current(*node) == Some(refusal.boot));
        }
        let has_room = self.refused.len() < MAX_REFUSED;
        match self.refused.entry(process) {
            Entry::Occupied(mut known) => {
                let known = known.get_mut();
                known.seq = known.seq.max(id.seq);
                known.boot = boot;
            }
            Entry::Vacant(free) if has_room => {
                free.insert(Refusal { boot, seq: id.seq });
            }
            Entry::Vacant(_) => {}
        }
    }

    /// Whether a boot that replaces `boot` was turned down for good.
    pub fn is_refused(&self, (node, id): &Name, boot: Slot) -> bool {
        let refusal = self.refused.get(&(*node, id.process));
        refusal.is_some_and(|refusal| refusal.boot == boot && id.seq <= refusal.seq)
    }

    /// When [`expire`](Self::expire) has something to do.
    pub fn deadline(&self, patience: Duration) -> Option<MonoTime> {
        self.all.values().map(|carry| carry.until(patience)).min()
    }

    /// Forgets what was not decided within `patience`, for which nobody waits
    /// any more, and the boots of which the host said nothing in time. Those
    /// were not proposed. It returns them with where that has to be said.
    pub fn expire(&mut self, now: MonoTime, patience: Duration) -> Vec<(Origin, ProposalId)> {
        let is_late = |_: &Name, carry: &mut Carry| carry.until(patience) <= now;
        let late = self.all.extract_if(.., is_late);
        let held = late.filter(|(_, carry)| matches!(carry.stage, Stage::Held { .. }));
        held.map(|((_, id), carry)| (carry.origin, id)).collect()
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
        (Some(from), commands) => {
            Some(from.generation) == view.active_generation()
                && from.node == peer.node
                && Some(from.boot_slot) == peer.boot
                && !commands.iter().any(|c| matches!(c, Command::Boot { .. }))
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
