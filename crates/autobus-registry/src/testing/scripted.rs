//! One log that is decided by a script, and the clients that read it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{Receiver, Sender, TryRecvError, channel};
use std::task::Waker;

use autobus_core::id::{Incarnation, NodeId, Paths, ReplicaId, Slot};
use autobus_core::metrics::Page;
use autobus_core::peer::PeerId;
use autobus_core::registry::{
    Bootstrap, Changed, Command, Genesis, HaltReason, Proposal, ProposalId, RegistryClient,
    RegistryEvent, RegistryView, Rejected, RequestId, Settings, SubmitError,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::Digest;
use bytes::Bytes;

use super::TestNode;
use super::network::decided_through;
use crate::Rewritten;
use crate::client::{Handle, Input, Shared};
use crate::consensus::{genesis, max_payload};
use crate::engine::Request;
use crate::machine::{Registry, SlotEntries, decode_proposal};
use crate::record::Settled;
use crate::rewrite::digest_of;
use crate::transfer::Snapshot;

/// A registry log whose test decides what consensus, the network and the
/// voters otherwise decide: which proposal lands when, which node knows of
/// it, who believes to lead and who counts as down.
///
/// [`start`](Self::start) gives a node a [`RegistryClient`]. It is the
/// handle of a real registry with this log behind it, so what a client is
/// refused, how it is told of several slots at once and when it knows its
/// own boot are the same. Nothing happens between the calls of the test,
/// and no call takes time or chance into account, so the same calls lead to
/// the same run.
///
/// Every node has a position in the log. Its client shows the state there,
/// and [`advance`](Self::advance) moves it. A proposal that a client submits
/// is in flight until the test lands it. It can land after others that were
/// submitted later, and more than once.
///
/// The cluster can also lose its voters for good:
/// [`begin`](Self::begin) goes on in a new generation, from what a
/// [`snapshot`](Self::snapshot) still has of the log.
///
/// Left out is how a registry gets there: voters that agree, proposals that
/// are handed from node to node, snapshots, digests and files. A
/// [`Network`](super::Network) has all of that.
pub struct ScriptedRegistry {
    registry: Registry,
    genesis: Genesis,
    max_payload: u32,
    /// By slot.
    steps: Vec<Step>,
    /// The state behind every slot from the one on that the generation began
    /// with. That is where a node starts to read.
    states: Vec<Registry>,
    base: Slot,
    seats: BTreeMap<NodeId, Seat>,
    /// Everything that can land, or land again.
    proposals: BTreeMap<ProposalId, Submitted>,
    /// What has not landed yet, in the order it was submitted.
    flying: BTreeMap<u64, ProposalId>,
    submitted: u64,
    /// What the clients asked for, by process and in the order they did.
    asked: (Sender<Name>, Receiver<Name>),
    /// How many processes there were.
    started: u64,
    /// Orders what the voters say about nodes.
    reports: u64,
    probed: Vec<(NodeId, u64, Option<PeerId>)>,
}

/// A process, counted over all nodes, and a request of its client.
type Name = (u64, RequestId);

/// The place of a node in the log. It outlives the processes of the node,
/// because a registry shows after a restart what it showed before.
struct Seat {
    position: Slot,
    leads: bool,
    holds_all: bool,
    process: Option<Process>,
    /// The one before, which may still run where nobody hears from it.
    replaced: Option<Process>,
}

impl Seat {
    /// The seat of a node that has not run since the state behind `base`. It
    /// does not lead.
    fn at(base: Slot) -> Self {
        Self {
            position: base,
            leads: false,
            holds_all: false,
            process: None,
            replaced: None,
        }
    }
}

struct Process {
    number: u64,
    shared: Arc<Shared>,
    inputs: Receiver<Input>,
    next_proposal: Arc<AtomicU64>,
    /// The nonce of the boot that it asked for.
    nonce: Option<[u8; 16]>,
    /// The proposals whose outcome it waits for.
    open: BTreeMap<ProposalId, RequestId>,
    barriers: BTreeMap<RequestId, Asked>,
}

struct Asked {
    started: MonoTime,
    needs: Slot,
    passed: bool,
}

struct Submitted {
    number: u64,
    node: NodeId,
    proposal: Proposal,
    landed: bool,
}

/// A proposal that has not landed.
#[derive(Clone, Debug)]
pub struct Flight {
    /// Its name.
    pub id: ProposalId,
    /// The node that submitted it.
    pub node: NodeId,
    /// What it asks for.
    pub commands: Vec<Command>,
    /// Whether the process that submitted it runs and waits for the outcome.
    pub awaited: bool,
}

/// A read barrier that has no answer yet. An answer to it is one to the
/// process that asked, and comes too late once that has ended.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct OpenBarrier {
    /// The next process of the node uses the same names again.
    process: u64,
    /// The node that asked.
    pub node: NodeId,
    /// Its name at that node.
    pub request: RequestId,
    /// When it was asked for, by the clock of the node.
    pub started: MonoTime,
    /// The last slot decided by then, which it proves once it passes.
    pub needs: Slot,
}

/// A slot and the state it led to.
#[derive(Clone, Debug)]
pub struct Step {
    /// The slot.
    pub slot: Slot,
    /// The state behind it.
    pub view: Arc<RegistryView>,
    /// Where that differs from the state before.
    pub changed: Changed,
    /// The proposals that the slot holds, in order.
    pub landed: Vec<Landed>,
}

/// A proposal in a slot.
#[derive(Clone, Debug)]
pub struct Landed {
    /// Its name.
    pub id: ProposalId,
    /// The node that submitted it.
    pub node: NodeId,
    /// What it asks for.
    pub commands: Vec<Command>,
    /// What came of it. A copy has the slot and the outcomes of the one that
    /// landed first, and did nothing. `None` stands for a proposal that did
    /// nothing because its name is too old.
    pub settled: Option<Settled>,
}

impl ScriptedRegistry {
    /// The cluster that `bootstrap` creates, with `voters` as nodes 2, 3 and
    /// so on, and after them `others`, which do not vote. None of them has
    /// booted. All of this is slot 0, where every node starts to read.
    pub fn new(
        bootstrap: Bootstrap,
        voters: Vec<TestNode>,
        others: Vec<TestNode>,
    ) -> Result<Self, Rejected> {
        let mut genesis = genesis(bootstrap.generation, ReplicaId(1));
        let registry = Registry::with_voters_and_others(bootstrap, voters, others)?;
        let view = registry.view().ok_or(Rejected::Invalid)?;
        genesis.voters.clone_from(&view.cluster.voters);
        genesis.leader_order.clone_from(&view.cluster.voters);
        let first = Step {
            slot: view.applied,
            view,
            changed: Changed {
                all: true,
                ..Changed::default()
            },
            landed: Vec::new(),
        };
        Ok(Self {
            states: vec![registry.clone()],
            base: first.slot,
            registry,
            max_payload: max_payload(&genesis),
            genesis,
            steps: vec![first],
            seats: BTreeMap::new(),
            proposals: BTreeMap::new(),
            flying: BTreeMap::new(),
            submitted: 0,
            asked: channel(),
            started: 0,
            reports: 0,
            probed: Vec::new(),
        })
    }

    /// Starts a process of `node`, which reads on from where the one before
    /// was. That one hears of nothing more. What it submitted stays in
    /// flight.
    ///
    /// If the node does not lead, that is the first thing it hears. A real
    /// registry can take longer to say so, and to have that, let the node
    /// lead here and take it back later.
    ///
    /// `waker` is woken whenever the client has something new to poll.
    ///
    /// # Panics
    ///
    /// Panics if the cluster has no such node.
    pub fn start(&mut self, node: NodeId, waker: Waker) -> ScriptedClient {
        self.take_in();
        assert!(self.view().nodes.contains_key(&node), "no node {node}");
        let base = self.base;
        let seat = self.seats.entry(node).or_insert_with(|| Seat::at(base));
        let view = self.steps[seat.position.0 as usize].view.clone();
        let next_proposal = Arc::new(AtomicU64::new(0));
        let (handle, inputs) =
            Handle::new(node, view, self.max_payload, next_proposal.clone(), waker);
        let number = self.started;
        self.started += 1;
        let process = Process {
            number,
            shared: handle.shared(),
            inputs,
            next_proposal,
            nonce: None,
            open: BTreeMap::new(),
            barriers: BTreeMap::new(),
        };
        // A process takes itself for the leader until it hears otherwise.
        if !seat.leads {
            let follows = RegistryEvent::Leads(false);
            process.shared.publish(None, vec![follows]);
        }
        if seat.holds_all {
            let holds_all = RegistryEvent::VotersHoldAll(true);
            process.shared.publish(None, vec![holds_all]);
        }
        seat.replaced = seat.process.replace(process);
        ScriptedClient {
            handle,
            process: number,
            asked: self.asked.0.clone(),
        }
    }

    /// Shows the end of the log to the process of `node` that ran before the
    /// one of now, as if it could reach the cluster again. Nothing that it
    /// asked for since has gone anywhere, and it still learns nothing of that.
    /// Returns whether there is one that was not halted.
    pub fn show_replaced(&mut self, node: NodeId) -> bool {
        let Some(last) = self.steps.last() else {
            return false;
        };
        let seat = self.seats.get(&node);
        let Some(process) = seat.and_then(|seat| seat.replaced.as_ref()) else {
            return false;
        };
        let applied = RegistryEvent::Applied {
            view: last.view.clone(),
            changed: last.changed.clone(),
        };
        let view = Some(last.view.clone());
        process.shared.publish(view, vec![applied]);
        true
    }

    /// The state at the end of the log.
    pub fn view(&self) -> Arc<RegistryView> {
        self.steps[self.steps.len() - 1].view.clone()
    }

    /// Every slot so far with the state it led to, in order. The first is
    /// slot 0.
    pub fn steps(&self) -> &[Step] {
        &self.steps
    }

    /// The last slot that `node` was shown.
    pub fn position(&self, node: NodeId) -> Slot {
        let seat = self.seats.get(&node);
        seat.map_or(self.base, |seat| seat.position)
    }

    /// Shows `node` the next `slots` slots, or as many as there are, and
    /// returns how many that were. A client that has not polled in between
    /// finds them joined into one event, with what came of its proposals after
    /// that. Only a barrier that passed keeps them apart.
    /// Nothing is shown to a node that does not run.
    pub fn advance(&mut self, node: NodeId, slots: u64) -> u64 {
        self.take_in();
        let Some((seat, process)) = running(&mut self.seats, node) else {
            return 0;
        };
        let mut shown = 0;
        let mut events = Vec::new();
        let ahead = self.steps.iter().skip(seat.0 as usize + 1);
        for (step, count) in ahead.zip(1..=slots) {
            process.read(step, &mut events);
            *seat = step.slot;
            shown = count;
        }
        let view = self.steps[seat.0 as usize].view.clone();
        process.shared.publish(Some(view), events);
        shown
    }

    /// What was submitted and has not landed, in the order it was submitted,
    /// whichever node did.
    pub fn flights(&mut self) -> Vec<Flight> {
        self.take_in();
        let flying = self.flying.values();
        let submitted = flying.filter_map(|id| Some((*id, self.proposals.get(id)?)));
        submitted
            .map(|(id, submitted)| Flight {
                id,
                node: submitted.node,
                commands: submitted.proposal.commands.clone(),
                awaited: self.awaits(submitted.node, id),
            })
            .collect()
    }

    /// Lets one more slot hold the proposals `ids`, in this order, and
    /// returns the slot. One that has landed before can land again, as a
    /// copy. A slot can also be empty.
    ///
    /// Who submitted a proposal learns its outcome when it is shown the
    /// slot.
    ///
    /// # Panics
    ///
    /// Panics if one of `ids` is unknown, refused or discarded.
    pub fn land(&mut self, ids: &[ProposalId]) -> Slot {
        self.take_in();
        let mut proposals = Vec::new();
        let mut landed = Vec::new();
        for id in ids {
            let submitted = self.proposals.get_mut(id);
            let submitted = submitted.unwrap_or_else(|| panic!("{id:?} cannot land"));
            submitted.landed = true;
            self.flying.remove(&submitted.number);
            proposals.push(submitted.proposal.clone());
            landed.push(Landed {
                id: *id,
                node: submitted.node,
                commands: submitted.proposal.commands.clone(),
                settled: None,
            });
        }
        let (slot, entries) = self.apply(&proposals);
        for (landed, settled) in landed.iter_mut().zip(entries.settled) {
            landed.settled = settled;
        }
        self.record(slot, entries.changed, landed);
        slot
    }

    /// Tells who submitted `id` that its fate is unknown, and returns whether
    /// anybody still waited for it. It can land all the same, now or later,
    /// and nobody is told.
    ///
    /// Nothing expires by itself here, where a real registry gives up after a
    /// while. It does so even for what has landed, as long as the node was
    /// not shown that, though [`flights`](Self::flights) leaves it out by
    /// then.
    pub fn expire(&mut self, id: ProposalId) -> bool {
        self.take_in();
        self.answer(id, |request| RegistryEvent::Unknown { request })
    }

    /// Loses `id`, so that it does not land any more. If it never has, who
    /// submitted it is told that its fate is unknown.
    pub fn discard(&mut self, id: ProposalId) {
        self.take_in();
        if self.forget(id) {
            self.answer(id, |request| RegistryEvent::Unknown { request });
        }
    }

    /// Refuses `id`, as a registry does for a boot while the process that it
    /// replaces still runs. It does not land any more.
    ///
    /// # Panics
    ///
    /// Panics if it has landed: whatever is refused never applied.
    pub fn refuse(&mut self, id: ProposalId, reason: SubmitError) {
        self.take_in();
        assert!(self.forget(id), "{id:?} is not in flight");
        self.answer(id, |request| RegistryEvent::Refused { request, reason });
    }

    /// The barriers that nobody has answered, by node and in the order they
    /// were asked for.
    pub fn barriers(&mut self) -> Vec<OpenBarrier> {
        self.take_in();
        let mut all = Vec::new();
        for (node, seat) in &self.seats {
            let Some(process) = &seat.process else {
                continue;
            };
            let open = process.barriers.iter().filter(|(_, asked)| !asked.passed);
            all.extend(open.map(|(request, asked)| OpenBarrier {
                process: process.number,
                node: *node,
                request: *request,
                started: asked.started,
                needs: asked.needs,
            }));
        }
        all
    }

    /// Lets `barrier` pass, and returns whether it was open. It proves what
    /// was decided when it was asked for and nothing beyond, and its client
    /// is told once it was shown all of that.
    ///
    /// Nothing asks whether a majority hears the node. That is for the test
    /// to say, also of a boot that was banned: a real one gets no proof from
    /// voters that know of the ban, but it can have had its proof before.
    pub fn pass_barrier(&mut self, barrier: OpenBarrier) -> bool {
        self.take_in();
        let Some((position, process)) = self.asker(barrier) else {
            return false;
        };
        let asked = process.barriers.get_mut(&barrier.request);
        let Some(asked) = asked.filter(|asked| !asked.passed) else {
            return false;
        };
        asked.passed = true;
        let mut events = Vec::new();
        process.finish_barriers(*position, &mut events);
        process.shared.publish(None, events);
        true
    }

    /// Ends `barrier` without a proof, and returns whether its client still
    /// waited for it. One that passed can still end like this until its
    /// client was told.
    pub fn fail_barrier(&mut self, barrier: OpenBarrier) -> bool {
        self.take_in();
        let Some((_, process)) = self.asker(barrier) else {
            return false;
        };
        let request = barrier.request;
        let waited = process.barriers.remove(&request).is_some();
        if waited {
            let unknown = RegistryEvent::Unknown { request };
            process.shared.publish(None, vec![unknown]);
        }
        waited
    }

    /// Has `node` believe that it leads, or that it does not, now and in
    /// every process to come. Several can believe it at once, and at first
    /// none does.
    ///
    /// # Panics
    ///
    /// Panics if a node is to lead that does not vote, because none does.
    pub fn set_leads(&mut self, node: NodeId, leads: bool) {
        self.take_in();
        let votes = self.registry.state().is_some_and(|s| s.is_voter(node));
        assert!(votes || !leads, "{node} does not vote");
        let base = self.base;
        let seat = self.seats.entry(node).or_insert_with(|| Seat::at(base));
        if seat.leads != leads {
            seat.leads = leads;
            if let Some(process) = &seat.process {
                let leads = RegistryEvent::Leads(leads);
                process.shared.publish(None, vec![leads]);
            }
        }
    }

    /// Has `node` believe that the voters hold everything that was decided
    /// before them, or that they may not, now and in every process to come.
    /// At first none does, and nothing else here changes that: a test that
    /// has other voters begin takes it back itself.
    pub fn set_voters_hold_all(&mut self, node: NodeId, holds_all: bool) {
        self.take_in();
        let base = self.base;
        let seat = self.seats.entry(node).or_insert_with(|| Seat::at(base));
        if seat.holds_all != holds_all {
            seat.holds_all = holds_all;
            if let Some(process) = &seat.process {
                let holds_all = RegistryEvent::VotersHoldAll(holds_all);
                process.shared.publish(None, vec![holds_all]);
            }
        }
    }

    /// Halts the registry of `node`, as a failed disk or a majority of voters
    /// with another state does, and returns whether one ran. Its client is
    /// told that the fate of everything it waits for is unknown, then the
    /// `reason`. From then on it is refused whatever it asks for, as is what
    /// it wants to rehearse right before that, and it keeps the last state it
    /// was shown. What it submitted stays in flight.
    pub fn halt(&mut self, node: NodeId, reason: HaltReason) -> bool {
        self.take_in_before(Some(node));
        let seat = self.seats.get_mut(&node);
        let Some(process) = seat.and_then(|seat| seat.process.take()) else {
            return false;
        };
        let unknown = |request| RegistryEvent::Unknown { request };
        let barriers = process.barriers.into_keys();
        let open = process.open.into_values().chain(barriers).map(unknown);
        process.shared.halt(reason, open.collect(), unknown);
        true
    }

    /// Puts `commands` in flight as the process that runs `node`, which does
    /// not know of it, as a registry does on its own account. Returns `None`
    /// if none runs, or if it was not shown its boot or has been replaced.
    ///
    /// Nothing asks whether the node can know what it says there. That is
    /// for a test that wants something in the log which
    /// [`tick`](Self::tick) or [`suspect`](Self::suspect) would not put
    /// there.
    pub fn propose(&mut self, node: NodeId, commands: Vec<Command>) -> Option<ProposalId> {
        self.take_in();
        let from = self.speaker(node)?;
        let version = self.view().cluster.cluster_version;
        let (_, process) = running(&mut self.seats, node)?;
        let id = ProposalId {
            process: process.nonce?,
            seq: process.next_proposal.fetch_add(1, Ordering::Relaxed),
        };
        let proposal = Proposal {
            version,
            id,
            from: Some(from),
            commands,
        };
        self.submit(node, proposal);
        Some(id)
    }

    /// Takes `node` down as voters do that no longer reach it, and returns
    /// whether it counts as down.
    ///
    /// `connected` are the nodes that reach each other. The voters among them
    /// that run report `node`, all in one slot. A voter can only report the
    /// boot it was shown, so one that has yet to be shown the current boot of
    /// `node` says nothing. Unless more than half of all voters report it,
    /// nothing lands.
    pub fn suspect(&mut self, connected: &[NodeId], node: NodeId) -> bool {
        self.take_in();
        let witnesses = self.witnesses(connected, node);
        let voters = self.view().cluster.voters.len();
        if self.is_up(node) && 2 * witnesses.len() > voters {
            self.report(node, witnesses, |target, seq| Command::Suspect {
                target,
                seq,
                failed: Paths::HEARTBEAT.union(Paths::PROBE),
            });
        }
        !self.is_up(node)
    }

    /// Takes back what [`suspect`](Self::suspect) had voters say about
    /// `node`, and returns whether the node counts as up. One that stopped on
    /// its own account stays down.
    ///
    /// Each voter among the `connected` nodes takes back its own report, once
    /// it was shown that this stands. Unless more than half of all voters are
    /// connected and run, nothing lands. One whose own boot was banned is not
    /// among those.
    pub fn unsuspect(&mut self, connected: &[NodeId], node: NodeId) -> bool {
        self.take_in();
        let now = self.view();
        let mut witnesses = self.witnesses(connected, node);
        witnesses.retain(|voter| {
            let stands = |view: &RegistryView| {
                let node = view.nodes.get(&node);
                node.is_some_and(|node| node.suspected_by.contains_key(voter))
            };
            stands(self.shown(*voter)) && stands(&now)
        });
        if !witnesses.is_empty() && self.can_decide(connected) {
            self.report(node, witnesses, |target, seq| Command::Unsuspect {
                target,
                seq,
            });
        }
        self.is_up(node)
    }

    /// Advances registry time by `delta_ms`, or by the most that one tick
    /// can carry, in a slot of its own and whoever leads. Returns whether it
    /// did.
    ///
    /// `connected` are the nodes that reach each other. It takes more than
    /// half of all voters among them, all running and none as a boot that was
    /// banned, and one that was shown its boot and the tick before this one:
    /// time is measured from there. Ticks that the nodes submit are in flight
    /// like everything else.
    pub fn tick(&mut self, connected: &[NodeId], delta_ms: u64) -> bool {
        self.take_in();
        let base_seq = self.view().tick_seq;
        let mut speakers = self.speakers(connected).into_iter();
        let speaker = speakers.find(|voter| self.shown(*voter).tick_seq == base_seq);
        let Some(speaker) = speaker.filter(|_| self.can_decide(connected)) else {
            return false;
        };
        let tick = Command::Tick { base_seq, delta_ms };
        let id = self.propose(speaker, vec![tick]);
        self.land(id.as_slice());
        self.view().tick_seq > base_seq
    }

    /// Changes the settings in a slot of their own, which epochs follow that
    /// are assigned later. No command does this, so the log alone does not
    /// lead to the state behind it.
    pub fn change_settings(
        &mut self,
        change: impl FnOnce(&mut Settings),
    ) -> Result<Slot, Rejected> {
        self.take_in();
        let view = self.view();
        let mut settings = view.cluster.settings.clone();
        change(&mut settings);
        let longest_ms = view.cluster.max_dedup_window_ms;
        if settings.check(longest_ms).is_err() {
            return Err(Rejected::Invalid);
        }
        let slot = self.land(&[]);
        self.registry.edit(|state| {
            state.cluster.settings = settings;
            state.cluster.configured = slot;
        });
        self.steps.pop();
        self.states.pop();
        let changed = Changed {
            cluster: true,
            ..Changed::default()
        };
        self.record(slot, changed, Vec::new());
        Ok(slot)
    }

    /// Asks `node` who answers at the URL of `target`, as a registry does
    /// before it lets a boot of `target` through. `probe` names the question.
    /// Returns whether it was asked.
    pub fn probe(&mut self, node: NodeId, probe: u64, target: NodeId) -> bool {
        self.take_in();
        let view = self.view();
        let target = view.nodes.get(&target).map(|found| (target, found));
        let running = running(&mut self.seats, node);
        let (Some((target, found)), Some((_, process))) = (target, running) else {
            return false;
        };
        let question = RegistryEvent::ProbeNode {
            probe,
            node: target,
            url: found.url.clone(),
            key: found.key,
        };
        process.shared.publish(None, vec![question]);
        true
    }

    /// The answers to [`probe`](Self::probe) that came since the last call,
    /// with the node that gave them.
    pub fn take_probed(&mut self) -> Vec<(NodeId, u64, Option<PeerId>)> {
        self.take_in();
        std::mem::take(&mut self.probed)
    }

    /// Does what consensus does at its best, with every node connected and
    /// quick: everything in flight lands in the order it was submitted, each
    /// in a slot of its own, every node is shown all of it and every barrier
    /// passes. Returns whether there was anything to do.
    ///
    /// It does not ask who is cut off or banned, or whether a majority runs.
    /// So it belongs at the end of a run, after everything has healed. Before
    /// that it would decide what nobody could and prove what nobody was told.
    pub fn settle(&mut self) -> bool {
        self.take_in();
        let flying = self.flying.values().copied().collect::<Vec<_>>();
        let mut busy = !flying.is_empty();
        for id in flying {
            self.land(&[id]);
        }
        for node in self.seats.keys().copied().collect::<Vec<_>>() {
            busy |= self.advance(node, u64::MAX) > 0;
        }
        for barrier in self.barriers() {
            busy |= self.pass_barrier(barrier);
        }
        busy
    }

    /// What an export of a node has that was shown the state behind `through`
    /// and nothing later, with the genesis and the digest that go with it.
    ///
    /// Nobody decided what is in the log by consensus. So the part that is
    /// about that says that all of these slots are decided, and nothing of
    /// who did it.
    ///
    /// # Panics
    ///
    /// Panics if there is no such slot, or if it is before the last
    /// [`begin`](Self::begin).
    pub fn snapshot(&self, through: Slot) -> (Bytes, Genesis, Digest) {
        let place = through.0.checked_sub(self.base.0);
        let found = place.and_then(|place| self.states.get(place as usize));
        let found = found.unwrap_or_else(|| panic!("no state of this generation at {through}"));
        let core = decided_through(&self.genesis, through).expect("a group that can decide");
        let snapshot = Snapshot {
            through,
            state: found.snapshot().into(),
            core,
        };
        let digest = digest_of(found).expect("a cluster");
        (snapshot.to_bytes(), self.genesis.clone(), digest)
    }

    /// Goes on with the registry that a recovery `made` of a
    /// [`snapshot`](Self::snapshot), as if every node had installed it. The
    /// slots behind that are gone, and so is everything in flight. The last
    /// step that is left shows the new state, where every node starts to
    /// read. None of them leads.
    ///
    /// # Panics
    ///
    /// Panics if a process still runs, or if `made` comes from another
    /// cluster.
    pub fn begin(&mut self, made: &Rewritten) {
        self.take_in();
        let running = self.seats.iter().find(|(_, seat)| seat.process.is_some());
        assert!(
            running.is_none(),
            "node {:?} still runs",
            running.map(|(node, _)| node)
        );
        let base = made.view.applied;
        let kept = base.0.checked_sub(self.base.0).expect("a later state");
        assert!(
            (kept as usize) < self.states.len(),
            "there is no slot {base}"
        );
        let ours = self.view().cluster.cluster_id;
        assert_eq!(made.view.cluster.cluster_id, ours, "another cluster");
        let read = Snapshot::from_bytes(base, &made.snapshot).expect("it was made as one");
        self.registry = Registry::from_snapshot(&read.state).expect("it was checked");
        self.genesis.clone_from(&made.genesis);
        self.max_payload = max_payload(&self.genesis);
        self.base = base;
        self.seats.clear();
        self.proposals.clear();
        self.flying.clear();
        self.states.clear();
        self.steps.truncate(base.0 as usize);
        let changed = Changed {
            all: true,
            ..Changed::default()
        };
        self.record(base, changed, Vec::new());
    }

    /// Takes what the clients asked for since the last call. Every call that
    /// changes something does this first, so a barrier needs exactly what was
    /// decided when it was asked for.
    fn take_in(&mut self) {
        self.take_in_before(None);
    }

    /// The same if the registry at `halts` answers nothing of that any more.
    fn take_in_before(&mut self, halts: Option<NodeId>) {
        let needs = self.steps[self.steps.len() - 1].slot;
        let order = self.asked.1.try_iter().zip(0_u64..);
        let order = order.collect::<BTreeMap<Name, u64>>();
        let mut submitted = Vec::new();
        for (node, seat) in &mut self.seats {
            let Some(process) = &mut seat.process else {
                continue;
            };
            let ended = loop {
                match process.inputs.try_recv() {
                    Ok(Input::Request(Request::Submit {
                        id,
                        proposal,
                        payload,
                        boots,
                    })) => {
                        if boots {
                            process.nonce = Some(proposal.process);
                        }
                        process.open.insert(proposal, id);
                        let place = order.get(&(process.number, id)).copied();
                        submitted.push((place.unwrap_or(u64::MAX), *node, payload));
                    }
                    Ok(Input::Rehearse(id, proposal)) => {
                        let rehearsed = self.registry.rehearse(&proposal);
                        let (slot, outcome) = rehearsed.expect("a cluster");
                        let event = if halts == Some(*node) {
                            RegistryEvent::Refused {
                                request: id,
                                reason: SubmitError::Halted,
                            }
                        } else {
                            RegistryEvent::Rehearsed {
                                request: id,
                                slot,
                                outcome,
                            }
                        };
                        process.shared.publish(None, vec![event]);
                    }
                    Ok(Input::Request(Request::Barrier { id, started })) => {
                        let asked = Asked {
                            started,
                            needs,
                            passed: false,
                        };
                        process.barriers.insert(id, asked);
                    }
                    Ok(Input::Probed(probe, answer)) => self.probed.push((*node, probe, answer)),
                    // Nobody was given an inbox.
                    Ok(Input::Peer(..)) => {}
                    Ok(Input::Stop) | Err(TryRecvError::Disconnected) => break true,
                    Err(TryRecvError::Empty) => break false,
                }
            };
            if ended {
                seat.process = None;
            }
        }
        submitted.sort_by_key(|(place, ..)| *place);
        for (_, node, payload) in submitted {
            let proposal = decode_proposal(needs, &payload).expect("the handle has encoded it");
            self.submit(node, proposal);
        }
    }

    fn submit(&mut self, node: NodeId, proposal: Proposal) {
        let (number, id) = (self.submitted, proposal.id);
        self.submitted += 1;
        self.flying.insert(number, id);
        let submitted = Submitted {
            number,
            node,
            proposal,
            landed: false,
        };
        let earlier = self.proposals.insert(id, submitted);
        assert!(earlier.is_none(), "two processes share the nonce of {id:?}");
    }

    fn apply(&mut self, proposals: &[Proposal]) -> (Slot, SlotEntries) {
        let slot = self.registry.next_slot();
        let entries = self.registry.apply_slot(slot, proposals);
        let entries = entries.expect("the next slot, in the version of the cluster");
        (slot, entries)
    }

    fn record(&mut self, slot: Slot, changed: Changed, landed: Vec<Landed>) {
        let view = self.registry.view().expect("the cluster exists");
        self.states.push(self.registry.clone());
        self.steps.push(Step {
            slot,
            view,
            changed,
            landed,
        });
    }

    fn awaits(&self, node: NodeId, id: ProposalId) -> bool {
        let seat = self.seats.get(&node);
        let process = seat.and_then(|seat| seat.process.as_ref());
        process.is_some_and(|process| process.open.contains_key(&id))
    }

    /// Ends the wait for `id`, if anybody waits.
    fn answer(&mut self, id: ProposalId, event: impl FnOnce(RequestId) -> RegistryEvent) -> bool {
        let processes = self.seats.values_mut().filter_map(|s| s.process.as_mut());
        for process in processes {
            if let Some(request) = process.open.remove(&id) {
                process.shared.publish(None, vec![event(request)]);
                return true;
            }
        }
        false
    }

    /// Keeps `id` from landing, and returns whether it never has.
    fn forget(&mut self, id: ProposalId) -> bool {
        self.proposals.remove(&id).is_some_and(|submitted| {
            self.flying.remove(&submitted.number);
            !submitted.landed
        })
    }

    /// The incarnation that the process of `node` speaks as, once it was
    /// shown that boot.
    fn speaker(&self, node: NodeId) -> Option<Incarnation> {
        let seat = self.seats.get(&node)?;
        let nonce = seat.process.as_ref()?.nonce?;
        let boot = self.registry.boot_of(node, nonce)?;
        (boot.boot_slot <= seat.position).then_some(boot)
    }

    /// The process that waits for `barrier` and the position of its node.
    fn asker(&mut self, barrier: OpenBarrier) -> Option<(&mut Slot, &mut Process)> {
        let running = running(&mut self.seats, barrier.node);
        running.filter(|(_, process)| process.number == barrier.process)
    }

    /// The state that `node` was shown last.
    fn shown(&self, node: NodeId) -> &RegistryView {
        &self.steps[self.position(node).0 as usize].view
    }

    /// The voters among `connected` that run and are heard. The others hear
    /// nothing from a boot that was banned, nor from a node that is shut out.
    /// A process that was not shown its boot does not speak as that, and is
    /// heard.
    fn heard(&self, connected: &[NodeId]) -> Vec<NodeId> {
        let Some(state) = self.registry.state() else {
            return Vec::new();
        };
        let heard = |(voter, seat): (&NodeId, &Seat)| {
            let banned = || self.speaker(*voter).is_some_and(|b| state.is_banned(b));
            let is_member = state.nodes.get(voter).is_some_and(|node| node.is_member());
            let votes = is_member && state.is_voter(*voter) && connected.contains(voter);
            (seat.process.is_some() && votes && !banned()).then_some(*voter)
        };
        self.seats.iter().filter_map(heard).collect()
    }

    /// Those of them that were shown their boot, and so can propose.
    fn speakers(&self, connected: &[NodeId]) -> Vec<NodeId> {
        let mut speakers = self.heard(connected);
        speakers.retain(|voter| self.speaker(*voter).is_some());
        speakers
    }

    /// The speakers that watch the current boot of `node`: they were shown it,
    /// and it is not shut out.
    fn witnesses(&self, connected: &[NodeId], node: NodeId) -> Vec<NodeId> {
        let state = self.registry.state();
        let current = state.and_then(|state| {
            let boot = state.incarnation(node);
            boot.filter(|boot| !state.is_shut_out(*boot))
        });
        let Some(current) = current.map(|boot| boot.boot_slot) else {
            return Vec::new();
        };
        let watches = |voter: &NodeId| {
            let known = self.shown(*voter).nodes.get(&node);
            *voter != node && known.is_some_and(|node| node.boot == Some(current))
        };
        let mut speakers = self.speakers(connected);
        speakers.retain(watches);
        speakers
    }

    /// Whether more than half of all voters are heard.
    fn can_decide(&self, connected: &[NodeId]) -> bool {
        2 * self.heard(connected).len() > self.view().cluster.voters.len()
    }

    fn is_up(&self, node: NodeId) -> bool {
        self.view().nodes.get(&node).is_some_and(|node| node.up)
    }

    /// Lands what `command` makes each of `voters` say about `node`.
    fn report(
        &mut self,
        node: NodeId,
        voters: Vec<NodeId>,
        command: impl Fn(Incarnation, u64) -> Command,
    ) {
        let Some(target) = self.registry.state().and_then(|s| s.incarnation(node)) else {
            return;
        };
        let mut ids = Vec::new();
        for voter in voters {
            self.reports += 1;
            ids.extend(self.propose(voter, vec![command(target, self.reports)]));
        }
        self.land(&ids);
    }
}

/// The position of `node` and its process, if one runs.
fn running(seats: &mut BTreeMap<NodeId, Seat>, node: NodeId) -> Option<(&mut Slot, &mut Process)> {
    let seat = seats.get_mut(&node)?;
    Some((&mut seat.position, seat.process.as_mut()?))
}

impl Process {
    /// Tells what `step` means to this process.
    fn read(&mut self, step: &Step, events: &mut Vec<RegistryEvent>) {
        events.push(RegistryEvent::Applied {
            view: step.view.clone(),
            changed: step.changed.clone(),
        });
        for landed in &step.landed {
            let Some(request) = self.open.remove(&landed.id) else {
                continue;
            };
            events.push(match &landed.settled {
                Some(settled) => RegistryEvent::Completed {
                    request,
                    slot: settled.slot,
                    outcomes: settled.outcomes.clone(),
                },
                None => RegistryEvent::Unknown { request },
            });
        }
        self.finish_barriers(step.slot, events);
    }

    /// Reports the barriers that passed and need nothing after `position`.
    fn finish_barriers(&mut self, position: Slot, events: &mut Vec<RegistryEvent>) {
        self.barriers.retain(|request, asked| {
            let done = asked.passed && asked.needs <= position;
            if done {
                events.push(RegistryEvent::Barrier {
                    request: *request,
                    started: asked.started,
                    slot: asked.needs,
                });
            }
            !done
        });
    }
}

/// The client of a node that reads a [`ScriptedRegistry`]. Dropping it ends
/// the process.
#[derive(Debug)]
pub struct ScriptedClient {
    handle: Handle,
    process: u64,
    asked: Sender<Name>,
}

impl RegistryClient for ScriptedClient {
    fn view(&self) -> Arc<RegistryView> {
        self.handle.view()
    }

    fn submit(&mut self, commands: Vec<Command>) -> RequestId {
        let request = self.handle.submit(commands);
        // The registry can be gone before its clients.
        let _ = self.asked.send((self.process, request));
        request
    }

    /// Tries `command` on the state behind the last slot, also if this node
    /// was not shown that yet.
    fn rehearse(&mut self, command: Command) -> RequestId {
        self.handle.rehearse(command)
    }

    fn read_barrier(&mut self, now: MonoTime) -> RequestId {
        self.handle.read_barrier(now)
    }

    fn poll(&mut self) -> Option<RegistryEvent> {
        self.handle.poll()
    }

    fn probed(&mut self, probe: u64, answer: Option<PeerId>) {
        self.handle.probed(probe, answer);
    }

    fn close(&mut self) {
        self.handle.stop();
    }

    /// What is known of its requests. The rest stays at 0, as no thread keeps
    /// a registry here.
    fn metrics(&self, page: &mut Page) {
        self.handle.metrics(page);
    }
}
