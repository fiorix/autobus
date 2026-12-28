//! Three nodes on one applied log.
//!
//! Every node has its own store and its own process, and they share one
//! registry state machine: what one of them submits applies at once and
//! the others see it at their next look. That is consensus at its best,
//! which is all these tests need of it. They are about what the nodes say
//! to each other, so the links are the rig's: it carries each message to
//! its node, in order, and a test can cut one.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::rc::Rc;
use std::sync::Arc;
use std::task::Waker;

use autobus_core::hash::shard_of;
use autobus_core::id::{
    ClusterId, Epoch, EpochKey, GenerationId, Incarnation, Member, NodeId, NodeKey, Offset, Roles,
    ShardId, Slot,
};
use autobus_core::ingress::{
    Gap, GapKind, Publish, PublishAck, PublishError, ReadBatch, ReadError, ReadItem, ReadRequest,
    ReadStart,
};
use autobus_core::peer::{Commits, Forward, Forwarded, LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::position::{Cursor, Position};
use autobus_core::queue::QueueName;
use autobus_core::range::OffsetRange;
use autobus_core::record::Record;
use autobus_core::registry::{
    Applied, Bootstrap, Command, CommitReport, ExpectedState, HaltReason, NodeState, Outcome,
    Phase, ProposalId, RegistryClient, RegistryEvent, RegistryView, RequestId, Settings, Trimmed,
};
use autobus_core::store::{LocalStore as _, ReadItems, ReadPage, StoreEvent};
use autobus_core::time::MonoTime;
use autobus_core::wire::{
    RangeCall, RangeDone, RangeError, RangeReply, Reply, Request, Seal, Stop,
};
use autobus_registry::{ScriptedClient, ScriptedRegistry, TestNode};
use autobus_shard::oracle::{Began, Oracle, hold};
use autobus_shard::sequencer::Limits;
use autobus_storage::Memory;
use bytes::Bytes;

use super::{
    ADMIN, GENERATION, SHARDS, Stepped, TestClock, Unsettled, delivered, queue, storage_config,
};
use crate::core::{Trace, Traced, pin_sets};
use crate::count::{About, Counted};
use crate::{Answer, Clock, Config, Core, Outbound, Status};

mod copies;
mod counts;
mod damage;
mod epochs;
mod moves;
mod recovery;
mod trims;

// How many of the nodes vote when a cluster begins. They come first.
const VOTERS: usize = 3;

// Those that vote now.
fn voters_of(view: &RegistryView) -> Vec<u64> {
    let voters = view.cluster.voters.iter();
    let named = voters.flat_map(|voter| {
        let mut nodes = view.nodes.iter();
        nodes.find(|(_, node)| node.replica == *voter)
    });
    named.map(|(id, _)| id.0).collect()
}

// How long a registry waits for a proposal it cannot get decided.
const GIVES_UP_MS: u64 = 5_000;

// The one applied log and everything that was applied to it.
struct Log {
    registry: ScriptedRegistry,
    // The account of the run that is kept apart from the nodes: every
    // state the log goes through is shown to it, in order.
    oracle: Oracle,
    clock: TestClock,
    // The log of the run, which the nodes write too.
    trace: Trace,
    // While set, whatever is proposed on a member's answer to a seal is
    // lost on its way to the registry.
    loses_seals: bool,
    applied: Vec<(Command, Outcome)>,
    // How many requests the nodes made to have commands decided.
    submissions: u32,
    // How often a node asked for a barrier, in all and by process.
    barriers: u64,
    barriers_by: BTreeMap<[u8; 16], u64>,
    // Questions the registry puts to whichever node looks next, and the
    // answers it got.
    probes: VecDeque<RegistryEvent>,
    probed: Vec<(u64, Option<PeerId>)>,
    // What the node that is told of a probe's answer then proposes, as a
    // registry does that acts on the answer.
    on_probed: VecDeque<Vec<Command>>,
    // What every node is told about leading, once a test says so.
    leads: Option<bool>,
    // The nodes that reach a majority of the voters. A banned boot is not
    // among them and counts for none. The registry decides for them and
    // shows them what was decided. The others get nothing of it, and what
    // they propose waits. While unset, everybody is served at once, whoever
    // is cut off.
    served: Option<BTreeSet<NodeId>>,
    // When a proposal of a node that is not served was first seen. Its
    // registry gives up on it after a while, and it can land all the same.
    stuck: BTreeMap<ProposalId, u64>,
}

// One node's handle on the shared log: a client of the scripted registry
// that has consensus at its best whenever the node looks.
struct Voice {
    log: Rc<RefCell<Log>>,
    node: NodeId,
    process: [u8; 16],
    client: ScriptedClient,
}

impl Voice {
    fn new(log: &Rc<RefCell<Log>>, node: NodeId, process: [u8; 16]) -> Self {
        let mut inner = log.borrow_mut();
        // Nodes without a vote never lead, whatever a test says.
        let votes = voters_of(&inner.registry.view()).contains(&node.0);
        let leads = votes && inner.leads.unwrap_or(true);
        inner.registry.set_leads(node, leads);
        let client = inner.registry.start(node, Waker::noop().clone());
        inner.registry.advance(node, u64::MAX);
        drop(inner);
        Self {
            log: Rc::clone(log),
            node,
            process,
            client,
        }
    }
}

impl Log {
    // Lands the next proposal of `node`, shows the node everything and
    // lets its barriers pass.
    fn serve(&mut self, node: NodeId) {
        if let Some(served) = &self.served {
            // The first voter that is served leads, and nobody else does.
            let voters = voters_of(&self.registry.view());
            let first = served.iter().find(|node| voters.contains(&node.0));
            let leads = first == Some(&node);
            self.registry.set_leads(node, leads);
            if !served.contains(&node) {
                let now = self.clock.0.0.get();
                for flight in self.registry.flights() {
                    if flight.node == node {
                        let since = *self.stuck.entry(flight.id).or_insert(now);
                        if flight.awaited && now - since >= GIVES_UP_MS {
                            self.registry.expire(flight.id);
                        }
                    }
                }
                let given_up = MonoTime::from_millis(now.saturating_sub(GIVES_UP_MS));
                for barrier in self.registry.barriers() {
                    if barrier.node == node && now >= GIVES_UP_MS && barrier.started <= given_up {
                        self.registry.fail_barrier(barrier);
                    }
                }
                return;
            }
        }
        if let Some(leads) = self.leads {
            let votes = voters_of(&self.registry.view()).contains(&node.0);
            self.registry.set_leads(node, leads && votes);
        }
        for flight in self.registry.flights() {
            let seals = |command: &Command| {
                matches!(
                    command,
                    Command::Fenced { .. } | Command::SealClean { .. } | Command::Decided { .. }
                )
            };
            if self.loses_seals && flight.commands.iter().any(seals) {
                self.registry.discard(flight.id);
            }
        }
        let flights = self.registry.flights();
        if let Some(flight) = flights.iter().find(|flight| flight.node == node) {
            self.registry.land(&[flight.id]);
            let step = self.registry.steps().last().expect("it landed");
            // Into the log that the nodes write too, so that the state is
            // judged in its place among what they did.
            self.trace
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(Traced::Applied {
                    view: Arc::clone(&step.view),
                    now: MonoTime::from_millis(self.clock.0.0.get()),
                });
            for landed in &step.landed {
                let settled = landed.settled.clone().expect("on record");
                let commands = landed.commands.iter().cloned();
                self.applied.extend(commands.zip(settled.outcomes));
            }
        }
        self.registry.advance(node, u64::MAX);
        for barrier in self.registry.barriers() {
            if barrier.node == node {
                self.registry.pass_barrier(barrier);
            }
        }
    }
}

impl RegistryClient for Voice {
    fn view(&self) -> Arc<RegistryView> {
        self.client.view()
    }

    fn submit(&mut self, commands: Vec<Command>) -> RequestId {
        self.log.borrow_mut().submissions += 1;
        self.client.submit(commands)
    }

    fn rehearse(&mut self, command: Command) -> RequestId {
        self.client.rehearse(command)
    }

    fn read_barrier(&mut self, now: MonoTime) -> RequestId {
        let mut log = self.log.borrow_mut();
        log.barriers += 1;
        *log.barriers_by.entry(self.process).or_default() += 1;
        self.client.read_barrier(now)
    }

    fn probed(&mut self, probe: u64, answer: Option<PeerId>) {
        let follows = {
            let mut log = self.log.borrow_mut();
            log.probed.push((probe, answer));
            log.on_probed.pop_front()
        };
        if let Some(commands) = follows {
            self.client.submit(commands);
        }
    }

    fn poll(&mut self) -> Option<RegistryEvent> {
        if let Some(event) = self.client.poll() {
            return Some(event);
        }
        let mut log = self.log.borrow_mut();
        if let Some(question) = log.probes.pop_front() {
            return Some(question);
        }
        log.serve(self.node);
        drop(log);
        self.client.poll()
    }
}

struct Process {
    disk: Memory,
    core: Option<Core<Stepped, Voice, TestClock>>,
    starts: u8,
    unsettled: Unsettled,
}

struct Cluster {
    log: Rc<RefCell<Log>>,
    clock: TestClock,
    // The commit of each epoch as its sequencer last had it. Only the
    // sequencer knows it, and the oracle judges reads by it, also when
    // that node is gone.
    commits: BTreeMap<EpochKey, Offset>,
    // Whether the rig keeps to what a majority can do. Then a node that
    // reaches none is not served, and the voters take one down that they
    // have not heard from for the time the cluster sets.
    strict: bool,
    // Every node asks for one thing at a time.
    narrow: bool,
    // In how many rounds something waited for that.
    held_back: u64,
    // And how many requests were out at one node at most.
    most_out: usize,
    // How often the voters took a node down.
    taken_down: u64,
    // Since when a voter has not reached a node, by voter and node.
    silent: BTreeMap<(u64, u64), u64>,
    // The log of the run: the registry's states, and what each node's
    // sequencers do, in the order they happen.
    trace: Trace,
    // How far each member of an epoch told its sequencer that it holds it.
    held: BTreeMap<(EpochKey, Incarnation), Offset>,
    // The positions a sequencer called a publish a duplicate of.
    duplicates: BTreeSet<String>,
    // How many reads were judged, and how many of them had to be whole.
    reads: u64,
    whole_reads: u64,
    // And how many ended because nobody in reach had more.
    short_reads: u64,
    // Reads that nobody could serve then.
    failed_reads: u64,
    // How often a read was told of what is trimmed.
    trims_told: u64,
    // How many reads by time had missed nothing of it, and how many had.
    by_time: [u64; 2],
    // How many reads went on from a place that was trimmed by then.
    behind: u64,
    // The cursors that readers were given to go on from.
    handed: Vec<Cursor>,
    // What was in the files of each node when time last passed, and how many
    // of them went since the start.
    files: Vec<BTreeMap<u64, Vec<u8>>>,
    files_gone: u64,
    // The highest number that a file of each node ever had.
    newest_file: Vec<u64>,
    // Node `n` is `members[n - 1]`.
    members: Vec<Process>,
    // The connection each node has dialed to each other node, by class.
    links: BTreeMap<(u64, u64, LinkClass), u64>,
    link_seq: u64,
    // Pairs that cannot reach each other.
    cut: BTreeSet<(u64, u64)>,
    // Links whose queue is full: they take nothing and stay up.
    full: BTreeSet<(u64, u64, LinkClass)>,
    // Kinds of request no link has room for, and kinds every link takes
    // and then loses on the way.
    unsent: BTreeSet<&'static str>,
    lost: BTreeSet<&'static str>,
    // For how long what a sequencer says of its commits is on its way, and
    // what is: when it arrives, where, and on which connection.
    commits_take: u64,
    on_their_way: Vec<(u64, u64, Origin, PeerMessage)>,
    // Nodes that turn every count away, as while an epoch closes.
    refuse_counts: BTreeSet<u64>,
    token: u64,
    // The kind of every request carried between two nodes, in order.
    carried: Vec<&'static str>,
    // The counts that are under way, by the node that was asked and their
    // number, with what was acknowledged before.
    counting: BTreeMap<(u64, u64), Vec<(ShardId, Position)>>,
    // How many of them ended and said that nothing is missing.
    whole_counts: u64,
}

// Whether `record` is in what a file has. How a record is written is up to the
// store, but its CRC comes right after the payload, and covers its queue, its
// place and all else.
fn has_record(file: &[u8], record: &Record) -> bool {
    let end = [record.payload(), &record.crc().to_le_bytes()[..]].concat();
    file.windows(end.len()).any(|part| part == end)
}

// The payloads that are in `bytes`, by their numbers.
fn payloads(bytes: &[u8]) -> BTreeSet<u64> {
    let body = b"payload-";
    let parts = bytes.windows(body.len()).enumerate();
    let here = parts.filter(|(_, part)| *part == body);
    here.map(|(at, _)| {
        let digits = bytes[at + body.len()..].iter();
        let digits = digits.take_while(|byte| byte.is_ascii_digit());
        digits.fold(0, |number, digit| number * 10 + u64::from(digit - b'0'))
    })
    .collect()
}

// The name the rig knows a kind of request by.
fn kind(request: &Request) -> &'static str {
    match request {
        Request::Store(_) => "Store",
        Request::Commit(_) => "Commit",
        Request::Seal(_) => "Seal",
        Request::Stop(_) => "Stop",
        Request::Verify(_) => "Verify",
        Request::Fetch(_) => "Fetch",
        Request::Repair(_) => "Repair",
        Request::Count(_) => "Count",
    }
}

type Acked = Result<(u32, u64, bool), PublishError>;

impl Cluster {
    // Three nodes, all of them voters, storage and sequencer, at R = 3,
    // started and settled.
    fn new() -> Self {
        Self::of(3)
    }

    // The same with `count` nodes. With more than three, every epoch has
    // nodes that are none of its members. No shard moves without a reason,
    // however much time passes.
    fn of(count: usize) -> Self {
        let settings = Settings {
            trickle_rebalance_rate: 0,
            ..Settings::default()
        };
        Self::with(count, settings)
    }

    // The same with other settings. No epoch has a longer window for its
    // message IDs than the one they name.
    fn with(count: usize, settings: Settings) -> Self {
        Self::with_shards(count, settings, SHARDS)
    }

    fn with_shards(count: usize, settings: Settings, shard_count: u32) -> Self {
        let window_ms = settings.dedup_window_ms;
        let bootstrap = Bootstrap {
            cluster_id: ClusterId([0xc1; 16]),
            generation: GENERATION,
            cluster_version: 1,
            shard_count,
            max_payload: 1 << 20,
            max_dedup_window_ms: window_ms,
            settings,
            node_key: NodeKey([1; 32]),
            url: "https://node-1.test".to_owned(),
            zone: None,
            roles: Roles::ALL,
            weight: 1,
            admin_key: ADMIN,
        };
        let other = TestNode {
            roles: Roles::ALL,
            weight: 1,
            zone: None,
        };
        let registry = {
            let voters = count.min(VOTERS);
            ScriptedRegistry::new(
                bootstrap,
                vec![other.clone(); voters - 1],
                vec![other; count - voters],
            )
            .expect("a cluster")
        };
        let clock = TestClock::default();
        let mut oracle = Oracle::new(window_ms);
        hold(oracle.applied(&registry.view(), 0));
        let trace = Trace::default();
        let mut cluster = Self {
            log: Rc::new(RefCell::new(Log {
                registry,
                oracle,
                clock: clock.clone(),
                trace: Arc::clone(&trace),
                loses_seals: false,
                applied: Vec::new(),
                submissions: 0,
                barriers: 0,
                barriers_by: BTreeMap::new(),
                probes: VecDeque::new(),
                probed: Vec::new(),
                on_probed: VecDeque::new(),
                leads: None,
                served: None,
                stuck: BTreeMap::new(),
            })),
            clock,
            trace,
            strict: false,
            narrow: false,
            held_back: 0,
            most_out: 0,
            taken_down: 0,
            silent: BTreeMap::new(),
            held: BTreeMap::new(),
            duplicates: BTreeSet::new(),
            reads: 0,
            whole_reads: 0,
            short_reads: 0,
            failed_reads: 0,
            trims_told: 0,
            by_time: [0; 2],
            behind: 0,
            handed: Vec::new(),
            files: vec![BTreeMap::new(); count],
            newest_file: vec![0; count],
            files_gone: 0,
            commits: BTreeMap::new(),
            members: (0..count)
                .map(|_| Process {
                    disk: Memory::default(),
                    core: None,
                    starts: 0,
                    unsettled: Unsettled::default(),
                })
                .collect(),
            links: BTreeMap::new(),
            link_seq: 0,
            cut: BTreeSet::new(),
            full: BTreeSet::new(),
            unsent: BTreeSet::new(),
            lost: BTreeSet::new(),
            commits_take: 0,
            on_their_way: Vec::new(),
            refuse_counts: BTreeSet::new(),
            token: 0,
            carried: Vec::new(),
            counting: BTreeMap::new(),
            whole_counts: 0,
        };
        for node in cluster.nodes() {
            cluster.start(node);
        }
        cluster
    }

    fn nodes(&self) -> std::ops::RangeInclusive<u64> {
        1..=self.members.len() as u64
    }

    // The nodes that nobody has removed.
    fn in_service(&self) -> Vec<u64> {
        let view = self.view();
        let is_removed = |node: &u64| {
            let known = view.nodes.get(&NodeId(*node));
            known.is_some_and(|known| known.state == NodeState::Removed)
        };
        self.nodes().filter(|node| !is_removed(node)).collect()
    }

    fn start(&mut self, node: u64) {
        let log = Rc::clone(&self.log);
        let member = &mut self.members[node as usize - 1];
        assert!(member.core.is_none(), "one process at a time");
        member.starts += 1;
        let nonce = [node as u8 * 16 + member.starts; 16];
        let shards = log.borrow().registry.view().cluster.shard_count;
        let storage = autobus_storage::Config {
            shards,
            ..storage_config()
        };
        let store = Stepped::new(member.disk.open(storage).expect("opens"));
        let voice = Voice::new(&log, NodeId(node), nonce);
        let config = Config {
            node: NodeId(node),
            nonce,
            unsettled: member.unsettled.0.clone(),
            binary_version: "0.1.0".to_owned(),
            max_cluster_version: 1,
            limits: Limits::default(),
            admission_budget_ms: 100,
            shutdown_seal_grace_ms: 5_000,
        };
        let mut core = Core::new(config, store, voice, self.clock.clone());
        core.trace_into(Arc::clone(&self.trace));
        if self.narrow {
            core.narrow();
        }
        member.core = Some(core);
        self.settle();
    }

    // From now on every node asks for one thing at a time.
    fn narrow(&mut self) {
        self.narrow = true;
        for node in self.running_nodes() {
            self.core(node).narrow();
        }
    }

    fn view(&self) -> Arc<RegistryView> {
        self.log.borrow().registry.view()
    }

    fn core(&mut self, node: u64) -> &mut Core<Stepped, Voice, TestClock> {
        self.members[node as usize - 1]
            .core
            .as_mut()
            .expect("a running process")
    }

    fn running(&self, node: u64) -> bool {
        self.members[node as usize - 1].core.is_some()
    }

    fn peer_id(&self, node: u64) -> PeerId {
        PeerId {
            node: NodeId(node),
            boot: self.members[node as usize - 1]
                .core
                .as_ref()
                .and_then(Core::boot)
                .map(|boot| boot.boot_slot),
        }
    }

    // Carries one message of `from` to where it goes. What cannot be
    // carried is handed back, as a transport does.
    fn carry(&mut self, from: u64, outbound: Outbound) {
        // A record counts as sent to be stored whether or not the link
        // takes it: the sequencer's own store has it by then. Its
        // sequencer said so first, and that is what it is judged by.
        self.observe();
        if let Outbound::To {
            message: PeerMessage::Request(Request::Store(store)),
            ..
        } = &outbound
        {
            let (view, now_ms) = (self.view(), self.clock.0.0.get());
            let mut log = self.log.borrow_mut();
            for record in &store.records {
                hold(log.oracle.assigned(store.member.key, record, &view, now_ms));
            }
        }
        match outbound {
            Outbound::To { to, class, .. } => {
                let to = to.0;
                let kind = match &outbound {
                    Outbound::To {
                        message: PeerMessage::Request(request),
                        ..
                    } => Some(kind(request)),
                    _ => None,
                };
                if self.cut.contains(&(from, to))
                    || self.full.contains(&(from, to, class))
                    || !self.running(to)
                    || kind.is_some_and(|kind| self.unsent.contains(kind))
                {
                    self.core(from).send_failed(outbound);
                    return;
                }
                let link = match self.links.get(&(from, to, class)) {
                    Some(link) => *link,
                    None => {
                        self.link_seq += 1;
                        self.links.insert((from, to, class), self.link_seq);
                        self.link_seq
                    }
                };
                let taken = Origin {
                    peer: self.peer_id(to),
                    class,
                    dialed: true,
                    link,
                };
                self.core(from).sent(&outbound, taken);
                let origin = Origin {
                    peer: self.peer_id(from),
                    class,
                    dialed: false,
                    link,
                };
                let Outbound::To { message, .. } = outbound else {
                    return;
                };
                if let Some(kind) = kind {
                    self.carried.push(kind);
                    if self.lost.contains(kind) {
                        return;
                    }
                }
                self.core(to).peer(origin, message);
                self.stored(to);
            }
            Outbound::Reply {
                origin,
                mut message,
            } => {
                let to = origin.peer.node.0;
                if let PeerMessage::Reply(Reply::Range(reply)) = &mut message
                    && matches!(reply.result, Ok(RangeDone::Counted(_)))
                    && self.refuse_counts.contains(&from)
                {
                    let one = Offset::new(1).expect("an offset");
                    let all = OffsetRange::new(one, one).expect("a range");
                    reply.result = Err(RangeError::Unavailable(all));
                }
                // An answer goes out on the connection its request came
                // on, or not at all.
                let live = self.links.get(&(to, from, origin.class)) == Some(&origin.link);
                if !live || self.cut.contains(&(from, to)) || !self.running(to) {
                    return;
                }
                let back = Origin {
                    peer: self.peer_id(from),
                    class: origin.class,
                    dialed: true,
                    link: origin.link,
                };
                if self.commits_take > 0 && matches!(message, PeerMessage::Commits(_)) {
                    let at = self.clock.0.0.get() + self.commits_take;
                    self.on_their_way.push((at, to, back, message));
                    return;
                }
                self.core(to).peer(back, message);
                self.stored(to);
            }
        }
    }

    // Hands over what has been on its way for long enough.
    fn arrive(&mut self) {
        let now = self.clock.0.0.get();
        let there = self.on_their_way.extract_if(.., |(at, ..)| *at <= now);
        for (_, to, origin, message) in there.collect::<Vec<_>>() {
            self.core(to).peer(origin, message);
        }
    }

    // The same cluster, held to what a majority of the voters can do.
    fn strict(count: usize) -> Self {
        let mut cluster = Self::of(count);
        cluster.strict = true;
        cluster
    }

    fn reaches(&self, a: u64, b: u64) -> bool {
        self.running(a) && self.running(b) && (a == b || !self.cut.contains(&(a, b)))
    }

    // Whether the boot that `node` runs as was banned, or the node blocked or
    // removed. The voters hear nothing of it, and it proves nothing to
    // itself. A process that has not booted yet is not the one that was
    // banned.
    fn shut_out(&self, node: u64) -> bool {
        let core = self.members[node as usize - 1].core.as_ref();
        core.and_then(Core::boot)
            .is_some_and(|boot| self.view().is_shut_out(boot))
    }

    // Says whom the registry serves now, and has the voters report the
    // nodes they have not heard from for too long, and take back what
    // they reported of one they hear from again.
    fn watch(&mut self) {
        if !self.strict {
            return;
        }
        let voters = voters_of(&self.view());
        let majority = |cluster: &Self, node: u64| {
            let hears = |voter: &u64| cluster.reaches(node, *voter) && !cluster.shut_out(*voter);
            !cluster.shut_out(node)
                && 2 * voters.iter().filter(|voter| hears(voter)).count() > voters.len()
        };
        let served: BTreeSet<NodeId> = self
            .nodes()
            .filter(|node| majority(self, *node))
            .map(NodeId)
            .collect();
        let now = self.clock.0.0.get();
        let timeout = self.view().cluster.settings.node_timeout_ms;
        for target in self.nodes() {
            // A voter watches the boot on record. A process that has yet to
            // boot does not speak for the one before it.
            let core = self.members[target as usize - 1].core.as_ref();
            let boot = core.and_then(Core::boot);
            let speaks = boot.is_some() && boot == self.view().incarnation(NodeId(target));
            let mut out_of_reach = Vec::new();
            let mut in_reach = Vec::new();
            let heard = voters.iter().copied();
            for voter in heard.filter(|voter| served.contains(&NodeId(*voter))) {
                if speaks && self.reaches(voter, target) {
                    self.silent.remove(&(voter, target));
                    in_reach.push(NodeId(voter));
                } else if now - *self.silent.entry((voter, target)).or_insert(now) >= timeout {
                    out_of_reach.push(NodeId(voter));
                }
            }
            let up = self
                .view()
                .nodes
                .get(&NodeId(target))
                .is_some_and(|node| node.up);
            let mut log = self.log.borrow_mut();
            let steps = log.registry.steps().len();
            if up {
                let still_up = !log.registry.suspect(&out_of_reach, NodeId(target));
                self.taken_down += u64::from(!still_up);
            } else {
                log.registry.unsuspect(&in_reach, NodeId(target));
            }
            // What the voters said is a state like any other.
            let said: Vec<_> = log.registry.steps()[steps..]
                .iter()
                .map(|step| Arc::clone(&step.view))
                .collect();
            for view in said {
                self.trace
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(Traced::Applied {
                        view,
                        now: MonoTime::from_millis(now),
                    });
            }
        }
        self.log.borrow_mut().served = Some(served);
    }

    // One round: every node looks at the registry and its store, and what
    // it then has to say is carried. Returns whether anything moved.
    fn round(&mut self) -> bool {
        self.watch();
        let before = self.view().applied;
        let mut moved = false;
        for node in self.nodes() {
            if !self.running(node) {
                continue;
            }
            self.core(node).poll();
            if let Some(errand) = self.core(node).take_errand() {
                self.members[node as usize - 1].unsettled.carry_out(errand);
                self.core(node).recorded(true);
                moved = true;
            }
            self.stored(node);
            for outbound in self.core(node).take_outbound() {
                moved = true;
                self.carry(node, outbound);
            }
            self.core(node).check_held();
            let (waiting, out) = self.core(node).asked();
            self.held_back += u64::from(waiting > 0);
            self.most_out = self.most_out.max(out);
        }
        self.sample_commits();
        moved || self.view().applied != before
    }

    // Rounds until two in a row move nothing.
    fn settle(&mut self) {
        let mut quiet = 0;
        for _ in 0..10_000 {
            quiet = if self.round() { 0 } else { quiet + 1 };
            if quiet == 2 {
                return;
            }
        }
        panic!("the cluster does not come to rest");
    }

    fn pass(&mut self, ms: u64) {
        // Whoever fell silent since the last look did so before this time
        // passes, and not after it.
        self.watch();
        self.clock.0.0.set(self.clock.0.0.get() + ms);
        self.arrive();
        self.settle();
        self.look_at_files();
    }

    // Lets time pass, `step` ms at once, until `is_so`. If that is not
    // within `most` ms the test ends and says that it waited for `what`.
    #[track_caller]
    fn pass_until(&mut self, step: u64, most: u64, what: &str, is_so: impl Fn(&Self) -> bool) {
        let end = self.clock.0.0.get() + most;
        while !is_so(self) {
            assert!(self.clock.0.0.get() < end, "{most} ms without {what}");
            self.pass(step);
        }
    }

    // Finds the files that went from the disks since the last look. No
    // record in one may be needed yet, unless the node has it in another. A
    // read does not show that: it waits, and is told of a gap once the
    // record is trimmed.
    fn look_at_files(&mut self) {
        let view = self.view();
        // What is behind the end of an epoch never became part of it, and goes
        // with it.
        let is_trimmed = |key: EpochKey, offset: Offset| {
            let shard = view.shard(key.shard).expect("a shard");
            // One that the generations after it know nothing of.
            let is_forgotten = Some(&key.generation) != view.cluster.generations.last()
                && shard.epoch(key).is_none();
            let mut kept = shard.epochs.iter();
            let oldest = kept.find(|epoch| epoch.key.generation == key.generation);
            is_forgotten
                || oldest.is_some_and(|oldest| {
                    let through = match oldest.trimmed() {
                        Trimmed::Nothing => Offset::ZERO,
                        Trimmed::Through(through) => through,
                        Trimmed::Whole => Offset::MAX,
                    };
                    (key.epoch, offset) <= (oldest.key.epoch, through)
                })
        };
        for node in self.nodes() {
            // Looking for every number there can be takes too long to do it
            // each time. The next ones are close to the last one that was
            // there, also if none is left.
            let known = std::mem::take(&mut self.files[node as usize - 1]);
            let newest = self.newest_file[node as usize - 1];
            let ids = known.keys().copied().chain(newest + 1..newest + 8);
            let there: BTreeMap<_, _> = ids
                .filter_map(|id| Some((id, self.file(node, id)?)))
                .collect();
            let gone = known.into_iter().filter(|(id, _)| !there.contains_key(id));
            let gone: Vec<_> = gone.collect();
            let last = there.keys().last().copied().unwrap_or(0);
            self.newest_file[node as usize - 1] = newest.max(last);
            self.files[node as usize - 1] = there;
            for (id, bytes) in gone {
                self.files_gone += 1;
                for (key, offset, record) in self.log.borrow().oracle.records() {
                    assert!(
                        is_trimmed(key, offset)
                            || !has_record(&bytes, record)
                            || self.on_disks(record).contains(&node),
                        "node {node} removed file {id}, and {offset:?} of {key:?} is needed"
                    );
                }
            }
        }
    }

    // Both directions between two nodes stop carrying, and each end is
    // told about every connection it had there.
    fn cut(&mut self, a: u64, b: u64) {
        self.cut.insert((a, b));
        self.cut.insert((b, a));
        let gone: Vec<(u64, u64, LinkClass)> = self
            .links
            .keys()
            .filter(|(from, to, _)| (*from, *to) == (a, b) || (*from, *to) == (b, a))
            .copied()
            .collect();
        for (from, to, class) in gone {
            let link = self.links.remove(&(from, to, class)).expect("listed");
            for (at, other, dialed) in [(from, to, true), (to, from, false)] {
                if self.running(at) {
                    let origin = Origin {
                        peer: self.peer_id(other),
                        class,
                        dialed,
                        link,
                    };
                    self.core(at).peer_down(origin);
                }
            }
        }
    }

    // The pair reaches each other again. Each end dials its links anew
    // and is told when they are up, as a transport does.
    fn heal(&mut self, a: u64, b: u64) {
        let was_cut = self.cut.remove(&(a, b)) | self.cut.remove(&(b, a));
        if !was_cut || !self.running(a) || !self.running(b) {
            return;
        }
        for (from, to) in [(a, b), (b, a)] {
            for class in [LinkClass::Control, LinkClass::Data, LinkClass::Bulk] {
                self.link_seq += 1;
                let link = self.link_seq;
                self.links.insert((from, to, class), link);
                let origin = Origin {
                    peer: self.peer_id(to),
                    class,
                    dialed: true,
                    link,
                };
                self.core(from).peer_up(origin);
            }
        }
    }

    // The node that sequences the current epoch of the queue's shard.
    fn sequencer(&self, name: &str) -> Option<u64> {
        let view = self.view();
        let shard = shard_of(&queue(name), SHARDS);
        view.shard(shard)?
            .current()
            .map(|epoch| epoch.sequencer.node.0)
    }

    fn submit(&mut self, node: u64, name: &str, msg_id: Option<&str>) -> u64 {
        self.token += 1;
        let token = self.token;
        let publish = Publish {
            queue: queue(name),
            msg_id: msg_id.map(|id| Bytes::copy_from_slice(id.as_bytes())),
            headers: Bytes::new(),
            payload: Bytes::from(format!("payload-{token}")),
            expected_generation: None,
            min_dedup_ms: None,
        };
        self.sent(token, &publish);
        self.core(node).publish(token, publish);
        self.stored(node);
        token
    }

    // Tells the oracle of a publish a client sends, however it then
    // reaches a node.
    fn sent(&mut self, token: u64, publish: &Publish) {
        let shard = shard_of(&publish.queue, self.view().cluster.shard_count);
        self.log.borrow_mut().oracle.invoke(token, shard, publish);
    }

    // The outcomes `node` has for its clients, each shown to the oracle.
    fn acks(&mut self, node: u64) -> Vec<(u64, Result<PublishAck, PublishError>)> {
        self.sample_commits();
        let acks = self.core(node).take_acks();
        let now_ms = self.clock.0.0.get();
        let mut log = self.log.borrow_mut();
        for (token, result) in &acks {
            // Whether it could be called a duplicate was judged when its
            // sequencer did so. What it says is judged now: a publisher
            // is told when it hears of it.
            if let Ok(ack) = result
                && ack.duplicate
            {
                let judged = self.duplicates.contains(&ack.position.to_string());
                assert!(judged, "nobody saw {} called a duplicate", ack.position);
            }
            hold(log.oracle.told(*token, result, now_ms));
        }
        acks
    }

    // Shows the oracle every record a sequencer had the store of `node`
    // append since the last look. The sequencer's own store is among
    // them: a record can be there and nowhere else, and come back with a
    // copy after that node is gone.
    fn stored(&mut self, node: u64) {
        if !self.running(node) {
            return;
        }
        // What the sequencers said comes first: a record is judged by the
        // state its sequencer had, not by the one of this later look.
        self.observe();
        let appended = std::mem::take(&mut self.core(node).store_mut().appended);
        if appended.is_empty() {
            return;
        }
        let (view, now_ms) = (self.view(), self.clock.0.0.get());
        let mut log = self.log.borrow_mut();
        for (key, record) in &appended {
            hold(log.oracle.assigned(*key, record, &view, now_ms));
        }
    }

    // Shows the oracle what happened since the last look, in the order it
    // happened: every state the registry applied, every record a sequencer
    // sent to be stored with the state its node had applied then, and
    // every advance of a commit. The nodes and the registry write these
    // down as they happen, so nothing is read off a node afterwards, when
    // it may be gone or have moved on.
    fn observe(&mut self) {
        let seen = std::mem::take(
            &mut *self
                .trace
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        let ms = |at: MonoTime| at.saturating_since(MonoTime::ZERO).as_millis() as u64;
        let mut log = self.log.borrow_mut();
        for seen in seen {
            match seen {
                Traced::Applied { view, now } => {
                    // What the registry has as committed, some sequencer
                    // had committed before. Reads go by it.
                    for epoch in view.shards.iter().flat_map(|shard| &shard.epochs) {
                        let known = self.commits.get(&epoch.key).copied();
                        assert!(
                            epoch.committed_prefix <= known.unwrap_or(Offset::ZERO),
                            "oracle: the registry has {:?} of {:?} as committed, and its \
                             sequencer {known:?}",
                            epoch.committed_prefix,
                            epoch.key
                        );
                    }
                    hold(log.oracle.applied(&view, ms(now)));
                }
                Traced::Assigned {
                    key,
                    record,
                    view,
                    now,
                } => hold(log.oracle.assigned(key, &record, &view, ms(now))),
                Traced::Stored { member, through } => {
                    let held = self.held.entry((member.key, member.replica));
                    let held = held.or_insert(Offset::ZERO);
                    *held = through.max(*held);
                }
                Traced::Duplicate { by, ack, view, now } => {
                    self.duplicates.insert(ack.position.to_string());
                    hold(log.oracle.duplicate(by, &ack, &view, ms(now)));
                }
                Traced::Committed { key, through, now } => {
                    // A commit says that every member holds the record,
                    // and rests on the word of each.
                    let members = log
                        .registry
                        .view()
                        .epoch(key)
                        .expect("known")
                        .replicas
                        .clone();
                    for member in members {
                        let held = self.held.get(&(key, member)).copied();
                        assert!(
                            held.is_some_and(|held| held >= through),
                            "oracle: commit {through:?} of {key:?} without the word of {member}, \
                             which holds it through {held:?}"
                        );
                    }
                    self.commits.insert(key, through);
                    hold(log.oracle.committed(key, through, ms(now)));
                }
                Traced::Read {
                    request,
                    trim: (trim, trim_ms),
                    batch,
                    view,
                    sequences,
                    short,
                } => {
                    let shard = view
                        .shard(shard_of(&request.queue, SHARDS))
                        .expect("the node had the shard");
                    let committed = shard
                        .current
                        .and_then(|current| self.commits.get(&current))
                        .copied()
                        .unwrap_or(Offset::ZERO);
                    // The node that sequences the shard knows all that is
                    // committed, and has every epoch before its own once
                    // they are recovered. Its read ends at the tip, unless
                    // the batch was full. Any other node may know less.
                    let settled = shard
                        .epochs
                        .iter()
                        .take_while(|epoch| Some(epoch.key) != shard.current)
                        .all(|epoch| epoch.phase == Phase::Recovered);
                    self.short_reads += u64::from(short);
                    let complete = sequences
                        && !short
                        && settled
                        && (batch.items.len() as u64) < u64::from(request.max_items);
                    self.reads += 1;
                    self.whole_reads += u64::from(complete);
                    let trims = batch.items.iter().filter(
                        |item| matches!(item, ReadItem::Gap(gap) if gap.kind == GapKind::Trimmed),
                    );
                    let told = trims.count() as u64;
                    self.trims_told += told;
                    if let ReadStart::After(cursor) = request.start
                        && trim.is_some_and(|trim| cursor < trim)
                    {
                        self.behind += 1;
                    }
                    if let ReadStart::Time(_) = request.start
                        && shard.trim.is_some()
                    {
                        self.by_time[usize::from(told > 0)] += 1;
                    }
                    let began = Began {
                        start: request.start,
                        trim,
                        trim_ms,
                        room: request.max_items as usize,
                    };
                    if self.handed.last() != Some(&batch.next_after) {
                        self.handed.push(batch.next_after);
                    }
                    hold(log.oracle.read(
                        shard,
                        &request.queue,
                        began,
                        committed,
                        &batch,
                        complete,
                    ));
                    // Every node owes what the state it had applied
                    // releases, and the sequencer's its commit as well,
                    // also while an earlier epoch is being recovered.
                    if !short
                        && request.start == ReadStart::Oldest
                        && (batch.items.len() as u64) < u64::from(request.max_items)
                    {
                        let open = if sequences { committed } else { Offset::ZERO };
                        let owed = log.oracle.owed(shard, &request.queue, open);
                        let owed = owed.unwrap_or_else(|violation| panic!("oracle: {violation}"));
                        assert!(
                            batch.items.len() >= owed,
                            "oracle: a read gave {} of {owed} items its node knew of",
                            batch.items.len()
                        );
                    }
                }
            }
        }
    }

    // The same, and then what the stores were asked to append: every
    // such record must have been sent by a sequencer first.
    fn sample_commits(&mut self) {
        self.observe();
        for node in self.nodes() {
            self.stored(node);
        }
    }

    // Has the oracle judge what `node` served of a queue.
    fn judge(&mut self, name: &str, batch: &ReadBatch) {
        self.sample_commits();
        let view = self.view();
        let name = QueueName::new(name).expect("valid");
        let Some(shard) = view.shard(shard_of(&name, SHARDS)) else {
            return;
        };
        let committed = shard
            .current
            .and_then(|current| self.commits.get(&current))
            .copied()
            .unwrap_or(Offset::ZERO);
        let began = Began::under(shard, ReadStart::Oldest);
        // A node other than the sequencer may know less than is
        // released, so a read is not held to delivering all of it.
        let verdict = self
            .log
            .borrow()
            .oracle
            .read(shard, &name, began, committed, batch, false);
        hold(verdict);
    }

    fn acked(&mut self, node: u64, token: u64) -> Option<Acked> {
        self.acks(node)
            .into_iter()
            .find(|(acked, _)| *acked == token)
            .map(|(_, result)| {
                result.map(|ack| {
                    (
                        ack.position.epoch().get(),
                        ack.position.offset().get(),
                        ack.duplicate,
                    )
                })
            })
    }

    // A publish through `node`, to its end.
    fn publish(&mut self, node: u64, name: &str, msg_id: Option<&str>) -> Acked {
        let token = self.submit(node, name, msg_id);
        self.settle();
        self.acked(node, token).expect("an outcome")
    }

    // What `node` serves of a queue: each record's position with its
    // payload, and each gap.
    // The whole of a queue as `node` serves it: records, gaps and the
    // cursor to go on from.
    fn read_whole(&mut self, node: u64, name: &str) -> ReadBatch {
        self.core(node).read(
            1,
            ReadRequest {
                queue: QueueName::new(name).expect("valid"),
                start: ReadStart::Oldest,
                max_items: 100_000,
                max_bytes: 1 << 30,
                wait_ms: 0,
            },
        );
        self.settle();
        self.read_of(node, 1)
    }

    // What `node` has for the read `id`, judged as it was when it ended.
    // Other reads that ended are dropped with it: they were judged too.
    fn read_of(&mut self, node: u64, id: u64) -> ReadBatch {
        let ended = self.core(node).take_reads();
        self.observe();
        let mut own = ended.into_iter().filter(|(ended, _)| *ended == id);
        let (_, result) = own.next().expect("a batch");
        assert_eq!(own.next(), None, "one answer to read {id}");
        result.expect("readable")
    }

    fn read(&mut self, node: u64, name: &str) -> Vec<String> {
        self.core(node).read(
            1,
            ReadRequest {
                queue: QueueName::new(name).expect("valid"),
                start: ReadStart::Oldest,
                max_items: 1_000,
                max_bytes: 1 << 20,
                wait_ms: 0,
            },
        );
        self.settle();
        delivered(&self.read_of(node, 1))
    }

    // A graceful stop of one node, to the end, with the others answering.
    fn stop(&mut self, node: u64) {
        self.core(node).stop();
        self.settle();
        assert_eq!(self.core(node).status(), Status::Stopped);
        let member = &mut self.members[node as usize - 1];
        drop(member.core.take().expect("running").into_store());
        // Its connections end with it.
        let gone: Vec<(u64, u64, LinkClass)> = self
            .links
            .keys()
            .filter(|(from, to, _)| *from == node || *to == node)
            .copied()
            .collect();
        for (from, to, class) in gone {
            let link = self.links.remove(&(from, to, class)).expect("listed");
            let (at, dialed) = if from == node {
                (to, false)
            } else {
                (from, true)
            };
            let origin = Origin {
                peer: PeerId {
                    node: NodeId(node),
                    boot: None,
                },
                class,
                dialed,
                link,
            };
            self.core(at).peer_down(origin);
        }
        self.settle();
    }

    // The process of one node dies and its disk loses what was not synced.
    // Nobody is told: the others find out by what stops coming back.
    fn crash(&mut self, node: u64) {
        let member = &mut self.members[node as usize - 1];
        drop(member.core.take().expect("running").into_store());
        member.disk.crash();
        let gone: Vec<(u64, u64, LinkClass)> = self
            .links
            .keys()
            .filter(|(from, to, _)| *from == node || *to == node)
            .copied()
            .collect();
        for (from, to, class) in gone {
            let link = self.links.remove(&(from, to, class)).expect("listed");
            let (at, dialed) = if from == node {
                (to, false)
            } else {
                (from, true)
            };
            let origin = Origin {
                peer: PeerId {
                    node: NodeId(node),
                    boot: None,
                },
                class,
                dialed,
                link,
            };
            self.core(at).peer_down(origin);
        }
    }

    fn proposed(&self) -> Vec<&'static str> {
        self.log
            .borrow()
            .applied
            .iter()
            .filter(|(_, outcome)| outcome.is_ok())
            .map(|(command, _)| match command {
                Command::Boot { .. } => "Boot",
                Command::Down { .. } => "Down",
                Command::Fenced { .. } => "Fenced",
                Command::SealClean { .. } => "SealClean",
                Command::Decided { .. } => "Decided",
                Command::Recovered { .. } => "Recovered",
                Command::Reseat { .. } => "Reseat",
                _ => "other",
            })
            .filter(|name| *name != "other")
            .collect()
    }
}

#[test]
fn any_node_takes_a_publish_and_any_node_serves_the_read() {
    let mut cluster = Cluster::new();
    let sequencer = cluster.sequencer("orders").expect("an epoch at R = 3");
    // Through the node that sequences and through the two that hand the
    // publish to it: one order, three positions.
    let mut order = vec![sequencer];
    order.extend((1..=3).filter(|node| *node != sequencer));
    for (at, node) in order.iter().enumerate() {
        assert_eq!(
            cluster.publish(*node, "orders", None),
            Ok((1, at as u64 + 1, false)),
            "through node {node}"
        );
    }
    // Every node is a member and holds every record. A member that does
    // not sequence learns the commit from the sequencer, a moment later.
    cluster.pass(50);
    for node in 1..=3 {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1", "1:2", "1:3"],
            "from node {node}"
        );
    }
}

#[test]
fn a_publish_whose_link_drops_is_unknown_and_a_retry_settles_it() {
    let mut cluster = Cluster::new();
    let sequencer = cluster.sequencer("orders").expect("an epoch");
    let ingress = (1..=3).find(|node| *node != sequencer).expect("another");
    let token = cluster.submit(ingress, "orders", Some("m"));
    // The publish leaves for the sequencer, and the link drops before
    // anything comes back.
    for outbound in cluster.core(ingress).take_outbound() {
        cluster.carry(ingress, outbound);
    }
    cluster.cut(ingress, sequencer);
    // It was dispatched: nobody at the ingress can say what became of it.
    assert_eq!(
        cluster.acked(ingress, token),
        Some(Err(PublishError::UnknownOutcome))
    );
    cluster.heal(ingress, sequencer);
    cluster.settle();
    // It was in fact appended. The retry with the same message ID finds
    // it and appends nothing.
    assert_eq!(
        cluster.publish(ingress, "orders", Some("m")),
        Ok((1, 1, true))
    );
    cluster.pass(50);
    assert_eq!(cluster.read(ingress, "orders"), ["1:1"]);
}

#[test]
fn a_publish_that_cannot_leave_is_refused_and_may_be_retried() {
    let mut cluster = Cluster::new();
    let sequencer = cluster.sequencer("orders").expect("an epoch");
    let ingress = (1..=3).find(|node| *node != sequencer).expect("another");
    cluster.cut(ingress, sequencer);
    // Nothing was dispatched, so nothing can have been appended.
    assert_eq!(
        cluster.publish(ingress, "orders", Some("m")),
        Err(PublishError::ShardUnavailable)
    );
    cluster.heal(ingress, sequencer);
    assert_eq!(
        cluster.publish(ingress, "orders", Some("m")),
        Ok((1, 1, false))
    );
}

#[test]
fn a_node_stops_cleanly_and_the_shard_goes_on_when_it_is_back() {
    let mut cluster = Cluster::new();
    let sequencer = cluster.sequencer("orders").expect("an epoch");
    let other = (1..=3).find(|node| *node != sequencer).expect("another");
    cluster
        .publish(other, "orders", None)
        .expect("acknowledged");
    cluster
        .publish(other, "orders", None)
        .expect("acknowledged");
    // The sequencer leaves in order. Its epoch is sealed by all three
    // members and ends clean, with nothing to repair.
    cluster.stop(sequencer);
    let proposed = cluster.proposed();
    assert!(proposed.contains(&"SealClean"), "{proposed:?}");
    assert!(!proposed.contains(&"Decided"), "{proposed:?}");
    // With two nodes there is no third member for a new epoch.
    assert_eq!(cluster.sequencer("orders"), None);
    assert_eq!(
        cluster.publish(other, "orders", None),
        Err(PublishError::ShardUnavailable)
    );
    // What was acknowledged is read from the nodes that stayed.
    assert_eq!(cluster.read(other, "orders"), ["1:1", "1:2"]);
    // The node returns, the shard gets its next epoch, and all three
    // serve the whole queue.
    cluster.start(sequencer);
    cluster.pass(1_000);
    assert_eq!(cluster.publish(other, "orders", None), Ok((2, 1, false)));
    cluster.pass(50);
    for node in 1..=3 {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1", "1:2", "2:1"],
            "from node {node}"
        );
    }
}

// Lets time go by until the end of the epoch 1 of `name` is fixed, at the
// second record.
fn until_the_second_is_the_end(cluster: &mut Cluster, name: &str) {
    let shard = shard_of(&queue(name), SHARDS);
    let end_of = |cluster: &Cluster| {
        let view = cluster.view();
        let epoch = view.shard(shard)?.unresolved().next()?;
        Some(epoch.decision.as_ref()?.end.get())
    };
    cluster.pass_until(50, 1_000, "an end", |cluster| end_of(cluster).is_some());
    assert_eq!(end_of(cluster), Some(2));
}

#[test]
fn a_node_that_stops_does_not_wait_for_a_copy_that_it_no_longer_takes() {
    let mut cluster = Cluster::new();
    let (sequencer, other, late) = others(&cluster, "orders");
    cluster
        .publish(sequencer, "orders", None)
        .expect("acknowledged");
    // The second record does not reach it before it stops, and its word on
    // the end comes too late.
    cluster.cut(sequencer, late);
    cluster.cut(other, late);
    cluster.submit(sequencer, "orders", None);
    cluster.settle();
    cluster.core(late).store_mut().hold = true;
    cluster.core(late).stop();
    cluster.heal(sequencer, late);
    cluster.heal(other, late);
    until_the_second_is_the_end(&mut cluster, "orders");
    cluster.core(late).store_mut().hold = false;
    // It says what it has. Then there is nothing left that it could do.
    cluster.pass(1_500);
    assert_eq!(cluster.core(late).status(), Status::Stopped);
    // Once it is back it gets the record, and all three serve it.
    cluster.stop(late);
    cluster.start(late);
    cluster.pass(1_500);
    for node in 1..=3 {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1", "1:2"],
            "from node {node}"
        );
    }
}

#[test]
fn a_node_that_stops_waits_for_those_that_copy_from_it() {
    let mut cluster = Cluster::new();
    let (sequencer, other, third) = others(&cluster, "orders");
    cluster
        .publish(sequencer, "orders", None)
        .expect("acknowledged");
    // Only the sequencer has the second record, and its word is the first
    // that counts for the end.
    for (a, b) in [(sequencer, other), (sequencer, third), (other, third)] {
        cluster.cut(a, b);
    }
    cluster.submit(sequencer, "orders", None);
    cluster.settle();
    cluster.core(sequencer).stop();
    until_the_second_is_the_end(&mut cluster, "orders");
    assert_eq!(cluster.core(sequencer).status(), Status::Stopping);
    for (a, b) in [(sequencer, other), (sequencer, third), (other, third)] {
        cluster.heal(a, b);
    }
    cluster.pass(3_000);
    assert_eq!(cluster.core(sequencer).status(), Status::Stopped);
    cluster.stop(sequencer);
    for node in [other, third] {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1", "1:2"],
            "from node {node}"
        );
    }
}

// The link `at` has to `other`, as `at` sees it.
fn link_of(cluster: &Cluster, at: u64, other: u64, class: LinkClass, dialed: bool) -> Origin {
    let key = if dialed {
        (at, other, class)
    } else {
        (other, at, class)
    };
    Origin {
        peer: cluster.peer_id(other),
        class,
        dialed,
        link: *cluster.links.get(&key).expect("a link"),
    }
}

fn others(cluster: &Cluster, name: &str) -> (u64, u64, u64) {
    let sequencer = cluster.sequencer(name).expect("an epoch");
    let mut rest = (1..=3).filter(|node| *node != sequencer);
    (
        sequencer,
        rest.next().expect("a second node"),
        rest.next().expect("a third node"),
    )
}

// The lines of the number `name` that `node` shows and that are not zero, by
// their label.
fn counted(cluster: &mut Cluster, node: u64, name: &str) -> Vec<(String, u64)> {
    let text = cluster.core(node).metrics().into_text();
    let lines = text.lines().filter_map(|line| line.strip_prefix(name));
    lines
        .filter_map(|line| {
            let (label, value) = line.split_once("=\"")?.1.split_once("\"} ")?;
            Some((label.to_owned(), value.parse().ok()?))
        })
        .filter(|(_, value)| *value > 0)
        .collect()
}

// Hands on all that `node` has to send, and nothing more.
fn carry_all(cluster: &mut Cluster, node: u64) {
    for outbound in cluster.core(node).take_outbound() {
        cluster.carry(node, outbound);
    }
}

#[test]
fn a_publish_for_another_node_is_counted_by_what_came_of_it() {
    let mut cluster = Cluster::new();
    let (sequencer, ingress, _) = others(&cluster, "orders");
    let mut expected = Vec::new();
    let mut one_more = |cluster: &mut Cluster, how: &str| {
        expected.push((how.to_owned(), 1));
        let name = "autobus_node_forwarded_publishes_total";
        let mut found = counted(cluster, ingress, name);
        found.sort();
        expected.sort();
        assert_eq!(found, expected, "after {how}");
    };
    for how in ["stored", "duplicate"] {
        let acked = cluster.publish(ingress, "orders", Some("m"));
        acked.expect("acknowledged");
        one_more(&mut cluster, how);
    }

    // It is for a generation that never was.
    let of = |payload: &'static [u8], expected_generation| Publish {
        queue: queue("orders"),
        msg_id: None,
        headers: Bytes::new(),
        payload: Bytes::from_static(payload),
        expected_generation,
        min_dedup_ms: None,
    };
    let other = of(b"other", Some(GenerationId([9; 16])));
    cluster.sent(1_001, &other);
    cluster.core(ingress).publish_within(1_001, other, 50);
    cluster.settle();
    one_more(&mut cluster, "refused");

    // Its time is up before it leaves.
    let late = of(b"late", None);
    cluster.sent(1_002, &late);
    cluster.core(ingress).publish_within(1_002, late, 50);
    cluster.clock.0.0.set(cluster.clock.0.0.get() + 60);
    carry_all(&mut cluster, ingress);
    one_more(&mut cluster, "late");

    // The link goes with it.
    cluster.submit(ingress, "orders", None);
    carry_all(&mut cluster, ingress);
    cluster.cut(ingress, sequencer);
    one_more(&mut cluster, "link_lost");
    cluster.heal(ingress, sequencer);
    cluster.settle();

    // It leaves and nobody says anything. What is said later changes nothing.
    cluster.submit(ingress, "orders", None);
    carry_all(&mut cluster, ingress);
    cluster.clock.0.0.set(cluster.clock.0.0.get() + 5_001);
    cluster.core(ingress).poll();
    one_more(&mut cluster, "no_answer");
    cluster.settle();

    // Nobody takes it for as long.
    cluster.submit(ingress, "orders", None);
    cluster.clock.0.0.set(cluster.clock.0.0.get() + 5_001);
    cluster.core(ingress).poll();
    one_more(&mut cluster, "not_sent");
    cluster.settle();

    cluster.submit(ingress, "orders", None);
    cluster.core(ingress).store_mut().inject = Some(StoreEvent::Halted);
    cluster.core(ingress).poll();
    one_more(&mut cluster, "given_up");
}

#[test]
fn a_publish_that_no_sequencer_had_is_counted_by_the_reason() {
    let mut cluster = Cluster::new();
    let (sequencer, ingress, third) = others(&cluster, "orders");
    cluster
        .publish(third, "orders", None)
        .expect("acknowledged");
    let refused = |cluster: &mut Cluster, node| {
        counted(cluster, node, "autobus_node_refused_publishes_total")
    };
    let forward = |budget_ms| {
        PeerMessage::Forward(Forward {
            id: 901,
            publish: Publish {
                queue: queue("orders"),
                msg_id: None,
                headers: Bytes::new(),
                payload: Bytes::from_static(b"one"),
                expected_generation: None,
                min_dedup_ms: None,
            },
            budget_ms,
        })
    };
    let to_sequencer = link_of(&cluster, sequencer, third, LinkClass::Data, false);
    cluster.core(sequencer).peer(to_sequencer, forward(0));
    assert_eq!(refused(&mut cluster, sequencer), [("late".to_owned(), 1)]);
    // This one sequences nothing of it, whatever the other believes.
    cluster.core(third).peer(to_sequencer, forward(50));
    let elsewhere = ("no_sequencer".to_owned(), 1);
    assert_eq!(refused(&mut cluster, third), [elsewhere]);

    // Nothing leaves, and there is room for so many.
    for _ in 0..4_098 {
        cluster.submit(ingress, "orders", None);
    }
    assert_eq!(refused(&mut cluster, ingress), [("full".to_owned(), 2)]);
    cluster.clock.0.0.set(cluster.clock.0.0.get() + 60_000);
    cluster.submit(ingress, "orders", None);
    cluster.core(ingress).stop();
    cluster.submit(ingress, "orders", None);
    let mut found = refused(&mut cluster, ingress);
    found.sort();
    let one = |why: &str| (why.to_owned(), 1);
    let full = ("full".to_owned(), 2);
    assert_eq!(found, [full, one("no_contact"), one("not_running")]);
}

#[test]
fn a_node_that_is_shut_out_says_so() {
    let mut cluster = Cluster::new();
    let (admin, blocked) = (1, 3);
    let reasons = |cluster: &mut Cluster| counted(cluster, blocked, "autobus_node_not_ready");
    assert_eq!(reasons(&mut cluster), []);
    let block = Command::Block {
        by: ADMIN,
        node: NodeId(blocked),
        expect: cluster.view().nodes[&NodeId(blocked)].changed,
        force: true,
    };
    {
        let mut log = cluster.log.borrow_mut();
        log.registry
            .propose(NodeId(admin), vec![block])
            .expect("a process that may propose");
        log.serve(NodeId(admin));
    }
    cluster.core(blocked).poll();
    let state = cluster.view().nodes[&NodeId(blocked)].state;
    let outcome = cluster.log.borrow().applied.last().cloned();
    let expected = autobus_core::registry::NodeState::Blocked;
    assert_eq!(state, expected, "{outcome:?}");
    assert_eq!(reasons(&mut cluster), [("blocked".to_owned(), 1)]);
    assert!(!cluster.core(blocked).is_ready());
}

#[test]
fn a_sequencer_that_gives_up_on_a_replica_is_counted() {
    let mut cluster = Cluster::new();
    let (sequencer, member, _) = others(&cluster, "orders");
    let name = "autobus_shard_reseats_total";
    cluster.core(member).store_mut().hold = true;
    cluster.submit(sequencer, "orders", None);
    cluster.settle();
    assert_eq!(counted(&mut cluster, sequencer, name), []);
    cluster.pass(10_000);
    let found = counted(&mut cluster, sequencer, name);
    assert_eq!(found, [("replicas".to_owned(), 1)]);
}

#[test]
fn only_the_connection_a_publish_left_on_settles_it() {
    let mut cluster = Cluster::new();
    let (sequencer, ingress, third) = others(&cluster, "orders");
    // Links exist from an earlier publish.
    cluster
        .publish(ingress, "orders", None)
        .expect("acknowledged");
    cluster
        .publish(third, "orders", None)
        .expect("acknowledged");
    let token = cluster.submit(ingress, "orders", None);
    let mut id = 0;
    for outbound in cluster.core(ingress).take_outbound() {
        if let Outbound::To {
            message: PeerMessage::Forward(forward),
            ..
        } = &outbound
        {
            id = forward.id;
        }
        cluster.carry(ingress, outbound);
    }
    assert_ne!(id, 0, "the publish was handed on");
    let forged = PeerMessage::Forwarded(Forwarded {
        id,
        result: Err(PublishError::IdNotReady),
    });
    // Another node names the publish, on a link the ingress has to it.
    let stranger = Origin {
        peer: cluster.peer_id(third),
        class: LinkClass::Data,
        dialed: true,
        link: 5_000,
    };
    cluster.core(ingress).peer(stranger, forged.clone());
    // The sequencer's node names it on another connection than the one it
    // left on, and on that one in the wrong direction.
    let right = link_of(&cluster, ingress, sequencer, LinkClass::Data, true);
    for origin in [
        Origin {
            link: right.link + 1_000,
            ..right
        },
        Origin {
            dialed: false,
            ..right
        },
        Origin {
            class: LinkClass::Control,
            ..right
        },
    ] {
        cluster.core(ingress).peer(origin, forged.clone());
    }
    assert_eq!(cluster.acked(ingress, token), None);
    cluster.settle();
    assert_eq!(cluster.acked(ingress, token), Some(Ok((1, 3, false))));
}

#[test]
fn the_late_end_of_an_old_connection_does_not_touch_a_new_one() {
    let mut cluster = Cluster::new();
    let (sequencer, ingress, _) = others(&cluster, "orders");
    cluster
        .publish(ingress, "orders", None)
        .expect("acknowledged");
    let old = link_of(&cluster, ingress, sequencer, LinkClass::Data, true);
    cluster.cut(ingress, sequencer);
    cluster.heal(ingress, sequencer);
    let token = cluster.submit(ingress, "orders", None);
    for outbound in cluster.core(ingress).take_outbound() {
        cluster.carry(ingress, outbound);
    }
    // The publish left on a new connection. The end of the old one is
    // reported once more, late.
    cluster.core(ingress).peer_down(old);
    assert_eq!(cluster.acked(ingress, token), None);
    cluster.settle();
    assert_eq!(cluster.acked(ingress, token), Some(Ok((1, 2, false))));
}

#[test]
fn a_publish_that_waited_out_its_time_unsent_never_leaves() {
    let mut cluster = Cluster::new();
    let (_, ingress, _) = others(&cluster, "orders");
    let token = cluster.submit(ingress, "orders", Some("m"));
    // Nobody takes what the node has to send, for longer than it waits
    // for an outcome.
    cluster.clock.0.0.set(cluster.clock.0.0.get() + 5_001);
    cluster.core(ingress).poll();
    // The publish never left, so its client may simply retry.
    assert_eq!(
        cluster.acked(ingress, token),
        Some(Err(PublishError::ShardUnavailable))
    );
    // And it does not leave now, behind the back of the client that was
    // just told so.
    let late = cluster.core(ingress).take_outbound();
    assert!(
        !late.iter().any(|outbound| matches!(
            outbound,
            Outbound::To {
                message: PeerMessage::Forward(_),
                ..
            }
        )),
        "{late:?}"
    );
    cluster.settle();
    assert_eq!(
        cluster.publish(ingress, "orders", Some("m")),
        Ok((1, 1, false))
    );
}

#[test]
fn a_commit_lost_with_its_link_is_sent_again_when_the_link_is_back() {
    let mut cluster = Cluster::new();
    let (sequencer, member, _) = others(&cluster, "orders");
    cluster
        .publish(sequencer, "orders", None)
        .expect("acknowledged");
    // The member holds the record. The link drops before the sequencer
    // says that it committed, and that word is lost with it.
    cluster.cut(sequencer, member);
    cluster.pass(30);
    assert!(cluster.read(member, "orders").is_empty());
    // Nothing else is published. The link returns, and the member learns
    // the commit all the same.
    cluster.heal(sequencer, member);
    cluster.settle();
    assert_eq!(cluster.read(member, "orders"), ["1:1"]);
}

#[test]
fn a_commit_that_a_full_queue_refused_is_sent_again() {
    let mut cluster = Cluster::new();
    let (sequencer, member, _) = others(&cluster, "orders");
    cluster
        .publish(sequencer, "orders", None)
        .expect("acknowledged");
    // The sequencer says what committed a moment after, and the queue of
    // its link to this member is full just then. The link stays up, so
    // nothing ever reports it as back.
    cluster.full.insert((sequencer, member, LinkClass::Data));
    cluster.pass(25);
    assert!(cluster.read(member, "orders").is_empty());
    // The queue drains. Nothing else is published, and the member learns
    // the commit all the same.
    cluster.full.clear();
    cluster.pass(75);
    assert_eq!(cluster.read(member, "orders"), ["1:1"]);
}

#[test]
fn a_publish_is_charged_the_time_it_waits_to_leave_for_the_sequencer() {
    let mut cluster = Cluster::new();
    let (sequencer, ingress, _) = others(&cluster, "orders");
    let handed = |cluster: &mut Cluster, token: u64| {
        let publish = Publish {
            queue: queue("orders"),
            msg_id: None,
            headers: Bytes::new(),
            payload: Bytes::from(format!("waits-{token}")),
            expected_generation: None,
            min_dedup_ms: None,
        };
        cluster.sent(token, &publish);
        cluster.core(ingress).publish_within(token, publish, 50);
    };
    let left = |outbound: &[Outbound]| {
        outbound.iter().find_map(|outbound| match outbound {
            Outbound::To {
                to,
                message: PeerMessage::Forward(forward),
                ..
            } => Some((to.0, forward.budget_ms)),
            _ => None,
        })
    };
    // It had 50 ms and waited 10 before it left: the sequencer is told
    // 40.
    handed(&mut cluster, 71);
    cluster.clock.0.0.set(cluster.clock.0.0.get() + 10);
    let said = cluster.core(ingress).take_outbound();
    assert_eq!(left(&said), Some((sequencer, 40)));
    // One that waited longer than it had never leaves, and its
    // publisher is told at once that nothing came of it.
    handed(&mut cluster, 72);
    cluster.clock.0.0.set(cluster.clock.0.0.get() + 60);
    let said = cluster.core(ingress).take_outbound();
    assert_eq!(left(&said), None);
    let acks = cluster.acks(ingress);
    assert!(
        acks.contains(&(72, Err(PublishError::CapacityExhausted))),
        "{acks:?}"
    );
}

#[test]
fn a_publish_that_used_up_its_time_in_this_nodes_queue_is_refused() {
    let mut cluster = Cluster::new();
    let (sequencer, ingress, _) = others(&cluster, "orders");
    cluster
        .publish(ingress, "orders", None)
        .expect("acknowledged");
    let origin = link_of(&cluster, sequencer, ingress, LinkClass::Data, false);
    let handed = |id, budget_ms| {
        PeerMessage::Forward(Forward {
            id,
            publish: Publish {
                queue: queue("orders"),
                msg_id: None,
                headers: Bytes::new(),
                payload: Bytes::from_static(b"late"),
                expected_generation: None,
                min_dedup_ms: None,
            },
            budget_ms,
        })
    };
    let outcome = |outbound: &[Outbound], wanted: u64| {
        outbound.iter().find_map(|outbound| match outbound {
            Outbound::Reply {
                message: PeerMessage::Forwarded(Forwarded { id, result }),
                ..
            } if *id == wanted => Some(*result),
            _ => None,
        })
    };
    // It had 50 ms left when it arrived and sat in this node's queue for
    // 60. No position is assigned and nothing is stored.
    cluster.core(sequencer).peer_after(
        origin,
        handed(901, 50),
        std::time::Duration::from_millis(60),
    );
    let said = cluster.core(sequencer).take_outbound();
    assert_eq!(
        outcome(&said, 901),
        Some(Err(PublishError::CapacityExhausted))
    );
    assert!(
        !said.iter().any(|outbound| matches!(
            outbound,
            Outbound::To {
                message: PeerMessage::Request(Request::Store(_)),
                ..
            }
        )),
        "{said:?}"
    );
    // A wait is charged in whole milliseconds, rounded up: nine tenths
    // of one use up a publish that had one left.
    cluster.core(sequencer).peer_after(
        origin,
        handed(903, 1),
        std::time::Duration::from_micros(900),
    );
    let said = cluster.core(sequencer).take_outbound();
    assert_eq!(
        outcome(&said, 903),
        Some(Err(PublishError::CapacityExhausted))
    );
    // One that waited less than it had left is sequenced.
    cluster.core(sequencer).peer_after(
        origin,
        handed(902, 50),
        std::time::Duration::from_millis(10),
    );
    let said = cluster.core(sequencer).take_outbound();
    assert!(said.iter().any(|outbound| matches!(
        outbound,
        Outbound::To {
            message: PeerMessage::Request(Request::Store(_)),
            ..
        }
    )));
}

// A node that was behind sees an epoch of its own for the first time when that
// is superseded already. Its sequencer never began there, and the recovery of
// the epoch waits for word of it.
#[test]
fn a_node_answers_for_an_epoch_of_its_own_that_it_never_ran() {
    let mut cluster = Cluster::new();
    let (sequencer, member, _) = others(&cluster, "orders");
    cluster
        .publish(sequencer, "orders", None)
        .expect("acknowledged");
    let view = cluster.view();
    let shard = shard_of(&queue("orders"), SHARDS);
    let epoch = view.shard(shard).and_then(|shard| shard.current());
    let epoch = epoch.expect("an epoch").clone();
    let boot = epoch.replica(NodeId(member)).expect("a member");
    let key = epoch.key;
    cluster.core(member).edit_view(|view| {
        let shard = Arc::make_mut(&mut view.shards[shard.0 as usize]);
        let epoch = Arc::make_mut(&mut shard.epochs[0]);
        epoch.sequencer = boot;
        epoch.superseded = Some(view.applied);
    });
    let origin = Origin {
        class: LinkClass::Control,
        link: 9_000,
        ..link_of(&cluster, member, sequencer, LinkClass::Data, false)
    };
    let _ = cluster.core(member).take_outbound();
    let mut answer = |sequencer, required_slot| {
        let stop = Stop {
            key,
            sequencer,
            required_slot,
        };
        let core = cluster.core(member);
        core.peer(origin, PeerMessage::Request(Request::Stop(stop)));
        let said = core.take_outbound().into_iter();
        let replies = said.filter_map(|outbound| match outbound {
            Outbound::Reply {
                message: PeerMessage::Reply(reply),
                ..
            } => Some(reply),
            _ => None,
        });
        replies.collect::<Vec<_>>()
    };
    let stopped = Reply::Stopped {
        key,
        sequencer: boot,
        committed: Offset::ZERO,
    };
    assert_eq!(answer(boot, view.applied), [stopped]);
    let behind = Reply::StopBehind {
        key,
        sequencer: boot,
        applied: view.applied,
    };
    assert_eq!(answer(boot, Slot(view.applied.0 + 1)), [behind]);
    // It says nothing for another node.
    let other = epoch.replica(NodeId(sequencer)).expect("a member");
    assert_eq!(answer(other, view.applied), []);
}

#[test]
fn a_node_that_halts_says_nothing_more_to_the_others() {
    let mut cluster = Cluster::new();
    let (sequencer, member, _) = others(&cluster, "orders");
    cluster
        .publish(sequencer, "orders", None)
        .expect("acknowledged");
    let token = cluster.submit(sequencer, "orders", None);
    for outbound in cluster.core(sequencer).take_outbound() {
        cluster.carry(sequencer, outbound);
    }
    // The member took the record into memory and its answer waits to be
    // sent. Then its store halts: what it held is gone.
    cluster.core(member).store_mut().inject = Some(StoreEvent::Halted);
    cluster.core(member).poll();
    assert_eq!(
        cluster.core(member).status(),
        Status::Halted(HaltReason::Storage)
    );
    assert_eq!(cluster.core(member).take_outbound(), []);
    // Nor does it take anything further: a publish handed to it now gets
    // no answer at all, not even a refusal it would have to make up.
    let origin = link_of(&cluster, member, sequencer, LinkClass::Data, false);
    let late = PeerMessage::Forward(Forward {
        id: 77,
        publish: Publish {
            queue: queue("orders"),
            msg_id: None,
            headers: Bytes::new(),
            payload: Bytes::from_static(b"late"),
            expected_generation: None,
            min_dedup_ms: None,
        },
        budget_ms: 100,
    });
    cluster.core(member).peer(origin, late);
    assert_eq!(cluster.core(member).take_outbound(), []);
    // The record was never held by all three, and is not acknowledged.
    cluster.members[member as usize - 1].core = None;
    cluster.settle();
    assert_eq!(cluster.acked(sequencer, token), None);
}

#[test]
fn a_read_waiting_on_a_member_wakes_when_the_commit_arrives() {
    let mut cluster = Cluster::new();
    let (sequencer, member, _) = others(&cluster, "orders");
    cluster.core(member).read(
        7,
        ReadRequest {
            queue: queue("orders"),
            start: ReadStart::Oldest,
            max_items: 10,
            max_bytes: 1 << 20,
            wait_ms: 10_000,
        },
    );
    cluster.settle();
    cluster
        .publish(sequencer, "orders", None)
        .expect("acknowledged");
    // The member holds the record and does not know it committed.
    assert!(cluster.core(member).take_reads().is_empty());
    // The sequencer says so a moment later, with no other publish, tick
    // or registry change to carry the news.
    cluster.pass(30);
    assert_eq!(delivered(&cluster.read_of(member, 7)), ["1:1"]);
}

#[test]
fn a_peer_naming_far_slots_costs_one_barrier_at_a_time() {
    let mut cluster = Cluster::new();
    let (sequencer, member, third) = others(&cluster, "orders");
    cluster
        .publish(sequencer, "orders", None)
        .expect("acknowledged");
    let view = cluster.view();
    let epoch = view
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current())
        .expect("an epoch")
        .clone();
    let me = epoch.replica(NodeId(member)).expect("a member");
    let seal = PeerMessage::Request(Request::Seal(Seal {
        member: Member {
            key: epoch.key,
            sequencer: epoch.sequencer,
            replica: me,
        },
        // No registry is anywhere near this slot.
        required_slot: Slot(1 << 40),
    }));
    let origin = Origin {
        class: LinkClass::Control,
        link: 9_000,
        ..link_of(&cluster, member, sequencer, LinkClass::Data, false)
    };
    // Every running node also asks for a barrier each second, to prove
    // it is in contact. The third node does that and nothing else, at the
    // same moments as the member: what the member asks beyond it is what
    // the far slot cost.
    let asked = |cluster: &Cluster, node: u64| {
        let process = [node as u8 * 16 + 1; 16];
        cluster
            .log
            .borrow()
            .barriers_by
            .get(&process)
            .copied()
            .unwrap_or(0)
    };
    let extra = |cluster: &Cluster| asked(cluster, member) as i64 - asked(cluster, third) as i64;
    let before = extra(&cluster);
    for _ in 0..5 {
        cluster.core(member).peer(origin, seal.clone());
    }
    // The first makes the node ask the registry. That proves the slot is
    // not decided yet, and for a while the others only repeat it.
    assert_eq!(extra(&cluster) - before, 1);
    cluster.pass(100);
    assert_eq!(extra(&cluster) - before, 2);
    // Nobody names the slot any more, and the node stops asking.
    cluster.pass(1_000);
    assert_eq!(extra(&cluster) - before, 2);
}

#[test]
fn evidence_counts_only_from_the_node_it_is_about() {
    use crate::core::speaks_for;
    use autobus_core::id::{Epoch, EpochKey, Offset, ShardId};
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{FenceReceipt, RepairReceipt, SealAnswer};
    use autobus_core::wire::{RangeCall, RangeDone, RangeError, RangeReply, Reply, StoreAnswer};

    let boot = |node: u64, slot: u64| Incarnation {
        generation: GENERATION,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };
    // A member, a later boot of its node, and another node.
    let (first, later, stranger) = (boot(2, 6), boot(2, 40), boot(3, 7));
    let key = EpochKey {
        generation: GENERATION,
        shard: ShardId(0),
        epoch: Epoch::new(1).expect("an epoch"),
    };
    let member = |replica| Member {
        key,
        sequencer: boot(1, 5),
        replica,
    };
    let fence = |member, answered_by| FenceReceipt {
        key,
        member,
        answered_by,
        applied: Slot(41),
    };
    let sealed = |member, answered_by| {
        Reply::Sealed(SealAnswer {
            fence: fence(member, answered_by),
            tail: None,
        })
    };
    let range = |to, result| {
        Reply::Range(Box::new(RangeReply {
            call: RangeCall {
                id: 1,
                to,
                key,
                required_slot: Slot(44),
                decision: None,
                range: OffsetRange::new(
                    Offset::new(1).expect("an offset"),
                    Offset::new(2).expect("an offset"),
                )
                .expect("a range"),
                timeout_ms: 1_000,
            },
            result,
        }))
    };
    let held = || {
        Ok(RangeDone::Verified(RepairReceipt {
            key,
            decided_at: Slot(44),
            holder: first,
            ranges: Vec::new(),
        }))
    };
    let cases: Vec<(&str, Incarnation, Reply, bool)> = vec![
        // The boot that holds the store now answers in its own name, and
        // not in that of the one that made the fence.
        (
            "an earlier receipt",
            later,
            Reply::Fenced(fence(first, first)),
            false,
        ),
        (
            "its own receipt",
            later,
            Reply::Fenced(fence(first, later)),
            true,
        ),
        ("a seal the same way", later, sealed(first, later), true),
        ("an earlier seal", later, sealed(first, first), false),
        (
            "a receipt from the future",
            first,
            Reply::Fenced(fence(first, later)),
            false,
        ),
        (
            "a member assigned after the receipt",
            later,
            Reply::Fenced(fence(later, first)),
            false,
        ),
        (
            "another node's member",
            stranger,
            Reply::Fenced(fence(first, stranger)),
            false,
        ),
        ("another node's seal", stranger, sealed(first, first), false),
        (
            "behind, from a later boot",
            later,
            Reply::SealBehind {
                member: member(first),
                applied: Slot(3),
            },
            true,
        ),
        (
            "behind, from an earlier boot than the member",
            first,
            Reply::SealBehind {
                member: member(later),
                applied: Slot(3),
            },
            false,
        ),
        (
            "an exit attested by a later boot",
            later,
            Reply::Exited {
                key,
                sequencer: first,
                attested_by: later,
            },
            true,
        ),
        (
            "an exit attested by the same boot",
            later,
            Reply::Exited {
                key,
                sequencer: later,
                attested_by: later,
            },
            false,
        ),
        (
            "an exit attested by another node",
            stranger,
            Reply::Exited {
                key,
                sequencer: first,
                attested_by: stranger,
            },
            false,
        ),
        (
            "a store answered by a later boot",
            later,
            Reply::Store {
                member: member(first),
                responder: first,
                answer: StoreAnswer::Stored {
                    tail: Offset::new(1).expect("an offset"),
                },
            },
            false,
        ),
        (
            "a stretch held by the boot asked",
            first,
            range(first, held()),
            true,
        ),
        (
            "a stretch held, said by another boot",
            later,
            range(first, held()),
            false,
        ),
        (
            "nothing done, said by a later boot",
            later,
            range(first, Err(RangeError::Stale)),
            true,
        ),
        (
            "nothing done, said by another node",
            stranger,
            range(first, Err(RangeError::Stale)),
            false,
        ),
    ];
    for (what, sender, reply, expected) in cases {
        assert_eq!(speaks_for(sender, &reply), expected, "{what}");
    }
}

#[test]
fn a_boot_speaks_for_its_store_across_generations() {
    use crate::core::speaks_for;
    use autobus_core::id::{Epoch, EpochKey, ShardId};
    use autobus_core::registry::{FenceReceipt, SealAnswer};
    use autobus_core::wire::{Reply, Stop};
    let boot = |generation, slot| Incarnation {
        generation,
        node: NodeId(2),
        boot_slot: Slot(slot),
    };
    let before = autobus_core::id::GenerationId([9; 16]);
    let (member, now) = (boot(before, 6), boot(GENERATION, 40));
    let key = EpochKey {
        generation: before,
        shard: ShardId(0),
        epoch: Epoch::new(1).expect("an epoch"),
    };
    let fence = FenceReceipt {
        key,
        member,
        answered_by: now,
        applied: Slot(41),
    };
    let stop = Stop {
        key,
        sequencer: member,
        required_slot: Slot(41),
    };
    let exited = autobus_shard::coordinator::exited(now, &stop).expect("it attests");
    let mut dropped = Vec::new();
    for (what, reply) in [
        ("Exited", exited),
        ("Fenced", Reply::Fenced(fence)),
        ("Sealed", Reply::Sealed(SealAnswer { fence, tail: None })),
    ] {
        if !speaks_for(now, &reply) {
            dropped.push(what);
        }
    }
    assert!(dropped.is_empty(), "dropped on arrival: {dropped:?}");
}

#[test]
fn a_member_that_lost_its_tail_copies_it_back_and_the_epoch_recovers() {
    let mut cluster = Cluster::new();
    let (sequencer, member, third) = others(&cluster, "orders");
    for _ in 0..3 {
        cluster
            .publish(sequencer, "orders", None)
            .expect("acknowledged");
    }
    // Acknowledged from memory on all three. One member dies before any
    // of it reaches its disk.
    cluster.crash(member);
    let carried_before = cluster.carried.len();
    // The sequencer notices when a store gets no answer, and asks for a
    // new epoch.
    let token = cluster.submit(sequencer, "orders", None);
    cluster.pass(3_001);
    assert!(
        cluster.proposed().contains(&"Reseat"),
        "{:?}",
        cluster.proposed()
    );
    let _ = cluster.acked(sequencer, token);
    // The dead member has not answered its seal, so the old epoch has no
    // end yet.
    cluster.pass(1_000);
    assert!(!cluster.proposed().contains(&"Recovered"));
    // It comes back with a shorter tail than was acknowledged. The end is
    // fixed from what all three report, the two that hold everything
    // verify it, and the one that returned copies what it lacks.
    cluster.start(member);
    for _ in 0..20 {
        cluster.pass(500);
    }
    let proposed = cluster.proposed();
    assert!(proposed.contains(&"Decided"), "{proposed:?}");
    assert!(proposed.contains(&"Recovered"), "{proposed:?}");
    // The copy went the way it is meant to: the member was told to make
    // itself a holder, and pulled the stretch from one.
    let after_crash = &cluster.carried[carried_before..];
    assert!(after_crash.contains(&"Repair"), "{after_crash:?}");
    assert!(after_crash.contains(&"Fetch"), "{after_crash:?}");
    // Nothing that was acknowledged is missing, on any node, the one that
    // lost it included.
    for node in [sequencer, member, third] {
        let read = cluster.read(node, "orders");
        assert!(
            read.starts_with(&["1:1".to_owned(), "1:2".to_owned(), "1:3".to_owned()]),
            "node {node} reads {read:?}"
        );
        assert!(!read.iter().any(|item| item.starts_with("gap")), "{read:?}");
    }
}

// An epoch that was closed after a member crashed, up to the point
// where the member is back and the holders are to be asked what they
// hold. `before` runs before the member returns. Returns the cluster,
// how many epochs are recovered by then, others that held nothing, and
// how many requests had been carried when the member returned.
fn decided_after_a_crash(before: impl FnOnce(&mut Cluster)) -> (Cluster, usize, usize) {
    let mut cluster = Cluster::new();
    let (sequencer, member, _) = others(&cluster, "orders");
    for _ in 0..3 {
        cluster
            .publish(sequencer, "orders", None)
            .expect("acknowledged");
    }
    cluster.crash(member);
    let token = cluster.submit(sequencer, "orders", None);
    cluster.pass(3_001);
    let _ = cluster.acked(sequencer, token);
    cluster.pass(1_000);
    before(&mut cluster);
    let carried = cluster.carried.len();
    cluster.start(member);
    cluster.pass(2_000);
    let recovered = recovered(&cluster);
    (cluster, recovered, carried)
}

fn recovered(cluster: &Cluster) -> usize {
    let proposed = cluster.proposed();
    proposed.iter().filter(|name| **name == "Recovered").count()
}

#[test]
fn a_verification_that_never_left_is_asked_again_when_the_link_has_room() {
    // No link has room for a verification for two seconds.
    let (mut cluster, before, carried) = decided_after_a_crash(|cluster| {
        cluster.unsent.insert("Verify");
    });
    assert!(!cluster.carried[carried..].contains(&"Verify"));
    // Then they have. The holders were given ten seconds each, and are
    // not left alone for that long: nothing was ever asked of them.
    cluster.unsent.clear();
    for _ in 0..6 {
        cluster.pass(500);
    }
    assert_eq!(recovered(&cluster), before + 1, "{:?}", cluster.proposed());
}

#[test]
fn a_verification_lost_with_its_link_is_asked_again_on_the_next() {
    // Every verification leaves and is lost on its way.
    let (mut cluster, before, carried) = decided_after_a_crash(|cluster| {
        cluster.lost.insert("Verify");
    });
    assert!(cluster.carried[carried..].contains(&"Verify"));
    // The links go down and come back. An answer would have come on the
    // connection its call went out on, so none will: the holders are
    // asked again at once, not when their ten seconds are over.
    cluster.lost.clear();
    for (a, b) in [(1, 2), (1, 3), (2, 3)] {
        cluster.cut(a, b);
        cluster.heal(a, b);
    }
    for _ in 0..6 {
        cluster.pass(500);
    }
    assert_eq!(recovered(&cluster), before + 1, "{:?}", cluster.proposed());
}

#[test]
fn a_copy_whose_page_was_lost_with_its_link_is_soon_made_from_elsewhere() {
    // A member comes back without its tail, and is told to copy it. Its
    // request for the page leaves and is lost, and then the connection it
    // left on goes away: or it never gets to leave at all.
    for leaves in [true, false] {
        let mut cluster = Cluster::new();
        let (sequencer, member, third) = others(&cluster, "orders");
        for _ in 0..3 {
            cluster
                .publish(sequencer, "orders", None)
                .expect("acknowledged");
        }
        let key = cluster
            .view()
            .shard(shard_of(&queue("orders"), SHARDS))
            .and_then(|shard| shard.current)
            .expect("an epoch");
        cluster.crash(member);
        let token = cluster.submit(sequencer, "orders", None);
        cluster.pass(3_001);
        let _ = cluster.acked(sequencer, token);
        cluster.pass(1_000);
        if leaves {
            cluster.lost.insert("Fetch");
        } else {
            for source in [sequencer, third] {
                cluster.full.insert((member, source, LinkClass::Bulk));
            }
        }
        cluster.start(member);
        cluster.pass(600);
        assert!(cluster.carried.contains(&"Repair"), "it was told to copy");
        if leaves {
            assert!(cluster.carried.contains(&"Fetch"), "it asked for the page");
            for source in [sequencer, third] {
                cluster.cut(member, source);
            }
        }
        cluster.lost.clear();
        cluster.full.clear();
        for source in [sequencer, third] {
            cluster.heal(member, source);
        }
        // A copy may take a minute, and the replica makes one at a time.
        // It does not wait that long for a page that cannot come.
        for _ in 0..8 {
            cluster.pass(500);
        }
        let phase = cluster.view().epoch(key).expect("known").phase;
        assert_eq!(phase, Phase::Recovered, "the request left: {leaves}");
    }
}

#[test]
fn a_member_copies_from_its_second_source_when_the_first_never_answers() {
    let mut cluster = Cluster::new();
    let (sequencer, member, third) = others(&cluster, "orders");
    for _ in 0..3 {
        cluster
            .publish(sequencer, "orders", None)
            .expect("acknowledged");
    }
    // One member dies before what it acknowledged reaches its disk, and
    // the sequencer asks for a new epoch when its store gets no answer.
    cluster.crash(member);
    let token = cluster.submit(sequencer, "orders", None);
    cluster.pass(3_001);
    let _ = cluster.acked(sequencer, token);
    // It comes back. Of the two that hold everything, the one it is
    // told to copy from first never gets its request: the queue of that
    // link takes nothing, and the link stays up.
    let first = sequencer.min(third);
    cluster.full.insert((member, first, LinkClass::Bulk));
    cluster.start(member);
    let carried_before = cluster.carried.len();
    // A copy is given a minute. While it runs out, the registry records
    // no transition, so more nodes than one come to act for the epoch
    // and ask the member in turn.
    for _ in 0..400 {
        cluster.pass(500);
    }
    let proposed = cluster.proposed();
    assert!(proposed.contains(&"Recovered"), "{proposed:?}");
    let asked = cluster.carried[carried_before..]
        .iter()
        .filter(|kind| **kind == "Repair")
        .count();
    assert!(asked > 1, "only {asked} copies were asked for");
    // The member holds what it had lost, from the source that answers.
    cluster.full.clear();
    for node in [sequencer, member, third] {
        let read = cluster.read(node, "orders");
        assert!(
            read.starts_with(&["1:1".to_owned(), "1:2".to_owned(), "1:3".to_owned()]),
            "node {node} reads {read:?}"
        );
        assert!(!read.iter().any(|item| item.starts_with("gap")), "{read:?}");
    }
}

#[test]
fn an_epoch_is_closed_though_no_node_leads() {
    let mut cluster = Cluster::new();
    let (sequencer, member, third) = others(&cluster, "orders");
    for _ in 0..3 {
        cluster
            .publish(sequencer, "orders", None)
            .expect("acknowledged");
    }
    // No voter leads, as when one that cannot coordinate keeps the
    // others from it.
    cluster.log.borrow_mut().leads = Some(false);
    cluster.settle();
    // A member leaves in order. Three replicas need three nodes, so the
    // shard has no epoch after this one, and nobody acts for it in the
    // first place.
    let mut seen = BTreeMap::new();
    cluster.leave(member, &mut seen);
    let before = cluster.proposed().len();
    let since = |cluster: &Cluster, what: &str| {
        cluster.proposed()[before..]
            .iter()
            .filter(|name| **name == what)
            .count()
    };
    // For a while nothing moves: nobody's turn has come.
    cluster.pass(5_000);
    assert_eq!(cluster.proposed().len(), before, "{:?}", cluster.proposed());
    // Then the nodes that stayed step in, one after the other as the
    // registry's time passes without a transition. The ends of all four
    // epochs are fixed from what the two of them hold, and all four are
    // closed. The one with records does not wait for its third holder:
    // its sequencer had heard that everybody synced them, and says so.
    for _ in 0..12 {
        cluster.pass(5_000);
    }
    assert_eq!(since(&cluster, "Decided"), 4, "{:?}", cluster.proposed());
    assert_eq!(since(&cluster, "Recovered"), 4, "{:?}", cluster.proposed());
    // The member returns. The shard is given a new epoch, and nothing that
    // was acknowledged is missing on any node.
    cluster.start(member);
    for _ in 0..12 {
        cluster.pass(5_000);
    }
    assert_eq!(since(&cluster, "Recovered"), 4, "{:?}", cluster.proposed());
    cluster
        .publish(sequencer, "orders", None)
        .expect("acknowledged again");
    // A moment for the commit to reach the members that serve it.
    cluster.pass(100);
    for node in [sequencer, member, third] {
        let read = cluster.read(node, "orders");
        assert!(
            read.starts_with(&["1:1".to_owned(), "1:2".to_owned(), "1:3".to_owned()]),
            "node {node} reads {read:?}"
        );
        assert_eq!(read.len(), 4, "node {node} reads {read:?}");
        assert!(!read.iter().any(|item| item.starts_with("gap")), "{read:?}");
    }
}

// A small generator, so that a schedule is the same every time its seed is
// run.
struct Dice(u64);

impl Dice {
    fn roll(&mut self, sides: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % sides
    }
}

// What became of one publish, as its client saw it.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Seen {
    Waiting(u64),
    // What its publisher was told, and when on the cluster's clock.
    Acked(PublishAck, u64),
    Refused(PublishError),
    // Its node went away with the answer.
    Gone,
}

impl Cluster {
    fn running_nodes(&self) -> Vec<u64> {
        self.nodes().filter(|node| self.running(*node)).collect()
    }

    // Asks a node what "orders" has, or for all queues. What was acknowledged
    // by now is in the answer, or the answer says that something is missing.
    fn ask_for_a_count(&mut self, node: u64, id: u64, seen: &BTreeMap<u64, Seen>) {
        let log = self.log.borrow();
        let acked = seen.values().filter_map(|outcome| match outcome {
            Seen::Acked(ack, _) => Some((ack.shard, ack.position)),
            _ => None,
        });
        let name = queue("orders");
        let is_ours = |(shard, position): &(ShardId, Position)| {
            let record = log
                .oracle
                .record(position.epoch_key(*shard), position.offset());
            record.is_some_and(|record| *record.queue() == name)
        };
        // One that was sent twice has one place.
        let mut acked: Vec<_> = acked.filter(is_ours).collect();
        acked.sort_unstable_by_key(|(_, position)| (position.epoch(), position.offset()));
        acked.dedup();
        drop(log);
        self.counting.insert((node, id), acked);
        let about = match id % 2 {
            0 => About::Queue(name, None),
            _ => About::Names(None, 100),
        };
        self.core(node).count(id, about);
    }

    fn check_count(&mut self, node: u64, id: u64, result: Result<Counted, ReadError>) {
        let acked = self.counting.remove(&(node, id));
        let acked = acked.expect("nothing else counts now");
        let (records, uncounted) = match result {
            Err(ReadError::Unavailable) => return,
            Err(error) => panic!("node {node} does not count: {error:?}"),
            Ok(Counted::Queue(info)) => (info.records, info.uncounted),
            Ok(Counted::Names(page)) => {
                assert_eq!(page.next_after, None);
                let mut queues = page.queues.iter();
                let orders = queues.find(|entry| entry.queue.as_str() == "orders");
                (orders.map_or(0, |entry| entry.records), page.uncounted)
            }
        };
        if uncounted > 0 {
            return;
        }
        self.whole_counts += 1;
        // Trimmed or given up since then is no reason to find fault.
        let view = self.view();
        let is_owed = |(shard, position): &&(ShardId, Position)| {
            let key = position.epoch_key(*shard);
            let shard = view.shard(*shard).expect("a shard");
            let epoch = shard.epoch(key);
            let lost = epoch.and_then(|epoch| epoch.decision.as_ref());
            let mut lost = lost.into_iter().flat_map(|decision| &decision.losses);
            let is_trimmed = shard.trim.is_some_and(|trim| position.cursor() <= trim);
            let is_lost = lost.any(|loss| loss.contains(position.offset()));
            epoch.is_some() && !is_trimmed && !is_lost
        };
        let owed = acked.iter().filter(is_owed).count() as u64;
        assert!(
            records >= owed,
            "node {node} counts {records} of {owed} and says that nothing is missing"
        );
    }

    // Takes whatever outcomes the running nodes have.
    fn collect(&mut self, seen: &mut BTreeMap<u64, Seen>) {
        let now = self.clock.0.0.get();
        for node in self.running_nodes() {
            // The reads that ended with a batch are judged by now. The
            // others can be sent again: nothing they asked for is wrong.
            for (id, result) in self.core(node).take_reads() {
                if let Err(error) = result {
                    let shard = shard_of(&queue("orders"), SHARDS);
                    let is_named = match error {
                        ReadError::OutOfReach { shard: named, .. } => named == shard,
                        _ => error == ReadError::Unavailable,
                    };
                    assert!(is_named, "read {id} at node {node}: {error:?}");
                    self.failed_reads += 1;
                }
            }
            for (id, result) in self.core(node).take_counts() {
                self.check_count(node, id, result);
            }
            for (token, result) in self.acks(node) {
                let outcome = match result {
                    Ok(ack) => Seen::Acked(ack, now),
                    Err(error) => Seen::Refused(error),
                };
                let before = seen.insert(token, outcome);
                // One outcome, from the node that was asked.
                assert_eq!(
                    before,
                    Some(Seen::Waiting(node)),
                    "publish {token} got an outcome on node {node}"
                );
            }
        }
    }

    fn file(&self, node: u64, id: u64) -> Option<Vec<u8>> {
        let disk = &self.members[node as usize - 1].disk;
        disk.bytes(&format!("log/p-{id:08}.data"))
    }

    // The numbers of the files with records on the disk of a node. None is
    // given twice.
    fn files_of(&self, node: u64) -> Vec<u64> {
        let is_there = |id: &u64| self.file(node, *id).is_some();
        (0..512).filter(is_there).collect()
    }

    // The file and the place of every record on the disk of a node, in the
    // order they were written.
    fn on_its_disk(&self, node: u64) -> Vec<(String, usize)> {
        let body = b"payload-";
        let mut found = Vec::new();
        for id in self.files_of(node) {
            let file = format!("log/p-{id:08}.data");
            let bytes = self.file(node, id).unwrap_or_default();
            let parts = bytes.windows(body.len()).enumerate();
            let here = parts.filter(|(_, part)| *part == body).map(|(at, _)| at);
            found.extend(here.map(|at| (file.clone(), at)));
        }
        found
    }

    // Flips a bit in the record at this place among those on the disk of a
    // node that is down, and returns whether there is one.
    fn damage_nth(&mut self, node: u64, nth: usize) -> bool {
        assert!(!self.running(node));
        let found = self.on_its_disk(node);
        let disk = &self.members[node as usize - 1].disk;
        found
            .get(nth)
            .is_some_and(|(file, at)| disk.corrupt(file, *at, 1).is_ok())
    }

    // The nodes that have `record` on their disks, whole.
    fn on_disks(&self, record: &Record) -> Vec<u64> {
        let holds = |node: &u64| {
            let mut files = self.files_of(*node).into_iter();
            files.any(|id| has_record(&self.file(*node, id).unwrap_or_default(), record))
        };
        self.nodes().filter(holds).collect()
    }

    // Another disk with what `node` has on its own at this moment, but for
    // what is not synced. The node runs on.
    fn copy_of(&self, node: u64) -> Memory {
        let copy = self.members[node as usize - 1].disk.copy();
        copy.crash();
        copy
    }

    // Starts to use `copy` as the disk of `node`, which does not run. What is
    // not on it was not removed by anybody.
    fn set_back(&mut self, node: u64, copy: Memory) {
        let at = node as usize - 1;
        self.members[at].disk = copy;
        let there = self.files_of(node).into_iter();
        let there = there.filter_map(|id| Some((id, self.file(node, id)?)));
        let there: BTreeMap<_, _> = there.collect();
        self.newest_file[at] = there.keys().last().copied().unwrap_or(0);
        self.files[at] = there;
    }

    // Spoils one block on the disk of `node`, which is down, and returns
    // whether it did. A bit is enough for all that is in it, but here each of
    // its records gets one, so that whoever looks at the disk sees that none
    // is there. With `spare` nothing goes that no other disk has.
    fn damage_one(&mut self, node: u64, spare: bool, dice: &mut Dice) -> bool {
        // What came from the sequencer, and what was copied. The number of the
        // format that follows is up to the store.
        const BLOCKS: [&[u8]; 2] = [b"ABDATA", b"ABCOPY"];
        assert!(!self.running(node));
        let records = self.on_its_disk(node);
        if records.is_empty() {
            return false;
        }
        let (file, at) = &records[dice.roll(records.len() as u64) as usize];
        let disk = &self.members[node as usize - 1].disk;
        let bytes = disk.bytes(file).expect("it has a record");
        let is_start = |at: &usize| BLOCKS.iter().any(|mark| bytes[*at..].starts_with(mark));
        let starts: Vec<usize> = (0..bytes.len()).step_by(4096).filter(is_start).collect();
        let first = starts.iter().rfind(|start| *start < at).expect("a block");
        let end = starts.iter().find(|start| *start > at);
        let block = *first..*end.unwrap_or(&bytes.len());
        let spoiled = records
            .iter()
            .filter(|(other, at)| other == file && block.contains(at));
        let spoiled: Vec<usize> = spoiled.map(|(_, at)| *at).collect();
        if spare {
            let mut others = BTreeSet::new();
            for other in self.in_service().into_iter().filter(|other| *other != node) {
                for id in self.files_of(other) {
                    let bytes = self.file(other, id).unwrap_or_default();
                    others.extend(payloads(&bytes));
                }
            }
            if !payloads(&bytes[block]).is_subset(&others) {
                return false;
            }
        }
        for at in spoiled {
            disk.corrupt(file, at, 1).expect("a byte that is there");
        }
        true
    }

    // Lets time pass until every node has all that is on record for it.
    #[track_caller]
    fn copy_what_is_lost(&mut self, seed: u64) {
        for _ in 0..180 {
            let view = self.view();
            let nodes = self.in_service();
            let mut is_whole = |node: &u64| {
                let page = self.core(*node).metrics().into_text();
                let lacks_none = page
                    .lines()
                    .any(|line| line == "autobus_node_lacking_epochs 0");
                lacks_none && view.nodes[&NodeId(*node)].compared
            };
            if nodes.iter().all(&mut is_whole) {
                return;
            }
            self.pass(1_000);
        }
        panic!("seed {seed}: a node still lacks records at rest");
    }

    // An operator declares lost what nobody has on record any more, in an
    // epoch whose end is fixed, and what the disks of `nodes` in fact do
    // not have. Until somebody does, the epoch waits for a copy. Returns
    // how many records that were.
    fn give_up_what_is_gone(&mut self, nodes: &[u64]) -> u64 {
        let shard = shard_of(&queue("orders"), SHARDS);
        for given_up in 0.. {
            let view = self.view();
            let epochs = &view.shard(shard).expect("the shard").epochs;
            let waits = epochs.iter().find(|epoch| epoch.phase == Phase::Decided);
            let Some((epoch, decision)) =
                waits.and_then(|epoch| Some((epoch, epoch.decision.as_ref()?)))
            else {
                return given_up;
            };
            let mut have = Vec::<OffsetRange>::new();
            for node in nodes {
                let startup = self.core(*node).store_mut().startup();
                let found = startup.epochs.iter().find(|left| left.key == epoch.key);
                if let Some(left) = found {
                    have.extend(OffsetRange::after(Offset::ZERO, left.durable));
                    have.extend(&left.beyond);
                }
                let copies = startup.copies.iter().filter(|copy| copy.key == epoch.key);
                have.extend(copies.map(|copy| copy.range));
            }
            let gone = (epoch.floor.get() + 1..=decision.end.get())
                .filter_map(Offset::new)
                .filter_map(|at| OffsetRange::new(at, at))
                .filter(|at| have.iter().all(|range| !range.covers(at)))
                .filter(|at| {
                    decision
                        .losses
                        .iter()
                        .all(|loss| !loss.contains(at.first()))
                })
                .find(|at| epoch.may_hold(*at).is_empty());
            let Some(gone) = gone else {
                return given_up;
            };
            let command = Command::ForceEnd {
                request_id: [given_up as u8; 16],
                by: ADMIN,
                key: epoch.key,
                expect: ExpectedState {
                    phase: epoch.phase,
                    version: Some(decision.version),
                },
                range: Some(gone),
                reviewed: None,
                gone: Vec::new(),
                answers: Vec::new(),
                accept_loss: true,
                reason: "the disk has it no more".to_owned(),
            };
            self.core(nodes[0]).admin(51, ADMIN, command);
            self.settle();
            let answers = self.core(nodes[0]).take_answers();
            assert!(
                matches!(answers[..], [(51, Answer::Outcome(Ok(Ok(_))))]),
                "{answers:?}"
            );
            self.pass(10_000);
        }
        unreachable!("an epoch has an end")
    }

    // A node leaves in order, however long the others take to let it. One
    // that hears meanwhile that it is removed stops for that reason.
    fn leave(&mut self, node: u64, seen: &mut BTreeMap<u64, Seen>) {
        self.core(node).stop();
        for _ in 0..20 {
            self.pass(500);
            self.collect(seen);
            if matches!(
                self.core(node).status(),
                Status::Stopped | Status::Halted(_)
            ) {
                break;
            }
        }
        let status = self.core(node).status();
        let is_removed = !self.in_service().contains(&node);
        assert!(
            status == Status::Stopped
                || is_removed && status == Status::Halted(HaltReason::Removed),
            "node {node}: {status:?}"
        );
        self.drop_node(node, false, seen);
    }

    // Removes a node's process and its connections. `lose` drops what its
    // disk had not synced.
    fn drop_node(&mut self, node: u64, lose: bool, seen: &mut BTreeMap<u64, Seen>) {
        for outcome in seen.values_mut() {
            if *outcome == Seen::Waiting(node) {
                *outcome = Seen::Gone;
            }
        }
        self.counting.retain(|(asked, _), _| *asked != node);
        if lose {
            self.crash(node);
        } else {
            let member = &mut self.members[node as usize - 1];
            drop(member.core.take().expect("running").into_store());
            let gone: Vec<(u64, u64, LinkClass)> = self
                .links
                .keys()
                .filter(|(from, to, _)| *from == node || *to == node)
                .copied()
                .collect();
            for (from, to, class) in gone {
                let link = self.links.remove(&(from, to, class)).expect("listed");
                let (at, dialed) = if from == node {
                    (to, false)
                } else {
                    (from, true)
                };
                if self.running(at) {
                    let origin = Origin {
                        peer: PeerId {
                            node: NodeId(node),
                            boot: None,
                        },
                        class,
                        dialed,
                        link,
                    };
                    self.core(at).peer_down(origin);
                }
            }
        }
    }
}

// What a schedule went through, so that a run of many can show it went
// through enough.
#[derive(Debug, Default)]
struct Covered {
    acked: u64,
    duplicates: u64,
    refused: u64,
    gone: u64,
    crashes: u64,
    leaves: u64,
    cuts: u64,
    copies: u64,
    decided: u64,
    gaps: u64,
    // Reads that were judged as they ended, and how many of them had to
    // reach the tip.
    reads: u64,
    whole: u64,
    short: u64,
    failed: u64,
    // Records that a bad disk lost.
    damaged: u64,
    // How often the disk of a node was replaced by an older copy.
    set_back: u64,
    // Records of a bad disk or of one that was set back that no other had, and
    // which an operator gave up.
    given_up: u64,
    // Nodes that the voters took down for their silence.
    taken_down: u64,
    // Cuts between two nodes that both reached everybody else.
    apart: u64,
    // The longest that a recovery took with two nodes apart, in seconds.
    waited: u64,
    // Acknowledged records that were trimmed in the end, and how often a
    // reader was told of a trim.
    trimmed: u64,
    trims_told: u64,
    by_time: [u64; 2],
    behind: u64,
    // What an operator changed, and the nodes that one removed.
    orders: u64,
    removed: u64,
    // Files that were deleted since all in them was trimmed.
    files_gone: u64,
    held_back: u64,
    // Counts that ended while all this went on and said that they have
    // everything.
    whole_counts: u64,
}

// Where a record sits in its shard: the how manieth generation, epoch and
// offset.
type Place = (usize, u32, u64);

// What a schedule asked for with one publish.
#[derive(Clone)]
struct Sent {
    id: Option<String>,
    // The cluster's clock when its node was handed it.
    at: u64,
}

// What one schedule left behind.
#[derive(Clone)]
struct History {
    // What the registry holds at rest.
    view: Arc<RegistryView>,
    sent: BTreeMap<u64, Sent>,
    // What every publisher was told.
    seen: BTreeMap<u64, Seen>,
    // The publish made at rest, which nothing excuses from being served.
    last: u64,
    // The queue as every node serves it at rest.
    batch: ReadBatch,
}

// Holds what the cluster serves at rest against what every publisher was
// told and what the registry recorded.
fn check_served(seed: u64, history: &History) {
    let History {
        view,
        sent,
        seen,
        last,
        batch,
    } = history;
    let name = queue("orders");
    let shard = shard_of(&name, SHARDS);
    let generations = &view.cluster.generations;
    let generation = |of: GenerationId| {
        let place = generations.iter().position(|known| *known == of);
        place.unwrap_or_else(|| panic!("seed {seed}: {of} never was"))
    };
    let place = |position: Position| {
        let generation = generation(position.generation());
        (generation, position.epoch().get(), position.offset().get())
    };
    // What is trimmed is no longer served. The oracle judged each time
    // whether it could go.
    let state = view.shard(shard).expect("the shard");
    let trimmed = |ack: &PublishAck| {
        let generation = ack.position.generation();
        let trim = state.trimmed_in(generation);
        trim.is_some_and(|trim| ack.position.cursor() <= trim)
    };
    // Positions only go up. A read of the oldest there is meets no trim:
    // whatever else is missing is reported as a loss.
    let mut records: BTreeMap<Place, &Record> = BTreeMap::new();
    for item in &batch.items {
        match item {
            ReadItem::Record(record) => {
                let at = place(record.position());
                assert!(
                    records
                        .last_key_value()
                        .is_none_or(|(before, _)| *before < at),
                    "seed {seed}: {at:?} is not served in order: {:?}",
                    delivered(batch)
                );
                records.insert(at, record);
            }
            ReadItem::Gap(gap) => assert_eq!(gap.kind, GapKind::Loss, "seed {seed}: {gap:?}"),
        }
    }
    // Whether the registry recorded the loss of what `ack` names. An epoch
    // that it knows nothing of was lost with the end of its generation.
    let recorded_lost = |ack: &PublishAck| {
        let epoch = view.epoch(ack.position.epoch_key(ack.shard));
        let is_old = generation(ack.position.generation()) + 1 < generations.len();
        epoch.is_none() && is_old
            || epoch
                .and_then(|epoch| epoch.decision.as_ref())
                .is_some_and(|decision| {
                    decision
                        .losses
                        .iter()
                        .any(|loss| loss.contains(ack.position.offset()))
                })
    };
    // Whether a reader is told of a loss where `at` would have been
    // served: between the records on either side of it.
    let gap_where = |at: Place| {
        let mut gap = false;
        for item in &batch.items {
            match item {
                ReadItem::Record(record) if place(record.position()) > at => return gap,
                ReadItem::Record(_) => gap = false,
                ReadItem::Gap(_) => gap = true,
            }
        }
        gap
    };
    // Every record served is one that was published, as it was
    // published, and it is served once.
    let mut places: BTreeMap<u64, Place> = BTreeMap::new();
    for (at, record) in &records {
        let payload = String::from_utf8_lossy(record.payload()).into_owned();
        let token: u64 = payload
            .strip_prefix("payload-")
            .and_then(|token| token.parse().ok())
            .unwrap_or_else(|| panic!("seed {seed}: {at:?} holds {payload:?}"));
        let asked = sent
            .get(&token)
            .unwrap_or_else(|| panic!("seed {seed}: {at:?} holds {payload:?}, never sent"));
        assert_eq!(record.queue(), &name, "seed {seed}: {at:?}");
        assert!(record.headers().is_empty(), "seed {seed}: {at:?}");
        assert_eq!(
            record.msg_id().map(|id| &id[..]),
            asked.id.as_deref().map(str::as_bytes),
            "seed {seed}: {at:?} does not carry the message ID of publish {token}"
        );
        assert!(
            places.insert(token, *at).is_none(),
            "seed {seed}: publish {token} is served twice: {:?}",
            delivered(batch)
        );
        match seen.get(&token) {
            // It sits where its publisher was told it sits.
            Some(Seen::Acked(ack, _)) if !ack.duplicate => assert_eq!(
                place(ack.position),
                *at,
                "seed {seed}: publish {token} is served away from where it was acknowledged"
            ),
            // A publish that was refused outright left nothing behind.
            Some(Seen::Refused(error)) => assert_eq!(
                *error,
                PublishError::UnknownOutcome,
                "seed {seed}: publish {token} was refused and is served at {at:?}"
            ),
            _ => {}
        }
    }
    let mut taken_at = BTreeSet::new();
    let mut taken: BTreeMap<&str, Vec<(Place, u64)>> = BTreeMap::new();
    for (token, outcome) in seen {
        let Seen::Acked(ack, _) = outcome else {
            continue;
        };
        let at = place(ack.position);
        let asked = &sent[token];
        assert_eq!(ack.shard, shard, "seed {seed}: publish {token}");
        let served = records.get(&at);
        if ack.duplicate {
            // Only a message ID makes a duplicate, and only of a record
            // that carries the same one.
            let id = asked.id.as_deref().unwrap_or_else(|| {
                panic!("seed {seed}: publish {token} had no message ID and is a duplicate")
            });
            if let Some(record) = served {
                assert_eq!(
                    record.msg_id().map(|id| &id[..]),
                    Some(id.as_bytes()),
                    "seed {seed}: publish {token} is called a duplicate of {at:?}"
                );
            }
        } else {
            // Two publishes never share a position, and each holds what
            // its publisher sent.
            assert!(
                taken_at.insert(at),
                "seed {seed}: publish {token} shares {at:?}"
            );
            if let Some(id) = asked.id.as_deref() {
                taken.entry(id).or_default().push((at, *token));
            }
            if let Some(record) = served {
                assert_eq!(
                    &record.payload()[..],
                    format!("payload-{token}").as_bytes(),
                    "seed {seed}: {at:?} holds another publish's payload"
                );
            }
        }
        if served.is_none() && !trimmed(ack) {
            // What was acknowledged and is not served was lost, and
            // nothing is lost in silence: the registry recorded it, for
            // that epoch and offset, and a reader is told in its place.
            assert!(
                token != last,
                "seed {seed}: the publish made at rest is not served: {:?}",
                delivered(batch)
            );
            assert!(
                recorded_lost(ack),
                "seed {seed}: publish {token} was acknowledged at {at:?}, is not served, and the registry records no loss there: {:?}",
                delivered(batch)
            );
            assert!(
                gap_where(at),
                "seed {seed}: publish {token} was lost at {at:?} and no gap is served in its place: {:?}",
                delivered(batch)
            );
        }
    }
    // A message ID is taken once in its window. Of two publishes that
    // were both taken, the earlier was appended no sooner than it was
    // sent and the later no later than its publisher was told.
    for (id, mut publishes) in taken {
        publishes.sort_unstable();
        for pair in publishes.windows(2) {
            let (first, second) = (pair[0].1, pair[1].1);
            let Some(Seen::Acked(ack, told)) = seen.get(&second) else {
                unreachable!("taken publishes were acknowledged");
            };
            // Its epoch can be gone.
            let epoch = view.epoch(ack.position.epoch_key(ack.shard));
            let of_now = view.cluster.settings.dedup_window_ms;
            let window = epoch.map_or(of_now, |epoch| epoch.dedup_window_ms);
            assert!(
                told - sent[&first].at >= window,
                "seed {seed}: message ID {id} was taken twice in one window, for publishes {first} and {second}"
            );
        }
    }
}

// Every acknowledged publish that is not trimmed at rest, with its place and
// its queue.
fn left_of(cluster: &Cluster, history: &History) -> Vec<String> {
    let log = cluster.log.borrow();
    let left = history.seen.iter().filter_map(|(token, outcome)| {
        let Seen::Acked(ack, _) = outcome else {
            return None;
        };
        let trim = history.view.shard(ack.shard).and_then(|shard| shard.trim);
        if ack.duplicate || trim.is_some_and(|trim| ack.position.cursor() <= trim) {
            return None;
        }
        let key = ack.position.epoch_key(ack.shard);
        let record = log.oracle.record(key, ack.position.offset());
        let queue = record.expect("it was acknowledged").queue();
        Some(format!("{token} at {} of {queue:?}", ack.position))
    });
    left.collect()
}

// Holds what is on the disks at rest against what the registry says of it.
fn check_disks(seed: u64, cluster: &Cluster, history: &History) {
    let History {
        view, seen, batch, ..
    } = history;
    let in_service = cluster.in_service();
    let place = |position: Position| (position.epoch(), position.offset());
    let served: BTreeSet<_> = batch
        .items
        .iter()
        .filter_map(|item| match item {
            ReadItem::Record(record) => Some(place(record.position())),
            ReadItem::Gap(_) => None,
        })
        .collect();
    for (token, outcome) in seen {
        let Seen::Acked(ack, _) = outcome else {
            continue;
        };
        let trim = view.shard(ack.shard).and_then(|shard| shard.trim);
        if ack.duplicate || trim.is_some_and(|trim| ack.position.cursor() <= trim) {
            continue;
        }
        let key = ack.position.epoch_key(ack.shard);
        let log = cluster.log.borrow();
        let record = log.oracle.record(key, ack.position.offset());
        let mut disks = cluster.on_disks(record.expect("it was acknowledged"));
        if !served.contains(&place(ack.position)) {
            // An acknowledged record may be given up only when no disk
            // has it.
            assert!(
                disks.is_empty(),
                "seed {seed}: publish {token} at {} is lost, and on the disks of {disks:?}",
                ack.position
            );
            continue;
        }
        // An epoch is recovered when as many nodes as it had members hold
        // what is left of it. One that is removed counts no more.
        disks.retain(|node| in_service.contains(node));
        let epoch = view.epoch(key).expect("a retained epoch");
        assert!(
            epoch.phase != Phase::Recovered || disks.len() >= epoch.replicas.len(),
            "seed {seed}: publish {token} at {} is on the disks of {disks:?} only",
            ack.position
        );
    }
}

// Holds the files that a node has at rest, when everything but the last
// publish is trimmed, against that. Only the one that is written to may be
// without a record that is needed.
fn check_files(seed: u64, cluster: &Cluster, last: u64) {
    let needed = format!("payload-{last}");
    for node in cluster.in_service() {
        let files = cluster.files_of(node);
        // None escaped the look that is taken each time that time passes.
        let seen = cluster.files[node as usize - 1].keys().copied();
        let seen: Vec<_> = seen.collect();
        assert_eq!(files, seen, "seed {seed}: the files of node {node}");
        let Some((_, closed)) = files.split_last() else {
            continue;
        };
        for id in closed {
            let bytes = cluster.file(node, *id).unwrap_or_default();
            assert!(
                bytes
                    .windows(needed.len())
                    .any(|part| part == needed.as_bytes()),
                "seed {seed}: node {node} keeps file {id}, and all of it is trimmed"
            );
        }
    }
}

// One schedule of publishes, pauses, stops, crashes and cut links, then
// rest, then the checks every schedule must pass.
fn run_schedule(seed: u64) -> (Covered, History) {
    run_schedule_of(3, seed, Setting::default())
}

// How long an epoch that is owed may stay as it is while two nodes do not
// reach each other. One of them can be the node that acts first and the
// other the one that steps in after 15 seconds. Whoever is next, after 30,
// reaches everybody. Each move of the epoch starts this again.
const APART_MS: u64 = 35_000;

// What a schedule does beside its publishes, stops, crashes and cuts.
#[derive(Clone, Copy, Debug, Default)]
struct Setting {
    // Nothing is decided without a majority of the voters.
    strict: bool,
    // One of the nodes has a bad disk: whenever it crashes, one of its
    // blocks does not read back any more.
    damage: bool,
    // Each of the nodes has one, but no record goes that is on no other disk.
    all_bad: bool,
    // A crash takes all nodes at once, and all but one are back at once.
    power: bool,
    // Two nodes lose sight of each other while both reach everybody else.
    // Nobody is taken down for it.
    apart: bool,
    // Records are retained for seconds, and time passes with every step.
    trims: bool,
    // An operator drains nodes and takes that back, and changes settings.
    // Now and then a disk is full.
    moves: bool,
    // One of the nodes comes back from some of its crashes with a copy of its
    // disk from before. One that is older than the last start is refused.
    old_disk: bool,
}

// Settings under which a schedule outlives what it published first.
fn short_retention() -> Settings {
    Settings {
        retention_ms: 6_000,
        dedup_window_ms: 4_000,
        ..Settings::default()
    }
}

fn run_schedule_of(count: usize, seed: u64, setting: Setting) -> (Covered, History) {
    let Setting {
        strict,
        damage,
        all_bad,
        power,
        apart,
        trims,
        moves,
        old_disk,
    } = setting;
    let nodes = count as u64;
    let pairs: Vec<(u64, u64)> = (1..=nodes)
        .flat_map(|a| (a + 1..=nodes).map(move |b| (a, b)))
        .collect();
    let mut covered = Covered::default();
    let bad = (damage || old_disk).then_some(1 + seed % count as u64);
    let mut hits = Dice(seed.wrapping_mul(0xd6e8_feb8_6659_fd93) | 1);
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let mut operator = Dice(seed.wrapping_mul(0xa076_1d64_78bd_642f) | 1);
    let mut keeper = Dice(seed.wrapping_mul(0xe703_7ed1_a0b4_28db) | 1);
    let mut kept = None;
    let mut cluster = match trims {
        true => Cluster::with(count, short_retention()),
        false => Cluster::with(count, Settings::default()),
    };
    cluster.strict = strict;
    if seed.is_multiple_of(3) {
        cluster.narrow();
    }
    let mut seen: BTreeMap<u64, Seen> = BTreeMap::new();
    let mut sent: BTreeMap<u64, Sent> = BTreeMap::new();
    let mut ids = 0;
    // A queue in the same shard that is used now and then.
    let quiet = (0..)
        .map(|number| queue(&format!("quiet-{number}")))
        .find(|name| shard_of(name, SHARDS) == shard_of(&queue("orders"), SHARDS))
        .expect("a queue in every shard");
    for step in 0..40 {
        // One that is removed goes on until it hears of it. Nobody starts it
        // again.
        let in_service = cluster.in_service();
        let whole = in_service.iter().all(|node| cluster.running(*node));
        let running = cluster.running_nodes();
        // And somebody counts, at another node.
        let counter = running[(step as usize + 1) % running.len()];
        cluster.ask_for_a_count(counter, 5_000 + step, &seen);
        // Somebody reads all the while, from each node in turn. Every
        // other read waits for something to deliver. The dice have no
        // part in it, so a seed stands for the same schedule as before.
        let reader = running[step as usize % running.len()];
        cluster.core(reader).read(
            100 + step,
            ReadRequest {
                queue: queue("orders"),
                start: ReadStart::Oldest,
                max_items: 1_000,
                max_bytes: 1 << 20,
                wait_ms: (step % 2) * 2_000,
            },
        );
        if trims {
            let request = |queue, start, max_items, wait_ms| ReadRequest {
                queue,
                start,
                max_items,
                max_bytes: 1 << 20,
                wait_ms,
            };
            let orders = || queue("orders");
            // Another comes back with any cursor that somebody was given
            // before, and one of the quiet queue too.
            let before = cluster.handed.len() as u64;
            let start = match before {
                0 => ReadStart::Oldest,
                _ => ReadStart::After(cluster.handed[dice.roll(before) as usize]),
            };
            let few = request(orders(), start, 2, step % 3 * 1_500);
            cluster.core(reader).read(500 + step, few);
            let other = request(quiet.clone(), start, 100, step % 4 * 1_000);
            cluster.core(reader).read(600 + step, other);
            // One asks for the last seconds, or for more than is retained,
            // and one for what is still to come.
            let since = cluster.clock.wall_ms().saturating_sub(dice.roll(15_000));
            let room = [100, 1, 2][step as usize % 3];
            let by_time = request(orders(), ReadStart::Time(since), room, 0);
            cluster.core(reader).read(700 + step, by_time);
            let tail = request(orders(), ReadStart::Tail, 100, step % 5 * 1_000);
            cluster.core(reader).read(800 + step, tail);
            cluster.pass(400);
        }
        if moves {
            if operator.roll(4) == 0 {
                covered.orders += u64::from(cluster.operate(&mut operator));
            }
            if operator.roll(20) == 0 {
                let disk = &cluster.members[1 + step as usize % 2].disk;
                disk.set_full(operator.roll(2) == 0);
            }
            cluster.pass(200);
        }
        if let Some(node) = bad.filter(|node| old_disk && cluster.running(*node))
            && keeper.roll(8) == 0
        {
            // Every other time the node has noted that all is quiet.
            if keeper.roll(2) == 0 {
                for _ in 0..35 {
                    cluster.pass(1_000);
                    cluster.collect(&mut seen);
                }
            }
            let runs = cluster.core(node).status() == Status::Running;
            kept = runs.then(|| cluster.copy_of(node));
        }
        match dice.roll(100) {
            0..=54 => {
                let node = running[dice.roll(running.len() as u64) as usize];
                let is_quiet = trims && dice.roll(5) == 0;
                // With time passing, an ID from some steps ago is near the
                // end of its window.
                let back = if trims && dice.roll(2) == 0 { 6 } else { 2 };
                let id = (!is_quiet && dice.roll(10) < 3).then(|| {
                    ids += 1;
                    format!("id-{}", ids - dice.roll(back).min(ids - 1))
                });
                let name = if is_quiet { quiet.as_str() } else { "orders" };
                let token = cluster.submit(node, name, id.as_deref());
                let at = cluster.clock.0.0.get();
                sent.insert(token, Sent { id, at });
                seen.insert(token, Seen::Waiting(node));
                cluster.settle();
            }
            55..=69 => {
                let ms = [1, 25, 600, 3_100, 5_100][dice.roll(5) as usize];
                cluster.pass(ms);
            }
            70..=77 if whole => {
                let node = in_service[dice.roll(in_service.len() as u64) as usize];
                let others = in_service.iter().filter(|other| power && **other != node);
                for other in others.clone() {
                    cluster.drop_node(*other, true, &mut seen);
                }
                cluster.drop_node(node, true, &mut seen);
                for other in others {
                    cluster.start(*other);
                }
                covered.crashes += 1;
                let is_hit = all_bad || (damage && bad == Some(node));
                if is_hit && cluster.damage_one(node, all_bad, &mut hits) {
                    covered.damaged += 1;
                }
                // With the power goes every process, and it is out of date.
                if let Some(copy) = kept.take_if(|_| power || bad == Some(node))
                    && bad == Some(node)
                {
                    cluster.set_back(node, copy);
                    covered.set_back += 1;
                }
            }
            78..=85 if whole => {
                let node = in_service[dice.roll(in_service.len() as u64) as usize];
                cluster.leave(node, &mut seen);
                covered.leaves += 1;
                kept.take_if(|_| bad == Some(node));
            }
            86..=93 => {
                if let Some(node) = in_service.iter().find(|node| !cluster.running(**node)) {
                    cluster.start(*node);
                }
            }
            94..=97 => {
                let a = 1 + dice.roll(nodes);
                let b = 1 + (a + dice.roll(nodes - 1)) % nodes;
                if apart && dice.roll(2) == 0 {
                    if cluster.running(a) && cluster.running(b) {
                        cluster.cut(a, b);
                        covered.apart += 1;
                    }
                } else if strict {
                    // The whole node, from everybody.
                    for b in (1..=nodes).filter(|b| *b != a) {
                        cluster.cut(a, b);
                    }
                    covered.cuts += 1;
                } else if a != b && cluster.running(a) && cluster.running(b) {
                    cluster.cut(a, b);
                    covered.cuts += 1;
                }
            }
            _ => {
                for (a, b) in &pairs {
                    cluster.heal(*a, *b);
                }
            }
        }
        cluster.collect(&mut seen);
    }
    // Rest: every link is back, every node runs, and time passes for
    // whatever recovery is owed.
    for (a, b) in &pairs {
        cluster.heal(*a, *b);
    }
    for node in cluster.in_service() {
        if !cluster.running(node) {
            cluster.start(node);
        }
    }
    if moves {
        cluster.pass(1_000);
        cluster.end_of_shift();
    }
    let mut held_up = None;
    if apart {
        // Two stay apart for now. The shard loses its sequencer, if it has
        // one, and what recovery is owed is done all the same: each of the
        // two reaches everybody else.
        let (a, b) = pairs[seed as usize % pairs.len()];
        cluster.cut(a, b);
        if let Some(old) = cluster.sequencer("orders") {
            cluster.drop_node(old, true, &mut seen);
            cluster.start(old);
        }
        let from = cluster.view().time_ms;
        let mut waited = None;
        for second in 1.. {
            cluster.pass(1_000);
            cluster.collect(&mut seen);
            let view = cluster.view();
            let shard = view.shard(shard_of(&queue("orders"), SHARDS));
            let mut owed = shard.expect("the shard").unresolved().peekable();
            if owed.peek().is_none() {
                waited = Some(second);
                break;
            }
            if owed.any(|epoch| view.time_ms > epoch.last_transition_ms.max(from) + APART_MS) {
                break;
            }
        }
        if waited.is_none() {
            let view = cluster.view();
            let shard = view.shard(shard_of(&queue("orders"), SHARDS));
            let owed: Vec<_> = shard.expect("the shard").unresolved().collect();
            let found = format!("with {a} and {b} apart {owed:?} are not recovered");
            // What a bad disk had alone waits for an operator, below.
            assert!(bad.is_some(), "seed {seed}: {found}");
            held_up = Some(found);
        }
        covered.waited = waited.unwrap_or(0);
        cluster.heal(a, b);
    }
    for _ in 0..60 {
        cluster.pass(1_000);
        cluster.collect(&mut seen);
    }
    if bad.is_some() || all_bad {
        let nodes = bad.map_or_else(|| cluster.in_service(), |bad| vec![bad]);
        covered.given_up = cluster.give_up_what_is_gone(&nodes);
        // With nothing to give up it was the cut that kept it.
        if let Some(found) = held_up {
            assert!(covered.given_up > 0, "seed {seed}: {found}");
        }
        cluster.collect(&mut seen);
    }
    cluster.copy_what_is_lost(seed);
    cluster.collect(&mut seen);
    // One that was removed takes no clients, whether it has heard of it or
    // not. It hears of it at the latest from those that turn it away. Then its
    // process ends, and its publishers lose their connections.
    let in_service = cluster.in_service();
    for node in cluster.running_nodes() {
        if in_service.contains(&node) {
            continue;
        }
        let core = cluster.core(node);
        assert!(
            !core.is_ready(),
            "seed {seed}: node {node} is removed and takes clients"
        );
        core.removed();
        assert_eq!(core.status(), Status::Halted(HaltReason::Removed));
        cluster.drop_node(node, false, &mut seen);
    }
    // Every publish has one outcome, unless its node went away with it.
    for (token, outcome) in &seen {
        assert!(
            !matches!(outcome, Seen::Waiting(_)),
            "seed {seed}: publish {token} never got an outcome"
        );
    }
    // At rest every node runs, and the shard takes a publish and serves
    // it: whatever recovery was owed is done.
    for node in &in_service {
        assert_eq!(cluster.core(*node).status(), Status::Running, "seed {seed}");
    }
    covered.removed = nodes - in_service.len() as u64;
    // Only the registry can have begun to move the shard at this very moment.
    // That is over in less than a second.
    let id = shard_of(&queue("orders"), SHARDS);
    for _ in 0..10 {
        let view = cluster.view();
        if view
            .shard(id)
            .expect("the shard")
            .unresolved()
            .next()
            .is_none()
        {
            break;
        }
        cluster.pass(100);
        cluster.collect(&mut seen);
    }
    let last = cluster.submit(1, "orders", None);
    let at = cluster.clock.0.0.get();
    sent.insert(last, Sent { id: None, at });
    seen.insert(last, Seen::Waiting(1));
    cluster.settle();
    // And a moment for its commit to reach the members that serve it.
    cluster.pass(100);
    cluster.collect(&mut seen);
    assert!(
        matches!(seen.get(&last), Some(Seen::Acked(ack, _)) if !ack.duplicate),
        "seed {seed}: at rest a publish ends as {:?}",
        seen.get(&last)
    );
    // Every node serves the same queue: every record with all it
    // carries, every gap, and the same cursor to go on from.
    let mut batches: Vec<ReadBatch> = in_service
        .iter()
        .map(|node| cluster.read_whole(*node, "orders"))
        .collect();
    for other in &batches[1..] {
        assert_eq!(batches[0], *other, "seed {seed}");
    }
    let history = History {
        view: cluster.view(),
        sent,
        seen,
        last,
        batch: batches.swap_remove(0),
    };
    let left = left_of(&cluster, &history);
    // The rest was far longer than the retention, so only the last publish
    // is left, and nothing of the quiet queue.
    let of_last = |left: &String| left.starts_with(&format!("{last} "));
    assert!(
        !trims || matches!(&left[..], [one] if of_last(one)),
        "seed {seed}: not trimmed at rest: {left:?}"
    );
    if moves {
        cluster.check_moved(seed);
    }
    check_served(seed, &history);
    check_disks(seed, &cluster, &history);
    assert_eq!(cluster.counting, BTreeMap::new(), "seed {seed}");
    covered.whole_counts = cluster.whole_counts;
    // And every node counts what it serves.

    for node in &in_service {
        cluster.check_counts(*node, &["orders", quiet.as_str()]);
    }
    let History { seen, batch, .. } = &history;
    // Nothing is due in the past once the cluster is at rest.
    let now = MonoTime::from_millis(cluster.clock.0.0.get());
    for node in in_service {
        let due = cluster.core(node).next_deadline();
        assert!(
            due.is_none_or(|due| due > now),
            "seed {seed}: node {node} has {due:?} due at {now:?}"
        );
    }
    for outcome in seen.values() {
        match outcome {
            Seen::Acked(ack, _) if !ack.duplicate => covered.acked += 1,
            Seen::Acked(..) => covered.duplicates += 1,
            Seen::Refused(_) => covered.refused += 1,
            Seen::Gone | Seen::Waiting(_) => covered.gone += 1,
        }
    }
    covered.copies = cluster
        .carried
        .iter()
        .filter(|kind| **kind == "Repair")
        .count() as u64;
    covered.decided = cluster
        .proposed()
        .iter()
        .filter(|name| **name == "Decided")
        .count() as u64;
    covered.reads = cluster.reads;
    covered.whole = cluster.whole_reads;
    covered.short = cluster.short_reads;
    covered.failed = cluster.failed_reads;
    covered.taken_down = cluster.taken_down;
    covered.trims_told = cluster.trims_told;
    covered.by_time = cluster.by_time;
    covered.behind = cluster.behind;
    covered.trimmed = covered.acked - left.len() as u64;
    covered.files_gone = cluster.files_gone;
    covered.held_back = cluster.held_back;
    if trims {
        check_files(seed, &cluster, history.last);
    }
    covered.gaps = batch
        .items
        .iter()
        .filter(|item| matches!(item, ReadItem::Gap(_)))
        .count() as u64;
    (covered, history)
}

// The checks of a schedule are worth what they refuse. Each history here
// is one that passed, with one thing changed.
#[test]
fn with_four_nodes_any_takes_a_publish_and_any_serves_it() {
    let mut cluster = Cluster::of(4);
    let shard = shard_of(&queue("orders"), SHARDS);
    let view = cluster.view();
    let epoch = view
        .shard(shard)
        .and_then(|shard| shard.current())
        .expect("an epoch");
    // Three hold the epoch, and one node of the cluster does not.
    let members: BTreeSet<u64> = epoch.replicas.iter().map(|member| member.node.0).collect();
    assert_eq!(members.len(), 3, "{members:?}");
    let sequencer = epoch.sequencer.node.0;
    // A publish is taken by any node, the one without a copy included,
    // and lands in one order.
    for node in 1..=4 {
        let acked = cluster.publish(node, "orders", None);
        assert_eq!(acked, Ok((1, node, false)), "through node {node}");
    }
    // The sequencer tells the members what is committed a moment after.
    cluster.pass(25);
    assert_eq!(cluster.read(sequencer, "orders").len(), 4);
    // Every node serves all of it, the one without a copy included: it
    // asks the sequencer for the commit and a member for the records.
    for node in 1..=4 {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1", "1:2", "1:3", "1:4"],
            "at node {node}"
        );
    }
    // A queue of the shard that holds nothing is empty there too, and not
    // unavailable.
    let empty = (0..64)
        .map(|n| format!("empty-{n}"))
        .find(|name| shard_of(&queue(name), SHARDS) == shard)
        .expect("a queue of the shard");
    for node in 1..=4 {
        assert!(cluster.read(node, &empty).is_empty(), "at node {node}");
    }
}

#[test]
fn a_read_takes_from_each_holder_what_its_disk_still_has() {
    let mut cluster = Cluster::of(4);
    let shard = shard_of(&queue("orders"), SHARDS);
    let sequencer = cluster.sequencer("orders").expect("an epoch");
    for _ in 0..4 {
        cluster
            .publish(sequencer, "orders", None)
            .expect("acknowledged");
        // Each record gets to the disk on its own: what is written
        // together shares a checksum, and goes bad together.
        cluster.pass(1_000);
    }
    // The epoch ends in order, and three nodes are on record for it.
    let mut seen = BTreeMap::new();
    cluster.leave(sequencer, &mut seen);
    cluster.start(sequencer);
    cluster.pass(10_000);
    let holders = {
        let view = cluster.view();
        let epoch = &view.shard(shard).expect("the shard").epochs[0];
        assert_eq!(epoch.phase, Phase::Recovered);
        let holders: BTreeSet<u64> = epoch.locations.iter().map(|copy| copy.node.0).collect();
        holders
    };
    assert_eq!(holders.len(), 3, "{holders:?}");
    // Then each disk loses another record, one node after the other, and
    // none gets to copy it again.
    cluster.lost.insert("Fetch");
    for (nth, node) in holders.iter().enumerate() {
        cluster.crash(*node);
        assert!(cluster.damage_nth(*node, nth));
        cluster.start(*node);
        cluster.pass(10_000);
    }
    cluster.lost.clear();
    // Every record is still on two disks, and no disk has them all.
    for node in holders {
        assert_eq!(cluster.on_its_disk(node).len(), 3, "at node {node}");
    }
    for node in 1..=4 {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1", "1:2", "1:3", "1:4"],
            "at node {node}"
        );
    }
}

#[test]
fn nothing_is_taken_from_a_boot_that_was_banned_with_its_epoch() {
    let mut cluster = Cluster::of(4);
    let shard = shard_of(&queue("orders"), SHARDS);
    let epoch = cluster
        .view()
        .shard(shard)
        .and_then(|shard| shard.current())
        .expect("an epoch")
        .clone();
    let owner = epoch.sequencer.node.0;
    let outsider = cluster
        .nodes()
        .find(|node| epoch.replica(NodeId(*node)).is_none())
        .expect("a node without a copy");
    // The voters lose the sequencer and its epoch is closed. Before any
    // member has fenced it, an operator gives it up, wrongly: its owners
    // are all running. From then on their boots are banned.
    let abandon = Command::AbandonEpoch {
        request_id: [3; 16],
        by: ADMIN,
        key: epoch.key,
        sequencer: epoch.sequencer,
        members: epoch.replicas.clone(),
        waive_order: true,
        accept_loss: true,
        reason: "the rack burned".to_owned(),
    };
    let all: Vec<NodeId> = cluster.nodes().map(NodeId).collect();
    {
        let mut log = cluster.log.borrow_mut();
        assert!(log.registry.suspect(&all, NodeId(owner)));
        log.registry
            .propose(NodeId(outsider), vec![abandon])
            .expect("a process that may propose");
        log.serve(NodeId(outsider));
    }
    cluster.core(outsider).poll();
    assert!(cluster.view().is_banned(epoch.sequencer), "{:?}", {
        let log = cluster.log.borrow();
        log.applied.last().cloned()
    });
    // A publish that the banned sequencer hands over arrives on a link
    // that was up before the ban. It is not taken, and gets no answer:
    // not even a refusal, which a boot that may take part would be owed.
    let origin = Origin {
        peer: cluster.peer_id(owner),
        class: LinkClass::Data,
        dialed: false,
        link: 9_000,
    };
    let late = PeerMessage::Forward(Forward {
        id: 77,
        publish: Publish {
            queue: queue("orders"),
            msg_id: None,
            headers: Bytes::new(),
            payload: Bytes::from_static(b"late"),
            expected_generation: None,
            min_dedup_ms: None,
        },
        budget_ms: 100,
    });
    cluster.core(outsider).take_outbound();
    cluster.core(outsider).peer(origin, late);
    let answers: Vec<Outbound> = cluster
        .core(outsider)
        .take_outbound()
        .into_iter()
        .filter(|outbound| matches!(outbound, Outbound::Reply { .. }))
        .collect();
    assert_eq!(answers, []);
}

#[test]
fn banned_voters_that_still_run_decide_nothing() {
    let mut cluster = Cluster::strict(4);
    let shard = shard_of(&queue("orders"), SHARDS);
    let epoch = cluster
        .view()
        .shard(shard)
        .and_then(|shard| shard.current())
        .expect("an epoch")
        .clone();
    let owners: Vec<u64> = epoch.replicas.iter().map(|member| member.node.0).collect();
    let outsider = cluster
        .nodes()
        .find(|node| !owners.contains(node))
        .expect("a node without a copy");
    // An operator gives up an epoch whose owners all run. At least two of
    // them are voters, of three.
    let abandon = Command::AbandonEpoch {
        request_id: [3; 16],
        by: ADMIN,
        key: epoch.key,
        sequencer: epoch.sequencer,
        members: epoch.replicas.clone(),
        waive_order: true,
        accept_loss: true,
        reason: String::new(),
    };
    let all: Vec<NodeId> = cluster.nodes().map(NodeId).collect();
    {
        let mut log = cluster.log.borrow_mut();
        assert!(log.registry.suspect(&all, epoch.sequencer.node));
        log.registry
            .propose(NodeId(outsider), vec![abandon])
            .expect("a process that may propose");
        log.serve(NodeId(outsider));
    }
    assert!(cluster.view().is_banned(epoch.sequencer));
    // What is under way comes to rest, and from then on nobody decides
    // anything, however long the owners run.
    cluster.settle();
    let applied = cluster.view().applied;
    for _ in 0..60 {
        cluster.pass(1_000);
    }
    assert_eq!(cluster.view().applied, applied);
    // Their next processes have not booted yet, so they are not the ones
    // that were banned. They vote, boot, and the shard has an owner again.
    for node in &owners {
        cluster.crash(*node);
    }
    for node in &owners {
        cluster.start(*node);
    }
    for _ in 0..10 {
        cluster.pass(1_000);
    }
    let owner = cluster.sequencer("orders").expect("an epoch");
    let acked = cluster.publish(owner, "orders", None);
    assert!(acked.is_ok(), "{acked:?}");
}

#[test]
fn a_node_can_still_fence_an_epoch_after_the_boot_that_first_did_was_banned() {
    let mut cluster = Cluster::of(4);
    let view = cluster.view();
    let epochs: Vec<_> = view
        .shards
        .iter()
        .filter_map(|shard| shard.current().cloned())
        .collect();
    // Two epochs with the same owners, and a node that has no part in
    // them.
    let (given_up, kept) = epochs
        .iter()
        .flat_map(|a| epochs.iter().map(move |b| (a, b)))
        .find(|(a, b)| a.key != b.key && a.replicas == b.replicas && a.sequencer == b.sequencer)
        .expect("two epochs with the same owners");
    let owners: Vec<u64> = kept.replicas.iter().map(|member| member.node.0).collect();
    let outsider = cluster
        .nodes()
        .find(|node| !owners.contains(node))
        .expect("a node without a copy");
    // Both are closed. Every member syncs its fence, and nothing that is
    // proposed on it comes on record.
    cluster.log.borrow_mut().loses_seals = true;
    let all: Vec<NodeId> = cluster.nodes().map(NodeId).collect();
    let owner = kept.sequencer.node;
    assert!(cluster.log.borrow_mut().registry.suspect(&all, owner));
    cluster.settle();
    cluster.pass(1_000);
    let phase = |cluster: &Cluster, key| cluster.view().epoch(key).expect("known").phase;
    assert_eq!(phase(&cluster, given_up.key), Phase::Closing);
    assert_eq!(phase(&cluster, kept.key), Phase::Closing);
    // One is given up, and with it the boots of all three are banned.
    let abandon = Command::AbandonEpoch {
        request_id: [5; 16],
        by: ADMIN,
        key: given_up.key,
        sequencer: given_up.sequencer,
        members: given_up.replicas.clone(),
        waive_order: true,
        accept_loss: true,
        reason: String::new(),
    };
    cluster
        .log
        .borrow_mut()
        .registry
        .propose(NodeId(outsider), vec![abandon])
        .expect("a process that may propose");
    cluster.settle();
    assert_eq!(phase(&cluster, given_up.key), Phase::Recovered);
    assert_eq!(phase(&cluster, kept.key), Phase::Closing);
    // The three start again on the stores they had, with the other
    // epoch's fence on each. They answer for it, and it is closed.
    cluster.log.borrow_mut().loses_seals = false;
    for node in &owners {
        cluster.crash(*node);
    }
    for node in &owners {
        cluster.start(*node);
    }
    for _ in 0..20 {
        cluster.pass(500);
    }
    assert_eq!(phase(&cluster, kept.key), Phase::Recovered);
}

#[test]
fn an_answer_that_waited_while_its_member_was_banned_commits_nothing() {
    let mut cluster = Cluster::of(4);
    let view = cluster.view();
    let current = |shard: u32| {
        view.shards
            .get(shard as usize)
            .and_then(|shard| shard.current())
            .expect("an epoch")
            .clone()
    };
    // Two epochs: one to abandon, and one that its owners do not
    // sequence but two of them hold a copy of.
    let (given_up, kept) = (0..SHARDS)
        .flat_map(|a| (0..SHARDS).map(move |b| (a, b)))
        .map(|(a, b)| (current(a), current(b)))
        .find(|(given_up, kept)| given_up.replica(kept.sequencer.node).is_none())
        .expect("two such epochs among the shards");
    let name = (0..64)
        .map(|n| format!("q{n}"))
        .find(|name| shard_of(&queue(name), SHARDS) == kept.key.shard)
        .expect("a queue of the shard");
    let sequencer = kept.sequencer.node.0;
    let (first, second) = {
        let mut rest = kept
            .replicas
            .iter()
            .map(|member| member.node.0)
            .filter(|node| *node != sequencer);
        (
            rest.next().expect("a member"),
            rest.next().expect("another"),
        )
    };
    // A publish is stored by all three. The second member's answer
    // arrives, the first member's is still on its way.
    let token = cluster.submit(sequencer, &name, None);
    for outbound in cluster.core(sequencer).take_outbound() {
        cluster.carry(sequencer, outbound);
    }
    cluster.core(sequencer).poll();
    let mut held = Vec::new();
    for member in [first, second] {
        cluster.core(member).poll();
        for outbound in cluster.core(member).take_outbound() {
            if member == first {
                held.push(outbound);
            } else {
                cluster.carry(member, outbound);
            }
        }
    }
    assert_eq!(cluster.acked(sequencer, token), None);
    // The other epoch is given up, and with it the boots of both
    // members are banned. The sequencer has still to hear of it when the
    // first member's answer comes in.
    let abandon = Command::AbandonEpoch {
        request_id: [4; 16],
        by: ADMIN,
        key: given_up.key,
        sequencer: given_up.sequencer,
        members: given_up.replicas.clone(),
        waive_order: true,
        accept_loss: true,
        reason: "the rack burned".to_owned(),
    };
    let all: Vec<NodeId> = cluster.nodes().map(NodeId).collect();
    {
        let mut log = cluster.log.borrow_mut();
        assert!(log.registry.suspect(&all, given_up.sequencer.node));
        log.registry
            .propose(NodeId(sequencer), vec![abandon])
            .expect("a process that may propose");
        log.serve(NodeId(sequencer));
    }
    assert!(
        cluster
            .view()
            .is_banned(kept.replica(NodeId(first)).expect("a member"))
    );
    let mut answers = 0;
    for outbound in held {
        let Outbound::Reply { origin, message } = outbound else {
            continue;
        };
        let back = Origin {
            peer: cluster.peer_id(first),
            class: origin.class,
            dialed: true,
            link: origin.link,
        };
        cluster.core(sequencer).peer(back, message);
        answers += 1;
    }
    assert!(answers > 0, "the member answered");
    // The answer was taken in before the ban was known and is used after:
    // the publish is not acknowledged on it.
    let outcome = cluster.acked(sequencer, token);
    assert!(!matches!(outcome, Some(Ok(_))), "{outcome:?}");
}

#[test]
fn a_commit_is_seen_though_its_sequencer_dies_before_anybody_looks() {
    let mut cluster = Cluster::new();
    let (sequencer, _, _) = others(&cluster, "orders");
    let key = cluster
        .view()
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current)
        .expect("an epoch");
    cluster.submit(sequencer, "orders", None);
    // Every message is carried by hand, with no look at the nodes in
    // between: the stores go out, the members answer, and the answers
    // reach the sequencer, which commits. Then it dies.
    for _ in 0..3 {
        for node in cluster.nodes() {
            cluster.core(node).poll();
            for outbound in cluster.core(node).take_outbound() {
                cluster.carry(node, outbound);
            }
        }
    }
    cluster.crash(sequencer);
    // Nobody can ask the sequencer any more. It said so when it happened.
    cluster.observe();
    assert_eq!(
        cluster.commits.get(&key).map(|through| through.get()),
        Some(1)
    );
}

#[test]
#[should_panic(expected = "oracle: a record nobody sent was stored")]
fn the_oracle_sees_every_record_that_is_stored() {
    let mut cluster = Cluster::new();
    let (sequencer, _, _) = others(&cluster, "orders");
    // A publish that reaches a node behind the oracle's back. Its record
    // goes to a store, and no client is known to have sent it.
    let publish = Publish {
        queue: queue("orders"),
        msg_id: None,
        headers: Bytes::new(),
        payload: Bytes::from_static(b"from nowhere"),
        expected_generation: None,
        min_dedup_ms: None,
    };
    cluster.core(sequencer).publish(900, publish);
    cluster.settle();
}

// Each disk loses other records, some before its node starts and some while
// it runs. A read gives every record that some disk has, in batches that end
// early only in front of one that no disk has.
#[test]
fn a_read_ends_early_only_in_front_of_what_no_disk_has() {
    const RECORDS: usize = 10;
    for seed in 1..=20u64 {
        let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
        let mut cluster = Cluster::of(4);
        let sequencer = cluster.sequencer("orders").expect("an epoch");
        for _ in 0..RECORDS {
            cluster
                .publish(sequencer, "orders", None)
                .expect("acknowledged");
            // What is written together goes bad together.
            cluster.pass(1_000);
        }
        cluster.leave(sequencer, &mut BTreeMap::new());
        cluster.start(sequencer);
        cluster.pass(10_000);
        let holders: BTreeSet<u64> = {
            let view = cluster.view();
            let shard = view.shard(shard_of(&queue("orders"), SHARDS));
            let epoch = &shard.expect("the shard").epochs[0];
            assert_eq!(epoch.phase, Phase::Recovered);
            epoch.locations.iter().map(|copy| copy.node.0).collect()
        };
        // All of it goes bad at once, or one gets back from another what that
        // one loses only later.
        let mut left = BTreeSet::new();
        let down: Vec<u64> = holders
            .iter()
            .copied()
            .filter(|_| dice.roll(2) > 0)
            .collect();
        for node in &down {
            cluster.crash(*node);
        }
        for node in holders {
            let records = cluster.on_its_disk(node);
            assert_eq!(records.len(), RECORDS);
            for (nth, (file, at)) in records.iter().enumerate() {
                if dice.roll(2) == 0 {
                    left.insert(nth);
                    continue;
                }
                let disk = &cluster.members[node as usize - 1].disk;
                disk.corrupt(file, *at, 1).expect("a byte that is there");
            }
        }
        for node in down {
            cluster.start(node);
        }
        cluster.pass(10_000);
        let whole = (0..RECORDS).take_while(|nth| left.contains(nth)).count();
        for node in 1..=4 {
            for max_items in [100, 1 + dice.roll(4) as usize] {
                let mut start = ReadStart::Oldest;
                let mut got = Vec::new();
                while got.len() < whole {
                    let request = ReadRequest {
                        max_items: max_items as u32,
                        ..orders_from(start, 0)
                    };
                    cluster.core(node).read(7, request);
                    cluster.settle();
                    let batch = cluster.read_of(node, 7);
                    let more = (whole - got.len()).min(max_items);
                    assert_eq!(batch.items.len(), more, "seed {seed} at node {node}");
                    got.extend(delivered(&batch));
                    start = ReadStart::After(batch.next_after);
                }
                let all: Vec<String> = (1..=whole).map(|at| format!("1:{at}")).collect();
                assert_eq!(got, all, "seed {seed} at node {node}");
                cluster.core(node).read(7, orders_from(start, 0));
                cluster.settle();
                let ended = cluster.core(node).take_reads();
                let [(7, end)] = &ended[..] else {
                    panic!("seed {seed} at node {node}: {ended:?}");
                };
                match end {
                    Ok(batch) => assert!(whole == RECORDS && batch.items.is_empty()),
                    Err(error) => {
                        // It names the first one that no disk has.
                        assert_eq!(
                            (whole < RECORDS, error),
                            (true, &missed(1, whole as u64 + 1))
                        );
                    }
                }
            }
        }
    }
}

// Four nodes, with the members of the open epoch of the shard of "orders"
// and the node that has no part in it. The sequencer comes first.
fn with_an_outsider() -> (Cluster, Vec<u64>, u64) {
    let cluster = Cluster::of(4);
    let view = cluster.view();
    let epoch = view
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current())
        .expect("an epoch");
    let mut members: Vec<u64> = epoch.replicas.iter().map(|member| member.node.0).collect();
    members.sort_by_key(|node| *node != epoch.sequencer.node.0);
    let outsider = (1..=4).find(|node| !members.contains(node));
    (cluster, members, outsider.expect("a node without a copy"))
}

// Why a read of `orders` has nothing, if this is the first record of it that
// no node gave.
fn missed(epoch: u32, offset: u64) -> ReadError {
    let epoch = autobus_core::id::Epoch::new(epoch).expect("an epoch");
    let offset = Offset::new(offset).expect("an offset");
    ReadError::OutOfReach {
        shard: shard_of(&queue("orders"), SHARDS),
        from: Position::new(GENERATION, epoch, offset).expect("a record"),
    }
}

fn orders_from(start: ReadStart, wait_ms: u64) -> ReadRequest {
    ReadRequest {
        queue: queue("orders"),
        start,
        max_items: 100,
        max_bytes: 1 << 20,
        wait_ms,
    }
}

#[test]
fn a_node_without_a_copy_starts_at_the_tail_and_waits_for_what_comes() {
    let (mut cluster, members, outsider) = with_an_outsider();
    for _ in 0..2 {
        cluster
            .publish(members[0], "orders", None)
            .expect("acknowledged");
    }
    // From the tail: neither of the two that are there is new.
    let tail = orders_from(ReadStart::Tail, 10_000);
    cluster.core(outsider).read(8, tail);
    cluster.settle();
    for _ in 0..10 {
        cluster.pass(100);
    }
    assert!(cluster.core(outsider).take_reads().is_empty());
    // The next one is, and nobody but the sequencer can tell this node.
    cluster
        .publish(members[0], "orders", None)
        .expect("acknowledged");
    for _ in 0..3 {
        cluster.pass(100);
    }
    assert_eq!(delivered(&cluster.read_of(outsider, 8)), ["1:3"]);
    // A wait that brings nothing ends empty, at its time.
    cluster
        .core(outsider)
        .read(9, orders_from(ReadStart::Tail, 1_000));
    for _ in 0..12 {
        cluster.pass(100);
    }
    assert!(cluster.read_of(outsider, 9).items.is_empty());
}

#[test]
fn a_read_goes_to_the_next_holder_when_one_does_not_serve_it() {
    let (mut cluster, members, outsider) = with_an_outsider();
    cluster
        .publish(members[0], "orders", None)
        .expect("acknowledged");
    cluster.pass(25);
    // The page requests of the first try are lost on the way. Each holder
    // has its time to answer, and then another is asked.
    cluster.lost.insert("Fetch");
    cluster
        .core(outsider)
        .read(8, orders_from(ReadStart::Oldest, 0));
    cluster.settle();
    assert!(cluster.core(outsider).take_reads().is_empty());
    cluster.lost.clear();
    cluster.pass(2_000);
    assert_eq!(delivered(&cluster.read_of(outsider, 8)), ["1:1"]);
    // One that cannot be reached at all is passed over at once.
    cluster.cut(outsider, members[0]);
    cluster.cut(outsider, members[1]);
    let view = cluster.view();
    let key = view
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current)
        .expect("an epoch");
    // The commit it asks the sequencer for is all it lacks then.
    cluster
        .core(outsider)
        .read(9, orders_from(ReadStart::Oldest, 0));
    cluster.settle();
    let asked = cluster.core(outsider).asked_commit();
    let report = CommitReport {
        key,
        sequencer: view.epoch(key).expect("known").sequencer,
        committed: Offset::new(1).expect("offset"),
    };
    let origin = Origin {
        peer: cluster.peer_id(members[0]),
        class: LinkClass::Data,
        dialed: true,
        link: 9_000,
    };
    let answer = Commits {
        id: asked.expect("a question"),
        report: Some(report),
    };
    cluster
        .core(outsider)
        .peer(origin, PeerMessage::Commits(answer));
    cluster.settle();
    assert_eq!(delivered(&cluster.read_of(outsider, 9)), ["1:1"]);
}

#[test]
fn a_node_that_leaves_among_healthy_ones_hands_over_in_one_step() {
    for count in 3..=6 {
        let mut cluster = Cluster::strict(count);
        let old = cluster.sequencer("orders").expect("an epoch");
        let view = cluster.view();
        let shard = shard_of(&queue("orders"), SHARDS);
        let key = view.shard(shard).and_then(|shard| shard.current);
        let key = key.expect("an epoch");
        cluster.publish(old, "orders", None).expect("acknowledged");
        cluster.pass(25);
        cluster.core(old).stop();
        cluster.settle();
        // Whoever hears of it first asks the others before they have. They
        // are asked again in time, and nothing has to be copied or checked.
        for _ in 0..3 {
            cluster.pass(50);
        }
        let epoch = cluster.view().epoch(key).expect("known").clone();
        assert_eq!(epoch.phase, Phase::Recovered, "{count} nodes");
        let checked = cluster.carried.iter().filter(|kind| **kind == "Verify");
        assert_eq!(checked.count(), 0, "{count} nodes");
        assert!(!cluster.proposed().contains(&"Decided"), "{count} nodes");
    }
}

#[test]
fn another_node_makes_the_copies_of_one_that_never_returns() {
    let mut cluster = Cluster::strict(4);
    let old = cluster.sequencer("orders").expect("an epoch");
    for _ in 0..3 {
        cluster.publish(old, "orders", None).expect("acknowledged");
    }
    let key = cluster
        .view()
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current)
        .expect("an epoch");
    cluster.crash(old);
    for _ in 0..9 {
        cluster.pass(1_000);
    }
    // The node is gone for good, and its epoch is recovered all the same,
    // with as many copies as it had: the node that had no part in it holds
    // one now.
    let view = cluster.view();
    let epoch = view.epoch(key).expect("known");
    assert_eq!(epoch.phase, Phase::Recovered);
    let spare = (1..=4)
        .find(|node| epoch.replica(NodeId(*node)).is_none())
        .expect("a node that had no part in it");
    let held: BTreeSet<u64> = epoch
        .locations
        .iter()
        .filter(|copy| copy.range.last().get() == 3)
        .map(|copy| copy.node.0)
        .collect();
    assert!(held.contains(&spare), "{:?}", epoch.locations);
    assert!(held.len() >= 3, "{:?}", epoch.locations);
    // Nothing that was acknowledged waits for it, on any node.
    let acked = cluster.publish(spare, "orders", None);
    assert_eq!(acked, Ok((2, 1, false)));
    cluster.pass(25);
    for node in (1..=4).filter(|node| *node != old) {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1", "1:2", "1:3", "2:1"],
            "at node {node}"
        );
    }
}

#[test]
fn a_member_that_comes_back_with_its_records_goes_on_record() {
    // It was only cut off and never restarted, or its process ended.
    for crashes in [false, true] {
        let mut cluster = Cluster::strict(4);
        let old = cluster.sequencer("orders").expect("an epoch");
        for _ in 0..3 {
            cluster.publish(old, "orders", None).expect("acknowledged");
        }
        let shard = shard_of(&queue("orders"), SHARDS);
        let epoch = |cluster: &Cluster| {
            let view = cluster.view();
            (*view.shard(shard).expect("known").epochs[0]).clone()
        };
        let away = epoch(&cluster)
            .replicas
            .iter()
            .map(|member| member.node.0)
            .find(|node| *node != old)
            .expect("another member");
        let others: Vec<u64> = cluster.nodes().filter(|node| *node != away).collect();
        // Before it has said that the records are on its disk.
        for other in &others {
            cluster.cut(away, *other);
        }
        if crashes {
            cluster.pass(1_000);
            cluster.crash(away);
        }
        for _ in 0..20 {
            cluster.pass(1_000);
        }
        // It is recovered without it: nobody is waited for that is not
        // needed, and nobody knows what the member has.
        let listed = |cluster: &Cluster| {
            let epoch = epoch(cluster);
            assert_eq!(epoch.phase, Phase::Recovered, "{crashes}");
            let own = epoch.locations.iter().filter(|copy| copy.node.0 == away);
            own.map(|copy| (copy.range.first().get(), copy.range.last().get()))
                .collect::<Vec<_>>()
        };
        assert_eq!(listed(&cluster), [], "{crashes}");
        let told = |cluster: &Cluster| {
            let log = cluster.log.borrow();
            let told = log.applied.iter().filter_map(|(command, outcome)| {
                matches!(command, Command::Repaired { .. }).then_some(outcome.is_ok())
            });
            told.collect::<Vec<_>>()
        };
        let before = told(&cluster).len();
        for other in &others {
            cluster.heal(away, *other);
        }
        if crashes {
            cluster.start(away);
        }
        for _ in 0..5 {
            cluster.pass(1_000);
        }
        assert_eq!(listed(&cluster), [(1, 3)], "{crashes}");
        // Each epoch it was away for is told once, and after another start
        // there is nothing left to tell.
        let after = told(&cluster);
        assert!(after[before..].iter().all(|taken| *taken), "{after:?}");
        assert!(after.len() - before <= SHARDS as usize, "{after:?}");
        cluster.crash(away);
        cluster.start(away);
        for _ in 0..20 {
            cluster.pass(1_000);
        }
        let own = told(&cluster).len();
        assert_eq!(own, after.len(), "{crashes}");
    }
}

#[test]
fn every_store_knows_what_to_keep_while_an_epoch_is_not_recovered() {
    let mut cluster = Cluster::strict(4);
    let old = cluster.sequencer("orders").expect("an epoch");
    cluster.publish(old, "orders", None).expect("acknowledged");
    let shard = shard_of(&queue("orders"), SHARDS);
    let current = |cluster: &Cluster| cluster.view().shard(shard).and_then(|shard| shard.current);
    let first = current(&cluster).expect("an epoch");
    // The sequencer dies, and nobody gets to check a copy: the epoch has
    // an end and stays unrecovered.
    cluster.lost.insert("Verify");
    cluster.crash(old);
    for _ in 0..8 {
        cluster.pass(1_000);
    }
    let second = current(&cluster).expect("the next epoch");
    assert_ne!(first, second);
    let left: Vec<u64> = (1..=4).filter(|node| *node != old).collect();
    for node in &left {
        let told = cluster.core(*node).store_mut().pins.last().cloned();
        let (unresolved, capped) = told.expect("it was told");
        assert!(unresolved.contains(&first), "node {node}: {unresolved:?}");
        assert!(capped.contains(&second), "node {node}: {capped:?}");
        assert!(!capped.contains(&first), "node {node}: {capped:?}");
    }
    // Once it is recovered nothing of it is kept for its sake.
    cluster.lost.clear();
    for _ in 0..40 {
        cluster.pass(1_000);
    }
    for node in &left {
        let told = cluster.core(*node).store_mut().pins.last().cloned();
        assert_eq!(told, Some((Vec::new(), Vec::new())), "node {node}");
    }
}

#[test]
fn an_epoch_is_kept_for_as_long_as_one_before_it_is_not_recovered() {
    let mut view = (*Cluster::of(3).view()).clone();
    let shard = Arc::make_mut(&mut view.shards[0]);
    let one = shard.epochs[0].clone();
    let phases = [
        Phase::Recovered,
        Phase::Decided,
        Phase::Recovered,
        Phase::Closing,
        Phase::Open,
    ];
    shard.epochs = (1..)
        .zip(phases)
        .map(|(number, phase)| {
            let mut epoch = (*one).clone();
            epoch.key.epoch = Epoch::new(number).expect("a number");
            epoch.phase = phase;
            Arc::new(epoch)
        })
        .collect();
    let numbers = |keys: Vec<EpochKey>| {
        let ours = keys.into_iter().filter(|key| key.shard == one.key.shard);
        ours.map(|key| key.epoch.get()).collect::<Vec<_>>()
    };
    let (unresolved, capped) = pin_sets(&view);
    assert_eq!(numbers(unresolved), [2, 4]);
    assert_eq!(numbers(capped), [3, 4, 5]);
}

#[test]
fn a_node_that_is_behind_catches_up_before_it_turns_a_cursor_away() {
    let mut cluster = Cluster::of(4);
    let old = cluster.sequencer("orders").expect("an epoch");
    let behind = (1..=4)
        .rev()
        .find(|node| *node != old)
        .expect("another node");
    // One node hears nothing while the sequencer leaves and the shard gets
    // its next epoch.
    let parked = cluster.members[behind as usize - 1].core.take();
    cluster.core(old).stop();
    cluster.settle();
    let view = cluster.view();
    let next = view
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current)
        .expect("the next epoch");
    assert_eq!(next.epoch.get(), 2);
    cluster.members[behind as usize - 1].core = parked;
    // A client brings it a cursor of that epoch, from a node that is up to
    // date.
    let cursor = |epoch| Cursor::At {
        generation: next.generation,
        epoch,
        offset: Offset::ZERO,
    };
    let after = |epoch| orders_from(ReadStart::After(cursor(epoch)), 0);
    cluster.core(behind).read(8, after(next.epoch));
    assert!(
        cluster.core(behind).take_reads().is_empty(),
        "it asks first"
    );
    cluster.settle();
    for _ in 0..3 {
        cluster.pass(1_000);
    }
    assert!(cluster.read_of(behind, 8).items.is_empty());
    // One that nobody gave out is turned away, now that it is known.
    let never = Epoch::new(99).expect("an epoch");
    cluster.core(behind).read(9, after(never));
    cluster.settle();
    let reads = cluster.core(behind).take_reads();
    assert_eq!(reads, [(9, Err(ReadError::InvalidCursor))]);
}

#[test]
fn a_cursor_that_nobody_can_check_is_not_called_wrong() {
    let mut cluster = Cluster::strict(4);
    let view = cluster.view();
    let key = view
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current)
        .expect("an epoch");
    // The node has just lost touch with everybody, and does not know yet.
    for other in 1..=3 {
        cluster.cut(4, other);
    }
    let cursor = Cursor::At {
        generation: key.generation,
        epoch: Epoch::new(2).expect("an epoch"),
        offset: Offset::ZERO,
    };
    cluster
        .core(4)
        .read(8, orders_from(ReadStart::After(cursor), 0));
    for _ in 0..12 {
        cluster.pass(1_000);
    }
    let reads = cluster.core(4).take_reads();
    assert_eq!(reads, [(8, Err(ReadError::Unavailable))]);
}

#[test]
fn a_node_that_reaches_no_majority_serves_nobody_until_it_does() {
    let mut cluster = Cluster::strict(4);
    let alone = cluster.sequencer("orders").expect("an epoch");
    cluster
        .publish(alone, "orders", None)
        .expect("acknowledged");
    let others: Vec<u64> = (1..=4).filter(|node| *node != alone).collect();
    for other in &others {
        cluster.cut(alone, *other);
    }
    // What it takes now it cannot have stored by the others.
    let token = cluster.submit(alone, "orders", None);
    for _ in 0..9 {
        cluster.pass(1_000);
    }
    let outcome = cluster.acked(alone, token);
    assert!(!matches!(outcome, Some(Ok(_))), "{outcome:?}");
    // It says itself that it is out of touch, and serves no read, while
    // the others go on.
    assert!(!cluster.core(alone).is_ready());
    cluster
        .core(alone)
        .read(8, orders_from(ReadStart::Oldest, 0));
    cluster.settle();
    let reads = cluster.core(alone).take_reads();
    assert_eq!(reads, [(8, Err(ReadError::Unavailable))]);
    cluster
        .publish(others[0], "orders", None)
        .expect("acknowledged");
    for other in &others {
        cluster.heal(alone, *other);
    }
    for _ in 0..5 {
        cluster.pass(1_000);
    }
    assert!(cluster.core(alone).is_ready());
    let back = cluster.read(alone, "orders");
    assert_eq!(back, cluster.read(others[0], "orders"));
    assert!(back.len() >= 2, "{back:?}");
}

// Three records that every member has on disk and no longer in memory.
fn with_records_on_disk() -> (Cluster, Vec<u64>, u64) {
    let (mut cluster, members, outsider) = with_an_outsider();
    for _ in 0..3 {
        cluster
            .publish(members[0], "orders", None)
            .expect("acknowledged");
    }
    for _ in 0..3 {
        cluster.pass(1_000);
    }
    (cluster, members, outsider)
}

// Reads the queue at `node` and returns how many ms that takes.
fn time_to_read(cluster: &mut Cluster, node: u64) -> u64 {
    let request = orders_from(ReadStart::Oldest, 0);
    cluster.core(node).read(8, request);
    cluster.settle();
    for waited in 0..100 {
        let ended = cluster.core(node).take_reads().pop();
        if let Some((_, result)) = ended {
            let batch = result.expect("somebody has it");
            assert_eq!(delivered(&batch), ["1:1", "1:2", "1:3"]);
            return 100 * waited;
        }
        cluster.pass(100);
    }
    panic!("the read at node {node} does not end");
}

#[test]
fn a_slow_disk_costs_one_read_its_time_and_not_every_one() {
    // At a node without a copy the sequencer is asked first, and at a member
    // its own store.
    for own in [false, true] {
        let (mut cluster, members, outsider) = with_records_on_disk();
        let (slow, reader) = match own {
            true => (members[1], members[1]),
            false => (members[0], outsider),
        };
        cluster.core(slow).store_mut().hold = true;
        assert_eq!(time_to_read(&mut cluster, reader), 2_000, "own: {own}");
        // From now on others are asked first.
        for _ in 0..5 {
            assert_eq!(time_to_read(&mut cluster, reader), 0, "own: {own}");
        }
        // After a while one read looks whether that has changed.
        for _ in 0..30 {
            cluster.pass(1_000);
        }
        assert_eq!(time_to_read(&mut cluster, reader), 2_000, "own: {own}");
        // What it was asked for comes now, and nobody waits for it.
        cluster.core(slow).store_mut().hold = false;
        for _ in 0..30 {
            cluster.pass(1_000);
        }
        assert_eq!(time_to_read(&mut cluster, reader), 0, "own: {own}");
        // It was asked first again, or this would go elsewhere at once.
        cluster.core(slow).store_mut().hold = true;
        assert_eq!(time_to_read(&mut cluster, reader), 2_000, "own: {own}");
    }
}

#[test]
fn the_last_copy_has_more_time_if_it_is_known_to_be_slow() {
    let (mut cluster, members, outsider) = with_records_on_disk();
    for other in &members[1..] {
        cluster.cut(outsider, *other);
    }
    let request = || orders_from(ReadStart::Oldest, 0);
    // The disk takes three seconds for a page.
    for is_served in [false, true] {
        cluster.core(members[0]).store_mut().hold = true;
        cluster.core(outsider).read(8, request());
        cluster.settle();
        for _ in 0..3 {
            cluster.pass(1_000);
        }
        cluster.core(members[0]).store_mut().hold = false;
        cluster.pass(100);
        let ended = cluster.core(outsider).take_reads().pop();
        let (_, result) = ended.expect("the read ends");
        let served = result.map(|batch| delivered(&batch));
        assert_eq!(served.is_ok_and(|items| items.len() == 3), is_served);
    }
}

#[test]
fn the_last_one_asked_has_the_time_that_a_disk_needs() {
    let (mut cluster, members, _) = with_records_on_disk();
    let reader = members[1];
    for member in &members {
        cluster.core(*member).store_mut().hold = true;
    }
    // The own disk is asked first, and has as long as anybody waits for it.
    let asked = cluster.clock.now().as_nanos();
    cluster
        .core(reader)
        .read(8, orders_from(ReadStart::Oldest, 0));
    cluster.settle();
    let until = cluster.core(reader).store_mut().read_until;
    assert_eq!(until.as_nanos() - asked, 2_000_000_000);
    // After two seconds the next one is asked, and after two more the last.
    // That one takes three.
    for _ in 0..7 {
        assert_eq!(cluster.core(reader).take_reads(), []);
        cluster.pass(1_000);
    }
    let (_, last) = cluster.core(reader).asked_page().expect("asks the last");
    cluster.core(last.0).store_mut().hold = false;
    cluster.pass(100);
    let (_, result) = cluster.core(reader).take_reads().remove(0);
    let batch = result.expect("the last one has it");
    assert_eq!(delivered(&batch), ["1:1", "1:2", "1:3"]);
}

#[test]
fn the_first_one_asked_has_that_time_too_if_all_are_known_to_be_slow() {
    let (mut cluster, members, outsider) = with_records_on_disk();
    let held = |cluster: &mut Cluster, hold: bool| {
        for member in &members {
            cluster.core(*member).store_mut().hold = hold;
        }
    };
    let ask = |cluster: &mut Cluster| {
        cluster
            .core(outsider)
            .read(8, orders_from(ReadStart::Oldest, 0));
        cluster.settle();
    };
    held(&mut cluster, true);
    ask(&mut cluster);
    for _ in 0..10 {
        cluster.pass(1_000);
    }
    let (_, result) = cluster.core(outsider).take_reads().remove(0);
    assert_eq!(result, Err(missed(1, 1)));
    // Now nobody is better than another, and whoever is asked first gets on
    // with it. If the read went elsewhere, each of them would do it over.
    ask(&mut cluster);
    let first = cluster.core(outsider).asked_page().expect("a request");
    for _ in 0..4 {
        cluster.pass(1_000);
        assert_eq!(cluster.core(outsider).asked_page(), Some(first));
    }
    held(&mut cluster, false);
    cluster.pass(100);
    let (_, result) = cluster.core(outsider).take_reads().remove(0);
    let batch = result.expect("the first one has it");
    assert_eq!(delivered(&batch), ["1:1", "1:2", "1:3"]);
}

#[test]
fn a_link_that_goes_down_says_nothing_about_the_disk_behind_it() {
    let (mut cluster, members, outsider) = with_records_on_disk();
    for member in &members {
        cluster.core(*member).store_mut().hold = true;
    }
    let read = |cluster: &mut Cluster| {
        cluster
            .core(outsider)
            .read(8, orders_from(ReadStart::Oldest, 0));
        cluster.settle();
        cluster.core(outsider).asked_page().expect("a request").1
    };
    read(&mut cluster);
    // The first two are slow, and three seconds after the last was asked its
    // link breaks.
    for _ in 0..7 {
        cluster.pass(1_000);
    }
    let (_, last) = cluster.core(outsider).asked_page().expect("a request");
    cluster.cut(outsider, last.0);
    cluster.settle();
    let (_, result) = cluster.core(outsider).take_reads().remove(0);
    assert_eq!(result, Err(missed(1, 1)));
    // It is the first to be asked once it is back.
    cluster.heal(outsider, last.0);
    cluster.pass(100);
    assert_eq!(read(&mut cluster), last);
}

#[test]
fn a_node_without_a_copy_serves_what_was_acknowledged_a_moment_ago() {
    let (mut cluster, members, outsider) = with_an_outsider();
    cluster
        .publish(members[0], "orders", None)
        .expect("acknowledged");
    // No time has passed: only the sequencer knows that it is committed,
    // and its own replica not even that.
    assert_eq!(cluster.read(outsider, "orders"), ["1:1"]);
}

#[test]
fn a_page_that_is_no_answer_is_not_taken() {
    let (mut cluster, members, outsider) = with_an_outsider();
    let shard = shard_of(&queue("orders"), SHARDS);
    let other = (0..64)
        .map(|n| format!("other-{n}"))
        .find(|name| shard_of(&queue(name), SHARDS) == shard)
        .expect("another queue of the shard");
    cluster
        .publish(members[0], &other, None)
        .expect("acknowledged");
    cluster
        .publish(members[0], "orders", None)
        .expect("acknowledged");
    cluster.pass(25);
    let foreign = cluster.read_whole(members[0], &other).items.remove(0);
    let ReadItem::Record(foreign) = foreign else {
        panic!("expected a record, got {foreign:?}");
    };
    // The request for a page goes out, and is answered with a record of
    // the other queue.
    cluster.lost.insert("Fetch");
    cluster
        .core(outsider)
        .read(8, orders_from(ReadStart::Oldest, 0));
    cluster.settle();
    cluster.lost.clear();
    let (id, holder) = cluster.core(outsider).asked_page().expect("a request");
    let view = cluster.view();
    let key = view
        .shard(shard)
        .and_then(|shard| shard.current)
        .expect("an epoch");
    let to = view.epoch(key).and_then(|epoch| epoch.replica(holder));
    let offset = |value| Offset::new(value).expect("offset");
    let call = RangeCall {
        id,
        to: to.expect("a member"),
        key,
        required_slot: Slot(1),
        decision: None,
        range: OffsetRange::new(offset(1), offset(2)).expect("a range"),
        timeout_ms: 1_000,
    };
    let page = ReadPage {
        items: ReadItems::Records(vec![foreign]),
        scanned_through: offset(2),
    };
    let origin = Origin {
        peer: cluster.peer_id(holder.0),
        class: LinkClass::Bulk,
        dialed: true,
        link: 9_000,
    };
    let reply = Reply::Range(Box::new(RangeReply {
        call,
        result: Ok(RangeDone::Page(page)),
    }));
    cluster
        .core(outsider)
        .peer(origin, PeerMessage::Reply(reply));
    cluster.settle();
    // Another holder has the right one.
    assert_eq!(delivered(&cluster.read_of(outsider, 8)), ["1:2"]);
}

#[test]
fn a_read_that_nobody_can_serve_is_unavailable_and_not_empty() {
    let (mut cluster, members, outsider) = with_an_outsider();
    cluster
        .publish(members[0], "orders", None)
        .expect("acknowledged");
    cluster.pass(25);
    // Nobody answers a request for a page. Every holder is asked once, the
    // first two for two seconds each and the last one for five.
    cluster.lost.insert("Fetch");
    cluster
        .core(outsider)
        .read(8, orders_from(ReadStart::Oldest, 0));
    // It hears what is committed first.
    cluster.settle();
    for _ in 0..9 {
        assert_eq!(cluster.core(outsider).take_reads(), []);
        cluster.pass(1_000);
    }
    let reads = cluster.core(outsider).take_reads();
    assert_eq!(reads, [(8, Err(missed(1, 1)))]);
    // Nor does the sequencer say what is committed.
    cluster.lost.clear();
    for member in &members {
        cluster.cut(outsider, *member);
    }
    cluster
        .core(outsider)
        .read(9, orders_from(ReadStart::Tail, 0));
    for _ in 0..6 {
        cluster.pass(1_000);
    }
    let reads = cluster.core(outsider).take_reads();
    assert_eq!(reads, [(9, Err(ReadError::Unavailable))]);
}

#[test]
fn only_the_sequencer_says_what_it_has_committed() {
    let (mut cluster, members, outsider) = with_an_outsider();
    cluster.cut(outsider, members[0]);
    cluster
        .core(outsider)
        .read(8, orders_from(ReadStart::Oldest, 0));
    cluster.settle();
    let view = cluster.view();
    let epoch = view
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current())
        .expect("an epoch");
    let id = cluster.core(outsider).asked_commit().expect("a question");
    // Another member says it in the sequencer's name.
    let origin = Origin {
        peer: cluster.peer_id(members[1]),
        class: LinkClass::Data,
        dialed: true,
        link: 9_000,
    };
    let report = CommitReport {
        key: epoch.key,
        sequencer: epoch.sequencer,
        committed: Offset::ZERO,
    };
    let said = Commits {
        id,
        report: Some(report),
    };
    cluster
        .core(outsider)
        .peer(origin, PeerMessage::Commits(said));
    cluster.settle();
    assert!(cluster.core(outsider).take_reads().is_empty());
}

#[test]
fn a_parked_read_asks_for_a_stretch_once_whatever_is_said_meanwhile() {
    let (mut cluster, members, outsider) = with_an_outsider();
    cluster
        .core(outsider)
        .read(8, orders_from(ReadStart::Tail, 10_000));
    cluster.settle();
    cluster.lost.insert("Fetch");
    let fetches = |cluster: &Cluster| {
        let fetches = cluster.carried.iter().filter(|kind| **kind == "Fetch");
        fetches.count()
    };
    let before = fetches(&cluster);
    cluster
        .publish(members[0], "orders", None)
        .expect("acknowledged");
    cluster.pass_until(100, 1_000, "a fetch", |cluster| fetches(cluster) > before);
    let asked = cluster.core(outsider).asked_commit().expect("a question");
    let view = cluster.view();
    let epoch = view
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current())
        .expect("an epoch");
    let origin = Origin {
        peer: cluster.peer_id(members[0]),
        class: LinkClass::Data,
        dialed: true,
        link: 9_000,
    };
    let offset = |n| Offset::new(n).expect("an offset");
    for committed in [offset(1), offset(2), Offset::ZERO] {
        let report = CommitReport {
            key: epoch.key,
            sequencer: epoch.sequencer,
            committed,
        };
        let said = Commits {
            id: asked,
            report: Some(report),
        };
        cluster
            .core(outsider)
            .peer(origin, PeerMessage::Commits(said));
        cluster.settle();
        assert_eq!(fetches(&cluster), before + 1, "told of {committed:?}");
    }
}

#[test]
fn a_read_is_judged_by_what_its_node_knew_when_it_ended() {
    let mut cluster = Cluster::new();
    let (sequencer, _, _) = others(&cluster, "orders");
    let whole = |wait_ms| ReadRequest {
        queue: queue("orders"),
        start: ReadStart::Oldest,
        max_items: 100,
        max_bytes: 1 << 20,
        wait_ms,
    };
    cluster
        .publish(sequencer, "orders", None)
        .expect("acknowledged");
    cluster.core(sequencer).read(5, whole(0));
    // Its answer lies there while another record is committed. It had all
    // there was when it was given.
    cluster
        .publish(sequencer, "orders", None)
        .expect("acknowledged");
    assert_eq!(delivered(&cluster.read_of(sequencer, 5)), ["1:1"]);
    assert_eq!(cluster.whole_reads, 1);
}

// Has the oracle look at one more thing that a node is said to have done.
fn says(cluster: &mut Cluster, traced: Traced) {
    cluster.observe();
    cluster.trace.lock().expect("not poisoned").push(traced);
    cluster.observe();
}

#[test]
#[should_panic(expected = "oracle: read stopped before the release tip")]
fn a_read_of_the_sequencer_that_leaves_something_out_is_refused() {
    let mut cluster = Cluster::new();
    let (sequencer, _, _) = others(&cluster, "orders");
    let mut batch = {
        cluster
            .publish(sequencer, "orders", None)
            .expect("acknowledged");
        cluster.read_whole(sequencer, "orders")
    };
    batch.items.clear();
    let view = cluster.view();
    let request = ReadRequest {
        queue: queue("orders"),
        start: ReadStart::Oldest,
        max_items: 100,
        max_bytes: 1 << 20,
        wait_ms: 0,
    };
    says(
        &mut cluster,
        Traced::Read {
            request,
            trim: (None, 0),
            batch,
            view,
            sequences: true,
            short: false,
        },
    );
}

#[test]
#[should_panic(expected = "without the word of")]
fn a_commit_that_a_member_never_vouched_for_is_refused() {
    let mut cluster = Cluster::new();
    let (sequencer, _, _) = others(&cluster, "orders");
    // The record is with the sequencer's own store and on its way to the
    // others, who have not answered.
    cluster.submit(sequencer, "orders", None);
    let key = cluster
        .view()
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current)
        .expect("an epoch");
    says(
        &mut cluster,
        Traced::Committed {
            key,
            through: Offset::new(1).expect("offset"),
            now: MonoTime::ZERO,
        },
    );
}

#[test]
#[should_panic(expected = "does not point at the latest surviving append")]
fn a_duplicate_is_judged_where_its_sequencer_calls_it_one() {
    let mut cluster = Cluster::new();
    let (sequencer, _, _) = others(&cluster, "orders");
    // A record that is on its way to the members is in no log yet, and
    // nothing is a duplicate of it.
    cluster.submit(sequencer, "orders", Some("m"));
    let view = cluster.view();
    let key = view
        .shard(shard_of(&queue("orders"), SHARDS))
        .and_then(|shard| shard.current)
        .expect("an epoch");
    let position = Position::new(key.generation, key.epoch, Offset::new(1).expect("offset"));
    let ack = PublishAck {
        shard: key.shard,
        position: position.expect("a position"),
        duplicate: true,
    };
    says(
        &mut cluster,
        Traced::Duplicate {
            by: key,
            ack,
            view,
            now: MonoTime::ZERO,
        },
    );
}

#[test]
#[should_panic(expected = "oracle: read passed")]
fn the_oracle_judges_what_a_node_serves() {
    let mut cluster = Cluster::new();
    let (sequencer, _, _) = others(&cluster, "orders");
    for _ in 0..2 {
        cluster
            .publish(sequencer, "orders", None)
            .expect("acknowledged");
    }
    let mut batch = cluster.read_whole(sequencer, "orders");
    assert_eq!(batch.items.len(), 2);
    // The same records the other way round are no prefix of what is
    // released.
    batch.items.reverse();
    cluster.judge("orders", &batch);
}

#[test]
fn the_checks_of_a_schedule_refuse_a_history_that_is_wrong() {
    let served = |history: &History, ack: &PublishAck| {
        history.batch.items.iter().any(
            |item| matches!(item, ReadItem::Record(record) if record.position() == ack.position),
        )
    };
    // A schedule that lost nothing, in which a publish was a duplicate of
    // a record that is served.
    let duplicate_in = |history: &History| {
        history
            .seen
            .iter()
            .find_map(|(token, outcome)| match outcome {
                Seen::Acked(ack, _) if ack.duplicate && served(history, ack) => Some(*token),
                _ => None,
            })
    };
    let history = (1..=100)
        .map(|seed| run_schedule(seed).1)
        .find(|history| {
            let whole = history
                .batch
                .items
                .iter()
                .all(|item| matches!(item, ReadItem::Record(_)));
            whole && duplicate_in(history).is_some()
        })
        .expect("a schedule with a duplicate");
    let duplicate = duplicate_in(&history).expect("found above");
    // Two more publishes of it: both acknowledged as new and served.
    let taken: Vec<u64> = history
        .seen
        .iter()
        .filter(|(token, outcome)| {
            **token != history.last
                && matches!(outcome, Seen::Acked(ack, _) if !ack.duplicate && served(&history, ack))
        })
        .map(|(token, _)| *token)
        .take(2)
        .collect();
    let [one, other] = taken[..] else {
        panic!("expected two acknowledged publishes, got {taken:?}");
    };
    let ack_of = |history: &History, token: u64| match history.seen[&token] {
        Seen::Acked(ack, _) => ack,
        ref outcome => panic!("publish {token} ended as {outcome:?}"),
    };
    let told = |history: &mut History, token: u64, change: &dyn Fn(&mut PublishAck)| {
        let Some(Seen::Acked(ack, _)) = history.seen.get_mut(&token) else {
            panic!("publish {token} was not acknowledged");
        };
        change(ack);
    };
    let at = |history: &History, token: u64| {
        let position = ack_of(history, token).position;
        history
            .batch
            .items
            .iter()
            .position(
                |item| matches!(item, ReadItem::Record(record) if record.position() == position),
            )
            .expect("served")
    };
    let refuses = |what: &str, change: &dyn Fn(&mut History)| {
        let mut wrong = history.clone();
        change(&mut wrong);
        let caught = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            check_served(0, &wrong);
        }));
        assert!(caught.is_err(), "the checks accept {what}");
    };
    check_served(0, &history);
    refuses("a duplicate of a publish without a message ID", &|wrong| {
        let last = wrong.last;
        told(wrong, last, &|ack| ack.duplicate = true);
    });
    refuses(
        "a duplicate of a record with another message ID",
        &|wrong| {
            let elsewhere = ack_of(wrong, wrong.last).position;
            told(wrong, duplicate, &|ack| ack.position = elsewhere);
        },
    );
    refuses("an acknowledged publish that is not served", &|wrong| {
        let gone = at(wrong, one);
        wrong.batch.items.remove(gone);
    });
    refuses(
        "a gap in place of a publish the registry did not lose",
        &|wrong| {
            let gone = at(wrong, one);
            wrong.batch.items[gone] = ReadItem::Gap(Gap {
                kind: GapKind::Loss,
                next_after: ack_of(wrong, one).position.cursor(),
                reason: None,
            });
        },
    );
    refuses("the publish made at rest not being served", &|wrong| {
        let gone = at(wrong, wrong.last);
        wrong.batch.items.remove(gone);
    });
    refuses("a record served twice", &|wrong| {
        let again = wrong.batch.items[at(wrong, one)].clone();
        wrong.batch.items.push(again);
    });
    refuses("a trim nobody asked for", &|wrong| {
        wrong.batch.items.push(ReadItem::Gap(Gap {
            kind: GapKind::Trimmed,
            next_after: wrong.batch.next_after,
            reason: None,
        }));
    });
    refuses("a refused publish that is served", &|wrong| {
        wrong
            .seen
            .insert(one, Seen::Refused(PublishError::ShardUnavailable));
    });
    refuses("a record away from where it was acknowledged", &|wrong| {
        let elsewhere = ack_of(wrong, other).position;
        told(wrong, one, &|ack| ack.position = elsewhere);
    });
    refuses("an acknowledgement for another shard", &|wrong| {
        told(wrong, one, &|ack| ack.shard.0 ^= 1);
    });
    refuses("a record nobody sent", &|wrong| {
        wrong.sent.remove(&one);
    });
}

#[test]
fn random_schedules_of_three_nodes_lose_nothing_they_acknowledged() {
    random_schedules(3, 40, Setting::default());
}

// With a fourth node every shard has one that holds nothing of it, and
// epochs of a shard end up on different nodes.
#[test]
fn random_schedules_of_four_nodes_lose_nothing_they_acknowledged() {
    random_schedules(4, 20, Setting::default());
}

// The registry decides only for those who reach a majority of the voters,
// and a node that is silent for too long is taken down and its epochs are
// closed without it.
#[test]
fn random_schedules_under_a_majority_lose_nothing_they_acknowledged() {
    let setting = Setting {
        strict: true,
        ..Setting::default()
    };
    random_schedules(4, 20, setting);
}

// One node has a disk that loses a record whenever the node crashes. The
// others have what it lacks, or the loss is told.
#[test]
fn random_schedules_with_a_bad_disk_lose_nothing_they_acknowledged() {
    let setting = Setting {
        strict: true,
        damage: true,
        ..Setting::default()
    };
    random_schedules(4, 20, setting);
}

// Every node has such a disk, and they can lose the same records one after the
// other. What one lost is copied again before the last one that has it loses
// it too, or that one never does.
#[test]
fn random_schedules_of_three_nodes_with_bad_disks_lose_nothing_they_acknowledged() {
    let setting = Setting {
        strict: true,
        all_bad: true,
        ..Setting::default()
    };
    random_schedules(3, 20, setting);
}

#[test]
fn random_schedules_of_four_nodes_with_bad_disks_lose_nothing_they_acknowledged() {
    let setting = Setting {
        strict: true,
        all_bad: true,
        ..Setting::default()
    };
    random_schedules(4, 20, setting);
}

// And an operator takes nodes away, but never the last one that surely has a
// record.
#[test]
fn random_schedules_with_bad_disks_everywhere_and_an_operator_lose_nothing_they_acknowledged() {
    let setting = Setting {
        strict: true,
        all_bad: true,
        moves: true,
        ..Setting::default()
    };
    random_schedules(5, 20, setting);
}

// The power goes for every node at once, and with it what no disk had yet.
// Epochs end without a member that closed them in order, which a schedule
// that takes one node at a time hardly ever sees.
#[test]
fn random_schedules_with_power_cuts_lose_only_what_no_disk_has() {
    let setting = Setting {
        strict: true,
        power: true,
        ..Setting::default()
    };
    random_schedules(4, 20, setting);
}

// Copies and checks fail between two nodes that both count as up. Somebody
// who reaches the one and the other has to see to it.
#[test]
fn random_schedules_with_two_nodes_apart_lose_nothing_they_acknowledged() {
    let setting = Setting {
        strict: true,
        apart: true,
        ..Setting::default()
    };
    random_schedules(4, 20, setting);
}

// The one good copy can be on the far side of the cut from the node that
// is to make another.
#[test]
fn random_schedules_with_two_nodes_apart_and_a_bad_disk_lose_nothing_they_acknowledged() {
    let setting = Setting {
        strict: true,
        damage: true,
        apart: true,
        ..Setting::default()
    };
    random_schedules(4, 20, setting);
}

// Every member comes back without its tail, and two of them cannot compare
// what they have.
#[test]
fn random_schedules_with_two_nodes_apart_and_power_cuts_lose_only_what_no_disk_has() {
    let setting = Setting {
        strict: true,
        power: true,
        apart: true,
        ..Setting::default()
    };
    random_schedules(4, 20, setting);
}

// Records are retained for six seconds, less than some recoveries take.
// Nothing may go before it was readable for that long, and a reader that
// falls behind has to be told.
#[test]
fn random_schedules_with_a_short_retention_trim_nothing_too_early() {
    let setting = Setting {
        strict: true,
        trims: true,
        ..Setting::default()
    };
    random_schedules(4, 20, setting);
}

// The same where what is damaged, or on no disk, is trimmed in the end.
#[test]
fn random_schedules_with_a_short_retention_and_a_bad_disk_trim_nothing_too_early() {
    let setting = Setting {
        strict: true,
        trims: true,
        damage: true,
        ..Setting::default()
    };
    random_schedules(4, 20, setting);
}

#[test]
fn random_schedules_with_a_short_retention_and_power_cuts_trim_nothing_too_early() {
    let setting = Setting {
        strict: true,
        trims: true,
        power: true,
        ..Setting::default()
    };
    random_schedules(4, 20, setting);
}

#[test]
fn random_schedules_with_a_short_retention_and_two_nodes_apart_trim_nothing_too_early() {
    let setting = Setting {
        strict: true,
        trims: true,
        apart: true,
        ..Setting::default()
    };
    random_schedules(4, 20, setting);
}

#[test]
fn random_schedules_with_an_operator_lose_nothing_they_acknowledged() {
    let setting = Setting {
        strict: true,
        moves: true,
        ..Setting::default()
    };
    random_schedules(5, 20, setting);
}

// Epochs end all the time, by moves as well as by failures, and what is left
// of them is trimmed.
#[test]
fn random_schedules_with_an_operator_and_a_short_retention_trim_nothing_too_early() {
    let setting = Setting {
        strict: true,
        moves: true,
        trims: true,
        power: true,
        ..Setting::default()
    };
    random_schedules(5, 20, setting);
}

// A node that is started on an older copy of its disk says what that has, as if
// it were all. What it lacks is taken from the others, or told as lost.
#[test]
fn random_schedules_of_three_nodes_with_an_old_disk_lose_nothing_in_silence() {
    let setting = Setting {
        strict: true,
        old_disk: true,
        ..Setting::default()
    };
    random_schedules(3, 20, setting);
}

#[test]
fn random_schedules_of_four_nodes_with_an_old_disk_lose_nothing_in_silence() {
    let setting = Setting {
        strict: true,
        old_disk: true,
        ..Setting::default()
    };
    random_schedules(4, 10, setting);
}

// And the power goes for all of them at once, so that nobody is left who saw
// what came after the copy.
#[test]
fn random_schedules_of_three_nodes_with_an_old_disk_and_power_cuts_lose_nothing_in_silence() {
    let setting = Setting {
        strict: true,
        power: true,
        old_disk: true,
        ..Setting::default()
    };
    // Few of these come to a copy.
    random_schedules(3, 60, setting);
}

#[test]
fn random_schedules_of_four_nodes_with_an_old_disk_and_power_cuts_lose_nothing_in_silence() {
    let setting = Setting {
        strict: true,
        power: true,
        old_disk: true,
        ..Setting::default()
    };
    random_schedules(4, 10, setting);
}

// How many of the schedules that failed are named in the end.
const MAX_NAMED: usize = 100;

// Runs `one` for each of these seeds, also after one that fails. Returns those
// that did.
fn run_all(seeds: impl IntoIterator<Item = u64>, mut one: impl FnMut(u64)) -> Vec<u64> {
    let mut failed = Vec::new();
    for seed in seeds {
        // What one that fails has counted by then is not judged any more, since
        // the test fails in the end.
        if catch_unwind(AssertUnwindSafe(|| one(seed))).is_err() {
            eprintln!("the schedule of seed {seed} failed");
            failed.push(seed);
        }
    }
    failed
}

fn none_failed(failed: &[u64], runs: u64) {
    let named = &failed[..failed.len().min(MAX_NAMED)];
    assert!(
        failed.is_empty(),
        "{} of {runs} schedules failed. AUTOBUS_RANDOM_SEED runs one of them again, as one of \
         {named:?}",
        failed.len()
    );
}

#[test]
fn a_schedule_that_fails_keeps_no_other_from_running() {
    let mut ran = Vec::new();
    let failed = run_all(10..16, |seed| {
        ran.push(seed);
        assert!(![11, 12, 15].contains(&seed), "this one fails");
    });
    assert_eq!(failed, [11, 12, 15]);
    assert_eq!(ran, [10, 11, 12, 13, 14, 15]);
}

fn random_schedules(count: usize, runs: u64, setting: Setting) {
    let runs = std::env::var("AUTOBUS_RANDOM_RUNS")
        .ok()
        .and_then(|runs| runs.parse().ok())
        .unwrap_or(runs);
    // One seed alone, to look at a schedule that failed, whatever the
    // number of runs is.
    let only = std::env::var("AUTOBUS_RANDOM_SEED").ok().map(|seed| {
        seed.parse::<u64>()
            .expect("AUTOBUS_RANDOM_SEED is the number of a seed")
    });
    // The first seed of a run, so that several can share a long one.
    let first = std::env::var("AUTOBUS_RANDOM_FROM")
        .ok()
        .and_then(|first| first.parse().ok())
        .unwrap_or(1);
    let seeds: Vec<u64> = match only {
        Some(seed) => vec![seed],
        None => (first..first + runs).collect(),
    };
    let runs = seeds.len() as u64;
    let mut total = Covered::default();
    let failed = run_all(seeds, |seed| {
        let (covered, _) = run_schedule_of(count, seed, setting);
        total.acked += covered.acked;
        total.duplicates += covered.duplicates;
        total.refused += covered.refused;
        total.gone += covered.gone;
        total.crashes += covered.crashes;
        total.leaves += covered.leaves;
        total.cuts += covered.cuts;
        total.copies += covered.copies;
        total.decided += covered.decided;
        total.gaps += covered.gaps;
        total.reads += covered.reads;
        total.whole += covered.whole;
        total.short += covered.short;
        total.taken_down += covered.taken_down;
        total.damaged += covered.damaged;
        total.set_back += covered.set_back;
        total.given_up += covered.given_up;
        total.apart += covered.apart;
        total.whole_counts += covered.whole_counts;
        total.waited = total.waited.max(covered.waited);
        total.failed += covered.failed;
        total.trimmed += covered.trimmed;
        total.trims_told += covered.trims_told;
        total.behind += covered.behind;
        total.orders += covered.orders;
        total.removed += covered.removed;
        total.files_gone += covered.files_gone;
        total.held_back += covered.held_back;
        for (total, covered) in total.by_time.iter_mut().zip(covered.by_time) {
            *total += covered;
        }
    });
    println!("{runs} schedules: {total:?}, {count} nodes, {setting:?}");
    none_failed(&failed, runs);
    if only.is_some() {
        return;
    }
    // A run that never crashed a node, never copied a stretch or never
    // acknowledged anything proves nothing about any of it.
    assert!(total.acked >= 5 * runs, "{total:?}");
    assert!(total.crashes >= runs / 4, "{total:?}");
    assert!(total.leaves >= runs / 4, "{total:?}");
    assert!(total.copies >= 1, "{total:?}");
    assert!(total.decided >= 1, "{total:?}");
    assert!(total.reads >= 20 * runs, "{total:?}");
    assert!(total.whole >= runs, "{total:?}");
    assert!(total.short * 20 <= total.reads, "{total:?}");
    // Half of the cuts take no node from everybody where pairs are cut.
    let cut_off = if setting.apart {
        runs / 4
    } else {
        runs * 2 / 5
    };
    assert!(!setting.strict || total.taken_down >= cut_off, "{total:?}");
    // About one schedule in six damages something where one disk is bad.
    let damage = setting.damage || setting.all_bad;
    assert!(!damage || total.damaged >= runs / 20, "{total:?}");
    assert!(
        !setting.old_disk || total.set_back >= runs / 10,
        "{total:?}"
    );
    // What is lost early in a schedule that trims is trimmed by its end.
    let gaps = setting.power && !setting.trims;
    assert!(!gaps || total.gaps >= runs / 10, "{total:?}");
    assert!(!setting.trims || total.trimmed >= 2 * runs, "{total:?}");
    assert!(!setting.trims || total.behind >= 5 * runs, "{total:?}");
    assert!(!setting.trims || total.files_gone >= 3 * runs, "{total:?}");
    let by_time = total.by_time.iter().all(|reads| *reads >= runs);
    assert!(!setting.trims || by_time, "{total:?}");
    assert!(!setting.moves || total.orders >= 3 * runs, "{total:?}");
    // While everything is retained, few have no copy that is still needed.
    let removes = setting.moves && setting.trims;
    assert!(!removes || total.removed >= runs / 20, "{total:?}");
    assert!(!setting.apart || total.apart >= runs / 4, "{total:?}");
    assert!(total.whole_counts >= 5 * runs, "{total:?}");
    // One of three has room for a single request.
    assert!(runs < 3 || total.held_back >= 1, "{total:?}");
}

#[test]
fn a_whole_cluster_comes_back_where_each_node_answers_one_question_at_a_time() {
    let settings = Settings {
        trickle_rebalance_rate: 0,
        ..Settings::default()
    };
    let mut cluster = Cluster::with_shards(4, settings, 24);
    cluster.narrow();
    let epochs = |cluster: &Cluster| -> Vec<EpochKey> {
        let view = cluster.view();
        let current = view.shards.iter().filter_map(|shard| shard.current);
        current.collect()
    };
    let before = epochs(&cluster);
    for node in 1..=4 {
        cluster.crash(node);
    }
    cluster.held_back = 0;
    for node in 1..=4 {
        cluster.start(node);
    }
    // No answer is missing, so that none is waited for until it counts as lost.
    cluster.pass_until(100, 4_000, "all recovered", |it| unresolved(it) == 0);
    for _ in 0..200 {
        cluster.pass(100);
    }
    assert_eq!(cluster.most_out, 1);
    assert!(cluster.held_back >= 5, "{}", cluster.held_back);
    // Every shard goes on in a new epoch, and nothing is left of the one
    // before that somebody still has to find out.
    let after = epochs(&cluster);
    assert_eq!(after.len(), 24);
    assert!(before.iter().all(|key| !after.contains(key)));
    assert_eq!(unresolved(&cluster), 0);
}

// How many epochs ended or have to, and are not recovered.
fn unresolved(cluster: &Cluster) -> usize {
    let view = cluster.view();
    let left = view.shards.iter().flat_map(|shard| shard.unresolved());
    left.count()
}

// Four nodes that ask each other for one thing at a time and all start again,
// while the requests in `lost` arrive nowhere.
fn all_start_again_without(lost: &[&'static str]) -> Cluster {
    let settings = Settings {
        trickle_rebalance_rate: 0,
        ..Settings::default()
    };
    let mut cluster = Cluster::with_shards(4, settings, 24);
    // Something to check in most of the shards.
    for at in 0..48 {
        let acked = cluster.publish(1, &format!("queue-{at}"), None);
        acked.expect("acknowledged");
    }
    // On all disks, or it would be gone.
    cluster.pass(2_000);
    cluster.narrow();
    for node in 1..=4 {
        cluster.crash(node);
    }
    cluster.lost.extend(lost);
    cluster.held_back = 0;
    for node in 1..=4 {
        cluster.start(node);
    }
    cluster
}

/// The answers would have come on it, so that none is waited for any more.
#[test]
fn what_left_on_a_connection_that_is_gone_keeps_nothing_else_from_leaving() {
    let mut cluster = all_start_again_without(&["Seal", "Stop", "Verify", "Repair"]);
    cluster.pass(100);
    assert!(cluster.held_back > 0);
    assert!(unresolved(&cluster) > 0);
    cluster.lost.clear();
    let pairs = [(1, 2), (1, 3), (1, 4), (2, 3), (2, 4), (3, 4)];
    for (a, b) in pairs {
        cluster.cut(a, b);
        cluster.heal(a, b);
    }
    cluster.pass_until(100, 4_000, "all recovered", |it| unresolved(it) == 0);
}

/// What waits for a node that answers nothing waits for its answer, and not for
/// others that were asked first. Each round checks that the coordinator knows.
#[test]
fn what_waits_for_a_node_that_answers_no_call_is_not_taken_for_waiting_here() {
    let mut cluster = all_start_again_without(&["Verify", "Repair"]);
    for _ in 0..80 {
        cluster.pass(100);
    }
    let waiting = |cluster: &mut Cluster, node| cluster.core(node).asked().0;
    assert!((1..=4).any(|node| waiting(&mut cluster, node) > 0));
    assert!((1..=4).all(|node| cluster.core(node).in_turn() == 0));
    assert!(unresolved(&cluster) > 0);
    cluster.lost.clear();
    cluster.pass_until(100, 30_000, "all recovered", |it| unresolved(it) == 0);
}

/// What a node does about a shard that ended takes it through all of them.
/// Those that end at once have to share that, or a node with many shards needs
/// minutes to stop.
#[test]
fn a_node_that_stops_does_not_go_through_all_shards_for_each_of_them() {
    let mut cluster = Cluster::with_shards(3, Settings::default(), 64);
    cluster.pass(1_000);
    // The epochs that each shard had at first and that are not recovered.
    let left = |cluster: &Cluster| {
        let view = cluster.view();
        let epochs = view.shards.iter().flat_map(|shard| &shard.epochs);
        let first = epochs.filter(|epoch| epoch.key.epoch.get() == 1);
        first
            .filter(|epoch| epoch.phase != Phase::Recovered)
            .count()
    };
    assert_eq!(left(&cluster), 64);
    let before = cluster.core(1).recovered;
    let asked = cluster.log.borrow().submissions;
    cluster.core(1).stop();
    cluster.pass_until(10, 4_000, "an end", |cluster| {
        cluster.members[0]
            .core
            .as_ref()
            .is_some_and(|core| core.status() == Status::Stopped)
    });
    // It was done, and did not only run out of time.
    assert_eq!(left(&cluster), 0);
    let times = cluster.core(1).recovered - before;
    let asked = cluster.log.borrow().submissions - asked;
    assert!((1..=4).contains(&times), "{times} times");
    // Neither is the registry asked about each of them. It takes only so many
    // requests at once and refuses the rest.
    assert!(asked <= 8, "asked {asked} times");
}

/// The store can finish something while the node goes on from what it finished
/// before, again and again. What that led to is sent in between.
#[test]
fn a_store_that_never_rests_does_not_keep_a_node_from_its_messages() {
    let mut cluster = Cluster::new();
    let core = cluster.core(1);
    core.store_mut().restless = 1_000;
    core.turn();
    let taken = 1_000 - core.store_mut().restless;
    assert!((1..10).contains(&taken), "{taken} in one turn");
    // The rest does not wait for anything else to happen.
    assert!(core.is_behind());
    let now = MonoTime::from_millis(cluster.clock.0.0.get());
    assert_eq!(cluster.core(1).next_deadline(), Some(now));
}

// The same three nodes, each in its own host loop, with links that are
// queues between the loops. What the rig above carries by hand here goes
// the way it goes in a process: out of the core, through the loop, onto a
// link, into the other loop and its core, and back.
mod hosts {
    use std::collections::BTreeMap;
    use std::pin::{Pin, pin};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Waker};
    use std::time::Duration;

    use autobus_core::id::{ClientKey, NodeId, NodeKey, Permissions};
    use autobus_core::ingress::{
        AdminError, Backend, Publish, QueueInfo, ReadItem, ReadRequest, ReadStart, ServerInfo,
    };
    use autobus_core::peer::{LinkClass, Origin, PeerId, PeerMessage};
    use autobus_core::registry::{MAX_TOKEN_LIFE_MS, NodeChange, RegistryView, Rejected};
    use autobus_core::store::StoreOp;
    use autobus_core::wire::{JoinRequest, RegistryMessage};
    use bytes::Bytes;
    use tokio::sync::mpsc;

    use super::*;
    use crate::host::{
        Dial, Edge, Handle, Host, LinkEvent, LinkEvents, Links, Reached, SystemClock, Wakeup,
    };

    struct Wire {
        // One clock for every loop of the test, as one machine has.
        clock: SystemClock,
        queues: BTreeMap<(u64, LinkClass), mpsc::Sender<LinkEvent>>,
        // What each node last said of itself.
        peers: BTreeMap<u64, PeerId>,
        links: BTreeMap<(u64, u64, LinkClass), u64>,
        link_seq: u64,
    }

    struct End {
        me: u64,
        wire: Arc<Mutex<Wire>>,
    }

    impl Links for End {
        fn send(&self, to: NodeId, class: LinkClass, message: PeerMessage) -> Option<Origin> {
            let mut wire = self.wire.lock().expect("the wire");
            let (me, other) = (*wire.peers.get(&self.me)?, *wire.peers.get(&to.0)?);
            let link = match wire.links.get(&(self.me, to.0, class)) {
                Some(link) => *link,
                None => {
                    wire.link_seq += 1;
                    let link = wire.link_seq;
                    wire.links.insert((self.me, to.0, class), link);
                    link
                }
            };
            let arrives = Origin {
                peer: me,
                class,
                dialed: false,
                link,
            };
            let now = wire.clock.now();
            wire.queues
                .get(&(to.0, class))?
                .try_send(LinkEvent::Message(arrives, message, now))
                .ok()?;
            Some(Origin {
                peer: other,
                class,
                dialed: true,
                link,
            })
        }

        fn reply(&self, origin: Origin, message: PeerMessage) {
            let wire = self.wire.lock().expect("the wire");
            let to = origin.peer.node.0;
            // On the connection the request came on, or not at all.
            if wire.links.get(&(to, self.me, origin.class)) != Some(&origin.link) {
                return;
            }
            let (Some(me), Some(queue)) = (
                wire.peers.get(&self.me),
                wire.queues.get(&(to, origin.class)),
            ) else {
                return;
            };
            let arrives = Origin {
                peer: *me,
                class: origin.class,
                dialed: true,
                link: origin.link,
            };
            let _ = queue.try_send(LinkEvent::Message(arrives, message, wire.clock.now()));
        }

        fn update(&self, _: Arc<RegistryView>, local: PeerId) {
            self.wire
                .lock()
                .expect("the wire")
                .peers
                .insert(self.me, local);
        }

        fn registry(&self, _: Origin, _: RegistryMessage) {}
    }

    fn start(cluster: &Cluster, wire: &Arc<Mutex<Wire>>, node: u64) -> Handle {
        let disk = &cluster.members[node as usize - 1].disk;
        let store = Stepped::new(disk.open(storage_config()).expect("opens"));
        let nonce = [node as u8; 16];
        let voice = Voice::new(&cluster.log, NodeId(node), nonce);
        let config = Config {
            node: NodeId(node),
            nonce,
            unsettled: Vec::new(),
            binary_version: "0.1.0".to_owned(),
            max_cluster_version: 1,
            limits: Limits::default(),
            admission_budget_ms: 1_000,
            shutdown_seal_grace_ms: 5_000,
        };
        let clock = wire.lock().expect("the wire").clock;
        let core = Core::new(config, store, voice, clock);
        let info = ServerInfo {
            server_id: format!("node-{node}"),
            server_name: format!("node-{node}"),
            version: "0.1.0".to_owned(),
            cluster_id: cluster.view().cluster.cluster_id,
            max_payload: 1 << 20,
            connect_urls: Vec::new(),
        };
        let (host, handle) = Host::new(core, Wakeup::default(), clock, info, |_| Vec::new());
        let mut queues = Vec::new();
        for class in [LinkClass::Control, LinkClass::Data, LinkClass::Bulk] {
            let (sender, receiver) = mpsc::channel(1_024);
            wire.lock()
                .expect("the wire")
                .queues
                .insert((node, class), sender);
            queues.push(receiver);
        }
        let bulk = queues.pop().expect("three queues");
        let data = queues.pop().expect("three queues");
        let control = queues.pop().expect("three queues");
        let host = host.with_links(
            Box::new(End {
                me: node,
                wire: Arc::clone(wire),
            }),
            LinkEvents {
                control,
                data,
                bulk,
            },
        );
        tokio::task::spawn_local(async move {
            let _ = host.run().await;
        });
        handle
    }

    fn message(payload: &str) -> Publish {
        Publish {
            queue: queue("orders"),
            msg_id: None,
            headers: Bytes::new(),
            payload: Bytes::copy_from_slice(payload.as_bytes()),
            expected_generation: None,
            min_dedup_ms: None,
        }
    }

    // One node on its own, at R = 1: its host, not yet running.
    fn solo(
        advertise: impl Fn(&RegistryView) -> Vec<String> + Send + 'static,
    ) -> (Host<Stepped, Voice>, Handle) {
        let (host, handle, _) = solo_on_log(advertise);
        (host, handle)
    }

    // The node timeout of a cluster of one, which is not the default.
    const SOLO_TIMEOUT: Duration = Duration::from_secs(4);

    // The same, with the log its registry stands on.
    fn solo_on_log(
        advertise: impl Fn(&RegistryView) -> Vec<String> + Send + 'static,
    ) -> (Host<Stepped, Voice>, Handle, Rc<RefCell<Log>>) {
        let bootstrap = Bootstrap {
            cluster_id: ClusterId([0xc1; 16]),
            generation: GENERATION,
            cluster_version: 1,
            shard_count: SHARDS,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings {
                replication: 1,
                node_timeout_ms: SOLO_TIMEOUT.as_millis() as u64,
                ..Settings::default()
            },
            node_key: NodeKey([1; 32]),
            url: "https://node-1.test".to_owned(),
            zone: None,
            roles: Roles::ALL,
            weight: 1,
            admin_key: ADMIN,
        };
        let registry = ScriptedRegistry::new(bootstrap, Vec::new(), Vec::new()).expect("a cluster");
        let log = Rc::new(RefCell::new(Log {
            registry,
            // Publishes reach this host through its handle, past the rig,
            // so the oracle is shown the registry's states and no more.
            oracle: Oracle::new(120_000),
            clock: TestClock::default(),
            trace: Trace::default(),
            loses_seals: false,
            applied: Vec::new(),
            submissions: 0,
            barriers: 0,
            barriers_by: BTreeMap::new(),
            probes: VecDeque::new(),
            probed: Vec::new(),
            on_probed: VecDeque::new(),
            leads: None,
            served: None,
            stuck: BTreeMap::new(),
        }));
        let shared = Rc::clone(&log);
        let voice = Voice::new(&log, NodeId(1), [1; 16]);
        let config = Config {
            node: NodeId(1),
            nonce: [1; 16],
            unsettled: Vec::new(),
            binary_version: "0.1.0".to_owned(),
            max_cluster_version: 1,
            limits: Limits::default(),
            admission_budget_ms: 100,
            shutdown_seal_grace_ms: 5_000,
        };
        let store = Stepped::new(Memory::default().open(storage_config()).expect("opens"));
        let clock = SystemClock::start();
        let core = Core::new(config, store, voice, clock);
        let info = ServerInfo {
            server_id: "node-1".to_owned(),
            server_name: "node-1".to_owned(),
            version: "0.1.0".to_owned(),
            cluster_id: ClusterId([0xc1; 16]),
            max_payload: 1 << 20,
            connect_urls: Vec::new(),
        };
        let (host, handle) = Host::new(core, Wakeup::default(), clock, info, advertise);
        (host, handle, shared)
    }

    // Links that take nothing.
    struct Deaf;

    impl Links for Deaf {
        fn send(&self, _: NodeId, _: LinkClass, _: PeerMessage) -> Option<Origin> {
            None
        }

        fn reply(&self, _: Origin, _: PeerMessage) {}

        fn update(&self, _: Arc<RegistryView>, _: PeerId) {}

        fn registry(&self, _: Origin, _: RegistryMessage) {}
    }

    // Links that take a probe and answer it with whoever they were told.
    struct Asking(mpsc::Sender<LinkEvent>, PeerId);

    impl Links for Asking {
        fn send(&self, _: NodeId, _: LinkClass, _: PeerMessage) -> Option<Origin> {
            None
        }

        fn reply(&self, _: Origin, _: PeerMessage) {}

        fn update(&self, _: Arc<RegistryView>, _: PeerId) {}

        fn registry(&self, _: Origin, _: RegistryMessage) {}

        fn probe(&self, probe: crate::Probe) -> bool {
            assert_eq!(probe.patience, SOLO_TIMEOUT);
            self.0
                .try_send(LinkEvent::Probed(probe.probe, Some(self.1)))
                .is_ok()
        }
    }

    async fn ready(handle: &Handle) {
        while !handle.is_ready() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn token(by: ClientKey) -> Command {
        Command::TokenCreate {
            by,
            token: autobus_core::id::TokenId([7; 16]),
            secret_sha256: [3; 32],
            expires_ms: MAX_TOKEN_LIFE_MS,
            uses: 1,
            roles: Roles::STORAGE,
        }
    }

    #[tokio::test]
    async fn a_loop_that_stands_still_does_not_keep_the_door_open() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let (host, handle) = solo(|_| Vec::new());
            let running = tokio::task::spawn_local(async move {
                let _ = host.run().await;
            });
            ready(&handle).await;
            assert_eq!(handle.readiness().gains, 1);
            // The loop stops where it stands: nothing writes the node's
            // state for the edge any more.
            running.abort();
            let _ = running.await;
            let left = handle.ready_for().expect("ready when the loop stopped");
            assert!(left <= SOLO_TIMEOUT, "{left:?}");
            // The last proof of contact runs out by the clock, and with
            // it what the edge admits on: there is no flag that somebody
            // would have to clear.
            tokio::time::sleep(left + Duration::from_millis(20)).await;
            assert!(!handle.is_ready());
            assert_eq!(handle.ready_for(), None);
            // Nothing was gained meanwhile: whoever lets clients go
            // reads that the one gain there was is over.
            let found = handle.readiness();
            assert_eq!((found.left, found.gains), (None, 1));
        });
        done.await;
    }

    #[tokio::test]
    async fn the_edge_gets_the_numbers_through_the_loop() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let (host, handle) = solo(|_| Vec::new());
            let running = tokio::task::spawn_local(async move {
                let _ = host.run().await;
            });
            ready(&handle).await;
            let publish = Publish {
                queue: QueueName::new("orders").expect("valid"),
                msg_id: None,
                headers: Bytes::new(),
                payload: Bytes::from_static(b"one"),
                expected_generation: None,
                min_dedup_ms: None,
            };
            handle.publish(publish).await.expect("stored");
            let page = handle.metrics().await.expect("a page").into_text();
            for line in [
                "autobus_node_ready 1",
                "autobus_node_waiting_calls 0",
                "autobus_node_publish_wait_seconds_count 1",
                "autobus_shard_commit_seconds_count 1",
            ] {
                assert!(page.lines().any(|found| found == line), "{line}\n{page}");
            }
            // Nobody is there to answer for a node that is gone.
            handle.stop();
            running.await.expect("a stop in order");
            assert!(handle.metrics().await.is_err());
        });
        done.await;
    }

    #[tokio::test]
    async fn the_edge_reads_a_fresh_view_and_proposes_through_the_loop() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let (host, handle) = solo(|_| Vec::new());
            tokio::task::spawn_local(async move {
                let _ = host.run().await;
            });
            ready(&handle).await;
            // An admin's command for its author, and for nobody else.
            let other = ClientKey([8; 32]);
            assert_eq!(
                handle.admin(other, token(ADMIN)).await,
                Err(AdminError::NotAdmin)
            );
            assert_eq!(
                handle.admin(ADMIN, token(ADMIN)).await,
                Ok(Ok(Applied::TokenCreate))
            );
            // The view the edge is given holds what it just saw succeed.
            let view = handle.registry().await.expect("a view");
            assert!(
                view.tokens
                    .contains_key(&autobus_core::id::TokenId([7; 16]))
            );
            // The node's own proposal is an admission, and needs no
            // author: with the token just made, a new key is admitted.
            let asks = JoinRequest {
                cluster: ClusterId([0xc1; 16]),
                token: autobus_core::id::TokenId([7; 16]),
                secret: [0; 32],
                url: "wss://node-2.test".to_owned(),
                zone: None,
                roles: Roles::STORAGE,
            };
            assert!(matches!(
                handle
                    .admit(NodeKey([2; 32]), asks, [3; 32], MAX_TOKEN_LIFE_MS, 1)
                    .await,
                Ok(Ok(Applied::Admit { .. }))
            ));
            // A node that was told to stop answers neither.
            handle.stop();
            assert!(handle.registry().await.is_err());
            assert!(handle.admin(ADMIN, token(ADMIN)).await.is_err());
        });
        tokio::time::timeout(Duration::from_secs(20), done)
            .await
            .expect("the loop answers");
    }

    type Asked = Pin<Box<dyn Future<Output = Result<Outcome, AdminError>> + Send>>;

    // An edge that notes what it is told, and what a client is told who asks
    // for its permissions at that very moment. Whoever waits for the command
    // behind it has no answer yet.
    struct Told {
        handle: Handle,
        asked: Arc<Mutex<Option<Asked>>>,
        keys: Arc<Mutex<Vec<(ClientKey, Permissions)>>>,
        urls: Arc<Mutex<Vec<String>>>,
    }

    impl Edge for Told {
        fn changed(&self, key: ClientKey) {
            let mut asks = pin!(self.handle.authorize(key));
            let answer = asks.as_mut().poll(&mut Context::from_waker(Waker::noop()));
            let Poll::Ready(Ok(may)) = answer else {
                panic!("the view is out before the edge is told");
            };
            if let Some(asked) = &mut *self.asked.lock().expect("no panic") {
                let answer = asked.as_mut().poll(&mut Context::from_waker(Waker::noop()));
                assert!(answer.is_pending(), "{answer:?}");
            }
            self.keys.lock().expect("no panic").push((key, may));
        }

        fn moved(&self, urls: &[String]) {
            *self.urls.lock().expect("no panic") = urls.to_vec();
        }
    }

    // Finds nodes at the addresses that end in `.new`, and notes whom it was
    // asked for.
    #[derive(Clone, Default)]
    struct Caller(Arc<Mutex<Vec<(String, NodeKey)>>>);

    impl Dial for Caller {
        fn reach(&self, url: String, key: NodeKey) -> Reached {
            let answers = url.ends_with(".new");
            self.0.lock().expect("no panic").push((url, key));
            Box::pin(async move { answers })
        }
    }

    fn update(by: ClientKey, node: u64, url: Option<&str>, weight: Option<u32>) -> Command {
        Command::UpdateNode {
            by,
            node: NodeId(node),
            expect: Slot(0),
            change: Box::new(NodeChange {
                url: url.map(str::to_owned),
                weight,
                ..NodeChange::default()
            }),
            force: false,
        }
    }

    #[tokio::test]
    async fn the_edge_hears_whose_permissions_change_and_where_the_nodes_are() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let advertise = |view: &RegistryView| {
                let nodes = view.nodes.values();
                nodes.map(|node| node.url.clone()).collect()
            };
            let (host, handle) = solo(advertise);
            let (keys, urls) = <(Arc<Mutex<Vec<_>>>, Arc<Mutex<_>>)>::default();
            let asked = Arc::<Mutex<Option<Asked>>>::default();
            handle.set_dial(Box::new(Caller::default()));
            let host = host.with_edge(Box::new(Told {
                handle: handle.clone(),
                asked: Arc::clone(&asked),
                keys: Arc::clone(&keys),
                urls: Arc::clone(&urls),
            }));
            tokio::task::spawn_local(async move {
                let _ = host.run().await;
            });
            ready(&handle).await;
            let key = ClientKey([8; 32]);
            let set = async |permissions, name: &str| {
                let view = handle.registry().await.expect("a view");
                let command = Command::SetKey {
                    by: ADMIN,
                    key,
                    expect: view.keys.get(&key).map_or(Slot(0), |known| known.changed),
                    permissions,
                    name: Some(name.to_owned()),
                };
                let mut asks: Asked = Box::pin({
                    let handle = handle.clone();
                    async move { handle.admin(ADMIN, command).await }
                });
                // It is on its way, and the edge holds it while that is done.
                let sent = asks.as_mut().poll(&mut Context::from_waker(Waker::noop()));
                assert!(sent.is_pending(), "{sent:?}");
                *asked.lock().expect("no panic") = Some(asks);
                handle.registry().await.expect("a view");
                let asks = asked.lock().expect("no panic").take().expect("it waits");
                let done = asks.await;
                assert!(matches!(done, Ok(Ok(Applied::SetKey { .. }))), "{done:?}");
                std::mem::take(&mut *keys.lock().expect("no panic"))
            };
            // Nobody is connected under a key that was not known.
            assert_eq!(set(Permissions::READ, "one").await, []);
            assert_eq!(
                set(Permissions::PUBLISH, "one").await,
                [(key, Permissions::PUBLISH)]
            );
            assert_eq!(set(Permissions::PUBLISH, "two").await, []);
            assert_eq!(
                set(Permissions::NONE, "two").await,
                [(key, Permissions::NONE)]
            );

            let command = update(ADMIN, 1, Some("wss://node-1.new"), None);
            let done = handle.admin(ADMIN, command).await;
            assert!(
                matches!(done, Ok(Ok(Applied::UpdateNode { .. }))),
                "{done:?}"
            );
            handle.registry().await.expect("a view");
            assert_eq!(*urls.lock().expect("no panic"), ["wss://node-1.new"]);
            assert_eq!(*keys.lock().expect("no panic"), []);
        });
        tokio::time::timeout(Duration::from_secs(20), done)
            .await
            .expect("the loop answers");
    }

    #[tokio::test]
    async fn a_node_gets_an_address_only_after_it_has_answered_there() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let (host, handle) = solo(|_| Vec::new());
            tokio::task::spawn_local(async move {
                let _ = host.run().await;
            });
            ready(&handle).await;
            let node = NodeId(1);
            let good = update(ADMIN, 1, Some("wss://node-1.new"), None);
            // Without a way to ask, nobody has answered.
            let blind = handle.admin(ADMIN, good.clone()).await;
            assert_eq!(blind, Err(AdminError::NotReached { node }));

            let caller = Caller::default();
            handle.set_dial(Box::new(caller.clone()));
            let asked = || std::mem::take(&mut *caller.0.lock().expect("no panic"));
            let bad = update(ADMIN, 1, Some("wss://node-1.bad"), None);
            let call = ("wss://node-1.bad".to_owned(), NodeKey([1; 32]));
            let missed = handle.rehearse(ADMIN, bad.clone()).await;
            assert_eq!(missed, Err(AdminError::NotReached { node }));
            assert_eq!(asked(), std::slice::from_ref(&call));
            let missed = handle.admin(ADMIN, bad).await;
            assert_eq!(missed, Err(AdminError::NotReached { node }));
            assert_eq!(asked(), [call]);
            let view = handle.registry().await.expect("a view");
            assert_eq!(view.nodes[&node].url, "https://node-1.test");

            // Nobody is called where nothing depends on it: for a change of
            // something else, for one that the registry refuses, and for
            // somebody who is no admin.
            let heavier = update(ADMIN, 1, None, Some(2));
            assert!(matches!(handle.rehearse(ADMIN, heavier).await, Ok(Ok(_))));
            let empty = update(ADMIN, 1, Some("wss://node-1.new"), Some(0));
            assert!(matches!(handle.rehearse(ADMIN, empty).await, Ok(Err(_))));
            let nobody = update(ADMIN, 9, Some("wss://node-9.new"), None);
            assert!(matches!(handle.admin(ADMIN, nobody).await, Ok(Err(_))));
            let other = ClientKey([8; 32]);
            let theirs = update(other, 1, Some("wss://node-1.new"), None);
            assert_eq!(
                handle.admin(other, theirs).await,
                Ok(Err(Rejected::NotPermitted))
            );
            assert_eq!(asked(), []);

            let done = handle.rehearse(ADMIN, good.clone()).await;
            assert!(matches!(done, Ok(Ok(_))), "{done:?}");
            assert_eq!(asked().len(), 1);
            let done = handle.admin(ADMIN, good.clone()).await;
            assert!(matches!(done, Ok(Ok(_))), "{done:?}");
            assert_eq!(asked().len(), 1);
            // Once more is no change, and holds although the node is down.
            assert_eq!(handle.admin(ADMIN, good).await, done);
            assert_eq!(asked(), []);
            let view = handle.registry().await.expect("a view");
            assert_eq!(view.nodes[&node].url, "wss://node-1.new");
        });
        tokio::time::timeout(Duration::from_secs(20), done)
            .await
            .expect("the loop answers");
    }

    // Links that note what they are told and what they are given to send.
    struct Noting(Arc<Mutex<Vec<&'static str>>>);

    impl Links for Noting {
        fn send(&self, _: NodeId, _: LinkClass, _: PeerMessage) -> Option<Origin> {
            None
        }

        fn reply(&self, _: Origin, _: PeerMessage) {
            self.0.lock().expect("notes").push("reply");
        }

        fn update(&self, view: Arc<RegistryView>, _: PeerId) {
            let token = autobus_core::id::TokenId([7; 16]);
            let what = if view.tokens.contains_key(&token) {
                "view with the token"
            } else {
                "view"
            };
            self.0.lock().expect("notes").push(what);
        }

        fn registry(&self, _: Origin, _: RegistryMessage) {}
    }

    #[tokio::test]
    async fn the_links_hear_of_a_new_view_before_anything_is_sent_under_it() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let (host, handle, log) = solo_on_log(|_| Vec::new());
            let (control, control_events) = mpsc::channel(8);
            let (_data, data_events) = mpsc::channel(1);
            let (_bulk, bulk_events) = mpsc::channel(1);
            let notes = Arc::new(Mutex::new(Vec::new()));
            let host = host.with_links(
                Box::new(Noting(Arc::clone(&notes))),
                LinkEvents {
                    control: control_events,
                    data: data_events,
                    bulk: bulk_events,
                },
            );
            tokio::task::spawn_local(async move {
                let _ = host.run().await;
            });
            ready(&handle).await;
            // Two events are taken by the loop in one turn. The first makes the
            // registry apply something, so the view changes within the
            // loop's turn. The second is a publish from another node with
            // no time left, which is refused on the spot: an answer goes
            // out in the same turn.
            log.borrow_mut().on_probed.push_back(vec![token(ADMIN)]);
            let origin = Origin {
                peer: PeerId {
                    node: NodeId(2),
                    boot: Some(Slot(9)),
                },
                class: LinkClass::Data,
                dialed: false,
                link: 77,
            };
            let late = PeerMessage::Forward(Forward {
                id: 5,
                publish: message("late"),
                budget_ms: 0,
            });
            // An event that changes nothing goes first: the loop wakes
            // for it alone, and finds the other two together when it
            // comes round.
            control
                .try_send(LinkEvent::Up(origin))
                .expect("room for the one that wakes the loop");
            control
                .try_send(LinkEvent::Probed(1, None))
                .expect("room for the first");
            control
                .try_send(LinkEvent::Message(origin, late, MonoTime::ZERO))
                .expect("room for the second");
            while !notes.lock().expect("notes").contains(&"reply") {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            // The links were told of the view that holds the token before
            // they were given the answer.
            let notes = notes.lock().expect("notes").clone();
            let sent = notes
                .iter()
                .position(|note| *note == "reply")
                .expect("an answer");
            assert!(notes[..sent].contains(&"view with the token"), "{notes:?}");
            handle.stop();
        });
        tokio::time::timeout(Duration::from_secs(20), done)
            .await
            .expect("the loop answers");
    }

    #[tokio::test]
    async fn a_probe_is_answered_by_the_links_or_at_once_without_them() {
        let question = |probe| RegistryEvent::ProbeNode {
            probe,
            node: NodeId(2),
            url: "https://node-2.test".to_owned(),
            key: NodeKey([2; 32]),
        };
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            // Without links nobody can be asked, and the registry is told
            // so at once.
            let (host, handle, log) = solo_on_log(|_| Vec::new());
            log.borrow_mut().probes.push_back(question(5));
            tokio::task::spawn_local(async move {
                let _ = host.run().await;
            });
            ready(&handle).await;
            assert_eq!(log.borrow().probed, [(5, None)]);
            handle.stop();

            // With links the answer is theirs, whenever it comes.
            let (host, handle, log) = solo_on_log(|_| Vec::new());
            let (control, control_events) = mpsc::channel(8);
            let (_data, data_events) = mpsc::channel(1);
            let (_bulk, bulk_events) = mpsc::channel(1);
            let answering = PeerId {
                node: NodeId(2),
                boot: Some(Slot(9)),
            };
            let host = host.with_links(
                Box::new(Asking(control, answering)),
                LinkEvents {
                    control: control_events,
                    data: data_events,
                    bulk: bulk_events,
                },
            );
            log.borrow_mut().probes.push_back(question(6));
            tokio::task::spawn_local(async move {
                let _ = host.run().await;
            });
            ready(&handle).await;
            while log.borrow().probed.is_empty() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(log.borrow().probed, [(6, Some(answering))]);
            handle.stop();
        });
        tokio::time::timeout(Duration::from_secs(20), done)
            .await
            .expect("the probes are answered");
    }

    #[tokio::test]
    async fn a_flood_of_control_events_does_not_keep_a_client_waiting() {
        let local = tokio::task::LocalSet::new();
        let done =
            local.run_until(async {
                let (host, handle) = solo(|_| Vec::new());
                let (control, control_events) = mpsc::channel(1_024);
                let (_data, data_events) = mpsc::channel(1);
                let (_bulk, bulk_events) = mpsc::channel(1);
                let host = host.with_links(
                    Box::new(Deaf),
                    LinkEvents {
                        control: control_events,
                        data: data_events,
                        bulk: bulk_events,
                    },
                );
                // Somebody keeps the control queue full for as long as the
                // test runs.
                let origin = Origin {
                    peer: PeerId {
                        node: NodeId(2),
                        boot: Some(Slot(9)),
                    },
                    class: LinkClass::Control,
                    dialed: false,
                    link: 77,
                };
                // From a thread of its own: a task of this one would only run
                // when the loop waits, and could not keep the queue full while
                // the loop is at work.
                let flood = std::thread::spawn(move || {
                    while control.blocking_send(LinkEvent::Up(origin)).is_ok() {}
                });
                tokio::task::spawn_local(async move {
                    let _ = host.run().await;
                });
                // A client's publish is served all the same.
                loop {
                    match handle.publish(message("through the flood")).await {
                        Ok(_) => break,
                        Err(error) => {
                            assert!(error.is_retryable(), "{error:?}");
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    }
                }
                handle.stop();
                flood
            });
        let flood = tokio::time::timeout(Duration::from_secs(20), done)
            .await
            .expect("the publish is served while control events keep coming");
        // The loop has ended and dropped its queue, which ends the flood.
        local.await;
        let _ = flood.join();
    }

    // Publishes until the node takes it, which it does once it has booted.
    async fn first_publish(handle: &Handle) {
        while let Err(error) = handle.publish(message("first")).await {
            assert!(error.is_retryable(), "{error:?}");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    #[tokio::test]
    async fn what_waits_together_shares_one_look_at_the_shards() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let (mut host, handle) = solo(|_| Vec::new());
            let looks = Rc::clone(&host.core().store_mut().looks);
            tokio::task::spawn_local(host.run());
            first_publish(&handle).await;
            let before = looks.get();
            // All of them are in the queue before the loop gets its turn.
            let all: Vec<_> = (0..50)
                .map(|_| handle.enqueue(message("one of many")).expect("room"))
                .collect();
            for outcome in all {
                outcome.await.expect("an answer").expect("it is stored");
            }
            let took = looks.get() - before;
            assert!(took < 10, "{took} looks for 50 publishes");
            handle.stop();
        });
        tokio::time::timeout(Duration::from_secs(20), done)
            .await
            .expect("the publishes are served");
        local.await;
    }

    #[tokio::test]
    async fn one_slow_look_does_not_put_off_the_next_for_long() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let (mut host, handle) = solo(|_| Vec::new());
            let store = host.core().store_mut();
            let (looks, slow) = (Rc::clone(&store.looks), Rc::clone(&store.slow_look));
            tokio::task::spawn_local(host.run());
            first_publish(&handle).await;
            slow.set(Duration::from_millis(400));
            while !slow.get().is_zero() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let (before, ended) = (looks.get(), std::time::Instant::now());
            while looks.get() == before {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let took = ended.elapsed();
            assert!(took < Duration::from_millis(400), "{took:?} until the next");
            handle.stop();
        });
        tokio::time::timeout(Duration::from_secs(20), done)
            .await
            .expect("the node looks again");
        local.await;
    }

    #[tokio::test]
    async fn a_busy_loop_looks_at_the_shards_no_more_than_once_in_a_millisecond() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let (mut host, handle) = solo(|_| Vec::new());
            let looks = Rc::clone(&host.core().store_mut().looks);
            tokio::task::spawn_local(host.run());
            first_publish(&handle).await;
            let (before, began) = (looks.get(), std::time::Instant::now());
            for _ in 0..500 {
                let stored = handle.publish(message("one after the other")).await;
                stored.expect("it is stored");
            }
            // One look can tell the store the time twice.
            let most = 2 * (began.elapsed().as_millis() as u64 + 2);
            let took = looks.get() - before;
            assert!(took <= most, "{took} times where {most} are allowed");
            handle.stop();
        });
        tokio::time::timeout(Duration::from_secs(20), done)
            .await
            .expect("the publishes are served");
        local.await;
    }

    #[tokio::test]
    async fn a_call_taken_from_the_queue_after_a_stop_is_refused() {
        use std::sync::OnceLock;

        type Outcome =
            tokio::sync::oneshot::Receiver<Result<autobus_core::ingress::PublishAck, PublishError>>;
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let handle: Arc<OnceLock<Handle>> = Arc::new(OnceLock::new());
            let outcome: Arc<Mutex<Option<Outcome>>> = Arc::new(Mutex::new(None));
            let (seen_handle, seen_outcome) = (Arc::clone(&handle), Arc::clone(&outcome));
            // The loop shows every view to this function between its look
            // at the stop flag and its wait for calls. Once the shard is
            // writable it puts a publish in the queue and then asks for a
            // stop, without waking the loop: the loop finds the publish
            // first and the stop already asked for.
            let (host, made) = solo(move |view| {
                let writable = view
                    .shard(shard_of(&queue("orders"), SHARDS))
                    .is_some_and(|shard| shard.current().is_some());
                let mut outcome = seen_outcome.lock().expect("the outcome");
                if let (true, None, Some(handle)) = (writable, outcome.as_ref(), seen_handle.get())
                {
                    *outcome = handle.enqueue(message("late"));
                    handle.stop_quietly();
                }
                Vec::new()
            });
            let _ = handle.set(made);
            let ended = tokio::task::spawn_local(host.run());
            let core = ended.await.expect("the loop ends");
            assert_eq!(core.status(), Status::Stopped);
            let outcome = outcome
                .lock()
                .expect("the outcome")
                .take()
                .expect("the publish was queued");
            // It was not served by a node that had been told to stop.
            assert_eq!(outcome.await, Ok(Err(PublishError::ShardUnavailable)));
            let mut core = core;
            let page = core.metrics().into_text();
            let line = "autobus_node_refused_publishes_total{reason=\"not_running\"} 1";
            assert!(page.lines().any(|found| found == line), "{page}");
        });
        tokio::time::timeout(Duration::from_secs(30), done)
            .await
            .expect("the node stops in time");
    }

    #[tokio::test(start_paused = true)]
    async fn a_publish_waits_for_room_in_the_queue_no_longer_than_for_admission() {
        // The loop does not run: nothing leaves the queue.
        let (host, handle) = solo(|_| Vec::new());
        let mut queued = Vec::new();
        while let Some(outcome) = handle.enqueue(message("filler")) {
            queued.push(outcome);
            assert!(queued.len() < 10_000, "the queue never fills");
        }
        assert!(!queued.is_empty());
        // Time is virtual here. The wait for room ends when the time a
        // publish may wait for admission is up, and the publish never
        // entered the queue: it is refused as one that may be retried.
        let started = tokio::time::Instant::now();
        assert_eq!(
            handle.publish(message("one more")).await,
            Err(PublishError::CapacityExhausted)
        );
        assert_eq!(started.elapsed(), Duration::from_millis(100));
        assert!(handle.enqueue(message("still full")).is_none());
        // It shows, although the loop never saw it.
        let page = {
            let mut host = host;
            host.metrics(&autobus_core::metrics::Histogram::default())
                .into_text()
        };
        let line = "autobus_node_late_publishes_total 1";
        assert!(page.lines().any(|found| found == line), "{page}");
    }

    #[tokio::test]
    async fn a_publish_that_the_loop_gets_to_too_late_is_refused_and_counted() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let (host, handle) = solo(|_| Vec::new());
            let outcome = handle.enqueue(message("early")).expect("room");
            // The loop only begins when its time for admission is over.
            tokio::time::sleep(Duration::from_millis(150)).await;
            let running = tokio::task::spawn_local(host.run());
            assert_eq!(
                outcome.await.expect("an answer"),
                Err(PublishError::CapacityExhausted)
            );
            ready(&handle).await;
            let page = handle.metrics().await.expect("a page").into_text();
            for line in [
                "autobus_node_late_publishes_total 1",
                "autobus_node_publish_wait_seconds_count 1",
            ] {
                assert!(page.lines().any(|found| found == line), "{line}\n{page}");
            }
            handle.stop();
            running.await.expect("a stop in order");
        });
        done.await;
    }

    #[tokio::test]
    async fn a_read_ends_with_its_caller() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let (host, handle) = solo(|_| Vec::new());
            let running = tokio::task::spawn_local(host.run());
            ready(&handle).await;
            // It could wait a minute for the first record.
            let read = |handle: Handle| async move {
                let request = orders_from(ReadStart::Oldest, 60_000);
                handle.read(request).await
            };
            let soon = Duration::from_millis(100);
            let given_up = tokio::time::timeout(soon, read(handle.clone()));
            assert!(given_up.await.is_err());
            let other = tokio::task::spawn_local(read(handle.clone()));
            // The loop looks from time to time.
            tokio::time::sleep(4 * soon).await;
            assert!(!other.is_finished());
            while handle.publish(message("the first")).await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            assert!(other.await.expect("the task ends").is_ok());
            handle.stop();
            let mut core = running.await.expect("the loop ends");
            // The store was asked only for the one that somebody waits for.
            assert_eq!(core.store_mut().reads, 1);
        });
        tokio::time::timeout(Duration::from_secs(20), done)
            .await
            .expect("the loop answers");
    }

    #[tokio::test]
    async fn a_count_ends_with_its_caller() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            let (mut host, handle) = solo(|_| Vec::new());
            // The disk has no answer to a count.
            host.core().store_mut().keep_back = Some(|op| matches!(op, StoreOp::Count(_)));
            tokio::task::spawn_local(async move {
                let _ = host.run().await;
            });
            ready(&handle).await;
            while handle.publish(message("to be counted")).await.is_err() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let soon = Duration::from_millis(200);
            let page = || tokio::time::timeout(soon, handle.queues(None, 10));
            // What is still in memory is counted without the disk.
            while page().await.is_ok() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            // Two run at a time. A third is turned away.
            let (one, two, three) = tokio::join!(page(), page(), page());
            assert!(one.is_err() && two.is_err(), "both have to wait");
            assert_eq!(three, Ok(Err(ReadError::Unavailable)));
            // Both are over once the loop has looked, because nobody waits for
            // them any more.
            tokio::time::sleep(soon).await;
            assert!(page().await.is_err(), "it has its place, and waits");
            handle.stop();
        });
        tokio::time::timeout(Duration::from_secs(20), done)
            .await
            .expect("the loop answers");
    }

    #[tokio::test]
    async fn three_hosts_carry_publishes_and_reads_over_their_links() {
        let local = tokio::task::LocalSet::new();
        let done = local.run_until(async {
            // The registry state of the rig above, with none of its
            // cores: every node runs in a loop of its own here.
            let mut cluster = Cluster::new();
            for node in 1..=3 {
                cluster.stop(node);
            }
            let wire = Arc::new(Mutex::new(Wire {
                clock: SystemClock::start(),
                queues: BTreeMap::new(),
                peers: BTreeMap::new(),
                links: BTreeMap::new(),
                link_seq: 0,
            }));
            let handles: Vec<Handle> = (1..=3).map(|node| start(&cluster, &wire, node)).collect();
            // One publish through each node, as soon as the shard has an
            // epoch on the three of them.
            for (at, handle) in handles.iter().enumerate() {
                let payload = format!("through-{}", at + 1);
                loop {
                    match handle.publish(message(&payload)).await {
                        Ok(ack) => {
                            assert!(!ack.duplicate);
                            break;
                        }
                        Err(error) => {
                            assert!(error.is_retryable(), "{error:?}");
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    }
                }
            }
            // Every node serves all three from its own copy, once the
            // commit has reached it.
            for handle in &handles {
                loop {
                    let batch = handle
                        .read(ReadRequest {
                            queue: queue("orders"),
                            start: ReadStart::Oldest,
                            max_items: 10,
                            max_bytes: 1 << 20,
                            wait_ms: 200,
                        })
                        .await
                        .expect("readable");
                    let payloads: Vec<String> = batch
                        .items
                        .iter()
                        .filter_map(|item| match item {
                            ReadItem::Record(record) => {
                                Some(String::from_utf8_lossy(record.payload()).into_owned())
                            }
                            ReadItem::Gap(_) => None,
                        })
                        .collect();
                    if payloads.len() == 3 {
                        assert_eq!(payloads, ["through-1", "through-2", "through-3"]);
                        break;
                    }
                }
            }
            // And counts them, also behind a cursor. One that no node gave out
            // is turned away for good.
            for handle in &handles {
                let info = handle.queue_info(queue("orders"), None).await;
                let info = info.expect("a count");
                assert_eq!((info.records, info.uncounted), (3, 0));
                let first = info.first.expect("a record").cursor();
                let behind = handle.queue_info(queue("orders"), Some(first)).await;
                assert_eq!(behind, Ok(QueueInfo { records: 2, ..info }));
                let ahead = format!("{}:9:1", first.generation());
                let ahead = Some(ahead.parse().expect("a cursor"));
                let turned = handle.queue_info(queue("orders"), ahead).await;
                assert_eq!(turned, Err(ReadError::InvalidCursor));
                let page = handle.queues(None, 10).await.expect("a page");
                let names = page.queues.iter().map(|entry| entry.queue.as_str());
                assert_eq!(names.collect::<Vec<_>>(), ["orders"]);
            }
            for handle in &handles {
                handle.stop();
            }
        });
        tokio::time::timeout(Duration::from_secs(30), done)
            .await
            .expect("three hosts settle in time");
    }
}
