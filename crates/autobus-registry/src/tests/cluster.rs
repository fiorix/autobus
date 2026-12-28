//! A network whose nodes all have somebody that listens to them.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Deref, DerefMut};
use std::time::Duration;

use autobus_core::peer::PeerId;
use autobus_core::registry::{RegistryClient, RegistryEvent, RequestId};
use autobus_core::time::MonoTime;

use super::*;
use crate::Network;

/// What stands behind each answer to a request, or `None` for a state.
pub(super) fn order(events: &[RegistryEvent]) -> Vec<Option<RequestId>> {
    let told = events.iter().filter(|event| {
        !matches!(
            event,
            RegistryEvent::Leads(_) | RegistryEvent::ProbeNode { .. }
        )
    });
    told.map(request_of).collect()
}

/// More than any request here needs when a majority is there.
pub(super) const LONG: Duration = Duration::from_secs(20);

pub(super) struct Cluster {
    network: Network,
    /// What each running node reported and no test has looked at.
    heard: BTreeMap<NodeId, Vec<RegistryEvent>>,
    /// Which running nodes said that they lead or do not.
    leads: BTreeMap<NodeId, bool>,
    /// Which running nodes said that the voters hold everything from before
    /// them, or that they may not.
    holds_all: BTreeMap<NodeId, bool>,
    /// The number of the last probe that each running node asked for.
    last_probe: BTreeMap<NodeId, u64>,
    /// The last slot that each node had applied, the ones that are away
    /// included.
    applied: BTreeMap<NodeId, Slot>,
    /// Nodes of which an older process seems to run elsewhere.
    pub twins: BTreeSet<NodeId>,
    /// Nodes that nobody listens to.
    pub deaf: BTreeSet<NodeId>,
    /// Between whom no new connection can be made, although what is there
    /// goes on: who asks for it, and to whom.
    pub refused: BTreeSet<(NodeId, NodeId)>,
    /// Whether nobody ever says what came of looking for a process.
    pub mute: bool,
    /// How long it takes until somebody says so.
    pub slow: Duration,
    /// What came of it and is not said yet: when it will be, to whom, and
    /// the question.
    unsaid: Vec<(MonoTime, NodeId, u64, Option<PeerId>)>,
    /// How often a boot waited until somebody had looked for the one before.
    pub probes: usize,
}

impl Deref for Cluster {
    type Target = Network;

    fn deref(&self) -> &Network {
        &self.network
    }
}

impl DerefMut for Cluster {
    fn deref_mut(&mut self) -> &mut Network {
        &mut self.network
    }
}

/// A cluster of nodes 1, 2 and so on, of which the first `voters` vote.
pub(super) fn cluster(voters: usize, others: usize, shards: u32, seed: u64) -> Cluster {
    let replication = if voters + others < 3 { 1 } else { 3 };
    cluster_of(bootstrap(replication, shards), voters, others, seed)
}

pub(super) fn cluster_of(bootstrap: Bootstrap, voters: usize, others: usize, seed: u64) -> Cluster {
    let nodes = |count| (0..count).map(|_| plain_node()).collect();
    let network = Network::new(bootstrap, nodes(voters - 1), nodes(others), seed);
    around(network.expect("valid"))
}

pub(super) fn around(network: Network) -> Cluster {
    Cluster {
        network,
        heard: BTreeMap::new(),
        leads: BTreeMap::new(),
        holds_all: BTreeMap::new(),
        last_probe: BTreeMap::new(),
        applied: BTreeMap::new(),
        twins: BTreeSet::new(),
        deaf: BTreeSet::new(),
        refused: BTreeSet::new(),
        mute: false,
        slow: Duration::ZERO,
        unsaid: Vec::new(),
        probes: 0,
    }
}

fn request_of(event: &RegistryEvent) -> Option<RequestId> {
    match event {
        RegistryEvent::Completed { request, .. }
        | RegistryEvent::Barrier { request, .. }
        | RegistryEvent::Rehearsed { request, .. }
        | RegistryEvent::Unknown { request }
        | RegistryEvent::Refused { request, .. } => Some(*request),
        _ => None,
    }
}

impl Cluster {
    pub fn up(&self) -> Vec<NodeId> {
        let nodes = self.network.nodes();
        nodes.filter(|node| self.network.is_up(*node)).collect()
    }

    /// Takes what every node reports and answers their questions about each
    /// other.
    fn listen(&mut self) {
        let now = self.now();
        for (_, node, probe, answer) in self.unsaid.extract_if(.., |(at, ..)| *at <= now) {
            if let Some(registry) = self.network.registry(node) {
                registry.probed(probe, answer);
            }
        }
        let nodes = self
            .network
            .nodes()
            .filter(|node| !self.deaf.contains(node));
        for node in nodes.collect::<Vec<_>>() {
            while let Some(event) = self.network.registry(node).and_then(|r| r.poll()) {
                if let RegistryEvent::ProbeNode {
                    probe, node: whom, ..
                } = event
                {
                    let last = self.last_probe.insert(node, probe);
                    assert!(last < Some(probe), "no two have one number");
                    let is_twin = self.twins.contains(&whom);
                    let boot = if is_twin {
                        self.view(node).nodes[&whom].boot
                    } else {
                        self.network.boot_of(whom)
                    };
                    self.probes += usize::from(self.network.holds(node, probe));
                    if self.mute {
                        continue;
                    }
                    let is_up = is_twin || self.network.is_up(whom);
                    let is_refused = self.refused.contains(&(node, whom));
                    let there = is_up && !is_refused && !self.network.is_cut(node, whom);
                    let answer = there.then_some(PeerId { node: whom, boot });
                    if self.slow > Duration::ZERO {
                        let at = self.now() + self.slow;
                        self.unsaid.push((at, node, probe, answer));
                        continue;
                    }
                    let registry = self.network.registry(node).expect("it asked");
                    registry.probed(probe, answer);
                } else if let RegistryEvent::VotersHoldAll(holds_all) = event {
                    let before = self.holds_all.insert(node, holds_all);
                    assert_ne!(before.unwrap_or(false), holds_all, "nothing new");
                } else {
                    if let RegistryEvent::Leads(leads) = event {
                        self.leads.insert(node, leads);
                    }
                    self.heard.entry(node).or_default().push(event);
                }
            }
        }
        self.check_who_holds_all();
    }

    /// Holds what every node says of the voters against what those have.
    fn check_who_holds_all(&mut self) {
        for node in self.up() {
            let applied = self.network.state(node).applied();
            self.applied.insert(node, applied.unwrap_or(Slot(0)));
        }
        for node in self.up() {
            if !self.holds_all(node) || self.deaf.contains(&node) {
                continue;
            }
            let view = self.view(node);
            let cluster = view.cluster.clone();
            let holds = |voter: &&ReplicaId| {
                let mut nodes = view.nodes.iter();
                let node = nodes.find(|(_, node)| node.replica == **voter);
                let applied = node.and_then(|(node, _)| self.applied.get(node));
                applied.is_some_and(|applied| applied.0 + 1 >= cluster.elected.0)
            };
            let count = cluster.voters.iter().filter(holds).count();
            assert!(
                2 * count > cluster.voters.len(),
                "{node} says that enough of {cluster:?} hold all, and {:?}",
                self.applied
            );
        }
    }

    /// Whether `node` takes itself for the leader.
    pub fn leads(&mut self, node: NodeId) -> bool {
        self.network.is_up(node) && self.leads.get(&node).copied().unwrap_or(true)
    }

    /// Whether `node` says that the voters hold everything from before them.
    pub fn holds_all(&self, node: NodeId) -> bool {
        self.holds_all.get(&node).copied().unwrap_or(false)
    }

    /// What `node` reported since the last time.
    pub fn events(&mut self, node: NodeId) -> Vec<RegistryEvent> {
        self.listen();
        self.heard.remove(&node).unwrap_or_default()
    }

    /// Lets time pass, with everybody listening, until `done` or `limit`.
    pub fn wait(&mut self, limit: Duration, mut done: impl FnMut(&mut Self) -> bool) -> bool {
        let end = self.now() + limit;
        loop {
            self.listen();
            if done(self) {
                return true;
            }
            let said = self.unsaid.iter().map(|(at, ..)| *at).min();
            match self.deadline().into_iter().chain(said).min() {
                Some(at) if at <= end => self.network.run(at),
                _ if self.now() < end => self.network.run(end),
                _ => return false,
            }
        }
    }

    pub fn pass(&mut self, time: Duration) {
        self.wait(time, |_| false);
    }

    pub fn view(&mut self, node: NodeId) -> Arc<RegistryView> {
        self.network.registry(node).expect("running").view()
    }

    pub fn crash(&mut self, node: NodeId) {
        self.network.crash(node);
        // The next process counts its requests from the start again.
        self.heard.remove(&node);
        self.leads.remove(&node);
        self.holds_all.remove(&node);
        self.last_probe.remove(&node);
        self.unsaid.retain(|(_, asks, ..)| *asks != node);
    }

    pub fn send(&mut self, node: NodeId, command: Command) -> RequestId {
        let registry = self.network.registry(node).expect("running");
        registry.submit(vec![command])
    }

    /// The answer to `request`, once it is there.
    pub fn answer(&mut self, node: NodeId, request: RequestId) -> Option<RegistryEvent> {
        let mut answer = None;
        self.wait(LONG, |cluster| {
            let heard = cluster.heard.entry(node).or_default();
            if let Some(RegistryEvent::Halted(reason)) =
                heard.iter().find(|e| matches!(e, RegistryEvent::Halted(_)))
            {
                panic!("{node}: {reason:?}");
            }
            let found = heard.iter().position(|e| request_of(e) == Some(request));
            answer = found.map(|at| heard.remove(at));
            answer.is_some()
        });
        answer
    }

    pub fn submit(&mut self, node: NodeId, command: Command) -> Outcome {
        let request = self.send(node, command);
        match self.answer(node, request) {
            Some(RegistryEvent::Completed { outcomes, .. }) => outcomes[0].clone(),
            other => panic!("{node}: {other:?}"),
        }
    }

    pub fn boot_command(&mut self, node: NodeId, nonce: u64) -> Command {
        let mut bytes = [0xb0; 16];
        bytes[..8].copy_from_slice(&nonce.to_le_bytes());
        let generation = self.view(node).active_generation();
        Command::Boot {
            generation: generation.expect("bootstrapped"),
            node,
            expected_prev: self.view(node).nodes[&node].boot,
            nonce: bytes,
            binary_version: "0.1.0".to_owned(),
            max_cluster_version: self.network.binary(node),
        }
    }

    /// Has `node` apply everything that is decided by now.
    pub fn catch_up(&mut self, node: NodeId) {
        let now = self.now();
        let registry = self.network.registry(node).expect("running");
        let barrier = registry.read_barrier(now);
        let caught_up = self.answer(node, barrier);
        assert!(
            matches!(caught_up, Some(RegistryEvent::Barrier { started, .. }) if started == now),
            "{node}: {caught_up:?}"
        );
    }

    /// Catches up with the others and boots, as a process does that starts.
    pub fn boot(&mut self, node: NodeId, nonce: u64) -> Incarnation {
        self.catch_up(node);
        let command = self.boot_command(node, nonce);
        // If a snapshot hides what became of it, the same boot again returns
        // what the first one did.
        let outcomes = (0..5).find_map(|_| {
            let request = self.send(node, command.clone());
            match self.answer(node, request) {
                Some(RegistryEvent::Completed { outcomes, .. }) => Some(outcomes),
                Some(RegistryEvent::Unknown { .. }) => None,
                other => panic!("boot of {node}: {other:?}"),
            }
        });
        match outcomes.as_deref() {
            Some([Ok(Applied::Boot { incarnation })]) => *incarnation,
            other => panic!("boot of {node}: {other:?}"),
        }
    }

    pub fn boot_all(&mut self) {
        for (node, nonce) in self.up().into_iter().zip(1..) {
            self.boot(node, nonce);
        }
        self.level();
    }

    pub fn tick(&mut self, node: NodeId) -> Command {
        Command::Tick {
            base_seq: self.view(node).tick_seq,
            delta_ms: 10,
        }
    }

    /// Lets every running node apply the same slots and compares their
    /// states.
    pub fn level(&mut self) {
        let up = self.up();
        let applied = |cluster: &Self| {
            let applied = up.iter().map(|node| cluster.state(*node).applied());
            applied.collect::<Vec<_>>()
        };
        let level = self.wait(LONG, |cluster| {
            applied(cluster).windows(2).all(|pair| pair[0] == pair[1])
        });
        assert!(level, "{up:?} stay at {:?}", applied(self));
        let digests = up.iter().map(|node| self.state(*node).digest());
        let mut digests = digests.collect::<Vec<_>>();
        digests.dedup();
        assert_eq!(
            digests.len(),
            1,
            "{:?} hold different states",
            applied(self)
        );
    }
}
