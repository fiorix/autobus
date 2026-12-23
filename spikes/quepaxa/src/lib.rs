//! A deterministic in-memory host for `quepaxa` replicas, used to check the
//! contracts the registry adapter depends on.
//!
//! One thread, a virtual clock in nanoseconds and a network with a fixed
//! one-way latency. The host follows the crate's driving contract: drain
//! after every call, make records durable before releasing the messages a
//! persist gates, then report the persist.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::time::Duration;

use bytes::Bytes;
use quepaxa::{
    Action, Config, DropReason, Frame, Input, NodeId, ProposalId, Replica, Slot, Timestamp,
};

/// One millisecond of virtual time.
pub const MS: u64 = 1_000_000;
/// One second of virtual time.
pub const SEC: u64 = 1_000 * MS;

/// An application snapshot: the applied payloads through a slot and the
/// replica state that must travel with them.
#[derive(Clone, Debug)]
pub struct Snapshot {
    pub through: u64,
    pub payloads: Vec<Bytes>,
    pub core_state: Bytes,
}

/// One replica with its durable records and its application state.
pub struct Node {
    pub replica: Option<Replica>,
    pub cfg: Config,
    pub starts: u8,
    pub disk: Vec<Bytes>,
    pub applied: Vec<Bytes>,
    pub next_slot: u64,
    pub snapshot: Option<Snapshot>,
    pub committed: Vec<(ProposalId, Slot)>,
    pub ready: Vec<(ProposalId, Slot)>,
    pub reconfigured: Vec<(u64, Slot, Vec<NodeId>)>,
    pub retired: Option<u64>,
    pub dropped: Vec<(ProposalId, DropReason)>,
    /// Virtual time at which each slot was first applied here.
    pub applied_at: BTreeMap<u64, u64>,
    pub persists: u64,
}

/// A set of replicas joined by a network.
pub struct Cluster {
    pub nodes: BTreeMap<u32, Node>,
    pub now: u64,
    /// One-way delay of every message.
    pub latency: u64,
    /// Directed links that drop everything.
    pub cut: BTreeSet<(u32, u32)>,
    net: VecDeque<(u64, u32, u32, Bytes)>,
    pub delivered: u64,
}

/// A configuration for replica `id` of a cluster with `members`. The seed
/// differs per replica and per start, as the crate requires.
pub fn config(cluster_id: [u8; 16], id: u32, members: &[u32], start: u8) -> Config {
    let mut seed = [0u8; 32];
    seed[..4].copy_from_slice(&id.to_le_bytes());
    seed[4] = start;
    Config::new(
        cluster_id,
        NodeId(id),
        members.iter().copied().map(NodeId).collect(),
        seed,
    )
}

impl Cluster {
    pub fn new(latency: u64) -> Self {
        Self {
            nodes: BTreeMap::new(),
            now: 0,
            latency,
            cut: BTreeSet::new(),
            net: VecDeque::new(),
            delivered: 0,
        }
    }

    /// Starts a fresh replica from empty storage.
    pub fn bootstrap(&mut self, cfg: Config) {
        let id = cfg.id.0;
        let replica = Replica::bootstrap(cfg.clone(), Timestamp(self.now)).expect("valid config");
        self.install(id, cfg, replica, Vec::new(), None);
    }

    /// Starts a replica of a new cluster from a snapshot of an old one.
    pub fn recover(&mut self, cfg: Config, snapshot: Snapshot) {
        let id = cfg.id.0;
        let replica = Replica::recover_new_cluster(
            cfg.clone(),
            Slot(snapshot.through),
            snapshot.core_state.clone(),
            Timestamp(self.now),
        )
        .expect("recovers into the new cluster");
        // The new replica's own core state differs from the old cluster's:
        // re-take it once the checkpoint is drained.
        self.install(
            id,
            cfg,
            replica,
            snapshot.payloads.clone(),
            Some(snapshot.through),
        );
        let core_state = self.replica(id).core_state();
        self.node(id).snapshot = Some(Snapshot {
            through: snapshot.through,
            payloads: snapshot.payloads,
            core_state,
        });
    }

    fn install(
        &mut self,
        id: u32,
        cfg: Config,
        replica: Replica,
        applied: Vec<Bytes>,
        through: Option<u64>,
    ) {
        self.nodes.insert(
            id,
            Node {
                replica: Some(replica),
                cfg,
                starts: 0,
                disk: Vec::new(),
                applied,
                next_slot: through.map_or(0, |t| t + 1),
                snapshot: None,
                committed: Vec::new(),
                ready: Vec::new(),
                reconfigured: Vec::new(),
                retired: None,
                dropped: Vec::new(),
                applied_at: BTreeMap::new(),
                persists: 0,
            },
        );
        self.drain(id);
    }

    pub fn node(&mut self, id: u32) -> &mut Node {
        self.nodes.get_mut(&id).expect("known replica")
    }

    pub fn replica(&mut self, id: u32) -> &mut Replica {
        self.node(id).replica.as_mut().expect("replica is up")
    }

    pub fn is_up(&self, id: u32) -> bool {
        self.nodes[&id].replica.is_some()
    }

    pub fn propose(&mut self, id: u32, payload: &str) -> ProposalId {
        let now = Timestamp(self.now);
        let proposal = self
            .replica(id)
            .propose(now, Bytes::copy_from_slice(payload.as_bytes()))
            .expect("accepted");
        self.drain(id);
        proposal
    }

    pub fn read_barrier(&mut self, id: u32) -> ProposalId {
        let now = Timestamp(self.now);
        let barrier = self.replica(id).read_barrier(now).expect("accepted");
        self.drain(id);
        barrier
    }

    pub fn reconfigure(
        &mut self,
        id: u32,
        members: &[u32],
        leaders: &[u32],
    ) -> Result<ProposalId, quepaxa::Error> {
        let now = Timestamp(self.now);
        let members = members.iter().copied().map(NodeId).collect();
        let leaders = leaders.iter().copied().map(NodeId).collect();
        let result = self
            .replica(id)
            .propose_reconfiguration(now, members, leaders);
        self.drain(id);
        result
    }

    /// Loses the replica's memory and keeps its disk.
    pub fn crash(&mut self, id: u32) {
        let node = self.node(id);
        node.replica = None;
        node.applied.clear();
        node.next_slot = 0;
        self.net.retain(|(_, _, to, _)| *to != id);
    }

    /// Restarts the replica from its disk and its own latest snapshot.
    pub fn restart(&mut self, id: u32) {
        let now = Timestamp(self.now);
        let node = self.node(id);
        node.starts += 1;
        let mut cfg = node.cfg.clone();
        cfg.seed[4] = node.starts;
        let replica = Replica::new(cfg, node.disk.clone(), now).expect("recovers from its disk");
        node.replica = Some(replica);
        if let Some(snapshot) = node.snapshot.clone() {
            node.applied = snapshot.payloads;
            node.next_slot = snapshot.through + 1;
            self.drain(id);
            self.replica(id)
                .install_snapshot(now, Slot(snapshot.through), snapshot.core_state)
                .expect("own snapshot is valid");
        }
        self.drain(id);
    }

    /// Takes an application snapshot and lets the replica drop the log it
    /// covers.
    pub fn snapshot_and_compact(&mut self, id: u32) -> Snapshot {
        let now = Timestamp(self.now);
        let node = self.node(id);
        let through = node.next_slot.checked_sub(1).expect("something applied");
        let core_state = node.replica.as_ref().expect("up").core_state();
        let snapshot = Snapshot {
            through,
            payloads: node.applied.clone(),
            core_state: core_state.clone(),
        };
        node.snapshot = Some(snapshot.clone());
        self.replica(id)
            .compact(now, Slot(through), core_state)
            .expect("valid compaction");
        self.drain(id);
        snapshot
    }

    /// Takes an application snapshot without compacting, as an exporter
    /// would.
    pub fn export_snapshot(&mut self, id: u32) -> Snapshot {
        let node = self.node(id);
        let through = node.next_slot.checked_sub(1).expect("something applied");
        Snapshot {
            through,
            payloads: node.applied.clone(),
            core_state: node.replica.as_ref().expect("up").core_state(),
        }
    }

    /// Runs the cluster for `limit` of virtual time.
    pub fn run_for(&mut self, limit: u64) {
        self.run_until(limit, |_| false);
    }

    /// Runs until `done` holds or `limit` of virtual time passes. Returns
    /// whether `done` held.
    pub fn run_until(&mut self, limit: u64, mut done: impl FnMut(&mut Self) -> bool) -> bool {
        let end = self.now + limit;
        loop {
            while self.net.front().is_some_and(|(at, ..)| *at <= self.now) {
                let (_, from, to, bytes) = self.net.pop_front().expect("checked");
                let down = self.nodes.get(&to).is_none_or(|n| n.replica.is_none());
                if down || self.cut.contains(&(from, to)) {
                    continue;
                }
                let now = Timestamp(self.now);
                self.replica(to)
                    .handle(now, Input::Message(bytes))
                    .expect("drained before");
                self.delivered += 1;
                self.drain(to);
            }
            if done(self) {
                return true;
            }
            let timer = self
                .nodes
                .values()
                .filter_map(|n| n.replica.as_ref()?.next_deadline())
                .map(|t| t.0)
                .min();
            let message = self.net.front().map(|(at, ..)| *at);
            let next = match (timer, message) {
                (Some(a), Some(b)) => a.min(b),
                (a, b) => match a.or(b) {
                    Some(next) => next,
                    None => {
                        self.now = end;
                        return done(self);
                    }
                },
            };
            if next > end {
                self.now = end;
                return done(self);
            }
            self.now = self.now.max(next);
            let ids: Vec<u32> = self.nodes.keys().copied().collect();
            for id in ids {
                let now = Timestamp(self.now);
                let Some(replica) = self.node(id).replica.as_mut() else {
                    continue;
                };
                if replica.next_deadline().is_some_and(|d| d <= now) {
                    replica.handle_timeout(now).expect("drained before");
                    self.drain(id);
                }
            }
        }
    }

    fn poll_into(&mut self, id: u32, queue: &mut VecDeque<Action>) {
        let mut actions = Vec::new();
        if let Some(replica) = self.node(id).replica.as_mut() {
            replica.poll_actions(&mut actions);
        }
        queue.extend(actions);
    }

    fn send(&mut self, from: u32, to: NodeId, frame: Frame) {
        self.net
            .push_back((self.now + self.latency, from, to.0, frame.into_bytes()));
    }

    fn drain(&mut self, id: u32) {
        let mut queue = VecDeque::new();
        self.poll_into(id, &mut queue);
        while let Some(action) = queue.pop_front() {
            match action {
                Action::Persist {
                    id: persist,
                    records,
                    then,
                    mode,
                } => {
                    let node = self.node(id);
                    if mode.is_replace() {
                        node.disk.clear();
                    }
                    node.disk.extend(records.into_iter().map(Frame::into_bytes));
                    node.persists += 1;
                    for out in then {
                        self.send(id, out.to, out.frame);
                    }
                    let now = Timestamp(self.now);
                    self.replica(id)
                        .handle(now, Input::Persisted(persist))
                        .expect("issued id");
                    self.poll_into(id, &mut queue);
                }
                Action::Send(out) => self.send(id, out.to, out.frame),
                Action::Commit { slot, entries } => {
                    let now = self.now;
                    let node = self.node(id);
                    if slot.0 >= node.next_slot {
                        node.applied.extend(entries.into_iter().map(|e| e.payload));
                        node.next_slot = slot.0 + 1;
                        node.applied_at.insert(slot.0, now);
                    }
                }
                Action::Committed { id: proposal, slot } => {
                    self.node(id).committed.push((proposal, slot));
                }
                Action::ReadReady { id: barrier, slot } => {
                    self.node(id).ready.push((barrier, slot));
                }
                Action::Reconfigured {
                    epoch,
                    from,
                    members,
                } => self.node(id).reconfigured.push((epoch, from, members)),
                Action::Retired { epoch } => self.node(id).retired = Some(epoch),
                Action::SnapshotNeeded { peer, through } => {
                    self.install_from(id, peer.0, through, &mut queue);
                }
                Action::Dropped {
                    id: proposal,
                    reason,
                } => self.node(id).dropped.push((proposal, reason)),
                _ => {}
            }
        }
    }

    /// Ships `peer`'s application snapshot to `id`, as a host would out of
    /// band.
    fn install_from(&mut self, id: u32, peer: u32, through: Slot, queue: &mut VecDeque<Action>) {
        let Some(snapshot) = self.nodes.get(&peer).and_then(|n| n.snapshot.clone()) else {
            return;
        };
        if snapshot.through < through.0 {
            return;
        }
        let now = Timestamp(self.now);
        let installed = self.replica(id).install_snapshot(
            now,
            Slot(snapshot.through),
            snapshot.core_state.clone(),
        );
        if installed == Ok(true) {
            let node = self.node(id);
            node.applied = snapshot.payloads.clone();
            node.next_slot = snapshot.through + 1;
            node.snapshot = Some(snapshot);
        }
        self.poll_into(id, queue);
    }

    /// Removes and returns every message waiting on the network.
    pub fn take_outbound(&mut self) -> Vec<Bytes> {
        self.net.drain(..).map(|(_, _, _, bytes)| bytes).collect()
    }

    /// Delivers `bytes` to `to` as if a peer had sent them.
    pub fn inject(&mut self, to: u32, bytes: Bytes) {
        let now = Timestamp(self.now);
        self.replica(to)
            .handle(now, Input::Message(bytes))
            .expect("drained before");
        self.drain(to);
    }

    /// Proposes `count` payloads at `id`, one per `interval`, running the
    /// cluster in between.
    pub fn write(&mut self, id: u32, prefix: &str, count: usize, interval: u64) {
        for k in 0..count {
            self.propose(id, &format!("{prefix}{k}"));
            self.run_for(interval);
        }
    }

    /// The payloads `id` has applied, as text.
    pub fn applied(&self, id: u32) -> Vec<String> {
        self.nodes[&id]
            .applied
            .iter()
            .map(|p| String::from_utf8_lossy(p).into_owned())
            .collect()
    }
}

/// An observer's configuration: the cluster's original configuration under
/// an id that is not a member, polling for decided slots.
pub fn observer(cluster_id: [u8; 16], id: u32, members: &[u32], follow: Duration) -> Config {
    let mut cfg = config(cluster_id, id, members, 0);
    cfg.follow_interval = Some(follow);
    cfg
}
