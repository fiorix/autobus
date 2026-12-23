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
use std::rc::Rc;
use std::sync::Arc;

use autobus_core::hash::shard_of;
use autobus_core::id::{ClusterId, Incarnation, NodeId, NodeKey, Roles, Slot};
use autobus_core::ingress::{Publish, PublishError, ReadRequest, ReadStart};
use autobus_core::peer::{LinkClass, Origin, PeerId};
use autobus_core::queue::QueueName;
use autobus_core::registry::{
    Applied, Bootstrap, Changed, Command, Outcome, Proposal, ProposalId, RegistryClient,
    RegistryEvent, RegistryView, RequestId, Settings,
};
use autobus_core::time::MonoTime;
use autobus_registry::{Registry, SCHEMA_VERSION, TestNode};
use autobus_shard::sequencer::Limits;
use autobus_storage::Memory;
use bytes::Bytes;

use super::{ADMIN, GENERATION, SHARDS, Stepped, TestClock, delivered, queue, storage_config};
use crate::{Config, Core, Outbound, Status};

// The one applied log and everything that was applied to it.
struct Log {
    registry: Registry,
    applied: Vec<(Command, Outcome)>,
}

// One node's handle on the shared log.
struct Voice {
    log: Rc<RefCell<Log>>,
    pending: VecDeque<(RequestId, Vec<Command>)>,
    barriers: VecDeque<(RequestId, MonoTime)>,
    events: VecDeque<RegistryEvent>,
    requests: u64,
    process: [u8; 16],
    boot: Option<Incarnation>,
    // The last slot this node was shown.
    seen: Slot,
}

impl RegistryClient for Voice {
    fn view(&self) -> Arc<RegistryView> {
        self.log.borrow().registry.view().expect("bootstrapped")
    }

    fn submit(&mut self, commands: Vec<Command>) -> RequestId {
        self.requests += 1;
        let request = RequestId(self.requests);
        self.pending.push_back((request, commands));
        request
    }

    fn read_barrier(&mut self, now: MonoTime) -> RequestId {
        self.requests += 1;
        let request = RequestId(self.requests);
        self.barriers.push_back((request, now));
        request
    }

    fn poll(&mut self) -> Option<RegistryEvent> {
        if let Some(event) = self.events.pop_front() {
            return Some(event);
        }
        if let Some((request, commands)) = self.pending.pop_front() {
            let booting = matches!(commands[..], [Command::Boot { .. }]);
            let proposal = Proposal {
                version: SCHEMA_VERSION,
                id: ProposalId {
                    process: self.process,
                    seq: request.0,
                },
                from: if booting { None } else { self.boot },
                commands: commands.clone(),
            };
            let mut log = self.log.borrow_mut();
            let slot = log.registry.next_slot();
            let entry = log.registry.apply(slot, &proposal).expect("in order");
            if let [Ok(Applied::Boot { incarnation })] = entry.outcomes[..] {
                self.boot = Some(incarnation);
            }
            log.applied
                .extend(commands.into_iter().zip(entry.outcomes.iter().cloned()));
            self.seen = slot;
            // The view also holds what others applied since this node
            // last looked.
            self.events.push_back(RegistryEvent::Applied {
                view: log.registry.view().expect("bootstrapped"),
                changed: Changed {
                    all: true,
                    ..Changed::default()
                },
            });
            self.events.push_back(RegistryEvent::Completed {
                request,
                slot,
                outcomes: entry.outcomes,
            });
            return self.events.pop_front();
        }
        let view = self.view();
        if view.applied > self.seen {
            self.seen = view.applied;
            return Some(RegistryEvent::Applied {
                view,
                changed: Changed {
                    all: true,
                    ..Changed::default()
                },
            });
        }
        let (request, started) = self.barriers.pop_front()?;
        Some(RegistryEvent::Barrier {
            request,
            started,
            slot: self.seen,
        })
    }
}

struct Member {
    disk: Memory,
    core: Option<Core<Stepped, Voice, TestClock>>,
    starts: u8,
}

struct Cluster {
    log: Rc<RefCell<Log>>,
    clock: TestClock,
    // Node `n` is `members[n - 1]`.
    members: Vec<Member>,
    // The connection each node has dialed to each other node, by class.
    links: BTreeMap<(u64, u64, LinkClass), u64>,
    link_seq: u64,
    // Pairs that cannot reach each other.
    cut: BTreeSet<(u64, u64)>,
    token: u64,
}

type Acked = Result<(u32, u64, bool), PublishError>;

impl Cluster {
    // Three nodes, all of them voters, storage and sequencer, at R = 3,
    // started and settled.
    fn new() -> Self {
        let bootstrap = Bootstrap {
            cluster_id: ClusterId([0xc1; 16]),
            generation: GENERATION,
            cluster_version: 1,
            shard_count: SHARDS,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings {
                replication: 3,
                ..Settings::default()
            },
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
        let registry =
            Registry::with_nodes(bootstrap, vec![other.clone(), other]).expect("a cluster");
        let mut cluster = Self {
            log: Rc::new(RefCell::new(Log {
                registry,
                applied: Vec::new(),
            })),
            clock: TestClock::default(),
            members: (0..3)
                .map(|_| Member {
                    disk: Memory::default(),
                    core: None,
                    starts: 0,
                })
                .collect(),
            links: BTreeMap::new(),
            link_seq: 0,
            cut: BTreeSet::new(),
            token: 0,
        };
        for node in 1..=3 {
            cluster.start(node);
        }
        cluster
    }

    fn start(&mut self, node: u64) {
        let seen = self.view().applied;
        let member = &mut self.members[node as usize - 1];
        assert!(member.core.is_none(), "one process at a time");
        member.starts += 1;
        let nonce = [node as u8 * 16 + member.starts; 16];
        let store = Stepped::new(member.disk.open(storage_config()).expect("opens"));
        let voice = Voice {
            log: Rc::clone(&self.log),
            pending: VecDeque::new(),
            barriers: VecDeque::new(),
            events: VecDeque::new(),
            requests: 0,
            process: nonce,
            boot: None,
            seen,
        };
        let config = Config {
            node: NodeId(node),
            nonce,
            binary_version: "0.1.0".to_owned(),
            max_cluster_version: 1,
            limits: Limits::default(),
            admission_budget_ms: 100,
            shutdown_seal_grace_ms: 5_000,
        };
        member.core = Some(Core::new(config, store, voice, self.clock.clone()));
        self.settle();
    }

    fn view(&self) -> Arc<RegistryView> {
        self.log.borrow().registry.view().expect("bootstrapped")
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
        match outbound {
            Outbound::To { to, class, .. } => {
                let to = to.0;
                if self.cut.contains(&(from, to)) || !self.running(to) {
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
                let origin = Origin {
                    peer: self.peer_id(from),
                    class,
                    dialed: false,
                    link,
                };
                let Outbound::To { message, .. } = outbound else {
                    return;
                };
                self.core(to).peer(origin, message);
            }
            Outbound::Reply { origin, message } => {
                let to = origin.peer.node.0;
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
                self.core(to).peer(back, message);
            }
        }
    }

    // One round: every node looks at the registry and its store, and what
    // it then has to say is carried. Returns whether anything moved.
    fn round(&mut self) -> bool {
        let before = self.view().applied;
        let mut moved = false;
        for node in 1..=3 {
            if !self.running(node) {
                continue;
            }
            self.core(node).poll();
            for outbound in self.core(node).take_outbound() {
                moved = true;
                self.carry(node, outbound);
            }
        }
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
        self.clock.0.0.set(self.clock.0.0.get() + ms);
        self.settle();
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

    fn heal(&mut self, a: u64, b: u64) {
        self.cut.remove(&(a, b));
        self.cut.remove(&(b, a));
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
        self.core(node).publish(
            token,
            Publish {
                queue: queue(name),
                msg_id: msg_id.map(|id| Bytes::copy_from_slice(id.as_bytes())),
                headers: Bytes::new(),
                payload: Bytes::from(format!("payload-{token}")),
                expected_generation: None,
                min_dedup_ms: None,
            },
        );
        token
    }

    fn acked(&mut self, node: u64, token: u64) -> Option<Acked> {
        self.core(node)
            .take_acks()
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
        let mut reads = self.core(node).take_reads();
        let (_, result) = reads.pop().expect("a batch");
        delivered(&result.expect("readable"))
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
