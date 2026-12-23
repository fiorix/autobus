//! The state machines of this crate joined to one another and to the model
//! store, with registry transitions applied by hand.
//!
//! Each machine is tested on its own elsewhere. These tests check that what
//! one sends is what another accepts, through a handoff end to end. An
//! oracle watches every publish, store, registry state and read on the way.

use std::collections::BTreeMap;
use std::sync::Arc;

use autobus_core::id::{Incarnation, NodeId, Offset, ShardId, Slot};
use autobus_core::ingress::{Publish, PublishError, ReadBatch, ReadItem, ReadRequest, ReadStart};
use autobus_core::peer::{Origin, PeerId};
use autobus_core::range::LossRange;
use autobus_core::registry::{Command, Decision, EpochView, Phase, RegistryView, StopEvidence};
use autobus_core::store::{LocalStore, Started, StoreEvent, StoreOp, StoreReply};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Reply, Request};
use bytes::Bytes;

use crate::coordinator::{self, Coordinator};
use crate::model::{ModelStore, epoch_view, incarnation, key, offset, queue, view};
use crate::oracle::{Oracle, hold};
use crate::reader::{Reader, Step};
use crate::replica::{self, Replica};
use crate::sequencer::{self, IdReadiness, Limits, Sequencer, Token};

const WALL: u64 = 1_800_000_000_000;

struct Node {
    replica: Replica,
    store: ModelStore,
}

// Epoch, offset and duplicate flag of an acknowledgement, or the refusal.
type Outcome = Result<(u32, u64, bool), PublishError>;

// A handful of nodes, one sequencer and one coordinator, with every
// message delivered at once and every store IO completed at once.
struct World {
    nodes: BTreeMap<u64, Node>,
    sequencer: Option<Sequencer>,
    coordinator: Coordinator,
    // The node that runs the sequencer and the coordinator.
    home: Incarnation,
    acks: Vec<(Token, Outcome)>,
    proposals: Vec<Vec<Command>>,
    now: MonoTime,
    // The registry state last applied.
    view: Arc<RegistryView>,
    oracle: Oracle,
}

fn boot(store: &mut ModelStore, boot: Incarnation) {
    store
        .submit(StoreOp::BeginBoot(boot), MonoTime::ZERO)
        .expect("boot accepted");
    store.settle();
    while store.poll().is_some() {}
}

impl World {
    fn new(view: Arc<RegistryView>, boots: &[Incarnation], home: Incarnation) -> Self {
        let nodes = boots
            .iter()
            .map(|incarnation| {
                let mut store = ModelStore::new();
                boot(&mut store, *incarnation);
                let replica = Replica::new(*incarnation, Arc::clone(&view));
                (incarnation.node.0, Node { replica, store })
            })
            .collect();
        Self {
            nodes,
            sequencer: None,
            coordinator: Coordinator::new(home, Arc::clone(&view)),
            home,
            acks: Vec::new(),
            proposals: Vec::new(),
            now: MonoTime::ZERO,
            oracle: Oracle::new(view.cluster.settings.dedup_window_ms),
            view,
        }
    }

    fn sequence(&mut self, view: &Arc<RegistryView>, epoch: u32, ids: IdReadiness) {
        let epoch = view.epoch(key(0, epoch)).expect("epoch").clone();
        self.sequencer = Some(Sequencer::new(
            &epoch,
            self.home,
            Arc::clone(view),
            Limits::default(),
            ids,
            self.now,
        ));
    }

    fn now_ms(&self) -> u64 {
        self.now.saturating_since(MonoTime::ZERO).as_millis() as u64
    }

    fn apply(&mut self, view: &Arc<RegistryView>) {
        self.view = Arc::clone(view);
        hold(self.oracle.applied(view, self.now_ms()));
        for node in self.nodes.values_mut() {
            node.replica.on_view(Arc::clone(view));
        }
        let mut out = Vec::new();
        if let Some(sequencer) = &mut self.sequencer {
            sequencer.on_view(self.now, Arc::clone(view), &mut out);
        }
        self.route_sequencer(out);
        let mut out = Vec::new();
        self.coordinator
            .on_view(self.now, Arc::clone(view), &mut out);
        self.route_coordinator(out);
    }

    fn publish(&mut self, token: Token, queue_name: &str, msg_id: Option<&str>) {
        let publish = Publish {
            queue: queue(queue_name),
            msg_id: msg_id.map(|id| Bytes::copy_from_slice(id.as_bytes())),
            headers: Bytes::new(),
            payload: Bytes::from(format!("payload-{token}")),
            expected_generation: None,
            min_dedup_ms: None,
        };
        let now_ms = self.now_ms();
        self.oracle.invoke(token, ShardId(0), &publish, now_ms);
        let mut out = Vec::new();
        let now = self.now;
        self.sequencer
            .as_mut()
            .expect("a sequencer")
            .publish(now, WALL, token, publish, &mut out);
        self.route_sequencer(out);
    }

    fn route_sequencer(&mut self, out: Vec<sequencer::Output>) {
        for output in out {
            match output {
                sequencer::Output::Send { to, request } => {
                    if let Request::Store(store) = &request {
                        let now_ms = self.now_ms();
                        for record in &store.records {
                            let key = store.member.key;
                            hold(self.oracle.assigned(key, record, &self.view, now_ms));
                        }
                    }
                    self.deliver(self.home.node, to, request)
                }
                sequencer::Output::Ack { token, result } => {
                    let now_ms = self.now_ms();
                    hold(self.oracle.outcome(token, &result, &self.view, now_ms));
                    self.acks.push((
                        token,
                        result.map(|ack| {
                            (
                                ack.position.epoch().get(),
                                ack.position.offset().get(),
                                ack.duplicate,
                            )
                        }),
                    ))
                }
                sequencer::Output::Propose(command) => self.proposals.push(vec![command]),
                sequencer::Output::Reply { reply, .. } => self.reply_to_coordinator(reply),
                sequencer::Output::CatchUp { .. } => {}
            }
        }
    }

    fn route_coordinator(&mut self, out: Vec<coordinator::Output>) {
        for output in out {
            match output {
                coordinator::Output::Send { to, request } => {
                    self.deliver(self.home.node, to, request)
                }
                coordinator::Output::Propose(commands) => self.proposals.push(commands),
                coordinator::Output::Verify {
                    key,
                    decided_at,
                    range,
                } => {
                    let home = self.home.node.0;
                    let store = &mut self.nodes.get_mut(&home).expect("home node").store;
                    store
                        .submit(
                            StoreOp::Verify {
                                key,
                                decided_at,
                                range,
                            },
                            self.now,
                        )
                        .expect("verify accepted");
                    store.settle();
                    let mut out = Vec::new();
                    while let Some(event) = store.poll() {
                        if let StoreEvent::Complete {
                            result: Ok(StoreReply::Verified(receipt)),
                            ..
                        } = event
                        {
                            self.coordinator.on_verified(self.now, receipt, &mut out);
                        }
                    }
                    self.route_coordinator(out);
                }
            }
        }
    }

    // Delivers a request to node `to` and carries every reply back.
    fn deliver(&mut self, from: NodeId, to: NodeId, request: Request) {
        if let Request::Stop(stop) = &request {
            // A stop goes to the process that runs the sequencer, or to a
            // later boot of its node.
            let mut out = Vec::new();
            match &mut self.sequencer {
                Some(sequencer) if sequencer.key() == stop.key => {
                    sequencer.on_stop(from, *stop, &mut out);
                }
                _ => {
                    if let Some(reply) = coordinator::exited(self.home, stop) {
                        self.reply_to_coordinator(reply);
                    }
                }
            }
            self.route_sequencer(out);
            return;
        }
        let Some(node) = self.nodes.get_mut(&to.0) else {
            return;
        };
        // Every request of these scenarios comes from the one process
        // that sequences and coordinates.
        let origin = Origin {
            peer: PeerId {
                node: from,
                boot: Some(self.home.boot_slot),
            },
            class: request.class(),
            dialed: false,
            link: 1,
        };
        let mut out = Vec::new();
        node.replica
            .on_request(&mut node.store, self.now, origin, request, &mut out);
        loop {
            node.store.settle();
            let mut progressed = false;
            while let Some(event) = node.store.poll() {
                progressed = true;
                node.replica
                    .on_store_event(&mut node.store, self.now, event, &mut out);
            }
            if !progressed && node.store.pending() == 0 {
                break;
            }
        }
        for output in out {
            if let replica::Output::Reply { reply, .. } | replica::Output::Report { reply, .. } =
                output
            {
                match reply {
                    Reply::Store { .. } | Reply::Durable { .. } => {
                        let mut out = Vec::new();
                        if let Some(sequencer) = &mut self.sequencer {
                            sequencer.on_reply(self.now, reply, &mut out);
                        }
                        self.route_sequencer(out);
                    }
                    other => self.reply_to_coordinator(other),
                }
            }
        }
    }

    fn reply_to_coordinator(&mut self, reply: Reply) {
        let mut out = Vec::new();
        self.coordinator.on_reply(self.now, reply, &mut out);
        self.route_coordinator(out);
    }

    // Reads `queue_name` from the home node's store.
    fn read(&mut self, view: &RegistryView, queue_name: &str, start: ReadStart) -> ReadBatch {
        let shard = view.shard(ShardId(0)).expect("shard");
        let committed = self
            .sequencer
            .as_ref()
            .filter(|s| shard.current == Some(s.key()))
            .map_or(Offset::ZERO, Sequencer::committed);
        let from_oldest = matches!(start, ReadStart::Oldest);
        let request = ReadRequest {
            queue: queue(queue_name),
            start,
            max_items: 100,
            max_bytes: 1 << 20,
            wait_ms: 0,
        };
        let mut reader = Reader::new(request, view, shard, committed).expect("valid read");
        let store = &mut self
            .nodes
            .get_mut(&self.home.node.0)
            .expect("home node")
            .store;
        let (batch, complete) = loop {
            match reader.step(shard, committed, MonoTime::ZERO) {
                Step::Read(op) => match store.submit(StoreOp::Read(op.clone()), MonoTime::ZERO) {
                    Ok(Started::Ready(StoreReply::Page(page))) => {
                        reader.on_page(shard, committed, &op, page);
                    }
                    Ok(other) => panic!("unexpected {other:?}"),
                    Err(error) => reader.on_error(error),
                },
                Step::Idle => break (reader.finish().expect("batch"), true),
                Step::Done(result) => break (result.expect("batch"), false),
            }
        };
        if from_oldest {
            let verdict = self
                .oracle
                .read(shard, &queue(queue_name), committed, &batch, complete);
            hold(verdict);
        }
        batch
    }
}

fn delivered(batch: &ReadBatch) -> Vec<String> {
    batch
        .items
        .iter()
        .map(|item| match item {
            ReadItem::Record(record) => {
                let position = record.position();
                format!("{}:{}", position.epoch(), position.offset())
            }
            ReadItem::Gap(gap) => format!("gap>{}", &gap.next_after.to_string()[33..]),
        })
        .collect()
}

fn decide(epoch: &mut EpochView, end: u64, losses: Vec<LossRange>, committed: u64, at: u64) {
    epoch.committed_prefix = offset(committed);
    epoch.durable = vec![offset(end); epoch.replicas.len()];
    epoch.decision = Some(Decision {
        decided_at: Slot(at),
        version: 0,
        end: offset(end),
        losses,
        sources: Vec::new(),
        retained_bytes: 0,
    });
}

#[test]
fn three_members_commit_in_order_and_a_planned_handoff_seals_clean() {
    let boots: Vec<Incarnation> = (1..=3).map(|node| incarnation(node, 4 + node)).collect();
    let home = boots[0];
    let open = view(10, vec![epoch_view(1, home, &boots, 8, Phase::Open)]);
    let mut world = World::new(Arc::clone(&open), &boots, home);
    world.sequence(&open, 1, IdReadiness::Ready);

    world.publish(1, "orders", None);
    world.publish(2, "other", None);
    world.publish(3, "orders", Some("m3"));
    world.publish(4, "orders", Some("m3"));
    assert_eq!(
        world.acks,
        [
            (1, Ok((1, 1, false))),
            (2, Ok((1, 2, false))),
            (3, Ok((1, 3, false))),
            (4, Ok((1, 3, true))),
        ]
    );
    let batch = world.read(&open, "orders", ReadStart::Oldest);
    assert_eq!(delivered(&batch), ["1:1", "1:3"]);
    assert_eq!(batch.next_after.to_string()[33..], *"1:3");

    // The registry moves the shard to epoch 2 on the same nodes.
    let mut old = epoch_view(1, home, &boots, 8, Phase::Closing);
    old.superseded = Some(Slot(11));
    let closing = view(11, vec![old, epoch_view(2, home, &boots, 11, Phase::Open)]);
    world.apply(&closing);
    // Every member fenced, flushed and answered clean: one proposal.
    let [commands] = &world.proposals[..] else {
        panic!("expected one proposal, got {:?}", world.proposals);
    };
    let [
        Command::SealClean {
            key: sealed,
            answers,
            ..
        },
    ] = &commands[..]
    else {
        panic!("expected SealClean, got {commands:?}");
    };
    assert_eq!(*sealed, key(0, 1));
    assert_eq!(answers.len(), 3);
    for answer in answers {
        let tail = answer.tail.as_ref().expect("a tail report");
        assert!(tail.clean);
        assert_eq!(tail.tail, offset(3));
        assert_eq!(answer.fence.applied, Slot(11));
    }
    // The old sequencer issues nothing new.
    world.publish(5, "orders", None);
    assert_eq!(
        world.acks.last(),
        Some(&(5, Err(PublishError::ShardUnavailable)))
    );
}

#[test]
fn an_unclean_restart_of_a_single_node_ends_in_an_explicit_loss_gap() {
    let first = incarnation(1, 5);
    let open = view(10, vec![epoch_view(1, first, &[first], 8, Phase::Open)]);
    let mut world = World::new(Arc::clone(&open), &[first], first);
    world.sequence(&open, 1, IdReadiness::Ready);
    world.publish(1, "orders", None);
    world.publish(2, "orders", None);
    // Two records reach the disk; a third is acknowledged from memory.
    let store = &mut world.nodes.get_mut(&1).expect("node").store;
    store
        .submit(StoreOp::Flush, MonoTime::ZERO)
        .expect("flush accepted");
    store.settle();
    while store.poll().is_some() {}
    world.publish(3, "orders", None);
    assert_eq!(world.acks.len(), 3);

    // The process dies and boots again at slot 20.
    let second = incarnation(1, 20);
    let mut store = std::mem::replace(
        &mut world.nodes.get_mut(&1).expect("node").store,
        ModelStore::new(),
    );
    store.crash();
    assert_eq!(store.startup().last_boot, Some(first));
    assert!(!store.startup().clean_shutdown);
    boot(&mut store, second);

    // The boot superseded epoch 1 and placed epoch 2 on the new boot.
    let superseded = |phase: Phase, applied: u64, edit: &dyn Fn(&mut EpochView)| {
        let mut old = epoch_view(1, first, &[first], 8, phase);
        old.superseded = Some(Slot(20));
        edit(&mut old);
        view(
            applied,
            vec![old, epoch_view(2, second, &[second], 20, Phase::Open)],
        )
    };
    let closing = superseded(Phase::Closing, 21, &|_| {});
    // What clients and the wire saw outlives the process.
    let oracle = std::mem::take(&mut world.oracle);
    let mut world = World::new(Arc::clone(&closing), &[], second);
    world.oracle = oracle;
    world.nodes.insert(
        1,
        Node {
            replica: Replica::new(second, Arc::clone(&closing)),
            store,
        },
    );
    world.sequence(&closing, 2, IdReadiness::Incomplete);
    // No end is fixed yet: the successor admits nothing.
    world.publish(10, "orders", None);
    assert_eq!(world.acks, [(10, Err(PublishError::RecoveryInProgress))]);

    world.apply(&closing);
    // The only member answered dirty with its verified prefix.
    let [commands] = &world.proposals[..] else {
        panic!("expected one proposal, got {:?}", world.proposals);
    };
    let [Command::Decided { answers, .. }] = &commands[..] else {
        panic!("expected Decided, got {commands:?}");
    };
    let report = answers[0].tail.as_ref().expect("a tail report");
    assert!(!report.clean);
    assert_eq!(report.tail, offset(2));
    assert_eq!(answers[0].fence.member, first);
    assert_eq!(answers[0].fence.answered_by, second);

    // The registry fixes the end at 2 and declares the rest lost.
    let loss = LossRange::unknown_tail(offset(3)).expect("tail");
    let decided = superseded(Phase::Decided, 22, &|old| {
        decide(old, 2, vec![loss], 0, 22);
    });
    world.proposals.clear();
    world.apply(&decided);
    // The stretch above the proven commit was verified, the earlier boot's
    // exit attested, and both go to the registry in one payload.
    let [commands] = &world.proposals[..] else {
        panic!("expected one proposal, got {:?}", world.proposals);
    };
    let [
        Command::StopSequencer {
            sequencer,
            evidence,
            ..
        },
        Command::Recovered {
            decided_at,
            receipts,
            ..
        },
    ] = &commands[..]
    else {
        panic!("expected StopSequencer and Recovered, got {commands:?}");
    };
    assert_eq!(*sequencer, first);
    assert_eq!(
        *evidence,
        StopEvidence::ProcessExited {
            attested_by: second
        }
    );
    assert_eq!(*decided_at, Slot(22));
    assert_eq!(receipts.len(), 1);
    assert_eq!(receipts[0].holder, second);
    assert_eq!(receipts[0].ranges[0].to_string(), "1:2");

    // With the end fixed, plain publishes flow again; IDs still wait.
    world.publish(11, "orders", None);
    world.publish(12, "orders", Some("m12"));
    assert_eq!(
        world.acks[1..],
        [(11, Ok((2, 1, false))), (12, Err(PublishError::IdNotReady))]
    );
    // Reads stop at the unrecovered boundary: nothing was proven committed.
    let batch = world.read(&decided, "orders", ReadStart::Oldest);
    assert_eq!(delivered(&batch), Vec::<String>::new());

    // Recovered: the surviving records, the gap, then the new epoch.
    let recovered = superseded(Phase::Recovered, 23, &|old| {
        decide(old, 2, vec![loss], 0, 22);
        old.stopped = true;
        old.recovered = Some(Slot(23));
    });
    world.proposals.clear();
    world.apply(&recovered);
    assert!(world.proposals.is_empty(), "nothing is left to recover");
    let batch = world.read(&recovered, "orders", ReadStart::Oldest);
    assert_eq!(delivered(&batch), ["1:1", "1:2", "gap>1:end", "2:1"]);
}
