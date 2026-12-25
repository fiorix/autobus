//! The target can reach one of its two sources. Only its bulk fetches
//! from the first are lost. Its control reply can arrive after repair.

use std::collections::BTreeMap;
use std::sync::Arc;

use autobus_core::id::{
    ClientKey, ClusterId, GenerationId, Incarnation, Member, NodeId, NodeKey, Offset, Roles,
    ShardId,
};
use autobus_core::peer::{LinkClass, Origin, PeerId};
use autobus_core::position::Position;
use autobus_core::queue::QueueName;
use autobus_core::range::OffsetRange;
use autobus_core::record::{Record, RecordFields};
use autobus_core::registry::{
    Applied, Bootstrap, Command, Location, Outcome, Phase, Proposal, ProposalId, RegistryView,
    Rejected, Settings,
};
use autobus_core::store::{LocalStore, StoreOp};
use autobus_core::time::MonoTime;
use autobus_core::wire::{RangeCall, RangeDone, Repair, Reply, Request, Seal, Store, StoreAnswer};
use autobus_registry::{Registry, TestNode};
use autobus_replica::{Output, Replica};
use autobus_shard::coordinator::{Coordinator, Output as Action};
use autobus_storage::{Config, Memory, Worker};

const GENERATION: GenerationId = GenerationId([3; 16]);

fn config() -> Config {
    Config {
        shards: 1,
        max_payload: 512,
        buffer_bytes: 8192,
        tail_bytes: 0,
        segment_bytes: 4096,
        partition_bytes: 8192,
        index_bytes: 32768,
        allocation_step: 4096,
        cold_slots: 1,
        ..Config::default()
    }
}

struct Host {
    boot: Incarnation,
    replica: Replica,
    store: autobus_storage::Store,
    now: MonoTime,
    out: Vec<Output>,
}

impl Host {
    fn open(image: &Memory, boot: Incarnation, view: Arc<RegistryView>) -> Self {
        let mut host = Self {
            boot,
            replica: Replica::new(boot, view),
            store: image.open(config()).unwrap(),
            now: MonoTime::ZERO,
            out: vec![],
        };
        host.store
            .submit(StoreOp::BeginBoot(boot), host.now)
            .unwrap();
        host.drive();
        host
    }

    fn send(&mut self, origin: Origin, request: Request) {
        self.replica
            .on_request(&mut self.store, self.now, origin, request, &mut self.out);
        self.drive();
    }

    fn recheck(&mut self, now: MonoTime, who: Incarnation, call: RangeCall) -> Reply {
        let caller = incoming(who, LinkClass::Control);
        self.now = now;
        self.send(caller, Request::Verify(call));
        let Some(Output::Reply { origin, reply }) = self.out.pop() else {
            panic!("missing recheck of the first source");
        };
        assert_eq!(origin, caller);
        assert!(matches!(&reply, Reply::Range(r)
            if r.call == call && matches!(r.result, Ok(RangeDone::Verified(_)))));
        reply
    }

    fn drive(&mut self) {
        for _ in 0..100 {
            while let Some(event) = self.store.poll() {
                self.replica
                    .on_store_event(&mut self.store, self.now, event, &mut self.out);
            }
            if !self.store.step(Worker::Flusher) && !self.store.step(Worker::Cold(0)) {
                return;
            }
        }
        panic!("store failed to settle");
    }
}

fn apply(registry: &mut Registry, from: Option<Incarnation>, command: Command) -> Applied {
    decide(registry, from, command).unwrap()
}

fn decide(registry: &mut Registry, from: Option<Incarnation>, command: Command) -> Outcome {
    let slot = registry.next_slot();
    let proposal = Proposal {
        version: 1,
        id: ProposalId {
            process: [1; 16],
            seq: slot.0,
        },
        from,
        commands: vec![command],
    };
    registry
        .apply(slot, &proposal)
        .unwrap()
        .outcomes
        .pop()
        .unwrap()
}

// Applies what `who` tells of copies while it waits, and leaves the rest of
// what it wants done.
fn record(registry: &mut Registry, who: Incarnation, actions: &mut Vec<Action>) {
    actions.retain_mut(|action| {
        let Action::Propose(commands) = action else {
            return true;
        };
        commands.retain(|command| {
            let told = matches!(command, Command::Repaired { .. });
            if told {
                // Another one can have recovered the epoch by now.
                let outcome = decide(registry, Some(who), command.clone());
                let late = Err(Rejected::WrongState {
                    phase: Phase::Recovered,
                    version: Some(0),
                });
                assert!(outcome == Ok(Applied::Repaired) || outcome == late);
            }
            !told
        });
        !commands.is_empty()
    });
}

fn incoming(boot: Incarnation, class: LinkClass) -> Origin {
    Origin {
        peer: PeerId {
            node: boot.node,
            boot: Some(boot.boot_slot),
        },
        link: boot.node.0,
        dialed: false,
        class,
    }
}

// Two members stored a record. One seals before the decision. The
// third never received it, so the whole stretch needs three receipts.
fn decided_cluster(disk: &Memory) -> (Registry, [Host; 3]) {
    let founding = Bootstrap {
        cluster_id: ClusterId([1; 16]),
        generation: GENERATION,
        cluster_version: 1,
        shard_count: 1,
        max_payload: 512,
        max_dedup_window_ms: 120_000,
        settings: Settings {
            replication: 3,
            ..Settings::default()
        },
        node_key: NodeKey([1; 32]),
        url: "https://node-1.test".into(),
        zone: None,
        roles: Roles::ALL,
        weight: 1,
        admin_key: ClientKey([8; 32]),
    };
    let node = TestNode {
        roles: Roles::ALL,
        weight: 1,
        zone: None,
    };
    let mut registry = Registry::with_nodes(founding, vec![node; 2]).unwrap();
    for n in 1..=3 {
        apply(
            &mut registry,
            None,
            Command::Boot {
                generation: GENERATION,
                node: NodeId(n),
                expected_prev: None,
                nonce: [n as u8; 16],
                binary_version: "0.1.0".into(),
                max_cluster_version: 1,
            },
        );
    }
    let view = registry.view().unwrap();
    let epoch = view.shard(ShardId(0)).unwrap().current().unwrap();
    let key = epoch.key;
    let sequencer = epoch.sequencer;
    let boots: [Incarnation; 3] = epoch.replicas.clone().try_into().unwrap();
    let mut hosts = boots.map(|boot| {
        let image = Memory::default();
        Host::open(
            if boot == boots[2] { disk } else { &image },
            boot,
            view.clone(),
        )
    });
    let member = |replica| Member {
        key,
        sequencer,
        replica,
    };
    let record = Record::new(RecordFields {
        position: Position::new(GENERATION, key.epoch, Offset::new(1).unwrap()).unwrap(),
        queue: QueueName::new("orders").unwrap(),
        headers: Default::default(),
        timestamp_ms: 10,
        msg_id: None,
        payload: vec![42].into(),
    });
    for host in &mut hosts[..2] {
        let store = Store {
            member: member(host.boot),
            required_slot: view.applied,
            committed: Offset::ZERO,
            records: vec![record.clone()],
        };
        host.send(incoming(sequencer, LinkClass::Data), Request::Store(store));
        assert!(matches!(
            host.out.pop(),
            Some(Output::Reply {
                reply: Reply::Store {
                    answer: StoreAnswer::Stored { .. },
                    ..
                },
                ..
            })
        ));
    }
    apply(
        &mut registry,
        Some(sequencer),
        Command::Reseat {
            key,
            sequencer,
            timed_out: vec![],
            committed: Offset::ZERO,
            durable: vec![],
            unreleased_bytes: 0,
        },
    );
    let closing = registry.view().unwrap();
    let source = &mut hosts[0];
    source.replica.on_view(closing.clone());
    source.send(
        incoming(sequencer, LinkClass::Control),
        Request::Seal(Seal {
            member: member(boots[0]),
            required_slot: closing.applied,
        }),
    );
    let Some(Output::Reply {
        reply: Reply::Sealed(answer),
        ..
    }) = source.out.pop()
    else {
        panic!("expected the sealed tail");
    };
    apply(
        &mut registry,
        Some(sequencer),
        Command::Decided {
            key,
            answers: vec![answer],
            commits: vec![],
            durable: vec![],
        },
    );
    // All takeover ranks are due.
    apply(
        &mut registry,
        Some(sequencer),
        Command::Tick {
            base_seq: 0,
            delta_ms: 45_000,
        },
    );
    for host in &mut hosts {
        host.out.clear();
        host.replica.on_view(registry.view().unwrap());
    }
    (registry, hosts)
}

fn copy(actions: &[Action]) -> Repair {
    let [
        Action::Send {
            request: Request::Repair(repair),
            ..
        },
    ] = actions
    else {
        panic!("expected one repair, got {actions:?}");
    };
    *repair
}

fn caller(
    me: Incarnation,
    hosts: &mut [Host; 3],
    now: MonoTime,
    view: Arc<RegistryView>,
) -> (Coordinator, Repair) {
    let mut coordinator = Coordinator::new(me, view.clone());
    let mut questions = vec![];
    coordinator.on_view(now, view, &mut questions);
    let mut out = vec![];
    for question in questions {
        let Action::Send {
            to,
            request: request @ Request::Verify(_),
        } = question
        else {
            panic!("expected a verification, got {question:?}");
        };
        let host = hosts.iter_mut().find(|h| h.boot.node == to).unwrap();
        host.send(incoming(me, LinkClass::Control), request);
        let Some(Output::Reply { reply, .. }) = host.out.pop() else {
            panic!("missing verification result");
        };
        host.out.clear();
        coordinator.on_reply(now, reply, &mut out);
    }
    (coordinator, copy(&out))
}

// X wins at 0. Y tries at 768 ms and every 504 ms thereafter (4 ms
// control round trip plus a 500 ms pause). If a refusal also rotates
// the source and the target discards the alternative, Y can win at
// 60240, X at 120480, and so on, always using A.
fn recover(contended: bool) {
    let disk = Memory::default();
    let (mut registry, mut hosts) = decided_cluster(&disk);
    let [a, b, t] = hosts.each_ref().map(|h| h.boot);
    let mut coordinators = BTreeMap::new();
    let mut arrivals = BTreeMap::new();
    // In the single-caller case B must hear back from A over control.
    let callers = if contended {
        vec![(a, 0), (b, 768)]
    } else {
        vec![(b, 0)]
    };
    for &(who, at) in &callers {
        let (coordinator, request) = caller(
            who,
            &mut hosts,
            MonoTime::from_millis(at),
            registry.view().unwrap(),
        );
        assert_eq!(request.source, a);
        coordinators.insert(who.node, coordinator);
        arrivals.insert(at, (who, Some(request)));
    }
    let [mut first_source, mut source, mut target] = hosts;
    let mut delayed = None;
    let mut checked = vec![];
    let mut fetched = vec![];
    let mut recovered = vec![];
    while recovered.is_empty() {
        let expiry = target
            .replica
            .next_deadline()
            .map_or(u64::MAX, MonoTime::as_millis);
        let at = arrivals
            .keys()
            .next()
            .copied()
            .unwrap_or(u64::MAX)
            .min(expiry);
        assert!(at <= 120_240, "no working fetch, tried {fetched:?}");
        target.now = MonoTime::from_millis(at);
        if at == expiry {
            target.replica.on_timeout(target.now, &mut target.out);
        }
        if let Some((who, first)) = arrivals.remove(&at) {
            let repair = first.unwrap_or_else(|| {
                let mut out = vec![];
                coordinators
                    .get_mut(&who.node)
                    .unwrap()
                    .on_timeout(target.now, &mut out);
                record(&mut registry, who, &mut out);
                copy(&out)
            });
            target.send(incoming(who, LinkClass::Control), Request::Repair(repair));
        }
        while let Some(output) = target.out.pop() {
            match output {
                Output::Ask {
                    to,
                    request: request @ Request::Fetch(_),
                } => {
                    fetched.push((at, to));
                    if to == a.node {
                        continue;
                    }
                    assert_eq!(to, b.node);
                    source.now = target.now;
                    source.send(incoming(t, LinkClass::Bulk), request);
                    let Some(Output::Reply { reply, .. }) = source.out.pop() else {
                        panic!("missing source page");
                    };
                    let route = Origin {
                        dialed: true,
                        ..incoming(b, LinkClass::Bulk)
                    };
                    target.replica.on_reply(
                        &mut target.store,
                        target.now,
                        route,
                        reply,
                        &mut target.out,
                    );
                    target.drive();
                }
                Output::Reply { origin, reply } => {
                    let who = origin.peer.incarnation(GENERATION).unwrap();
                    let mut out = vec![];
                    let coordinator = coordinators.get_mut(&who.node).unwrap();
                    let now = MonoTime::from_millis(at + 4);
                    coordinator.on_reply(now, reply, &mut out);
                    record(&mut registry, who, &mut out);
                    if let [
                        Action::Send {
                            to,
                            request: Request::Verify(call),
                        },
                    ] = out.as_slice()
                    {
                        assert_eq!((*to, call.to), (a.node, a));
                        checked.push(who.node);
                        let reply = first_source.recheck(now, who, *call);
                        out.clear();
                        if contended {
                            coordinator.on_reply(now, reply, &mut out);
                            record(&mut registry, who, &mut out);
                        } else {
                            assert!(delayed.replace(reply).is_none());
                        }
                    } else if let Some(reply) = delayed.take() {
                        // B repaired T. While A is silent its earlier
                        // receipt cannot supply the third copy.
                        assert!(out.is_empty(), "recovered without A: {out:?}");
                        coordinator.on_reply(now, reply, &mut out);
                        record(&mut registry, who, &mut out);
                        assert!(matches!(out.as_slice(), [Action::Propose(_)]));
                    }
                    if out.is_empty() {
                        assert!(arrivals.insert(at + 504, (who, None)).is_none());
                        continue;
                    }
                    let [Action::Propose(commands)] = out.as_slice() else {
                        panic!("unexpected coordinator output {out:?}");
                    };
                    let [command @ Command::Recovered { key, .. }] = commands.as_slice() else {
                        panic!("unexpected proposal {commands:?}");
                    };
                    assert_eq!(
                        apply(&mut registry, Some(who), command.clone()),
                        Applied::Recovered {
                            all_recovered: true
                        }
                    );
                    recovered.push(*key);
                }
                other => panic!("unexpected target output {other:?}"),
            }
        }
    }
    assert_eq!(recovered.len(), 1);
    assert!(
        checked
            .into_iter()
            .eq(callers.iter().map(|(who, _)| who.node))
    );
    assert!(delayed.is_none());
    let expected = if contended {
        vec![(0, a.node), (60_240, a.node), (120_240, b.node)]
    } else {
        vec![(0, a.node), (60_504, b.node)]
    };
    assert_eq!(fetched, expected);
    let view = registry.view().unwrap();
    // A retry due on a different coordinator must fall away with the
    // applied recovery.
    for coordinator in coordinators.values_mut() {
        let mut out = vec![];
        coordinator.on_view(MonoTime::from_millis(121_000), view.clone(), &mut out);
        coordinator.on_timeout(MonoTime::from_millis(180_000), &mut out);
        assert!(out.is_empty() && coordinator.next_deadline().is_none());
    }
    let epoch = view.epoch(recovered[0]).unwrap();
    assert_eq!(epoch.phase, Phase::Recovered);
    assert_eq!(epoch.locations.len(), 3);
    let one = Offset::new(1).unwrap();
    let range = OffsetRange::new(one, one).unwrap();
    assert!(epoch.locations.contains(&Location {
        node: t.node,
        range,
    }));
    drop(target);
    disk.crash();
    let restart = disk.open(config()).unwrap();
    assert_eq!(restart.startup().copies[0].range, range);
}

#[test]
fn competing_coordinators_reach_the_working_source() {
    recover(true);
}

#[test]
fn one_coordinator_moves_on_after_a_silent_source() {
    recover(false);
}
