use super::*;
use autobus_core::id::{
    ClusterId, Epoch, EpochKey, GenerationId, NodeKey, Offset, ReplicaId, Roles, ShardId,
};
use autobus_core::peer::{LinkClass, PeerId};
use autobus_core::position::Position;
use autobus_core::queue::QueueName;
use autobus_core::record::{Record, RecordFields};
use autobus_core::registry::{
    ClusterView, EpochView, NodeState, NodeView, Settings, ShardView, Trimmed,
};
use autobus_core::store::{Floor, Ticket};
use autobus_storage::{Config, Memory, Store as Engine, Worker};

const NOW: MonoTime = MonoTime::ZERO;
const GENERATION: GenerationId = GenerationId([3; 16]);

fn offset(n: u64) -> Offset {
    Offset::new(n).unwrap()
}

fn boot(node: u64, slot: u64) -> Incarnation {
    Incarnation {
        generation: GENERATION,
        node: NodeId(node),
        boot_slot: Slot(slot),
    }
}

fn member() -> Member {
    Member {
        key: EpochKey {
            generation: GENERATION,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        },
        sequencer: boot(1, 5),
        replica: boot(2, 6),
    }
}

fn origin(class: LinkClass, link: u64) -> Origin {
    Origin {
        peer: PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        },
        class,
        dialed: false,
        link,
    }
}

fn epoch() -> EpochView {
    EpochView {
        key: member().key,
        sequencer: member().sequencer,
        replicas: vec![member().sequencer, member().replica, boot(3, 7)],
        created: Slot(8),
        floor: Offset::ZERO,
        superseded: None,
        phase: Phase::Open,
        last_transition_ms: 0,
        dedup_window_ms: 120_000,
        fenced: Vec::new(),
        committed_prefix: Offset::ZERO,
        durable: vec![Offset::ZERO; 3],
        decision: None,
        stopped: false,
        recovered: None,
        locations: Vec::new(),
        evidence: Arc::default(),
        lacking: Vec::new(),
    }
}

fn with_boot(mut view: Arc<RegistryView>, boot: Incarnation) -> Arc<RegistryView> {
    Arc::make_mut(&mut Arc::make_mut(&mut view).nodes)
        .get_mut(&boot.node)
        .unwrap()
        .boot = Some(boot.boot_slot);
    view
}

fn view(epoch: EpochView, applied: u64) -> Arc<RegistryView> {
    Arc::new(RegistryView {
        applied: Slot(applied),
        time_ms: 0,
        tick_seq: 0,
        cluster: Arc::new(ClusterView {
            cluster_id: ClusterId([1; 16]),
            cluster_version: 1,
            generations: vec![GENERATION],
            begins: vec![Slot(0)],
            destroyed: Default::default(),
            admins_only: false,
            shard_count: 1,
            max_payload: 512,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(1)],
            elected: Slot(1),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new(
            (1..=4)
                .map(|n| {
                    (
                        NodeId(n),
                        NodeView {
                            replica: ReplicaId(n as u32),
                            rebind: None,
                            key: NodeKey([n as u8; 32]),
                            url: format!("ws://node-{n}"),
                            zone: None,
                            roles: Roles::STORAGE,
                            weight: 1,
                            state: NodeState::Active,
                            changed: Slot(n),
                            full: false,
                            up: true,
                            binary: None,
                            boot: Some(Slot(4 + n)),
                            stopped: false,
                            suspected_by: BTreeMap::new(),
                            banned: Vec::new(),
                            compared: false,
                        },
                    )
                })
                .collect(),
        ),
        keys: Arc::default(),
        tokens: Arc::default(),
        shards: vec![Arc::new(ShardView {
            shard: ShardId(0),
            current: epoch.superseded.is_none().then_some(epoch.key),
            high_water: Some(Epoch::FIRST),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: Some(epoch.created),
            write_cap: None,
            id_hold: None,
            epochs: vec![Arc::new(epoch)],
        })],
    })
}

fn append(n: u64) -> Request {
    Request::Store(Store {
        member: member(),
        required_slot: Slot(8),
        committed: Offset::ZERO,
        records: vec![Record::new(RecordFields {
            position: Position::new(GENERATION, Epoch::FIRST, offset(n)).unwrap(),
            queue: QueueName::new("orders").unwrap(),
            headers: Default::default(),
            timestamp_ms: n * 10,
            msg_id: Some(vec![n as u8].into()),
            payload: vec![1; 128].into(),
        })],
    })
}

fn commit(n: u64) -> Request {
    Request::Commit(Commit {
        member: member(),
        committed: offset(n),
    })
}

struct Host {
    replica: Replica,
    store: Engine,
    out: Vec<Output>,
    now: MonoTime,
    // How often the store has told of damage.
    damage: u32,
}

impl Host {
    fn new() -> Self {
        Self::open(&Memory::default(), member().replica)
    }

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
            max_pinned_partition_bytes: Some(0),
            ..Config::default()
        }
    }

    fn open(image: &Memory, boot: Incarnation) -> Self {
        Self::start(image.open(Self::config()).unwrap(), boot)
    }

    fn start(store: Engine, boot: Incarnation) -> Self {
        let mut host = Self {
            replica: Replica::new(boot, view(epoch(), 8)),
            store,
            out: Vec::new(),
            now: NOW,
            damage: 0,
        };
        host.store.submit(StoreOp::BeginBoot(boot), NOW).unwrap();
        host.drive();
        host
    }

    fn send(&mut self, origin: Origin, request: Request) {
        self.replica
            .on_request(&mut self.store, self.now, origin, request, &mut self.out);
    }

    fn drive(&mut self) {
        for _ in 0..100 {
            while let Some(event) = self.store.poll() {
                self.damage += u32::from(matches!(event, StoreEvent::Damage { .. }));
                self.replica
                    .on_store_event(&mut self.store, self.now, event, &mut self.out);
            }
            if !self.store.step(Worker::Flusher) && !self.store.step(Worker::Cold(0)) {
                return;
            }
        }
        panic!("store failed to settle");
    }

    // The store is told by its node, and can know more than the view here.
    fn trim(&mut self, trimmed: Trimmed) {
        let floors = vec![Floor {
            key: member().key,
            trimmed,
        }];
        let applied = Slot(30);
        let told = StoreOp::SetFloors { applied, floors };
        let told = self.store.submit(told, self.now);
        assert_eq!(told, Ok(Started::Ready(StoreReply::Done)));
    }

    fn seal(&mut self, origin: Origin) {
        self.close();
        self.send(origin, seal());
        self.drive();
    }

    fn close(&mut self) {
        let mut closing = epoch();
        closing.phase = Phase::Closing;
        closing.superseded = Some(Slot(9));
        self.replica.on_view(view(closing, 9));
    }

    // Lets the store go on until it has told somebody of the fence.
    fn drive_to_the_fence(&mut self) {
        let is_fenced = |of: &Output| {
            matches!(
                of,
                Output::Reply {
                    reply: Reply::Fenced(_),
                    ..
                }
            )
        };
        while !self.out.iter().any(is_fenced) {
            assert!(self.store.step(Worker::Flusher), "{:?}", self.out);
            while let Some(event) = self.store.poll() {
                self.replica
                    .on_store_event(&mut self.store, self.now, event, &mut self.out);
            }
        }
    }

    // Who was told of the fence and who of the tail, in this order.
    fn told_of_the_end(&mut self) -> (Vec<Origin>, Vec<Origin>) {
        let (mut fenced, mut sealed) = (Vec::new(), Vec::new());
        for output in self.out.drain(..) {
            match output {
                Output::Reply {
                    origin,
                    reply: Reply::Fenced(_),
                } => fenced.push(origin),
                Output::Reply {
                    origin,
                    reply: Reply::Sealed(answer),
                } => {
                    assert_eq!(answer.tail.unwrap().tail, offset(1));
                    assert!(fenced.contains(&origin));
                    sealed.push(origin);
                }
                Output::Report { .. } => {}
                other => panic!("{other:?}"),
            }
        }
        (fenced, sealed)
    }
}

fn seal() -> Request {
    Request::Seal(Seal {
        member: member(),
        required_slot: Slot(9),
    })
}

// The nodes that close an epoch, each over a link of its own.
fn coordinators() -> [Origin; 2] {
    let one = origin(LinkClass::Control, 12);
    let peer = PeerId {
        node: NodeId(3),
        boot: Some(Slot(7)),
    };
    let other = Origin {
        peer,
        link: 13,
        ..one
    };
    [one, other]
}

// One record that is accepted and not written yet, in an epoch that is over.
fn closing() -> Host {
    let mut host = Host::new();
    host.send(origin(LinkClass::Data, 1), append(1));
    host.drive();
    host.out.clear();
    host.close();
    host
}

#[test]
fn rejects_another_boot_and_ignores_bootless_or_misrouted_requests() {
    let mut host = Host::new();
    let link = origin(LinkClass::Data, 1);
    let mut stale = link;
    stale.peer.boot = Some(Slot(4));
    let mut bootless = link;
    bootless.peer.boot = None;
    for bad in [
        bootless,
        Origin {
            dialed: true,
            ..link
        },
        origin(LinkClass::Control, 2),
    ] {
        host.send(bad, append(1));
    }
    host.send(stale, append(1));
    host.drive();
    assert!(matches!(host.out.as_slice(), [Output::Reply {
        origin, reply: Reply::Store {answer: StoreAnswer::Refused(Refusal::Stale), ..},
    }] if *origin == stale));
    host.send(link, append(1));
    host.drive();
    host.send(stale, commit(1));
    host.seal(origin(LinkClass::Control, 3));
    assert!(matches!(host.out.last(), Some(Output::Reply {
        reply: Reply::Sealed(SealAnswer { tail: Some(tail), .. }), ..
    }) if tail.committed == Offset::ZERO && tail.tail == offset(1)));
}

#[test]
fn replies_follow_incoming_links_across_async_work_and_reports_go_to_the_sequencer() {
    let mut host = Host::new();
    let first = origin(LinkClass::Data, 10);
    let second = origin(LinkClass::Data, 11);
    host.send(first, append(1));
    assert!(host.out.is_empty());
    let Request::Store(mut future) = append(2) else {
        unreachable!()
    };
    future.required_slot = Slot(12);
    host.send(second, Request::Store(future));
    host.drive();
    assert!(matches!(host.out.as_slice(), [
        Output::CatchUp { through: Slot(12) },
        Output::Reply { origin: b, reply: Reply::Store { answer: StoreAnswer::Lag(Lag::Behind { applied: Slot(8) }), .. } },
        Output::Reply { origin: a, reply: Reply::Store { answer: StoreAnswer::Stored { .. }, .. } }
    ] if *a == first && *b == second));
    host.out.clear();
    host.send(second, commit(1));
    let control = origin(LinkClass::Control, 12);
    host.seal(control);
    let replies: Vec<_> = host
        .out
        .iter()
        .filter_map(|output| match output {
            Output::Reply { origin, reply } => {
                assert_eq!(*origin, control);
                Some(reply)
            }
            _ => None,
        })
        .collect();
    assert!(matches!(replies.as_slice(), [
        Reply::Fenced(_), Reply::Sealed(SealAnswer {tail: Some(tail), ..})
    ] if tail.committed == offset(1)));
    assert!(host.out.contains(&Output::Report {
        to: member().sequencer.node,
        reply: Reply::Durable {
            member: member(),
            through: offset(1)
        }
    }));
}

#[test]
fn a_late_retry_learns_of_the_trim_and_a_trimmed_epoch_gives_no_tail() {
    let mut host = Host::new();
    let link = origin(LinkClass::Data, 10);
    let ask = |host: &mut Host, n| {
        host.out.clear();
        host.send(link, append(n));
        host.drive();
        let answers = host.out.iter().find_map(|output| match output {
            Output::Reply {
                reply: Reply::Store { answer, .. },
                ..
            } => Some(*answer),
            _ => None,
        });
        answers.expect("an answer to each store")
    };
    let stored = |n| StoreAnswer::Stored { tail: offset(n) };
    let trimmed = |floor| StoreAnswer::Refused(Refusal::Trimmed { floor });
    assert_eq!(ask(&mut host, 1), stored(1));
    host.trim(Trimmed::Through(offset(1)));
    assert_eq!(ask(&mut host, 1), trimmed(offset(1)));
    assert_eq!(ask(&mut host, 2), stored(2));
    host.trim(Trimmed::Whole);
    assert_eq!(ask(&mut host, 2), trimmed(Offset::MAX));
    // Its epoch is recovered, and nobody waits for a tail of it.
    host.out.clear();
    host.seal(origin(LinkClass::Control, 12));
    assert!(host.out.is_empty(), "{:?}", host.out);
}

#[test]
fn a_capped_store_waits_for_the_pin_to_clear_then_retries_the_same_offset() {
    let mut host = Host::new();
    let link = origin(LinkClass::Data, 10);
    host.store
        .set_pins(Slot(8), vec![], vec![member().key])
        .unwrap();
    host.send(link, append(1));
    host.drive();
    assert!(matches!(
        host.out.as_slice(),
        [Output::Reply {
            reply: Reply::Store {
                answer: StoreAnswer::Lag(Lag::RecoveryStalled),
                ..
            },
            ..
        }]
    ));
    host.store.set_pins(Slot(9), vec![], vec![]).unwrap();
    host.replica.on_view(view(epoch(), 9));
    host.out.clear();
    host.send(link, append(1));
    host.drive();
    assert!(matches!(
        host.out.as_slice(),
        [Output::Reply {
            reply: Reply::Store { answer: StoreAnswer::Stored { tail }, .. },
            ..
        }] if *tail == offset(1)
    ));
}

#[test]
fn a_store_on_either_side_of_the_idle_sync_waits_for_a_new_open_sync() {
    use autobus_core::store::Marker;
    use autobus_storage::trace::{JournalKind, Operation, Trace};

    let link = origin(LinkClass::Data, 1);
    for race_at in [Operation::WriteMeta, Operation::Sync] {
        let disk = Memory::default();
        let trace = Trace::default();
        let mut host = Host::start(
            disk.open_traced(Host::config(), &trace).unwrap(),
            member().replica,
        );
        host.send(link, append(1));
        host.drive();
        host.store.submit(StoreOp::Flush, NOW).unwrap();
        host.drive();
        host.out.clear();
        trace.take();

        host.now = MonoTime::from_millis(30_000);
        host.store.advance(host.now, 0);
        let mut events = Vec::new();
        let mut sent = false;
        let mut replied = false;
        for _ in 0..20 {
            let running = host.store.step(Worker::Flusher);
            events.extend(trace.take());
            let seen = |operation: &Operation, kind| {
                events.iter().any(|e| {
                    e.io.operation == *operation && e.io.entries.contains(&kind) && e.result.is_ok()
                })
            };
            let check = || {
                for power_loss in [false, true] {
                    let image = disk.after_process_loss();
                    if power_loss {
                        image.crash();
                    }
                    let op = if power_loss {
                        Operation::Sync
                    } else {
                        Operation::WriteMeta
                    };
                    let idle = seen(&op, JournalKind::Quiesced) && !seen(&op, JournalKind::Open);
                    let store = image.open(Host::config()).unwrap();
                    let epoch = &store.startup().epochs[0];
                    assert_eq!(epoch.durable, offset(1));
                    assert_eq!(epoch.clean, idle);
                    assert_eq!(
                        epoch.marker,
                        if idle {
                            Marker::Quiesced { tail: offset(1) }
                        } else {
                            Marker::Open
                        }
                    );
                }
            };
            check();
            if !running {
                break;
            }
            if !sent && seen(&race_at, JournalKind::Quiesced) {
                assert_eq!(
                    seen(&Operation::Sync, JournalKind::Quiesced),
                    race_at == Operation::Sync
                );
                host.send(link, append(2));
                sent = true;
                check();
            }
            assert!(host.out.is_empty());
            let opened = seen(&Operation::Sync, JournalKind::Open);
            if seen(&Operation::WriteMeta, JournalKind::Open) {
                assert!(seen(&Operation::Sync, JournalKind::Quiesced));
            }
            while let Some(event) = host.store.poll() {
                host.replica
                    .on_store_event(&mut host.store, host.now, event, &mut host.out);
            }
            if opened && !replied {
                assert_eq!(
                    host.out,
                    [Output::Reply {
                        origin: link,
                        reply: Reply::Store {
                            member: member(),
                            responder: member().replica,
                            answer: StoreAnswer::Stored { tail: offset(2) },
                        },
                    }]
                );
                host.out.clear();
                replied = true;
            }
            assert!(host.out.is_empty());
            check();
        }
        assert!(sent && replied);
    }
}

#[test]
fn a_later_boot_seals_in_its_own_name_what_an_earlier_one_fenced() {
    let image = Memory::default();
    let link = origin(LinkClass::Control, 7);
    let mut before: Option<SealAnswer> = None;
    for me in [member().replica, boot(2, 12), boot(2, 20)] {
        let mut host = Host::open(&image, me);
        if before.is_none() {
            host.send(origin(LinkClass::Data, 1), append(1));
            host.drive();
            host.out.clear();
        }
        host.seal(link);
        let replies: Vec<_> = host.out.drain(..).collect();
        let [
            Output::Reply {
                reply: Reply::Fenced(fence),
                ..
            },
            ..,
            Output::Reply {
                reply: Reply::Sealed(answer),
                ..
            },
        ] = &replies[..]
        else {
            panic!("expected a fence and a tail, got {replies:?}");
        };
        // Both say which boot speaks. The rest is what the store holds.
        assert_eq!(fence.answered_by, me);
        assert_eq!(answer.fence, *fence);
        if let Some(mut same) = before {
            same.fence.answered_by = me;
            assert_eq!(*answer, same);
        }
        before = Some(answer.clone());
        drop(host);
        image.crash();
    }
}

#[test]
fn all_who_ask_for_the_end_of_an_epoch_at_once_get_it() {
    let mut host = closing();
    let both = coordinators();
    for link in both {
        host.send(link, seal());
    }
    host.drive();
    assert_eq!(host.told_of_the_end(), (both.to_vec(), both.to_vec()));
    assert!(host.replica.pending.is_empty());
}

#[test]
fn who_asks_while_the_tail_is_written_gets_the_same_answer_as_the_first() {
    let mut host = closing();
    let [one, other] = coordinators();
    host.send(one, seal());
    host.drive_to_the_fence();
    host.send(other, seal());
    host.drive();
    assert_eq!(host.told_of_the_end(), (vec![one, other], vec![one, other]));
    assert!(host.replica.pending.is_empty());
}

#[test]
fn who_asks_again_before_the_answer_gets_one() {
    let mut host = closing();
    let both = coordinators();
    let ask = |host: &mut Host| {
        for link in [both[0], both[1], both[0], both[1]] {
            host.send(link, seal());
        }
        assert_eq!(host.replica.pending.len(), 2);
    };
    ask(&mut host);
    host.drive_to_the_fence();
    ask(&mut host);
    host.drive();
    assert_eq!(host.told_of_the_end(), (both.to_vec(), both.to_vec()));
    // It is no repeat any more, and the journal has it.
    host.send(both[0], seal());
    assert_eq!(host.told_of_the_end(), (vec![both[0]], vec![both[0]]));
}

#[test]
fn a_fence_that_fails_answers_nobody() {
    let image = Memory::default();
    let mut host = Host::open(&image, member().replica);
    host.close();
    for link in coordinators() {
        host.send(link, seal());
    }
    image.inject(autobus_storage::Fault::MetaSync);
    host.drive();
    assert!(!image.is_armed() && host.out.is_empty(), "{:?}", host.out);
    assert!(host.replica.halted);
}

mod ends;
mod ranges;
