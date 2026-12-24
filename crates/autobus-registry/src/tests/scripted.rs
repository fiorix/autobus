//! The registry whose log a test decides.

use std::collections::BTreeSet;
use std::task::Waker;
use std::time::Duration;

use autobus_core::registry::{
    HaltReason, NodeView, Phase, RegistryClient, RegistryEvent, Rejected, RequestId, SubmitError,
};
use autobus_core::time::MonoTime;

use super::durable::create;
use super::*;
use crate::client::{Handle, MAX_OPEN, connect};
use crate::testing::Random;
use crate::testing::disk::Memory;
use crate::{ScriptedClient, ScriptedRegistry};

const N1: NodeId = NodeId(1);
const N2: NodeId = NodeId(2);
const N3: NodeId = NodeId(3);
const N4: NodeId = NodeId(4);

fn noop() -> Waker {
    Waker::noop().clone()
}

/// Three voters and node 4 without a vote, and one shard.
fn four(replication: u8) -> ScriptedRegistry {
    let voters = vec![plain_node(); 2];
    ScriptedRegistry::new(bootstrap(replication, 1), voters, vec![plain_node()]).expect("valid")
}

/// All four of them, booted and at the end of the log.
fn running(replication: u8) -> (ScriptedRegistry, [ScriptedClient; 4]) {
    let mut registry = four(replication);
    let mut clients = [N1, N2, N3, N4].map(|node| boot(&mut registry, node));
    while registry.settle() {}
    for client in &mut clients {
        drain(client);
    }
    (registry, clients)
}

fn boot_command(view: &RegistryView, node: NodeId) -> Command {
    let mut nonce = [node.0 as u8; 16];
    nonce[..8].copy_from_slice(&view.applied.0.to_le_bytes());
    Command::Boot {
        generation: GENERATION,
        node,
        expected_prev: view.nodes[&node].boot,
        nonce,
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    }
}

/// Starts `node` and has its boot land, be shown to it and be polled.
fn boot(registry: &mut ScriptedRegistry, node: NodeId) -> ScriptedClient {
    let mut client = registry.start(node, noop());
    registry.advance(node, u64::MAX);
    client.submit(vec![boot_command(&client.view(), node)]);
    let boot = registry.flights().pop().expect("the boot").id;
    registry.land(&[boot]);
    registry.advance(node, u64::MAX);
    drain(&mut client);
    client
}

fn drain(client: &mut impl RegistryClient) -> Vec<RegistryEvent> {
    std::iter::from_fn(|| client.poll()).collect()
}

/// Its kind, the request it answers and the slot it names.
fn brief(event: &RegistryEvent) -> (&'static str, Option<RequestId>, Option<Slot>) {
    match event {
        RegistryEvent::Applied { view, .. } => ("applied", None, Some(view.applied)),
        RegistryEvent::Completed { request, slot, .. } => {
            ("completed", Some(*request), Some(*slot))
        }
        RegistryEvent::Barrier { request, slot, .. } => ("barrier", Some(*request), Some(*slot)),
        RegistryEvent::Unknown { request } => ("unknown", Some(*request), None),
        RegistryEvent::Refused { request, .. } => ("refused", Some(*request), None),
        RegistryEvent::Leads(true) => ("leads", None, None),
        RegistryEvent::Leads(false) => ("follows", None, None),
        RegistryEvent::ProbeNode { .. } => ("probe", None, None),
        RegistryEvent::DigestDiffers { .. } => ("differs", None, None),
        RegistryEvent::Halted(_) => ("halted", None, None),
    }
}

fn briefs(client: &mut ScriptedClient) -> Vec<(&'static str, Option<RequestId>, Option<Slot>)> {
    drain(client).iter().map(brief).collect()
}

fn outcomes(events: &[RegistryEvent], request: RequestId) -> Vec<Outcome> {
    let all = events.iter().filter_map(|event| match event {
        RegistryEvent::Completed {
            request: id,
            outcomes,
            ..
        } if *id == request => Some(outcomes.clone()),
        _ => None,
    });
    all.flatten().collect()
}

fn tick(view: &RegistryView) -> Command {
    Command::Tick {
        base_seq: view.tick_seq,
        delta_ms: 10,
    }
}

/// What the current boot of `node` answers to a seal of `key`.
fn sealed(view: &RegistryView, key: EpochKey, node: NodeId, tail: TailReport) -> SealAnswer {
    SealAnswer {
        fence: FenceReceipt {
            key,
            member: view
                .epoch(key)
                .expect("known")
                .replica(node)
                .expect("a member"),
            answered_by: Incarnation {
                generation: GENERATION,
                node,
                boot_slot: view.nodes[&node].boot.expect("booted"),
            },
            applied: view.applied,
        },
        tail: Some(tail),
    }
}

#[test]
fn it_tells_a_client_what_a_real_registry_tells_it() {
    // One voter agrees with itself in the turn in which it is asked, so the
    // same calls can be made to both, with a slot per turn.
    let mut met = BTreeSet::new();
    for seed in 0..40 {
        let mut random = Random(seed);
        let disk = Memory::default();
        let engine = create(&disk, bootstrap(1, 2)).expect("created");
        let (mut real, mut worker) = connect(engine, noop()).expect("connected");
        let mut registry =
            ScriptedRegistry::new(bootstrap(1, 2), Vec::new(), Vec::new()).expect("valid");
        registry.set_leads(N1, true);
        let mut scripted = registry.start(N1, noop());
        let mut now = MonoTime::ZERO;
        for step in 0..150 {
            match random.below(12) {
                0..=4 => {
                    let mut commands = vec![tick(&real.view()); 1 + random.below(2) as usize];
                    if random.below(4) == 0 {
                        commands = vec![boot_command(&real.view(), N1)];
                    }
                    let request = real.submit(commands.clone());
                    assert_eq!(scripted.submit(commands), request);
                }
                5 => {
                    let started = MonoTime::from_millis(step);
                    let request = real.read_barrier(started);
                    assert_eq!(scripted.read_barrier(started), request);
                }
                6 if random.below(8) == 0 => {
                    for _ in 0..=MAX_OPEN {
                        let commands = vec![tick(&real.view())];
                        let request = real.submit(commands.clone());
                        assert_eq!(scripted.submit(commands), request);
                    }
                }
                6..=8 => {
                    now = now + Duration::from_millis(1);
                    assert!(worker.turn(None, now), "it goes on");
                    let barriers = registry.barriers();
                    let flying = registry.flights();
                    if !flying.is_empty() {
                        registry.land(&flying.iter().map(|flight| flight.id).collect::<Vec<_>>());
                    }
                    // What was asked for before the slot was decided needs
                    // no more than what was there.
                    for barrier in barriers {
                        assert!(registry.pass_barrier(N1, barrier.request));
                    }
                    registry.advance(N1, u64::MAX);
                }
                _ => {
                    for _ in 0..random.below(4) {
                        let (told, tells) = (real.poll(), scripted.poll());
                        met.extend(told.iter().map(|event| brief(event).0));
                        assert_eq!(format!("{tells:?}"), format!("{told:?}"), "seed {seed}");
                    }
                }
            }
            let (shown, shows) = (real.view(), scripted.view());
            assert_eq!(format!("{shows:?}"), format!("{shown:?}"), "seed {seed}");
        }

        // In the end the disk fails under whatever was asked for last.
        let told = drain(&mut real);
        assert_eq!(format!("{:?}", drain(&mut scripted)), format!("{told:?}"));
        let mut ask = |real: &mut Handle, scripted: &mut ScriptedClient| {
            for _ in 0..=random.below(3) {
                let commands = vec![tick(&real.view())];
                assert_eq!(scripted.submit(commands.clone()), real.submit(commands));
                let started = MonoTime::from_millis(random.below(100));
                assert_eq!(scripted.read_barrier(started), real.read_barrier(started));
            }
        };
        ask(&mut real, &mut scripted);
        disk.fail_next();
        assert!(!worker.turn(None, now), "it ends");
        assert!(registry.halt(N1, HaltReason::Storage));
        // Nothing orders the answers among each other. The halt is last.
        let [told, tells] = [drain(&mut real), drain(&mut scripted)].map(|events| {
            assert_eq!(events.last().map(|event| brief(event).0), Some("halted"));
            let events = events.iter().map(|event| format!("{event:?}"));
            events.collect::<BTreeSet<_>>()
        });
        assert_eq!(tells, told, "seed {seed}");
        ask(&mut real, &mut scripted);
        let told = drain(&mut real);
        assert!(told.iter().all(|event| brief(event).0 == "refused"));
        assert_eq!(format!("{:?}", drain(&mut scripted)), format!("{told:?}"));
        assert_eq!(
            format!("{:?}", scripted.view()),
            format!("{:?}", real.view())
        );
    }
    let kinds = ["applied", "barrier", "completed", "refused"];
    assert_eq!(met.into_iter().collect::<Vec<_>>(), kinds);
}

#[test]
fn two_coordinators_on_different_slots_make_one_decision() {
    let (mut registry, mut clients) = running(3);
    let first = registry.view().shards[0].current.expect("assigned");
    let members = registry.view().epoch(first).expect("open").replicas.clone();
    let [a, b, c] = [members[0].node, members[1].node, members[2].node];

    // One member goes silent. Only the node of the first coordinator learns
    // that this ended the epoch and that somebody has fenced it since.
    assert!(registry.suspect(c));
    let fenced = Command::Fenced {
        key: first,
        answers: vec![sealed(&registry.view(), first, a, tail(true, 101, 0))],
    };
    let fence = registry.propose(a, vec![fenced]).expect("it runs");
    registry.land(&[fence]);
    registry.advance(a, u64::MAX);
    registry.advance(b, 1);
    let phase = |client: &ScriptedClient| client.view().epoch(first).expect("kept").phase;
    let [on_a, on_b] = [a, b].map(|node| node.0 as usize - 1);
    assert_eq!(phase(&clients[on_a]), Phase::Fenced);
    assert_eq!(phase(&clients[on_b]), Phase::Closing);

    // Each decides from what it knows, and the later proposal lands first.
    let decided = |view: &RegistryView, node, end| Command::Decided {
        key: first,
        answers: vec![sealed(view, first, node, tail(true, end, 0))],
        commits: Vec::new(),
        durable: Vec::new(),
    };
    let command = decided(&clients[on_a].view(), a, 101);
    let request_a = clients[on_a].submit(vec![command]);
    let from_a = registry.flights()[0].id;
    let command = decided(&clients[on_b].view(), b, 100);
    let request_b = clients[on_b].submit(vec![command]);
    let from_b = registry.flights()[1].id;
    let decided_at = registry.land(&[from_b]);
    registry.land(&[from_a]);

    registry.advance(a, u64::MAX);
    registry.advance(b, u64::MAX);
    let told_a = outcomes(&drain(&mut clients[on_a]), request_a);
    let told_b = outcomes(&drain(&mut clients[on_b]), request_b);
    assert!(matches!(told_b[..], [Ok(Applied::Decided { end, .. })] if end == offset(100)));
    let late = Rejected::WrongState {
        phase: Phase::Decided,
        version: Some(0),
    };
    assert_eq!(told_a, [Err(late)]);

    // Every state on the way is there for whoever judges the run.
    let ends = registry.steps().iter().filter_map(|step| {
        let epoch = step.view.epoch(first)?;
        Some((step.slot, epoch.decision.as_ref()?.end))
    });
    let ends = ends.collect::<Vec<_>>();
    assert_eq!(ends[0], (decided_at, offset(100)));
    assert!(ends.iter().all(|(_, end)| *end == offset(100)));
}

#[test]
fn a_proposal_lands_when_the_test_says_so() {
    let (mut registry, [mut one, mut two, ..]) = running(1);
    let base = registry.view().applied;
    let first = one.submit(vec![tick(&one.view())]);
    let second = two.submit(vec![tick(&two.view())]);
    let flights = registry.flights();
    let [a, b] = [flights[0].id, flights[1].id];
    assert_eq!([flights[0].node, flights[1].node], [N1, N2]);
    assert!(flights.iter().all(|flight| flight.awaited));
    assert_eq!(registry.view().applied, base, "nothing lands by itself");

    // The later one overtakes, and nobody hears of it before it is shown.
    registry.land(&[b]);
    assert!(one.poll().is_none() && two.poll().is_none());
    assert!(registry.expire(a));
    assert!(!registry.expire(a), "it is told once");
    assert_eq!(briefs(&mut one), [("unknown", Some(first), None)]);
    assert!(!registry.flights()[0].awaited);

    // It lands all the same, and once more. The copy does nothing.
    let landed = registry.land(&[a]);
    let copied = registry.land(&[a]);
    registry.land(&[b]);
    assert_eq!(registry.view().tick_seq, 1);
    let [.., copy, _] = registry.steps() else {
        panic!("several slots");
    };
    assert_eq!(copy.slot, copied);
    let settled = copy.landed[0].settled.as_ref().expect("it is on record");
    assert_eq!(settled.slot, landed);
    assert_eq!(settled.outcomes, [Err(Rejected::StaleTick { seq: 1 })]);

    // One slot at a time, then the rest as one.
    assert_eq!(registry.advance(N2, 1), 1);
    let slot = |after: u64| Some(Slot(base.0 + after));
    assert_eq!(two.view().applied, slot(1).expect("a slot"));
    assert_eq!(
        briefs(&mut two),
        [
            ("applied", None, slot(1)),
            ("completed", Some(second), slot(1))
        ]
    );
    assert_eq!(registry.advance(N2, u64::MAX), 3);
    assert_eq!(registry.advance(N2, u64::MAX), 0);
    assert_eq!(briefs(&mut two), [("applied", None, slot(4))]);
    assert_eq!(registry.position(N1), base);

    // One that never lands, and one that is refused.
    let lost = one.submit(vec![tick(&one.view())]);
    let refused = one.submit(vec![tick(&one.view())]);
    let ids = registry.flights().into_iter().map(|flight| flight.id);
    let ids = ids.collect::<Vec<_>>();
    registry.discard(ids[0]);
    registry.refuse(ids[1], SubmitError::Busy);
    assert!(registry.flights().is_empty());
    assert_eq!(
        briefs(&mut one),
        [
            ("unknown", Some(lost), None),
            ("refused", Some(refused), None)
        ]
    );
}

#[test]
#[should_panic = "cannot land"]
fn what_was_refused_never_lands() {
    let (mut registry, [mut one, ..]) = running(1);
    one.submit(vec![tick(&one.view())]);
    let id = registry.flights()[0].id;
    registry.refuse(id, SubmitError::Busy);
    registry.land(&[id]);
}

#[test]
fn a_barrier_waits_for_the_test_and_for_the_slots_it_proves() {
    let (mut registry, [mut one, ..]) = running(1);
    assert!(registry.tick(10));
    let needs = registry.view().applied;
    let [held, passed, failed] = [1, 2, 3].map(|ms| one.read_barrier(MonoTime::from_millis(ms)));
    // What is decided afterwards is not part of the proof.
    assert!(registry.tick(10));
    let open = registry.barriers();
    assert_eq!(
        open.iter()
            .map(|b| (b.request, b.needs))
            .collect::<Vec<_>>(),
        [(held, needs), (passed, needs), (failed, needs)]
    );
    assert!(registry.fail_barrier(N1, failed));
    assert!(!registry.fail_barrier(N1, failed));
    assert!(registry.pass_barrier(N1, passed));
    assert!(!registry.pass_barrier(N1, passed));
    assert_eq!(briefs(&mut one), [("unknown", Some(failed), None)]);
    registry.advance(N1, u64::MAX);
    let last = registry.view().applied;
    assert_eq!(
        briefs(&mut one),
        [
            ("applied", None, Some(needs)),
            ("barrier", Some(passed), Some(needs)),
            ("applied", None, Some(last)),
        ]
    );
    assert_eq!(registry.barriers().len(), 1);
    registry.pass_barrier(N1, held);
    assert_eq!(briefs(&mut one), [("barrier", Some(held), Some(needs))]);
}

#[test]
fn any_number_of_voters_can_believe_that_they_lead() {
    let (mut registry, [mut one, mut two, ..]) = running(1);
    for node in [N1, N2, N1] {
        registry.set_leads(node, true);
    }
    assert_eq!(briefs(&mut one), [("leads", None, None)]);
    assert_eq!(briefs(&mut two), [("leads", None, None)]);
    registry.set_leads(N1, false);
    registry.set_leads(N4, false);
    assert_eq!(briefs(&mut one), [("follows", None, None)]);

    // A process takes itself for the leader until it hears otherwise.
    let mut one = registry.start(N1, noop());
    let mut two = registry.start(N2, noop());
    assert_eq!(briefs(&mut one), [("follows", None, None)]);
    assert!(two.poll().is_none());
}

#[test]
#[should_panic = "does not vote"]
fn a_node_without_a_vote_does_not_lead() {
    running(1).0.set_leads(N4, true);
}

#[test]
fn a_node_goes_down_by_the_word_of_the_voters_and_comes_back() {
    let (mut registry, clients) = running(3);
    let view = |registry: &ScriptedRegistry, node: NodeId| -> NodeView {
        registry.view().nodes[&node].clone()
    };
    for node in [N4, N1] {
        let slots = registry.steps().len();
        assert!(registry.suspect(node));
        let down = view(&registry, node);
        assert!(!down.up && !down.stopped, "{down:?}");
        let epoch = registry.view().shards[0].current.expect("three are left");
        let epoch = registry.view().epoch(epoch).expect("open").clone();
        assert!(epoch.replica(node).is_none() && epoch.sequencer.node != node);
        assert!(registry.suspect(node), "it is down already");
        assert!(registry.unsuspect(node));
        assert!(registry.unsuspect(node), "it is up already");
        // Only the other voters spoke, and nothing they said was refused.
        let [.., reports, returns] = registry.steps() else {
            panic!("two slots");
        };
        assert_eq!(registry.steps().len(), slots + 2);
        for landed in reports.landed.iter().chain(&returns.landed) {
            let settled = landed.settled.as_ref().expect("on record");
            assert!(settled.outcomes[0].is_ok(), "{landed:?}");
        }
    }

    // One voter alone brings nobody down, and what it said earlier does not
    // keep a node down either.
    assert!(registry.suspect(N4));
    let [one, two, three, four] = clients;
    drop((two, three));
    let slots = registry.steps().len();
    assert!(!registry.suspect(N3));
    assert_eq!(registry.steps().len(), slots, "it says nothing at all");
    assert!(!registry.unsuspect(N4), "two reports stand");
    drop((one, four));
    let _two = boot(&mut registry, N2);
    assert!(registry.unsuspect(N4));

    // A node that stopped itself is down for another reason.
    let stopped = registry.view().nodes[&N2].boot.expect("booted");
    let incarnation = Incarnation {
        generation: GENERATION,
        node: N2,
        boot_slot: stopped,
    };
    let down = registry.propose(N2, vec![Command::Down { incarnation }]);
    registry.land(&[down.expect("it runs")]);
    assert!(view(&registry, N2).stopped);
    assert!(!registry.unsuspect(N2));
}

#[test]
fn registry_time_stands_still_until_a_tick_lands() {
    let mut registry = four(1);
    assert!(!registry.tick(10), "nobody runs");
    let _four = boot(&mut registry, N4);
    let slots = registry.steps().len();
    assert!(!registry.tick(10), "only a voter may");
    assert_eq!(registry.steps().len(), slots);
    let mut one = boot(&mut registry, N1);
    one.submit(vec![tick(&one.view())]);
    let withheld = registry.flights()[0].id;
    assert_eq!(registry.view().time_ms, 0);
    assert!(registry.tick(1_000));
    assert_eq!(registry.view().time_ms, 1_000);
    let longest = registry.view().cluster.settings.max_tick_delta_ms;
    assert!(registry.tick(longest + 1));
    let now = 1_000 + longest;
    assert_eq!(registry.view().time_ms, now);
    // It names a time that has passed.
    registry.land(&[withheld]);
    assert_eq!(registry.view().time_ms, now);
}

#[test]
fn settings_change_between_two_epochs() {
    let (mut registry, mut clients) = running(3);
    let one = &mut clients[0];
    let first = registry.view().shards[0].current.expect("assigned");
    let refused = registry.change_settings(|settings| settings.replication = 2);
    assert_eq!(refused, Err(Rejected::Invalid));
    let slot = registry
        .change_settings(|settings| {
            settings.replication = 1;
            settings.dedup_window_ms = 60_000;
        })
        .expect("valid");
    assert_eq!(registry.steps().last().expect("a step").slot, slot);
    assert_eq!(one.view().cluster.settings.replication, 3);
    registry.advance(N1, 1);
    assert_eq!(one.view().cluster.settings.replication, 1);
    let events = drain(one);
    let [RegistryEvent::Applied { changed, .. }] = &events[..] else {
        panic!("{events:?}");
    };
    assert!(changed.cluster && !changed.all);

    let sequencer = registry.view().epoch(first).expect("open").sequencer.node;
    assert!(registry.suspect(sequencer));
    let view = registry.view();
    let second = view.shards[0].current.expect("assigned again");
    let of = |key| {
        let epoch = view.epoch(key).expect("kept");
        (epoch.replicas.len(), epoch.dedup_window_ms)
    };
    assert_eq!((of(first), of(second)), ((3, 120_000), (1, 60_000)));
}

#[test]
fn a_node_reads_on_after_a_restart_and_its_old_proposals_stay_in_flight() {
    let (mut registry, [mut one, mut two, ..]) = running(1);
    let old = one.submit(vec![tick(&one.view())]);
    registry.tick(10);
    registry.advance(N1, 1);
    let shown = registry.position(N1);
    one.close();
    registry.tick(10);
    assert_eq!(
        registry.advance(N1, u64::MAX),
        0,
        "nobody is there to see it"
    );
    assert_eq!(registry.propose(N1, Vec::new()), None);
    let flight = registry.flights().remove(0);
    assert!(!flight.awaited);
    // What it was told before it closed can still be read.
    assert_eq!(briefs(&mut one), [("applied", None, Some(shown))]);
    drop(one);

    let mut again = registry.start(N1, noop());
    assert_eq!(again.view().applied, shown);
    assert_eq!(briefs(&mut again), [("follows", None, None)]);
    registry.advance(N1, u64::MAX);
    let command = boot_command(&again.view(), N1);
    // It has no boot yet, so that is all it may ask for.
    let early = again.submit(vec![tick(&again.view())]);
    assert_eq!(briefs(&mut again)[1], ("refused", Some(early), None));
    let request = again.submit(vec![command]);
    assert_eq!(request, RequestId(old.0));
    let boot = registry.flights()[1].id;
    registry.land(&[boot]);
    assert_eq!(
        registry.propose(N1, Vec::new()),
        None,
        "it does not know yet"
    );
    registry.advance(N1, u64::MAX);
    assert!(registry.propose(N1, Vec::new()).is_some());

    // The process that submitted this has been replaced.
    let slot = registry.land(&[flight.id]);
    let landed = &registry.steps()[slot.0 as usize].landed[0];
    let settled = landed.settled.as_ref().expect("rejected");
    let current = registry.view().nodes[&N1].boot;
    assert_eq!(
        settled.outcomes,
        [Err(Rejected::StaleIncarnation { current })]
    );

    // A second process takes the place of the one that runs.
    let mut other = registry.start(N2, noop());
    assert!(registry.advance(N2, u64::MAX) > 0);
    assert!(two.poll().is_none() && drain(&mut other).len() == 2);
}

#[test]
fn a_registry_that_halts_tells_its_client_nothing_more() {
    let (mut registry, [mut one, ..]) = running(1);
    let shown = one.view();
    let submitted = one.submit(vec![tick(&one.view())]);
    let barrier = one.read_barrier(MonoTime::ZERO);
    assert!(registry.halt(N1, HaltReason::DigestMismatch));
    assert!(!registry.halt(N1, HaltReason::Storage), "it halts once");
    assert_eq!(
        briefs(&mut one),
        [
            ("unknown", Some(submitted), None),
            ("unknown", Some(barrier), None),
            ("halted", None, None),
        ]
    );

    // It lands all the same, and the node is not there to see it.
    let flight = registry.flights().remove(0);
    assert!(!flight.awaited);
    registry.land(&[flight.id]);
    assert_eq!(registry.advance(N1, u64::MAX), 0);
    assert!(registry.barriers().is_empty());
    assert!(Arc::ptr_eq(&one.view(), &shown));
    let refused = one.submit(vec![tick(&one.view())]);
    assert_eq!(briefs(&mut one), [("refused", Some(refused), None)]);
    assert!(registry.flights().is_empty());

    let again = registry.start(N1, noop());
    assert_eq!(again.view().applied, shown.applied);
    assert_eq!(registry.advance(N1, u64::MAX), 1);
}

#[test]
fn a_node_is_asked_who_answers_for_another() {
    let (mut registry, [mut one, ..]) = running(1);
    assert!(registry.probe(N1, 7, N3));
    let events = drain(&mut one);
    let [RegistryEvent::ProbeNode { probe, url, .. }] = &events[..] else {
        panic!("{events:?}");
    };
    assert_eq!((*probe, &url[..]), (7, "https://node-3.test"));
    one.probed(7, None);
    assert_eq!(registry.take_probed(), [(N1, 7, None)]);
    assert!(registry.take_probed().is_empty());
}

/// Does what `seed` says to four nodes and returns all that they were told.
/// Checks on the way what every client relies on.
fn wander(seed: u64) -> Vec<String> {
    let mut random = Random(seed);
    let mut registry = four(3);
    let nodes = [N1, N2, N3, N4];
    let mut clients = nodes.map(|node| boot(&mut registry, node));
    let mut asked = nodes.map(|_| BTreeSet::new());
    let mut known = Vec::new();
    let mut told = Vec::new();
    for step in 0..300 {
        let index = random.below(4) as usize;
        let (node, client) = (nodes[index], &mut clients[index]);
        match random.below(16) {
            0..=2 => {
                asked[index].insert(client.submit(vec![tick(&client.view())]));
            }
            3 => {
                asked[index].insert(client.read_barrier(MonoTime::from_millis(step)));
            }
            4..=6 => {
                registry.advance(node, 1 + random.below(3));
            }
            7..=9 => {
                known.extend(registry.flights().into_iter().map(|flight| flight.id));
                if !known.is_empty() {
                    let ids = [0; 2].map(|_| known[random.below(known.len() as u64) as usize]);
                    registry.land(&ids[..1 + random.below(2) as usize]);
                }
            }
            10 => {
                if let Some(flight) = registry.flights().first() {
                    registry.expire(flight.id);
                }
            }
            11 => {
                for barrier in registry.barriers() {
                    match random.below(3) {
                        0 => registry.pass_barrier(barrier.node, barrier.request),
                        1 => registry.fail_barrier(barrier.node, barrier.request),
                        _ => false,
                    };
                }
            }
            12 => {
                let _ = registry.suspect(node);
            }
            13 => {
                let _ = registry.unsuspect(node);
            }
            14 if node != N4 => registry.set_leads(node, random.below(2) == 0),
            14 => {}
            _ => {
                let mut shown = None;
                for event in drain(client) {
                    let (kind, request, slot) = brief(&event);
                    if let Some(request) = request {
                        assert!(asked[index].remove(&request), "one answer to each");
                    }
                    match kind {
                        "applied" => {
                            assert!(slot > shown, "seed {seed}: the log runs backwards");
                            shown = slot;
                        }
                        "completed" | "barrier" => {
                            assert!(slot <= Some(registry.position(node)), "seed {seed}");
                        }
                        _ => {}
                    }
                    told.push(format!("{node} {event:?}"));
                }
            }
        }
        for (node, client) in nodes.iter().zip(&clients) {
            let position = registry.position(*node);
            let there = &registry.steps()[position.0 as usize].view;
            assert!(Arc::ptr_eq(there, &client.view()), "seed {seed}");
        }
    }
    let slots = registry.steps().iter().map(|step| step.slot.0);
    assert!(slots.eq(0..registry.steps().len() as u64));
    told
}

#[test]
fn the_same_calls_lead_to_the_same_run() {
    for seed in 0..20 {
        let told = wander(seed);
        assert!(told.len() > 10, "seed {seed}");
        assert_eq!(told, wander(seed), "seed {seed}");
    }
}
