//! What a registry shows of itself.

use std::collections::BTreeMap;
use std::time::Duration;

use autobus_core::metrics::Page;
use autobus_core::registry::{NodeView, Phase, RegistryClient, RegistryEvent};
use autobus_core::time::MonoTime;
use autobus_core::wire::RelayRefusal;
use bytes::Bytes;

use super::client::{Scratch, answer, booted, create_in, hang, open_in, started, tick};
use super::cluster::{Cluster, LONG, cluster};
use super::durable::{create, proposals, submit};
use super::health::{damaged, tick_through};
use super::voters::{first_returns, promote, requested_without_the_first, settle};
use super::*;
use crate::LocalRegistry;
use crate::client::MAX_OPEN;
use crate::counts::Counts;
use crate::metrics::Repeated;
use crate::relay::Errands;
use crate::testing::disk::Memory;

const SECOND: Duration = Duration::from_secs(1);
const OTHER: NodeId = NodeId(4);

/// Holds the counts that `registry` keeps up against what somebody finds who
/// goes through all of its view.
pub(crate) fn compare_counts(registry: &Registry) {
    let Some(view) = registry.view() else {
        return;
    };
    let of_state = |state| {
        let nodes = view.nodes.values();
        nodes.filter(|node| node.state == state).count() as u64
    };
    let of_phase = |phase| {
        let epochs = view.shards.iter().flat_map(|shard| &shard.epochs);
        epochs.filter(|epoch| epoch.phase == phase).count() as u64
    };
    let down = |node: &&NodeView| node.state.is_member() && !node.up;
    let moves = view.moves();
    let anew = Counts {
        nodes: [
            NodeState::Active,
            NodeState::Draining,
            NodeState::Blocked,
            NodeState::Removed,
        ]
        .map(of_state),
        down: view.nodes.values().filter(down).count() as u64,
        epochs: [
            Phase::Open,
            Phase::Closing,
            Phase::Fenced,
            Phase::Decided,
            Phase::Recovered,
        ]
        .map(of_phase),
        moves,
        may_start: moves.may_start(&view.cluster.settings),
    };
    assert_eq!(registry.counts(), anew, "after {:?}", registry.applied());
}

/// The numbers on the page of `registry`, without the prefix of their names.
pub(super) struct Shown(BTreeMap<String, String>);

impl Shown {
    fn by(registry: &impl RegistryClient) -> Self {
        let mut page = Page::default();
        registry.metrics(&mut page);
        let text = page.into_text();
        let lines = text.lines().filter(|line| !line.starts_with('#'));
        let numbers = lines.map(|line| {
            let (name, value) = line.rsplit_once(' ').expect("a name and a value");
            let name = name.strip_prefix("autobus_registry_").expect("its own");
            (name.to_owned(), value.to_owned())
        });
        Self(numbers.collect())
    }

    pub(super) fn get(&self, name: &str) -> u64 {
        let value = self.0.get(name).unwrap_or_else(|| panic!("no {name}"));
        value
            .parse()
            .unwrap_or_else(|_| panic!("{name} is {value}"))
    }

    /// Of all numbers whose name begins with `name`.
    fn sum(&self, name: &str) -> u64 {
        let all = self.0.keys().filter(|key| key.starts_with(name));
        all.map(|key| self.get(key)).sum()
    }
}

pub(super) fn shown(network: &mut Cluster, node: u64) -> Shown {
    Shown::by(network.registry(NodeId(node)).expect("it runs"))
}

#[test]
fn what_was_asked_and_applied_is_on_the_page() {
    let memory = Memory::default();
    let mut registry = started(&memory);
    // The command that made the cluster.
    let page = Shown::by(&registry);
    assert_eq!(page.get("commands_total{outcome=\"applied\"}"), 1);
    assert_eq!(page.get("proposal_seconds_count"), 0);

    booted(&mut registry, 1);
    let stale = tick(&registry);
    for command in [stale.clone(), stale] {
        let request = registry.submit(vec![command]);
        answer(&mut registry, request);
    }
    let request = registry.read_barrier(MonoTime::ZERO);
    answer(&mut registry, request);
    // Nothing is decided about a command that is only tried out.
    let request = registry.rehearse(tick(&registry));
    answer(&mut registry, request);

    let page = Shown::by(&registry);
    // Two of the ticks name the same base, so the second one is refused.
    assert_eq!(page.get("commands_total{outcome=\"applied\"}"), 3);
    assert_eq!(page.get("commands_total{outcome=\"refused\"}"), 1);
    // A refusal in its slot is an answer like any other.
    assert_eq!(page.get("proposal_seconds_count"), 3);
    assert_eq!(page.get("barrier_seconds_count"), 1);
    assert_eq!(page.sum("proposals_failed_total"), 0);
    assert_eq!(page.sum("barriers_failed_total"), 0);
    assert_eq!(page.sum("requests_open"), 0);
    let applied = registry.view().applied.0;
    assert_eq!(page.get("applied_slot"), applied);
    assert_eq!(page.get("decided_slot"), applied);
    assert!(page.get("log_sync_seconds_count") >= 3);
    for (name, value) in [("voters", 1), ("voters_heard", 1), ("votes", 1)] {
        assert_eq!(page.get(name), value, "{name}");
    }
    assert_eq!(page.get("voter_change_pending"), 0);
    assert_eq!(page.get("nodes{state=\"active\"}"), 1);
    assert_eq!(page.get("nodes_down"), 0);
    assert_eq!(page.get("epochs{phase=\"open\"}"), 1);
}

#[test]
fn the_page_can_be_read_while_the_disk_hangs() {
    let memory = Memory::default();
    let mut registry = started(&memory);
    booted(&mut registry, 1);
    let first = tick(&registry);
    let [written, barrier] = hang(&memory, &mut registry, first);
    let page = Shown::by(&registry);
    assert_eq!(page.get("requests_open{kind=\"proposal\"}"), 1);
    assert_eq!(page.get("requests_open{kind=\"barrier\"}"), 1);

    memory.fail_next();
    memory.pause(false);
    let is_unknown = |event: &RegistryEvent| matches!(event, RegistryEvent::Unknown { .. });
    assert!(is_unknown(&answer(&mut registry, written)));
    let is_refused = |event: &RegistryEvent| matches!(event, RegistryEvent::Refused { .. });
    assert!(is_refused(&answer(&mut registry, barrier)));
    let page = Shown::by(&registry);
    assert_eq!(page.sum("requests_open"), 0);
    assert_eq!(page.get("proposals_failed_total{reason=\"unknown\"}"), 1);
    assert_eq!(page.get("barriers_failed_total{reason=\"halted\"}"), 1);
    assert_eq!(page.sum("proposals_failed_total"), 1);
    assert_eq!(page.sum("barriers_failed_total"), 1);
    // Only the boot was ever answered.
    assert_eq!(page.get("proposal_seconds_count"), 1);
    assert_eq!(page.get("barrier_seconds_count"), 0);
}

#[test]
fn a_request_that_is_not_taken_counts_by_the_reason() {
    let memory = Memory::default();
    let mut registry = started(&memory);
    let down = Command::Down {
        incarnation: Incarnation {
            generation: GENERATION,
            node: NodeId(1),
            boot_slot: Slot(1),
        },
    };
    registry.submit(vec![down]);
    booted(&mut registry, 1);
    let first = tick(&registry);
    let count = MAX_OPEN + 3;
    registry.submit(vec![first.clone(); 100_000]);
    hang(&memory, &mut registry, first);
    // Two are open already.
    let barriers: Vec<_> = (0..count - 2)
        .map(|_| registry.read_barrier(MonoTime::ZERO))
        .collect();
    let first = tick(&registry);
    registry.submit(vec![first.clone()]);
    // Whoever only tries a command out is told itself.
    registry.rehearse(first);
    let page = Shown::by(&registry);
    let failed = |reason: &str| page.get(&format!("proposals_failed_total{{reason=\"{reason}\"}}"));
    assert_eq!(failed("not_booted"), 1);
    assert_eq!(failed("too_large"), 1);
    assert_eq!(failed("busy"), 1);
    assert_eq!(page.sum("proposals_failed_total"), 3);
    assert_eq!(page.get("barriers_failed_total{reason=\"busy\"}"), 3);
    assert_eq!(page.sum("requests_open"), MAX_OPEN as u64);
    memory.pause(false);
    answer(&mut registry, barriers[0]);
}

#[test]
fn the_sizes_are_those_of_the_files() {
    let dir = Scratch::new("sizes");
    let mut registry = create_in(&dir).expect("created");
    let check = |registry: &LocalRegistry| {
        let page = Shown::by(registry);
        let size = |name| std::fs::metadata(dir.0.join(name)).expect(name).len();
        assert_eq!(page.get("log_bytes"), size("log"));
        // The file says of itself what it is as well.
        let snapshot = page.get("snapshot_bytes");
        let header = size("snapshot") - snapshot;
        assert!(snapshot > header, "{snapshot} and {header}");
        page.get("log_bytes")
    };
    let empty = check(&registry);
    booted(&mut registry, 1);
    let written = check(&registry);
    assert!(written > empty);
    drop(registry);
    // What was read is in the snapshot that a start begins with.
    let mut registry = open_in(&dir).expect("opened");
    booted(&mut registry, 2);
    check(&registry);
    // Slots from before count for the process that applied them first.
    let page = Shown::by(&registry);
    assert_eq!(page.get("commands_total{outcome=\"applied\"}"), 1);
}

#[test]
fn every_node_says_which_voters_it_hears() {
    let mut network = cluster(3, 1, 4, 17);
    network.boot_all();
    network.pass(3 * SECOND);
    for node in 1..=4 {
        let page = shown(&mut network, node);
        assert_eq!((page.get("voters"), page.get("voters_heard")), (3, 3));
        assert_eq!(page.get("votes"), u64::from(node != 4), "{node}");
        assert_eq!(page.get("nodes_down"), 0);
    }
    for node in [1, 2, 4].map(NodeId) {
        network.cut(NodeId(3), node);
        network.cut(node, NodeId(3));
    }
    network.pass(LONG);
    for (node, heard) in [(1, 2), (2, 2), (3, 1), (4, 2)] {
        let page = shown(&mut network, node);
        assert_eq!(page.get("voters_heard"), heard, "{node}");
        // The third one cannot learn that it counts as down.
        assert_eq!(page.get("nodes_down"), u64::from(node != 3), "{node}");
    }
    network.heal();
    network.pass(LONG);
    assert_eq!(shown(&mut network, 3).get("voters_heard"), 3);
}

#[test]
fn a_change_of_the_voters_shows_until_it_holds() {
    let mut network = cluster(3, 1, 1, 18);
    network.boot_all();
    network.pass(SECOND);
    // Without the new voter it has to wait.
    for node in [1, 2, 3].map(NodeId) {
        network.cut(OTHER, node);
    }
    network
        .submit(NodeId(1), promote(0, &[4]))
        .expect("asked for");
    network.pass(SECOND);
    let page = shown(&mut network, 1);
    let of = |page: &Shown| (page.get("voter_change_pending"), page.get("voters"));
    assert_eq!(of(&page), (1, 3));
    network.heal();
    settle(&mut network, NodeId(1));
    network.level();
    for node in 1..=4 {
        let page = shown(&mut network, node);
        assert_eq!(of(&page), (0, 4), "{node}");
        assert_eq!(page.get("votes"), 1, "{node}");
    }
}

#[test]
fn a_slot_whose_content_is_missing_is_decided_and_not_applied() {
    let (mut network, requested, missing) = requested_without_the_first();
    first_returns(&mut network, (requested, missing), &[]);
    let page = shown(&mut network, 1);
    assert!(page.get("applied_slot") < missing.0);
    assert!(page.get("decided_slot") >= missing.0);
}

#[test]
fn copies_of_a_proposal_count_once() {
    let mut engine = create(&Memory::default(), bootstrap(1, 2)).expect("created");
    let [boot, tick, ..] = &proposals()[..] else {
        panic!("too few");
    };
    let mut run = |proposals: &[&Proposal]| {
        let slot = engine.registry().next_slot();
        let mut events = Vec::new();
        for proposal in proposals {
            let request = submit(slot.0, proposal);
            engine.request(engine.now(), request, &mut events);
        }
        engine.run(engine.now(), &mut events).expect("goes on");
        assert_eq!(engine.registry().applied(), Some(slot), "one slot");
        let counted = engine.numbers().counted;
        (counted.applied, counted.refused)
    };
    // After the command that made the cluster.
    assert_eq!(run(&[boot]), (2, 0));
    // In the slot of the first one, and in a later one.
    assert_eq!(run(&[tick, tick]), (3, 0));
    assert_eq!(run(&[tick]), (3, 0));
    // Another one that says the same is no copy, and too late.
    let mut again = tick.clone();
    again.id.seq += 100;
    assert_eq!(run(&[&again]), (3, 1));
}

#[test]
fn a_voter_that_is_not_heard_shows_with_whoever_asked_it() {
    let mut network = cluster(3, 1, 4, 5);
    network.boot_all();
    network.level();
    // It is heard by everyone and hears nobody, so it asks one voter after
    // the other.
    for node in 1..=3 {
        network.cut(NodeId(node), OTHER);
    }
    let tick = network.tick(OTHER);
    let request = network.send(OTHER, tick);
    network.pass(3 * SECOND + SECOND / 2);
    let page = shown(&mut network, 4);
    let repeated = "proposals_repeated_total";
    let silent = page.get(&format!("{repeated}{{reason=\"no_answer\"}}"));
    assert_eq!((silent, page.sum(repeated)), (3, 3));
    network.heal();
    assert!(network.answer(OTHER, request).is_some());
}

#[test]
fn a_leader_that_is_gone_shows_with_whoever_relied_on_it() {
    let mut network = cluster(3, 0, 1, 23);
    network.boot_all();
    network.pass(SECOND);
    let timeouts = |network: &mut Cluster| {
        let page = shown(network, 2);
        // It has a vote itself, and hands nothing to another voter.
        assert_eq!(page.sum("proposals_repeated_total"), 0);
        page.sum("leader_timeouts_total")
    };
    let before = timeouts(&mut network);
    network.crash(NodeId(1));
    let tick = network.tick(NodeId(2));
    network.submit(NodeId(2), tick).expect("two are enough");
    assert!(timeouts(&mut network) > before);
}

/// The log only gets shorter when a new one begins.
#[test]
fn a_new_log_shows_with_the_time_that_it_took() {
    let mut network = cluster(1, 0, 1, 24);
    network.compact_after(3, 0);
    network.boot_all();
    let mut before = shown(&mut network, 1);
    let mut replaced = 0;
    for _ in 0..20 {
        let tick = network.tick(NodeId(1));
        network.submit(NodeId(1), tick).expect("applies");
        let page = shown(&mut network, 1);
        let is_new = page.get("log_bytes") < before.get("log_bytes");
        let count = "log_replace_seconds_count";
        assert_eq!(page.get(count) - before.get(count), u64::from(is_new));
        replaced += u64::from(is_new);
        before = page;
    }
    assert!((4..=7).contains(&replaced), "{replaced}");
}

#[test]
fn an_errand_counts_why_it_goes_to_another_voter() {
    let voters = [1, 2, 3].map(NodeId);
    let at = |seconds: u32| MonoTime::ZERO + seconds * SECOND;
    let mut errands = Errands::default();
    errands.add(at(0), ID, Bytes::new());
    // Nothing was wrong before the first try.
    errands.run(at(0), &voters, |_, _, _| false);
    let mut expected = Repeated::default();
    assert_eq!(errands.repeated(), expected);
    errands.run(at(1), &voters, |_, _, _| false);
    expected.no_link = 1;
    assert_eq!(errands.repeated(), expected);
    errands.run(at(2), &voters, |_, _, _| true);
    expected.no_link = 2;
    assert_eq!(errands.repeated(), expected);

    errands.answered(at(2), voters[0], &ID, Err(RelayRefusal::Busy));
    errands.run(at(2), &voters, |_, _, _| true);
    expected.busy = 1;
    assert_eq!(errands.repeated(), expected);
    // An answer is not missed, whatever it is.
    errands.answered(at(2), voters[1], &ID, Err(RelayRefusal::Unknown));
    errands.run(at(3), &voters, |_, _, _| true);
    expected.refused = 1;
    assert_eq!(errands.repeated(), expected);
    errands.answered(at(3), voters[2], &ID, Err(RelayRefusal::NotVoter));
    errands.run(at(4), &voters, |_, _, _| true);
    expected.refused = 2;
    assert_eq!(errands.repeated(), expected);
    errands.run(at(5), &voters, |_, _, _| true);
    expected.no_answer = 1;
    assert_eq!(errands.repeated(), expected);
    // Once it is decided nobody is asked again.
    errands.answered(at(5), voters[0], &ID, Ok(Slot(9)));
    errands.run(at(9), &voters, |_, _, _| panic!("asked again"));
    assert_eq!(errands.repeated(), expected);
}

/// The second voter is asked when the time of the first one is up, and then
/// the first one says that it had no room. That is no news about the second.
#[test]
fn a_late_refusal_does_not_end_the_wait_for_somebody_else() {
    let voters = [1, 2, 3].map(NodeId);
    let at = |millis| MonoTime::ZERO + Duration::from_millis(millis);
    let late = [
        RelayRefusal::Busy,
        RelayRefusal::NotVoter,
        RelayRefusal::WrongSender,
        RelayRefusal::Unknown,
    ];
    for refusal in late {
        let mut errands = Errands::default();
        errands.add(at(0), ID, Bytes::new());
        errands.run(at(0), &voters, |_, _, _| true);
        errands.run(at(1_000), &voters, |_, _, _| true);
        let mut expected = Repeated {
            no_answer: 1,
            ..Repeated::default()
        };
        errands.answered(at(1_100), voters[0], &ID, Err(refusal));
        assert_eq!(errands.deadline(), Some(at(2_000)), "{refusal:?}");
        if refusal != RelayRefusal::Unknown {
            // It said that it did not propose this, and is not asked again yet.
            let decided = errands.answered(at(1_100), voters[0], &ID, Ok(Slot(9)));
            assert_eq!(decided, None, "{refusal:?}");
        }
        // The answer of the second one still counts, and for itself.
        errands.answered(at(1_200), voters[1], &ID, Err(RelayRefusal::Busy));
        let mut asked = Vec::new();
        errands.run(at(1_200), &voters, |to, _, _| {
            asked.push(to);
            true
        });
        assert_eq!(asked, [voters[2]], "{refusal:?}");
        expected.busy = 1;
        assert_eq!(errands.repeated(), expected, "{refusal:?}");
    }
}

#[test]
fn a_state_that_differs_shows_on_both_sides() {
    let mut network = damaged(&[NodeId(3)]);
    tick_through(&mut network, 1_023);
    network.pass(LONG);
    let mut told = Vec::new();
    for node in 1..=4 {
        // The page stays when a registry has halted.
        let page = shown(&mut network, node);
        let events = network.events(NodeId(node)).into_iter();
        let differ = events.filter(|event| matches!(event, RegistryEvent::DigestDiffers { .. }));
        let differ = differ.count() as u64;
        assert_eq!(page.get("digests_differ_total"), differ, "{node}");
        told.push(differ);
    }
    // The third one differs from the other voters and stops for that.
    assert!(told[2] >= 2 && told[0] == 1, "{told:?}");
}
