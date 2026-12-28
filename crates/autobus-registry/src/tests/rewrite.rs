//! What a new generation begins with, made out of a snapshot of the last one.

use std::collections::BTreeSet;

use autobus_core::position::LogPoint;
use autobus_core::registry::{
    Genesis, NodeView, Phase, Rebind, RegistryClient, RegistryEvent, VoterChange,
};
use autobus_core::time::MonoTime;
use bytes::Bytes;

use super::admission::{interrupted, whole};
use super::client::{Scratch, waker};
use super::cluster::{Cluster, around, cluster};
use super::inspect::open_as_seen;
use super::moves::limits;
use super::retention::{hand_over, members, release, short_lived};
use super::voters::{ids, promote};
use super::*;
use crate::consensus::{Checkpoint, genesis_of};
use crate::engine::{Engine, Seat};
use crate::log::Log;
use crate::testing::disk::Memory;
use crate::testing::network::decided_through;
use crate::transfer::Snapshot;
use crate::{
    Admitted, LocalRegistry, Network, OpenError, Plan, RewriteError, Rewritten, last_start,
    rewrite, view_of,
};

const NEXT: GenerationId = GenerationId([0x22; 16]);

/// A new generation in which `voters` vote. The first of them leads, and
/// the nodes `destroyed` never come back.
pub(super) fn plan(voters: &[u64], destroyed: &[u64]) -> Plan {
    Plan {
        generation: NEXT,
        voters: voters.iter().copied().map(NodeId).collect(),
        destroyed: destroyed.iter().copied().map(NodeId).collect(),
    }
}

/// What a node has that applied the same as `rig`.
fn export(rig: &Rig) -> (Bytes, Genesis) {
    let (through, view) = (rig.applied(), rig.view());
    let generation = view.active_generation().expect("bootstrapped");
    let voters = view.cluster.voters.clone();
    let genesis = genesis_of(generation, voters.clone(), voters);
    let snapshot = Snapshot {
        through,
        state: rig.registry.snapshot().into(),
        core: decided_through(&genesis, through).expect("decided"),
    };
    (snapshot.to_bytes(), genesis)
}

/// Goes on from `rig` as `plan` says, with all that is left of it in a file.
pub(super) fn recovered(rig: &Rig, plan: &Plan) -> (Rig, Rewritten) {
    let (snapshot, genesis) = export(rig);
    let made = rewrite(&snapshot, &genesis, plan).expect("a plan for this cluster");
    let state = Checkpoint::from_bytes(&made.snapshot)
        .expect("decodes")
        .state;
    let registry = Registry::from_snapshot(&state).expect("decodes");
    (rig.followed_by(registry), made)
}

fn boot_all(rig: &mut Rig, nodes: impl IntoIterator<Item = u64>) {
    for node in nodes {
        rig.boot(node);
    }
}

fn refusal(rig: &Rig, plan: &Plan) -> RewriteError {
    let (snapshot, genesis) = export(rig);
    rewrite(&snapshot, &genesis, plan).expect_err("nobody can carry that out")
}

#[test]
fn a_new_generation_names_its_voters_and_where_it_comes_from() {
    let mut rig = Rig::new(3, 2, 5);
    rig.hand_votes(&[1, 2, 3]);
    let (snapshot, genesis) = export(&rig);
    let (before, view) = view_of(&snapshot, &genesis).expect("reads");
    assert_eq!(format!("{view:?}"), format!("{:?}", rig.view()));
    assert_eq!(before.sha256, rig.registry.digest());
    let through = rig.applied();
    assert_eq!((before.generation, before.through), (GENERATION, through));

    let plan = plan(&[5, 1, 4], &[2, 3]);
    let (next, made) = recovered(&rig, &plan);
    let new = &made.genesis;
    assert_eq!((new.generation, &new.voters), (NEXT, &ids(&[1, 4, 5])));
    assert_eq!(new.leader_order, ids(&[5, 1, 4]));
    let limits = |genesis: &Genesis| (genesis.max_entry_bytes, genesis.max_message_bytes);
    assert_eq!(limits(new), limits(&crate::genesis(NEXT, ReplicaId(1))));
    let digest = next.registry.digest();
    assert_eq!(made.state.sha256, digest);
    assert_ne!(digest, before.sha256);
    let state = (made.state.generation, made.state.through, made.state.schema);
    assert_eq!(state, (NEXT, through, before.schema));

    let cluster = &made.view.cluster;
    assert_eq!(cluster.voters, new.voters);
    assert_eq!((cluster.elected, &cluster.change), (through, &None));
    assert_eq!(cluster.generations, [GENERATION, NEXT]);
    assert_eq!(cluster.begins, [Slot(0), Slot(through.0 + 1)]);
    // Whoever gets the file reads the same, and nobody else's genesis fits.
    let (state, view) = view_of(&made.snapshot, new).expect("reads");
    assert_eq!(state, made.state);
    assert_eq!(format!("{view:?}"), format!("{:?}", made.view));
    assert!(matches!(
        view_of(&made.snapshot, &genesis),
        Err(OpenError::Unfit(_))
    ));

    // Consensus goes on from the same as before, and nothing is left to
    // chance.
    let core = |bytes: &Bytes| Checkpoint::from_bytes(bytes).expect("decodes").core;
    assert_eq!(core(&made.snapshot), core(&snapshot));
    let again = rewrite(&snapshot, &genesis, &plan).expect("again");
    assert_eq!(again.snapshot, made.snapshot);
    assert_eq!((again.genesis, again.state), (made.genesis, made.state));
}

#[test]
fn a_plan_that_nobody_can_carry_out_says_why() {
    let mut rig = Rig::new(1, 1, 6);
    rig.hand_votes(&[1]);
    rig.block(4, true).expect("blocked");
    rig.finish_all();
    rig.block(5, true).expect("blocked");
    rig.finish_all();
    rig.remove(5, true).expect("removed");
    let known = Plan {
        generation: GENERATION,
        ..plan(&[1], &[])
    };
    let used = format!("the cluster has already been in generation {GENERATION}");
    for (plan, text) in [
        (known, used.as_str()),
        (plan(&[], &[1]), "no voter is named"),
        (plan(&[1; 1_025], &[]), "there can be at most 1024 voters"),
        (plan(&[1, 2, 1], &[]), "node 1 is named twice as a voter"),
        (plan(&[1, 9], &[]), "the snapshot does not know node 9"),
        (plan(&[1], &[3, 9]), "the snapshot does not know node 9"),
        (
            plan(&[2, 3], &[3]),
            "node 3 cannot both vote and be destroyed",
        ),
        (
            plan(&[1, 4], &[]),
            "node 4 cannot vote, because it is blocked",
        ),
        (plan(&[5], &[]), "node 5 cannot vote, because it is removed"),
    ] {
        assert_eq!(refusal(&rig, &plan).to_string(), text);
    }
    recovered(&rig, &plan(&[6, 3], &[1, 2, 4, 5]));
}

#[test]
fn a_snapshot_that_nothing_can_go_on_from_is_refused() {
    let rig = Rig::new(3, 1, 3);
    let (snapshot, genesis) = export(&rig);
    let plan = plan(&[1], &[]);
    let unfit = |snapshot: &Bytes, genesis: &Genesis, what: &str| {
        let read = view_of(snapshot, genesis).err();
        let made = rewrite(snapshot, genesis, &plan).err();
        let (Some(OpenError::Unfit(why)), Some(RewriteError::Snapshot(error))) = (read, made)
        else {
            panic!("{what} is taken");
        };
        assert!(why.contains(what), "{why}");
        assert_eq!(error.to_string(), format!("unfit registry snapshot: {why}"));
    };
    for short in [0, 3, 100, snapshot.len() - 1] {
        unfit(&snapshot.slice(..short), &genesis, "does not decode");
    }
    let other = Genesis {
        generation: NEXT,
        ..genesis.clone()
    };
    unfit(&snapshot, &other, "another generation");
    let nobody = Genesis {
        voters: Vec::new(),
        ..genesis.clone()
    };
    unfit(&snapshot, &nobody, "names no voter");

    let through = rig.applied();
    let pack = |registry: &Registry, genesis: &Genesis, core_through| {
        let snapshot = Snapshot {
            through,
            state: registry.snapshot().into(),
            core: decided_through(genesis, core_through).expect("decided"),
        };
        snapshot.to_bytes()
    };
    let earlier = pack(&rig.registry, &genesis, Slot(through.0 - 1));
    unfit(&earlier, &genesis, "another slot");
    let mut other = rig.registry.clone();
    other.edit(|state| state.cluster.voters = ids(&[1, 2]));
    let strange = pack(&other, &genesis, through);
    unfit(&strange, &genesis, "other voters");
    let mut wrong = rig.registry.clone();
    wrong.edit(|state| state.next_node = NodeId(1));
    let wrong = pack(&wrong, &genesis, through);
    assert!(view_of(&wrong, &genesis).is_err());

    // Nor does anybody begin a new generation with others than were named.
    let made = rewrite(&snapshot, &genesis, &plan).expect("made");
    assert!(view_of(&made.snapshot, &made.genesis).is_ok());
    let others = Genesis {
        voters: ids(&[1, 2]),
        leader_order: ids(&[1, 2]),
        ..made.genesis.clone()
    };
    assert!(view_of(&made.snapshot, &others).is_err());
}

/// Nothing goes on that somebody did in the generation before, and what is
/// known of the past stays.
#[test]
fn whatever_was_under_way_is_over() {
    let mut rig = Rig::new(3, 4, 6);
    rig.hand_votes(&[1, 2, 3]);
    let closed = hand_over(&mut rig, 5);
    let reseated = ShardId(1);
    let key = rig.view().shard(reseated).expect("a shard").current;
    let slow = rig.epoch(key.expect("open")).replicas[0].node.0;
    rig.reseat_shard(reseated, &[slow], 0).expect("handed over");
    let given_up = |rig: &Rig| {
        let state = rig.registry.state().expect("a cluster");
        let shard = &state.shards[reseated.0 as usize];
        let nodes = state.nodes.values();
        let nodes = nodes.filter(|node| node.given_up.is_some()).count();
        (shard.exclusions.len(), shard.reseats.len(), nodes)
    };
    assert_eq!(given_up(&rig), (1, 1, 1));
    rig.capacity(4, true).expect("noted");
    let silent = Command::Suspect {
        target: rig.incarnation(5),
        seq: 1,
        failed: autobus_core::id::Paths::HEARTBEAT,
    };
    rig.by(1, silent).expect("noted");
    let expect = rig.view().cluster.configured;
    rig.run(super::moves::set_config(expect, limits(1, 0), false))
        .expect("changed");
    let elected = rig.view().cluster.elected;
    rig.run(promote(elected.0, &[4])).expect("recorded");
    rig.run(super::rebalance::rebalance(Slot(0)))
        .expect("begun");
    let before = rig.view();
    let change = before.cluster.change.as_ref();
    assert!(change.is_some_and(|change: &VoterChange| change.effective.is_none()));
    assert!(
        before
            .cluster
            .rebalance
            .is_some_and(|last| last.next.is_some())
    );
    assert!(!before.nodes[&NodeId(5)].suspected_by.is_empty());

    let (rig, made) = recovered(&rig, &plan(&[1, 4], &[2]));
    let (slot, now) = (rig.applied(), made.view);
    assert_eq!(
        (now.cluster.change.clone(), now.cluster.elected),
        (None, slot)
    );
    assert_eq!(now.cluster.rebalance.and_then(|last| last.next), None);
    let kept = |view: &RegistryView| {
        let cluster = &view.cluster;
        let settings = (cluster.settings.clone(), cluster.configured);
        (settings, view.time_ms, view.tick_seq, view.keys.len())
    };
    assert_eq!(kept(&now), kept(&before));
    for (id, node) in now.nodes.iter() {
        let was = &before.nodes[id];
        assert!(
            !node.up && !node.full && node.suspected_by.is_empty(),
            "{node:?}"
        );
        assert_eq!(
            (node.boot, node.replica, node.key),
            (was.boot, was.replica, was.key)
        );
        assert_eq!(rig.incarnation(id.0).generation, GENERATION);
    }
    assert_eq!((now.has_place(), now.moves().waiting), (false, 0));
    for shard in &now.shards {
        assert_eq!(shard.current, None);
        let last = shard.epochs.last().expect("assigned once");
        assert_eq!((last.phase, last.superseded), (Phase::Closing, Some(slot)));
        let generation = NEXT;
        let was_open = true;
        let recovery = StopEvidence::Recovery {
            generation,
            was_open,
        };
        assert_eq!(last.evidence.stop, Some(recovery));
        assert!(last.stopped);
    }
    // A reseat from before keeps nobody away and delays no other.
    assert_eq!(given_up(&rig), (0, 0, 0));
    // Every shard can have accepted something since, also an idle one. So
    // its IDs come back a whole window after the last handoff.
    let window_ms = now.cluster.max_dedup_window_ms;
    for shard in &rig.registry.state().expect("a cluster").shards {
        assert_eq!(shard.pending_loss_window_ms, Some(window_ms));
    }
    // What had its end keeps it. Only its sequencer has stopped for certain.
    let was = before.epoch(closed).expect("on record");
    let mut expected = was.clone();
    let mut evidence = (*was.evidence).clone();
    assert_eq!((was.stopped, &evidence.stop), (false, &None));
    evidence.stop = Some(StopEvidence::Recovery {
        generation: NEXT,
        was_open: false,
    });
    (expected.stopped, expected.evidence) = (true, Arc::new(evidence));
    let is = now.epoch(closed).expect("on record");
    assert_eq!(format!("{is:?}"), format!("{expected:?}"));
}

/// The second recovery comes while the first boot of the one before still
/// waits for the others.
#[test]
fn every_generation_waits_for_its_nodes_from_its_first_boot() {
    // One node is enough for a shard, and the first one back had some of them in
    // the snapshot. They can have moved since, so they wait like any other.
    let rig = Rig::new(1, 8, 3);
    assert!(!rig.held_by(1).is_empty());
    let open = |rig: &Rig| {
        let view = rig.view();
        let open = view.shards.iter().filter(|shard| shard.current.is_some());
        open.count()
    };
    let (mut rig, _) = recovered(&rig, &plan(&[1, 2, 3], &[]));
    let holddown_ms = rig.view().cluster.settings.placement_holddown_ms;
    rig.boot(1);
    rig.tick(holddown_ms - 1).expect("tick");
    assert_eq!(open(&rig), 0);
    let again = Plan {
        generation: GenerationId([0x33; 16]),
        ..plan(&[1, 2, 3], &[])
    };
    let (mut rig, _) = recovered(&rig, &again);
    rig.boot(1);
    rig.tick(holddown_ms - 1).expect("tick");
    assert_eq!(open(&rig), 0);
    let mut late = rig.clone();
    late.tick(1).expect("tick");
    assert_eq!(open(&late), 8);
    rig.boot(2);
    rig.boot(3);
    assert_eq!(open(&rig), 8);
}

/// No command says that a cluster was recovered. Whoever takes one that does
/// would believe it of a sequencer that still runs.
#[test]
fn nobody_reports_a_recovery() {
    let mut rig = Rig::new(3, 1, 3);
    let key = rig.current();
    let sequencer = rig.epoch(key).sequencer;
    rig.reseat(&[], 0).expect("reseat");
    let generation = GENERATION;
    let was_open = false;
    let evidence = StopEvidence::Recovery {
        generation,
        was_open,
    };
    let stop = Command::StopSequencer {
        key,
        sequencer,
        evidence,
    };
    assert_eq!(rig.run(stop), Err(Rejected::Invalid));
    assert!(!rig.epoch(key).stopped);
}

#[test]
fn a_destroyed_node_is_blocked_with_the_last_process_that_ran_there() {
    let mut rig = Rig::new(1, 1, 6);
    rig.hand_votes(&[1]);
    for node in [5, 6] {
        rig.block(node, true).expect("blocked");
        rig.finish_all();
    }
    rig.remove(5, true).expect("removed");
    let before = rig.view();
    let last = rig.incarnation(2);
    // Whoever is not removed can go on, unless it is destroyed.
    for (destroyed, left) in [(&[][..], vec![1, 2, 3, 4, 6]), (&[2, 6], vec![1, 3, 4])] {
        let (_, made) = recovered(&rig, &plan(&[1], destroyed));
        let goes_on = |id: &u64| crate::rewrite::is_left(&made.view, NodeId(*id));
        assert_eq!((1..=7).filter(goes_on).collect::<Vec<_>>(), left);
    }
    let (rig, _) = recovered(&rig, &plan(&[1], &[2, 5, 6]));
    let slot = rig.applied();
    let now = rig.view();
    let begun = rig.registry.state().expect("a cluster").cluster.active();
    assert_eq!(begun.destroyed, [2, 5, 6].map(NodeId).into());
    let node = |view: &RegistryView, id| -> NodeView { view.nodes[&NodeId(id)].clone() };
    let state = |id| (node(&now, id).state, node(&now, id).changed);
    let was = |id| (node(&before, id).state, node(&before, id).changed);
    assert_eq!(state(2), (NodeState::Blocked, slot));
    assert_eq!((state(1), state(3)), (was(1), was(3)));
    // For these two somebody had decided that before.
    assert_eq!((state(5), state(6)), (was(5), was(6)));
    assert_eq!(state(5).0, NodeState::Removed);
    let banned = |id| node(&now, id).banned.clone();
    assert!(banned(2).contains(&last) && banned(3).is_empty());
    assert!(banned(6).contains(&rig.incarnation(6)));
}

/// The members did not hear of a commit that was told of when it was to be
/// trimmed some day. Consumers can have read everything through there.
#[test]
fn a_mark_is_a_commit_as_well() {
    let ends_at = |tails: [u64; 3], said_clean: Option<(bool, u64)>| {
        let mut rig = short_lived(3, 1, 3);
        let key = rig.current();
        release(&mut rig, key, 6).expect("noted");
        let point = LogPoint {
            generation: GENERATION,
            epoch: key.epoch,
            offset: offset(6),
        };
        let marks = &rig.shard().marks;
        assert_eq!(marks.last().map(|mark| mark.through), Some(point));
        rig.edit(|state| {
            let slot = Slot(state.shards[0].epochs[0].created.0 + 1);
            state.supersede(slot, S0);
        });
        if let Some((is_own, end)) = said_clean {
            if !is_own {
                rig.boot(1);
            }
            let answers = rig.answers(key, &[(1, tail(true, end, 0))]);
            rig.run(Command::Fenced { key, answers }).expect("fenced");
        }
        let (mut rig, _) = recovered(&rig, &plan(&[1], &[]));
        boot_all(&mut rig, 1..=3);
        let is_said = |end| said_clean.is_some_and(|(_, said)| said == end);
        let said = tails.map(|end| tail(is_said(end), end, 0));
        let said = [1, 2, 3].into_iter().zip(said);
        let command = rig.decided(key, &said.collect::<Vec<_>>());
        rig.run(command).expect("decided");
        let decision = rig.epoch(key).decision.expect("decided");
        (decision.end.get(), decision.losses[0].first().get())
    };
    assert_eq!(ends_at([9, 8, 9], None), (6, 7));
    // Below it every member has all that was committed.
    assert_eq!(ends_at([4, 5, 4], None), (5, 6));
    // One of the two cannot be true, and still the epoch has to end.
    assert_eq!(ends_at([4, 4, 4], Some((true, 4))), (4, 5));
    // A later process of the member can have less, as a copy of its disk has.
    assert_eq!(ends_at([4, 8, 9], Some((false, 4))), (6, 7));
}

/// Of an epoch whose end is on record nothing is lost with the later slots.
#[test]
fn an_end_that_is_known_stays() {
    let mut rig = Rig::new(3, 1, 4);
    let key = rig.current();
    let nodes = members(&rig, key);
    rig.reseat(&[], 0).expect("reseat");
    let ends = [9, 5, 7];
    let tails = [0, 1, 2].map(|at| (nodes[at], tail(false, ends[at], 2)));
    let command = rig.decided(key, &tails);
    rig.run(command).expect("decided");
    let decision = rig.epoch(key).decision;
    let (mut rig, _) = recovered(&rig, &plan(&[1, 2, 3], &[]));
    let epoch = rig.epoch(key);
    assert_eq!((epoch.phase, epoch.stopped), (Phase::Decided, true));
    assert_eq!(epoch.decision, decision);
    assert!(decision.is_some_and(|decision| decision.end == offset(9)));
    boot_all(&mut rig, 1..=4);
    let whole = [range(3, 9)];
    let holders: Vec<_> = nodes.iter().map(|node| (*node, &whole[..])).collect();
    let command = rig.recovered(key, &holders);
    rig.run(command).expect("recovered");
    // The one that was open then has to end first.
    assert_eq!(rig.unresolved(), [S0]);
}

/// A clean end needs no word that the sequencer has stopped, but a loss does.
#[test]
fn what_was_handed_over_can_be_declared_lost_later() {
    let mut rig = Rig::new(3, 1, 6);
    let key = hand_over(&mut rig, 5);
    let holders = members(&rig, key);
    assert_eq!(rig.epoch(key).phase, Phase::Recovered);
    let all = range(1, 5);
    let lost = super::retention::force(&rig, key, all);
    assert_eq!(rig.clone().run(lost), Err(Rejected::StopRequired));

    // Their disks fail only after the recovery.
    let left: Vec<_> = (1..=6).filter(|node| !holders.contains(node)).collect();
    let (mut rig, _) = recovered(&rig, &plan(&left, &[]));
    boot_all(&mut rig, left);
    let mut lost = super::retention::force(&rig, key, all);
    if let Command::ForceEnd { gone, .. } = &mut lost {
        gone.retain(|gone| holders.contains(&gone.node.0));
    }
    rig.run(lost).expect("nothing of before runs any more");
    let decision = rig.epoch(key).decision.expect("decided");
    assert_eq!(decision.losses.len(), 1);
}

/// The first of them is what stopped the sequencer. The second one stops
/// what ran since.
#[test]
fn a_second_recovery_leaves_the_first_one_as_it_is() {
    let rig = Rig::new(3, 1, 3);
    let old = rig.current();
    let (mut rig, _) = recovered(&rig, &plan(&[1, 2, 3], &[]));
    boot_all(&mut rig, 1..=3);
    let current = rig.current();
    let last = GenerationId([0x33; 16]);
    let again = Plan {
        generation: last,
        ..plan(&[2, 3], &[1])
    };
    let (rig, made) = recovered(&rig, &again);
    let stop = |rig: &Rig, key| rig.epoch(key).evidence.stop.clone();
    let was_open = true;
    let by = |generation| {
        Some(StopEvidence::Recovery {
            generation,
            was_open,
        })
    };
    assert_eq!((stop(&rig, old), stop(&rig, current)), (by(NEXT), by(last)));
    assert_eq!(made.view.cluster.generations, [GENERATION, NEXT, last]);
    let known = Plan {
        generation: NEXT,
        ..plan(&[2], &[])
    };
    assert!(matches!(
        refusal(&rig, &known),
        RewriteError::KnownGeneration(NEXT)
    ));
}

/// Real registries stop, one of them is copied, and others go on from that.
fn lose_two_of_three(seed: u64) -> (Cluster, Rewritten) {
    let mut network = cluster(3, 2, 2, seed);
    network.boot_all();
    for _ in 0..3 {
        let command = network.tick(NodeId(1));
        network.submit(NodeId(1), command).expect("ticks");
    }
    // Nodes 1 and 2 decide with node 3 what the others do not hear of.
    for (from, to) in [(1, 4), (2, 4), (3, 4), (5, 4)] {
        network.cut(NodeId(from), NodeId(to));
    }
    let command = network.tick(NodeId(1));
    network.submit(NodeId(1), command).expect("ticks");
    let ahead = network.view(NodeId(1)).applied;
    for node in 1..=5 {
        network.crash(NodeId(node));
    }
    let voters = ids(&[1, 2, 3]);
    let genesis = genesis_of(GENERATION, voters.clone(), voters);
    let seen = crate::inspect::look(
        network.disk(NodeId(4)),
        &genesis,
        ReplicaId(4),
        BTreeSet::new(),
    );
    let export = seen.export().expect("exported");
    assert!(export.state.through < ahead, "it missed nothing");
    let made = rewrite(&export.bytes, &genesis, &plan(&[4, 3, 5], &[1, 2]));
    let made = made.expect("made");
    (around(Network::recovered(&made, seed)), made)
}

#[test]
fn real_registries_go_on_in_the_new_generation() {
    for seed in 0..4 {
        let (mut network, made) = lose_two_of_three(seed);
        assert_eq!(network.up(), [3, 4, 5].map(NodeId));
        network.boot_all();
        let view = network.view(NodeId(5));
        let begins = Slot(made.state.through.0 + 1);
        for node in [3, 4, 5] {
            let boot = view.incarnation(NodeId(node)).expect("booted");
            assert!(boot.generation == NEXT && boot.boot_slot >= begins);
        }
        // Two of the three are a majority, and the lost ones are not missed.
        network.crash(NodeId(4));
        let command = network.tick(NodeId(3));
        let ticked = network.submit(NodeId(3), command);
        assert!(matches!(ticked, Ok(Applied::Tick { .. })), "{ticked:?}");
        network.restart(NodeId(4)).expect("opens");
        network.boot(NodeId(4), 9);
        network.level();
    }
}

/// It is not out for good, so it has the new registry, and nobody tells it
/// anything until an admin lets it in.
#[test]
fn a_blocked_node_waits_in_the_new_generation() {
    let mut network = cluster(3, 2, 2, 11);
    network.boot_all();
    let (first, blocked) = (NodeId(1), NodeId(5));
    let expect = network.view(first).nodes[&blocked].changed;
    let command = super::shut_out::block(blocked.0, expect, true);
    network.submit(first, command).expect("blocked");
    network.catch_up(NodeId(4));
    for node in 1..=5 {
        network.crash(NodeId(node));
    }
    let voters = ids(&[1, 2, 3]);
    let genesis = genesis_of(GENERATION, voters.clone(), voters);
    let disk = network.disk(NodeId(4));
    let seen = crate::inspect::look(disk, &genesis, ReplicaId(4), BTreeSet::new());
    let export = seen.export().expect("exported");
    let made = rewrite(&export.bytes, &genesis, &plan(&[3, 4], &[1, 2])).expect("made");

    let mut network = around(Network::recovered(&made, 11));
    assert_eq!(network.up(), [3, 4, 5].map(NodeId));
    let seed = NodeId(3);
    network.boot(seed, 1);
    network.boot(NodeId(4), 2);
    for _ in 0..3 {
        let command = network.tick(seed);
        network.submit(seed, command).expect("ticks");
    }
    assert_eq!(network.view(blocked).applied, made.state.through);
    let expect = network.view(seed).nodes[&blocked].changed;
    let command = super::shut_out::unblock(blocked.0, expect);
    network.submit(seed, command).expect("let in");
    let boot = network.boot(blocked, 3);
    assert_eq!((boot.node, boot.generation), (blocked, NEXT));
    network.level();
}

/// The links of two generations refuse each other, so no snapshot of a later
/// one gets this far. If one does, consensus refuses it. The registry in it
/// goes on from the one here, and nobody may be told of another history.
#[test]
fn a_snapshot_of_a_later_generation_is_not_taken_and_is_no_other_history() {
    let rig = Rig::new(3, 1, 3);
    let (snapshot, genesis) = export(&rig);
    let seat = Seat::new(genesis.clone(), ReplicaId(1), [1; 32], Box::new(()));
    let old = Checkpoint::from_bytes(&snapshot).expect("decodes");
    let mut engine = Engine::adopt(
        Memory::default(),
        seat,
        Snapshot {
            through: rig.applied(),
            state: old.state,
            core: old.core,
        },
    )
    .expect("adopts");

    let made = rewrite(&snapshot, &genesis, &plan(&[1, 2, 3], &[])).expect("made");
    let mut network = around(Network::recovered(&made, 5));
    network.boot_all();
    network.crash(NodeId(1));
    let disk = network.disk(NodeId(1));
    let seen = crate::inspect::look(disk, &made.genesis, ReplicaId(1), BTreeSet::new());
    let export = seen.export().expect("exported");
    let later = Checkpoint::from_bytes(&export.bytes).expect("decodes");
    let through = export.state.through;
    assert!(through > rig.applied());

    let fits = decided_through(&genesis, through).expect("decided");
    for core in [later.core, fits] {
        let state = later.state.clone();
        let snapshot = Snapshot {
            through,
            state,
            core,
        };
        engine.bring(NodeId(2), snapshot);
        let mut events = Vec::new();
        engine.run(MonoTime::ZERO, &mut events).expect("goes on");
        let told = |event: &RegistryEvent| matches!(event, RegistryEvent::OtherHistory { .. });
        assert!(!events.iter().any(told), "{events:?}");
        assert_eq!(engine.registry().applied(), Some(rig.applied()));
    }
}

/// A node that was killed between its start here and in its store knows by
/// the nonce that the start was its own.
#[test]
fn a_snapshot_tells_of_the_last_start_of_a_node() {
    let mut rig = Rig::cold(bootstrap(1, 1), vec![plain_node(), plain_node()]);
    rig.boot(1);
    rig.boot(2);
    rig.boot(2);
    let (snapshot, genesis) = export(&rig);
    let start = |snapshot: &Bytes, genesis: &Genesis, node| {
        last_start(snapshot, genesis, NodeId(node)).expect("reads")
    };
    for node in [1, 2] {
        let slot = rig.incarnation(node).boot_slot;
        let expected = Some((slot, nonce_at(node, slot)));
        assert_eq!(start(&snapshot, &genesis, node), expected);
        // A recovery leaves it as it was.
        let made = rewrite(&snapshot, &genesis, &plan(&[1], &[2])).expect("made");
        assert_eq!(start(&made.snapshot, &made.genesis, node), expected);
    }
    // One that never ran, and one that nobody knows.
    assert_eq!(
        [3, 9].map(|node| start(&snapshot, &genesis, node)),
        [None; 2]
    );
    let other = Genesis {
        generation: NEXT,
        ..genesis
    };
    assert!(last_start(&snapshot, &other, NodeId(1)).is_err());
}

/// The seat of `replica` in the generation that begins with `made`.
fn seat_in(made: &Rewritten, replica: u32) -> Seat {
    let seed = [replica as u8; 32];
    Seat::new(made.genesis.clone(), ReplicaId(replica), seed, Box::new(()))
}

/// The registry that node 1 leaves of six, and what goes on from it without
/// nodes 2 and 3.
fn installable() -> (Rewritten, Bytes, Genesis) {
    let mut rig = Rig::new(3, 4, 6);
    rig.hand_votes(&[1, 2, 3]);
    rig.drain(5, false).expect("drains");
    rig.block(6, true).expect("blocked");
    let (snapshot, genesis) = export(&rig);
    let made = rewrite(&snapshot, &genesis, &plan(&[1, 4], &[2, 3])).expect("made");
    (made, snapshot, genesis)
}

#[test]
fn a_recovery_leaves_a_whole_registry_or_none() {
    let (made, ..) = installable();
    let mut all = Vec::new();
    // One that votes, one that is new to that, one that drains, and one that
    // is blocked.
    for replica in [1, 4, 5, 6] {
        let seat = || seat_in(&made, replica);
        let recover = |memory: &Memory| Engine::recover(memory.clone(), seat(), &made.snapshot);
        let memory = Memory::default();
        let expected = whole(&recover(&memory).expect("begins"));
        assert_eq!(expected.0, made.state.through);
        assert!(matches!(recover(&memory), Err(OpenError::Exists)));
        // Consensus goes on in the new group from the first byte on.
        let (_, contents) = Log::open(memory.clone()).expect("opens");
        let written = Checkpoint::from_bytes(&contents.snapshot).expect("decodes");
        assert_eq!(written.state, expected.1);
        assert_eq!(written.core, expected.2);
        for _ in 0..2 {
            let engine = open_as_seen(&memory, seat()).expect("opens");
            assert_eq!(whole(&engine), expected);
        }

        let mut left = 0;
        for memory in interrupted(&Memory::default(), recover, seat, &expected) {
            for memory in interrupted(&memory, recover, seat, &expected) {
                left += 1;
                drop(recover(&memory).expect("begins at last"));
                let engine = open_as_seen(&memory, seat()).expect("opens");
                assert_eq!(whole(&engine), expected);
            }
        }
        assert!(left > 0);
        all.push(expected);
    }
    // Wherever it is installed, it is the same cluster.
    assert!(all.iter().all(|other| *other == all[0]));
}

#[test]
fn nobody_begins_with_what_is_not_theirs() {
    let (made, before, old) = installable();
    let unfit = |snapshot: &Bytes, seat: Seat, why: &str| {
        let memory = Memory::default();
        let error = Engine::recover(memory.clone(), seat, snapshot).err();
        assert!(
            matches!(error, Some(OpenError::Unfit(what)) if what.contains(why)),
            "{why}: {error:?}"
        );
        assert!(memory.disk().names.is_empty(), "{why}");
    };
    // Two are destroyed, and there is no seventh.
    for replica in [2, 3, 7] {
        unfit(&made.snapshot, seat_in(&made, replica), "not take part");
    }
    let seat = |genesis: &Genesis| {
        let genesis = genesis.clone();
        Seat::new(genesis, ReplicaId(1), [1; 32], Box::new(()))
    };
    unfit(&made.snapshot, seat(&old), "another generation");
    unfit(&before, seat(&made.genesis), "another generation");
    // A generation that goes on already is joined and not begun.
    unfit(&before, seat(&old), "no generation begins");
    let large = Genesis {
        max_message_bytes: u32::MAX,
        ..made.genesis.clone()
    };
    unfit(&made.snapshot, seat(&large), "exceed a link");
}

/// A file can be put together from two, and its sum is right all the same.
#[test]
fn a_state_goes_only_with_its_own_genesis_and_consensus() {
    let (made, before, old) = installable();
    let refused = |snapshot: &Bytes, genesis: &Genesis, why: &str| {
        let next = Plan {
            generation: GenerationId([0x33; 16]),
            ..plan(&[1, 4], &[])
        };
        let read = view_of(snapshot, genesis).err();
        let gone_on = match rewrite(snapshot, genesis, &next) {
            Err(RewriteError::Snapshot(error)) => Some(error),
            _ => None,
        };
        for error in [read, gone_on] {
            let is_told = matches!(error, Some(OpenError::Unfit(what)) if what.contains(why));
            assert!(is_told, "{why}: {error:?}");
        }
    };
    for (snapshot, genesis) in [(&before, &old), (&made.snapshot, &made.genesis)] {
        view_of(snapshot, genesis).expect("its own");
        let large = Genesis {
            max_message_bytes: u32::MAX,
            ..genesis.clone()
        };
        refused(snapshot, &large, "exceed a link");
        for voters in [ids(&[1]), ids(&[4, 1]), ids(&[1, 2, 3, 4])] {
            let other = Genesis {
                leader_order: voters.clone(),
                voters,
                ..genesis.clone()
            };
            refused(snapshot, &other, "names other voters");
        }
    }

    // Another cluster has decided as many slots.
    let through = made.state.through;
    let with = |snapshot: &Bytes, core: Bytes| {
        let own = Snapshot::from_bytes(through, snapshot).expect("decodes");
        Snapshot { core, ..own }.to_bytes()
    };
    let core = |generation| {
        let genesis = Genesis {
            generation,
            ..old.clone()
        };
        decided_through(&genesis, through).expect("decided")
    };
    let another = core(GenerationId([0x44; 16]));
    refused(&with(&before, another.clone()), &old, "");
    refused(&with(&made.snapshot, another.clone()), &made.genesis, "");

    // A second recovery at once finds consensus as the first one did.
    let next = Plan {
        generation: GenerationId([0x33; 16]),
        ..plan(&[4], &[])
    };
    let again = rewrite(&made.snapshot, &made.genesis, &next).expect("made");
    view_of(&again.snapshot, &again.genesis).expect("its own");
    refused(&with(&again.snapshot, another), &again.genesis, "");
    // With a slot between them, it is what the second one left.
    view_of(&with(&again.snapshot, core(NEXT)), &again.genesis).expect("its own");
    let state = Checkpoint::from_bytes(&made.snapshot)
        .expect("decodes")
        .state;
    let mut rig = Rig::of(Registry::from_snapshot(&state).expect("decodes"));
    rig.boot(1);
    let (snapshot, genesis) = export(&rig);
    let last = rewrite(&snapshot, &genesis, &next).expect("made");
    let own = Snapshot::from_bytes(rig.applied(), &last.snapshot).expect("decodes");
    let first = decided_through(&old, rig.applied()).expect("decided");
    let first = Snapshot { core: first, ..own }.to_bytes();
    refused(&first, &last.genesis, "");
}

/// The genesis stays as it is for as long as the generation lasts.
#[test]
fn a_genesis_names_the_first_voters_when_others_vote() {
    let mut network = cluster(1, 2, 1, 5);
    network.boot_all();
    let voters = super::voters::change(&mut network, NodeId(1), &[2, 3]);
    assert_eq!(voters, ids(&[1, 2, 3]));
    network.crash(NodeId(1));
    let genesis = crate::genesis(GENERATION, ReplicaId(1));
    let disk = network.disk(NodeId(1));
    let seen = crate::inspect::look(disk, &genesis, ReplicaId(1), BTreeSet::new());
    let export = seen.export().expect("exported");
    view_of(&export.bytes, &genesis).expect("its own");
    let made = rewrite(&export.bytes, &genesis, &plan(&[2, 3], &[1])).expect("made");
    assert_eq!(made.view.cluster.voters, ids(&[2, 3]));
}

#[test]
fn a_survivor_goes_on_in_a_real_directory() {
    let dir = Scratch::new("recover");
    let (made, ..) = installable();
    let node = ReplicaId(1);
    let recover = || LocalRegistry::recover(&dir.0, &made.genesis, &made.snapshot, node);
    let open = || {
        let genesis = made.genesis.clone();
        LocalRegistry::open(&dir.0, genesis, node, Box::new(()), waker())
    };
    assert!(matches!(open(), Err(OpenError::Missing)));
    recover().expect("begins");
    assert!(matches!(recover(), Err(OpenError::Exists)));
    for _ in 0..2 {
        let view = open().expect("opens").view();
        assert_eq!(view.applied, made.state.through);
        assert_eq!(view.active_generation(), Some(NEXT));
        assert_eq!(view.cluster.voters, made.genesis.voters);
    }
}

/// The registry of a node is lost before it has run in the new generation.
/// Its store knows the last boot of the one before, and so does the cluster.
#[test]
fn a_survivor_gets_another_registry_before_its_first_boot() {
    let (mut network, made) = lose_two_of_three(7);
    let node = NodeId(5);
    let last_boot = made.view.incarnation(node);
    assert!(last_boot.is_some_and(|boot| boot.generation == GENERATION));
    network.crash(node);
    // The others vote without it first.
    let seed = NodeId(3);
    network.boot(NodeId(4), 1);
    network.boot(seed, 2);
    let elected = network.view(seed).cluster.elected;
    let demoted = super::leaving::demote(elected.0, node.0);
    network.submit(seed, demoted).expect("recorded");
    super::voters::settle(&mut network, seed);
    assert_eq!(network.view(seed).cluster.voters, ids(&[3, 4]));

    let ask = |generation, last_boot| Command::Rebind {
        generation,
        node,
        expect: ReplicaId(5),
        operation: [7; 16],
        last_boot,
    };
    let current = last_boot.map(|boot| boot.boot_slot);
    // It is the one that the node ran as before the recovery.
    let mut nonce = [0xb0; 16];
    nonce[..8].copy_from_slice(&node.0.to_le_bytes());
    let nonce = Some(nonce);
    let same_slot = last_boot.map(|boot| Incarnation {
        generation: NEXT,
        ..boot
    });
    for wrong in [None, same_slot] {
        let refused = network.submit(seed, ask(NEXT, wrong));
        assert_eq!(refused, Err(Rejected::StaleBoot { current, nonce }));
    }
    let replica = ReplicaId(6);
    let rebound = network.submit(seed, ask(NEXT, last_boot));
    assert_eq!(rebound, Ok(Applied::Rebind { replica }));
    network.catch_up(seed);
    let view = network.view(seed);
    let known = &view.nodes[&node];
    let previous = ReplicaId(5);
    let operation = [7; 16];
    let last = Rebind {
        operation,
        previous,
    };
    assert_eq!((known.replica, known.rebind), (replica, Some(last)));
    let admitted = |last_boot| Admitted {
        key: known.key,
        node,
        replica,
        genesis: made.genesis.clone(),
        through: view.applied,
        last_boot,
        ..super::admission::second()
    };
    let through = view.applied;
    let snapshot = network.read_snapshot(node, seed, through).expect("arrives");
    for wrong in [None, same_slot] {
        let refused = network.join(admitted(wrong), snapshot.clone());
        assert!(matches!(refused, Err(OpenError::Unfit(_))), "{refused:?}");
    }
    network.join(admitted(last_boot), snapshot).expect("joins");
    let boot = network.boot(node, 3);
    assert_eq!(boot.generation, NEXT);
    network.level();
}
