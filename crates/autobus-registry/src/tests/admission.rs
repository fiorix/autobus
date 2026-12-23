//! Join tokens, the identities they grant and the registry of a new node.

use autobus_core::id::{Permissions, TokenId};
use autobus_core::registry::{NodeState, RegistryEvent, TokenView};
use autobus_core::time::MonoTime;

use super::cluster::{Cluster, LONG, cluster};
use super::durable::{create, seat, submit};
use super::*;
use crate::engine::{Engine, Seat};
use crate::testing::disk::{Memory, aftermaths};
use crate::{OpenError, PullError, Snapshot, Weather, token_hash};

const TOKEN: TokenId = TokenId([0x70; 16]);
const SECRET: [u8; 32] = [0x5e; 32];

pub(super) fn token(ttl_ms: u64, uses: u32, roles: Roles) -> Command {
    Command::TokenCreate {
        by: ADMIN,
        token: TOKEN,
        secret_sha256: token_hash(bootstrap(1, 1).cluster_id, TOKEN, &SECRET),
        ttl_ms,
        uses,
        roles,
    }
}

pub(super) fn admit(key: u8, roles: Roles) -> Command {
    Command::Admit {
        token: TOKEN,
        key: NodeKey([key; 32]),
        url: format!("https://key-{key}.test"),
        zone: Some("z1".to_owned()),
        roles,
        weight: 2,
    }
}

fn identity(id: u32) -> Outcome {
    Ok(Applied::Admit {
        node: NodeId(u64::from(id)),
        replica: ReplicaId(id),
    })
}

#[test]
fn a_token_hash_has_fixed_bytes() {
    // Computed with another implementation from the documented layout.
    let secret = std::array::from_fn(|index| index as u8);
    let hash = token_hash(bootstrap(1, 1).cluster_id, TOKEN, &secret);
    let hex: String = hash.iter().map(|byte| format!("{byte:02x}")).collect();
    assert_eq!(hex, TOKEN_HASH);
}

const TOKEN_HASH: &str = "e298095f90fe60713eb03c8a507708202b27793ea35c7ddebcdfbc44f73db8ae";

#[test]
fn a_token_is_created_once_by_an_admin() {
    let mut rig = Rig::new(1, 1, 1);
    rig.elapse(700);
    let stranger = ClientKey([0x0e; 32]);
    let as_stranger = |command: &Command| match command.clone() {
        Command::TokenCreate {
            token,
            secret_sha256,
            ttl_ms,
            uses,
            roles,
            ..
        } => Command::TokenCreate {
            by: stranger,
            token,
            secret_sha256,
            ttl_ms,
            uses,
            roles,
        },
        other => panic!("{other:?}"),
    };
    let good = token(5_000, 2, Roles::STORAGE);
    for (command, reason) in [
        (as_stranger(&good), Rejected::NotPermitted),
        (token(0, 2, Roles::STORAGE), Rejected::Invalid),
        (token(5_000, 0, Roles::STORAGE), Rejected::Invalid),
        (token(u64::MAX, 2, Roles::STORAGE), Rejected::Invalid),
    ] {
        assert_eq!(rig.run(command), Err(reason));
    }
    assert!(rig.view().tokens.is_empty());

    assert_eq!(rig.run(good.clone()), Ok(Applied::TokenCreate));
    let view = TokenView {
        secret_sha256: token_hash(rig.view().cluster.cluster_id, TOKEN, &SECRET),
        expires_ms: 5_700,
        uses_left: 2,
        roles: Roles::STORAGE,
    };
    assert_eq!(rig.view().tokens[&TOKEN], view);

    // A retry extends nothing, and gives no use back.
    rig.elapse(300);
    rig.run(admit(2, Roles::STORAGE)).expect("admitted");
    let before = rig.registry.state().cloned();
    assert_eq!(rig.run(good.clone()), Ok(Applied::TokenCreate));
    assert_eq!(rig.registry.state().cloned(), before);
    let mut others = vec![
        token(5_001, 2, Roles::STORAGE),
        token(5_000, 1, Roles::STORAGE),
        token(5_000, 2, Roles::ALL),
    ];
    let mut other_secret = good.clone();
    if let Command::TokenCreate { secret_sha256, .. } = &mut other_secret {
        secret_sha256[0] ^= 1;
    }
    others.push(other_secret);
    for other in others {
        assert_eq!(rig.run(other), Err(Rejected::Invalid));
    }
    let admins = |state: &mut crate::state::State| {
        state.keys.insert(stranger, Permissions::ALL);
    };
    let mut registry = rig.registry.clone();
    registry.edit(admins);
    let proposal = Proposal {
        version: 1,
        id: ID,
        from: Some(rig.incarnation(1)),
        commands: vec![as_stranger(&good)],
    };
    let entry = registry.apply(registry.next_slot(), &proposal);
    let outcomes = entry.expect("next").outcomes;
    assert_eq!(outcomes, [Err(Rejected::Invalid)], "somebody else's token");
}

#[test]
fn a_token_admits_as_many_nodes_as_it_says_until_it_expires() {
    let mut rig = Rig::new(1, 1, 1);
    let refused = Err(Rejected::TokenRefused);
    assert_eq!(rig.run(admit(2, Roles::NONE)), refused, "no such token");
    rig.run(token(5_000, 2, Roles::STORAGE)).expect("created");
    assert_eq!(rig.run(admit(2, Roles::ALL)), refused, "too many roles");
    assert_eq!(rig.run(admit(2, Roles::SEQUENCER)), refused, "another role");
    assert_eq!(rig.run(admit(2, Roles::STORAGE)), identity(2));
    let view = rig.view();
    let node = &view.nodes[&NodeId(2)];
    assert_eq!(node.key, NodeKey([2; 32]));
    assert_eq!(node.url, "https://key-2.test");
    assert_eq!(node.zone.as_deref(), Some("z1"));
    assert_eq!((node.roles, node.weight), (Roles::STORAGE, 2));
    assert_eq!(
        (node.state, node.up, node.boot),
        (NodeState::Active, false, None)
    );
    assert_eq!(view.cluster.voters, [ReplicaId(1)]);
    assert_eq!(view.tokens[&TOKEN].uses_left, 1);

    // Two at once share what is left, in their order.
    let both = vec![admit(3, Roles::NONE), admit(4, Roles::STORAGE)];
    let from = Some(rig.incarnation(1));
    let outcomes = rig.entry(from, both).outcomes;
    assert_eq!(outcomes, [identity(3), refused.clone()]);
    // It stays, so that asking for it again does not begin another one.
    assert_eq!(rig.view().tokens[&TOKEN].uses_left, 0);
    let again = rig.run(token(5_000, 2, Roles::STORAGE));
    assert_eq!(again, Ok(Applied::TokenCreate));
    assert_eq!(rig.run(admit(4, Roles::STORAGE)), refused, "used up");

    rig.elapse(4_999);
    assert!(rig.view().tokens.contains_key(&TOKEN));
    rig.elapse(1);
    assert!(rig.view().tokens.is_empty());
    rig.run(token(5_000, 1, Roles::ALL)).expect("a new one");
    rig.elapse(4_999);
    assert_eq!(rig.run(admit(4, Roles::ALL)), identity(4), "just in time");
    rig.elapse(1);
    assert_eq!(rig.run(admit(5, Roles::ALL)), refused, "expired");
}

#[test]
fn a_key_that_asks_again_is_the_same_node() {
    let mut rig = Rig::new(1, 1, 1);
    rig.run(token(5_000, 2, Roles::ALL)).expect("created");
    assert_eq!(rig.run(admit(2, Roles::ALL)), identity(2));
    let mut otherwise = admit(2, Roles::STORAGE);
    if let Command::Admit { token, url, .. } = &mut otherwise {
        *token = TokenId([0; 16]);
        url.clear();
    }
    let before = rig.registry.state().cloned();
    for command in [admit(2, Roles::ALL), otherwise] {
        assert_eq!(rig.run(command), identity(2));
        assert_eq!(rig.registry.state().cloned(), before);
    }
    rig.elapse(5_000);
    assert_eq!(rig.run(admit(2, Roles::ALL)), identity(2), "expired");
    rig.boot(2);
    assert_eq!(rig.run(admit(2, Roles::ALL)), identity(2), "booted");
    // The first node has a key as well.
    assert_eq!(rig.run(admit(1, Roles::ALL)), identity(1));

    for state in [NodeState::Blocked, NodeState::Removed] {
        let mut registry = rig.registry.clone();
        registry.edit(|s| s.nodes.get_mut(&NodeId(2)).expect("node").state = state);
        let proposal = Proposal {
            version: 1,
            id: ID,
            from: Some(rig.incarnation(1)),
            commands: vec![admit(2, Roles::ALL)],
        };
        let entry = registry.apply(registry.next_slot(), &proposal);
        let outcomes = entry.expect("next").outcomes;
        assert_eq!(outcomes, [Err(Rejected::NotPermitted)], "{state:?}");
    }
}

#[test]
fn an_admission_has_bounds() {
    let mut rig = Rig::new(1, 1, 1);
    rig.run(token(5_000, 9, Roles::ALL)).expect("created");
    type Edit = fn(&mut String, &mut Option<String>, &mut u32);
    let edits: [Edit; 6] = [
        |url, _, _| url.clear(),
        |url, _, _| *url = "u".repeat(2_049),
        |_, zone, _| *zone = Some(String::new()),
        |_, zone, _| *zone = Some("z".repeat(256)),
        |_, _, weight| *weight = 0,
        |_, _, weight| *weight = 65,
    ];
    for (index, edit) in edits.into_iter().enumerate() {
        let mut command = admit(2, Roles::ALL);
        if let Command::Admit {
            url, zone, weight, ..
        } = &mut command
        {
            edit(url, zone, weight);
        }
        assert_eq!(rig.run(command), Err(Rejected::Invalid), "edit {index}");
    }
    assert_eq!(rig.view().tokens[&TOKEN].uses_left, 9);
    assert_eq!(
        rig.apply(None, admit(2, Roles::ALL)),
        Err(Rejected::NotPermitted)
    );

    type Last = fn(&mut crate::state::State);
    let last: [Last; 2] = [
        |s| s.next_node = NodeId(u64::MAX),
        |s| s.next_replica = ReplicaId(u32::MAX),
    ];
    for edit in last {
        let mut registry = rig.registry.clone();
        registry.edit(edit);
        let proposal = Proposal {
            version: 1,
            id: ID,
            from: Some(rig.incarnation(1)),
            commands: vec![admit(2, Roles::ALL)],
        };
        let before = registry.snapshot().split_off(20);
        let entry = registry.apply(registry.next_slot(), &proposal);
        let outcomes = entry.expect("next").outcomes;
        assert_eq!(outcomes, [Err(Rejected::Exhausted)]);
        assert_eq!(registry.snapshot().split_off(20), before);
    }
}

#[test]
fn an_admitted_node_takes_part_once_it_boots() {
    let mut rig = Rig::cold(bootstrap(3, 4), Vec::new());
    rig.boot(1);
    rig.run(token(60_000, 2, Roles::ALL)).expect("created");
    for (key, node) in [(2, 2), (3, 3)] {
        assert_eq!(rig.run(admit(key, Roles::ALL)), identity(node));
        assert!(rig.view().shards.iter().all(|s| s.current.is_none()));
        rig.boot(u64::from(node));
    }
    rig.elapse(60_000);
    let view = rig.view();
    let epochs = view.shards.iter().map(|shard| shard.current());
    for epoch in epochs {
        assert_eq!(epoch.expect("placed").replicas.len(), 3);
    }
}

pub(super) fn decide(engine: &mut Engine<Memory>, proposal: &Proposal) {
    let mut events = Vec::new();
    let request = submit(proposal.id.seq, proposal);
    engine.request(MonoTime::ZERO, request, &mut events);
    engine.run(MonoTime::ZERO, &mut events).expect("goes on");
    let done = |event: &_| matches!(event, RegistryEvent::Completed { outcomes, .. } if outcomes[0].is_ok());
    assert!(events.iter().any(done), "{events:?}");
}

/// A registry in which node 2 was admitted, and what node 2 reads of it.
pub(super) fn admitted() -> (Memory, Snapshot) {
    let memory = Memory::default();
    let mut engine = create(&memory, bootstrap(1, 2)).expect("created");
    let mut rig = Rig::cold(bootstrap(1, 2), Vec::new());
    let boot = rig.boot_command(1);
    for (seq, command) in (1..).zip([boot, token(60_000, 1, Roles::ALL), admit(2, Roles::ALL)]) {
        let from = (seq > 1).then(|| rig.incarnation(1));
        rig.apply(from, command.clone()).expect("applies");
        let proposal = Proposal {
            version: 1,
            id: ProposalId { seq, ..ID },
            from,
            commands: vec![command],
        };
        decide(&mut engine, &proposal);
    }
    assert_eq!(engine.registry().snapshot(), rig.registry.snapshot());
    let snapshot = engine.export();
    (memory, snapshot)
}

fn second_seat() -> Seat {
    Seat {
        replica: ReplicaId(2),
        ..seat(2)
    }
}

#[test]
fn a_join_leaves_a_whole_registry_or_none() {
    let (_, snapshot) = admitted();
    let whole = Memory::default();
    let engine = Engine::join(whole.clone(), second_seat(), snapshot.clone()).expect("joins");
    let state = engine.registry().snapshot();
    drop(engine);
    let operations = whole.disk().operations;
    let mut left = 0;
    for fail_at in 0..operations {
        let memory = Memory::default();
        memory.disk().fail_at = Some(fail_at);
        let joined = Engine::join(memory.clone(), second_seat(), snapshot.clone());
        assert!(joined.is_err(), "operation {fail_at} did not matter");
        drop(joined);
        for (what, disk) in aftermaths(&memory.disk()) {
            let memory = Memory::new(disk);
            match Engine::open(memory.clone(), second_seat()) {
                Ok(engine) => assert_eq!(engine.registry().snapshot(), state),
                Err(OpenError::Missing) => {
                    left += 1;
                    let again = Engine::join(memory.clone(), second_seat(), snapshot.clone());
                    drop(again.expect("joins again"));
                    let engine = Engine::open(memory, second_seat()).expect("opens");
                    assert_eq!(engine.registry().snapshot(), state);
                }
                Err(error) => panic!("operation {fail_at}, {what}: {error}"),
            }
        }
    }
    assert!(left > 0);
    let again = Engine::join(whole, second_seat(), snapshot);
    assert!(matches!(again, Err(OpenError::Exists)));
}

#[test]
fn only_a_node_that_never_ran_can_join() {
    let (memory, snapshot) = admitted();
    let refused = |seat: Seat, snapshot: Snapshot, what: &str| {
        let memory = Memory::default();
        let joined = Engine::join(memory.clone(), seat, snapshot).err();
        assert!(
            matches!(joined, Some(OpenError::Corrupt(_))),
            "{what}: {joined:?}"
        );
        assert!(memory.disk().names.is_empty(), "{what}");
    };
    let founded = create(&Memory::default(), bootstrap(1, 2)).expect("created");
    refused(seat(2), founded.export(), "a voter that never booted");
    let unknown = Seat {
        replica: ReplicaId(3),
        ..seat(2)
    };
    refused(unknown, snapshot.clone(), "nobody admitted it");
    let mut elsewhere = second_seat();
    elsewhere.genesis = crate::genesis(GenerationId([0x22; 16]), ReplicaId(1));
    refused(elsewhere, snapshot.clone(), "another generation");
    let mut garbled = snapshot;
    garbled.core = garbled.core.slice(1..);
    refused(second_seat(), garbled, "a damaged core state");

    let mut engine = Engine::open(memory, seat(3)).expect("opens");
    let mut rig = Rig::cold(bootstrap(1, 2), vec![plain_node()]);
    let proposal = Proposal {
        version: 1,
        id: ProposalId { seq: 9, ..ID },
        from: None,
        commands: vec![rig.boot_command(2)],
    };
    rig.boot(1);
    decide(&mut engine, &proposal);
    assert!(engine.registry().view().expect("a cluster").nodes[&NodeId(2)].up);
    refused(second_seat(), engine.export(), "it has booted");
}

/// Admits a node with `key` through `seed` and starts it there.
fn join(network: &mut Cluster, seed: NodeId, key: u8) -> NodeId {
    let request = network.send(seed, admit(key, Roles::ALL));
    let answer = network.answer(seed, request);
    let Some(RegistryEvent::Completed { slot, outcomes, .. }) = answer else {
        panic!("{answer:?}");
    };
    let Ok(Applied::Admit { node, replica }) = outcomes[0] else {
        panic!("{outcomes:?}");
    };
    let snapshot = network.read_snapshot(node, seed, slot).expect("arrives");
    assert!(snapshot.through() >= slot);
    network.join(node, replica, snapshot).expect("joins");
    assert_eq!(network.view(node).nodes[&node].boot, None);
    node
}

#[test]
fn a_cluster_grows_from_one_node_through_any_of_them() {
    for seed in 0..8 {
        let mut network = cluster(1, 0, 4, seed);
        let first = NodeId(1);
        network.set_weather(Weather {
            lost: 10,
            repeated: 10,
            ..Weather::default()
        });
        network.boot(first, 1);
        let created = network.submit(first, token(3_600_000, 3, Roles::ALL));
        assert_eq!(created, Ok(Applied::TokenCreate));
        let mut through = first;
        for key in 2..5 {
            // The last ones come in through a node that has no vote.
            let node = join(&mut network, through, key);
            assert_eq!(node, NodeId(u64::from(key)));
            network.boot(node, u64::from(key));
            let command = network.tick(node);
            let refused = network.submit(node, command);
            assert_eq!(refused, Err(Rejected::NotPermitted), "it has no vote");
            through = node;
        }
        let command = network.tick(first);
        network.submit(first, command).expect("applies");
        for node in 1..5 {
            network.catch_up(NodeId(node));
        }
        network.level();
        assert!(network.view(through).nodes.values().all(|node| node.up));
        network.crash(through);
        network.restart(through).expect("opens");
        network.catch_up(through);
        network.boot(through, 9);
    }
}

#[test]
fn a_read_that_nobody_answers_ends() {
    let mut network = cluster(1, 0, 1, 1);
    network.boot(NodeId(1), 1);
    network
        .submit(NodeId(1), token(60_000, 1, Roles::ALL))
        .expect("created");
    network
        .submit(NodeId(1), admit(2, Roles::ALL))
        .expect("admitted");
    let (node, seed) = (NodeId(2), NodeId(1));
    network.cut(seed, node);
    let before = network.now();
    let read = network.read_snapshot(node, seed, Slot(3));
    assert_eq!(read.err(), Some(PullError::Silent));
    assert!(network.now() < before + LONG);
    network.heal();
    let read = network.read_snapshot(node, seed, Slot(4));
    assert_eq!(read.err(), Some(PullError::Gone), "a slot of the future");
    let snapshot = network.read_snapshot(node, seed, Slot(3)).expect("arrives");
    network.join(node, ReplicaId(2), snapshot).expect("joins");
    network.boot(node, 2);
}
