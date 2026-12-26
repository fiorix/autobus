//! Join tokens, the identities they grant and the registry of a new node.

use autobus_core::id::TokenId;
use autobus_core::registry::{MAX_TOKEN_LIFE_MS, NodeState, RegistryEvent, TokenView};
use autobus_core::time::MonoTime;
use bytes::Bytes;

use super::cluster::{Cluster, LONG, cluster};
use super::durable::{create, seat, submit};
use super::inspect::open_as_seen;
use super::*;
use crate::engine::{Engine, Seat};
use crate::state::Key;
use crate::testing::disk::{Memory, aftermaths};
use crate::testing::next_generation;
use crate::{Admitted, OpenError, PullError, Snapshot, Weather, token_hash};

const TOKEN: TokenId = TokenId([0x70; 16]);
const SECRET: [u8; 32] = [0x5e; 32];

/// The hash of `secret` for the token of these tests.
fn hash(secret: &[u8; 32]) -> [u8; 32] {
    token_hash(bootstrap(1, 1).cluster_id, TOKEN, secret)
}

pub(super) fn token(expires_ms: u64, uses: u32, roles: Roles) -> Command {
    Command::TokenCreate {
        by: ADMIN,
        token: TOKEN,
        secret_sha256: hash(&SECRET),
        expires_ms,
        uses,
        roles,
    }
}

/// Asks for a node with `key`, with a token that expires at 5,000 ms.
pub(super) fn admit(key: u8, roles: Roles) -> Command {
    admit_until(5_000, key, roles)
}

pub(super) fn admit_until(expires_ms: u64, key: u8, roles: Roles) -> Command {
    Command::Admit {
        token: TOKEN,
        secret_sha256: hash(&SECRET),
        expires_ms,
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
            expires_ms,
            uses,
            roles,
            ..
        } => Command::TokenCreate {
            by: stranger,
            token,
            secret_sha256,
            expires_ms,
            uses,
            roles,
        },
        other => panic!("{other:?}"),
    };
    let good = token(5_000, 2, Roles::STORAGE);
    for (command, reason) in [
        (as_stranger(&good), Rejected::NotPermitted),
        (token(5_000, 0, Roles::STORAGE), Rejected::Invalid),
        (token(5_000, 1, Roles::NONE), Rejected::Invalid),
        (token(0, 2, Roles::STORAGE), Rejected::TokenRefused),
        (token(700, 2, Roles::STORAGE), Rejected::TokenRefused),
        (
            token(701 + MAX_TOKEN_LIFE_MS, 2, Roles::STORAGE),
            Rejected::Invalid,
        ),
    ] {
        assert_eq!(rig.run(command), Err(reason));
    }
    assert!(rig.view().tokens.is_empty());
    let longest = token(700 + MAX_TOKEN_LIFE_MS, 2, Roles::STORAGE);
    assert_eq!(rig.clone().run(longest), Ok(Applied::TokenCreate));

    assert_eq!(rig.run(good.clone()), Ok(Applied::TokenCreate));
    let view = TokenView {
        by: ADMIN,
        secret_sha256: token_hash(rig.view().cluster.cluster_id, TOKEN, &SECRET),
        expires_ms: 5_000,
        uses_left: 2,
        roles: Roles::STORAGE,
    };
    assert_eq!(rig.view().tokens[&TOKEN], view);

    // A retry extends nothing, and gives no use back.
    rig.elapse(300);
    rig.run(admit(2, Roles::STORAGE)).expect("admitted");
    let before = rig.state_bytes();
    assert_eq!(rig.run(good.clone()), Ok(Applied::TokenCreate));
    assert_eq!(rig.state_bytes(), before);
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
        state.keys.insert(stranger, Key::first(Slot(0)));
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
    assert_eq!(rig.run(admit(2, Roles::STORAGE)), refused, "no such token");
    rig.run(token(5_000, 2, Roles::STORAGE)).expect("created");
    assert_eq!(rig.run(admit(2, Roles::ALL)), refused, "too many roles");
    assert_eq!(rig.run(admit(2, Roles::SEQUENCER)), refused, "another role");
    let slot = rig.registry.next_slot();
    assert_eq!(rig.run(admit(2, Roles::STORAGE)), identity(2));
    let view = rig.view();
    let node = &view.nodes[&NodeId(2)];
    assert_eq!((node.changed, node.full), (slot, false));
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
    let nothing = Err(Rejected::Invalid);
    assert_eq!(rig.run(admit(3, Roles::NONE)), nothing, "for no role");
    let both = vec![admit(3, Roles::STORAGE), admit(4, Roles::STORAGE)];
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
    let late = rig.run(token(5_000, 2, Roles::STORAGE));
    assert_eq!(late, refused, "a copy of the first creation");
    assert!(rig.view().tokens.is_empty());
    rig.run(token(10_000, 1, Roles::ALL)).expect("a new one");
    rig.elapse(4_999);
    assert_eq!(
        rig.run(admit_until(10_000, 4, Roles::ALL)),
        identity(4),
        "just in time"
    );
    rig.elapse(1);
    assert_eq!(
        rig.run(admit_until(10_000, 5, Roles::ALL)),
        refused,
        "expired"
    );
}

#[test]
fn an_admission_spends_only_the_token_that_was_checked() {
    for secret in [[0x5f; 32], SECRET] {
        let mut rig = Rig::new(1, 1, 1);
        rig.run(token(5_000, 1, Roles::ALL)).expect("created");
        // Its seed checked the first token. It is on its way while that
        // expires and another one takes the name.
        let late = admit(2, Roles::ALL);
        let mut other_secret = late.clone();
        if let Command::Admit { secret_sha256, .. } = &mut other_secret {
            *secret_sha256 = hash(&[0x5f; 32]);
        }
        assert_eq!(rig.run(other_secret), Err(Rejected::TokenRefused));
        rig.elapse(5_000);
        let mut other = token(9_000, 1, Roles::ALL);
        let mut checked = admit_until(9_000, 3, Roles::ALL);
        if let (
            Command::TokenCreate { secret_sha256, .. },
            Command::Admit {
                secret_sha256: presented,
                ..
            },
        ) = (&mut other, &mut checked)
        {
            *secret_sha256 = hash(&secret);
            *presented = *secret_sha256;
        }
        rig.run(other).expect("created");
        let before = rig.state_bytes();
        assert_eq!(rig.run(late.clone()), Err(Rejected::TokenRefused));
        assert_eq!(rig.state_bytes(), before);
        assert_eq!(rig.view().tokens[&TOKEN].uses_left, 1);
        assert_eq!(rig.run(checked), identity(2));
        assert_eq!(rig.run(late), Err(Rejected::TokenRefused));
        // Whoever is in already gets its answer whatever was checked.
        assert_eq!(rig.run(admit_until(1, 3, Roles::ALL)), identity(2));
    }
}

#[test]
fn only_a_node_that_runs_and_stays_admits() {
    let mut rig = Rig::new(1, 1, 2);
    rig.run(token(5_000, 3, Roles::ALL)).expect("created");
    let ask = |registry: &Registry, node: u64, key: u8| {
        let mut registry = registry.clone();
        let proposal = Proposal {
            version: 1,
            id: ProposalId { seq: 99, ..ID },
            from: Some(rig.incarnation(node)),
            commands: vec![admit(key, Roles::ALL)],
        };
        let entry = registry.apply(registry.next_slot(), &proposal);
        entry.expect("next").outcomes.remove(0)
    };
    assert_eq!(ask(&rig.registry, 2, 3), identity(3), "without a vote");
    let not_ready = Err(Rejected::NotReady { node: NodeId(2) });
    let mut leaving = rig.registry.clone();
    leaving.edit(|s| s.nodes.get_mut(&NodeId(2)).expect("node").state = NodeState::Draining);
    let mut down = rig.registry.clone();
    let proposal = Proposal {
        version: 1,
        id: ProposalId { seq: 98, ..ID },
        from: Some(rig.incarnation(2)),
        commands: vec![Command::Down {
            incarnation: rig.incarnation(2),
        }],
    };
    let entry = down.apply(down.next_slot(), &proposal).expect("next");
    assert!(entry.outcomes[0].is_ok());
    for registry in [leaving, down] {
        // Nor does it repeat an earlier answer.
        for key in [3, 1] {
            assert_eq!(ask(&registry, 2, key), not_ready);
        }
        assert_eq!(ask(&registry, 1, 3), identity(3));
    }
}

#[test]
fn a_late_creation_admits_nobody_whoever_brings_it() {
    let mut network = cluster(3, 0, 1, 5);
    let [first, second, third] = [1, 2, 3].map(NodeId);
    for node in [first, second, third] {
        network.boot(node, node.0);
    }
    let start = network.view(first).time_ms;
    let create = token(start + 3_000, 1, Roles::ALL);
    let created = network.submit(first, create.clone());
    assert_eq!(created, Ok(Applied::TokenCreate));
    network
        .submit(first, admit_until(start + 3_000, 9, Roles::ALL))
        .expect("the only one");
    while network.view(first).time_ms < start + 3_000 {
        network.pass(LONG / 10);
        let command = network.tick(first);
        network.submit(first, command).expect("applies");
    }
    // Another proposal, as a client makes when it asks another node.
    let refused = Err(Rejected::TokenRefused);
    assert_eq!(network.submit(second, create.clone()), refused);
    network.crash(third);
    network.restart(third).expect("opens");
    network.catch_up(third);
    network.boot(third, 33);
    assert_eq!(network.submit(third, create), refused);
    assert_eq!(
        network.submit(third, admit_until(start + 3_000, 8, Roles::ALL)),
        refused
    );
    network.level();
    for node in [first, second, third] {
        assert!(network.view(node).tokens.is_empty());
        assert_eq!(network.view(node).nodes.len(), 4);
    }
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
    let before = rig.state_bytes();
    for command in [admit(2, Roles::ALL), otherwise] {
        assert_eq!(rig.run(command), identity(2));
        assert_eq!(rig.state_bytes(), before);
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
        let before = effects(&registry);
        let entry = registry.apply(registry.next_slot(), &proposal);
        let outcomes = entry.expect("next").outcomes;
        assert_eq!(outcomes, [Err(Rejected::Exhausted)]);
        assert_eq!(effects(&registry), before);
    }
}

#[test]
fn an_admitted_node_takes_part_once_it_boots() {
    let mut rig = Rig::cold(bootstrap(3, 4), Vec::new());
    rig.boot(1);
    rig.run(token(60_000, 2, Roles::ALL)).expect("created");
    for (key, node) in [(2, 2), (3, 3)] {
        assert_eq!(
            rig.run(admit_until(60_000, key, Roles::ALL)),
            identity(node)
        );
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
    let (memory, mut snapshots) = admitted_all(&[2]);
    (memory, snapshots.remove(0))
}

/// The same after each of the nodes that `keys` admits.
fn admitted_all(keys: &[u8]) -> (Memory, Vec<Snapshot>) {
    let memory = Memory::default();
    let mut engine = create(&memory, bootstrap(1, 2)).expect("created");
    let mut rig = Rig::cold(bootstrap(1, 2), Vec::new());
    let mut commands = vec![rig.boot_command(1), token(60_000, 9, Roles::ALL)];
    commands.extend(keys.iter().map(|key| admit_until(60_000, *key, Roles::ALL)));
    let mut snapshots = Vec::new();
    for (seq, command) in (1..).zip(commands) {
        let from = (seq > 1).then(|| rig.incarnation(1));
        rig.apply(from, command.clone()).expect("applies");
        let proposal = Proposal {
            version: 1,
            id: ProposalId { seq, ..ID },
            from,
            commands: vec![command],
        };
        decide(&mut engine, &proposal);
        snapshots.push(engine.export());
    }
    assert_eq!(engine.registry().snapshot(), rig.registry.snapshot());
    (memory, snapshots.split_off(2))
}

/// Node 2, as [`admitted`] admits it.
pub(super) fn second() -> Admitted {
    Admitted {
        cluster: bootstrap(1, 1).cluster_id,
        key: NodeKey([2; 32]),
        node: NodeId(2),
        replica: ReplicaId(2),
        genesis: crate::genesis(GENERATION, ReplicaId(1)),
        through: Slot(3),
        last_boot: None,
    }
}

fn second_seat() -> Seat {
    Seat {
        replica: ReplicaId(2),
        ..seat(2)
    }
}

fn join_second(memory: &Memory, snapshot: &Snapshot) -> Result<Engine<Memory>, OpenError> {
    Engine::join(memory.clone(), second(), [2; 32], snapshot.clone())
}

/// All that a registry consists of.
pub(super) fn whole(engine: &Engine<Memory>) -> (Slot, Bytes, Bytes) {
    let Snapshot {
        through,
        state,
        core,
    } = engine.export();
    (through, state, core)
}

/// What a power cut can leave if `create` failed at each of its operations.
/// Each is either `expected` for the one in `seat` or no registry at all, and
/// those that are none are returned.
pub(super) fn interrupted(
    start: &Memory,
    create: impl Fn(&Memory) -> Result<Engine<Memory>, OpenError>,
    seat: impl Fn() -> Seat,
    expected: &(Slot, Bytes, Bytes),
) -> Vec<Memory> {
    let copy = || Memory::new(start.disk().after_restart());
    let undisturbed = copy();
    let before = undisturbed.disk().operations;
    drop(create(&undisturbed).expect("nothing is in its way"));
    let mut nothing = Vec::new();
    for fail_at in before..undisturbed.disk().operations {
        let memory = copy();
        memory.disk().fail_at = Some(fail_at);
        let created = create(&memory);
        assert!(created.is_err(), "operation {fail_at} did not matter");
        drop(created);
        for (what, disk) in aftermaths(&memory.disk()) {
            let memory = Memory::new(disk);
            match open_as_seen(&memory, seat()) {
                Ok(engine) => assert_eq!(whole(&engine), *expected),
                Err(OpenError::Missing) => nothing.push(memory),
                Err(error) => panic!("operation {fail_at}, {what}: {error}"),
            }
        }
    }
    nothing
}

#[test]
fn a_join_leaves_a_whole_registry_or_none() {
    // The second attempt gets a newer snapshot than the first.
    let (_, snapshots) = admitted_all(&[2, 3]);
    let [older, newer] = snapshots.as_slice() else {
        panic!("two were admitted");
    };
    let joined = |snapshot: &Snapshot| {
        let memory = Memory::default();
        drop(join_second(&memory, snapshot).expect("joins"));
        let again = join_second(&memory, snapshot);
        assert!(matches!(again, Err(OpenError::Exists)));
        let state = whole(&open_as_seen(&memory, second_seat()).expect("opens"));
        assert_eq!(
            state,
            (
                snapshot.through,
                snapshot.state.clone(),
                snapshot.core.clone()
            )
        );
        state
    };
    let (first, second) = (joined(older), joined(newer));
    let interrupted = |start: &Memory, snapshot, expected| {
        interrupted(
            start,
            |memory| join_second(memory, snapshot),
            second_seat,
            expected,
        )
    };
    let left = interrupted(&Memory::default(), older, &first);
    assert!(!left.is_empty());
    let mut left_again = 0;
    for memory in left {
        for memory in interrupted(&memory, newer, &second) {
            left_again += 1;
            drop(join_second(&memory, newer).expect("joins at last"));
            let engine = open_as_seen(&memory, second_seat()).expect("opens");
            assert_eq!(whole(&engine), second);
        }
    }
    assert!(left_again > 0);
}

/// Asserts that `admitted` cannot start from `snapshot`, for the reason
/// that holds `why`, and writes nothing.
fn unfit(admitted: Admitted, snapshot: Snapshot, why: &str) {
    let memory = Memory::default();
    let joined = Engine::join(memory.clone(), admitted, [2; 32], snapshot).err();
    assert!(
        matches!(joined, Some(OpenError::Unfit(what)) if what.contains(why)),
        "{why}: {joined:?}"
    );
    assert!(memory.disk().names.is_empty(), "{why}");
}

#[test]
fn a_node_joins_only_as_itself() {
    let (_, mut snapshots) = admitted_all(&[2, 3]);
    let snapshot = snapshots.remove(1);
    let third = Admitted {
        key: NodeKey([3; 32]),
        node: NodeId(3),
        replica: ReplicaId(3),
        ..second()
    };
    for admitted in [second(), third.clone()] {
        let joined = Engine::join(Memory::default(), admitted, [2; 32], snapshot.clone());
        joined.expect("either is in it");
    }
    type Edit = fn(&mut Admitted, &Admitted);
    let edits: [(&str, Edit); 8] = [
        ("no consensus group", |own, _| {
            own.genesis.voters.push(ReplicaId(1));
        }),
        ("another replica", |own, other| own.replica = other.replica),
        ("another key", |own, other| own.node = other.node),
        ("another key", |own, other| own.key = other.key),
        ("not hold this node", |own, _| own.node = NodeId(9)),
        ("another cluster", |own, _| own.cluster.0[0] ^= 1),
        ("older than the admission", |own, _| own.through = Slot(5)),
        ("generation", |own, _| {
            own.genesis = crate::genesis(GenerationId([0x22; 16]), ReplicaId(1));
        }),
    ];
    for (why, edit) in edits {
        let mut admitted = second();
        edit(&mut admitted, &third);
        unfit(admitted, snapshot.clone(), why);
    }
}

#[test]
fn a_node_joins_only_from_a_registry_whose_parts_agree() {
    let (_, snapshots) = admitted_all(&[2, 3]);
    let [older, newer] = snapshots.as_slice() else {
        panic!("two were admitted");
    };
    let state_of = |edit: fn(&mut crate::state::State)| {
        let mut registry = Registry::from_snapshot(&newer.state).expect("its own");
        registry.edit(edit);
        Snapshot {
            state: registry.snapshot().into(),
            ..newer.clone()
        }
    };
    join_second(&Memory::default(), &state_of(|_| {})).expect("joins");
    type Edit = fn(&mut crate::state::State);
    let edits: [(&str, Edit); 8] = [
        ("another cluster", |s| s.cluster.id.0[0] ^= 1),
        ("another generation", |s| {
            let last = s.nodes.values().map(|node| node.changed).max();
            next_generation(s, last.expect("a node"), GenerationId([0x22; 16]));
        }),
        ("another registry", |s| {
            s.cluster.voters = vec![ReplicaId(3)];
        }),
        ("the node votes", |s| {
            s.cluster.voters = vec![ReplicaId(2)];
        }),
        ("the node votes", |s| {
            s.cluster.change = Some(crate::voters::Change {
                requested: Slot(3),
                voters: [1, 2, 3].map(ReplicaId).to_vec(),
                effective: None,
                cancelled: false,
            });
        }),
        ("may not take part", |s| {
            second_in(s).state = NodeState::Blocked;
        }),
        ("may not take part", |s| {
            second_in(s).state = NodeState::Removed;
        }),
        ("may not take part", |s| {
            second_in(s).state = NodeState::Draining;
        }),
    ];
    for (why, edit) in edits {
        unfit(second(), state_of(edit), why);
    }
    // Its store has run, and nobody here knows of that.
    let ran = Admitted {
        last_boot: Some(Incarnation {
            generation: second().genesis.generation,
            node: second().node,
            boot_slot: Slot(1),
        }),
        ..second()
    };
    unfit(ran, state_of(|_| {}), "has run as another boot");
    let with = |through: Slot, state: &Bytes, core: &Bytes| Snapshot {
        through,
        state: state.clone(),
        core: core.clone(),
    };
    let (old, new) = (older.through, newer.through);
    unfit(
        second(),
        with(new, &older.state, &newer.core),
        "ends at another slot",
    );
    unfit(
        second(),
        with(old, &newer.state, &newer.core),
        "ends at another slot",
    );
    unfit(
        second(),
        with(new, &newer.state, &older.core),
        "of another slot",
    );
    unfit(
        second(),
        with(new, &newer.state, &newer.core.slice(1..)),
        "the consensus state",
    );
    unfit(
        second(),
        with(new, &newer.state.slice(..9), &newer.core),
        "does not decode",
    );
    let mut nothing = Registry::new();
    for slot in 0..=new.0 {
        nothing.apply_slot(Slot(slot), &[]).expect("next");
    }
    unfit(
        second(),
        with(new, &nothing.snapshot().into(), &newer.core),
        "the state is empty",
    );
}

fn second_in(state: &mut crate::state::State) -> &mut crate::state::Node {
    state.nodes.get_mut(&NodeId(2)).expect("node")
}

#[test]
fn only_a_node_that_never_ran_can_join() {
    let (memory, _) = admitted();
    let founded = create(&Memory::default(), bootstrap(1, 2)).expect("created");
    let first = Admitted {
        key: founded.registry().view().expect("a cluster").nodes[&NodeId(1)].key,
        node: NodeId(1),
        replica: ReplicaId(1),
        through: Slot(0),
        ..second()
    };
    unfit(first, founded.export(), "the node votes");

    let mut engine = open_as_seen(&memory, seat(3)).expect("opens");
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
    unfit(second(), engine.export(), "has run as another boot");
}

/// Admits a node with `key` through `seed` and starts it there.
fn join(network: &mut Cluster, seed: NodeId, key: u8) -> NodeId {
    let request = network.send(seed, admit_until(3_600_000, key, Roles::ALL));
    let answer = network.answer(seed, request);
    let Some(RegistryEvent::Completed { slot, outcomes, .. }) = answer else {
        panic!("{answer:?}");
    };
    let Ok(Applied::Admit { node, replica }) = outcomes[0] else {
        panic!("{outcomes:?}");
    };
    let snapshot = network.read_snapshot(node, seed, slot).expect("arrives");
    assert!(snapshot.through() >= slot);
    let admitted = Admitted {
        key: NodeKey([key; 32]),
        node,
        replica,
        through: slot,
        ..second()
    };
    network.join(admitted, snapshot).expect("joins");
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
        .submit(NodeId(1), admit_until(60_000, 2, Roles::ALL))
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
    network.join(second(), snapshot).expect("joins");
    network.boot(node, 2);
}
