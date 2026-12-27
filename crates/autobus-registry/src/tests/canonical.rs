//! Canonical bytes, digests, order independence and view sharing.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use autobus_core::codec::{Decode, DecodeError};
use autobus_core::id::{Epoch, Paths, Permissions, ShardId, TokenId};
use autobus_core::position::{Cursor, LogPoint};
use autobus_core::registry::{
    Applied, Changed, Command, Concern, ExpectedState, KeyAuthor, MAX_PAYLOAD, MAX_TOKEN_LIFE_MS,
    NodeChange, Phase, Rebind, SettingsChange, StopEvidence,
};

use sha2::{Digest, Sha256};

use super::keys::set_key;
use super::lacks::Said;
use super::leaving::{cancel, demote};
use super::nodes::update;
use super::rebalance::rebalance;
use super::shut_out::{block, remove, unblock};
use super::*;
use crate::record::Record;
use crate::reports::Report;
use crate::state::GivenUp;
use crate::{Settled, SnapshotError};

pub(super) fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A small generator, so that a failure replays from its seed.
#[derive(Clone)]
pub(super) struct Random(u64);

impl Random {
    pub fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    pub fn below(&mut self, bound: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 >> 11) % bound
    }

    pub fn shuffle<T>(&mut self, items: &mut [T]) {
        for i in (1..items.len()).rev() {
            items.swap(i, self.below(i as u64 + 1) as usize);
        }
    }
}

/// Runs a trace that applies every command at least once and rejects some.
/// `arrange` sees the registry before each command, and may reorder the lists
/// of the command before it is encoded.
pub(super) fn trace(mut arrange: impl FnMut(&Rig, &mut Command)) -> (Rig, Vec<Outcome>) {
    let mut rig = Rig::new(3, 2, 4);
    let mut outcomes = Vec::new();
    let mut run = |rig: &mut Rig, node: u64, mut command: Command| {
        arrange(rig, &mut command);
        let outcome = rig.by(node, command);
        outcomes.push(outcome.clone());
        outcome
    };
    let base_seq = rig.view().tick_seq;
    run(
        &mut rig,
        1,
        Command::Tick {
            base_seq,
            delta_ms: 700,
        },
    )
    .expect("tick");

    // The first epoch of shard 0 loses its tail.
    let first = rig.current();
    let epoch = rig.epoch(first);
    let members: Vec<u64> = epoch.replicas.iter().map(|r| r.node.0).collect();
    let [a, b, c] = members[..] else {
        panic!("three replicas");
    };
    let durable = members.iter().map(|n| rig.durable(first, *n, 2)).collect();
    let reseat = Command::Reseat {
        key: first,
        sequencer: epoch.sequencer,
        timed_out: vec![epoch.replicas[1].node, epoch.replicas[2].node],
        committed: offset(6),
        durable,
        unreleased_bytes: 900,
    };
    run(&mut rig, epoch.sequencer.node.0, reseat).expect("reseat");
    let mut damaged = tail(false, 5, 6);
    damaged.newest_ms = 1_800_000_000_123;
    damaged.beyond = vec![range(9, 9), range(7, 7)];
    damaged.unavailable = vec![range(8, 8), range(6, 6)];
    let answers = rig.answers(first, &[(a, damaged.clone()), (b, tail(false, 4, 5))]);
    run(
        &mut rig,
        2,
        Command::Fenced {
            key: first,
            answers,
        },
    )
    .expect("fenced");
    let commits = vec![rig.commit(first, 6), rig.commit(first, 3)];
    let durable = vec![rig.durable(first, b, 4), rig.durable(first, c, 3)];
    run(
        &mut rig,
        2,
        Command::AdvanceProven {
            key: first,
            commits: commits.clone(),
            durable: durable.clone(),
        },
    )
    .expect("advanced");
    // Two members at once are missing, reported in member order.
    let command = rig.seal_clean(first, &[(c, tail(true, 9, 0))]);
    run(&mut rig, 2, command).expect_err("two are missing");
    let command = Command::Decided {
        key: first,
        answers: rig.answers(
            first,
            &[(c, tail(false, 5, 0)), (a, damaged), (b, tail(false, 4, 5))],
        ),
        commits,
        durable,
    };
    run(&mut rig, 2, command).expect("decided");
    // Two members never had the seventh record, and nobody has the sixth
    // and the eighth.
    let (low, high) = (range(4, 5), range(7, 7));
    let last = range(9, 9);
    let receipts: [(u64, &[OffsetRange]); 4] = [
        (a, &[low, last, high]),
        (b, &[high, last]),
        (c, &[last, high, low]),
        (b, &[low]),
    ];
    let command = rig.recovered(first, &receipts[..2]);
    run(&mut rig, 2, command).expect_err("two copies are missing");
    let command = rig.stop(first, 6);
    run(&mut rig, 2, command).expect("stopped");
    // The fourth node made a copy for one of them, and two are told of.
    let copies: [(u64, &[OffsetRange]); 3] = [(4, &[last, low]), (c, &[high, low]), (4, &[high])];
    let command = rig.repaired(first, &copies);
    run(&mut rig, 2, command).expect("on record");
    let command = rig.recovered(first, &receipts);
    run(&mut rig, 2, command).expect("recovered");
    let force = |rig: &Rig, range, gone: Vec<Incarnation>| Command::ForceEnd {
        request_id: [5; 16],
        by: ADMIN,
        key: first,
        expect: ExpectedState {
            phase: Phase::Recovered,
            version: rig.epoch(first).decision.map(|d| d.version),
        },
        range: Some(range),
        reviewed: None,
        gone,
        answers: Vec::new(),
        accept_loss: true,
        reason: "two disks destroyed".to_owned(),
    };
    let gone = vec![rig.incarnation(a)];
    let command = force(&rig, range(2, 3), gone);
    run(&mut rig, 3, command).expect_err("two holders are not declared");
    let gone = members.iter().map(|n| rig.incarnation(*n)).collect();
    let command = force(&rig, range(2, 3), gone);
    run(&mut rig, 3, command).expect("forced");

    // Its successor ends clean after a graceful stop of its sequencer.
    let second = rig.current();
    let epoch = rig.epoch(second);
    let node = epoch.sequencer.node.0;
    let incarnation = rig.incarnation(node);
    run(&mut rig, node, Command::Down { incarnation }).expect("down");
    let attested_by = rig.boot(node);
    let command = Command::StopSequencer {
        key: second,
        sequencer: epoch.sequencer,
        evidence: StopEvidence::ProcessExited { attested_by },
    };
    run(&mut rig, node, command).expect("attested");
    let tails: Vec<_> = epoch
        .replicas
        .iter()
        .zip(3..)
        .map(|(r, last)| (r.node.0, tail(true, last, 3)))
        .collect();
    let command = rig.seal_clean(second, &tails);
    run(&mut rig, 1, command).expect("sealed");

    // Two more nodes may come and one does.
    let token = TokenId([7; 16]);
    let command = Command::TokenCreate {
        by: ADMIN,
        token,
        secret_sha256: [8; 32],
        expires_ms: 600_000_000,
        uses: 2,
        roles: Roles::ALL,
    };
    run(&mut rig, 1, command).expect("token");
    let command = Command::Admit {
        token,
        secret_sha256: [8; 32],
        expires_ms: 600_000_000,
        key: NodeKey([9; 32]),
        url: "https://node-5.test".to_owned(),
        zone: Some("z".to_owned()),
        roles: Roles::STORAGE,
        weight: 3,
    };
    run(&mut rig, 2, command).expect("admitted");
    rig.boot(5);
    let command = Command::Promote {
        by: ADMIN,
        expect: rig.view().cluster.elected,
        nodes: vec![NodeId(5)],
    };
    run(&mut rig, 3, command).expect("recorded");
    let (target, failed) = (rig.incarnation(5), Paths::PROBE);
    for node in [2, 3] {
        let command = Command::Suspect {
            target,
            seq: 1,
            failed,
        };
        run(&mut rig, node, command).expect("reported");
    }
    let command = Command::Unsuspect { target, seq: 2 };
    run(&mut rig, 2, command).expect("taken back");
    let base_seq = rig.view().tick_seq;
    run(
        &mut rig,
        1,
        Command::Tick {
            base_seq,
            delta_ms: 90_000,
        },
    )
    .expect("tick");

    // An epoch of shard 1 is given up, and its nodes come back.
    let lost = rig.view().shards[1].current.expect("assigned");
    rig.reseat_shard(lost.shard, &[], 0).expect("reseat");
    let epoch = rig.epoch(lost);
    let command = Command::AbandonEpoch {
        request_id: [6; 16],
        by: ADMIN,
        key: lost,
        sequencer: epoch.sequencer,
        members: epoch.replicas.clone(),
        waive_order: true,
        accept_loss: true,
        reason: "the rack burned".to_owned(),
    };
    run(&mut rig, 1, command).expect("abandoned");
    for member in epoch.replicas {
        rig.boot(member.node.0);
    }

    // The sequencer of the last epoch of shard 1 tells of two commits in it,
    // of which the further one counts, and the later timestamp.
    let last = rig.view().shards[1].current.expect("assigned");
    let sequencer = rig.epoch(last).sequencer;
    let commits = [(3, 1_900_000_000_002), (8, 1_900_000_000_001)];
    let commits = commits.map(|(committed, newest_ms)| Release {
        commit: rig.commit(last, committed),
        newest_ms,
    });
    let commits = commits.to_vec();
    run(&mut rig, sequencer.node.0, Command::Released { commits }).expect("told");

    // Two nodes tell what they lack of the first epochs, and one of them has
    // told everything then.
    let words: [(u64, [Said<'_>; 2], bool); 2] = [
        (
            c,
            [(first, &[range(4, 4), range(9, 9)]), (second, &[])],
            true,
        ),
        (
            4,
            [(second, &[range(1, 2)]), (first, &[range(5, 5)])],
            false,
        ),
    ];
    for (node, said, is_whole) in words {
        let command = rig.compared(node, &said, is_whole);
        run(&mut rig, node, command).expect("told");
    }

    // The change of the voters is called off, and one of them is to leave.
    let change = rig.view().cluster.change.clone().expect("recorded");
    let command = cancel(change.requested);
    run(&mut rig, 1, command).expect("called off");
    let elected = rig.decide(&[1, 2, 3, 4]);

    // One node is blocked in spite of what speaks against it, and let in
    // again. Another one comes and is removed before it ever ran.
    let changed = |rig: &Rig, node| rig.view().nodes[&NodeId(node)].changed;
    let command = block(4, changed(&rig, 4), false);
    run(&mut rig, 1, command).expect_err("it has a part in much");
    let command = block(4, changed(&rig, 4), true);
    run(&mut rig, 1, command).expect("blocked");
    let command = remove(4, changed(&rig, 4), true);
    run(&mut rig, 1, command).expect_err("it votes");
    let command = unblock(4, changed(&rig, 4));
    run(&mut rig, 1, command).expect("let in");
    let command = Command::Admit {
        token,
        secret_sha256: [8; 32],
        expires_ms: 600_000_000,
        key: NodeKey([10; 32]),
        url: "https://node-6.test".to_owned(),
        zone: None,
        roles: Roles::STORAGE,
        weight: 1,
    };
    run(&mut rig, 2, command).expect("admitted");
    let command = remove(6, changed(&rig, 6), true);
    run(&mut rig, 1, command).expect_err("it is active");
    let command = block(6, changed(&rig, 6), false);
    run(&mut rig, 1, command).expect("blocked");
    let command = remove(6, changed(&rig, 6), false);
    run(&mut rig, 1, command).expect("removed");

    run(&mut rig, 1, demote(elected.0, 2)).expect("recorded");

    // Two nodes are full and one drains, for a while and in spite of what
    // speaks against it.
    for node in [3, 5] {
        let command = Command::Capacity {
            incarnation: rig.incarnation(node),
            full: true,
        };
        run(&mut rig, node, command).expect("noted");
    }
    let node = NodeId(4);
    let drain = |rig: &Rig, force| Command::Drain {
        by: ADMIN,
        node,
        expect: rig.view().nodes[&node].changed,
        force,
    };
    let command = drain(&rig, false);
    run(&mut rig, 1, command).expect_err("two are left");
    let command = drain(&rig, true);
    run(&mut rig, 1, command).expect("drains");
    let expect = rig.view().nodes[&node].changed;
    let command = Command::Undrain {
        by: ADMIN,
        node,
        expect,
    };
    run(&mut rig, 1, command).expect("is active again");
    let change = SettingsChange {
        max_planned_moves: Some(5),
        seal_clean_wait_ms: Some(400),
        ..SettingsChange::default()
    };
    let command = Command::SetConfig {
        by: ADMIN,
        expect: rig.view().cluster.configured,
        change: Box::new(change),
        force: false,
    };
    run(&mut rig, 1, command).expect("configured");

    // One node gets another zone and weight. A second admin comes, makes a
    // token and is an admin no more, and the first token is revoked.
    let change = NodeChange {
        zone: Some(Some("y".to_owned())),
        weight: Some(2),
        ..NodeChange::default()
    };
    let command = update(4, changed(&rig, 4), change, false);
    run(&mut rig, 1, command).expect("changed");
    let second = ClientKey([0xae; 32]);
    let name = Some("second".to_owned());
    let command = set_key(ADMIN, second, Slot(0), Permissions::ALL, name);
    run(&mut rig, 1, command).expect("set");
    let command = Command::TokenCreate {
        by: second,
        token: TokenId([8; 16]),
        secret_sha256: [9; 32],
        expires_ms: 700_000_000,
        uses: 4,
        roles: Roles::ALL,
    };
    run(&mut rig, 1, command).expect("token");
    let expect = rig.view().keys[&second].changed;
    let command = set_key(ADMIN, second, expect, Permissions::READ, None);
    run(&mut rig, 1, command).expect("set");
    let command = set_key(ADMIN, ADMIN, Slot(0), Permissions::READ, None);
    run(&mut rig, 1, command).expect_err("nobody else is an admin");
    let command = Command::RevokeToken { by: ADMIN, token };
    run(&mut rig, 1, command).expect("revoked");
    run(&mut rig, 1, rebalance(Slot(0))).expect("begun");

    // A key comes from the disk of a voter, once, and none from that of a
    // node that does not vote. The second admin comes back that way.
    let mut grant = |rig: &mut Rig, node, key| {
        let command = Command::NodeGrant {
            from: rig.incarnation(node),
            grant: [1; 16],
            key,
            seen: rig.applied(),
        };
        run(rig, node, command)
    };
    let third = ClientKey([0xaf; 32]);
    grant(&mut rig, 1, third).expect("brought in");
    grant(&mut rig, 1, third).expect_err("it is used up");
    grant(&mut rig, 5, third).expect_err("it does not vote");
    grant(&mut rig, 3, second).expect("brought in");

    // Two nodes come back without their registry.
    let rebind = |rig: &Rig, node: u64, expect, operation| Command::Rebind {
        generation: GENERATION,
        node: NodeId(node),
        expect: ReplicaId(expect),
        operation: [operation; 16],
        last_boot: Some(rig.incarnation(node)),
    };
    let command = rebind(&rig, 5, 5, 1);
    run(&mut rig, 1, command.clone()).expect_err("it runs");
    let incarnation = rig.incarnation(5);
    run(&mut rig, 5, Command::Down { incarnation }).expect("down");
    run(&mut rig, 1, command.clone()).expect("rebound");
    run(&mut rig, 3, command).expect("rebound before");
    let command = rebind(&rig, 5, 5, 2);
    run(&mut rig, 1, command).expect_err("it has another one");
    let command = rebind(&rig, 5, 7, 2);
    run(&mut rig, 1, command).expect("rebound");
    let command = rebind(&rig, 3, 3, 1);
    run(&mut rig, 1, command).expect_err("it votes");
    let (by, generation) = (ADMIN, GENERATION);
    run(&mut rig, 1, Command::AdmitClients { by, generation }).expect("they are in");
    (rig, outcomes)
}

#[test]
fn the_order_of_evidence_lists_changes_nothing() {
    let (rig, outcomes) = trace(|_, _| {});
    for seed in 0..64 {
        let mut random = Random::new(seed);
        let (other, shuffled) = trace(|_, command| match command {
            Command::Reseat {
                timed_out, durable, ..
            } => {
                random.shuffle(timed_out);
                random.shuffle(durable);
            }
            Command::Fenced { answers, .. } => shuffle_answers(&mut random, answers),
            Command::SealClean {
                answers, commits, ..
            } => {
                shuffle_answers(&mut random, answers);
                random.shuffle(commits);
            }
            Command::Decided {
                answers,
                commits,
                durable,
                ..
            } => {
                shuffle_answers(&mut random, answers);
                random.shuffle(commits);
                random.shuffle(durable);
            }
            Command::AdvanceProven {
                commits, durable, ..
            } => {
                random.shuffle(commits);
                random.shuffle(durable);
            }
            Command::Recovered { receipts, .. } | Command::Repaired { receipts, .. } => {
                random.shuffle(receipts);
                for receipt in receipts {
                    random.shuffle(&mut receipt.ranges);
                }
            }
            Command::ForceEnd { gone, answers, .. } => {
                random.shuffle(gone);
                shuffle_answers(&mut random, answers);
            }
            Command::AbandonEpoch { members, .. } => random.shuffle(members),
            Command::Released { commits } => random.shuffle(commits),
            Command::Compared { epochs, .. } => random.shuffle(epochs),
            _ => {}
        });
        assert_eq!(shuffled, outcomes, "seed {seed}");
        assert_eq!(effects(&other.registry), effects(&rig.registry));
    }
}

fn shuffle_answers(random: &mut Random, answers: &mut [SealAnswer]) {
    random.shuffle(answers);
    for tail in answers.iter_mut().filter_map(|a| a.tail.as_mut()) {
        random.shuffle(&mut tail.beyond);
        random.shuffle(&mut tail.unavailable);
    }
}

#[test]
fn a_forced_end_is_the_same_request_in_any_order() {
    // The state keeps a digest of the request to recognize its retry.
    let mut rig = Rig::new(3, 1, 4);
    let key = rig.current();
    let members: Vec<u64> = rig.epoch(key).replicas.iter().map(|r| r.node.0).collect();
    rig.reseat(&[], 0).expect("reseat");
    let answers = rig.answers(key, &[(members[0], tail(false, 2, 0))]);
    rig.run(Command::Fenced { key, answers }).expect("fenced");

    let mut damaged = tail(false, 2, 0);
    damaged.beyond = vec![range(4, 4), range(6, 6), range(8, 9)];
    damaged.unavailable = vec![range(3, 3), range(5, 5), range(7, 7)];
    let force = |rig: &Rig, gone: &[u64], answering: &[u64]| {
        let tails: Vec<_> = answering.iter().map(|n| (*n, damaged.clone())).collect();
        rig.review(Command::ForceEnd {
            request_id: [6; 16],
            by: ADMIN,
            key,
            expect: ExpectedState {
                phase: Phase::Fenced,
                version: None,
            },
            range: None,
            reviewed: None,
            gone: gone.iter().map(|n| rig.incarnation(*n)).collect(),
            answers: rig.answers(key, &tails),
            accept_loss: true,
            reason: "disks destroyed".to_owned(),
        })
    };
    let slot = rig.registry.next_slot();
    let from = Some(rig.incarnation(1));
    for command in [
        force(&rig, &members[1..], &members[..1]),
        force(&rig, &members[2..], &members[..2]),
    ] {
        let apply = |registry: &mut Registry, command: &Command| {
            let slot = registry.next_slot();
            let proposal = Proposal {
                version: 1,
                id: ProposalId { seq: slot.0, ..ID },
                from,
                commands: vec![command.clone()],
            };
            registry.apply(slot, &proposal).expect("next").outcomes
        };
        let mut first = rig.registry.clone();
        let applied = apply(&mut first, &command);
        assert!(applied[0].is_ok(), "{applied:?}");
        assert_eq!(first.applied(), Some(slot));
        for seed in 0..32 {
            let mut random = Random::new(seed);
            let mut shuffled = command.clone();
            if let Command::ForceEnd { gone, answers, .. } = &mut shuffled {
                random.shuffle(gone);
                shuffle_answers(&mut random, answers);
            }
            let mut other = rig.registry.clone();
            assert_eq!(apply(&mut other, &shuffled), applied);
            assert_eq!(effects(&other), effects(&first), "seed {seed}");
            // And it is recognized as the retry that it is.
            assert_eq!(apply(&mut first.clone(), &shuffled), applied);
        }
    }
}

#[test]
fn a_fixed_snapshot_has_fixed_bytes() {
    // A change here breaks every existing registry unless the schema
    // version changes with it. The bytes were also derived by hand from
    // the encoding rules, not only recorded from this code.
    let rig = Rig::new(1, 1, 1);
    assert_eq!(hex(&rig.registry.snapshot()), SNAPSHOT);
    assert_eq!(hex(&rig.registry.digest()), SNAPSHOT_DIGEST);
}

const SNAPSHOT: &str = "0100000001010000000000000001c1c1c1c1c1c1c1c1c1c1c1c1c1c1c1c101000000010000001111\
    11111111111111111111111111110000000000000000000000000100000000001000c0d4010000000000\
    010014730f00000000c0d4010000000000e803000000000000e8030000000000008813000000000000b8\
    0b0000000000003075000000000000c80000000000000060ea0000000000003075000000000000010000\
    00983a00000000000060ea0000000000001027000000000000f401000000000000080000000800000000\
    00000400000000c027090000000000000000000000000001000000010000000000000000000000000000\
    000000000000000000000000000000000100000001000000000000000100000000010101010101010101\
    01010101010101010101010101010101010101010101011300000068747470733a2f2f6e6f64652d312e\
    746573740003010000000000000000000000000000010101000000000000000001000000000000000100\
    00000000000005000000302e312e30010000000101000000000000000000000000000000000000000000\
    0000000000000002000000000000000200000001000000adadadadadadadadadadadadadadadadadadad\
    adadadadadadadadadadadadad0700000000000000000000000000000000000000000000000000000000\
    000000010000000101000000010000001111111111111111111111111111111100000000010000001111\
    111111111111111111111111111101000000000000000100000000000000010000001111111111111111\
    1111111111111111010000000000000001000000000000000000000000000000000000c0d40100000000\
    000100000000000000000000000000000000000000000000000000000000000000000000000000000000\
    000000000000000000000000000000000000000000000000000000000000000000000000000000000000\
    0000";
const SNAPSHOT_DIGEST: &str = "d34698373b03fb8dd6896d3be5ba2f4e3ce02aebe18220c6dbf4f0f1a6761161";

#[test]
fn a_fixed_record_has_fixed_bytes() {
    // As above, the bytes were derived by hand.
    let mut rig = Rig::new(1, 1, 1);
    rig.tick(10).expect("ticks");
    let proposal = Proposal {
        version: 1,
        id: ProposalId { seq: 2, ..ID },
        from: Some(Incarnation {
            generation: GENERATION,
            node: NodeId(1),
            boot_slot: Slot(1),
        }),
        commands: vec![Command::Tick {
            base_seq: 0,
            delta_ms: 10,
        }],
    };
    let sha256: [u8; 32] = Sha256::digest(proposal.to_bytes()).into();
    let name = "01000000".to_owned() + "0200000000000000";
    // One outcome: accepted, a tick, the time and its count.
    let outcome = "0200000000000000".to_owned()
        + "01000000"
        + "00"
        + "01"
        + "0a00000000000000"
        + "0100000000000000";
    let record = &rig.registry.state().expect("a cluster").nodes[&NodeId(1)].record;
    assert_eq!(hex(&record.to_bytes()), name + &hex(&sha256) + &outcome);
}

/// What a cluster can have in its log and in its state, as bytes, and which
/// variants of each enum there are among them.
#[derive(Default)]
struct Kept {
    commands: Vec<u8>,
    outcomes: Vec<u8>,
    states: Vec<u8>,
    /// By the name of the enum.
    variants: BTreeMap<&'static str, Variants>,
}

struct Variants {
    /// Those that can be read, by the tag that they begin with.
    known: BTreeSet<u8>,
    seen: BTreeSet<u8>,
}

impl Kept {
    /// Everything that the trace comes by, and beside that whatever else there
    /// is.
    fn all() -> Self {
        let mut kept = Self::default();
        let (rig, outcomes) = trace(|rig, command| {
            kept.state(rig);
            kept.command(command);
        });
        kept.state(&rig);
        // This one is looked at as a whole, so that nothing has to be listed
        // for an enum to be found.
        kept.variants_in(rig.registry.state().expect("a cluster"));
        for outcome in outcomes.iter().chain(&other_outcomes()) {
            kept.outcome(outcome);
        }
        for command in other_commands(&rig) {
            kept.command(&command);
        }
        kept.other_states();
        kept
    }

    fn command(&mut self, command: &Command) {
        let bytes = self.variants_in(command);
        self.commands.extend(bytes);
    }

    fn outcome(&mut self, outcome: &Outcome) {
        let bytes = match outcome {
            Ok(applied) => self.variants_in(applied),
            Err(rejected) => self.variants_in(rejected),
        };
        self.outcomes.extend(bytes);
    }

    /// Notes `rig` on the way, with what does not stay in a state for long.
    fn state(&mut self, rig: &Rig) {
        let state = rig.registry.state().expect("a cluster");
        for node in state.nodes.values() {
            self.variants_in(&node.state);
        }
        for key in state.keys.values() {
            self.variants_in(&key.by);
        }
        for epoch in state.shards.iter().flat_map(|shard| &shard.epochs) {
            self.variants_in(&epoch.phase);
        }
        self.states.extend(rig.registry.snapshot());
    }

    /// Parts of a state that take a recovery of the cluster or a trim.
    fn other_states(&mut self) {
        let stop = StopEvidence::Recovery {
            generation: GenerationId([0x22; 16]),
            was_open: true,
        };
        let bytes = self.variants_in(&stop);
        self.states.extend(bytes);
        let (generation, epoch) = (GENERATION, Epoch::new(3).expect("an epoch"));
        for cursor in [
            Cursor::GenerationStart(generation),
            Cursor::At {
                generation,
                epoch,
                offset: offset(4),
            },
            Cursor::EpochEnd { generation, epoch },
        ] {
            let bytes = self.variants_in(&cursor);
            self.states.extend(bytes);
        }
    }

    /// Notes which variants there are in `value`, and returns its bytes. Where
    /// one begins, the decoder names the enum as soon as there is a tag that it
    /// does not know.
    fn variants_in<T: Encode + Decode>(&mut self, value: &T) -> Vec<u8> {
        let mut bytes = value.to_bytes();
        for at in 0..bytes.len() {
            let was = bytes[at];
            let mut unknown = |tag: u8| {
                bytes[at] = tag;
                match T::from_slice(&bytes) {
                    Err(DecodeError::InvalidTag {
                        type_name,
                        tag: found,
                    }) if found == tag => Some(type_name),
                    _ => None,
                }
            };
            // Elsewhere one of these can lead to such a tag, and hardly both.
            if let Some(name) = unknown(u8::MAX)
                && unknown(u8::MAX - 1) == Some(name)
            {
                let variants = self.variants.entry(name).or_insert_with(|| Variants {
                    known: (0..=u8::MAX)
                        .filter(|tag| unknown(*tag).is_none())
                        .collect(),
                    seen: BTreeSet::new(),
                });
                variants.seen.insert(was);
            }
            bytes[at] = was;
        }
        bytes
    }
}

/// The commands that a [`Rig`] gives by itself, and the one that a binary with
/// a single version has no use for.
fn other_commands(rig: &Rig) -> [Command; 3] {
    [
        Command::Bootstrap(Box::new(bootstrap(3, 2))),
        rig.boot_command(1),
        Command::UpgradeFinalize {
            by: ADMIN,
            target: 2,
        },
    ]
}

/// What comes of these, and the refusals that the trace does not meet.
fn other_outcomes() -> Vec<Outcome> {
    let (node, replica) = (NodeId(2), ReplicaId(3));
    let applied = [
        Applied::Bootstrap { node, replica },
        Applied::Boot {
            incarnation: Incarnation {
                generation: GENERATION,
                node,
                boot_slot: Slot(5),
            },
        },
        Applied::UpgradeFinalize { is_new: true },
    ];
    let concerns = vec![
        Concern::NoSequencer,
        Concern::NoMajority { left: 1, need: 2 },
        Concern::Replication { now: 3 },
        Concern::ShorterRetention { now_ms: 4 },
        Concern::TakesLastCopy { shards: 5 },
        Concern::HasCopies {
            shards: 6,
            left: 7,
            for_ms: Some(8),
        },
        Concern::FewerZones { left: 9, need: 10 },
    ];
    let floor = LogPoint {
        generation: GENERATION,
        epoch: Epoch::new(3).expect("an epoch"),
        offset: offset(4),
    };
    let now = ReviewedEnd {
        end: offset(30),
        losses: vec![LossRange::bounded(range(4, 5))],
    };
    let rejected = [
        Rejected::NotBootstrapped,
        Rejected::AlreadyBootstrapped,
        Rejected::StaleTick { seq: 3 },
        Rejected::StaleBoot {
            current: Some(Slot(9)),
            nonce: Some([0x5a; 16]),
        },
        Rejected::NonceConflict,
        Rejected::VersionTooOld { need: 2 },
        Rejected::StaleIncarnation {
            current: Some(Slot(1)),
        },
        Rejected::UnknownNode,
        Rejected::UnknownEpoch,
        Rejected::WrongState {
            phase: Phase::Recovered,
            version: Some(1),
        },
        Rejected::NotMember { node },
        Rejected::Contradiction { node },
        Rejected::StopRequired,
        Rejected::RetryAfter { registry_ms: 6 },
        Rejected::NotPermitted,
        Rejected::Invalid,
        Rejected::Exhausted,
        Rejected::ReviewChanged { now },
        Rejected::TokenRefused,
        Rejected::ChangePending,
        Rejected::NotReady { node },
        Rejected::StaleReport { seq: 7 },
        Rejected::Trimmed { floor },
        Rejected::Changed { current: Slot(8) },
        Rejected::Unsafe { concerns },
        Rejected::StillAssigned { shards: 9 },
        Rejected::NodesTooOld {
            nodes: vec![(node, Some(1)), (NodeId(4), None)],
        },
        Rejected::VersionOver { now: 3 },
    ];
    let applied = applied.into_iter().map(Ok);
    applied.chain(rejected.into_iter().map(Err)).collect()
}

#[test]
fn a_change_of_what_is_kept_needs_a_new_version() {
    let kept = Kept::all();
    let missing = kept.variants.iter().filter_map(|(name, variants)| {
        let missing = &variants.known - &variants.seen;
        (!missing.is_empty()).then_some((name, missing))
    });
    assert_eq!(Vec::from_iter(missing), []);
    // A log or a state of this version is read as long as there are clusters
    // that have one. Whatever is encoded in another way comes with a version
    // of its own, and what these are made of stays.
    // A new field in the state shows here as well. If the trace never has
    // anything in it, nobody looks at what that is made of.
    let digests = [kept.commands, kept.outcomes, kept.states];
    assert_eq!(digests.map(|bytes| hex(&Sha256::digest(bytes))), KEPT);
}

const KEPT: [&str; 3] = [
    "be5b142622ba79c1c2ee5589488eb0c8e0bcd5957454900f3a842e9281ade9d5",
    "a294880d0130dc02b2fc9326e492108131b7443696f37f655ccb4df8fa500772",
    "d05a9877e24180ec844601641f3d7830a435537c846d98a7a2298b8e6c7a8988",
];

/// Copies that are told of after the recovery, by a member that was never
/// heard, by a node outside of the epoch and by a member that has all of
/// it on record. Between them the fifth record is declared lost. Returns
/// the epoch as well.
fn told_after_the_recovery(mut arrange: impl FnMut(&mut Command)) -> (Rig, Vec<Outcome>, EpochKey) {
    let mut rig = Rig::new(3, 1, 5);
    let key = rig.current();
    let members: Vec<u64> = rig.epoch(key).replicas.iter().map(|r| r.node.0).collect();
    let [a, b, c] = members[..] else {
        panic!("three replicas");
    };
    let spares: Vec<u64> = (1..=5).filter(|node| !members.contains(node)).collect();
    rig.reseat(&[], 0).expect("reseat");
    let command = rig.decided(key, &[(a, tail(true, 9, 0)), (b, tail(true, 9, 0))]);
    rig.run(command).expect("decided");
    let command = rig.stop(key, 9);
    rig.run(command).expect("stopped");
    let whole = [range(1, 9)];
    let holders = [a, b, spares[0]].map(|node| (node, &whole[..]));
    let command = rig.recovered(key, &holders);
    rig.run(command).expect("recovered");

    let mut outcomes = Vec::new();
    let mut run = |rig: &mut Rig, node: u64, mut command: Command| {
        arrange(&mut command);
        outcomes.push(rig.by(node, command));
    };
    let copies: [(u64, &[OffsetRange]); 4] = [
        (spares[1], &[range(8, 9), range(1, 2)]),
        (c, &[range(4, 6), range(9, 9), range(1, 3)]),
        (b, &whole),
        (c, &[range(6, 7)]),
    ];
    let first = rig.repaired(key, &copies);
    run(&mut rig, 2, first.clone());
    let decision = rig.epoch(key).decision.expect("decided");
    let lost = Command::ForceEnd {
        request_id: [5; 16],
        by: ADMIN,
        key,
        expect: ExpectedState {
            phase: Phase::Recovered,
            version: Some(decision.version),
        },
        range: Some(range(5, 5)),
        reviewed: None,
        gone: (1..=5).map(|node| rig.incarnation(node)).collect(),
        answers: Vec::new(),
        accept_loss: true,
        reason: "all disks destroyed".to_owned(),
    };
    run(&mut rig, 3, lost);
    rig.boot(c);
    run(&mut rig, 2, first);
    let copies: [(u64, &[OffsetRange]); 2] = [
        (c, &[range(8, 9), range(5, 8)]),
        (spares[1], &[range(3, 6)]),
    ];
    let command = rig.repaired(key, &copies);
    run(&mut rig, 2, command);
    (rig, outcomes, key)
}

#[test]
fn what_is_told_after_the_recovery_has_a_fixed_digest_in_any_order() {
    let (rig, outcomes, key) = told_after_the_recovery(|_| {});
    let accepted: Vec<bool> = outcomes.iter().map(Result::is_ok).collect();
    assert_eq!(accepted, [true, true, false, true]);
    // The last node was never told to have the seventh record.
    let epoch = rig.epoch(key);
    let members: Vec<u64> = epoch.replicas.iter().map(|r| r.node.0).collect();
    let last = (1..=5).rfind(|node| !members.contains(node));
    let expected = (1..=5).flat_map(|node| match Some(node) == last {
        true => vec![(node, 1, 4), (node, 6, 6), (node, 8, 9)],
        false => vec![(node, 1, 4), (node, 6, 9)],
    });
    let listed = epoch.locations.iter();
    let listed = listed.map(|l| (l.node.0, l.range.first().get(), l.range.last().get()));
    assert_eq!(listed.collect::<Vec<_>>(), expected.collect::<Vec<_>>());
    let snapshot = Sha256::digest(rig.registry.snapshot());
    assert_eq!(hex(&snapshot), TOLD_DIGEST);
    for seed in 0..64 {
        let mut random = Random::new(seed);
        let (other, shuffled, _) = told_after_the_recovery(|command| {
            if let Command::Repaired { receipts, .. } = command {
                random.shuffle(receipts);
                for receipt in receipts {
                    random.shuffle(&mut receipt.ranges);
                }
            }
        });
        assert_eq!(shuffled, outcomes, "seed {seed}");
        assert_eq!(effects(&other.registry), effects(&rig.registry));
    }
}

const TOLD_DIGEST: &str = "ccee2ed56f5e98e51b673e50cf8ce124f7eab8bea515b483dc826e610ea1beb0";

#[test]
fn digests_follow_every_1024_slots_and_four_are_kept() {
    let mut registry = Registry::new();
    let create = Proposal {
        version: 1,
        id: ID,
        from: None,
        commands: vec![Command::Bootstrap(Box::new(bootstrap(1, 1)))],
    };
    registry.apply(Slot(0), &create).expect("first");
    let mut expected = Vec::new();
    for slot in 1..6 * 1_024 {
        registry.apply_slot(Slot(slot), &[]).expect("next");
        if slot % 1_024 == 1_023 {
            expected.push((Slot(slot), registry.digest()));
        }
    }
    let kept: Vec<_> = registry.digests().map(|d| (d.slot, d.sha256)).collect();
    assert_eq!(expected.len(), 6);
    assert_eq!(kept, expected[2..]);
    // The slot is part of what is digested.
    assert_ne!(kept[0].1, kept[1].1);
}

#[test]
fn damaged_snapshots_are_refused() {
    let (rig, _) = trace(|_, _| {});
    let snapshot = rig.registry.snapshot();
    for len in 0..snapshot.len() {
        assert!(
            Registry::from_snapshot(&snapshot[..len]).is_err(),
            "cut at {len}"
        );
    }
    let mut longer = snapshot.clone();
    longer.push(0);
    assert!(matches!(
        Registry::from_snapshot(&longer),
        Err(SnapshotError::Malformed(_))
    ));
    // Whatever a flipped bit leaves readable is canonical again.
    for index in 0..snapshot.len() {
        let mut damaged = snapshot.clone();
        damaged[index] ^= 1;
        if let Ok(registry) = Registry::from_snapshot(&damaged) {
            assert_eq!(registry.snapshot(), damaged, "byte {index}");
        }
    }
}

fn given_up_at(ms: u64) -> Option<GivenUp> {
    Some(GivenUp {
        first_ms: ms,
        last_ms: ms,
        was_ending: false,
    })
}

fn node_of(state: &mut crate::state::State) -> &mut crate::state::Node {
    state.nodes.get_mut(&NodeId(1)).expect("node")
}

fn boot_of(state: &mut crate::state::State) -> &mut crate::state::Boot {
    node_of(state).boot.as_mut().expect("booted")
}

/// Lets the first node have proposed something that `slot` holds.
fn record_in(state: &mut crate::state::State, slot: Slot) {
    let proposal = Proposal {
        version: 1,
        id: ProposalId { seq: 20, ..ID },
        from: None,
        commands: Vec::new(),
    };
    let outcomes = Vec::new();
    let settled = Settled { slot, outcomes };
    node_of(state).record.settle(&proposal, settled);
}

/// Lets the voter `node` have reported the first node, in its boot at
/// `slot`.
fn report_in(state: &mut crate::state::State, node: u64, slot: u64) {
    let report = Report {
        boot: Slot(slot),
        seq: 1,
        failed: Paths::PROBE,
    };
    node_of(state).reports.insert(NodeId(node), report);
}

fn change_of(state: &mut crate::state::State) -> &mut crate::voters::Change {
    state.cluster.change.as_mut().expect("recorded")
}

fn token_of(state: &mut crate::state::State) -> &mut crate::state::Token {
    state.tokens.values_mut().next().expect("token")
}

fn key_of(state: &mut crate::state::State, key: ClientKey) -> &mut crate::state::Key {
    state.keys.get_mut(&key).expect("key")
}

/// How the fifth node got the ID that it has.
fn rebind_of(state: &mut crate::state::State) -> &mut Rebind {
    let node = state.nodes.get_mut(&NodeId(5)).expect("node");
    node.rebind.as_mut().expect("rebound")
}

fn granted(node: u64, grant: u8) -> Option<KeyAuthor> {
    let (node, grant) = (NodeId(node), [grant; 16]);
    Some(KeyAuthor::Node { node, grant })
}

fn rebalance_of(state: &mut crate::state::State) -> &mut crate::state::Rebalance {
    state.cluster.rebalance.as_mut().expect("begun")
}

fn left_of(state: &mut crate::state::State) -> &mut crate::state::Left {
    let left = &mut rebalance_of(state).left;
    left.get_or_insert(crate::state::Left::ALL)
}

fn abandonment_of(state: &mut crate::state::State) -> &mut crate::state::Abandonment {
    let mut epochs = state.shards[1].epochs.iter_mut().map(Arc::make_mut);
    let abandoned = epochs.find_map(|epoch| epoch.abandoned.as_mut());
    abandoned.expect("an abandoned epoch")
}

/// The epoch that was given up.
fn abandoned_in(state: &mut crate::state::State) -> &mut crate::state::EpochState {
    let mut epochs = state.shards[1].epochs.iter_mut().map(Arc::make_mut);
    let abandoned = epochs.find(|epoch| epoch.abandoned.is_some());
    abandoned.expect("an abandoned epoch")
}

fn end_of(state: &mut crate::state::State) -> &mut crate::state::DecisionState {
    abandoned_in(state).decision.as_mut().expect("decided")
}

/// The first epoch, which was repaired.
fn copied_in(state: &mut crate::state::State) -> &mut crate::state::EpochState {
    Arc::make_mut(&mut state.shards[0].epochs[0])
}

fn copies() -> crate::state::Copies {
    crate::state::Copies {
        node: NodeId(1),
        range: range(1, 1),
    }
}

#[test]
fn an_abandonment_is_restored_only_as_it_was_written() {
    type Edit = fn(&mut crate::state::State);
    let edits: [(&str, Edit); 19] = [
        ("nothing is lost", |s| end_of(s).losses.clear()),
        ("the first record is kept", |s| {
            end_of(s).losses = LossRange::unknown_tail(offset(2)).into_iter().collect();
        }),
        ("a bounded loss", |s| {
            end_of(s).losses = vec![LossRange::bounded(range(1, 5))];
        }),
        ("an end", |s| end_of(s).end = offset(1)),
        ("a later version", |s| end_of(s).version = 1),
        ("decided before", |s| {
            let at = end_of(s).decided_at;
            end_of(s).decided_at = Slot(at.0 - 1);
        }),
        ("recovered before", |s| {
            let at = end_of(s).decided_at;
            abandoned_in(s).recovered = Some(Slot(at.0 - 1));
        }),
        ("a fence", |s| {
            let (answered_by, applied) = (abandoned_in(s).sequencer, end_of(s).decided_at);
            abandoned_in(s).members[0].fence = Some(crate::state::Fence {
                answered_by,
                applied,
            });
        }),
        ("a source", |s| end_of(s).sources.push(copies())),
        ("retained bytes", |s| end_of(s).retained_bytes = Some(1)),
        ("a location", |s| abandoned_in(s).locations.push(copies())),
        ("a receipt", |s| {
            let holder = abandoned_in(s).sequencer;
            let ranges = Vec::new();
            abandoned_in(s)
                .receipts
                .push(crate::state::Receipt { holder, ranges });
        }),
        ("a forced end", |s| {
            let forced = s.shards[0].epochs[0].forced[0].clone();
            abandoned_in(s).forced.push(forced);
        }),
        ("no stop", |s| abandoned_in(s).stop = None),
        ("nobody is banned", |s| abandonment_of(s).banned.clear()),
        ("one is not banned", |s| {
            abandonment_of(s).banned.pop();
        }),
        ("one is banned twice", |s| {
            let first = abandonment_of(s).banned[0];
            abandonment_of(s).banned.insert(0, first);
        }),
        ("in another order", |s| abandonment_of(s).banned.reverse()),
        ("too long a reason", |s| {
            abandonment_of(s).reason = "x".repeat(1_025);
        }),
    ];
    let (rig, _) = trace(|_, _| {});
    let state = rig.registry.state().expect("state");
    for (what, edit) in edits {
        let mut state = state.clone();
        edit(&mut state);
        let refused = restore(rig.applied(), state);
        assert!(
            matches!(refused, Err(SnapshotError::Inconsistent(_))),
            "{what}"
        );
    }
    restore(rig.applied(), state.clone()).expect("as it was written");
    let mut state = state.clone();
    abandonment_of(&mut state).reason.clear();
    restore(rig.applied(), state).expect("nobody has to give a reason");
}

fn restore(applied: Slot, state: crate::state::State) -> Result<Registry, SnapshotError> {
    let mut snapshot = 1_u32.to_bytes();
    Some(applied).encode(&mut snapshot);
    Some(state).encode(&mut snapshot);
    Registry::from_snapshot(&snapshot)
}

fn stranger_in(named: &mut Incarnation) {
    named.node = NodeId(1_000);
}

#[test]
fn impossible_states_are_refused() {
    type Edit = fn(&mut crate::state::State);
    let edits: [Edit; 95] = [
        |s| s.cluster.shard_count += 1,
        // Nobody can found a cluster like these.
        |s| {
            (s.cluster.shard_count, s.in_place) = (0, 0);
            (s.cluster.rebalance, s.cold_since_ms) = (None, None);
            s.shards = std::iter::empty().collect();
        },
        |s| s.cluster.max_payload = 0,
        |s| s.cluster.max_payload = MAX_PAYLOAD + 1,
        |s| s.cluster.settings.liveness_interval_ms = s.cluster.settings.node_timeout_ms,
        |s| s.cluster.generations.clear(),
        |s| s.shards.swap(0, 1),
        |s| s.shards[0].epochs.reverse(),
        |s| s.shards[0].high_water = None,
        // Somebody whom nobody admitted.
        |s| stranger_in(&mut Arc::make_mut(&mut s.shards[0].epochs[0]).sequencer),
        |s| {
            let members = &mut Arc::make_mut(&mut s.shards[0].epochs[0]).members;
            stranger_in(&mut members.last_mut().expect("one").replica);
        },
        |s| Arc::make_mut(&mut s.shards[0].epochs[0]).stop = None,
        |s| Arc::make_mut(&mut s.shards[0].epochs[0]).decision = None,
        // Slots that a snapshot through an earlier one cannot know of.
        |s| boot_of(s).slot = Slot(1_000),
        |s| s.shards[0].last_decision = Some(Slot(1_000)),
        |s| Arc::make_mut(&mut s.shards[0].epochs[1]).created = Slot(1_000),
        |s| Arc::make_mut(&mut s.shards[0].epochs[1]).superseded = Some(Slot(1_000)),
        |s| Arc::make_mut(&mut s.shards[0].epochs[0]).recovered = Some(Slot(1_000)),
        |s| Arc::make_mut(&mut s.shards[0].epochs[0]).forced[0].slot = Slot(1_000),
        |s| s.cluster.configured = Slot(1_000),
        |s| {
            s.cluster.change = None;
            s.cluster.elected = Slot(1_000);
        },
        |s| node_of(s).changed = Slot(1_000),
        // The change that waits was asked of these voters.
        |s| s.cluster.elected = Slot(change_of(s).requested.0 + 1),
        |s| s.cluster.version = 0,
        |s| s.next_node = NodeId(5),
        |s| s.next_replica = ReplicaId(5),
        |s| node_of(s).key = NodeKey([2; 32]),
        |s| node_of(s).replica = ReplicaId(2),
        // The ID before is one that somebody has, its own, a later one, one
        // that another node had, and one of a node that is gone.
        |s| rebind_of(s).previous = ReplicaId(3),
        |s| rebind_of(s).previous = ReplicaId(8),
        |s| rebind_of(s).previous = ReplicaId(9),
        |s| {
            node_of(s).replica = ReplicaId(9);
            s.cluster.voters[0] = ReplicaId(9);
            change_of(s).voters[0] = ReplicaId(9);
            s.next_replica = ReplicaId(10);
            node_of(s).rebind = Some(*rebind_of(s));
        },
        |s| {
            let rebind = Some(*rebind_of(s));
            let mut nodes = s.nodes.values_mut();
            let removed = nodes.find(|node| node.state == NodeState::Removed);
            let removed = removed.expect("one is");
            (removed.replica, removed.rebind) = (ReplicaId(9), rebind);
            s.next_replica = ReplicaId(10);
            s.nodes.get_mut(&NodeId(5)).expect("node").rebind = None;
        },
        |s| token_of(s).uses_left = 3,
        // Nobody has or gets no role at all.
        |s| token_of(s).roles = Roles::NONE,
        |s| node_of(s).roles = Roles::NONE,
        |s| token_of(s).expires_ms = s.clock.time_ms,
        |s| token_of(s).expires_ms = s.clock.time_ms + MAX_TOKEN_LIFE_MS + 1,
        |s| s.cluster.voters.clear(),
        |s| s.cluster.voters.reverse(),
        |s| s.cluster.voters.push(ReplicaId(1)),
        |s| s.cluster.voters.push(ReplicaId(9)),
        |s| change_of(s).voters.push(ReplicaId(9)),
        |s| change_of(s).requested = Slot(1_000),
        // It has begun by now, so nothing is left to wait for.
        |s| change_of(s).effective = Some(Slot(1)),
        |s| change_of(s).voters.clear(),
        |s| record_in(s, Slot(1_000)),
        |s| record_in(s, Slot(0)),
        |s| node_of(s).boot = None,
        |s| node_of(s).up = false,
        |s| node_of(s).stopped = true,
        |s| report_in(s, 1, 0),
        |s| report_in(s, 2, 1_000),
        |s| report_in(s, 9, 0),
        // It has booted and does not vote.
        |s| report_in(s, 5, 0),
        |s| change_of(s).cancelled = change_of(s).voters.pop().is_some(),
        |s| {
            node_of(s).boot = None;
            node_of(s).record = Record::default();
            (node_of(s).up, node_of(s).stopped) = (false, true);
        },
        |s| {
            let mut never = s.incarnation(NodeId(1)).expect("booted");
            never.boot_slot = Slot(1_000);
            node_of(s).banned.insert(never);
        },
        |s| {
            let other = s.incarnation(NodeId(2)).expect("booted");
            node_of(s).banned.insert(other);
        },
        // The next generation can use the slot of a banned boot again.
        |s| {
            let mut earlier = s.incarnation(NodeId(1)).expect("booted");
            earlier.generation = GenerationId([9; 16]);
            node_of(s).banned.insert(earlier);
            node_of(s).up = false;
        },
        |s| {
            let epoch = s.shards[0].open().expect("open");
            let sequencer = epoch.sequencer;
            let node = s.nodes.get_mut(&sequencer.node).expect("node");
            node.banned.insert(sequencer);
            node.up = false;
        },
        |s| s.nodes.values_mut().for_each(|node| node.banned.clear()),
        |s| abandonment_of(s).slot = Slot(1),
        |s| {
            let epoch = s.shards[0].open().expect("open").clone();
            let member = epoch.members[0].replica;
            let last = Arc::make_mut(s.shards[0].epochs.last_mut().expect("open"));
            last.members[0].fence = Some(crate::state::Fence {
                answered_by: member,
                applied: epoch.created,
            });
        },
        // Copies in another order, of a lost record, past the end, and of
        // an epoch that has none.
        |s| copied_in(s).locations.reverse(),
        |s| {
            let range = range(2, 2);
            copied_in(s).locations = vec![crate::state::Copies { range, ..copies() }];
        },
        |s| {
            let range = range(10, 10);
            copied_in(s).locations = vec![crate::state::Copies { range, ..copies() }];
        },
        |s| {
            let last = Arc::make_mut(s.shards[0].epochs.last_mut().expect("open"));
            last.locations.push(copies());
        },
        |s| copied_in(s).receipts.reverse(),
        |s| {
            let told = copied_in(s).receipts[0].clone();
            let last = Arc::make_mut(s.shards[0].epochs.last_mut().expect("open"));
            last.receipts.push(told);
        },
        |s| node_of(s).weight = 65,
        |s| node_of(s).url.clear(),
        |s| node_of(s).zone = Some(String::new()),
        // No admin, one that nobody let in, and two that came by themselves.
        |s| {
            let keys = s.keys.values_mut();
            keys.for_each(|key| key.permissions = Permissions::READ);
        },
        |s| key_of(s, ADMIN).changed = Slot(1_000),
        |s| key_of(s, ADMIN).by = Some(KeyAuthor::Admin(ClientKey([1; 32]))),
        |s| key_of(s, ADMIN).name = Some("x".repeat(65)),
        |s| s.keys.values_mut().for_each(|key| key.by = None),
        // A grant of no node, one that is not used up, all of them, and one
        // for two keys.
        |s| key_of(s, ADMIN).by = granted(9, 1),
        |s| key_of(s, ADMIN).by = granted(1, 2),
        |s| node_of(s).used_grants.clear(),
        |s| key_of(s, ADMIN).by = granted(1, 1),
        // A token of somebody who is an admin no more.
        |s| {
            let token = s.tokens.values_mut().find(|token| token.by != ADMIN);
            let token = token.expect("of the second admin");
            token.uses_left = 1;
            let by = token.by;
            key_of(s, by).permissions = Permissions::READ;
        },
        |s| rebalance_of(s).started = Slot(1_000),
        |s| rebalance_of(s).expected = rebalance_of(s).started,
        |s| left_of(s).next = ShardId(s.cluster.shard_count),
        |s| left_of(s).passed = Some(left_of(s).next),
        // It comes back once.
        |s| {
            let left = left_of(s);
            (left.next, left.passed, left.again_ms) = (ShardId(1), Some(ShardId(0)), Some(0));
        },
        |s| s.trickled_ms = s.clock.time_ms + 1,
        // A reseat gave up on a node later than now, or an hour ago, or on
        // one that is gone. Or the last came before the first, or a node that
        // is up was ending.
        |s| node_of(s).given_up = given_up_at(s.clock.time_ms + 1),
        |s| {
            s.clock.time_ms += 3_600_000;
            for node in s.nodes.values_mut() {
                node.given_up = None;
            }
            node_of(s).given_up = given_up_at(s.clock.time_ms - 3_600_000);
        },
        |s| {
            s.clock.time_ms += 1;
            let mut given_up = given_up_at(s.clock.time_ms).expect("one");
            given_up.last_ms -= 1;
            node_of(s).given_up = Some(given_up);
        },
        |s| {
            let mut given_up = given_up_at(s.clock.time_ms).expect("one");
            given_up.was_ending = true;
            let up = s.nodes.values_mut().find(|node| node.up);
            up.expect("one is").given_up = Some(given_up);
        },
        |s| {
            let now = s.clock.time_ms;
            let mut nodes = s.nodes.values_mut();
            let removed = nodes.find(|node| node.state == NodeState::Removed);
            removed.expect("one is").given_up = given_up_at(now);
        },
        |s| s.in_place = s.cluster.shard_count + 1,
    ];
    let (rig, _) = trace(|_, _| {});
    for (index, edit) in edits.into_iter().enumerate() {
        let mut state = rig.registry.state().expect("state").clone();
        edit(&mut state);
        let refused = restore(rig.applied(), state);
        assert!(
            matches!(refused, Err(SnapshotError::Inconsistent(_))),
            "edit {index}"
        );
    }
}

#[test]
fn unchanged_parts_of_the_view_are_shared() {
    let mut rig = Rig::new(3, 4, 4);
    let before = rig.view();
    let from = before.shards[2].current().expect("assigned").sequencer;
    let old = before.shards[2].epochs[0].clone();
    rig.reseat_shard(ShardId(2), &[], 0).expect("reseat");
    let after = rig.view();
    for (index, (old, new)) in before.shards.iter().zip(&after.shards).enumerate() {
        assert_eq!(Arc::ptr_eq(old, new), index != 2);
    }
    assert!(Arc::ptr_eq(&before.cluster, &after.cluster));
    assert!(Arc::ptr_eq(&before.nodes, &after.nodes));
    assert!(Arc::ptr_eq(&before.keys, &after.keys));
    // A view taken earlier is not disturbed.
    assert_eq!(old.phase, Phase::Open);

    // Within a changed shard, the epoch nothing happened to is shared.
    rig.tick(30_000).expect("tick");
    let before = rig.view();
    rig.reseat_shard(ShardId(2), &[], 0).expect("reseat");
    let after = rig.view();
    let epochs = |view: &RegistryView| view.shards[2].epochs.clone();
    assert!(Arc::ptr_eq(&epochs(&before)[0], &epochs(&after)[0]));
    assert!(!Arc::ptr_eq(&epochs(&before)[1], &epochs(&after)[1]));

    let entry = rig.entry(Some(from), vec![Command::Down { incarnation: from }]);
    let Ok(Applied::Down { superseded }) = entry.outcomes[0] else {
        panic!("down");
    };
    assert_eq!(entry.changed.nodes, [from.node]);
    assert_eq!(entry.changed.shards.len(), superseded as usize);
    assert!(entry.changed.shards.is_sorted());
    assert_eq!(
        Changed {
            nodes: Vec::new(),
            shards: Vec::new(),
            ..entry.changed
        },
        Changed::default()
    );
}

#[test]
fn a_report_is_restored_only_with_a_boot_of_its_member() {
    type Edit<'a> = &'a dyn Fn(&mut crate::state::MemberState);
    let mut rig = Rig::new(3, 1, 3);
    let key = rig.current();
    let member = rig.epoch(key).replicas[1];
    rig.reseat(&[], 0).expect("reseat");
    let node = member.node.0;
    // It is assigned in one boot, reports in the next and runs as a third.
    let reports = rig.boot(node);
    let answers = rig.answers(key, &[(node, tail(false, 3, 0))]);
    rig.run(Command::Fenced { key, answers }).expect("fenced");
    let runs = rig.boot(node);
    let state = rig.registry.state().expect("state");
    let with = |edit: Edit<'_>| {
        let mut state = state.clone();
        let epoch = Arc::make_mut(&mut state.shards[0].epochs[0]);
        edit(&mut epoch.members[1]);
        restore(rig.applied(), state).map(|_| ())
    };
    let known = &state.shards[0].epochs[0].members[1];
    assert_eq!(known.reported_by, Some(reports.boot_slot));
    for by in [member.boot_slot, reports.boot_slot, runs.boot_slot] {
        assert_eq!(with(&|m| m.reported_by = Some(by)), Ok(()), "{by:?}");
    }
    assert_eq!(with(&|m| (m.tail, m.reported_by) = (None, None)), Ok(()));
    let before = Slot(member.boot_slot.0 - 1);
    let after = Slot(runs.boot_slot.0 + 1);
    let edits: [(&str, Edit<'_>); 4] = [
        ("nobody reported it", &|m| m.reported_by = None),
        ("a boot and no report", &|m| m.tail = None),
        ("before it was assigned", &|m| m.reported_by = Some(before)),
        ("after it booted last", &|m| m.reported_by = Some(after)),
    ];
    for (what, edit) in edits {
        let refused = with(edit);
        let expected = SnapshotError::Inconsistent("a tail report of no boot of its member");
        assert_eq!(refused, Err(expected), "{what}");
    }
}

#[test]
fn a_clean_tail_is_restored_only_with_all_that_its_member_has_synced() {
    let mut rig = Rig::new(3, 1, 3);
    let key = rig.current();
    let node = rig.epoch(key).replicas[1].node.0;
    rig.reseat(&[], 0).expect("reseat");
    let answers = rig.answers(key, &[(node, tail(true, 5, 0))]);
    rig.run(Command::Fenced { key, answers }).expect("fenced");
    let state = rig.registry.state().expect("state");
    let with = |clean: bool, durable: u64| {
        let mut state = state.clone();
        let member = &mut Arc::make_mut(&mut state.shards[0].epochs[0]).members[1];
        member.durable = offset(durable);
        member.tail = Some(tail(clean, 5, 0));
        restore(rig.applied(), state).map(|_| ())
    };
    let expected = SnapshotError::Inconsistent("a clean tail below what its member has synced");
    assert_eq!(with(true, 6), Err(expected));
    // A later boot can have lost what an earlier one had, and says so. And
    // a fixed end cuts what is proven, but not the report.
    for (clean, durable) in [(true, 5), (true, 3), (false, 6)] {
        assert_eq!(with(clean, durable), Ok(()), "{clean} {durable}");
    }
}
