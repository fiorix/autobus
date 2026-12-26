//! Cluster, clock, node and assignment commands, and every rejection.

use autobus_core::id::{ClientKey, Epoch, EpochKey, Incarnation, NodeId, Offset, ShardId, Slot};
use autobus_core::registry::{
    Applied, Bootstrap, Command, ExpectedState, HaltReason, MAX_PAYLOAD, Phase, Proposal, Rejected,
    Settings, StopEvidence,
};

use super::*;
use crate::{ApplyError, SlotEntries, SnapshotError, decode_proposal};

fn proposal(from: Option<Incarnation>, command: Command) -> Proposal {
    Proposal {
        version: 1,
        id: ID,
        from,
        commands: vec![command],
    }
}

fn single(registry: &mut Registry, command: Command) -> Outcome {
    let slot = registry.next_slot();
    let entry = registry.apply(slot, &proposal(None, command));
    entry.expect("next slot").outcomes.remove(0)
}

/// The outcomes of a slot in which every proposal has one command.
fn outcomes(entries: SlotEntries) -> Vec<Outcome> {
    let settled = entries.settled.into_iter();
    settled
        .flat_map(|settled| settled.expect("a new name").outcomes)
        .collect()
}

#[test]
fn bootstrap_creates_the_cluster_once() {
    let mut registry = Registry::new();
    assert!(registry.view().is_none());
    let tick = Command::Tick {
        base_seq: 0,
        delta_ms: 1,
    };
    assert_eq!(single(&mut registry, tick), Err(Rejected::NotBootstrapped));
    let create = Command::Bootstrap(Box::new(bootstrap(1, 4)));
    assert_eq!(
        single(&mut registry, create.clone()),
        Ok(Applied::Bootstrap {
            node: NodeId(1),
            replica: autobus_core::id::ReplicaId(1),
        })
    );
    assert_eq!(
        single(&mut registry, create),
        Err(Rejected::AlreadyBootstrapped)
    );

    let view = registry.view().expect("bootstrapped");
    assert_eq!(view.applied, Slot(2));
    assert_eq!(view.shards.len(), 4);
    assert_eq!(view.active_generation(), Some(GENERATION));
    assert_eq!(view.permissions(&ADMIN), autobus_core::id::Permissions::ALL);
    // Nothing is assigned to a node that has not booted.
    assert!(view.shards.iter().all(|shard| shard.current.is_none()));
}

/// Has nobody wait for longer than is always allowed.
pub(super) fn shortest(settings: &mut Settings) {
    settings.liveness_interval_ms = 100;
    settings.tick_interval_ms = 100;
    settings.max_tick_delta_ms = 100;
    settings.follow_interval_ms = 100;
    settings.store_timeout_ms = 100;
    settings.node_timeout_ms = 1_000;
    settings.lag_reply_budget_ms = 1_000;
    settings.recovery_takeover_timeout_ms = 1_000;
    settings.fresh_dial_interval_ms = 1_000;
    settings.reseat_cooldown_ms = 0;
    settings.placement_holddown_ms = 0;
    settings.seal_clean_wait_ms = 0;
}

#[test]
fn bootstrap_refuses_values_outside_their_bounds() {
    type Edit = fn(&mut Bootstrap);
    let edits: [Edit; 30] = [
        |b| b.cluster_version = 0,
        |b| b.cluster_version = 2,
        |b| b.shard_count = 0,
        |b| b.shard_count = 65_537,
        |b| b.max_payload = 0,
        |b| b.max_payload = MAX_PAYLOAD + 1,
        |b| b.url = String::new(),
        |b| b.url = "u".repeat(2_049),
        |b| b.zone = Some(String::new()),
        |b| b.roles = Roles::NONE,
        |b| b.weight = 0,
        |b| b.weight = 65,
        |b| b.settings.replication = 2,
        |b| b.settings.tick_interval_ms = 0,
        |b| b.settings.max_tick_delta_ms = 0,
        // What would shut everybody out, or end every epoch at once.
        |b| b.settings.liveness_interval_ms = 99,
        |b| b.settings.tick_interval_ms = 99,
        |b| b.settings.follow_interval_ms = 99,
        |b| b.settings.store_timeout_ms = 99,
        |b| b.settings.lag_reply_budget_ms = 999,
        |b| b.settings.recovery_takeover_timeout_ms = 999,
        |b| b.settings.fresh_dial_interval_ms = 999,
        |b| {
            shortest(&mut b.settings);
            b.settings.node_timeout_ms = 999;
        },
        // One day is the longest that anybody waits for anything.
        |b| b.settings.reseat_cooldown_ms = 86_400_001,
        |b| b.settings.store_timeout_ms = b.settings.node_timeout_ms,
        |b| b.settings.liveness_interval_ms = b.settings.node_timeout_ms / 3 + 1,
        |b| b.settings.dedup_window_ms = 3,
        |b| b.settings.dedup_window_ms = b.max_dedup_window_ms + 1,
        |b| b.settings.retention_ms = b.max_dedup_window_ms,
        |b| b.max_dedup_window_ms = b.settings.retention_ms,
    ];
    for (index, edit) in edits.into_iter().enumerate() {
        let mut request = bootstrap(1, 1);
        edit(&mut request);
        let mut registry = Registry::new();
        assert_eq!(
            single(&mut registry, Command::Bootstrap(Box::new(request))),
            Err(Rejected::Invalid),
            "edit {index}"
        );
        assert!(registry.view().is_none());
    }
    let mut largest = bootstrap(1, 1);
    largest.max_payload = MAX_PAYLOAD;
    let created = single(&mut Registry::new(), Command::Bootstrap(Box::new(largest)));
    assert!(created.is_ok(), "{created:?}");
}

#[test]
fn a_node_that_boots_alone_gets_every_shard() {
    let mut rig = Rig::cold(bootstrap(1, 8), Vec::new());
    let incarnation = rig.boot(1);
    let view = rig.view();
    for shard in &view.shards {
        let epoch = shard.current().expect("assigned");
        assert_eq!(epoch.sequencer, incarnation);
        assert_eq!(epoch.replicas, [incarnation]);
        assert_eq!(epoch.key.epoch, Epoch::FIRST);
        assert_eq!(epoch.phase, Phase::Open);
        assert_eq!(shard.store_gate, Some(incarnation.boot_slot));
        assert_eq!(shard.write_cap, None);
        assert_eq!(shard.id_hold, None);
    }

    // A restart is a new incarnation and never resumes an epoch.
    let next = rig.boot(1);
    assert!(next.boot_slot > incarnation.boot_slot);
    let shard = rig.shard();
    assert_eq!(shard.epochs.len(), 2);
    assert_eq!(shard.epochs[0].phase, Phase::Closing);
    assert_eq!(shard.epochs[0].superseded, Some(next.boot_slot));
    assert_eq!(shard.current().expect("assigned").sequencer, next);
    assert_eq!(shard.store_gate, None);
}

#[test]
fn boot_is_conditional_and_an_exact_replay_changes_nothing() {
    let mut rig = Rig::new(1, 2, 1);
    let command = rig.boot_command(1);
    let first = rig.apply(None, command.clone());
    rig.tick(5).expect("tick");
    let before = rig.state_bytes();
    assert_eq!(rig.apply(None, command.clone()), first);
    assert_eq!(rig.state_bytes(), before);

    let Command::Boot {
        generation,
        node,
        expected_prev,
        nonce,
        binary_version,
        max_cluster_version,
    } = command
    else {
        panic!("a boot");
    };
    let boot = |expected_prev, nonce, binary_version: &str, max_cluster_version| Command::Boot {
        generation,
        node,
        expected_prev,
        nonce,
        binary_version: binary_version.to_owned(),
        max_cluster_version,
    };
    let current = rig.view().nodes[&NodeId(1)].boot;
    // It names the process that has the node.
    let stale = Rejected::StaleBoot {
        current,
        nonce: Some(nonce),
    };
    for conflicting in [
        boot(current, nonce, &binary_version, max_cluster_version),
        boot(expected_prev, nonce, "0.2.0", max_cluster_version),
        boot(expected_prev, nonce, &binary_version, 7),
    ] {
        assert_eq!(rig.apply(None, conflicting), Err(Rejected::NonceConflict));
    }
    // A delayed request from before the current boot.
    assert_eq!(
        rig.apply(None, boot(expected_prev, [9; 16], "0.1.0", 1)),
        Err(stale.clone())
    );
    assert_eq!(
        rig.apply(None, boot(None, [9; 16], "0.1.0", 1)),
        Err(stale.clone())
    );
    assert_eq!(
        rig.apply(None, boot(current, [9; 16], "0.1.0", 0)),
        Err(Rejected::VersionTooOld { need: 1 })
    );
    assert_eq!(
        rig.apply(None, boot(current, [9; 16], "", 1)),
        Err(Rejected::Invalid)
    );
    let other_generation = Command::Boot {
        generation: GenerationId([9; 16]),
        node,
        expected_prev: current,
        nonce: [9; 16],
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    };
    assert_eq!(rig.apply(None, other_generation), Err(Rejected::Invalid));
    let stranger = Command::Boot {
        generation,
        node: NodeId(9),
        expected_prev: None,
        nonce: [9; 16],
        binary_version: "0.1.0".to_owned(),
        max_cluster_version: 1,
    };
    assert_eq!(rig.apply(None, stranger), Err(Rejected::UnknownNode));
}

/// A node tells by the nonce whether the last start was one of its own.
#[test]
fn a_refused_boot_names_the_last_one_also_after_a_snapshot() {
    let mut rig = Rig::new(3, 1, 4);
    rig.boot(4);
    let stale = rig.stale_boot(4);
    let snapshot = rig.registry.snapshot();
    let restored = Registry::from_snapshot(&snapshot).expect("decodes");
    for mut rig in [rig, Rig::of(restored)] {
        let mut late = rig.boot_command(4);
        if let Command::Boot { expected_prev, .. } = &mut late {
            *expected_prev = None;
        }
        assert_eq!(rig.apply(None, late), Err(stale.clone()));
    }
}

#[test]
fn two_boots_in_one_slot_cannot_both_succeed() {
    // Whatever the second one expects.
    for guess_the_slot in [false, true] {
        let mut rig = Rig::new(1, 1, 1);
        let slot = rig.registry.next_slot();
        let first = rig.boot_command(1);
        let mut second = first.clone();
        if let Command::Boot {
            nonce,
            expected_prev,
            ..
        } = &mut second
        {
            *nonce = [7; 16];
            if guess_the_slot {
                *expected_prev = Some(slot);
            }
        }
        // An exact replay in the same slot is still the same boot.
        let proposals = [first.clone(), second, first].map(|boot| proposal(None, boot));
        let entries = rig.registry.apply_slot(slot, &proposals).expect("next");
        let outcomes = outcomes(entries);
        assert!(outcomes[0].is_ok());
        assert_eq!(outcomes[1], Err(rig.stale_boot(1)));
        assert_eq!(outcomes[2], outcomes[0]);
    }
}

#[test]
fn a_boot_stands_alone_and_speaks_for_nobody_else() {
    let mut rig = Rig::new(1, 1, 2);
    let boots = || [rig.boot_command(1), rig.boot_command(2)];
    let denied = Err(Rejected::NotPermitted);
    let [own, other] = boots();
    let (from, tick) = (rig.incarnation(1), rig.view().tick_seq);
    let tick = Command::Tick {
        base_seq: tick,
        delta_ms: 5,
    };
    for boot in [&own, &other] {
        assert_eq!(rig.apply(Some(from), boot.clone()), denied);
        let both = vec![tick.clone(), boot.clone()];
        assert_eq!(
            rig.entry(None, both).outcomes,
            [denied.clone(), denied.clone()]
        );
    }
    assert_eq!(
        rig.entry(None, vec![own.clone(), other.clone()]).outcomes,
        [denied.clone(), denied.clone()]
    );
    // The rest of a proposal has its own sender and its own outcome.
    let entry = rig.entry(Some(from), vec![other.clone(), tick]);
    assert_eq!(entry.outcomes[0], denied);
    assert!(entry.outcomes[1].is_ok());
    assert!(rig.apply(None, other).is_ok());
}

#[test]
fn only_a_current_incarnation_may_propose() {
    let mut rig = Rig::new(1, 1, 1);
    let old = rig.incarnation(1);
    let current = rig.boot(1);
    let tick = Command::Tick {
        base_seq: 0,
        delta_ms: 1,
    };
    assert_eq!(rig.apply(None, tick.clone()), Err(Rejected::NotPermitted));
    assert_eq!(
        rig.apply(Some(old), tick.clone()),
        Err(Rejected::StaleIncarnation {
            current: Some(current.boot_slot)
        })
    );
    let stranger = Incarnation {
        node: NodeId(9),
        ..current
    };
    assert_eq!(
        rig.apply(Some(stranger), tick.clone()),
        Err(Rejected::UnknownNode)
    );
    let other_generation = Incarnation {
        generation: GenerationId([9; 16]),
        ..current
    };
    assert_eq!(
        rig.apply(Some(other_generation), tick.clone()),
        Err(Rejected::StaleIncarnation {
            current: Some(current.boot_slot)
        })
    );
    assert!(rig.apply(Some(current), tick).is_ok());
}

#[test]
fn a_blocked_node_can_neither_boot_nor_propose() {
    let mut rig = Rig::new(3, 1, 4);
    rig.set_state(4, NodeState::Blocked);
    let boot = rig.boot_command(4);
    assert_eq!(rig.apply(None, boot), Err(Rejected::NotPermitted));
    let tick = Command::Tick {
        base_seq: 0,
        delta_ms: 1,
    };
    assert_eq!(rig.by(4, tick), Err(Rejected::NotPermitted));
}

#[test]
fn each_base_advances_once_by_a_bounded_delta() {
    let mut rig = Rig::new(1, 1, 1);
    assert_eq!(
        rig.tick(1_000),
        Ok(Applied::Tick {
            time_ms: 1_000,
            seq: 1
        })
    );
    // The same base again, and one that does not exist yet.
    for base_seq in [0, 2] {
        assert_eq!(
            rig.run(Command::Tick {
                base_seq,
                delta_ms: 1_000
            }),
            Err(Rejected::StaleTick { seq: 1 })
        );
    }
    assert_eq!(rig.tick(0), Err(Rejected::Invalid));
    assert_eq!(
        rig.tick(80_000),
        Ok(Applied::Tick {
            time_ms: 61_000,
            seq: 2
        })
    );
    // An idle tick has nothing to report beyond the clock.
    let base_seq = rig.view().tick_seq;
    let from = rig.incarnation(1);
    let entry = rig.entry(
        Some(from),
        vec![Command::Tick {
            base_seq,
            delta_ms: 5,
        }],
    );
    assert_eq!(entry.changed, Default::default());

    rig.registry
        .edit(|state| state.clock.time_ms = u64::MAX - 1);
    rig.restored = rig.registry.clone();
    assert_eq!(rig.tick(5), Err(Rejected::Exhausted));
}

#[test]
fn down_supersedes_what_the_node_held() {
    let mut rig = Rig::new(3, 8, 4);
    let named = |rig: &Rig, node: u64| {
        rig.view()
            .shards
            .iter()
            .filter_map(|shard| shard.current())
            .filter(|epoch| {
                epoch.sequencer.node == NodeId(node) || epoch.replica(NodeId(node)).is_some()
            })
            .count() as u32
    };
    let held = named(&rig, 2);
    assert!(held > 0);
    let other = rig.incarnation(3);
    assert_eq!(
        rig.by(2, Command::Down { incarnation: other }),
        Err(Rejected::NotPermitted)
    );
    assert_eq!(rig.down(2), Ok(Applied::Down { superseded: held }));
    assert_eq!(named(&rig, 2), 0);
    assert!(rig.view().shards.iter().all(|s| s.current.is_some()));
    assert!(!rig.view().nodes[&NodeId(2)].up);
    assert_eq!(rig.down(2), Ok(Applied::Down { superseded: 0 }));

    // Two nodes cannot hold R = 3, so nothing is writable. With no
    // assignment left the next boot counts as a cold start, which waits
    // for node 3 or the hold-down although three nodes are up.
    rig.down(3).expect("down");
    assert!(rig.view().shards.iter().all(|s| s.current.is_none()));
    rig.boot(2);
    assert!(rig.view().shards.iter().all(|s| s.current.is_none()));
    rig.elapse(30_000);
    assert!(rig.view().shards.iter().all(|s| s.current.is_some()));
}

#[test]
fn reseat_checks_the_requester_and_its_evidence() {
    let mut rig = Rig::new(3, 1, 4);
    let key = rig.current();
    let epoch = rig.epoch(key);
    let spare = (1..=4)
        .find(|n| epoch.replica(NodeId(*n)).is_none())
        .expect("a spare");
    let member = epoch.replicas[0].node.0;
    let request = |sequencer, timed_out: &[u64]| Command::Reseat {
        key,
        sequencer,
        timed_out: timed_out.iter().copied().map(NodeId).collect(),
        committed: Offset::ZERO,
        durable: Vec::new(),
        unreleased_bytes: 0,
    };
    let sequencer = epoch.sequencer;
    let other = rig.incarnation(if sequencer.node.0 == 1 { 2 } else { 1 });
    assert_eq!(
        rig.apply(Some(other), request(sequencer, &[])),
        Err(Rejected::NotPermitted)
    );
    assert_eq!(
        rig.apply(Some(other), request(other, &[])),
        Err(Rejected::NotPermitted)
    );
    assert_eq!(
        rig.apply(Some(sequencer), request(sequencer, &[member, member])),
        Err(Rejected::Invalid)
    );
    assert_eq!(
        rig.apply(Some(sequencer), request(sequencer, &[spare])),
        Err(Rejected::NotMember {
            node: NodeId(spare)
        })
    );
    let durable = rig.durable(key, member, 7);
    let mut reseat = request(sequencer, &[member]);
    if let Command::Reseat {
        durable: reports,
        committed,
        unreleased_bytes,
        ..
    } = &mut reseat
    {
        reports.push(durable);
        *committed = offset(9);
        *unreleased_bytes = 77;
    }
    let successor = match rig.apply(Some(sequencer), reseat.clone()) {
        Ok(Applied::Reseat {
            successor: Some(successor),
        }) => successor,
        other => panic!("{other:?}"),
    };
    let old = rig.epoch(key);
    assert_eq!(old.committed_prefix, offset(9));
    assert_eq!(old.durable[0], offset(7));
    assert_eq!(rig.current(), successor);
    assert_eq!(
        rig.apply(Some(sequencer), reseat),
        Err(Rejected::WrongState {
            phase: Phase::Closing,
            version: None
        })
    );
}

#[test]
fn reseats_are_paced_and_the_second_moves_the_sequencer() {
    let mut rig = Rig::new(3, 1, 4);
    let first = rig.epoch(rig.current());
    let quiet = |epoch: &EpochView| {
        epoch
            .replicas
            .iter()
            .map(|r| r.node.0)
            .find(|n| *n != epoch.sequencer.node.0)
            .expect("another replica")
    };
    // One silent replica: it is replaced and the sequencer stays.
    let silent = quiet(&first);
    rig.reseat(&[silent], 0).expect("first reseat");
    let second = rig.epoch(rig.current());
    assert_eq!(second.sequencer, first.sequencer);
    assert_eq!(second.replica(NodeId(silent)), None);

    rig.tick(1_000).expect("tick");
    rig.reseat(&[], 0).expect("second reseat");
    let third = rig.epoch(rig.current());
    assert_ne!(third.sequencer.node, first.sequencer.node);
    assert_eq!(
        rig.reseat(&[], 0),
        Err(Rejected::RetryAfter {
            registry_ms: 30_000
        })
    );
    rig.elapse(29_000);
    let stays = rig.epoch(rig.current()).sequencer;
    rig.reseat(&[], 0).expect("the oldest reseat expired");
    // The one before is still inside the cooldown, so this moves again.
    assert_ne!(rig.epoch(rig.current()).sequencer, stays);
}

#[test]
fn losing_two_replicas_at_once_moves_the_sequencer() {
    let mut rig = Rig::new(3, 1, 4);
    let old = rig.epoch(rig.current());
    let others: Vec<u64> = old
        .replicas
        .iter()
        .map(|r| r.node.0)
        .filter(|n| *n != old.sequencer.node.0)
        .take(2)
        .collect();
    rig.reseat(&others, 0).expect("reseat");
    let new = rig.epoch(rig.current());
    assert_ne!(new.sequencer.node, old.sequencer.node);
    // Four nodes minus two exclusions cannot fill R = 3, so an excluded
    // node keeps a seat.
    assert_eq!(new.replicas.len(), 3);
}

#[test]
fn a_lone_node_survives_repeated_reseats() {
    let mut rig = Rig::new(1, 1, 1);
    for _ in 0..2 {
        rig.reseat(&[1], 0).expect("reseat");
        assert_eq!(rig.epoch(rig.current()).sequencer.node, NodeId(1));
    }
}

#[test]
fn epochs_never_wrap() {
    let mut rig = Rig::new(1, 1, 1);
    rig.registry.edit(|state| {
        let shard = &mut state.shards[0];
        shard.high_water = Some(Epoch::MAX);
        std::sync::Arc::make_mut(&mut shard.epochs[0]).key.epoch = Epoch::MAX;
    });
    rig.restored = rig.registry.clone();
    assert_eq!(rig.reseat(&[], 0), Err(Rejected::Exhausted));
    // A restart cannot be refused. The shard is left without a successor.
    rig.boot(1);
    assert_eq!(rig.shard().current, None);
}

#[test]
fn unknown_epochs_are_refused() {
    let mut rig = Rig::new(1, 1, 1);
    let key = rig.current();
    let keys = [
        EpochKey {
            shard: ShardId(1),
            ..key
        },
        EpochKey {
            epoch: key.epoch.next().expect("epoch"),
            ..key
        },
        EpochKey {
            generation: GenerationId([9; 16]),
            ..key
        },
    ];
    for key in keys {
        assert_eq!(
            rig.run(Command::AdvanceProven {
                key,
                commits: Vec::new(),
                durable: Vec::new()
            }),
            Err(Rejected::UnknownEpoch)
        );
    }
}

#[test]
fn nothing_but_a_reseat_applies_to_an_open_epoch() {
    let mut rig = Rig::new(1, 1, 1);
    let key = rig.current();
    let sequencer = rig.epoch(key).sequencer;
    let open = Err(Rejected::WrongState {
        phase: Phase::Open,
        version: None,
    });
    let answers = rig.answers(key, &[(1, tail(true, 0, 0))]);
    for command in [
        Command::Fenced {
            key,
            answers: answers.clone(),
        },
        rig.seal_clean(key, &[(1, tail(true, 0, 0))]),
        rig.decided(key, &[(1, tail(true, 0, 0))]),
        Command::AdvanceProven {
            key,
            commits: Vec::new(),
            durable: Vec::new(),
        },
        Command::StopSequencer {
            key,
            sequencer,
            evidence: StopEvidence::Stopped {
                key,
                sequencer,
                committed: Offset::ZERO,
            },
        },
        Command::Recovered {
            key,
            decided_at: Slot(0),
            version: 0,
            receipts: Vec::new(),
        },
        Command::Repaired {
            key,
            receipts: Vec::new(),
        },
        Command::ForceEnd {
            request_id: [1; 16],
            by: ADMIN,
            key,
            expect: ExpectedState {
                phase: Phase::Open,
                version: None,
            },
            range: None,
            reviewed: None,
            gone: Vec::new(),
            answers,
            accept_loss: true,
            reason: "test".to_owned(),
        },
    ] {
        assert_eq!(rig.run(command.clone()), open, "{command:?}");
    }
}

#[test]
fn an_operator_stop_needs_an_admin_key_and_a_reason() {
    let mut rig = Rig::new(1, 1, 1);
    let key = rig.current();
    rig.boot(1);
    let sequencer = rig.epoch(key).sequencer;
    let stop = |by, reason: &str| Command::StopSequencer {
        key,
        sequencer,
        evidence: StopEvidence::Operator {
            key: by,
            reason: reason.to_owned(),
        },
    };
    assert_eq!(
        rig.run(stop(ClientKey([3; 32]), "gone")),
        Err(Rejected::NotPermitted)
    );
    assert_eq!(rig.run(stop(ADMIN, "")), Err(Rejected::Invalid));
    assert_eq!(rig.run(stop(ADMIN, "gone")), Ok(Applied::StopSequencer));
    assert!(rig.epoch(key).stopped);
}

#[test]
fn slots_apply_in_order_and_may_be_empty() {
    let mut registry = Registry::new();
    assert_eq!(
        registry.apply_slot(Slot(1), &[]),
        Err(ApplyError::OutOfOrder { expected: Slot(0) })
    );
    let entries = registry.apply_slot(Slot(0), &[]).expect("first");
    assert!(entries.settled.is_empty());
    assert_eq!(registry.applied(), Some(Slot(0)));
    assert_eq!(
        registry.apply_slot(Slot(0), &[]),
        Err(ApplyError::OutOfOrder { expected: Slot(1) })
    );
    let restored = Registry::from_snapshot(&registry.snapshot()).expect("snapshot");
    assert_eq!(restored.next_slot(), Slot(1));
}

#[test]
fn newer_schemas_are_named_and_damage_is_not_mistaken_for_one() {
    let newer = Proposal {
        version: SCHEMA_VERSION + 1,
        id: ID,
        from: None,
        commands: Vec::new(),
    };
    let needed = SCHEMA_VERSION + 1;
    let mut registry = Registry::new();
    assert_eq!(
        registry.apply(Slot(0), &newer),
        Err(ApplyError::Unsupported { needed })
    );
    assert_eq!(registry.applied(), None);

    // The rest of a newer payload does not have to decode.
    let mut payload = needed.to_bytes();
    payload.extend_from_slice(&[0xff; 9]);
    assert_eq!(
        decode_proposal(Slot(4), &payload),
        Err(HaltReason::UnsupportedVersion { needed })
    );
    let mut known = SCHEMA_VERSION.to_bytes();
    known.extend_from_slice(&[0xff; 9]);
    for damaged in [&known[..], &known[..3], &[0; 9]] {
        assert_eq!(
            decode_proposal(Slot(4), damaged),
            Err(HaltReason::Corrupt { slot: Slot(4) })
        );
    }

    let mut snapshot = registry.snapshot();
    snapshot[..4].copy_from_slice(&needed.to_le_bytes());
    assert_eq!(
        Registry::from_snapshot(&snapshot).err(),
        Some(SnapshotError::Unsupported { needed })
    );
}

#[test]
fn settings_defaults_are_accepted() {
    assert_eq!(bootstrap(3, 1).settings, Settings::default());
    Rig::cold(bootstrap(3, 1), Vec::new());
}

#[test]
fn a_replaced_process_cannot_boot_in_its_own_name() {
    let mut rig = Rig::new(1, 1, 1);
    let old = rig.incarnation(1);
    let current = rig.boot(1);
    let stale = Err(Rejected::StaleIncarnation {
        current: Some(current.boot_slot),
    });
    let command = rig.boot_command(1);
    assert_eq!(rig.apply(Some(old), command.clone()), stale);
    // Nor can the one that runs, which has a boot already.
    let denied = Err(Rejected::NotPermitted);
    assert_eq!(rig.apply(Some(current), command), denied);
}

#[test]
fn each_name_of_a_process_is_used_once() {
    let mut rig = Rig::new(1, 1, 2);
    let from = [1, 2].map(|node| rig.incarnation(node));
    let tick = |registry: &Registry| Command::Tick {
        base_seq: registry.view().expect("a cluster").tick_seq,
        delta_ms: 1,
    };
    let named = |seq, from, command| Proposal {
        id: ProposalId { seq, ..ID },
        ..proposal(Some(from), command)
    };
    // The names of the rig are below these.
    let registry = &mut rig.registry;
    let mut run = |proposal: &Proposal| {
        let before = effects(registry);
        let slot = registry.next_slot();
        let entries = registry.apply_slot(slot, std::slice::from_ref(proposal));
        let settled = entries.expect("next").settled.remove(0);
        if settled.as_ref().is_none_or(|settled| settled.slot != slot) {
            assert_eq!(effects(registry), before);
        }
        *registry = Registry::from_snapshot(&registry.snapshot()).expect("own snapshot");
        (settled, slot, tick(registry))
    };
    let mut next = Command::Tick {
        base_seq: 0,
        delta_ms: 1,
    };
    let (mut first, mut all) = (None, Vec::new());
    for seq in (100..1_123).rev() {
        let proposal = named(seq, from[0], next);
        let (settled, slot, after) = run(&proposal);
        let settled = settled.expect("a new name");
        assert_eq!(settled.slot, slot);
        assert!(settled.outcomes[0].is_ok());
        first.get_or_insert((proposal.clone(), settled.clone()));
        all.push((proposal, settled));
        next = after;
    }
    for (proposal, settled) in all.iter().step_by(97) {
        assert_eq!(run(proposal).0.as_ref(), Some(settled));
    }
    let (last, _) = first.expect("one at least");
    assert_eq!(last.id.seq, 1_122);
    // Another content under a known name is nobody's.
    let other = named(500, from[0], next.clone());
    assert_eq!(run(&other).0, None);
    // Another sender has names of its own.
    let other = named(500, from[1], next.clone());
    let (settled, slot, next) = run(&other);
    assert_eq!(settled.expect("a new name").slot, slot);
    // An early name is good for as long as few enough came later, and what
    // drops out is not used again.
    assert!(run(&named(99, from[0], next.clone())).0.is_some());
    assert!(run(&named(98, from[0], next.clone())).0.is_none());
    let (oldest, _) = all.pop().expect("one at least");
    assert_eq!(oldest.id.seq, 100);
    let next = run(&named(1_124, from[0], next)).2;
    assert_eq!(run(&oldest).0, None);
    assert!(run(&all.pop().expect("another").0).0.is_some());
    let far = named(u64::MAX, from[0], next.clone());
    assert!(run(&far).0.is_some());
    assert_eq!(run(&last).0, None);
    // The next process of the node starts over.
    let boot = proposal(None, rig.boot_command(1));
    let slot = rig.registry.next_slot();
    let entry = rig.registry.apply(slot, &boot).expect("next");
    assert!(entry.outcomes[0].is_ok());
    let first = named(0, rig.incarnation(1), tick(&rig.registry));
    let entry = rig.registry.apply(rig.registry.next_slot(), &first);
    assert!(entry.expect("next").outcomes[0].is_ok());
}

#[test]
fn a_nonce_names_one_process_for_good() {
    let mut rig = Rig::new(1, 1, 1);
    let first = rig.boot_command(1);
    rig.apply(None, first.clone()).expect("first");
    rig.boot(1);
    let reuse = |rig: &Rig| {
        let mut command = first.clone();
        if let Command::Boot {
            expected_prev,
            binary_version,
            ..
        } = &mut command
        {
            *expected_prev = rig.view().nodes[&NodeId(1)].boot;
            *binary_version = "0.2.0".to_owned();
        }
        command
    };
    let command = reuse(&rig);
    assert_eq!(rig.apply(None, command), Err(Rejected::NonceConflict));
    rig.down(1).expect("down");
    let command = reuse(&rig);
    assert_eq!(rig.apply(None, command), Err(Rejected::NonceConflict));
    rig.boot(1);
    let command = reuse(&rig);
    assert_eq!(rig.apply(None, command), Err(Rejected::NonceConflict));
}

/// The boots of processes that started one after the other, and which of
/// them were accepted.
#[derive(Clone)]
struct Processes {
    rig: Rig,
    boots: Vec<Command>,
    accepted: Vec<Option<Incarnation>>,
    /// The process that has the node.
    current: Option<usize>,
}

impl Processes {
    /// Every order in which processes can start and copies of what they
    /// sent can be decided, `steps` long.
    fn go_on(&self, steps: usize, orders: &mut usize) {
        if steps == 0 {
            *orders += 1;
            return;
        }
        if self.boots.len() < 3 {
            let mut next = self.clone();
            let mut boot = next.rig.boot_command(1);
            if let Command::Boot { nonce, .. } = &mut boot {
                *nonce = [next.boots.len() as u8 + 1; 16];
            }
            next.boots.push(boot);
            next.accepted.push(None);
            next.go_on(steps - 1, orders);
        }
        for process in 0..self.boots.len() {
            let mut next = self.clone();
            next.decide(process);
            next.go_on(steps - 1, orders);
        }
    }

    /// One more copy of the boot of `process` is decided.
    fn decide(&mut self, process: usize) {
        let before = self.rig.state_bytes();
        let slot = self.rig.registry.next_slot();
        let outcome = self.rig.apply(None, self.boots[process].clone());
        match outcome {
            Ok(Applied::Boot { incarnation }) => {
                if let Some(first) = self.accepted[process] {
                    // A copy is told what the first one did, and only
                    // while nobody else has the node.
                    assert_eq!((incarnation, self.current), (first, Some(process)));
                    assert_eq!(self.rig.state_bytes(), before);
                } else {
                    assert_eq!(incarnation.boot_slot, slot);
                    assert!(self.current < Some(process), "an older one is back");
                    self.accepted[process] = Some(incarnation);
                    self.current = Some(process);
                }
            }
            Err(Rejected::StaleBoot { current, nonce }) => {
                assert_ne!(self.current, Some(process));
                assert_eq!(current, self.rig.view().nodes[&NodeId(1)].boot);
                let last = self.current.map(|process| &self.boots[process]);
                let of = |boot: &Command| match boot {
                    Command::Boot { nonce, .. } => *nonce,
                    _ => unreachable!("only boots"),
                };
                assert_eq!(nonce, last.map(of));
            }
            other => panic!("{other:?}"),
        }
        let has = self.current.and_then(|process| self.accepted[process]);
        assert_eq!(
            self.rig.view().nodes[&NodeId(1)].boot,
            has.map(|incarnation| incarnation.boot_slot)
        );
    }
}

#[test]
fn a_copy_of_a_boot_gets_the_first_answer_and_never_undoes_a_later_boot() {
    let start = Processes {
        rig: Rig::cold(bootstrap(1, 1), Vec::new()),
        boots: Vec::new(),
        accepted: Vec::new(),
        current: None,
    };
    let mut orders = 0;
    start.go_on(8, &mut orders);
    assert_eq!(orders, 1_094);
}

#[test]
fn only_a_voter_advances_time() {
    let mut rig = Rig::new(1, 1, 2);
    rig.registry
        .edit(|state| state.cluster.voters = vec![autobus_core::id::ReplicaId(1)]);
    rig.restored = rig.registry.clone();
    let tick = Command::Tick {
        base_seq: 0,
        delta_ms: 5,
    };
    assert_eq!(rig.by(2, tick.clone()), Err(Rejected::NotPermitted));
    assert!(rig.by(1, tick).is_ok());
}

#[test]
fn one_slot_advances_time_once() {
    let mut rig = Rig::new(1, 1, 1);
    let from = rig.incarnation(1);
    let tick = |base_seq| Command::Tick {
        base_seq,
        delta_ms: 5,
    };
    // Nobody can have seen the second base when the slot was proposed.
    let entry = rig.entry(Some(from), vec![tick(0), tick(1), tick(2)]);
    let stale = Err(Rejected::StaleTick { seq: 1 });
    assert!(entry.outcomes[0].is_ok());
    assert_eq!(entry.outcomes[1..], [stale.clone(), stale.clone()]);
    // Neither can another proposal of the same slot.
    let slot = rig.registry.next_slot();
    let proposals = [1, 2].map(|base| Proposal {
        id: ProposalId {
            seq: slot.0 + base,
            ..ID
        },
        ..proposal(Some(from), tick(base))
    });
    let entries = rig.registry.apply_slot(slot, &proposals).expect("next");
    let outcomes = outcomes(entries);
    assert!(outcomes[0].is_ok());
    assert_eq!(outcomes[1], Err(Rejected::StaleTick { seq: 2 }));
    assert_eq!(rig.view().time_ms, 10);
}

#[test]
fn deadlines_beyond_the_end_of_the_clock_do_not_expire() {
    // No tick is long enough to get there.
    let pass = |rig: &mut Rig, time_ms| {
        rig.registry.edit(|state| state.clock.time_ms = time_ms);
        rig.restored = rig.registry.clone();
    };
    let mut rig = Rig::new(1, 1, 1);
    let key = rig.current();
    rig.reseat(&[1], 0).expect("reseat");
    let command = rig.decided(key, &[(1, tail(false, 0, 0))]);
    rig.run(command).expect("decided");
    let command = rig.stop(key, 0);
    rig.run(command).expect("stopped");
    let command = rig.recovered(key, &[]);
    rig.run(command).expect("recovered");
    pass(&mut rig, u64::MAX - 10);
    rig.tick(10).expect("the last tick");
    let hold = rig.shard().id_hold.expect("the wait has only begun");
    assert_eq!(hold.base_ms, Some(u64::MAX));
    // Two reseats at the end of time fill the cooldown for good.
    for _ in 0..2 {
        rig.reseat(&[], 0).expect("reseat");
    }
    assert_eq!(rig.reseat(&[], 0), Err(Rejected::Exhausted));
    // Whatever is on its way still can be revoked, for as long as there is.
    let revoke = Command::RevokeToken {
        by: ADMIN,
        token: autobus_core::id::TokenId([7; 16]),
    };
    assert_eq!(rig.run(revoke), Ok(Applied::RevokeToken));

    for cooldown_ms in [0, 30_000] {
        let mut request = bootstrap(1, 1);
        request.settings.reseat_cooldown_ms = cooldown_ms;
        let mut rig = Rig::cold(request, Vec::new());
        rig.boot(1);
        pass(&mut rig, u64::MAX - 10);
        rig.reseat(&[], 0).expect("reseat");
        rig.tick(10).expect("the last tick");
        // Ten milliseconds end a cooldown of none and no other.
        for _ in 0..if cooldown_ms == 0 { 2 } else { 1 } {
            rig.reseat(&[], 0).expect("reseat");
        }
        assert_eq!(rig.reseat(&[], 0), Err(Rejected::Exhausted));
    }
}

#[test]
fn the_last_slot_is_never_applied() {
    let mut rig = Rig::new(1, 1, 1);
    let at = |slot: u64| {
        let mut snapshot = FIRST_VERSION.to_bytes();
        Some(Slot(slot)).encode(&mut snapshot);
        snapshot.extend(rig.state_bytes());
        snapshot
    };
    let mut last = Registry::from_snapshot(&at(u64::MAX - 1)).expect("a slot is left");
    let slot = last.next_slot();
    assert_eq!(slot, Slot(u64::MAX));
    assert_eq!(last.apply_slot(slot, &[]), Err(ApplyError::Exhausted));
    assert_eq!(last.applied(), Some(Slot(u64::MAX - 1)));
    assert!(matches!(
        Registry::from_snapshot(&at(u64::MAX)),
        Err(SnapshotError::Inconsistent(_))
    ));
    rig.tick(1).expect("the original is untouched");
}

#[test]
fn typed_and_encoded_input_agree_on_versions() {
    let mut rig = Rig::new(1, 1, 1);
    let from = rig.incarnation(1);
    let before = rig.registry.snapshot();
    let slot = rig.registry.next_slot();
    let tick = Command::Tick {
        base_seq: 0,
        delta_ms: 5,
    };
    let needed = SCHEMA_VERSION + 1;
    for (version, typed, encoded) in [
        (0, ApplyError::Malformed, HaltReason::Corrupt { slot }),
        (
            needed,
            ApplyError::Unsupported { needed },
            HaltReason::UnsupportedVersion { needed },
        ),
    ] {
        let good = proposal(Some(from), tick.clone());
        let bad = Proposal {
            version,
            ..good.clone()
        };
        assert_eq!(decode_proposal(slot, &bad.to_bytes()), Err(encoded));
        // The good one in front of it must not apply either.
        assert_eq!(rig.registry.apply_slot(slot, &[good, bad]), Err(typed));
        assert_eq!(rig.registry.snapshot(), before);
    }
}

#[test]
fn a_snapshot_of_a_newer_cluster_is_not_served() {
    let mut rig = Rig::new(1, 1, 1);
    let needed = SCHEMA_VERSION + 1;
    rig.registry.edit(|state| state.cluster.version = needed);
    assert_eq!(
        Registry::from_snapshot(&rig.registry.snapshot()).err(),
        Some(SnapshotError::Unsupported { needed })
    );
}
