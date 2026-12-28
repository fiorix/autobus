//! The words that stand as values in answers and requests: kinds, states,
//! reasons.
//!
//! Programs and scripts of others compare them, so none may change. Whoever
//! adds one adds it here, and it stays. The words are written out, since what
//! the code says is what is checked.

use std::sync::Arc;

use autobus_core::codec::{Decode, DecodeError, Reader};
use autobus_core::id::{ClusterId, Incarnation, ReplicaId, Slot};
use autobus_core::ingress::{AdminError, Gap, GapKind, GapReason, PublishError, ReadError};
use autobus_core::position::{Cursor, LogPoint, Position};
use autobus_core::registry::{ClusterView, EpochEvidence, IdHold, Mark, MemberEvidence, WriteCap};

use super::*;
use crate::batch::VerifiedGap;
use crate::envelope::ErrorEnvelope;
use crate::headers::encode_gap_headers;
use crate::test_views::{plain_epoch, plain_node};

/// One value of each variant, in the order of their tags. So a new one is
/// here by itself, and its word is missing in the list.
fn each<T: Decode>() -> Vec<T> {
    let one = |tag: u8| {
        let bytes = |fill: [u8; 4]| [&[tag][..], &fill.repeat(64)].concat();
        let made = [[1, 0, 0, 0], [0; 4]].map(|fill| T::decode(&mut Reader::new(&bytes(fill))));
        match made {
            [Ok(value), _] | [_, Ok(value)] => Some(value),
            [Err(DecodeError::InvalidTag { .. }), _] => None,
            [Err(error), _] => panic!("tag {tag}: {error}"),
        }
    };
    (0..=u8::MAX).map_while(one).collect()
}

fn words<T, W: ToString>(values: impl IntoIterator<Item = T>, word: impl Fn(T) -> W) -> String {
    let words = values.into_iter().map(|value| word(value).to_string());
    words.collect::<Vec<_>>().join(" ")
}

fn list(known: &str) -> Vec<String> {
    known.split_whitespace().map(str::to_owned).collect()
}

#[test]
fn states_and_kinds() {
    assert_eq!(
        words(each::<NodeState>(), node_state_str),
        "active draining blocked removed"
    );
    let phases = "open closing fenced decided recovered";
    assert_eq!(words(each::<Phase>(), phase_str), phases);
    // An operator names three of them.
    for state in ["fenced", "decided", "recovered"] {
        let known = matches!(state, "decided" | "recovered");
        let request = ShardForceEndRequest {
            request_id: None,
            shard: 0,
            generation: "ab".repeat(16),
            epoch: 1,
            expected_state: state.into(),
            decision_version: known.then_some(1),
            loss_range: known.then_some(OffsetRangeInfo { first: 1, last: 1 }),
            reviewed: None,
            gone: Vec::new(),
            accept_loss: true,
            reason: String::new(),
            dry_run: true,
        };
        let read = request.parse_and_validate();
        assert!(read.is_ok(), "{state}: {read:?}");
    }
    assert_eq!(
        words(each::<Concern>(), |concern| ConcernInfo::from(concern).kind),
        "too_few_stores no_sequencer no_majority replication shorter_retention unfinished \
         hides_last_copy takes_last_copy has_copies fewer_zones"
    );
    let stops = "stopped process_exited operator recovery";
    let evidence = each::<StopEvidence>();
    assert_eq!(words(&evidence, stop_evidence_kind), stops);
    let kind = |evidence| StopEvidenceInfo::from_evidence(evidence, true).kind;
    assert_eq!(words(&evidence, kind), stops);
}

#[test]
fn sets() {
    let roles = list("storage sequencer");
    assert_eq!(roles_to_strings(Roles::ALL), roles);
    assert_eq!(parse_roles(&roles), Ok(Roles::ALL));
    let permissions = list("publish read admin");
    assert_eq!(permissions_to_strings(Permissions::ALL), permissions);
    assert_eq!(parse_permissions(&permissions), Ok(Permissions::ALL));
    assert_eq!(
        paths_to_strings(Paths::ALL),
        list("heartbeat probe fresh_dial")
    );
}

/// What a program decides by: the reason, both numbers, and whether it can
/// send the same again.
fn told(refusal: ErrorEnvelope) -> String {
    let error = refusal.error;
    let again = if error.retryable { " again" } else { "" };
    format!(
        "{} {} {}{again}\n",
        error.reason, error.code, error.err_code
    )
}

#[test]
fn reasons_of_a_refusal() {
    let all = |refusals: Vec<ErrorEnvelope>| refusals.into_iter().map(told).collect::<String>();
    let refusals = each().into_iter().map(ErrorEnvelope::from_rejected);
    assert_eq!(
        all(refusals.collect()),
        "\
not_bootstrapped 503 10008 again\n\
already_bootstrapped 409 40009\n\
stale_tick 409 40009\n\
stale_boot 409 40009\n\
nonce_conflict 409 40009\n\
version_too_old 409 40009\n\
stale_incarnation 409 40009\n\
not_found 404 10003\n\
not_found 404 10003\n\
wrong_state 409 40009\n\
not_member 409 40009\n\
incomplete_evidence 409 40009\n\
contradiction 409 40009\n\
insufficient_copies 409 40009\n\
stop_required 409 40009\n\
temporarily_unavailable 503 10008 again\n\
permission_denied 403 40006\n\
invalid_request 400 10003\n\
exhausted 409 40009\n\
review_changed 409 40009\n\
token_refused 403 40006\n\
change_pending 409 40009\n\
node_not_ready 503 10008 again\n\
stale_report 409 40009\n\
trimmed 410 40004\n\
changed 409 40009\n\
unsafe 409 40009\n\
node_is 409 40009\n\
still_votes 409 40009\n\
still_assigned 409 40009\n\
last_admin 409 40009\n\
grant_used 409 40009\n\
not_voter 409 40009\n\
rebound 409 40009\n\
still_runs 409 40009\n\
nodes_too_old 409 40009\n\
version_over 409 40009\n"
    );
    let refusals = each().into_iter().map(PublishError::Invalid);
    // The first of the rest is one that is invalid, again.
    let refusals = refusals.chain(each().into_iter().skip(1));
    let refusals = refusals.map(ErrorEnvelope::from_publish_error);
    assert_eq!(
        all(refusals.collect()),
        "\
invalid_subject 400 10003\n\
too_large 400 10003\n\
invalid_headers 400 10003\n\
invalid_msg_id 400 10003\n\
unsupported_condition 400 10003\n\
generation_changed 409 40001\n\
dedup_window_too_short 409 40002\n\
shard_unavailable 503 10008 again\n\
recovery_in_progress 503 10008 again\n\
id_not_ready 503 10008 again\n\
write_cap_reached 503 10008 again\n\
capacity_exhausted 503 10008 again\n\
unknown_outcome 504 40007\n"
    );

    // These two never go from node to node, so a new one does not come up here
    // by itself. It does not compile, and belongs into both places.
    let read = |refused: &ReadError| match refused {
        ReadError::InvalidRequest => "invalid_request 400 10003\n",
        ReadError::InvalidCursor => "invalid_cursor 400 40003\n",
        ReadError::HistoryUnavailable => "history_unavailable 410 40004\n",
        ReadError::Unavailable | ReadError::OutOfReach { .. } => "unavailable 503 10008 again\n",
        ReadError::TooLarge { .. } => "too_large 413 40005\n",
    };
    for refused in [
        ReadError::InvalidRequest,
        ReadError::InvalidCursor,
        ReadError::HistoryUnavailable,
        ReadError::Unavailable,
        ReadError::OutOfReach {
            shard: ShardId(1),
            from: Position::new(GENERATION, Epoch::new(1).expect("valid"), at(1)).expect("valid"),
        },
        ReadError::TooLarge { required: 1 },
    ] {
        let known = read(&refused);
        assert_eq!(told(ErrorEnvelope::from_read_error(refused)), known);
    }
    let admin = |refused: &AdminError| match refused {
        AdminError::NotReady => "not_ready 503 10008 again\n",
        AdminError::NotAdmin => "permission_denied 403 40006\n",
        AdminError::TooLarge => "too_large 413 40005\n",
        AdminError::NotReached { .. } => "node_not_reached 503 10008 again\n",
        AdminError::UnknownOutcome => "unknown_outcome 504 40007\n",
    };
    for refused in [
        AdminError::NotReady,
        AdminError::NotAdmin,
        AdminError::TooLarge,
        AdminError::NotReached { node: NodeId(1) },
        AdminError::UnknownOutcome,
    ] {
        let known = admin(&refused);
        assert_eq!(told(ErrorEnvelope::from_admin_error(refused)), known);
    }

    let range = OffsetRange::new(at(1), at(2)).expect("valid");
    let refusals = vec![
        ErrorEnvelope::node_url_not_reached(NodeId(1)),
        ErrorEnvelope::node_is_up(NodeId(1)),
        ErrorEnvelope::token_expired(),
        ErrorEnvelope::permission_denied(""),
        ErrorEnvelope::ingress_not_ready(),
        ErrorEnvelope::unsupported(""),
        ErrorEnvelope::invalid_request(""),
        ErrorEnvelope::not_found(""),
        ErrorEnvelope::too_large("", 1),
        ErrorEnvelope::internal(""),
        format_still_held_envelope(range, Vec::new(), Vec::new()),
        format_holder_no_answer_envelope(range, Vec::new()),
    ];
    assert_eq!(
        all(refusals),
        "\
node_not_reached 503 10008 again\n\
node_is_up 409 40009\n\
token_expired 409 40009\n\
permission_denied 403 40006\n\
ingress_not_ready 503 10008 again\n\
unsupported 501 40008\n\
invalid_request 400 10003\n\
not_found 404 10003\n\
too_large 413 40005\n\
internal_error 500 50000\n\
still_held 409 40009\n\
holder_no_answer 503 10008\n"
    );
}

#[test]
fn gaps() {
    let kind = |kind| match kind {
        GapKind::Loss => "Autobus-Gap: loss\r\n",
        GapKind::Trimmed => "Autobus-Gap: trimmed\r\n",
    };
    let reason = |reason| match reason {
        GapReason::ClusterRecovery => "Autobus-Gap-Reason: cluster_recovery\r\n",
    };
    for gap in [GapKind::Loss, GapKind::Trimmed] {
        let written = encode_gap_headers(&Gap {
            kind: gap,
            next_after: Cursor::GenerationStart(GENERATION),
            reason: Some(GapReason::ClusterRecovery),
        });
        let written = String::from_utf8(written.to_vec()).expect("text");
        for known in [kind(gap), reason(GapReason::ClusterRecovery)] {
            assert!(written.contains(known), "{known} in {written}");
        }
    }
    let read = VerifiedGap {
        kind: GapKind::Loss,
        next_after: Cursor::GenerationStart(GENERATION),
        reason: Some("cluster_recovery".into()),
    };
    assert!(read.is_cluster_recovery());
}

// The rest are said of a state, so each gets one.

const GENERATION: GenerationId = GenerationId([0xab; 16]);
const WAIT_MS: u64 = 1_000_000_000;

fn at(offset: u64) -> Offset {
    Offset::new(offset).expect("valid")
}

fn run(node: u64) -> Incarnation {
    Incarnation {
        generation: GENERATION,
        node: NodeId(node),
        boot_slot: Slot(1),
    }
}

fn holds(node: u64, first: u64, last: u64) -> Location {
    Location {
        node: NodeId(node),
        range: OffsetRange::new(at(first), at(last)).expect("valid"),
    }
}

/// An epoch of nodes 1 to 3 that is over, with ten records in its end.
fn epoch(phase: Phase) -> EpochView {
    let key = EpochKey {
        generation: GENERATION,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    EpochView {
        superseded: Some(Slot(2)),
        phase,
        decision: Some(Decision {
            decided_at: Slot(3),
            version: u32::MAX,
            end: at(10),
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: None,
        }),
        ..plain_epoch(key, run(1), vec![run(1), run(2), run(3)])
    }
}

/// A shard with only `epoch`, in a cluster of three nodes.
fn state(epoch: EpochView) -> RegistryView {
    let shard = ShardView {
        shard: ShardId(0),
        current: None,
        epochs: vec![Arc::new(epoch)],
        high_water: Some(Epoch::FIRST),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    };
    let nodes = (1..=3).map(|node| (NodeId(node), plain_node(node)));
    RegistryView {
        applied: Slot(3),
        time_ms: WAIT_MS,
        tick_seq: 1,
        cluster: Arc::new(ClusterView {
            cluster_id: ClusterId([1; 16]),
            cluster_version: 1,
            generations: vec![GENERATION],
            begins: vec![Slot(0)],
            destroyed: BTreeSet::new(),
            admins_only: false,
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(1)],
            elected: Slot(1),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new(nodes.collect()),
        keys: Arc::default(),
        tokens: Arc::default(),
        shards: vec![Arc::new(shard)],
    }
}

#[test]
fn why_a_plan_leaves_an_epoch_out() {
    let reason = |epoch: EpochView, change: fn(&mut RegistryView)| {
        let mut state = state(epoch);
        let nodes = Arc::make_mut(&mut state.nodes);
        nodes.get_mut(&NodeId(3)).expect("a node").up = false;
        change(&mut state);
        let asked = ParsedShardForceEndPlan {
            destroyed_node: run(3),
            after_shard: None,
        };
        let plan = build_force_end_plan(&state, &asked, 1 << 20).expect("a plan");
        assert_eq!(plan.entries, []);
        let [left_out] = &plan.excluded[..] else {
            panic!("one epoch is left out: {:?}", plan.excluded);
        };
        left_out.reason.clone()
    };
    let reported = |tails: [Option<(u64, u64)>; 3]| {
        let member = |tail: Option<(u64, u64)>| MemberEvidence {
            fence: None,
            tail: tail.map(|(tail, committed)| TailReport {
                clean: true,
                floor: Offset::ZERO,
                tail: at(tail),
                beyond: Vec::new(),
                unavailable: Vec::new(),
                committed: at(committed),
                retained_bytes: 0,
                newest_ms: 0,
            }),
            reported_by: Some(Slot(1)),
        };
        EpochView {
            decision: None,
            committed_prefix: at(tails.iter().flatten().map(|tail| tail.1).max().unwrap_or(0)),
            evidence: Arc::new(EpochEvidence {
                members: tails.map(member).to_vec(),
                ..EpochEvidence::default()
            }),
            ..epoch(Phase::Fenced)
        }
    };
    let decided = |locations: Vec<Location>| EpochView {
        locations,
        ..epoch(Phase::Decided)
    };
    let same = |_: &mut RegistryView| ();
    let destroyed = |state: &mut RegistryView| {
        Arc::make_mut(&mut state.cluster)
            .destroyed
            .insert(NodeId(3));
    };
    let without_second = |state: &mut RegistryView| {
        let nodes = Arc::make_mut(&mut state.nodes);
        nodes.get_mut(&NodeId(2)).expect("a node").up = false;
    };
    let early = |state: &mut RegistryView| state.time_ms = 0;
    let trimmed = |losses| {
        let mut epoch = decided(Vec::new());
        epoch.floor = at(10);
        epoch.decision.as_mut().expect("decided").losses = losses;
        epoch
    };

    assert_eq!(reason(epoch(Phase::Closing), same), "no_fence");
    assert_eq!(
        reason(epoch(Phase::Closing), destroyed),
        "already_destroyed"
    );
    assert_eq!(
        reason(reported([None, None, None]), destroyed),
        "already_destroyed"
    );
    assert_eq!(
        reason(reported([None, None, Some((1, 0))]), same),
        "already_reported"
    );
    assert_eq!(
        reason(reported([Some((1, 1)), Some((1, 1)), None]), same),
        "has_ordinary_path"
    );
    assert_eq!(
        reason(reported([None, None, None]), same),
        "needs_other_members"
    );
    assert_eq!(
        reason(reported([Some((1, 2)), Some((2, 2)), None]), same),
        "review_refused"
    );
    let undecided = |phase| EpochView {
        decision: None,
        ..epoch(phase)
    };
    for phase in [Phase::Decided, Phase::Recovered] {
        assert_eq!(reason(undecided(phase), same), "missing_decision");
    }
    assert_eq!(reason(trimmed(Vec::new()), same), "has_ordinary_path");
    let lost = LossRange::unknown_tail(at(11)).expect("valid");
    assert_eq!(reason(trimmed(vec![lost]), same), "awaiting_stop");
    let second = || decided(vec![holds(2, 1, 10)]);
    assert_eq!(reason(second(), without_second), "needs_other_holders");
    assert_eq!(reason(second(), same), "needs_replacement_storage");
    assert_eq!(reason(decided(Vec::new()), early), "recovery_searching");
    assert_eq!(reason(decided(Vec::new()), same), "no_holder_on_record");
    // Two pieces take two versions, and there is only one left.
    for phase in [Phase::Decided, Phase::Recovered] {
        let pieces = EpochView {
            locations: vec![holds(3, 1, 4), holds(3, 6, 10)],
            ..epoch(phase)
        };
        assert_eq!(reason(pieces, same), "decision_version_overflow");
    }
}

#[test]
fn what_a_holder_says() {
    let decided = epoch(Phase::Decided);
    let (key, state) = (decided.key, state(decided));
    let range = OffsetRange::new(at(1), at(4)).expect("valid");
    let has = |range: Option<(u64, u64)>| {
        let range = range.map(|(first, last)| holds(1, first, last).range);
        Some(range.into_iter().collect())
    };
    for (has, known) in [
        (None, "no_answer"),
        (has(None), "none"),
        (has(Some((1, 4))), "all"),
        (has(Some((1, 2))), "parts"),
    ] {
        let holding = Holding {
            node: NodeId(1),
            has,
        };
        let holders = match evaluate_range_holdings(&state, key, range, &[holding]) {
            Ok(holders)
            | Err(
                ForceEndReviewError::StillHeld { holders, .. }
                | ForceEndReviewError::HolderNoAnswer { holders, .. },
            ) => holders,
            Err(error) => panic!("{error:?}"),
        };
        assert_eq!(words(&holders, |holder| &holder.status), known);
    }
}

#[test]
fn what_a_shard_waits_for() {
    let unresolved = state(epoch(Phase::Fenced));
    let resolved = state(epoch(Phase::Recovered));
    let mark = |since_ms| Mark {
        through: LogPoint {
            generation: GENERATION,
            epoch: Epoch::FIRST,
            offset: at(1),
        },
        since_ms,
        newest_ms: 0,
    };
    for (state, marks, known) in [
        (&unresolved, vec![], "unrecovered_epoch"),
        (&unresolved, vec![mark(Some(0))], "unrecovered_epoch"),
        (&resolved, vec![], "no_mark"),
        (&resolved, vec![mark(None)], "not_old_enough"),
        (&resolved, vec![mark(Some(0))], "ready"),
    ] {
        let mut shard = ShardView::clone(&state.shards[0]);
        shard.marks = marks;
        assert_eq!(build_trim_hold(state, &shard).reason, known);
    }

    assert_eq!(
        shard_move_waiting_for(&resolved, true).as_deref(),
        Some("slot")
    );
    let mut alone = resolved.clone();
    Arc::make_mut(&mut alone.nodes).clear();
    assert_eq!(
        shard_move_waiting_for(&alone, true).as_deref(),
        Some("node")
    );

    let mut shard = ShardView::clone(&unresolved.shards[0]);
    shard.write_cap = Some(WriteCap {
        since_ms: 0,
        used_bytes: None,
    });
    shard.id_hold = Some(IdHold {
        since: Slot(1),
        base_ms: None,
        window_ms: 1,
    });
    let blocked_on = |shard: &ShardView| build_shard_summary(&unresolved, shard).blocked_on;
    assert_eq!(
        blocked_on(&shard),
        list("unassigned write_cap id_hold epoch-1:decision")
    );
    shard.current = Some(shard.epochs[0].key);
    assert_eq!(
        blocked_on(&shard),
        list("store_gate_closed write_cap id_hold epoch-1:decision")
    );
}

#[test]
fn what_an_epoch_waits_for() {
    let blocked_on = |epoch: EpochView| words(epoch_blocked_on(&epoch), |word| word);
    let fenced = |nodes: &[u64]| EpochView {
        fenced: nodes.iter().copied().map(NodeId).collect(),
        ..epoch(Phase::Closing)
    };
    assert_eq!(blocked_on(fenced(&[1])), "fence:node-2 fence:node-3");
    assert_eq!(blocked_on(fenced(&[1, 2, 3])), "fence");
    assert_eq!(blocked_on(epoch(Phase::Fenced)), "decision");
    let mut decided = epoch(Phase::Decided);
    let lost = LossRange::unknown_tail(at(11)).expect("valid");
    decided.decision.as_mut().expect("decided").losses = vec![lost];
    assert_eq!(blocked_on(decided.clone()), "sequencer_stop repair:1:10");
    decided.floor = at(10);
    decided.stopped = true;
    assert_eq!(blocked_on(decided), "recovery");
}
