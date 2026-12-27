//! The names in every request and answer that travels as JSON.
//!
//! Nodes and programs of other versions know them, and so do the scripts of
//! others. The types that write them are the types that read them, so a test
//! that has both ends in one build does not notice when one changes.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::{fs, slice};

use serde::de::{
    DeserializeOwned, DeserializeSeed, Deserializer, IntoDeserializer, MapAccess, SeqAccess,
    Visitor, value::Error,
};
use serde::{Serialize, forward_to_deserialize_any};
use serde_json::{Map, Value};

use crate::admin::*;
use crate::envelope::*;
use crate::proto::{ConnectInfo, WireServerInfo};

/// Each type with its names. One that is gone or has changed breaks whoever
/// knows it. One that is new goes in here, and stays.
const NAMES: &str = "
TokenCreateRequest: token_id secret_sha256 expires_ms uses roles
TokenCreateResponse: token_id expires_ms uses roles
ClusterSettingsInfo: replication retention_ms dedup_window_ms liveness_interval_ms
    tick_interval_ms node_timeout_ms store_timeout_ms reseat_cooldown_ms
    follow_interval_ms max_tick_delta_ms placement_holddown_ms trickle_rebalance_rate
    recovery_takeover_timeout_ms fresh_dial_interval_ms lag_reply_budget_ms
    seal_clean_wait_ms max_planned_moves max_stalled_moves unrecovered_write_cap_bytes
    unrecovered_write_cap_age_ms
ConcernInfo: kind forceable description left need current current_ms shards for_ms
    uncompared_nodes lacking_nodes
MovesInfo: waiting running stalled unresolved blocked may_start has_place
VoterChangeInfo: requested_slot voter_replicas effective_slot cancelled
RebalanceInfo: running started_slot next_shard checked_shards total_shards
ClusterInfoResponse: cluster_id cluster_version active_generation generations
    applied_slot registry_time_ms tick_seq shard_count max_payload max_dedup_window_ms
    configured_slot elected_slot voter_replicas voter_nodes voter_change settings moves
    rebalance node_count active_tokens admins_only
ConfigSetRequest: expect force dry_run replication retention_ms dedup_window_ms
    liveness_interval_ms tick_interval_ms node_timeout_ms store_timeout_ms
    reseat_cooldown_ms follow_interval_ms max_tick_delta_ms placement_holddown_ms
    trickle_rebalance_rate recovery_takeover_timeout_ms fresh_dial_interval_ms
    lag_reply_budget_ms seal_clean_wait_ms max_planned_moves max_stalled_moves
    unrecovered_write_cap_bytes unrecovered_write_cap_age_ms
ConfigSetResponse: dry_run expect changed_slot restart_required note
NodeUpdateRequest: node expect force dry_run url zone weight
NodeUpdateResponse: dry_run node expect changed_slot
NodeRolesRequest: node roles expect force dry_run
NodeRolesResponse: dry_run node expect roles changed_slot
KeyAddRequest: key permissions name expect dry_run
KeyAddResponse: dry_run key permissions name expect changed_slot
KeyRevokeRequest: key expect dry_run
KeyRevokeResponse: dry_run key expect changed_slot
TokenRevokeRequest: token_id dry_run
TokenRevokeResponse: dry_run token_id
ShardRebalanceRequest: expect dry_run
ShardRebalanceResponse: dry_run expect started_slot
NodeDrainRequest: node expect force dry_run
NodeDrainResponse: dry_run node expect changed_slot
NodeUndrainRequest: node expect dry_run
NodeUndrainResponse: dry_run node expect changed_slot
NodeBlockRequest: node expect force dry_run
NodeBlockResponse: dry_run node expect changed_slot
NodeUnblockRequest: node expect dry_run
NodeUnblockResponse: dry_run node expect changed_slot
NodeRemoveRequest: node expect force dry_run
NodeRemoveResponse: dry_run node expect changed_slot
NodePromoteRequest: nodes expect dry_run
NodePromoteResponse: dry_run expect voter_replicas
NodeDemoteRequest: node expect dry_run
NodeDemoteResponse: dry_run node expect voter_replicas
ClusterCancelVotersRequest: requested_slot dry_run
ClusterCancelVotersResponse: dry_run requested_slot
ClusterAdmitClientsRequest: generation dry_run
ClusterAdmitClientsResponse: dry_run generation
ClusterUpgradeFinalizeRequest: dry_run
UpgradeNodeInfo: node_id state up binary_version max_cluster_version counts blocking
ClusterUpgradeFinalizeResponse: dry_run current_version target_version changed nodes
NodeListRequest: after limit
SuspicionInfo: reporter_node_id reporter seq failed_paths
NodeInfo: node_id replica_id previous_replica key url zone roles weight state
    changed_slot full draining shards_to_give_up up boot_slot binary_version
    max_cluster_version stopped compared lacking_epochs voter suspected_by banned
    destroyed
NodeListResponse: applied_slot nodes next_cursor
TokenListRequest: after limit
TokenInfo: token_id by expires_ms uses_left roles
TokenListResponse: applied_slot registry_time_ms tokens next_cursor
KeyListRequest: after limit include_revoked
KeyInfo: key permissions name by by_node changed_slot
KeyListResponse: applied_slot keys next_cursor
ShardListRequest: after limit stalled
WriteCapInfo: since_ms used_bytes
IdHoldInfo: since_slot base_ms window_ms
ShardSummary: shard current_generation current_epoch phase sequencer replicas
    retained_epochs unresolved_count highest_epoch trim store_gate write_cap id_hold
    id_ready stalled has_to_move move_waiting_for oldest_unresolved_age_ms blocked_on
    loss_ranges_count forced_loss_count abandoned_epochs receipt_count retained_bytes
    retained_bytes_lower_bound reported_bytes oldest_unresolved_stop_kind
    oldest_unresolved_final_commit oldest_unresolved_tails_reported
ShardListResponse: applied_slot registry_time_ms shards next_cursor
ShardConfirmStopRequest: shard generation epoch sequencer confirm_fenced reason
ShardConfirmStopResponse: shard generation epoch sequencer stopped
ShardAbandonEpochRequest: request_id shard generation epoch sequencer members
    waive_linearizability accept_loss reason
ShardAbandonEpochResponse: shard generation epoch sequencer banned
ReviewedEndInfo: end losses
ShardForceEndRequest: request_id shard generation epoch expected_state decision_version
    loss_range reviewed gone accept_loss reason dry_run
HolderCheckInfo: node_id incarnation up status has_ranges
ShardForceEndResponse: dry_run shard generation epoch phase decision_version end
    loss_range losses gone unheld_down_nodes holders warnings stop_required_sequencer
ShardForceEndPlanRequest: destroyed_node dry_run after_shard
ForceEndPlanEntry: generation shard epoch expected_state decision_version decided_end
    reviewed loss_range surviving_ranges proposed_losses gone notes
ForceEndPlanExcluded: generation shard epoch phase reason detail
ShardForceEndPlanResponse: dry_run cluster_id applied_slot destroyed_node entries
    excluded next_after_shard
ShardInfoRequest: shard
OffsetRangeInfo: first last
LossRangeInfo: first last
LocationInfo: node_id first last
LackingInfo: node_id ranges at_slot
MemberDurableInfo: node_id incarnation offset
DecisionInfo: decided_at_slot version end losses sources retained_bytes
FenceReceiptInfo: member fenced_by applied_slot
TailReportInfo: clean floor tail beyond unavailable committed retained_bytes
MemberEvidenceInfo: node_id incarnation fence tail reported_by
StopEvidenceInfo: kind sequencer committed attested_by operator_key reason
RepairReceiptInfo: decided_at_slot holder ranges
ForcedLossInfo: slot range gone operator_key reason
AbandonedInfo: slot banned operator_key reason
EpochInfo: generation shard epoch phase sequencer replicas dedup_window_ms created_slot
    floor superseded_slot last_transition_ms fenced committed_prefix durable
    durable_prefix repair_from repair_ranges unheld_repair_ranges
    unheld_search_remaining_ms unheld_down_nodes stopped recovered_slot decision
    locations lacking blocked_on member_evidence reported_bytes stop_evidence
    final_commit receipts forced_losses abandoned
OldestMarkInfo: through since_ms age_ms eligible_at_ms
TrimBlockingEpochInfo: generation epoch phase
TrimHoldInfo: reason retention_ms trim_after_ms oldest_mark blocking_epoch
ShardInfoResponse: applied_slot registry_time_ms shard current_generation current_epoch
    highest_epoch trim earlier_trims trim_ms trim_hold store_gate write_cap id_hold
    id_ready stalled has_to_move move_waiting_for epochs
QueueInfoRequest: after
QueueInfoResponse: queue first last records uncounted after
QueueListRequest: after limit
QueueEntryInfo: queue first last records
QueueListResponse: queues next_cursor uncounted
PublishReply: stream seq cursor duplicate
OldNodeInfo: node_id max_cluster_version
ErrorBody: code err_code description retryable reason required_bytes end losses
    current_slot concerns node_state shards node old_nodes cluster_version holders
    unheld_ranges
ErrorEnvelope: error
PublishInfoResponse: generation shard epoch dedup_window_ms ready id_ready max_payload
    admission_budget_ms
ReadRequestPayload: after start_time tail batch max_bytes wait_ms
WireServerInfo: server_id server_name version proto max_payload headers auth_required
    nonce connect_urls cluster
ConnectInfo: verbose pedantic nkey sig headers name lang version protocol echo
    no_responders
";

type Names = BTreeMap<String, BTreeSet<String>>;

/// Makes a value of any type in which nothing is at its default, and notes the
/// names that it comes by.
struct Sampler<'a> {
    names: &'a RefCell<Names>,
    /// What it made, as JSON.
    json: &'a mut Value,
}

impl<'de> Deserializer<'de> for Sampler<'_> {
    type Error = Error;

    fn deserialize_any<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        *self.json = 1.into();
        visitor.visit_u64(1)
    }

    fn deserialize_bool<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        *self.json = true.into();
        visitor.visit_bool(true)
    }

    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        *self.json = "text".into();
        visitor.visit_str("text")
    }

    fn deserialize_string<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        self.deserialize_str(visitor)
    }

    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        visitor.visit_some(self)
    }

    fn deserialize_seq<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, Error> {
        let mut items = Vec::new();
        let made = visitor.visit_seq(OneItem {
            names: self.names,
            items: &mut items,
        })?;
        *self.json = items.into();
        Ok(made)
    }

    fn deserialize_struct<V: Visitor<'de>>(
        self,
        name: &'static str,
        fields: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, Error> {
        let noted = fields.iter().map(|field| (*field).to_owned()).collect();
        self.names.borrow_mut().insert(name.to_owned(), noted);
        let mut object = Map::new();
        let made = visitor.visit_map(EveryField {
            names: self.names,
            object: &mut object,
            fields: fields.iter(),
            field: "",
        })?;
        *self.json = object.into();
        Ok(made)
    }

    // A type that none of these fits says so when it gets a number.
    forward_to_deserialize_any! {
        i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char bytes byte_buf unit unit_struct
        newtype_struct tuple tuple_struct map enum identifier ignored_any
    }
}

struct OneItem<'a> {
    names: &'a RefCell<Names>,
    items: &'a mut Vec<Value>,
}

impl<'de> SeqAccess<'de> for OneItem<'_> {
    type Error = Error;

    fn next_element_seed<T: DeserializeSeed<'de>>(
        &mut self,
        seed: T,
    ) -> Result<Option<T::Value>, Error> {
        if !self.items.is_empty() {
            return Ok(None);
        }
        let mut json = Value::Null;
        let made = seed.deserialize(Sampler {
            names: self.names,
            json: &mut json,
        })?;
        self.items.push(json);
        Ok(Some(made))
    }
}

struct EveryField<'a> {
    names: &'a RefCell<Names>,
    object: &'a mut Map<String, Value>,
    fields: slice::Iter<'static, &'static str>,
    field: &'static str,
}

impl<'de> MapAccess<'de> for EveryField<'_> {
    type Error = Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, Error> {
        let Some(field) = self.fields.next() else {
            return Ok(None);
        };
        self.field = field;
        seed.deserialize(field.into_deserializer()).map(Some)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, Error> {
        let mut json = Value::Null;
        let made = seed.deserialize(Sampler {
            names: self.names,
            json: &mut json,
        })?;
        self.object.insert(self.field.to_owned(), json);
        Ok(made)
    }
}

/// Notes the names that `T` is read by, and checks that it is written with the
/// same ones when each of them has something to say.
fn note<T: DeserializeOwned + Serialize>(names: &RefCell<Names>) {
    let what = std::any::type_name::<T>();
    let mut json = Value::Null;
    let made = T::deserialize(Sampler {
        names,
        json: &mut json,
    });
    let made = made.unwrap_or_else(|error| panic!("{what}: {error}"));
    let written = serde_json::to_value(&made).expect("it has a JSON form");
    assert_eq!(written, json, "{what} is not written as it is read");
}

fn known() -> Names {
    let mut names = Names::new();
    let mut of = "";
    for word in NAMES.split_whitespace() {
        match word.strip_suffix(':') {
            Some(name) => of = name,
            None => assert!(
                names
                    .entry(of.to_owned())
                    .or_default()
                    .insert(word.to_owned())
            ),
        }
    }
    names
}

/// The types with a JSON form in the files below `dir`.
fn in_sources(dir: &Path, found: &mut BTreeSet<String>) {
    for entry in fs::read_dir(dir).expect("the sources are there") {
        let path = entry.expect("readable").path();
        if path.is_dir() {
            in_sources(&path, found);
            continue;
        }
        let source = fs::read_to_string(&path).expect("readable");
        for derived in source.split("#[derive(").skip(1) {
            let (traits, item) = derived.split_once(")]").expect("it ends");
            if !traits.contains("erialize") {
                continue;
            }
            let words = item.split_whitespace();
            let mut words = words.skip_while(|word| !["struct", "enum"].contains(word));
            let (name, body) = (words.nth(1).expect("a name"), words.next());
            if body != Some("{}") {
                found.insert(name.to_owned());
            }
        }
    }
}

#[test]
fn every_name_stays_as_others_know_it() {
    let roots: &[fn(&RefCell<Names>)] = &[
        note::<TokenCreateRequest>,
        note::<TokenCreateResponse>,
        note::<ClusterInfoResponse>,
        note::<ConfigSetRequest>,
        note::<ConfigSetResponse>,
        note::<NodeUpdateRequest>,
        note::<NodeUpdateResponse>,
        note::<NodeRolesRequest>,
        note::<NodeRolesResponse>,
        note::<KeyAddRequest>,
        note::<KeyAddResponse>,
        note::<KeyRevokeRequest>,
        note::<KeyRevokeResponse>,
        note::<TokenRevokeRequest>,
        note::<TokenRevokeResponse>,
        note::<ShardRebalanceRequest>,
        note::<ShardRebalanceResponse>,
        note::<NodeDrainRequest>,
        note::<NodeDrainResponse>,
        note::<NodeUndrainRequest>,
        note::<NodeUndrainResponse>,
        note::<NodeBlockRequest>,
        note::<NodeBlockResponse>,
        note::<NodeUnblockRequest>,
        note::<NodeUnblockResponse>,
        note::<NodeRemoveRequest>,
        note::<NodeRemoveResponse>,
        note::<NodePromoteRequest>,
        note::<NodePromoteResponse>,
        note::<NodeDemoteRequest>,
        note::<NodeDemoteResponse>,
        note::<ClusterCancelVotersRequest>,
        note::<ClusterCancelVotersResponse>,
        note::<ClusterAdmitClientsRequest>,
        note::<ClusterAdmitClientsResponse>,
        note::<ClusterUpgradeFinalizeRequest>,
        note::<ClusterUpgradeFinalizeResponse>,
        note::<NodeListRequest>,
        note::<NodeListResponse>,
        note::<TokenListRequest>,
        note::<TokenListResponse>,
        note::<KeyListRequest>,
        note::<KeyListResponse>,
        note::<ShardListRequest>,
        note::<ShardListResponse>,
        note::<ShardConfirmStopRequest>,
        note::<ShardConfirmStopResponse>,
        note::<ShardAbandonEpochRequest>,
        note::<ShardAbandonEpochResponse>,
        note::<ShardForceEndRequest>,
        note::<ShardForceEndResponse>,
        note::<ShardForceEndPlanRequest>,
        note::<ShardForceEndPlanResponse>,
        note::<ShardInfoRequest>,
        note::<ShardInfoResponse>,
        note::<QueueInfoRequest>,
        note::<QueueInfoResponse>,
        note::<QueueListRequest>,
        note::<QueueListResponse>,
        note::<PublishReply>,
        note::<ErrorEnvelope>,
        note::<PublishInfoResponse>,
        note::<ReadRequestPayload>,
        note::<WireServerInfo>,
        note::<ConnectInfo>,
    ];
    let found = RefCell::new(Names::new());
    for root in roots {
        root(&found);
    }
    let (found, known) = (found.into_inner(), known());
    let pairs = |names: &Names| -> BTreeSet<(String, String)> {
        let pair = |(of, names): (&String, &BTreeSet<String>)| {
            let names = names.clone().into_iter();
            names.map(|name| (of.clone(), name)).collect::<Vec<_>>()
        };
        names.iter().flat_map(pair).collect()
    };
    let (now, before) = (pairs(&found), pairs(&known));
    let gone: Vec<_> = before.difference(&now).collect();
    assert!(
        gone.is_empty(),
        "programs, nodes and scripts of others know these names, and they are gone: {gone:?}"
    );
    let new: Vec<_> = now.difference(&before).collect();
    assert!(
        new.is_empty(),
        "these names are new and have to stay from now on, so they go into the list: {new:?}"
    );

    let mut in_use = BTreeSet::new();
    let sources = concat!(env!("CARGO_MANIFEST_DIR"), "/src");
    in_sources(Path::new(sources), &mut in_use);
    let listed: BTreeSet<_> = known.into_keys().collect();
    let forgotten: Vec<_> = in_use.difference(&listed).collect();
    assert!(
        forgotten.is_empty(),
        "nothing holds the names of these types: {forgotten:?}"
    );
}
