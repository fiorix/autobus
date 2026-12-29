//! In-memory scripted stub [`Backend`] shared by integration, CLI and
//! interoperability tests (never compiled into the product binary).

#![allow(dead_code)]

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use autobus_core::hash::shard_of;
use autobus_core::id::{
    ClientKey, ClusterId, Epoch, EpochKey, GenerationId, Incarnation, NodeId, NodeKey, Offset,
    Permissions, ReplicaId, Roles, ShardId, Slot,
};
use autobus_core::ingress::{
    AdminError, Backend, Gap, GapKind, GapReason, Holding, NotReady, Publish, PublishAck,
    PublishError, PublishInfo, QueueEntry, QueueInfo, QueuePage, ReadBatch, ReadError, ReadItem,
    ReadRequest, ReadStart, ServerInfo,
};
use autobus_core::metrics::Page;
use autobus_core::position::{Cursor, Position};
use autobus_core::queue::QueueName;
use autobus_core::range::{LossRange, OffsetRange, intersect, retained, union};
use autobus_core::record::{Record, RecordFields};
use autobus_core::registry::{
    Abandoned, Applied, ClusterView, Command, Concern, Decision, EpochView, ForcedLoss, KeyAuthor,
    KeyView, Location, MAX_KEY_NAME, NodeChange, NodeState, NodeView, Outcome, Phase, Rebalance,
    RegistryView, Rejected, Settings, ShardView, StopEvidence, TokenView, VoterChange, keeps_seat,
};
use autobus_nats::batch::compare_within_generation;
use autobus_nats::read_item_wire_bytes;
use autobus_nats::{IngressHandle, MAX_OPERATOR_REASON_BYTES};
use bytes::Bytes;
use tokio::sync::Notify;

/// Returns a plain active, up, booted, compared [`NodeView`] for tests.
pub fn plain_node(id: u64) -> NodeView {
    NodeView {
        replica: ReplicaId(id as u32),
        rebind: None,
        key: NodeKey([id as u8; 32]),
        url: format!("ws://127.0.0.1:{}", 7000 + id),
        zone: None,
        roles: Roles::ALL,
        weight: 1,
        state: NodeState::Active,
        changed: Slot(1),
        full: false,
        up: true,
        boot: Some(Slot(1)),
        binary: None,
        stopped: false,
        compared: true,
        suspected_by: BTreeMap::new(),
        banned: Vec::new(),
    }
}

/// Returns a plain open [`EpochView`] for tests.
pub fn plain_epoch(key: EpochKey, sequencer: Incarnation, replicas: Vec<Incarnation>) -> EpochView {
    let durable = vec![Offset::ZERO; replicas.len()];
    EpochView {
        key,
        sequencer,
        replicas,
        dedup_window_ms: 120_000,
        created: Slot(1),
        floor: Offset::ZERO,
        superseded: None,
        phase: Phase::Open,
        last_transition_ms: 0,
        fenced: Vec::new(),
        committed_prefix: Offset::ZERO,
        durable,
        decision: None,
        stopped: false,
        recovered: None,
        locations: Vec::new(),
        lacking: Vec::new(),
        evidence: Arc::default(),
    }
}

#[derive(Clone, Debug)]
pub struct ScriptedPublish {
    pub result: Result<PublishAck, PublishError>,
    pub delay: Duration,
}

#[derive(Clone, Debug)]
struct StoredEntry {
    queue: Option<QueueName>,
    item: ReadItem,
}

struct StubState {
    server_info: ServerInfo,
    generation: GenerationId,
    generation_order: Vec<GenerationId>,
    epoch: Option<Epoch>,
    next_offset: u64,
    dedup_window_ms: u64,
    shard_ready: bool,
    id_ready: bool,
    admission_budget_ms: u64,
    keys: HashMap<ClientKey, Permissions>,
    entries: Vec<StoredEntry>,
    dedup: HashMap<(String, Bytes), PublishAck>,
    publish_scripts: VecDeque<ScriptedPublish>,
    publish_info_scripts: VecDeque<Result<PublishInfo, PublishError>>,
    read_scripts: VecDeque<Result<ReadBatch, ReadError>>,
    sticky_publish_err: Option<PublishError>,
    sticky_read_err: Option<ReadError>,
    payload_publish_scripts: HashMap<Bytes, VecDeque<PublishError>>,
    payload_hold_until_scripts_done: HashSet<Bytes>,
    registry_view: Option<Arc<RegistryView>>,
    /// Until a test says what the registry has, or that it has nothing.
    has_own_view: bool,
    admin_scripts: VecDeque<Result<Outcome, AdminError>>,
    admin_log: Vec<(ClientKey, Command)>,
    rehearse_scripts: VecDeque<Result<Outcome, AdminError>>,
    rehearse_log: Vec<(ClientKey, Command)>,
    admin_results: HashMap<(ClientKey, [u8; 16]), (Command, Applied)>,
    read_log: Vec<ReadRequest>,
    queue_info_scripts: VecDeque<Result<QueueInfo, ReadError>>,
    queues_scripts: VecDeque<Result<QueuePage, ReadError>>,
    queue_info_log: Vec<(QueueName, Option<Cursor>)>,
    queues_log: Vec<(Option<QueueName>, u32)>,
    who_has_scripts: VecDeque<Result<Vec<Holding>, NotReady>>,
    who_has_after_views: VecDeque<Arc<RegistryView>>,
    who_has_log: Vec<(EpochKey, OffsetRange)>,
    release_cap: Option<Cursor>,
    last_epoch: Epoch,
    epochs_by_answer: u32,
    refuses_looks: bool,
    next_timestamp_ms: u64,
}

/// What the registry of a node says that serves the reads and publishes of
/// `state`, for tests that set no view: one shard, which goes on in a second
/// epoch while a release cap stands for the end of the one before.
fn view_of(state: &StubState) -> RegistryView {
    let boot = |node| Incarnation {
        generation: state.generation,
        node: NodeId(node),
        boot_slot: Slot(node),
    };
    let of = |epoch: Epoch, phase| {
        let key = EpochKey {
            generation: state.generation,
            shard: ShardId(0),
            epoch,
        };
        Arc::new(EpochView {
            phase,
            ..plain_epoch(key, boot(1), vec![boot(1)])
        })
    };
    let last = state.last_epoch;
    let epochs = match state.release_cap {
        Some(_) => vec![
            of(last, Phase::Closing),
            of(Epoch::new(last.get() + 1).expect("one more"), Phase::Open),
        ],
        None if state.epoch.is_none() => vec![of(last, Phase::Recovered)],
        None => vec![of(last, Phase::Open)],
    };
    let current = epochs.last().filter(|epoch| epoch.phase == Phase::Open);
    let keys = state.keys.iter().map(|(key, permissions)| {
        let view = KeyView {
            permissions: *permissions,
            name: None,
            by: None,
            changed: Slot(1),
        };
        (*key, view)
    });
    RegistryView {
        applied: Slot(1),
        time_ms: state.next_timestamp_ms,
        tick_seq: 1,
        cluster: Arc::new(ClusterView {
            cluster_id: state.server_info.cluster_id,
            cluster_version: 1,
            generations: state.generation_order.clone(),
            begins: state.generation_order.iter().map(|_| Slot(0)).collect(),
            destroyed: BTreeSet::new(),
            admins_only: false,
            shard_count: 1,
            max_payload: state.server_info.max_payload,
            max_dedup_window_ms: state.dedup_window_ms,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(1)],
            elected: Slot(0),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new([(NodeId(1), plain_node(1))].into()),
        keys: Arc::new(keys.collect()),
        tokens: Arc::default(),
        shards: vec![Arc::new(ShardView {
            shard: ShardId(0),
            current: current.map(|epoch| epoch.key),
            high_water: epochs.last().map(|epoch| epoch.key.epoch),
            epochs,
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: Some(Slot(1)),
            write_cap: None,
            id_hold: None,
        })],
    }
}

struct QueuesCancelHook {
    entered: Arc<Notify>,
    dropped: Arc<AtomicBool>,
    drop_notify: Arc<Notify>,
}

#[derive(Clone)]
pub enum MetricsBehavior {
    NotReady,
    Page(Page),
    Hang,
    Hold {
        entered: Arc<AtomicUsize>,
        entered_notify: Arc<Notify>,
        release: Arc<Notify>,
        released: Arc<AtomicBool>,
        page: Page,
    },
}

struct DropFlag {
    dropped: Arc<AtomicBool>,
    drop_notify: Arc<Notify>,
}

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.dropped.store(true, AtomicOrdering::Release);
        self.drop_notify.notify_waiters();
    }
}

/// Configurable in-memory backend for testing `autobus-nats` and the `autobus`
/// CLI end to end.
pub struct StubBackend {
    ready: AtomicBool,
    authorize_not_ready: AtomicBool,
    authorize_hold: AtomicBool,
    authorize_entered: Notify,
    authorize_release: Notify,
    authorize_entered_count: AtomicUsize,
    budget_by_encoded_len: AtomicBool,
    state: Mutex<StubState>,
    notify: Notify,
    read_waiting: Notify,
    script_notify: Notify,
    read_wait_count: AtomicUsize,
    publish_delay: Mutex<Duration>,
    admin_delay: Mutex<Duration>,
    rehearse_delay: Mutex<Duration>,
    finalize_voters_on_apply: AtomicBool,
    accept_then_err: Mutex<VecDeque<PublishError>>,
    accept_then_delay: Mutex<VecDeque<Duration>>,
    admin_apply_then_err: Mutex<VecDeque<AdminError>>,
    admin_apply_then_close: Mutex<VecDeque<IngressHandle>>,
    admin_apply_then_revoke: Mutex<VecDeque<IngressHandle>>,
    queues_cancel_hook: Mutex<Option<QueuesCancelHook>>,
    metrics_behavior: Mutex<MetricsBehavior>,
}

impl StubBackend {
    pub fn new(cluster_id: ClusterId, generation: GenerationId) -> Arc<Self> {
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(1_700_000_000_000, |d| d.as_millis() as u64);
        Arc::new(Self {
            ready: AtomicBool::new(true),
            authorize_not_ready: AtomicBool::new(false),
            authorize_hold: AtomicBool::new(false),
            authorize_entered: Notify::new(),
            authorize_release: Notify::new(),
            authorize_entered_count: AtomicUsize::new(0),
            budget_by_encoded_len: AtomicBool::new(false),
            state: Mutex::new(StubState {
                server_info: ServerInfo {
                    server_id: "node-1".into(),
                    server_name: "stub-node-1".into(),
                    version: "0.1.0-test".into(),
                    cluster_id,
                    max_payload: 1024 * 1024,
                    connect_urls: Vec::new(),
                },
                generation,
                generation_order: vec![generation],
                epoch: Some(Epoch::FIRST),
                next_offset: 1,
                dedup_window_ms: 120_000,
                shard_ready: true,
                id_ready: true,
                admission_budget_ms: 100,
                keys: HashMap::new(),
                entries: Vec::new(),
                dedup: HashMap::new(),
                publish_scripts: VecDeque::new(),
                publish_info_scripts: VecDeque::new(),
                read_scripts: VecDeque::new(),
                sticky_publish_err: None,
                sticky_read_err: None,
                payload_publish_scripts: HashMap::new(),
                payload_hold_until_scripts_done: HashSet::new(),
                registry_view: None,
                has_own_view: true,
                admin_scripts: VecDeque::new(),
                admin_log: Vec::new(),
                rehearse_scripts: VecDeque::new(),
                rehearse_log: Vec::new(),
                admin_results: HashMap::new(),
                read_log: Vec::new(),
                queue_info_scripts: VecDeque::new(),
                queues_scripts: VecDeque::new(),
                queue_info_log: Vec::new(),
                queues_log: Vec::new(),
                who_has_scripts: VecDeque::new(),
                who_has_after_views: VecDeque::new(),
                who_has_log: Vec::new(),
                release_cap: None,
                last_epoch: Epoch::FIRST,
                epochs_by_answer: 0,
                refuses_looks: false,
                next_timestamp_ms: now_ms,
            }),
            notify: Notify::new(),
            read_waiting: Notify::new(),
            script_notify: Notify::new(),
            read_wait_count: AtomicUsize::new(0),
            publish_delay: Mutex::new(Duration::ZERO),
            admin_delay: Mutex::new(Duration::ZERO),
            rehearse_delay: Mutex::new(Duration::ZERO),
            finalize_voters_on_apply: AtomicBool::new(false),
            accept_then_err: Mutex::new(VecDeque::new()),
            accept_then_delay: Mutex::new(VecDeque::new()),
            admin_apply_then_err: Mutex::new(VecDeque::new()),
            admin_apply_then_close: Mutex::new(VecDeque::new()),
            admin_apply_then_revoke: Mutex::new(VecDeque::new()),
            queues_cancel_hook: Mutex::new(None),
            metrics_behavior: Mutex::new(MetricsBehavior::NotReady),
        })
    }

    pub fn set_metrics_behavior(&self, behavior: MetricsBehavior) {
        *self.metrics_behavior.lock().expect("metrics lock") = behavior;
    }

    /// Makes `read()` budget by `Record::encoded_len()` and count zero for
    /// gaps, matching the real shard reader contract.
    pub fn set_budget_by_encoded_len(&self, enabled: bool) {
        self.budget_by_encoded_len
            .store(enabled, AtomicOrdering::Release);
    }

    /// Delays every non-scripted `publish()` call by `delay` before appending.
    pub fn set_publish_delay(&self, delay: Duration) {
        *self.publish_delay.lock().expect("delay lock") = delay;
    }

    /// Delays every `admin()` call by `delay` before answering.
    pub fn set_admin_delay(&self, delay: Duration) {
        *self.admin_delay.lock().expect("admin delay lock") = delay;
    }

    /// Delays every `rehearse()` call by `delay` before answering.
    pub fn set_rehearse_delay(&self, delay: Duration) {
        *self.rehearse_delay.lock().expect("rehearse delay lock") = delay;
    }

    /// When true, `Command::Promote`, `Command::Demote`, and
    /// `Command::CancelVoters` immediately finalize the voter change in the
    /// stub view after applying (advancing `elected` and clearing `change`),
    /// mimicking consensus completing between a lost reply and the client's
    /// retry.
    pub fn set_finalize_voters_on_apply(&self, enabled: bool) {
        self.finalize_voters_on_apply
            .store(enabled, AtomicOrdering::Release);
    }

    /// Appends the next publish to the in-memory log and dedup table, then
    /// returns `err` to the caller (simulating a committed write whose reply
    /// was lost).
    pub fn script_accept_then_err(&self, err: PublishError) {
        self.accept_then_err
            .lock()
            .expect("accept_then_err lock")
            .push_back(err);
    }

    /// Appends the next publish to the in-memory log and dedup table, then
    /// delays its reply by `delay` (simulating a committed write whose reply
    /// times out on the client).
    pub fn script_accept_then_delay(&self, delay: Duration) {
        self.accept_then_delay
            .lock()
            .expect("accept_then_delay lock")
            .push_back(delay);
    }

    /// Holds `authorize()` calls after reading current permissions until
    /// `release_authorize()` is called.
    pub fn set_authorize_hold(&self, hold: bool) {
        self.authorize_hold.store(hold, AtomicOrdering::Release);
        if !hold {
            self.authorize_release.notify_waiters();
        }
    }

    /// Waits until at least `target` `authorize()` calls have entered the hold.
    pub async fn wait_for_authorize_entered(&self, target: usize) {
        loop {
            let notified = self.authorize_entered.notified();
            if self.authorize_entered_count.load(AtomicOrdering::Acquire) >= target {
                return;
            }
            notified.await;
        }
    }

    /// Applies the next admin command, then calls `handle.revoke_key(caller)`
    /// before returning (simulating a real node enforcing self-revocation
    /// immediately upon apply).
    pub fn script_admin_apply_then_revoke(&self, handle: IngressHandle) {
        self.admin_apply_then_revoke
            .lock()
            .expect("admin_apply_then_revoke lock")
            .push_back(handle);
    }

    /// Waits until a follow `read()` call is parked awaiting new records.
    pub async fn wait_for_read_waiting(&self) {
        let target = self.read_wait_count.load(AtomicOrdering::Acquire) + 1;
        self.wait_for_read_waits(target).await;
    }

    /// Waits until at least `target` follow `read()` calls have parked waiting.
    pub async fn wait_for_read_waits(&self, target: usize) {
        loop {
            let notified = self.read_waiting.notified();
            if self.read_wait_count.load(AtomicOrdering::Acquire) >= target {
                return;
            }
            notified.await;
        }
    }

    /// Waits until `queue` has at least `target` stored records.
    pub async fn wait_for_record_count(&self, queue: &str, target: usize, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            let notified = self.notify.notified();
            if self.record_count(queue) >= target {
                return;
            }
            let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
            if rem.is_zero() {
                return;
            }
            let _ = tokio::time::timeout(rem, notified).await;
        }
    }

    pub fn set_ready(&self, ready: bool) {
        self.ready.store(ready, AtomicOrdering::Release);
    }

    pub fn set_authorize_not_ready(&self, not_ready: bool) {
        self.authorize_not_ready
            .store(not_ready, AtomicOrdering::Release);
    }

    pub fn set_connect_urls(&self, urls: Vec<String>) {
        self.state
            .lock()
            .expect("stub lock")
            .server_info
            .connect_urls = urls;
    }

    pub fn set_max_payload(&self, max_payload: u32) {
        self.state
            .lock()
            .expect("stub lock")
            .server_info
            .max_payload = max_payload;
    }

    pub fn grant_key(&self, key: ClientKey, perms: Permissions) {
        self.state
            .lock()
            .expect("stub lock")
            .keys
            .insert(key, perms);
    }

    pub fn revoke_key(&self, key: ClientKey) {
        self.state.lock().expect("stub lock").keys.remove(&key);
    }

    pub fn set_epoch(&self, epoch: Option<Epoch>, next_offset: u64) {
        let mut s = self.state.lock().expect("stub lock");
        s.epoch = epoch;
        s.last_epoch = epoch.unwrap_or(s.last_epoch);
        s.next_offset = next_offset;
    }

    pub fn set_dedup_window_ms(&self, ms: u64) {
        self.state.lock().expect("stub lock").dedup_window_ms = ms;
    }

    pub fn set_generation(&self, generation: GenerationId, emit_recovery_gap: bool) {
        let mut s = self.state.lock().expect("stub lock");
        if emit_recovery_gap && s.generation != generation {
            s.entries.push(StoredEntry {
                queue: None,
                item: ReadItem::Gap(Gap {
                    kind: GapKind::Loss,
                    next_after: Cursor::GenerationStart(generation),
                    reason: Some(GapReason::ClusterRecovery),
                }),
            });
        }
        if !s.generation_order.contains(&generation) {
            s.generation_order.push(generation);
        }
        s.generation = generation;
        s.epoch = Some(Epoch::FIRST);
        s.next_offset = 1;
        drop(s);
        self.notify.notify_waiters();
    }

    pub fn push_gap(&self, queue: Option<QueueName>, gap: Gap) {
        let mut s = self.state.lock().expect("stub lock");
        s.entries.push(StoredEntry {
            queue,
            item: ReadItem::Gap(gap),
        });
        drop(s);
        self.notify.notify_waiters();
    }

    pub fn push_record_explicit(
        &self,
        queue: QueueName,
        position: Position,
        timestamp_ms: u64,
        msg_id: Option<Bytes>,
        headers: Bytes,
        payload: Bytes,
    ) {
        let record = Record::new(RecordFields {
            position,
            queue: queue.clone(),
            timestamp_ms,
            msg_id,
            headers,
            payload,
        });
        let mut s = self.state.lock().expect("stub lock");
        if !s.generation_order.contains(&position.generation()) {
            s.generation_order.push(position.generation());
        }
        s.entries.push(StoredEntry {
            queue: Some(queue),
            item: ReadItem::Record(record),
        });
        drop(s);
        self.notify.notify_waiters();
    }

    pub fn script_publish(&self, result: Result<PublishAck, PublishError>) {
        self.state
            .lock()
            .expect("stub lock")
            .publish_scripts
            .push_back(ScriptedPublish {
                result,
                delay: Duration::ZERO,
            });
    }

    pub fn script_publish_delayed(
        &self,
        result: Result<PublishAck, PublishError>,
        delay: Duration,
    ) {
        self.state
            .lock()
            .expect("stub lock")
            .publish_scripts
            .push_back(ScriptedPublish { result, delay });
    }

    pub fn script_publish_info(&self, result: Result<PublishInfo, PublishError>) {
        self.state
            .lock()
            .expect("stub lock")
            .publish_info_scripts
            .push_back(result);
    }

    pub fn script_read(&self, result: Result<ReadBatch, ReadError>) {
        self.state
            .lock()
            .expect("stub lock")
            .read_scripts
            .push_back(result);
    }

    pub fn script_queue_info(&self, result: Result<QueueInfo, ReadError>) {
        self.state
            .lock()
            .expect("stub lock")
            .queue_info_scripts
            .push_back(result);
    }

    pub fn script_queues(&self, result: Result<QueuePage, ReadError>) {
        self.state
            .lock()
            .expect("stub lock")
            .queues_scripts
            .push_back(result);
    }

    pub fn queue_info_log(&self) -> Vec<(QueueName, Option<Cursor>)> {
        self.state.lock().expect("stub lock").queue_info_log.clone()
    }

    pub fn queues_log(&self) -> Vec<(Option<QueueName>, u32)> {
        self.state.lock().expect("stub lock").queues_log.clone()
    }

    /// Parks the next `Backend::queues` call forever with a drop guard so tests
    /// can prove that client disconnect drops the in-flight backend future.
    pub fn arm_queues_cancel_hook(&self) -> (Arc<Notify>, Arc<AtomicBool>, Arc<Notify>) {
        let entered = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicBool::new(false));
        let drop_notify = Arc::new(Notify::new());
        *self.queues_cancel_hook.lock().expect("cancel hook lock") = Some(QueuesCancelHook {
            entered: Arc::clone(&entered),
            dropped: Arc::clone(&dropped),
            drop_notify: Arc::clone(&drop_notify),
        });
        (entered, dropped, drop_notify)
    }

    pub fn set_sticky_publish_error(&self, err: Option<PublishError>) {
        self.state.lock().expect("stub lock").sticky_publish_err = err;
    }

    pub fn set_sticky_read_error(&self, err: Option<ReadError>) {
        self.state.lock().expect("stub lock").sticky_read_err = err;
    }

    /// Scripts an error specifically for publishes whose payload equals
    /// `payload`, consumed in FIFO order for that payload.
    pub fn script_publish_for_payload(&self, payload: &[u8], err: PublishError) {
        self.state
            .lock()
            .expect("stub lock")
            .payload_publish_scripts
            .entry(Bytes::copy_from_slice(payload))
            .or_default()
            .push_back(err);
    }

    /// Holds publishes whose payload equals `payload` until every
    /// `payload_publish_scripts` entry has been consumed, keeping the publish
    /// in flight across sibling failures without clock races.
    pub fn hold_payload_until_scripts_done(&self, payload: &[u8]) {
        self.state
            .lock()
            .expect("stub lock")
            .payload_hold_until_scripts_done
            .insert(Bytes::copy_from_slice(payload));
    }

    pub fn set_registry_view(&self, view: Option<Arc<RegistryView>>) {
        let mut state = self.state.lock().expect("stub lock");
        state.registry_view = view;
        state.has_own_view = false;
    }

    pub fn registry_view_snapshot(&self) -> Option<Arc<RegistryView>> {
        self.state.lock().expect("stub lock").registry_view.clone()
    }

    pub fn script_admin(&self, result: Result<Outcome, AdminError>) {
        self.state
            .lock()
            .expect("stub lock")
            .admin_scripts
            .push_back(result);
    }

    pub fn script_rehearse(&self, result: Result<Outcome, AdminError>) {
        self.state
            .lock()
            .expect("stub lock")
            .rehearse_scripts
            .push_back(result);
    }

    /// Applies the next ops admin command to the stub view and then returns
    /// `err` instead of the applied outcome (simulating a lost answer after
    /// apply).
    pub fn script_admin_apply_then_err(&self, err: AdminError) {
        self.admin_apply_then_err
            .lock()
            .expect("admin_apply_then_err lock")
            .push_back(err);
    }

    /// Applies the next ops admin command to the stub view, drops all active
    /// client connections via `handle.close_all_clients()`, and stalls before
    /// answering so the caller observes a real disconnect after apply.
    pub fn script_admin_apply_then_close(&self, handle: IngressHandle) {
        self.admin_apply_then_close
            .lock()
            .expect("admin_apply_then_close lock")
            .push_back(handle);
    }

    pub fn recorded_rehearse_commands(&self) -> Vec<(ClientKey, Command)> {
        self.state.lock().expect("stub lock").rehearse_log.clone()
    }

    pub fn clear_rehearse_commands(&self) {
        self.state.lock().expect("stub lock").rehearse_log.clear();
    }

    pub fn recorded_admin_commands(&self) -> Vec<(ClientKey, Command)> {
        self.state.lock().expect("stub lock").admin_log.clone()
    }

    pub fn clear_admin_commands(&self) {
        self.state.lock().expect("stub lock").admin_log.clear();
    }

    pub fn script_who_has(&self, result: Result<Vec<Holding>, NotReady>) {
        self.state
            .lock()
            .expect("stub lock")
            .who_has_scripts
            .push_back(result);
    }

    pub fn script_who_has_view_after(&self, view: Arc<RegistryView>) {
        self.state
            .lock()
            .expect("stub lock")
            .who_has_after_views
            .push_back(view);
    }

    pub fn recorded_who_has(&self) -> Vec<(EpochKey, OffsetRange)> {
        self.state.lock().expect("stub lock").who_has_log.clone()
    }

    pub fn clear_who_has(&self) {
        let mut s = self.state.lock().expect("stub lock");
        s.who_has_log.clear();
        s.who_has_scripts.clear();
        s.who_has_after_views.clear();
    }

    pub fn clear_scripts(&self) {
        let mut s = self.state.lock().expect("stub lock");
        s.publish_scripts.clear();
        s.publish_info_scripts.clear();
        s.read_scripts.clear();
        s.sticky_publish_err = None;
        s.sticky_read_err = None;
        s.payload_publish_scripts.clear();
        s.payload_hold_until_scripts_done.clear();
        s.admin_scripts.clear();
        s.rehearse_scripts.clear();
        drop(s);
        self.script_notify.notify_waiters();
        self.accept_then_err
            .lock()
            .expect("accept_then_err lock")
            .clear();
        self.accept_then_delay
            .lock()
            .expect("accept_then_delay lock")
            .clear();
        self.admin_apply_then_err
            .lock()
            .expect("admin_apply_then_err lock")
            .clear();
        self.admin_apply_then_close
            .lock()
            .expect("admin_apply_then_close lock")
            .clear();
    }

    pub fn recorded_reads(&self) -> Vec<ReadRequest> {
        self.state.lock().expect("stub lock").read_log.clone()
    }

    pub fn clear_read_log(&self) {
        self.state.lock().expect("stub lock").read_log.clear();
    }

    /// Bounds the highest cursor this stub will release (simulating an
    /// unresolved epoch boundary ahead of newer entries).
    pub fn set_release_cap(&self, cap: Option<Cursor>) {
        self.state.lock().expect("stub lock").release_cap = cap;
        self.notify.notify_waiters();
    }

    /// Has one more epoch begin before each of the next `answers` about the
    /// registry, with all before it recovered, and nothing held back any more.
    /// Where none is open, that one is over by then as well.
    pub fn begin_epochs_by_answer(&self, answers: u32) {
        self.state.lock().expect("stub lock").epochs_by_answer = answers;
    }

    /// Has the node serve reads, but not say what the registry has.
    pub fn refuse_looks(&self, refuses: bool) {
        self.state.lock().expect("stub lock").refuses_looks = refuses;
    }

    pub fn record_count(&self, queue: &str) -> usize {
        self.state
            .lock()
            .expect("stub lock")
            .entries
            .iter()
            .filter(|e| matches!(&e.item, ReadItem::Record(r) if r.queue().as_str() == queue))
            .count()
    }

    pub fn records_for(&self, queue: &str) -> Vec<Record> {
        self.state
            .lock()
            .expect("stub lock")
            .entries
            .iter()
            .filter_map(|e| match &e.item {
                ReadItem::Record(r) if r.queue().as_str() == queue => Some(r.clone()),
                _ => None,
            })
            .collect()
    }

    fn try_read_once(&self, request: &ReadRequest) -> Result<Option<ReadBatch>, ReadError> {
        let mut s = self.state.lock().expect("stub lock");
        if let Some(sticky) = s.sticky_read_err {
            return Err(sticky);
        }
        if let Some(scripted) = s.read_scripts.pop_front() {
            return scripted.map(Some);
        }

        let active_gen = s.generation;
        let gen_order = s.generation_order.clone();

        let item_cursor = |item: &ReadItem| -> Cursor {
            match item {
                ReadItem::Record(r) => r.position().cursor(),
                ReadItem::Gap(g) => g.next_after,
            }
        };

        let compare_cursors = |a: Cursor, b: Cursor| -> Option<Ordering> {
            let ga = gen_order.iter().position(|g| *g == a.generation())?;
            let gb = gen_order.iter().position(|g| *g == b.generation())?;
            if ga != gb {
                return Some(ga.cmp(&gb));
            }
            compare_within_generation(a, b)
        };

        // Determine tip watermark across the shard, respecting any unresolved
        // release cap.
        let release_cap = s.release_cap;
        let is_released = |c: Cursor| -> bool {
            match release_cap {
                None => true,
                Some(cap) => matches!(
                    compare_cursors(c, cap),
                    Some(Ordering::Less | Ordering::Equal)
                ),
            }
        };
        let tip_cursor = s
            .entries
            .iter()
            .rev()
            .map(|e| item_cursor(&e.item))
            .find(|c| is_released(*c))
            .unwrap_or(Cursor::GenerationStart(active_gen));

        match request.start {
            ReadStart::Tail => {
                return Ok(Some(ReadBatch {
                    items: Vec::new(),
                    next_after: tip_cursor,
                }));
            }
            ReadStart::After(cursor) => {
                if !gen_order.contains(&cursor.generation()) {
                    return Err(ReadError::HistoryUnavailable);
                }
            }
            ReadStart::Oldest | ReadStart::Time(_) => {}
        }

        let mut items = Vec::new();
        let mut bytes_used: u64 = 0;
        let mut watermark = match request.start {
            ReadStart::After(c) => c,
            ReadStart::Oldest | ReadStart::Time(_) | ReadStart::Tail => {
                Cursor::GenerationStart(active_gen)
            }
        };

        for entry in &s.entries {
            let c = item_cursor(&entry.item);
            if !is_released(c) {
                break;
            }

            let after_start = match request.start {
                ReadStart::Oldest => true,
                ReadStart::After(after) => {
                    matches!(compare_cursors(after, c), Some(Ordering::Less))
                }
                ReadStart::Time(start_ms) => match &entry.item {
                    ReadItem::Record(r) => r.timestamp_ms() >= start_ms,
                    ReadItem::Gap(_) => true,
                },
                ReadStart::Tail => false,
            };
            if !after_start {
                continue;
            }

            let matches_queue = match &entry.queue {
                None => true,
                Some(q) => q == &request.queue,
            };

            if !matches_queue {
                // Watermark may step past records of other queues only if we
                // haven't stopped early due to count/byte limits.
                if items.len() < request.max_items as usize {
                    watermark = c;
                }
                continue;
            }

            let item_bytes = if self.budget_by_encoded_len.load(AtomicOrdering::Acquire) {
                match &entry.item {
                    ReadItem::Record(r) => r.encoded_len() as u64,
                    ReadItem::Gap(_) => 0,
                }
            } else {
                read_item_wire_bytes(&entry.item)
            };
            if items.is_empty() && item_bytes > request.max_bytes {
                return Err(ReadError::TooLarge {
                    required: item_bytes,
                });
            }
            if items.len() >= request.max_items as usize
                || bytes_used.saturating_add(item_bytes) > request.max_bytes
            {
                break;
            }

            bytes_used = bytes_used.saturating_add(item_bytes);
            items.push(entry.item.clone());
            watermark = c;
        }

        if items.is_empty() {
            if matches!(request.start, ReadStart::Time(_)) {
                watermark = tip_cursor;
            }
            if request.wait_ms > 0 {
                return Ok(None);
            }
        }

        Ok(Some(ReadBatch {
            items,
            next_after: watermark,
        }))
    }
}

impl Backend for StubBackend {
    fn server_info(&self) -> ServerInfo {
        self.state.lock().expect("stub lock").server_info.clone()
    }

    fn is_ready(&self) -> bool {
        self.ready.load(AtomicOrdering::Acquire)
    }

    async fn authorize(&self, key: ClientKey) -> Result<Permissions, NotReady> {
        if self.authorize_not_ready.load(AtomicOrdering::Acquire) || !self.is_ready() {
            return Err(NotReady);
        }
        let (perms, admins_only) = {
            let s = self.state.lock().expect("stub lock");
            let perms = s.keys.get(&key).copied().unwrap_or(Permissions::NONE);
            let admins_only = s
                .registry_view
                .as_ref()
                .is_some_and(|v| v.cluster.admins_only);
            (perms, admins_only)
        };
        if admins_only && !perms.contains(Permissions::ADMIN) {
            return Err(NotReady);
        }
        if self.authorize_hold.load(AtomicOrdering::Acquire) {
            self.authorize_entered_count
                .fetch_add(1, AtomicOrdering::AcqRel);
            self.authorize_entered.notify_waiters();
            loop {
                let notified = self.authorize_release.notified();
                if !self.authorize_hold.load(AtomicOrdering::Acquire) {
                    break;
                }
                notified.await;
            }
        }
        Ok(perms)
    }

    async fn publish(&self, publish: Publish) -> Result<PublishAck, PublishError> {
        let (sticky_err, payload_err, notify_scripts, hold_for_scripts) = {
            let mut s = self.state.lock().expect("stub lock");
            let sticky = s.sticky_publish_err;
            let mut p_err = None;
            if let Some(q) = s.payload_publish_scripts.get_mut(&publish.payload) {
                p_err = q.pop_front();
                if q.is_empty() {
                    s.payload_publish_scripts.remove(&publish.payload);
                }
            }
            let all_done = p_err.is_some() && s.payload_publish_scripts.is_empty();
            let hold = s.payload_hold_until_scripts_done.contains(&publish.payload);
            (sticky, p_err, all_done, hold)
        };
        if notify_scripts {
            self.script_notify.notify_waiters();
        }
        if let Some(err) = sticky_err {
            return Err(err);
        }
        if let Some(err) = payload_err {
            return Err(err);
        }
        if hold_for_scripts {
            loop {
                let notified = self.script_notify.notified();
                let remaining = !self
                    .state
                    .lock()
                    .expect("stub lock")
                    .payload_publish_scripts
                    .is_empty();
                if !remaining {
                    break;
                }
                let _ = tokio::time::timeout(Duration::from_secs(5), notified).await;
            }
            // Brief yield so the failing sibling completes its own reply path
            // before this in-flight sibling returns its ack.
            tokio::time::sleep(Duration::from_millis(30)).await;
        }

        let scripted = self
            .state
            .lock()
            .expect("stub lock")
            .publish_scripts
            .pop_front();
        if let Some(script) = scripted {
            if !script.delay.is_zero() {
                tokio::time::sleep(script.delay).await;
            }
            return script.result;
        }

        let delay = *self.publish_delay.lock().expect("delay lock");
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }

        let ack = {
            let mut s = self.state.lock().expect("stub lock");
            if let Some(expected_gen) = publish.expected_generation
                && expected_gen != s.generation
            {
                return Err(PublishError::GenerationChanged {
                    active: s.generation,
                });
            }
            if let Some(min_dedup) = publish.min_dedup_ms
                && s.dedup_window_ms < min_dedup
            {
                return Err(PublishError::DedupWindowTooShort {
                    effective_ms: s.dedup_window_ms,
                });
            }
            if !s.shard_ready {
                return Err(PublishError::ShardUnavailable);
            }
            if publish.msg_id.is_some() && !s.id_ready {
                return Err(PublishError::IdNotReady);
            }
            let Some(epoch) = s.epoch else {
                return Err(PublishError::ShardUnavailable);
            };

            if let Some(ref msg_id) = publish.msg_id {
                let dedup_key = (publish.queue.as_str().to_owned(), msg_id.clone());
                if let Some(existing) = s.dedup.get(&dedup_key).copied() {
                    return Ok(PublishAck {
                        duplicate: true,
                        ..existing
                    });
                }
            }

            let offset = Offset::new(s.next_offset).ok_or(PublishError::CapacityExhausted)?;
            let position = Position::new(s.generation, epoch, offset)
                .ok_or(PublishError::CapacityExhausted)?;
            s.next_offset += 1;

            let ts = s.next_timestamp_ms;
            s.next_timestamp_ms += 1;

            let shard: ShardId = shard_of(&publish.queue, 256);
            let record = Record::new(RecordFields {
                position,
                queue: publish.queue.clone(),
                timestamp_ms: ts,
                msg_id: publish.msg_id.clone(),
                headers: publish.headers,
                payload: publish.payload,
            });
            s.entries.push(StoredEntry {
                queue: Some(publish.queue.clone()),
                item: ReadItem::Record(record),
            });

            let ack = PublishAck {
                shard,
                position,
                duplicate: false,
            };
            if let Some(msg_id) = publish.msg_id {
                s.dedup
                    .insert((publish.queue.as_str().to_owned(), msg_id), ack);
            }
            ack
        };
        self.notify.notify_waiters();
        let after_delay = self
            .accept_then_delay
            .lock()
            .expect("accept_then_delay lock")
            .pop_front();
        if let Some(after_delay) = after_delay {
            tokio::time::sleep(after_delay).await;
        }
        let after_err = self
            .accept_then_err
            .lock()
            .expect("accept_then_err lock")
            .pop_front();
        if let Some(err) = after_err {
            return Err(err);
        }
        Ok(ack)
    }

    async fn publish_info(&self, queue: QueueName) -> Result<PublishInfo, PublishError> {
        let mut s = self.state.lock().expect("stub lock");
        if let Some(scripted) = s.publish_info_scripts.pop_front() {
            return scripted;
        }
        Ok(PublishInfo {
            generation: s.generation,
            shard: shard_of(&queue, 256),
            epoch: s.epoch,
            dedup_window_ms: s.dedup_window_ms,
            ready: s.shard_ready,
            id_ready: s.id_ready,
            max_payload: s.server_info.max_payload,
            admission_budget_ms: s.admission_budget_ms,
        })
    }

    async fn read(&self, request: ReadRequest) -> Result<ReadBatch, ReadError> {
        self.state
            .lock()
            .expect("stub lock")
            .read_log
            .push(request.clone());
        let deadline = tokio::time::Instant::now() + Duration::from_millis(request.wait_ms);
        loop {
            let notified = self.notify.notified();
            if let Some(batch) = self.try_read_once(&request)? {
                return Ok(batch);
            }
            self.read_wait_count.fetch_add(1, AtomicOrdering::AcqRel);
            self.read_waiting.notify_waiters();
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                let mut req_now = request;
                req_now.wait_ms = 0;
                return self.try_read_once(&req_now)?.ok_or(ReadError::Unavailable);
            }
            let _ = tokio::time::timeout(remaining, notified).await;
        }
    }

    async fn queue_info(
        &self,
        queue: QueueName,
        after: Option<Cursor>,
    ) -> Result<QueueInfo, ReadError> {
        let mut s = self.state.lock().expect("stub lock");
        s.queue_info_log.push((queue.clone(), after));
        if let Some(scripted) = s.queue_info_scripts.pop_front() {
            return scripted;
        }
        if !self.is_ready() {
            return Err(ReadError::Unavailable);
        }
        if let Some(cursor) = after
            && !s.generation_order.contains(&cursor.generation())
        {
            return Err(ReadError::HistoryUnavailable);
        }
        let gen_index = |g: GenerationId, order: &[GenerationId]| -> Option<usize> {
            order.iter().position(|x| *x == g)
        };
        let mut first: Option<Position> = None;
        let mut last: Option<Position> = None;
        let mut records: u64 = 0;
        for entry in &s.entries {
            let ReadItem::Record(rec) = &entry.item else {
                continue;
            };
            if rec.queue() != &queue {
                continue;
            }
            let pos = rec.position();
            if first.is_none() {
                first = Some(pos);
            }
            last = Some(pos);
            let include = match after {
                None => true,
                Some(cursor) => {
                    let cur_g = gen_index(cursor.generation(), &s.generation_order);
                    let pos_g = gen_index(pos.generation(), &s.generation_order);
                    match (cur_g, pos_g) {
                        (Some(cg), Some(pg)) if pg > cg => true,
                        (Some(cg), Some(pg)) if pg < cg => false,
                        (Some(_), Some(_)) => {
                            let pos_cursor = Cursor::At {
                                generation: pos.generation(),
                                epoch: pos.epoch(),
                                offset: pos.offset(),
                            };
                            compare_within_generation(pos_cursor, cursor) == Some(Ordering::Greater)
                        }
                        _ => false,
                    }
                }
            };
            if include {
                records = records.saturating_add(1);
            }
        }
        Ok(QueueInfo {
            first,
            last,
            records,
            uncounted: 0,
        })
    }

    async fn queues(
        &self,
        after: Option<QueueName>,
        max_items: u32,
    ) -> Result<QueuePage, ReadError> {
        {
            let mut s = self.state.lock().expect("stub lock");
            s.queues_log.push((after.clone(), max_items));
        }
        let hook = self
            .queues_cancel_hook
            .lock()
            .expect("cancel hook lock")
            .take();
        if let Some(hook) = hook {
            let _guard = DropFlag {
                dropped: hook.dropped,
                drop_notify: hook.drop_notify,
            };
            hook.entered.notify_waiters();
            std::future::pending::<()>().await;
        }
        let mut s = self.state.lock().expect("stub lock");
        if let Some(scripted) = s.queues_scripts.pop_front() {
            return scripted;
        }
        if !self.is_ready() {
            return Err(ReadError::Unavailable);
        }
        let mut by_queue: BTreeMap<QueueName, QueueEntry> = BTreeMap::new();
        for entry in &s.entries {
            let ReadItem::Record(rec) = &entry.item else {
                continue;
            };
            let pos = rec.position();
            by_queue
                .entry(rec.queue().clone())
                .and_modify(|qe| {
                    qe.last = pos;
                    qe.records = qe.records.saturating_add(1);
                })
                .or_insert_with(|| QueueEntry {
                    queue: rec.queue().clone(),
                    first: pos,
                    last: pos,
                    records: 1,
                });
        }
        let filtered: Vec<QueueEntry> = by_queue
            .into_values()
            .filter(|qe| after.as_ref().is_none_or(|a| &qe.queue > a))
            .collect();
        let limit = max_items as usize;
        let has_more = filtered.len() > limit;
        let page_entries: Vec<QueueEntry> = filtered.into_iter().take(limit).collect();
        let next_after = if has_more {
            page_entries.last().map(|qe| qe.queue.clone())
        } else {
            None
        };
        Ok(QueuePage {
            queues: page_entries,
            next_after,
            uncounted: 0,
        })
    }

    async fn registry(&self) -> Result<Arc<RegistryView>, NotReady> {
        if !self.is_ready() {
            return Err(NotReady);
        }
        let mut state = self.state.lock().expect("stub lock");
        if state.refuses_looks {
            return Err(NotReady);
        }
        if state.epochs_by_answer > 0 {
            state.epochs_by_answer -= 1;
            state.release_cap = None;
            state.last_epoch = Epoch::new(state.last_epoch.get() + 1).expect("one more");
            state.epoch = state.epoch.map(|_| state.last_epoch);
        }
        match state.has_own_view && state.registry_view.is_none() {
            true => Ok(Arc::new(view_of(&state))),
            false => state.registry_view.clone().ok_or(NotReady),
        }
    }

    async fn admin(&self, caller: ClientKey, command: Command) -> Result<Outcome, AdminError> {
        let delay = *self.admin_delay.lock().expect("admin delay lock");
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        let mut close_handle: Option<IngressHandle> = None;
        let mut revoke_handle: Option<IngressHandle> = None;
        let result = self.admin_sync(caller, command, &mut close_handle, &mut revoke_handle);
        if let Some(handle) = revoke_handle {
            handle.revoke_key(caller);
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        if let Some(handle) = close_handle {
            handle.close_all_clients(Duration::ZERO);
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        result
    }

    async fn rehearse(&self, caller: ClientKey, command: Command) -> Result<Outcome, AdminError> {
        let delay = *self.rehearse_delay.lock().expect("rehearse delay lock");
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        self.rehearse_sync(caller, command)
    }

    async fn who_has(&self, key: EpochKey, range: OffsetRange) -> Result<Vec<Holding>, NotReady> {
        if !self.is_ready() {
            return Err(NotReady);
        }
        let mut s = self.state.lock().expect("stub lock");
        s.who_has_log.push((key, range));
        let next_view = s.who_has_after_views.pop_front();
        if let Some(scripted) = s.who_has_scripts.pop_front() {
            if let Some(view) = next_view {
                s.registry_view = Some(view);
            }
            return scripted;
        }
        let Some(view) = s.registry_view.as_ref() else {
            return Err(NotReady);
        };
        let Some(epoch) = view.epoch(key).filter(|ep| ep.decision.is_some()) else {
            if let Some(view) = next_view {
                s.registry_view = Some(view);
            }
            return Ok(Vec::new());
        };
        let nodes: BTreeSet<NodeId> = epoch
            .kept(vec![range])
            .iter()
            .flat_map(|part| epoch.may_hold(*part))
            .collect();
        let holdings = nodes
            .into_iter()
            .map(|node| {
                let up = view.nodes.get(&node).is_some_and(|n| n.up);
                Holding {
                    node,
                    has: up.then(Vec::new),
                }
            })
            .collect();
        if let Some(view) = next_view {
            s.registry_view = Some(view);
        }
        Ok(holdings)
    }

    async fn metrics(&self) -> Result<Page, NotReady> {
        let behavior = self.metrics_behavior.lock().expect("metrics lock").clone();
        match behavior {
            MetricsBehavior::NotReady => Err(NotReady),
            MetricsBehavior::Page(page) => Ok(page),
            MetricsBehavior::Hang => std::future::pending().await,
            MetricsBehavior::Hold {
                entered,
                entered_notify,
                release,
                released,
                page,
            } => {
                entered.fetch_add(1, AtomicOrdering::AcqRel);
                entered_notify.notify_waiters();
                loop {
                    let notified = release.notified();
                    if released.load(AtomicOrdering::Acquire) {
                        break;
                    }
                    notified.await;
                }
                Ok(page)
            }
        }
    }
}

impl StubBackend {
    fn admin_sync(
        &self,
        caller: ClientKey,
        command: Command,
        close_handle: &mut Option<IngressHandle>,
        revoke_handle: &mut Option<IngressHandle>,
    ) -> Result<Outcome, AdminError> {
        if !self.is_ready() {
            return Err(AdminError::NotReady);
        }
        let mut s = self.state.lock().expect("stub lock");
        s.admin_log.push((caller, command.clone()));
        if let Some(scripted) = s.admin_scripts.pop_front() {
            return scripted;
        }
        if command.admin_key() != Some(caller) {
            return Err(AdminError::NotAdmin);
        }
        match command {
            Command::StopSequencer {
                key,
                sequencer,
                evidence:
                    StopEvidence::Operator {
                        key: op_key,
                        reason,
                    },
            } => {
                let is_admin = s
                    .keys
                    .get(&op_key)
                    .copied()
                    .unwrap_or(Permissions::NONE)
                    .contains(Permissions::ADMIN);
                if let Some(ref mut view_arc) = s.registry_view {
                    let Some(shard_idx) =
                        view_arc.shards.iter().position(|sh| sh.shard == key.shard)
                    else {
                        return Ok(Err(Rejected::UnknownEpoch));
                    };
                    let Some(epoch_idx) = view_arc.shards[shard_idx]
                        .epochs
                        .iter()
                        .position(|ep| ep.key == key)
                    else {
                        return Ok(Err(Rejected::UnknownEpoch));
                    };
                    let epoch = &view_arc.shards[shard_idx].epochs[epoch_idx];
                    if epoch.phase == Phase::Open {
                        return Ok(Err(Rejected::WrongState {
                            phase: Phase::Open,
                            version: None,
                        }));
                    }
                    if epoch.sequencer != sequencer {
                        let named = epoch.sequencer.node == sequencer.node
                            || epoch.replicas.iter().any(|r| r.node == sequencer.node);
                        return Ok(Err(if named {
                            Rejected::Invalid
                        } else {
                            Rejected::NotMember {
                                node: sequencer.node,
                            }
                        }));
                    }
                    if epoch.stopped {
                        return Ok(Ok(Applied::StopSequencer));
                    }
                    if !is_admin {
                        return Ok(Err(Rejected::NotPermitted));
                    }
                    if !(1..=MAX_OPERATOR_REASON_BYTES).contains(&reason.len()) {
                        return Ok(Err(Rejected::Invalid));
                    }
                    let view = Arc::make_mut(view_arc);
                    let shard = Arc::make_mut(&mut view.shards[shard_idx]);
                    let epoch_mut = Arc::make_mut(&mut shard.epochs[epoch_idx]);
                    epoch_mut.stopped = true;
                    let ev = Arc::make_mut(&mut epoch_mut.evidence);
                    ev.stop.get_or_insert(StopEvidence::Operator {
                        key: op_key,
                        reason,
                    });
                }
                Ok(Ok(Applied::StopSequencer))
            }
            Command::ForceEnd {
                request_id,
                by,
                key,
                expect,
                range,
                reviewed,
                gone,
                answers,
                accept_loss,
                reason,
            } => {
                let is_admin = s
                    .keys
                    .get(&by)
                    .copied()
                    .unwrap_or(Permissions::NONE)
                    .contains(Permissions::ADMIN);
                if !is_admin {
                    return Ok(Err(Rejected::NotPermitted));
                }
                let mut canonical_gone = gone.clone();
                canonical_gone.sort_unstable();
                let recorded_cmd = Command::ForceEnd {
                    request_id,
                    by,
                    key,
                    expect,
                    range,
                    reviewed: reviewed.clone(),
                    gone: canonical_gone.clone(),
                    answers: answers.clone(),
                    accept_loss,
                    reason: reason.clone(),
                };
                if let Some((prev_cmd, prev_applied)) = s.admin_results.get(&(by, request_id)) {
                    if prev_cmd == &recorded_cmd {
                        return Ok(Ok(prev_applied.clone()));
                    }
                    return Ok(Err(Rejected::NonceConflict));
                }
                if !accept_loss || reason.len() > MAX_OPERATOR_REASON_BYTES {
                    return Ok(Err(Rejected::Invalid));
                }
                let mut sorted_by_node = canonical_gone.clone();
                sorted_by_node.sort_by_key(|inc| (inc.node, inc.boot_slot));
                if sorted_by_node.windows(2).any(|w| w[0].node == w[1].node) {
                    return Ok(Err(Rejected::Invalid));
                }
                let gone_nodes: BTreeSet<NodeId> = canonical_gone.iter().map(|h| h.node).collect();
                if answers
                    .iter()
                    .any(|a| gone_nodes.contains(&a.fence.member.node))
                {
                    return Ok(Err(Rejected::Invalid));
                }
                let mut applied_version = 0u32;
                let mut applied_losses = Vec::new();
                if let Some(ref mut view_arc) = s.registry_view {
                    let Some(shard_idx) =
                        view_arc.shards.iter().position(|sh| sh.shard == key.shard)
                    else {
                        return Ok(Err(Rejected::UnknownEpoch));
                    };
                    let Some(epoch_idx) = view_arc.shards[shard_idx]
                        .epochs
                        .iter()
                        .position(|ep| ep.key == key)
                    else {
                        return Ok(Err(Rejected::UnknownEpoch));
                    };
                    let epoch = &view_arc.shards[shard_idx].epochs[epoch_idx];
                    let cur_version = epoch.decision.as_ref().map(|d| d.version);
                    if !matches!(
                        epoch.phase,
                        Phase::Fenced | Phase::Decided | Phase::Recovered
                    ) || (epoch.phase, cur_version) != (expect.phase, expect.version)
                    {
                        return Ok(Err(Rejected::WrongState {
                            phase: epoch.phase,
                            version: cur_version,
                        }));
                    }
                    for holder in &canonical_gone {
                        let Some(node) = view_arc.nodes.get(&holder.node) else {
                            return Ok(Err(Rejected::UnknownNode));
                        };
                        if view_arc.incarnation(holder.node) != Some(*holder) {
                            return Ok(Err(Rejected::StaleIncarnation { current: node.boot }));
                        }
                    }

                    match (epoch.phase, range, reviewed) {
                        (Phase::Fenced, None, Some(reviewed_end)) => {
                            let derived = match view_arc.review(epoch, &gone_nodes) {
                                Ok(r) => r,
                                Err(err) => return Ok(Err(err)),
                            };
                            if (derived.end, &derived.losses)
                                != (reviewed_end.end, &reviewed_end.losses)
                            {
                                return Ok(Err(Rejected::ReviewChanged { now: derived }));
                            }
                            let all_gone: BTreeSet<NodeId> = gone_nodes
                                .union(&view_arc.cluster.destroyed)
                                .copied()
                                .collect();
                            let view = Arc::make_mut(view_arc);
                            view.applied = Slot(view.applied.0 + 1);
                            let slot = view.applied;
                            let shard = Arc::make_mut(&mut view.shards[shard_idx]);
                            let epoch_mut = Arc::make_mut(&mut shard.epochs[epoch_idx]);
                            let kept = retained(Offset::ZERO, derived.end, &derived.losses);
                            let mut sources: Vec<Location> = Vec::new();
                            for member in &epoch_mut.replicas {
                                if all_gone.contains(&member.node) {
                                    continue;
                                }
                                let Some(tail) = epoch_mut
                                    .evidence_of(member.node)
                                    .and_then(|m| m.tail.as_ref())
                                else {
                                    continue;
                                };
                                let held = union(
                                    OffsetRange::after(Offset::ZERO, tail.tail)
                                        .into_iter()
                                        .chain(tail.beyond.iter().copied())
                                        .collect(),
                                );
                                for h in held {
                                    for k in &kept {
                                        if let Some(range) = intersect(h, *k) {
                                            sources.push(Location {
                                                node: member.node,
                                                range,
                                            });
                                        }
                                    }
                                }
                            }
                            let retained_bytes = if derived.end == Offset::ZERO {
                                Some(0)
                            } else {
                                epoch_mut
                                    .replicas
                                    .iter()
                                    .filter(|m| !all_gone.contains(&m.node))
                                    .filter_map(|m| epoch_mut.evidence_of(m.node)?.tail.as_ref())
                                    .filter(|t| {
                                        t.tail >= derived.end
                                            && t.beyond.is_empty()
                                            && t.unavailable.is_empty()
                                    })
                                    .map(|t| t.retained_bytes)
                                    .max()
                            };
                            epoch_mut.phase = Phase::Decided;
                            epoch_mut.decision = Some(Decision {
                                decided_at: slot,
                                version: 0,
                                end: derived.end,
                                losses: derived.losses.clone(),
                                sources,
                                retained_bytes,
                            });
                            let ev = Arc::make_mut(&mut epoch_mut.evidence);
                            ev.forced.push(ForcedLoss {
                                slot,
                                by,
                                range: None,
                                gone: canonical_gone,
                                reason,
                            });
                            applied_version = 0;
                            applied_losses = derived.losses;
                        }
                        (Phase::Decided | Phase::Recovered, Some(loss_range), None)
                            if answers.is_empty() =>
                        {
                            if epoch.phase == Phase::Recovered && !epoch.stopped {
                                return Ok(Err(Rejected::StopRequired));
                            }
                            if loss_range.first() <= epoch.floor {
                                return Ok(Err(Rejected::Trimmed {
                                    floor: autobus_core::position::LogPoint {
                                        generation: epoch.key.generation,
                                        epoch: epoch.key.epoch,
                                        offset: epoch.floor,
                                    },
                                }));
                            }
                            let Some(decision) = epoch.decision.as_ref() else {
                                return Ok(Err(Rejected::WrongState {
                                    phase: epoch.phase,
                                    version: None,
                                }));
                            };
                            let overlaps = |loss: &LossRange| {
                                loss.first() <= loss_range.last()
                                    && loss.last().is_none_or(|last| loss_range.first() <= last)
                            };
                            if loss_range.last() > decision.end
                                || decision.losses.iter().any(overlaps)
                            {
                                return Ok(Err(Rejected::Invalid));
                            }
                            let missing: Vec<NodeId> = epoch
                                .may_hold(loss_range)
                                .into_iter()
                                .filter(|n| !gone_nodes.contains(n))
                                .collect();
                            if !missing.is_empty() {
                                return Ok(Err(Rejected::IncompleteEvidence { missing }));
                            }
                            let Some(next_version) = decision.version.checked_add(1) else {
                                return Ok(Err(Rejected::Exhausted));
                            };
                            let view = Arc::make_mut(view_arc);
                            view.applied = Slot(view.applied.0 + 1);
                            let slot = view.applied;
                            let shard = Arc::make_mut(&mut view.shards[shard_idx]);
                            let epoch_mut = Arc::make_mut(&mut shard.epochs[epoch_idx]);
                            let dec_mut = epoch_mut.decision.as_mut().expect("decision");
                            dec_mut.version = next_version;
                            dec_mut.losses.push(LossRange::bounded(loss_range));
                            dec_mut.losses.sort_unstable();
                            let stretches = retained(Offset::ZERO, dec_mut.end, &dec_mut.losses);
                            let clip_locs = |locs: &[Location]| -> Vec<Location> {
                                let mut out = Vec::new();
                                for loc in locs {
                                    for s in &stretches {
                                        let first = loc.range.first().max(s.first());
                                        let last = loc.range.last().min(s.last());
                                        if let Some(r) = OffsetRange::new(first, last) {
                                            out.push(Location {
                                                node: loc.node,
                                                range: r,
                                            });
                                        }
                                    }
                                }
                                out
                            };
                            dec_mut.sources = clip_locs(&dec_mut.sources);
                            applied_losses = dec_mut.losses.clone();
                            applied_version = next_version;
                            epoch_mut.locations = clip_locs(&epoch_mut.locations);
                            let ev = Arc::make_mut(&mut epoch_mut.evidence);
                            ev.forced.push(ForcedLoss {
                                slot,
                                by,
                                range: Some(loss_range),
                                gone: canonical_gone,
                                reason,
                            });
                        }
                        _ => return Ok(Err(Rejected::Invalid)),
                    }
                }
                let applied = Applied::ForceEnd {
                    version: applied_version,
                    losses: applied_losses,
                };
                s.admin_results
                    .insert((by, request_id), (recorded_cmd, applied.clone()));
                Ok(Ok(applied))
            }
            Command::AbandonEpoch {
                request_id,
                by,
                key,
                sequencer,
                members,
                waive_order,
                accept_loss,
                reason,
            } => {
                let is_admin = s
                    .keys
                    .get(&by)
                    .copied()
                    .unwrap_or(Permissions::NONE)
                    .contains(Permissions::ADMIN);
                if !is_admin {
                    return Ok(Err(Rejected::NotPermitted));
                }
                let mut canonical_members = members.clone();
                canonical_members.sort_unstable();
                let recorded_cmd = Command::AbandonEpoch {
                    request_id,
                    by,
                    key,
                    sequencer,
                    members: canonical_members.clone(),
                    waive_order,
                    accept_loss,
                    reason: reason.clone(),
                };
                if let Some((prev_cmd, prev_applied)) = s.admin_results.get(&(by, request_id)) {
                    if prev_cmd == &recorded_cmd {
                        return Ok(Ok(prev_applied.clone()));
                    }
                    return Ok(Err(Rejected::NonceConflict));
                }
                if !waive_order || !accept_loss || reason.len() > MAX_OPERATOR_REASON_BYTES {
                    return Ok(Err(Rejected::Invalid));
                }
                let mut banned = Vec::new();
                if let Some(ref mut view_arc) = s.registry_view {
                    let Some(shard_idx) =
                        view_arc.shards.iter().position(|sh| sh.shard == key.shard)
                    else {
                        return Ok(Err(Rejected::UnknownEpoch));
                    };
                    let Some(epoch_idx) = view_arc.shards[shard_idx]
                        .epochs
                        .iter()
                        .position(|ep| ep.key == key)
                    else {
                        return Ok(Err(Rejected::UnknownEpoch));
                    };
                    let epoch = &view_arc.shards[shard_idx].epochs[epoch_idx];
                    if epoch.phase != Phase::Closing || !epoch.fenced.is_empty() {
                        let reported_phase =
                            if epoch.phase == Phase::Closing && !epoch.fenced.is_empty() {
                                Phase::Fenced
                            } else {
                                epoch.phase
                            };
                        return Ok(Err(Rejected::WrongState {
                            phase: reported_phase,
                            version: epoch.decision.as_ref().map(|d| d.version),
                        }));
                    }
                    if epoch.sequencer != sequencer {
                        let named = epoch.sequencer.node == sequencer.node
                            || epoch.replicas.iter().any(|r| r.node == sequencer.node);
                        return Ok(Err(if named {
                            Rejected::Invalid
                        } else {
                            Rejected::NotMember {
                                node: sequencer.node,
                            }
                        }));
                    }
                    let mut sorted_by_node = canonical_members.clone();
                    sorted_by_node.sort_by_key(|inc| (inc.node, inc.boot_slot));
                    if sorted_by_node.windows(2).any(|w| w[0].node == w[1].node) {
                        return Ok(Err(Rejected::Invalid));
                    }
                    if let Some(stranger) = canonical_members
                        .iter()
                        .find(|m| !epoch.replicas.contains(*m))
                    {
                        return Ok(Err(Rejected::NotMember {
                            node: stranger.node,
                        }));
                    }
                    let missing: Vec<NodeId> = epoch
                        .replicas
                        .iter()
                        .map(|r| r.node)
                        .filter(|node| !canonical_members.iter().any(|m| m.node == *node))
                        .collect();
                    if !missing.is_empty() {
                        return Ok(Err(Rejected::IncompleteEvidence { missing }));
                    }

                    banned.push(sequencer);
                    for m in &canonical_members {
                        if !banned.contains(m) {
                            banned.push(*m);
                        }
                    }
                    banned.sort_unstable();

                    let view = Arc::make_mut(view_arc);
                    view.applied = Slot(view.applied.0 + 1);
                    let slot = view.applied;
                    let nodes = Arc::make_mut(&mut view.nodes);
                    for inc in &banned {
                        if let Some(nv) = nodes.get_mut(&inc.node) {
                            if !nv.banned.contains(inc) {
                                nv.banned.push(*inc);
                            }
                            if nv.boot == Some(inc.boot_slot) {
                                nv.up = false;
                            }
                        }
                    }
                    let shard = Arc::make_mut(&mut view.shards[shard_idx]);
                    let epoch_mut = Arc::make_mut(&mut shard.epochs[epoch_idx]);
                    epoch_mut.phase = Phase::Recovered;
                    epoch_mut.stopped = true;
                    epoch_mut.recovered = Some(slot);
                    epoch_mut.decision = Some(Decision {
                        decided_at: slot,
                        version: 0,
                        end: Offset::ZERO,
                        losses: vec![
                            LossRange::unknown_tail(Offset::new(1).expect("offset 1"))
                                .expect("unknown tail"),
                        ],
                        sources: Vec::new(),
                        retained_bytes: Some(0),
                    });
                    let ev = Arc::make_mut(&mut epoch_mut.evidence);
                    ev.stop.get_or_insert(StopEvidence::Operator {
                        key: by,
                        reason: reason.clone(),
                    });
                    ev.abandoned = Some(Abandoned {
                        slot,
                        by,
                        banned: banned.clone(),
                        reason,
                    });
                }
                let applied = Applied::AbandonEpoch { banned };
                s.admin_results
                    .insert((by, request_id), (recorded_cmd, applied.clone()));
                Ok(Ok(applied))
            }
            Command::TokenCreate {
                token,
                secret_sha256,
                expires_ms,
                uses,
                roles,
                ..
            } => {
                if let Some(ref mut view_arc) = s.registry_view {
                    if let Some(existing) = view_arc.tokens.get(&token) {
                        if existing.secret_sha256 == secret_sha256
                            && existing.expires_ms == expires_ms
                            && existing.roles == roles
                        {
                            return Ok(Ok(Applied::TokenCreate));
                        }
                        return Ok(Err(Rejected::Invalid));
                    }
                    if uses == 0 {
                        return Ok(Err(Rejected::Invalid));
                    }
                    if expires_ms <= view_arc.time_ms {
                        return Ok(Err(Rejected::TokenRefused));
                    }
                    if expires_ms
                        > view_arc
                            .time_ms
                            .saturating_add(autobus_core::registry::MAX_TOKEN_LIFE_MS)
                    {
                        return Ok(Err(Rejected::Invalid));
                    }
                    let view = Arc::make_mut(view_arc);
                    let tokens = Arc::make_mut(&mut view.tokens);
                    tokens.insert(
                        token,
                        TokenView {
                            by: caller,
                            secret_sha256,
                            expires_ms,
                            uses_left: uses,
                            roles,
                        },
                    );
                }
                Ok(Ok(Applied::TokenCreate))
            }
            cmd @ (Command::Promote { .. }
            | Command::Demote { .. }
            | Command::CancelVoters { .. }
            | Command::AdmitClients { .. }
            | Command::UpgradeFinalize { .. }
            | Command::Drain { .. }
            | Command::Undrain { .. }
            | Command::Block { .. }
            | Command::Unblock { .. }
            | Command::Remove { .. }
            | Command::SetConfig { .. }
            | Command::UpdateNode { .. }
            | Command::SetKey { .. }
            | Command::RevokeToken { .. }
            | Command::Rebalance { .. }) => {
                let is_admin = s
                    .keys
                    .get(&caller)
                    .copied()
                    .unwrap_or(Permissions::NONE)
                    .contains(Permissions::ADMIN);
                if !is_admin {
                    Ok(Err(Rejected::NotPermitted))
                } else {
                    let set_key_sync = match &cmd {
                        Command::SetKey {
                            key, permissions, ..
                        } => Some((*key, *permissions)),
                        _ => None,
                    };
                    let outcome = eval_ops_command(&mut s.registry_view, cmd);
                    if outcome.is_ok()
                        && self.finalize_voters_on_apply.load(AtomicOrdering::Acquire)
                        && let Some(ref mut view_arc) = s.registry_view
                        && let Some(change) = view_arc.cluster.change.clone()
                    {
                        let view = Arc::make_mut(view_arc);
                        let cluster = Arc::make_mut(&mut view.cluster);
                        if !change.cancelled {
                            cluster.voters = change.voters;
                            cluster.elected = change.requested;
                        }
                        cluster.change = None;
                    }
                    if outcome.is_ok()
                        && let Some((key, permissions)) = set_key_sync
                    {
                        if permissions == Permissions::NONE {
                            s.keys.remove(&key);
                        } else {
                            s.keys.insert(key, permissions);
                        }
                    }
                    if let Some(err) = self
                        .admin_apply_then_err
                        .lock()
                        .expect("admin_apply_then_err lock")
                        .pop_front()
                    {
                        Err(err)
                    } else {
                        *close_handle = self
                            .admin_apply_then_close
                            .lock()
                            .expect("admin_apply_then_close lock")
                            .pop_front();
                        *revoke_handle = self
                            .admin_apply_then_revoke
                            .lock()
                            .expect("admin_apply_then_revoke lock")
                            .pop_front();
                        if revoke_handle.is_some() {
                            s.keys.remove(&caller);
                        }
                        Ok(outcome)
                    }
                }
            }
            _ => Err(AdminError::NotAdmin),
        }
    }
}

impl StubBackend {
    fn rehearse_sync(&self, caller: ClientKey, command: Command) -> Result<Outcome, AdminError> {
        if !self.is_ready() {
            return Err(AdminError::NotReady);
        }
        let mut s = self.state.lock().expect("stub lock");
        s.rehearse_log.push((caller, command.clone()));
        if let Some(scripted) = s.rehearse_scripts.pop_front() {
            return scripted;
        }
        if command.admin_key() != Some(caller) {
            return Err(AdminError::NotAdmin);
        }
        let is_admin = s
            .keys
            .get(&caller)
            .copied()
            .unwrap_or(Permissions::NONE)
            .contains(Permissions::ADMIN);
        if !is_admin {
            return Ok(Err(Rejected::NotPermitted));
        }
        let mut copy = s.registry_view.clone();
        Ok(eval_ops_command(&mut copy, command))
    }
}

fn eval_ops_command(view_opt: &mut Option<Arc<RegistryView>>, command: Command) -> Outcome {
    match command {
        Command::Promote { expect, nodes, .. } => {
            if let Some(view_arc) = view_opt {
                if view_arc.cluster.change.is_some() {
                    return Err(Rejected::ChangePending);
                }
                if expect != view_arc.cluster.elected {
                    return Err(Rejected::Changed {
                        current: view_arc.cluster.elected,
                    });
                }
                let mut voters = view_arc.cluster.voters.clone();
                for id in &nodes {
                    let Some(nv) = view_arc.nodes.get(id) else {
                        return Err(Rejected::UnknownNode);
                    };
                    if !nv.up {
                        return Err(Rejected::NotReady { node: *id });
                    }
                    if !voters.contains(&nv.replica) {
                        voters.push(nv.replica);
                    }
                }
                voters.sort_unstable();
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let requested = view.applied;
                let cluster = Arc::make_mut(&mut view.cluster);
                cluster.change = Some(VoterChange {
                    requested,
                    voters: voters.clone(),
                    effective: None,
                    cancelled: false,
                });
                Ok(Applied::Promote { voters })
            } else {
                Ok(Applied::Promote { voters: Vec::new() })
            }
        }
        Command::Demote { expect, node, .. } => {
            if let Some(view_arc) = view_opt {
                if view_arc.cluster.change.is_some() {
                    return Err(Rejected::ChangePending);
                }
                if expect != view_arc.cluster.elected {
                    return Err(Rejected::Changed {
                        current: view_arc.cluster.elected,
                    });
                }
                let Some(nv) = view_arc.nodes.get(&node) else {
                    return Err(Rejected::UnknownNode);
                };
                if !view_arc.cluster.voters.contains(&nv.replica) {
                    return Err(Rejected::Invalid);
                }
                let target_replica = nv.replica;
                let voters: Vec<_> = view_arc
                    .cluster
                    .voters
                    .iter()
                    .copied()
                    .filter(|r| *r != target_replica)
                    .collect();
                if voters.is_empty() {
                    return Err(Rejected::Invalid);
                }
                let up_left = voters
                    .iter()
                    .filter(|r| view_arc.nodes.values().any(|n| n.replica == **r && n.up))
                    .count() as u32;
                let need = (voters.len() as u32) / 2 + 1;
                if up_left < need {
                    return Err(Rejected::Unsafe {
                        concerns: vec![Concern::NoMajority {
                            left: up_left,
                            need,
                        }],
                    });
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let requested = view.applied;
                let cluster = Arc::make_mut(&mut view.cluster);
                cluster.change = Some(VoterChange {
                    requested,
                    voters: voters.clone(),
                    effective: None,
                    cancelled: false,
                });
                Ok(Applied::Demote { voters })
            } else {
                Ok(Applied::Demote { voters: Vec::new() })
            }
        }
        Command::CancelVoters { requested, .. } => {
            if let Some(view_arc) = view_opt {
                let Some(change) = view_arc.cluster.change.as_ref() else {
                    return Err(Rejected::Changed {
                        current: view_arc.cluster.elected,
                    });
                };
                if change.requested != requested {
                    return Err(Rejected::Changed {
                        current: change.requested,
                    });
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let cluster = Arc::make_mut(&mut view.cluster);
                if let Some(change) = cluster.change.as_mut() {
                    change.cancelled = true;
                }
            }
            Ok(Applied::CancelVoters)
        }
        Command::AdmitClients { generation, .. } => {
            if let Some(view_arc) = view_opt {
                if view_arc.active_generation() != Some(generation) {
                    return Err(Rejected::Invalid);
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                Arc::make_mut(&mut view.cluster).admins_only = false;
            }
            Ok(Applied::AdmitClients)
        }
        Command::UpgradeFinalize { target, .. } => {
            if let Some(view_arc) = view_opt {
                let current = view_arc.cluster.cluster_version;
                if target < current {
                    return Err(Rejected::VersionOver { now: current });
                }
                if target == current {
                    return Ok(Applied::UpgradeFinalize { is_new: false });
                }
                let too_old: Vec<(NodeId, Option<u32>)> = view_arc
                    .nodes
                    .iter()
                    .filter(|(_, nv)| nv.state.is_member())
                    .filter_map(|(id, nv)| match &nv.binary {
                        Some(b) if b.max_cluster >= target => None,
                        Some(b) => Some((*id, Some(b.max_cluster))),
                        None => Some((*id, None)),
                    })
                    .collect();
                if !too_old.is_empty() {
                    return Err(Rejected::NodesTooOld { nodes: too_old });
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                Arc::make_mut(&mut view.cluster).cluster_version = target;
            }
            Ok(Applied::UpgradeFinalize { is_new: true })
        }
        Command::Drain {
            node,
            expect,
            force,
            ..
        } => {
            if let Some(view_arc) = view_opt {
                let Some(nv) = view_arc.nodes.get(&node) else {
                    return Err(Rejected::UnknownNode);
                };
                if nv.state == NodeState::Draining {
                    return Ok(Applied::Drain {
                        changed: nv.changed,
                    });
                }
                if nv.state != NodeState::Active {
                    return Err(Rejected::Invalid);
                }
                if expect != nv.changed {
                    return Err(Rejected::Changed {
                        current: nv.changed,
                    });
                }
                let mut concerns = Vec::new();
                let need = u32::from(view_arc.cluster.settings.replication);
                let left_stores = view_arc
                    .nodes
                    .iter()
                    .filter(|(id, n)| **id != node && n.takes_seat(Roles::STORAGE))
                    .count() as u32;
                if left_stores < need {
                    concerns.push(Concern::TooFewStores {
                        left: left_stores,
                        need,
                    });
                }
                let has_seq = view_arc
                    .nodes
                    .iter()
                    .any(|(id, n)| *id != node && n.takes_seat(Roles::SEQUENCER));
                if !has_seq {
                    concerns.push(Concern::NoSequencer);
                }
                if !concerns.is_empty() && !force {
                    return Err(Rejected::Unsafe { concerns });
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let slot = view.applied;
                let nodes = Arc::make_mut(&mut view.nodes);
                let nv_mut = nodes.get_mut(&node).expect("checked");
                nv_mut.state = NodeState::Draining;
                nv_mut.changed = slot;
                Ok(Applied::Drain { changed: slot })
            } else {
                Ok(Applied::Drain { changed: expect })
            }
        }
        Command::Undrain { node, expect, .. } => {
            if let Some(view_arc) = view_opt {
                let Some(nv) = view_arc.nodes.get(&node) else {
                    return Err(Rejected::UnknownNode);
                };
                if nv.state == NodeState::Active {
                    return Ok(Applied::Undrain {
                        changed: nv.changed,
                    });
                }
                if nv.state != NodeState::Draining {
                    return Err(Rejected::NodeIs { state: nv.state });
                }
                if expect != nv.changed {
                    return Err(Rejected::Changed {
                        current: nv.changed,
                    });
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let slot = view.applied;
                let nodes = Arc::make_mut(&mut view.nodes);
                let nv_mut = nodes.get_mut(&node).expect("checked");
                nv_mut.state = NodeState::Active;
                nv_mut.changed = slot;
                Ok(Applied::Undrain { changed: slot })
            } else {
                Ok(Applied::Undrain { changed: expect })
            }
        }
        Command::Block {
            node,
            expect,
            force: _,
            ..
        } => {
            if let Some(view_arc) = view_opt {
                let Some(nv) = view_arc.nodes.get(&node) else {
                    return Err(Rejected::UnknownNode);
                };
                if nv.state == NodeState::Blocked {
                    return Ok(Applied::Block {
                        changed: nv.changed,
                    });
                }
                if !matches!(nv.state, NodeState::Active | NodeState::Draining) {
                    return Err(Rejected::NodeIs { state: nv.state });
                }
                if expect != nv.changed {
                    return Err(Rejected::Changed {
                        current: nv.changed,
                    });
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let slot = view.applied;
                let nodes = Arc::make_mut(&mut view.nodes);
                let nv_mut = nodes.get_mut(&node).expect("checked");
                nv_mut.state = NodeState::Blocked;
                nv_mut.changed = slot;
                Ok(Applied::Block { changed: slot })
            } else {
                Ok(Applied::Block { changed: expect })
            }
        }
        Command::Unblock { node, expect, .. } => {
            if let Some(view_arc) = view_opt {
                let Some(nv) = view_arc.nodes.get(&node) else {
                    return Err(Rejected::UnknownNode);
                };
                if view_arc.cluster.destroyed.contains(&node) {
                    return Err(Rejected::NodeIs { state: nv.state });
                }
                if nv.state == NodeState::Active {
                    return Ok(Applied::Unblock {
                        changed: nv.changed,
                    });
                }
                if nv.state != NodeState::Blocked {
                    return Err(Rejected::NodeIs { state: nv.state });
                }
                if expect != nv.changed {
                    return Err(Rejected::Changed {
                        current: nv.changed,
                    });
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let slot = view.applied;
                let nodes = Arc::make_mut(&mut view.nodes);
                let nv_mut = nodes.get_mut(&node).expect("checked");
                nv_mut.state = NodeState::Active;
                nv_mut.changed = slot;
                Ok(Applied::Unblock { changed: slot })
            } else {
                Ok(Applied::Unblock { changed: expect })
            }
        }
        Command::Remove {
            node,
            expect,
            force: _,
            ..
        } => {
            if let Some(view_arc) = view_opt {
                let Some(nv) = view_arc.nodes.get(&node) else {
                    return Err(Rejected::UnknownNode);
                };
                if nv.state == NodeState::Removed {
                    return Ok(Applied::Remove {
                        changed: nv.changed,
                    });
                }
                if !matches!(nv.state, NodeState::Draining | NodeState::Blocked) {
                    return Err(Rejected::NodeIs { state: nv.state });
                }
                if expect != nv.changed {
                    return Err(Rejected::Changed {
                        current: nv.changed,
                    });
                }
                if view_arc.cluster.voters.contains(&nv.replica)
                    || view_arc
                        .cluster
                        .change
                        .as_ref()
                        .is_some_and(|c| c.voters.contains(&nv.replica))
                {
                    return Err(Rejected::StillVotes);
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let slot = view.applied;
                let nodes = Arc::make_mut(&mut view.nodes);
                let nv_mut = nodes.get_mut(&node).expect("checked");
                nv_mut.state = NodeState::Removed;
                nv_mut.changed = slot;
                Ok(Applied::Remove { changed: slot })
            } else {
                Ok(Applied::Remove { changed: expect })
            }
        }
        Command::SetConfig {
            expect,
            change,
            force,
            ..
        } => {
            if let Some(view_arc) = view_opt {
                let next = view_arc.cluster.settings.with(&change);
                if next == view_arc.cluster.settings {
                    return Ok(Applied::SetConfig {
                        changed: view_arc.cluster.configured,
                    });
                }
                if expect != view_arc.cluster.configured {
                    return Err(Rejected::Changed {
                        current: view_arc.cluster.configured,
                    });
                }
                if next.check(view_arc.cluster.max_dedup_window_ms).is_err() {
                    return Err(Rejected::Invalid);
                }
                let mut concerns = Vec::new();
                if next.replication != view_arc.cluster.settings.replication {
                    concerns.push(Concern::Replication {
                        now: view_arc.cluster.settings.replication,
                    });
                }
                if next.retention_ms < view_arc.cluster.settings.retention_ms {
                    concerns.push(Concern::ShorterRetention {
                        now_ms: view_arc.cluster.settings.retention_ms,
                    });
                }
                if !concerns.is_empty() && !force {
                    return Err(Rejected::Unsafe { concerns });
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let slot = view.applied;
                let cluster = Arc::make_mut(&mut view.cluster);
                cluster.settings = next;
                cluster.configured = slot;
                Ok(Applied::SetConfig { changed: slot })
            } else {
                Ok(Applied::SetConfig { changed: expect })
            }
        }
        Command::UpdateNode {
            node,
            expect,
            change,
            force,
            ..
        } => {
            if let Some(view_arc) = view_opt {
                let Some(nv) = view_arc.nodes.get(&node) else {
                    return Err(Rejected::UnknownNode);
                };
                if nv.state == NodeState::Removed {
                    return Err(Rejected::NodeIs { state: nv.state });
                }
                let valid = *change != NodeChange::default()
                    && change
                        .url
                        .as_ref()
                        .is_none_or(|u| !u.is_empty() && u.len() <= 2_048)
                    && change
                        .zone
                        .as_ref()
                        .is_none_or(|z| z.as_ref().is_none_or(|s| !s.is_empty() && s.len() <= 255))
                    && change.weight.is_none_or(|w| w <= 64)
                    && change.roles != Some(Roles::NONE);
                if !valid {
                    return Err(Rejected::Invalid);
                }
                let mut changed = nv.clone();
                if let Some(ref url) = change.url {
                    changed.url = url.clone();
                }
                if let Some(ref zone) = change.zone {
                    changed.zone = zone.clone();
                }
                if let Some(weight) = change.weight {
                    changed.weight = weight;
                }
                if let Some(roles) = change.roles {
                    changed.roles = roles;
                }
                if changed.url == nv.url
                    && changed.zone == nv.zone
                    && changed.weight == nv.weight
                    && changed.roles == nv.roles
                {
                    return Ok(Applied::UpdateNode {
                        changed: nv.changed,
                    });
                }
                if expect != nv.changed {
                    return Err(Rejected::Changed {
                        current: nv.changed,
                    });
                }
                let mut concerns = Vec::new();
                let need = u32::from(view_arc.cluster.settings.replication);
                let keeps_store_now = keeps_seat(nv.state, nv.roles, nv.weight, Roles::STORAGE);
                let keeps_store_then =
                    keeps_seat(changed.state, changed.roles, changed.weight, Roles::STORAGE);
                if keeps_store_now && !keeps_store_then {
                    let left_stores = view_arc
                        .nodes
                        .iter()
                        .filter(|(id, n)| **id != node && n.takes_seat(Roles::STORAGE))
                        .count() as u32;
                    if left_stores < need {
                        concerns.push(Concern::TooFewStores {
                            left: left_stores,
                            need,
                        });
                    }
                }
                let keeps_seq_now = keeps_seat(nv.state, nv.roles, nv.weight, Roles::SEQUENCER);
                let keeps_seq_then = keeps_seat(
                    changed.state,
                    changed.roles,
                    changed.weight,
                    Roles::SEQUENCER,
                );
                if keeps_seq_now && !keeps_seq_then {
                    let has_seq = view_arc
                        .nodes
                        .iter()
                        .any(|(id, n)| *id != node && n.takes_seat(Roles::SEQUENCER));
                    if !has_seq {
                        concerns.push(Concern::NoSequencer);
                    }
                }
                let other_zones: BTreeSet<Option<&String>> = view_arc
                    .nodes
                    .iter()
                    .filter(|(id, n)| **id != node && n.takes_seat(Roles::STORAGE))
                    .map(|(_, n)| n.zone.as_ref())
                    .collect();
                let zones_with = |n: &autobus_core::registry::NodeView| -> usize {
                    let own = keeps_seat(n.state, n.roles, n.weight, Roles::STORAGE);
                    other_zones.len() + usize::from(own && !other_zones.contains(&n.zone.as_ref()))
                };
                let zones_now = zones_with(nv);
                let zones_then = zones_with(&changed);
                let zones_need = zones_now.min(usize::from(view_arc.cluster.settings.replication));
                if zones_then < zones_need {
                    concerns.push(Concern::FewerZones {
                        left: zones_then as u32,
                        need: zones_need as u32,
                    });
                }
                if !concerns.is_empty() && !force {
                    return Err(Rejected::Unsafe { concerns });
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let slot = view.applied;
                changed.changed = slot;
                let nodes = Arc::make_mut(&mut view.nodes);
                nodes.insert(node, changed);
                Ok(Applied::UpdateNode { changed: slot })
            } else {
                Ok(Applied::UpdateNode { changed: expect })
            }
        }
        Command::SetKey {
            by,
            key,
            expect,
            permissions,
            name,
        } => {
            if let Some(view_arc) = view_opt {
                if name
                    .as_ref()
                    .is_some_and(|n| n.is_empty() || n.len() > MAX_KEY_NAME)
                {
                    return Err(Rejected::Invalid);
                }
                let known = view_arc.keys.get(&key);
                let is_named =
                    name.is_none() || known.and_then(|k| k.name.as_ref()) == name.as_ref();
                if let Some(existing) = known.filter(|k| k.permissions == permissions && is_named) {
                    return Ok(Applied::SetKey {
                        changed: existing.changed,
                    });
                }
                let current = known.map_or(Slot(0), |k| k.changed);
                if expect != current {
                    return Err(Rejected::Changed { current });
                }
                let other_has_admin = view_arc
                    .keys
                    .iter()
                    .any(|(other, k)| *other != key && k.permissions.contains(Permissions::ADMIN));
                if !permissions.contains(Permissions::ADMIN) && !other_has_admin {
                    return Err(Rejected::LastAdmin);
                }
                let resolved_name = name.or_else(|| known.and_then(|k| k.name.clone()));
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let slot = view.applied;
                let keys = Arc::make_mut(&mut view.keys);
                keys.insert(
                    key,
                    KeyView {
                        permissions,
                        name: resolved_name,
                        by: Some(KeyAuthor::Admin(by)),
                        changed: slot,
                    },
                );
                if !permissions.contains(Permissions::ADMIN) {
                    let tokens = Arc::make_mut(&mut view.tokens);
                    for token in tokens.values_mut() {
                        if token.by == key && token.uses_left > 0 {
                            token.uses_left = 0;
                        }
                    }
                }
                Ok(Applied::SetKey { changed: slot })
            } else {
                Ok(Applied::SetKey { changed: expect })
            }
        }
        Command::RevokeToken { token, .. } => {
            if let Some(view_arc) = view_opt {
                if !view_arc.tokens.contains_key(&token) {
                    return Err(Rejected::TokenRefused);
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let tokens = Arc::make_mut(&mut view.tokens);
                if let Some(tv) = tokens.get_mut(&token) {
                    tv.uses_left = 0;
                }
                Ok(Applied::RevokeToken)
            } else {
                Ok(Applied::RevokeToken)
            }
        }
        Command::Rebalance { by, expect } => {
            if let Some(view_arc) = view_opt {
                if let Some(last) = view_arc.cluster.rebalance
                    && last.by == by
                    && last.expected == expect
                {
                    return Ok(Applied::Rebalance {
                        started: last.started,
                    });
                }
                let current = view_arc.cluster.rebalance.map_or(Slot(0), |r| r.started);
                if expect != current {
                    return Err(Rejected::Changed { current });
                }
                let view = Arc::make_mut(view_arc);
                view.applied = Slot(view.applied.0 + 1);
                let slot = view.applied;
                let cluster = Arc::make_mut(&mut view.cluster);
                cluster.rebalance = Some(Rebalance {
                    by,
                    expected: expect,
                    started: slot,
                    next: Some(ShardId(0)),
                });
                Ok(Applied::Rebalance { started: slot })
            } else {
                Ok(Applied::Rebalance { started: expect })
            }
        }
        _ => Err(Rejected::Invalid),
    }
}
