//! A model of the local store and builders for registry views, for tests.
//!
//! The model keeps what the real engine must keep and nothing else: an
//! in-memory prefix per epoch, how much of it is synced, the last journal
//! marker, the fence and the saved commit. IO completes only when a test
//! steps it, so a test chooses where a crash or a failure lands.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;

use autobus_core::id::{
    ClusterId, Epoch, EpochKey, GenerationId, Incarnation, Member, NodeId, Offset, ReplicaId,
    ShardId, Slot,
};
use autobus_core::position::Position;
use autobus_core::queue::QueueName;
use autobus_core::range::{OffsetRange, without};
use autobus_core::record::{Record, RecordFields};
use autobus_core::registry::{
    ClusterView, EpochView, FenceReceipt, Phase, RegistryView, RepairReceipt, Settings, ShardView,
    TailReport,
};
use autobus_core::store::{
    IdHit, LocalStore, Marker, ReadItems, ReadOp, ReadPage, Select, Started, Startup, StoreError,
    StoreEvent, StoreOp, StoreReply, Survivor, Ticket,
};
use autobus_core::time::MonoTime;
use bytes::Bytes;

const QUIESCE_AFTER_MS: u64 = 30_000;

#[derive(Clone, Debug)]
struct ModelEpoch {
    member: Option<Member>,
    // Everything accepted, in memory. The part beyond `synced` is lost in a
    // crash.
    records: Vec<Record>,
    synced: usize,
    marker: Marker,
    slot: Slot,
    // The commit the sequencer last named, and the part of it that a sync
    // has covered. Only the latter survives a crash.
    commit: Offset,
    commit_synced: Offset,
    fence: Option<FenceReceipt>,
    fencing: bool,
    dirty: bool,
    report: Option<TailReport>,
    last_append: MonoTime,
}

impl ModelEpoch {
    fn new() -> Self {
        Self {
            member: None,
            records: Vec::new(),
            synced: 0,
            marker: Marker::Empty,
            slot: Slot(0),
            commit: Offset::ZERO,
            commit_synced: Offset::ZERO,
            fence: None,
            fencing: false,
            dirty: false,
            report: None,
            last_append: MonoTime::ZERO,
        }
    }

    fn tail(&self) -> Offset {
        offset(self.records.len() as u64)
    }
}

// What an IO step does when it completes.
#[derive(Clone, Debug)]
enum Io {
    Boot,
    Open {
        key: EpochKey,
    },
    Stored {
        key: EpochKey,
    },
    Fence {
        member: Member,
        applied: Slot,
    },
    Seal {
        key: EpochKey,
    },
    Flush,
    Verify {
        key: EpochKey,
        decided_at: Slot,
        range: OffsetRange,
    },
    Shutdown,
}

/// A deterministic store. Operations that need IO stay pending until
/// [`ModelStore::step`] completes the oldest one.
#[derive(Debug)]
pub(crate) struct ModelStore {
    boot: Option<Incarnation>,
    epochs: BTreeMap<EpochKey, ModelEpoch>,
    pending: VecDeque<(Ticket, Io)>,
    events: VecDeque<StoreEvent>,
    next_ticket: u64,
    startup: Startup,
    draining: bool,
    pub full: bool,
    /// Fails the next flush or seal that completes.
    pub fail_next_sync: bool,
    highest_slot: Slot,
    last_boot: Option<Incarnation>,
}

pub(crate) fn offset(value: u64) -> Offset {
    Offset::new(value).expect("offset in range")
}

impl ModelStore {
    pub fn new() -> Self {
        Self {
            boot: None,
            epochs: BTreeMap::new(),
            pending: VecDeque::new(),
            events: VecDeque::new(),
            next_ticket: 0,
            startup: Startup {
                last_boot: None,
                clean_shutdown: false,
                highest_slot: Slot(0),
                full: false,
                epochs: Vec::new(),
                copies: Vec::new(),
            },
            draining: false,
            full: false,
            fail_next_sync: false,
            highest_slot: Slot(0),
            last_boot: None,
        }
    }

    /// Completes the oldest pending IO. Returns whether there was one.
    pub fn step(&mut self) -> bool {
        let Some((ticket, io)) = self.pending.pop_front() else {
            return false;
        };
        let result = self.complete(io);
        self.events
            .push_back(StoreEvent::Complete { ticket, result });
        true
    }

    /// Completes every pending IO.
    pub fn settle(&mut self) {
        while self.step() {}
    }

    /// Loses memory and pending IO, as an unclean stop does, and reopens.
    pub fn crash(&mut self) {
        self.reopen(false);
    }

    fn reopen(&mut self, clean: bool) {
        self.pending.clear();
        self.events.clear();
        self.draining = false;
        let mut survivors = Vec::new();
        for (key, epoch) in &mut self.epochs {
            epoch.records.truncate(epoch.synced);
            epoch.commit = epoch.commit_synced.min(epoch.tail());
            epoch.fencing = false;
            if !clean {
                epoch.dirty |= match epoch.marker {
                    Marker::Open => true,
                    Marker::Quiesced { tail } => tail != epoch.tail(),
                    _ => false,
                };
            }
            survivors.push(Survivor {
                key: *key,
                member: epoch.member,
                marker: epoch.marker,
                clean: !epoch.dirty,
                fenced: epoch.fence.is_some(),
                floor: Offset::ZERO,
                durable: epoch.tail(),
                beyond: Vec::new(),
                unavailable: Vec::new(),
                saved_commit: epoch.commit,
            });
        }
        self.startup = Startup {
            last_boot: self.last_boot,
            clean_shutdown: clean,
            highest_slot: self.highest_slot,
            full: self.full,
            epochs: survivors,
            copies: Vec::new(),
        };
        self.boot = None;
    }

    fn pend(&mut self, io: Io) -> Result<Started, StoreError> {
        let ticket = Ticket(self.next_ticket);
        self.next_ticket += 1;
        self.pending.push_back((ticket, io));
        Ok(Started::Pending(ticket))
    }

    fn complete(&mut self, io: Io) -> Result<StoreReply, StoreError> {
        match io {
            Io::Boot => Ok(StoreReply::Done),
            Io::Open { key } => {
                let epoch = self.epochs.get_mut(&key).ok_or(StoreError::Invalid)?;
                epoch.marker = Marker::Open;
                self.highest_slot = self.highest_slot.max(epoch.slot);
                Ok(StoreReply::Stored { tail: epoch.tail() })
            }
            Io::Stored { key } => {
                let epoch = self.epochs.get(&key).ok_or(StoreError::Invalid)?;
                Ok(StoreReply::Stored { tail: epoch.tail() })
            }
            Io::Fence { member, applied } => {
                let boot = self.boot.ok_or(StoreError::Invalid)?;
                let epoch = self
                    .epochs
                    .get_mut(&member.key)
                    .ok_or(StoreError::Invalid)?;
                let receipt = FenceReceipt {
                    key: member.key,
                    member: member.replica,
                    answered_by: boot,
                    applied,
                };
                epoch.fence = Some(receipt);
                self.highest_slot = self.highest_slot.max(applied);
                Ok(StoreReply::Fenced(receipt))
            }
            Io::Seal { key } => {
                let failed = std::mem::take(&mut self.fail_next_sync);
                let epoch = self.epochs.get_mut(&key).ok_or(StoreError::Invalid)?;
                epoch.dirty |= failed;
                if !epoch.dirty {
                    epoch.synced = epoch.records.len();
                    epoch.commit_synced = epoch.commit;
                    epoch.marker = Marker::Sealed;
                }
                let tail = offset(epoch.synced as u64);
                let report = TailReport {
                    clean: !epoch.dirty,
                    floor: Offset::ZERO,
                    tail,
                    beyond: Vec::new(),
                    unavailable: Vec::new(),
                    // What the sequencer said, also when it is more than
                    // survived here: that is evidence of what was lost.
                    committed: epoch.commit,
                    retained_bytes: retained_bytes(&epoch.records[..epoch.synced]),
                    newest_ms: epoch.records[..epoch.synced]
                        .last()
                        .map_or(0, |last| last.timestamp_ms()),
                };
                epoch.report = Some(report.clone());
                Ok(StoreReply::Sealed(report))
            }
            Io::Flush => {
                let failed = std::mem::take(&mut self.fail_next_sync);
                for (key, epoch) in &mut self.epochs {
                    if epoch.dirty || epoch.fence.is_some() || epoch.synced == epoch.records.len() {
                        continue;
                    }
                    if failed {
                        epoch.dirty = true;
                        self.events.push_back(StoreEvent::Fault {
                            key: *key,
                            last_durable: offset(epoch.synced as u64),
                            error: StoreError::Io,
                        });
                        continue;
                    }
                    epoch.synced = epoch.records.len();
                    epoch.commit_synced = epoch.commit;
                    if let Some(member) = epoch.member {
                        self.events.push_back(StoreEvent::Durable {
                            member,
                            through: epoch.tail(),
                        });
                    }
                }
                if failed {
                    Err(StoreError::Io)
                } else {
                    Ok(StoreReply::Done)
                }
            }
            Io::Verify {
                key,
                decided_at,
                range,
            } => {
                let holder = self.boot.ok_or(StoreError::Invalid)?;
                let Some(epoch) = self.epochs.get(&key) else {
                    return Err(StoreError::Unavailable(range));
                };
                // Only a member that refuses further stores can vouch for
                // what it holds.
                if epoch.fence.is_none() {
                    return Err(StoreError::Invalid);
                }
                if range.last().get() > epoch.synced as u64 {
                    return Err(StoreError::Unavailable(range));
                }
                Ok(StoreReply::Verified(RepairReceipt {
                    key,
                    decided_at,
                    holder,
                    ranges: vec![range],
                }))
            }
            Io::Shutdown => {
                for epoch in self.epochs.values_mut() {
                    if epoch.dirty {
                        continue;
                    }
                    // Everything accepted reaches the disk, fenced or not.
                    epoch.synced = epoch.records.len();
                    epoch.commit_synced = epoch.commit;
                    if epoch.fence.is_none() && epoch.marker == Marker::Open {
                        epoch.marker = Marker::Clean { tail: epoch.tail() };
                    }
                }
                self.reopen(true);
                Ok(StoreReply::Done)
            }
        }
    }

    fn append(
        &mut self,
        append: autobus_core::store::Append,
        now: MonoTime,
    ) -> Result<Started, StoreError> {
        let boot = self.boot.ok_or(StoreError::Invalid)?;
        if self.draining {
            return Err(StoreError::Stale);
        }
        if self.full {
            return Err(StoreError::Full);
        }
        let member = append.member;
        if member.replica != boot {
            return Err(StoreError::Stale);
        }
        let key = member.key;
        let epoch = self.epochs.entry(key).or_insert_with(ModelEpoch::new);
        if epoch.fence.is_some() || epoch.fencing {
            return Err(StoreError::Fenced);
        }
        if epoch.dirty {
            return Err(StoreError::Dirty);
        }
        if epoch.member.is_some_and(|known| known != member) {
            return Err(StoreError::Stale);
        }
        let Some(first) = append.records.first() else {
            return Err(StoreError::Invalid);
        };
        let expected = epoch.records.len() as u64 + 1;
        if first.position().offset().get() > expected {
            return Err(StoreError::Hole {
                expected: offset(expected),
            });
        }
        // Check the whole request before taking any of it.
        for (index, record) in append.records.iter().enumerate() {
            let at = first.position().offset().get() + index as u64;
            if record.position().epoch_key(key.shard) != key
                || record.position().offset().get() != at
            {
                return Err(StoreError::Invalid);
            }
            if let Some(stored) = epoch.records.get(at as usize - 1)
                && stored != record
            {
                return Err(StoreError::Conflict);
            }
        }
        for record in append.records {
            if record.position().offset().get() as usize > epoch.records.len() {
                epoch.records.push(record);
            }
        }
        epoch.member = Some(member);
        epoch.slot = epoch.slot.max(append.required_slot);
        epoch.last_append = now;
        epoch.commit = epoch.commit.max(append.committed.min(epoch.tail()));
        let opening = self
            .pending
            .iter()
            .any(|(_, io)| matches!(io, Io::Open { key: k } if *k == key));
        if epoch.marker == Marker::Open && !opening {
            return Ok(Started::Ready(StoreReply::Stored { tail: epoch.tail() }));
        }
        // The first store of an epoch, and the first after it quiesced,
        // answers only once its open marker is synced. A store that arrives
        // meanwhile waits behind the same sync.
        if opening {
            self.pend(Io::Stored { key })
        } else {
            self.pend(Io::Open { key })
        }
    }

    fn read(&self, op: &ReadOp) -> Result<Started, StoreError> {
        let Some(epoch) = self.epochs.get(&op.key) else {
            return match OffsetRange::after(op.after, op.through) {
                Some(range) => Err(StoreError::Unavailable(range)),
                None => Err(StoreError::Invalid),
            };
        };
        let mut records = Vec::new();
        let mut ids = Vec::new();
        let mut bytes = 0u64;
        let mut scanned = op.after;
        let mut delivered = op.after;
        let last = op.through.get().min(epoch.records.len() as u64);
        for at in op.after.get() + 1..=last {
            let record = &epoch.records[at as usize - 1];
            let (matches, cost) = match &op.select {
                Select::Queue(queue) => (
                    record.queue() == queue
                        && op.start_ms.is_none_or(|t| record.timestamp_ms() >= t),
                    record.encoded_len() as u64,
                ),
                Select::Ids => match record.msg_id() {
                    Some(id) => (
                        true,
                        (8 + 4 + record.queue().as_str().len() + 4 + id.len()) as u64,
                    ),
                    None => (false, 0),
                },
                Select::Copy => (true, record.encoded_len() as u64),
            };
            if matches {
                let count = (records.len() + ids.len()) as u32;
                if count >= op.max_items || bytes + cost > op.max_bytes {
                    if count == 0 {
                        return Err(StoreError::TooLarge { required: cost });
                    }
                    // A page that hit a limit ends at its last item.
                    scanned = delivered;
                    break;
                }
                bytes += cost;
                delivered = offset(at);
                match &op.select {
                    Select::Queue(_) | Select::Copy => records.push(record.clone()),
                    Select::Ids => ids.push(IdHit {
                        offset: offset(at),
                        queue: record.queue().clone(),
                        msg_id: record.msg_id().cloned().expect("matched on an id"),
                    }),
                }
            }
            scanned = offset(at);
        }
        let items = match op.select {
            Select::Queue(_) | Select::Copy => ReadItems::Records(records),
            Select::Ids => ReadItems::Ids(ids),
        };
        Ok(Started::Ready(StoreReply::Page(ReadPage {
            items,
            scanned_through: scanned,
        })))
    }

    /// The durable tail of `key`, for assertions.
    pub fn synced(&self, key: EpochKey) -> u64 {
        self.epochs.get(&key).map_or(0, |epoch| epoch.synced as u64)
    }

    /// The last journal marker of `key`, for assertions.
    pub fn marker(&self, key: EpochKey) -> Marker {
        self.epochs
            .get(&key)
            .map_or(Marker::Empty, |epoch| epoch.marker)
    }

    /// Operations waiting for IO.
    pub fn pending(&self) -> usize {
        self.pending.len()
    }
}

fn retained_bytes(records: &[Record]) -> u64 {
    records
        .iter()
        .map(|record| record.encoded_len() as u64)
        .sum()
}

impl LocalStore for ModelStore {
    fn startup(&self) -> &Startup {
        &self.startup
    }

    fn submit(&mut self, op: StoreOp, now: MonoTime) -> Result<Started, StoreError> {
        match op {
            StoreOp::BeginBoot(boot) => {
                self.boot = Some(boot);
                self.last_boot = Some(boot);
                self.pend(Io::Boot)
            }
            StoreOp::Append(append) => self.append(append, now),
            StoreOp::Commit { member, committed } => {
                let Some(epoch) = self.epochs.get_mut(&member.key) else {
                    return Err(StoreError::Stale);
                };
                let current = self.boot == Some(member.replica);
                if !current
                    || epoch.member != Some(member)
                    || epoch.fence.is_some()
                    || epoch.fencing
                {
                    return Err(StoreError::Stale);
                }
                epoch.commit = epoch.commit.max(committed.min(epoch.tail()));
                Ok(Started::Ready(StoreReply::Done))
            }
            StoreOp::Fence { member, applied } => {
                if self.boot.is_none() {
                    return Err(StoreError::Invalid);
                }
                let epoch = self
                    .epochs
                    .entry(member.key)
                    .or_insert_with(ModelEpoch::new);
                if let Some(receipt) = epoch.fence {
                    // The fence is the one on disk. Whoever holds the
                    // store speaks for it.
                    let answered_by = self.boot.expect("checked above");
                    let receipt = FenceReceipt {
                        answered_by,
                        ..receipt
                    };
                    return Ok(Started::Ready(StoreReply::Fenced(receipt)));
                }
                // One fence at a time: the first is still being synced.
                if epoch.fencing {
                    return Err(StoreError::Busy);
                }
                // Admission closes now. The receipt exists once it is synced.
                epoch.fencing = true;
                self.pend(Io::Fence { member, applied })
            }
            StoreOp::Seal { member } => {
                let Some(epoch) = self.epochs.get(&member.key) else {
                    return Err(StoreError::Invalid);
                };
                if epoch.fence.is_none() {
                    return Err(StoreError::Invalid);
                }
                if let Some(report) = &epoch.report {
                    return Ok(Started::Ready(StoreReply::Sealed(report.clone())));
                }
                self.pend(Io::Seal { key: member.key })
            }
            StoreOp::Flush => self.pend(Io::Flush),
            StoreOp::Verify {
                key,
                decided_at,
                range,
            } => self.pend(Io::Verify {
                key,
                decided_at,
                range,
            }),
            StoreOp::Read(op) => self.read(&op),
            // The model holds originals only.
            StoreOp::Install(_) => Err(StoreError::Invalid),
            // No sequencer asks for one.
            StoreOp::Count(_) => Err(StoreError::Invalid),
            // The model has no files to keep, to grow or to delete.
            StoreOp::SetPins { .. } | StoreOp::SetFloors { .. } => {
                Ok(Started::Ready(StoreReply::Done))
            }
            StoreOp::Drain => {
                self.draining = true;
                Ok(Started::Ready(StoreReply::Done))
            }
            StoreOp::Shutdown => self.pend(Io::Shutdown),
        }
    }

    fn lacks(&self, key: EpochKey, ranges: &[OffsetRange]) -> Vec<OffsetRange> {
        let has = self.epochs.get(&key).map(ModelEpoch::tail);
        let has = has.and_then(|tail| OffsetRange::after(Offset::ZERO, tail));
        without(ranges, has.as_slice())
    }

    fn poll(&mut self) -> Option<StoreEvent> {
        self.events.pop_front()
    }

    fn advance(&mut self, now: MonoTime, _registry_ms: u64) {
        for epoch in self.epochs.values_mut() {
            let idle_ms = now.saturating_since(epoch.last_append).as_millis() as u64;
            if epoch.marker == Marker::Open
                && !epoch.dirty
                && epoch.fence.is_none()
                && epoch.synced == epoch.records.len()
                && idle_ms >= QUIESCE_AFTER_MS
            {
                epoch.marker = Marker::Quiesced { tail: epoch.tail() };
            }
        }
    }
}

/// The generation every test view uses.
pub(crate) fn generation() -> GenerationId {
    GenerationId([0x11; 16])
}

pub(crate) fn incarnation(node: u64, boot_slot: u64) -> Incarnation {
    Incarnation {
        generation: generation(),
        node: NodeId(node),
        boot_slot: Slot(boot_slot),
    }
}

pub(crate) fn key(shard: u32, epoch: u32) -> EpochKey {
    EpochKey {
        generation: generation(),
        shard: ShardId(shard),
        epoch: Epoch::new(epoch).expect("epoch in range"),
    }
}

pub(crate) fn queue(name: &str) -> QueueName {
    QueueName::new(name).expect("valid queue name")
}

/// A record of `queue` at `at` in `key`.
pub(crate) fn record(key: EpochKey, at: u64, queue_name: &str, msg_id: Option<&str>) -> Record {
    Record::new(RecordFields {
        position: Position::new(key.generation, key.epoch, offset(at)).expect("record position"),
        queue: queue(queue_name),
        timestamp_ms: 1_800_000_000_000 + at,
        msg_id: msg_id.map(|id| Bytes::copy_from_slice(id.as_bytes())),
        headers: Bytes::new(),
        payload: Bytes::from(format!("payload-{at}")),
    })
}

/// An epoch of shard 0 with the given sequencer and replicas.
pub(crate) fn epoch_view(
    epoch: u32,
    sequencer: Incarnation,
    replicas: &[Incarnation],
    created: u64,
    phase: Phase,
) -> EpochView {
    EpochView {
        key: key(0, epoch),
        sequencer,
        replicas: replicas.to_vec(),
        dedup_window_ms: 120_000,
        created: Slot(created),
        floor: Offset::ZERO,
        superseded: (phase != Phase::Open).then_some(Slot(created + 1)),
        phase,
        last_transition_ms: 0,
        fenced: Vec::new(),
        committed_prefix: Offset::ZERO,
        durable: vec![Offset::ZERO; replicas.len()],
        decision: None,
        stopped: false,
        recovered: None,
        locations: Vec::new(),
        lacking: Vec::new(),
        evidence: Arc::default(),
    }
}

/// `view` with `node` in it, up and on the boot of slot `boot`.
pub(crate) fn with_node(view: &RegistryView, node: u64, boot: u64) -> Arc<RegistryView> {
    let mut edited = view.clone();
    let mut nodes = (*edited.nodes).clone();
    nodes.insert(
        NodeId(node),
        autobus_core::registry::NodeView {
            replica: ReplicaId(node as u32),
            rebind: None,
            key: autobus_core::id::NodeKey([0; 32]),
            url: String::new(),
            zone: None,
            roles: autobus_core::id::Roles::ALL,
            weight: 1,
            state: autobus_core::registry::NodeState::Active,
            up: true,
            boot: Some(Slot(boot)),
            binary: None,
            stopped: false,
            compared: false,
            suspected_by: BTreeMap::new(),
            banned: Vec::new(),
            changed: Slot(0),
            full: false,
        },
    );
    edited.nodes = Arc::new(nodes);
    Arc::new(edited)
}

/// A view of a one-shard cluster holding `epochs`, applied through
/// `applied`. The last epoch is current when it is open.
pub(crate) fn view(applied: u64, epochs: Vec<EpochView>) -> Arc<RegistryView> {
    let current = epochs
        .last()
        .filter(|e| e.phase == Phase::Open)
        .map(|e| e.key);
    let gate_open = epochs
        .iter()
        .filter(|e| Some(e.key) != current)
        .all(|e| matches!(e.phase, Phase::Decided | Phase::Recovered));
    let store_gate = current.filter(|_| gate_open).map(|_| {
        epochs
            .iter()
            .map(|e| {
                e.decision
                    .as_ref()
                    .map_or(e.created, |d| d.decided_at.max(e.created))
            })
            .max()
            .unwrap_or(Slot(0))
    });
    let shard = ShardView {
        shard: ShardId(0),
        current,
        high_water: epochs.last().map(|e| e.key.epoch),
        epochs: epochs.into_iter().map(Arc::new).collect(),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate,
        write_cap: None,
        id_hold: None,
    };
    Arc::new(RegistryView {
        applied: Slot(applied),
        time_ms: 0,
        tick_seq: 0,
        cluster: Arc::new(ClusterView {
            cluster_id: ClusterId([0x22; 16]),
            cluster_version: 1,
            generations: vec![generation()],
            begins: vec![Slot(0)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            voters: vec![ReplicaId(1)],
            change: None,
            configured: Slot(0),
            elected: Slot(0),
            rebalance: None,
        }),
        nodes: Arc::new(BTreeMap::new()),
        keys: Arc::new(BTreeMap::new()),
        tokens: Arc::new(BTreeMap::new()),
        shards: vec![Arc::new(shard)],
    })
}
