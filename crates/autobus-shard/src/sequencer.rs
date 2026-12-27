//! The sequencer of one shard epoch: it admits publishes, assigns
//! positions, sends each record to all R members and acknowledges it once
//! every one of them holds it in memory.
//!
//! A sequencer lives for one epoch and never resumes after a restart. It
//! stops issuing positions as soon as its epoch is superseded, and stops
//! counting storage replies when it is told to stop or sees the end of its
//! epoch fixed. Between those two points it may still complete writes that
//! all members accepted before the first fence.

use std::collections::{BTreeMap, VecDeque};
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{EpochKey, Incarnation, Member, NodeId, Offset, Slot};
use autobus_core::ingress::{InvalidPublish, MAX_MSG_ID_BYTES, Publish, PublishAck, PublishError};
use autobus_core::peer::{MAX_CHUNKED, STORE_ENVELOPE};
use autobus_core::position::Position;
use autobus_core::queue::QueueName;
use autobus_core::record::{Record, RecordFields};
use autobus_core::registry::{
    Command, CommitReport, DurableReport, EpochView, Phase, RegistryView, ShardView, window_over_ms,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Commit, Lag, Refusal, Reply, Request, Stop, Store, StoreAnswer};
use bytes::Bytes;

/// How long the sequencer waits before it repeats a store that a member
/// answered with a lag reply, or what a link did not take.
const LAG_RETRY: Duration = Duration::from_millis(50);
/// How long the sequencer waits before it repeats a store that a member
/// could not reserve space for. The shard is paused, not failing.
const STALLED_RETRY: Duration = Duration::from_millis(500);
/// How long after a commit advances it is sent on its own, unless a store
/// carried it first. Readers at the other members wait that long for a record.
const COMMIT_IDLE: Duration = Duration::from_millis(5);
/// Retries of one message ID that may wait on the append in flight.
const MAX_JOINED: usize = 64;

/// How long a closed epoch may take to recover before its sequencer puts on
/// record what it heard. Most are done long before, and need none of it.
const TELL_AFTER: Duration = Duration::from_secs(1);

/// How long it waits before it offers the registry the same again.
const TELL_AGAIN: Duration = Duration::from_secs(5);

/// Identifies one publish to its caller.
pub type Token = u64;

/// Bounds of one sequencer, set by its node.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Limits {
    /// Records that may wait for commit at once.
    pub max_pending_records: usize,
    /// Encoded bytes that may wait for commit at once.
    pub max_pending_bytes: u64,
    /// Message IDs the table may hold.
    pub max_ids: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_pending_records: 4_096,
            max_pending_bytes: 64 << 20,
            max_ids: 1 << 20,
        }
    }
}

/// What the host must do for the sequencer.
#[derive(Clone, Debug, PartialEq)]
pub enum Output {
    /// Send `request` to `to`. The node's own replica is addressed like any
    /// other.
    Send {
        /// The member's node.
        to: NodeId,
        /// The message.
        request: Request,
    },
    /// Answer the publish `token`.
    Ack {
        /// The publish.
        token: Token,
        /// Its outcome.
        result: Result<PublishAck, PublishError>,
    },
    /// Propose `command` to the registry.
    Propose(Command),
    /// Send `reply` to `to`.
    Reply {
        /// The peer.
        to: NodeId,
        /// The message.
        reply: Reply,
    },
    /// A request needs the registry applied through `through`.
    CatchUp {
        /// The slot the request required.
        through: Slot,
    },
}

/// What the sequencer knows of message IDs from before its epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdReadiness {
    /// Nothing came before: the table is complete as it stands. This is
    /// honoured only when the shard's history holds no other epoch. With
    /// any predecessor in it the table counts as incomplete, whatever the
    /// caller believes.
    Ready,
    /// Earlier epochs may hold IDs still inside their window. Until they
    /// are loaded with [`Sequencer::load_ids`], publishes with a message ID
    /// wait a full window from the moment every earlier epoch is recovered.
    Incomplete,
}

// Whether the record at `position` is in a loss that the registry shows, or
// may have been. An epoch leaves the registry once all of it is trimmed, and
// its losses with it. No window for one of its IDs is open by then.
fn is_gone(shard: &ShardView, position: Position) -> bool {
    let Some(epoch) = shard.epoch(position.epoch_key(shard.shard)) else {
        return true;
    };
    let mut losses = epoch.decision.iter().flat_map(|decision| &decision.losses);
    losses.any(|loss| loss.contains(position.offset()))
}

// A hold of the registry on message IDs, as this sequencer honours it. Two
// clocks measure it, and it is over when one of them proves that. The local
// one knows nothing of the time before the hold was applied here. That is
// most of it where a shard moves while the hold runs, and without the other
// clock every move would start it anew.
#[derive(Clone, Copy, Debug)]
struct Held {
    // The slot that started it.
    since: Slot,
    // When it began in registry time, once that is known.
    base_ms: Option<u64>,
    window_ms: u64,
    // When it ends on the local clock.
    until: MonoTime,
}

impl Held {
    fn is_over(&self, now: MonoTime, time_ms: u64) -> bool {
        let is_old = |base_ms| time_ms.saturating_sub(base_ms) >= window_over_ms(self.window_ms);
        now >= self.until || self.base_ms.is_some_and(is_old)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum State {
    // Issuing positions.
    Active,
    // No new positions: superseded, or a reseat is requested. Replies for
    // records already sent still count.
    Closed,
    // Commit is frozen for good.
    Stopped,
}

#[derive(Debug)]
struct PendingRecord {
    record: Record,
    // The publish that produced it and every retry that joined it.
    tokens: Vec<Token>,
}

#[derive(Debug)]
enum IdState {
    Pending,
    Committed { at: MonoTime },
}

#[derive(Debug)]
struct IdEntry {
    position: Position,
    state: IdState,
    // The window of the epoch that appended it. A later epoch with a
    // shorter window does not shorten it.
    window: Duration,
}

#[derive(Clone, Copy, Debug, Default)]
struct MemberState {
    // Highest contiguous tail the member reported.
    tail: Offset,
    // Highest offset ever sent to the member.
    sent: Offset,
    // Send again from after this offset: the member answered that it did
    // not take what was sent.
    resend_from: Option<Offset>,
    // Highest commit sent to the member.
    commit_sent: Offset,
    durable: Option<Offset>,
    // When the oldest unanswered store was sent.
    awaiting_since: Option<MonoTime>,
    // When the member first answered with a lag reply it has not cured.
    lag_since: Option<MonoTime>,
    // When to repeat a store after a lag reply.
    retry_at: Option<MonoTime>,
    // The member could not reserve space for a capped write: the highest
    // offset sent to it when it said so. Nothing past a blocked store is
    // issued until the member reports holding it.
    blocked: Option<Offset>,
    // The store it is blocked on found its disk full.
    is_full: bool,
    // The member said it will not store for this epoch.
    refused: bool,
}

impl MemberState {
    fn clear_failure_timers(&mut self) {
        self.awaiting_since = None;
        self.lag_since = None;
    }
}

/// The sequencer of one epoch.
#[derive(Debug)]
pub struct Sequencer {
    key: EpochKey,
    me: Incarnation,
    members: Vec<Member>,
    progress: Vec<MemberState>,
    dedup_window: Duration,
    limits: Limits,
    view: Arc<RegistryView>,
    state: State,
    committed: Offset,
    // Records after `committed`, in offset order.
    pending: VecDeque<PendingRecord>,
    pending_bytes: u64,
    // Encoded bytes of every record this epoch admitted.
    admitted_bytes: u64,
    last_timestamp_ms: u64,
    ids: BTreeMap<(QueueName, Bytes), IdEntry>,
    // Whether the table holds every ID of earlier epochs that could still
    // be inside its window.
    ids_complete: bool,
    // A publish with a message ID was taken on the strength of a wait,
    // not of a complete table. From then on the table holds entries of
    // this epoch that history knows nothing of, and forgets them as they
    // run out. No history is loaded beside them any more, whatever
    // starts a wait again later.
    history_closed: bool,
    // When the wait for an incomplete table started: when this sequencer
    // first saw every earlier epoch recovered, or a loss declared after
    // that. It is not when the sequencer started: a record that recovery
    // accepts later would otherwise escape the wait.
    recovered_at: Option<MonoTime>,
    // The last hold of the registry.
    id_hold: Option<Held>,
    // The slot members must have applied before they store: the highest
    // registry state any admission so far relied on.
    required_slot: Slot,
    // When to send the commit on its own.
    commit_due: Option<MonoTime>,
    // When a new epoch was last asked for, while this one is current.
    reseat_asked: Option<MonoTime>,
    // Whether the store of this node is full. The registry can know less.
    is_full: bool,
    // When the registry is told what this sequencer heard of its closed
    // epoch.
    tell_at: Option<MonoTime>,
}

impl Sequencer {
    /// A sequencer for `epoch`, run by the incarnation `me`, which must be
    /// the sequencer the assignment names.
    pub fn new(
        epoch: &EpochView,
        me: Incarnation,
        view: Arc<RegistryView>,
        limits: Limits,
        id_readiness: IdReadiness,
        now: MonoTime,
    ) -> Self {
        let members: Vec<Member> = epoch
            .replicas
            .iter()
            .map(|replica| Member {
                key: epoch.key,
                sequencer: epoch.sequencer,
                replica: *replica,
            })
            .collect();
        // The table is complete from the start only if nothing came before.
        // A predecessor may hold IDs still inside their window, recovered
        // or not.
        let alone = view
            .shard(epoch.key.shard)
            .is_some_and(|shard| shard.epochs.iter().all(|other| other.key == epoch.key));
        let mut sequencer = Self {
            key: epoch.key,
            me,
            progress: vec![MemberState::default(); members.len()],
            members,
            dedup_window: Duration::from_millis(epoch.dedup_window_ms),
            limits,
            view: Arc::clone(&view),
            state: State::Active,
            committed: Offset::ZERO,
            pending: VecDeque::new(),
            pending_bytes: 0,
            admitted_bytes: 0,
            last_timestamp_ms: 0,
            ids: BTreeMap::new(),
            ids_complete: alone && id_readiness == IdReadiness::Ready,
            history_closed: false,
            recovered_at: None,
            id_hold: None,
            required_slot: epoch.created,
            commit_due: None,
            reseat_asked: None,
            is_full: false,
            tell_at: None,
        };
        let mut out = Vec::new();
        sequencer.on_view(now, view, &mut out);
        sequencer
    }

    /// The epoch this sequencer runs.
    pub fn key(&self) -> EpochKey {
        self.key
    }

    /// The highest offset every member reported holding.
    pub fn committed(&self) -> Offset {
        self.committed
    }

    /// The timestamp of the last record it assigned, or zero before the
    /// first. None in its epoch is later.
    pub fn newest_ms(&self) -> u64 {
        self.last_timestamp_ms
    }

    /// Whether the sequencer still issues positions.
    pub fn is_active(&self) -> bool {
        self.state == State::Active
    }

    /// Whether the table holds every message ID still inside its window:
    /// nothing came before this epoch, or what came before was loaded.
    pub fn ids_complete(&self) -> bool {
        self.ids_complete
    }

    /// Encoded bytes of every record this epoch admitted, committed or not.
    pub fn admitted_bytes(&self) -> u64 {
        self.admitted_bytes
    }

    /// Loads the message IDs that survive in earlier epochs, in history
    /// order, each with the window of the epoch that appended it, and marks
    /// the table complete.
    ///
    /// A later position of the same ID replaces an earlier one. Entries of
    /// this epoch are kept. The windows restart now: when each record was
    /// committed is not known, and a longer wait is always safe.
    ///
    /// Returns `false` and loads nothing if an earlier epoch is not
    /// recovered yet, if the IDs do not fit the table, or if the
    /// sequencer has already waited out a window instead and takes
    /// publishes with IDs. Otherwise it keeps waiting.
    pub fn load_ids(
        &mut self,
        ids: impl IntoIterator<Item = (QueueName, Bytes, Position, u64)>,
        now: MonoTime,
    ) -> bool {
        if self.recovered_at.is_none() || !self.wants_ids(now) {
            return false;
        }
        let mut loaded: BTreeMap<(QueueName, Bytes), IdEntry> = BTreeMap::new();
        let mut new = 0;
        for (queue, msg_id, position, window_ms) in ids {
            let key = (queue, msg_id);
            // History can hold far more than the table may. Stop at the
            // first ID that does not fit rather than collect them all.
            if !self.ids.contains_key(&key) && !loaded.contains_key(&key) {
                new += 1;
                if self.ids.len() + new > self.limits.max_ids {
                    return false;
                }
            }
            loaded.insert(
                key,
                IdEntry {
                    position,
                    state: IdState::Committed { at: now },
                    window: Duration::from_millis(window_ms),
                },
            );
        }
        for (key, entry) in loaded {
            // What this epoch appended or has in flight is newer than
            // anything history holds.
            self.ids.entry(key).or_insert(entry);
        }
        self.ids_complete = true;
        true
    }

    /// Adopts a newer applied registry state.
    pub fn on_view(&mut self, now: MonoTime, view: Arc<RegistryView>, out: &mut Vec<Output>) {
        if view.applied < self.view.applied {
            return;
        }
        self.view = Arc::clone(&view);
        let Some(shard) = view.shard(self.key.shard) else {
            return;
        };
        match shard.epoch(self.key) {
            // The registry dropped the epoch, so it was recovered long ago.
            None => self.freeze(out),
            Some(epoch) if epoch.decision.is_some() => self.freeze(out),
            Some(epoch) if epoch.superseded.is_some() => self.close(),
            Some(_) => {}
        }
        if let Some(epoch) = shard.epoch(self.key) {
            self.put_on_record(now, epoch, out);
        }
        if let Some(gate) = shard.store_gate {
            self.required_slot = self.required_slot.max(gate);
        }
        if self.recovered_at.is_none() && shard.unresolved().next().is_none() {
            self.recovered_at = Some(now);
        }
        let Some(hold) = shard.id_hold else {
            return;
        };
        if let Some(held) = self
            .id_hold
            .as_mut()
            .filter(|held| held.since == hold.since)
        {
            held.base_ms = hold.base_ms;
        } else {
            self.id_hold = Some(Held {
                since: hold.since,
                base_ms: hold.base_ms,
                window_ms: hold.window_ms,
                until: now + Duration::from_millis(hold.window_ms),
            });
            // A loss was declared after recovery. What an incomplete table
            // does not know is uncertain again from here, for the longest
            // window of the shard and not only for the hold's own.
            if !self.ids_complete && self.recovered_at.is_some() {
                self.recovered_at = Some(now);
            }
        }
    }

    /// Admits or refuses one publish. `wall_ms` is the node's wall clock in
    /// milliseconds since the Unix epoch.
    pub fn publish(
        &mut self,
        now: MonoTime,
        wall_ms: u64,
        token: Token,
        publish: Publish,
        out: &mut Vec<Output>,
    ) {
        match self.admit(now, wall_ms, token, publish, out) {
            Ok(()) => {}
            Err(result) => out.push(Output::Ack { token, result }),
        }
    }

    /// Whether a publish with a message ID would be admitted now, as far as
    /// message IDs go: every earlier epoch is recovered, no hold after a
    /// loss is running, and the table is complete or its wait is over. A
    /// host tells publishers this rather than guess it from the registry.
    pub fn ids_ready(&self, now: MonoTime) -> bool {
        let Some(recovered_at) = self.recovered_at else {
            return false;
        };
        let time_ms = self.view.time_ms;
        if self.id_hold.is_some_and(|held| !held.is_over(now, time_ms)) {
            return false;
        }
        if self.ids_complete {
            return true;
        }
        now.saturating_since(recovered_at) >= self.longest_window()
    }

    // The longest window an ID of this shard can still be inside: earlier
    // epochs may have had a longer one than this.
    fn longest_window(&self) -> Duration {
        self.view
            .shard(self.key.shard)
            .into_iter()
            .flat_map(|shard| shard.epochs.iter())
            .map(|epoch| epoch.dedup_window_ms)
            .max()
            .map_or(self.dedup_window, Duration::from_millis)
            .max(self.dedup_window)
    }

    /// Whether the message IDs of earlier epochs can still be loaded: the
    /// sequencer runs, lacks them, and has not yet waited out a window in
    /// their place. Once it has, it takes publishes with IDs and forgets
    /// entries as they run out. What history held then no longer belongs
    /// beside what it holds: an old position of an ID could come back to
    /// life next to a newer one that was forgotten. That stays so when a
    /// loss declared later starts the wait again.
    pub fn wants_ids(&self, now: MonoTime) -> bool {
        self.state == State::Active
            && !self.ids_complete
            && !self.history_closed
            && self
                .recovered_at
                .is_none_or(|at| now.saturating_since(at) < self.longest_window())
    }

    // `Err` carries an immediate outcome: a refusal, or the position of an
    // earlier append with the same message ID.
    fn admit(
        &mut self,
        now: MonoTime,
        wall_ms: u64,
        token: Token,
        publish: Publish,
        out: &mut Vec<Output>,
    ) -> Result<(), Result<PublishAck, PublishError>> {
        if self.state != State::Active {
            return Err(Err(PublishError::ShardUnavailable));
        }
        // The edge that took the publish has checked its size. It may be
        // another node's edge, and what is stored here has to fit a link
        // whoever let it in.
        let payload = publish.headers.len() + publish.payload.len();
        if payload > self.view.cluster.max_payload as usize {
            return Err(Err(PublishError::Invalid(InvalidPublish::TooLarge)));
        }
        if publish
            .msg_id
            .as_ref()
            .is_some_and(|id| id.is_empty() || id.len() > MAX_MSG_ID_BYTES)
        {
            return Err(Err(PublishError::Invalid(InvalidPublish::MsgId)));
        }
        if let Some(expected) = publish.expected_generation
            && expected != self.key.generation
        {
            return Err(Err(PublishError::GenerationChanged {
                active: self.key.generation,
            }));
        }
        let window_ms = self.dedup_window.as_millis() as u64;
        if publish.min_dedup_ms.is_some_and(|min| min > window_ms) {
            return Err(Err(PublishError::DedupWindowTooShort {
                effective_ms: window_ms,
            }));
        }
        let view = Arc::clone(&self.view);
        let shard = view
            .shard(self.key.shard)
            .ok_or(Err(PublishError::ShardUnavailable))?;
        if shard.store_gate.is_none() {
            return Err(Err(PublishError::RecoveryInProgress));
        }
        let ids_ready = self.ids_ready(now);
        if let Some(msg_id) = publish.msg_id.as_ref().filter(|_| ids_ready) {
            let id_key = (publish.queue.clone(), msg_id.clone());
            // One whose record was declared lost after the history was read is
            // free again: nothing is left that this could be a repetition of.
            let known = self.ids.get(&id_key);
            match known.filter(|entry| !is_gone(shard, entry.position)) {
                Some(entry) if matches!(entry.state, IdState::Pending) => {
                    // The retry joins the append in flight and learns its
                    // outcome with it.
                    let position = entry.position;
                    return match self.pending_at(position.offset()) {
                        Some(record) if record.tokens.len() < MAX_JOINED => {
                            record.tokens.push(token);
                            Ok(())
                        }
                        // The append is in flight and this retry cannot
                        // wait on it: its outcome is not known here.
                        _ => Err(Err(PublishError::UnknownOutcome)),
                    };
                }
                Some(IdEntry {
                    position,
                    state: IdState::Committed { at },
                    window,
                }) if now.saturating_since(*at) < *window => {
                    return Err(Ok(PublishAck {
                        shard: self.key.shard,
                        position: *position,
                        duplicate: true,
                    }));
                }
                _ => {}
            }
        }
        // What is new needs room at every member. A repeated publish does not:
        // it has its answer by now.
        self.find_room(now, out).map_err(Err)?;
        if publish.msg_id.is_some() {
            if !ids_ready {
                return Err(Err(PublishError::IdNotReady));
            }
            self.expire_ids(now);
            if self.ids.len() >= self.limits.max_ids {
                return Err(Err(PublishError::CapacityExhausted));
            }
        }
        // A member that could not reserve space pauses the whole shard: no
        // position is issued past a blocked store.
        let mut blocked = self.progress.iter().filter(|p| p.blocked.is_some());
        if blocked.clone().any(|progress| progress.is_full) {
            return Err(Err(PublishError::CapacityExhausted));
        }
        if blocked.next().is_some() {
            return Err(Err(PublishError::WriteCapReached));
        }
        let Some(offset) = self.next_offset() else {
            // The epoch is out of offsets. A new one is needed and nobody
            // is at fault.
            self.request_reseat(now, Vec::new(), out);
            return Err(Err(PublishError::ShardUnavailable));
        };
        let position = Position::new(self.key.generation, self.key.epoch, offset)
            .expect("an assigned offset is never zero");
        // Timestamps never go back within an epoch, whatever the wall
        // clock does.
        let timestamp_ms = wall_ms.max(self.last_timestamp_ms);
        let msg_id = publish.msg_id.clone();
        let record = Record::new(RecordFields {
            position,
            queue: publish.queue.clone(),
            timestamp_ms,
            msg_id: publish.msg_id,
            headers: publish.headers,
            payload: publish.payload,
        });
        let bytes = record.encoded_len() as u64;
        if self.pending.len() >= self.limits.max_pending_records
            || self.pending_bytes + bytes > self.limits.max_pending_bytes
        {
            return Err(Err(PublishError::CapacityExhausted));
        }
        if let Some(cap) = shard.write_cap {
            let settings = &view.cluster.settings;
            let aged =
                view.time_ms.saturating_sub(cap.since_ms) >= settings.unrecovered_write_cap_age_ms;
            // An earlier successor that never reported its usage leaves no
            // budget at all.
            let within = cap.used_bytes.is_some_and(|used| {
                used + self.admitted_bytes + bytes <= settings.unrecovered_write_cap_bytes
            });
            if aged || !within {
                return Err(Err(PublishError::WriteCapReached));
            }
        }
        // The admission relied on this view: an open gate, and perhaps a
        // lifted budget or hold. A member must have applied as much before
        // it stores the record.
        self.required_slot = self.required_slot.max(view.applied);
        self.last_timestamp_ms = timestamp_ms;
        self.pending_bytes += bytes;
        self.admitted_bytes += bytes;
        if let Some(msg_id) = msg_id {
            // Only now does the table hold something history does not
            // know. A publish that was refused on the way here left it
            // as it was, and history can still be loaded.
            if !self.ids_complete {
                self.history_closed = true;
            }
            self.ids.insert(
                (publish.queue, msg_id),
                IdEntry {
                    position,
                    state: IdState::Pending,
                    window: self.dedup_window,
                },
            );
        }
        self.pending.push_back(PendingRecord {
            record,
            tokens: vec![token],
        });
        for index in 0..self.members.len() {
            self.send_from(now, index, out);
        }
        Ok(())
    }

    /// Handles a reply or report from a member.
    pub fn on_reply(&mut self, now: MonoTime, reply: Reply, out: &mut Vec<Output>) {
        if self.state == State::Stopped {
            return;
        }
        match reply {
            Reply::Store {
                member,
                responder,
                answer,
            } => {
                // A reply counts only for the assignment it was sent under.
                let Some(index) = self.members.iter().position(|m| *m == member) else {
                    return;
                };
                if responder != member.replica {
                    return;
                }
                self.on_answer(now, index, answer, out);
            }
            Reply::Durable { member, through } => {
                if let Some(index) = self.members.iter().position(|m| *m == member) {
                    let progress = &mut self.progress[index];
                    progress.durable = Some(progress.durable.map_or(through, |d| d.max(through)));
                }
            }
            _ => {}
        }
    }

    fn on_answer(
        &mut self,
        now: MonoTime,
        index: usize,
        answer: StoreAnswer,
        out: &mut Vec<Output>,
    ) {
        match answer {
            StoreAnswer::Stored { tail } => {
                let progress = &mut self.progress[index];
                // A member cannot hold what was never sent to it.
                let tail = tail.min(progress.sent);
                if tail <= progress.tail {
                    return;
                }
                progress.tail = tail;
                progress.lag_since = None;
                // An earlier store answered late says nothing about the
                // blocked one: only holding it lifts the pause.
                if progress.blocked.is_some_and(|through| tail >= through) {
                    progress.blocked = None;
                    progress.is_full = false;
                }
                if progress.resend_from.is_some_and(|from| tail > from) {
                    progress.resend_from = Some(tail);
                }
                let caught_up = tail >= progress.sent;
                if caught_up {
                    // Nothing is outstanding: no retry or timeout is owed.
                    progress.resend_from = None;
                    progress.retry_at = None;
                    progress.awaiting_since = None;
                } else if progress.awaiting_since.is_some() {
                    progress.awaiting_since = Some(now);
                }
                self.advance_commit(now, out);
                if caught_up {
                    // Records admitted while a retry was owed were left
                    // for it to carry. The retry is cancelled, so they go
                    // now: otherwise nothing would ever send them.
                    self.send_from(now, index, out);
                }
            }
            StoreAnswer::Lag(lag) => {
                let active = self.state == State::Active;
                let progress = &mut self.progress[index];
                // A late answer to a store the member has since taken.
                if progress.tail >= progress.sent {
                    return;
                }
                progress.resend_from = Some(progress.tail);
                progress.awaiting_since = None;
                let delay = match lag {
                    // A paused shard is not a failing member: this spends
                    // no budget and asks for no reseat.
                    Lag::RecoveryStalled => {
                        progress.blocked = Some(progress.sent);
                        progress.is_full = false;
                        progress.lag_since = None;
                        STALLED_RETRY
                    }
                    // The budget runs whether or not the member was paused
                    // before: a member that only ever answers busy must not
                    // hide behind an old pause.
                    Lag::Behind { .. } | Lag::Busy => {
                        if active {
                            progress.lag_since.get_or_insert(now);
                        }
                        LAG_RETRY
                    }
                };
                progress.retry_at = Some(now + delay);
            }
            StoreAnswer::Refused(Refusal::Hole { expected }) => {
                let floor = Offset::new(expected.get().saturating_sub(1)).unwrap_or(Offset::ZERO);
                let progress = &mut self.progress[index];
                // A late answer: the member has since reported more than
                // it says it lacks.
                if floor < progress.tail || progress.tail >= progress.sent {
                    return;
                }
                // The member lost track of where it was. Resend from what
                // it expects.
                progress.resend_from = Some(floor);
                progress.retry_at = None;
                self.send_from(now, index, out);
            }
            // Someone sealed the epoch: it is superseded and a reseat would
            // be rejected.
            StoreAnswer::Refused(Refusal::Fenced) => {
                let progress = &mut self.progress[index];
                progress.refused = true;
                progress.retry_at = None;
                progress.clear_failure_timers();
                self.close();
            }
            // A store that was sent more than once, and all of it is trimmed by
            // now. Only what every member holds is ever trimmed, so the
            // member has long said so.
            StoreAnswer::Refused(Refusal::Trimmed { .. }) => {}
            // It holds everything by now.
            StoreAnswer::Refused(Refusal::Full)
                if self.progress[index].tail >= self.progress[index].sent => {}
            // Without room elsewhere the epoch would end and none begin. So
            // it stays, and waits for room here or there.
            StoreAnswer::Refused(Refusal::Full)
                if self.state == State::Active
                    && !self
                        .view
                        .has_place_besides(self.members[index].replica.node) =>
            {
                let progress = &mut self.progress[index];
                progress.resend_from = Some(progress.tail);
                progress.blocked = Some(progress.sent);
                progress.is_full = true;
                progress.clear_failure_timers();
                progress.retry_at = Some(now + STALLED_RETRY);
            }
            StoreAnswer::Refused(_) => {
                self.progress[index].refused = true;
                let node = self.members[index].replica.node;
                self.request_reseat(now, vec![node], out);
            }
        }
    }

    /// Whether this node is a member of the epoch as well.
    pub fn stores_here(&self) -> bool {
        self.members.iter().any(|member| member.replica == self.me)
    }

    /// Notes whether the store of this node has a full disk.
    pub fn set_full(&mut self, full: bool) {
        self.is_full = full;
    }

    // Fails if a member is known to have no room. Then others get the shard,
    // if they have some. The registry has to know first which member it is, or
    // it could take the same ones again.
    fn find_room(&mut self, now: MonoTime, out: &mut Vec<Output>) -> Result<(), PublishError> {
        let full = |node: &NodeId| self.view.nodes.get(node).is_some_and(|node| node.full);
        let here = self.is_full && self.stores_here();
        let mut members = self.members.iter().map(|member| &member.replica.node);
        if !here && !members.any(full) {
            return Ok(());
        }
        if self.view.has_place() && (!here || full(&self.me.node)) {
            self.request_reseat(now, Vec::new(), out);
            return Err(PublishError::ShardUnavailable);
        }
        Err(PublishError::CapacityExhausted)
    }

    /// Handles a request to stop for good, which arrived from `from`.
    pub fn on_stop(&mut self, from: NodeId, stop: Stop, out: &mut Vec<Output>) {
        if stop.key != self.key || stop.sequencer != self.me {
            return;
        }
        if self.view.applied < stop.required_slot {
            out.push(Output::CatchUp {
                through: stop.required_slot,
            });
            out.push(Output::Reply {
                to: from,
                reply: Reply::StopBehind {
                    key: self.key,
                    sequencer: self.me,
                    applied: self.view.applied,
                },
            });
            return;
        }
        // Only a superseded sequencer is stopped. One that still runs the
        // current epoch does not freeze on a peer's word.
        let superseded = self
            .view
            .epoch(self.key)
            .is_none_or(|epoch| epoch.superseded.is_some());
        if !superseded {
            return;
        }
        self.freeze(out);
        out.push(Output::Reply {
            to: from,
            reply: Reply::Stopped {
                key: self.key,
                sequencer: self.me,
                committed: self.committed,
            },
        });
    }

    /// Runs whatever is due at `now`.
    pub fn on_timeout(&mut self, now: MonoTime, out: &mut Vec<Output>) {
        if self.state == State::Stopped {
            return;
        }
        let settings = self.view.cluster.settings.clone();
        let store_timeout = Duration::from_millis(settings.store_timeout_ms);
        let lag_budget = Duration::from_millis(settings.lag_reply_budget_ms);
        let mut failed = Vec::new();
        for index in 0..self.members.len() {
            let progress = self.progress[index];
            let silent = progress
                .awaiting_since
                .is_some_and(|since| now.saturating_since(since) >= store_timeout);
            let lagging = progress
                .lag_since
                .is_some_and(|since| now.saturating_since(since) >= lag_budget);
            if silent || lagging {
                failed.push(self.members[index].replica.node);
            } else if progress.retry_at.is_some_and(|at| now >= at) {
                self.progress[index].retry_at = None;
                self.send_from(now, index, out);
            }
        }
        let is_due = |asked| now.saturating_since(asked) >= store_timeout;
        if !failed.is_empty() || self.reseat_asked.is_some_and(is_due) {
            self.request_reseat(now, failed, out);
        }
        if self.commit_due.is_some_and(|at| now >= at) {
            self.commit_due = None;
            for index in 0..self.members.len() {
                let progress = &mut self.progress[index];
                if progress.commit_sent < self.committed && !progress.refused {
                    progress.commit_sent = self.committed;
                    out.push(Output::Send {
                        to: self.members[index].replica.node,
                        request: Request::Commit(Commit {
                            member: self.members[index],
                            committed: self.committed,
                        }),
                    });
                }
            }
        }
    }

    /// A link to the boot `peer` of a member's node came up. The commit
    /// is sent to that member again: one that went out on the link before
    /// may never have arrived, and nothing else would send it until the
    /// next store, so a reader on that node would wait for records it
    /// already holds.
    pub fn on_link_up(&mut self, peer: Incarnation, out: &mut Vec<Output>) {
        if self.state != State::Active || self.committed == Offset::ZERO {
            return;
        }
        for index in 0..self.members.len() {
            if self.members[index].replica != peer || self.progress[index].refused {
                continue;
            }
            self.progress[index].commit_sent = self.committed;
            out.push(Output::Send {
                to: peer.node,
                request: Request::Commit(Commit {
                    member: self.members[index],
                    committed: self.committed,
                }),
            });
        }
    }

    /// A request of this sequencer was not taken for sending: the link
    /// was down or its queue full. The member was told nothing, so what
    /// the request carried is owed again after a pause, without waiting
    /// for a timeout that would ask for a new epoch.
    pub fn on_unsent(&mut self, now: MonoTime, request: &Request) {
        let member = match request {
            Request::Commit(commit) => commit.member,
            Request::Store(store) => store.member,
            _ => return,
        };
        let Some(index) = self.members.iter().position(|known| *known == member) else {
            return;
        };
        let progress = &mut self.progress[index];
        if progress.refused {
            return;
        }
        // Whatever the request said of the commit, the member was not
        // told. A store that did not leave owes it as much as a commit
        // does: the retry of the store may be called off by an answer to
        // an earlier one, and then nothing else would carry it.
        progress.commit_sent = Offset::ZERO;
        if matches!(request, Request::Store(_)) {
            progress.resend_from = Some(progress.tail);
            progress.retry_at.get_or_insert(now + LAG_RETRY);
        }
        if self.committed > Offset::ZERO {
            self.commit_due.get_or_insert(now + LAG_RETRY);
        }
    }

    /// When [`on_timeout`](Self::on_timeout) next has something to do.
    pub fn next_deadline(&self) -> Option<MonoTime> {
        if self.state == State::Stopped {
            return None;
        }
        let settings = &self.view.cluster.settings;
        let store_timeout = Duration::from_millis(settings.store_timeout_ms);
        let lag_budget = Duration::from_millis(settings.lag_reply_budget_ms);
        let per_member = self.progress.iter().flat_map(|progress| {
            [
                progress.awaiting_since.map(|at| at + store_timeout),
                progress.lag_since.map(|at| at + lag_budget),
                progress.retry_at,
            ]
        });
        per_member
            .chain([
                self.commit_due,
                self.reseat_asked.map(|at| at + store_timeout),
            ])
            .flatten()
            .min()
    }

    fn next_offset(&self) -> Option<Offset> {
        Offset::new(self.committed.get() + self.pending.len() as u64)?.next()
    }

    fn pending_at(&mut self, offset: Offset) -> Option<&mut PendingRecord> {
        let index = offset.get().checked_sub(self.committed.get() + 1)?;
        self.pending.get_mut(usize::try_from(index).ok()?)
    }

    // Sends member `index` every record it has not been sent yet, or again
    // from where it said it stands.
    fn send_from(&mut self, now: MonoTime, index: usize, out: &mut Vec<Output>) {
        let active = self.state == State::Active;
        let committed = self.committed;
        let progress = &mut self.progress[index];
        if progress.refused || progress.retry_at.is_some() {
            return;
        }
        let after = progress
            .resend_from
            .take()
            .unwrap_or(progress.sent)
            .max(committed);
        let skip = (after.get() - committed.get()) as usize;
        // A member that could not reserve space is offered nothing past the
        // store it is blocked on. A record it has never been sent would
        // only make the reservation larger and keep it failing.
        let blocked = progress.blocked;
        // One store is one message of a link, which has a largest size.
        // A member that has fallen behind by more than that is sent what
        // fits, and the rest when it has taken this. The first record
        // always goes: a single record fits by the cluster's own limit.
        let mut bytes = STORE_ENVELOPE;
        let records: Vec<Record> = self
            .pending
            .iter()
            .skip(skip)
            .map(|pending| pending.record.clone())
            .take_while(|record| {
                blocked.is_none_or(|through| record.position().offset() <= through)
            })
            .take_while(|record| {
                let first = bytes == STORE_ENVELOPE;
                bytes += record.encoded_len();
                first || bytes <= MAX_CHUNKED
            })
            .collect();
        let Some(last) = records.last() else {
            return;
        };
        // What the member is sent now is what it can hold. After a resend
        // from further back that is less than it was sent before, and the
        // next stretch follows once it reports this one.
        progress.sent = last.position().offset();
        progress.commit_sent = committed;
        // A superseded sequencer cannot ask for a reseat, so it keeps no
        // failure timers.
        if active {
            progress.awaiting_since.get_or_insert(now);
        }
        out.push(Output::Send {
            to: self.members[index].replica.node,
            request: Request::Store(Store {
                member: self.members[index],
                required_slot: self.required_slot,
                committed,
                records,
            }),
        });
        // The store carried the commit. If every member now has it, no
        // commit of its own is owed.
        if self
            .progress
            .iter()
            .all(|progress| progress.refused || progress.commit_sent >= committed)
        {
            self.commit_due = None;
        }
    }

    fn advance_commit(&mut self, now: MonoTime, out: &mut Vec<Output>) {
        let committed = self
            .progress
            .iter()
            .map(|progress| progress.tail)
            .min()
            .unwrap_or(Offset::ZERO);
        let before = self.committed;
        while self.committed < committed {
            let Some(done) = self.pending.pop_front() else {
                break;
            };
            let position = done.record.position();
            self.committed = position.offset();
            self.pending_bytes -= done.record.encoded_len() as u64;
            if let Some(msg_id) = done.record.msg_id() {
                let id_key = (done.record.queue().clone(), msg_id.clone());
                if let Some(entry) = self.ids.get_mut(&id_key) {
                    entry.state = IdState::Committed { at: now };
                }
            }
            // The first token appended the record. The others retried the
            // same message ID while it was in flight.
            for (order, token) in done.tokens.into_iter().enumerate() {
                out.push(Output::Ack {
                    token,
                    result: Ok(PublishAck {
                        shard: self.key.shard,
                        position,
                        duplicate: order > 0,
                    }),
                });
            }
        }
        // Members learn the commit from the next store, or from a commit
        // of its own if no store follows soon.
        if self.committed > before {
            // One that a link did not take is owed later than this, and does
            // not hold up the members that can be reached.
            let soon = now + COMMIT_IDLE;
            self.commit_due = Some(self.commit_due.map_or(soon, |due| due.min(soon)));
        }
    }

    fn expire_ids(&mut self, now: MonoTime) {
        if self.ids.len() < self.limits.max_ids {
            return;
        }
        self.ids.retain(|_, entry| match entry.state {
            IdState::Pending => true,
            IdState::Committed { at } => now.saturating_since(at) < entry.window,
        });
    }

    // Stops issuing positions. Records already sent can still commit, but
    // no member is timed out any more: there is nothing left to ask for.
    fn close(&mut self) {
        if self.state == State::Active {
            self.state = State::Closed;
        }
        let superseded = self
            .view
            .epoch(self.key)
            .is_none_or(|epoch| epoch.superseded.is_some());
        if superseded {
            self.reseat_asked = None;
            for progress in &mut self.progress {
                progress.clear_failure_timers();
            }
        }
    }

    // Tells the registry what this sequencer heard of its closed epoch and
    // the record lacks: how far it committed, and how far each member
    // synced. Nobody else heard all of that. What all members are known to
    // have synced needs no new copies, and a member that is gone for good
    // cannot say it again. The word of one that is shut out counts for nothing,
    // and with it in there the registry would take none of the others.
    fn put_on_record(&mut self, now: MonoTime, epoch: &EpochView, out: &mut Vec<Output>) {
        let open_end = matches!(epoch.phase, Phase::Closing | Phase::Fenced | Phase::Decided);
        if epoch.superseded.is_none() || !open_end {
            return;
        }
        // Past the end that was fixed nothing means anything any more.
        let end = epoch
            .decision
            .as_ref()
            .map_or(Offset::MAX, |decision| decision.end);
        let committed = self.committed.min(end);
        let commits: Vec<CommitReport> = (committed > epoch.committed_prefix)
            .then_some(CommitReport {
                key: self.key,
                sequencer: self.me,
                committed,
            })
            .into_iter()
            .collect();
        let durable: Vec<DurableReport> = self
            .members
            .iter()
            .zip(&self.progress)
            .enumerate()
            .filter(|(_, (member, _))| !self.view.is_shut_out(member.replica))
            .filter_map(|(at, (member, progress))| {
                let through = progress.durable?.min(end);
                let known = epoch.durable.get(at).copied().unwrap_or(Offset::ZERO);
                (through > known).then_some(DurableReport {
                    member: *member,
                    through,
                })
            })
            .collect();
        if commits.is_empty() && durable.is_empty() {
            return;
        }
        // Once told it shows in the record soon, or it was turned down,
        // and then saying it again at once does not help.
        if now < *self.tell_at.get_or_insert(now + TELL_AFTER) {
            return;
        }
        self.tell_at = Some(now + TELL_AGAIN);
        out.push(Output::Propose(Command::AdvanceProven {
            key: self.key,
            commits,
            durable,
        }));
    }

    // Freezes commit for good. Whatever is in flight has an unknown
    // outcome: recovery decides it.
    fn freeze(&mut self, out: &mut Vec<Output>) {
        if self.state == State::Stopped {
            return;
        }
        self.state = State::Stopped;
        self.reseat_asked = None;
        self.commit_due = None;
        for pending in self.pending.drain(..) {
            for token in pending.tokens {
                out.push(Output::Ack {
                    token,
                    result: Err(PublishError::UnknownOutcome),
                });
            }
        }
        self.pending_bytes = 0;
        self.ids
            .retain(|_, entry| matches!(entry.state, IdState::Committed { .. }));
    }

    // Asks the registry for a new epoch and stops issuing positions. The
    // request is repeated while this epoch stays current, since its fate
    // may never be reported back.
    fn request_reseat(&mut self, now: MonoTime, timed_out: Vec<NodeId>, out: &mut Vec<Output>) {
        self.close();
        let superseded = self
            .view
            .epoch(self.key)
            .is_none_or(|epoch| epoch.superseded.is_some());
        if superseded {
            return;
        }
        let mut timed_out = timed_out;
        for (member, progress) in self.members.iter().zip(&mut self.progress) {
            if progress.refused && !timed_out.contains(&member.replica.node) {
                timed_out.push(member.replica.node);
            }
            // The members named are given up on: their timers must not
            // fire again.
            if timed_out.contains(&member.replica.node) {
                progress.refused = true;
                progress.retry_at = None;
                progress.clear_failure_timers();
            }
        }
        timed_out.sort_unstable();
        let durable = self
            .members
            .iter()
            .zip(&self.progress)
            .filter_map(|(member, progress)| {
                Some(DurableReport {
                    member: *member,
                    through: progress.durable?,
                })
            })
            .collect();
        self.reseat_asked = Some(now);
        out.push(Output::Propose(Command::Reseat {
            key: self.key,
            sequencer: self.me,
            timed_out,
            committed: self.committed,
            durable,
            unreleased_bytes: self.admitted_bytes,
        }));
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::Epoch;
    use autobus_core::range::{LossRange, OffsetRange};
    use autobus_core::registry::{Decision, IdHold, WriteCap};

    use super::*;
    use crate::model::{epoch_view, generation, incarnation, key, offset, queue, view, with_node};

    const WALL: u64 = 1_800_000_000_000;

    fn replicas(r: u64) -> Vec<Incarnation> {
        (1..=r).map(|node| incarnation(node, 4 + node)).collect()
    }

    fn me() -> Incarnation {
        incarnation(1, 5)
    }

    fn open_view(r: u64) -> Arc<RegistryView> {
        view(10, vec![epoch_view(1, me(), &replicas(r), 8, Phase::Open)])
    }

    fn sequencer(r: u64) -> Sequencer {
        let view = open_view(r);
        let epoch = view.epoch(key(0, 1)).expect("epoch").clone();
        Sequencer::new(
            &epoch,
            me(),
            view,
            Limits::default(),
            IdReadiness::Ready,
            MonoTime::ZERO,
        )
    }

    fn message(queue_name: &str, msg_id: Option<&str>) -> Publish {
        Publish {
            queue: queue(queue_name),
            msg_id: msg_id.map(|id| Bytes::copy_from_slice(id.as_bytes())),
            headers: Bytes::new(),
            payload: Bytes::from_static(b"payload"),
            expected_generation: None,
            min_dedup_ms: None,
        }
    }

    fn at(ms: u64) -> MonoTime {
        MonoTime::from_millis(ms)
    }

    fn stores(out: &[Output]) -> Vec<(u64, Vec<u64>, u64)> {
        out.iter()
            .filter_map(|output| match output {
                Output::Send {
                    to,
                    request: Request::Store(store),
                } => Some((
                    to.0,
                    store
                        .records
                        .iter()
                        .map(|r| r.position().offset().get())
                        .collect(),
                    store.committed.get(),
                )),
                _ => None,
            })
            .collect()
    }

    // The offset acknowledged and whether it was a duplicate, or the refusal.
    type Outcome = Result<(u64, bool), PublishError>;

    fn acks(out: &[Output]) -> Vec<(Token, Outcome)> {
        out.iter()
            .filter_map(|output| match output {
                Output::Ack { token, result } => Some((
                    *token,
                    result
                        .as_ref()
                        .map(|ack| (ack.position.offset().get(), ack.duplicate))
                        .map_err(|e| *e),
                )),
                _ => None,
            })
            .collect()
    }

    fn reseats(out: &[Output]) -> Vec<(Vec<u64>, u64)> {
        out.iter()
            .filter_map(|output| match output {
                Output::Propose(Command::Reseat {
                    timed_out,
                    committed,
                    ..
                }) => Some((timed_out.iter().map(|n| n.0).collect(), committed.get())),
                _ => None,
            })
            .collect()
    }

    // A member of `epoch` answers a store.
    fn answer_in(
        seq: &mut Sequencer,
        epoch: u32,
        now: MonoTime,
        node: u64,
        answer: StoreAnswer,
        out: &mut Vec<Output>,
    ) {
        let replica = incarnation(node, 4 + node);
        seq.on_reply(
            now,
            Reply::Store {
                member: Member {
                    key: key(0, epoch),
                    sequencer: me(),
                    replica,
                },
                responder: replica,
                answer,
            },
            out,
        );
    }

    fn answer(
        seq: &mut Sequencer,
        now: MonoTime,
        node: u64,
        answer: StoreAnswer,
        out: &mut Vec<Output>,
    ) {
        answer_in(seq, 1, now, node, answer, out);
    }

    fn stored(seq: &mut Sequencer, now: MonoTime, node: u64, tail: u64, out: &mut Vec<Output>) {
        answer(
            seq,
            now,
            node,
            StoreAnswer::Stored { tail: offset(tail) },
            out,
        );
    }

    #[test]
    fn a_record_is_acknowledged_once_every_member_holds_it() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        seq.publish(at(1), WALL - 5, 2, message("orders", None), &mut out);
        // Each publish goes to all three members, with what each lacks.
        assert_eq!(
            stores(&out),
            [
                (1, vec![1], 0),
                (2, vec![1], 0),
                (3, vec![1], 0),
                (1, vec![2], 0),
                (2, vec![2], 0),
                (3, vec![2], 0),
            ]
        );
        assert!(acks(&out).is_empty());

        out.clear();
        stored(&mut seq, at(2), 1, 2, &mut out);
        stored(&mut seq, at(2), 2, 2, &mut out);
        assert!(acks(&out).is_empty(), "two of three is not a commit");
        assert_eq!(seq.committed(), Offset::ZERO);
        stored(&mut seq, at(3), 3, 1, &mut out);
        assert_eq!(acks(&out), [(1, Ok((1, false)))]);
        stored(&mut seq, at(4), 3, 2, &mut out);
        assert_eq!(acks(&out), [(1, Ok((1, false))), (2, Ok((2, false)))]);
        assert_eq!(seq.committed(), offset(2));

        // The next store carries the commit, and timestamps never go back.
        out.clear();
        seq.publish(at(5), WALL - 9, 3, message("orders", None), &mut out);
        assert_eq!(stores(&out)[0], (1, vec![3], 2));
        let Output::Send {
            request: Request::Store(store),
            ..
        } = &out[0]
        else {
            panic!("expected a store");
        };
        assert_eq!(store.records[0].timestamp_ms(), WALL);
        // The view the admission relied on was applied through slot 10.
        assert_eq!(store.required_slot, Slot(10));
    }

    #[test]
    fn a_reply_from_another_boot_or_beyond_what_was_sent_does_not_count() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        out.clear();
        // A later boot of the member answers for the old assignment.
        seq.on_reply(
            at(1),
            Reply::Store {
                member: Member {
                    key: key(0, 1),
                    sequencer: me(),
                    replica: incarnation(1, 5),
                },
                responder: incarnation(1, 30),
                answer: StoreAnswer::Stored { tail: offset(1) },
            },
            &mut out,
        );
        assert!(acks(&out).is_empty());
        // A tail beyond what was sent is cut back to it.
        stored(&mut seq, at(2), 1, 9, &mut out);
        assert_eq!(acks(&out), [(1, Ok((1, false)))]);
        assert_eq!(seq.committed(), offset(1));
    }

    #[test]
    fn a_message_id_names_at_most_one_append_within_the_window() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", Some("m1")), &mut out);
        // A retry while the first is in flight joins it.
        seq.publish(at(1), WALL, 2, message("orders", Some("m1")), &mut out);
        // The same ID on another queue is another message.
        seq.publish(at(1), WALL, 3, message("invoices", Some("m1")), &mut out);
        assert_eq!(stores(&out), [(1, vec![1], 0), (1, vec![2], 0)]);

        out.clear();
        stored(&mut seq, at(10), 1, 2, &mut out);
        assert_eq!(
            acks(&out),
            [(1, Ok((1, false))), (2, Ok((1, true))), (3, Ok((2, false)))]
        );

        // Inside the window a retry gets the original position at once.
        out.clear();
        seq.publish(
            at(10 + 119_999),
            WALL,
            4,
            message("orders", Some("m1")),
            &mut out,
        );
        assert_eq!(acks(&out), [(4, Ok((1, true)))]);
        assert!(stores(&out).is_empty());

        // The window runs from commit. Once it has passed the ID is new.
        out.clear();
        seq.publish(
            at(10 + 120_000),
            WALL,
            5,
            message("orders", Some("m1")),
            &mut out,
        );
        assert_eq!(stores(&out), [(1, vec![3], 2)]);
    }

    #[test]
    fn a_publish_too_large_for_the_cluster_is_refused_whoever_let_it_in() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        // One byte more than the cluster's largest message, headers and
        // payload together.
        let mut large = message("orders", None);
        large.headers = Bytes::from_static(b"K: v\r\n");
        large.payload = Bytes::from(vec![0; (1 << 20) - 5]);
        seq.publish(at(0), WALL, 1, large.clone(), &mut out);
        assert_eq!(
            acks(&out),
            [(1, Err(PublishError::Invalid(InvalidPublish::TooLarge)))]
        );
        assert!(stores(&out).is_empty());
        // Exactly the largest is taken.
        out.clear();
        large.payload = Bytes::from(vec![0; (1 << 20) - 6]);
        seq.publish(at(0), WALL, 2, large, &mut out);
        assert_eq!(stores(&out).len(), 1);
        // A message ID is neither empty nor longer than the seam allows.
        for id in [String::new(), "i".repeat(MAX_MSG_ID_BYTES + 1)] {
            out.clear();
            seq.publish(at(0), WALL, 3, message("orders", Some(&id)), &mut out);
            assert_eq!(
                acks(&out),
                [(3, Err(PublishError::Invalid(InvalidPublish::MsgId)))]
            );
        }
    }

    #[test]
    fn publish_conditions_are_checked_before_a_position_is_assigned() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        let mut wrong_generation = message("orders", None);
        wrong_generation.expected_generation = Some(autobus_core::id::GenerationId([9; 16]));
        seq.publish(at(0), WALL, 1, wrong_generation, &mut out);
        let mut right_generation = message("orders", None);
        right_generation.expected_generation = Some(generation());
        right_generation.min_dedup_ms = Some(120_000);
        seq.publish(at(0), WALL, 2, right_generation, &mut out);
        let mut long_window = message("orders", None);
        long_window.min_dedup_ms = Some(120_001);
        seq.publish(at(0), WALL, 3, long_window, &mut out);
        assert_eq!(
            acks(&out),
            [
                (
                    1,
                    Err(PublishError::GenerationChanged {
                        active: generation()
                    })
                ),
                (
                    3,
                    Err(PublishError::DedupWindowTooShort {
                        effective_ms: 120_000
                    })
                ),
            ]
        );
        assert_eq!(stores(&out), [(1, vec![1], 0)]);
    }

    // Epoch 2 open after epoch 1, whose phase and decision vary.
    fn successor_view(
        old_phase: Phase,
        applied: u64,
        edit: impl FnOnce(&mut autobus_core::registry::ShardView),
    ) -> Arc<RegistryView> {
        let mut old = epoch_view(1, incarnation(3, 7), &replicas(1), 8, old_phase);
        if matches!(old_phase, Phase::Decided | Phase::Recovered) {
            old.decision = Some(Decision {
                decided_at: Slot(12),
                version: 0,
                end: offset(3),
                losses: Vec::new(),
                sources: Vec::new(),
                retained_bytes: Some(0),
            });
        }
        let new = epoch_view(2, me(), &replicas(1), 9, Phase::Open);
        let base = view(applied, vec![old, new]);
        let mut shard = (*base.shards[0]).clone();
        edit(&mut shard);
        let mut edited = (*base).clone();
        edited.shards = vec![Arc::new(shard)];
        Arc::new(edited)
    }

    fn successor(view: Arc<RegistryView>, ids: IdReadiness) -> Sequencer {
        let epoch = view.epoch(key(0, 2)).expect("epoch").clone();
        Sequencer::new(&epoch, me(), view, Limits::default(), ids, MonoTime::ZERO)
    }

    #[test]
    fn a_successor_waits_for_every_earlier_end_and_ids_wait_for_recovery() {
        // No end fixed yet: nothing is admitted.
        let mut seq = successor(
            successor_view(Phase::Fenced, 11, |_| {}),
            IdReadiness::Ready,
        );
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        assert_eq!(acks(&out), [(1, Err(PublishError::RecoveryInProgress))]);

        // End fixed, repair outstanding: plain writes go, IDs wait.
        out.clear();
        seq.on_view(at(1), successor_view(Phase::Decided, 12, |_| {}), &mut out);
        seq.publish(at(1), WALL, 2, message("orders", None), &mut out);
        seq.publish(at(1), WALL, 3, message("orders", Some("m1")), &mut out);
        assert_eq!(acks(&out), [(3, Err(PublishError::IdNotReady))]);
        let Output::Send {
            request: Request::Store(store),
            ..
        } = &out[0]
        else {
            panic!("expected a store");
        };
        // Members must have applied the decision before they store.
        assert_eq!(store.required_slot, Slot(12));

        // Recovered. The caller said nothing came before, and the history
        // says otherwise: IDs still wait until the table is loaded.
        out.clear();
        seq.on_view(
            at(2),
            successor_view(Phase::Recovered, 13, |_| {}),
            &mut out,
        );
        seq.publish(at(2), WALL, 5, message("orders", Some("m1")), &mut out);
        assert_eq!(acks(&out), [(5, Err(PublishError::IdNotReady))]);
        out.clear();
        assert!(seq.load_ids(std::iter::empty(), at(2)));
        seq.publish(at(2), WALL, 4, message("orders", Some("m1")), &mut out);
        assert_eq!(stores(&out), [(1, vec![2], 0)]);
    }

    #[test]
    fn an_id_hold_is_measured_on_the_local_clock_from_when_it_is_applied() {
        let hold = |shard: &mut autobus_core::registry::ShardView| {
            shard.id_hold = Some(IdHold {
                since: Slot(13),
                base_ms: None,
                window_ms: 120_000,
            });
        };
        let mut seq = successor(
            successor_view(Phase::Recovered, 12, |_| {}),
            IdReadiness::Ready,
        );
        let mut out = Vec::new();
        // The hold is applied here at local time 5 s.
        seq.on_view(
            at(5_000),
            successor_view(Phase::Recovered, 13, hold),
            &mut out,
        );
        seq.publish(
            at(124_999),
            WALL,
            1,
            message("orders", Some("m1")),
            &mut out,
        );
        assert_eq!(acks(&out), [(1, Err(PublishError::IdNotReady))]);
        // Seeing the same hold again in a later view does not restart it.
        seq.on_view(
            at(60_000),
            successor_view(Phase::Recovered, 14, hold),
            &mut out,
        );
        out.clear();
        seq.publish(
            at(125_000),
            WALL,
            2,
            message("orders", Some("m1")),
            &mut out,
        );
        assert_eq!(stores(&out), [(1, vec![1], 0)]);
        // Plain publishes were never held.
        seq.publish(at(125_000), WALL, 3, message("orders", None), &mut out);
        assert_eq!(acks(&out), []);
    }

    #[test]
    fn an_incomplete_id_table_waits_out_a_window_and_a_loaded_one_does_not() {
        let view = successor_view(Phase::Recovered, 13, |_| {});
        let mut seq = successor(Arc::clone(&view), IdReadiness::Incomplete);
        let mut out = Vec::new();
        seq.publish(
            at(119_999),
            WALL,
            1,
            message("orders", Some("m1")),
            &mut out,
        );
        assert_eq!(acks(&out), [(1, Err(PublishError::IdNotReady))]);
        out.clear();
        seq.publish(
            at(120_000),
            WALL,
            2,
            message("orders", Some("m1")),
            &mut out,
        );
        assert_eq!(stores(&out), [(1, vec![1], 0)]);

        // A table rebuilt from the earlier epoch answers a retry of an ID
        // that recovery kept, with its original position.
        let mut seq = successor(view, IdReadiness::Incomplete);
        let kept = Position::new(generation(), key(0, 1).epoch, offset(3)).expect("position");
        let loaded = seq.load_ids(
            [(queue("orders"), Bytes::from_static(b"m1"), kept, 120_000)],
            at(10),
        );
        assert!(loaded);
        out.clear();
        seq.publish(at(11), WALL, 3, message("orders", Some("m1")), &mut out);
        let Output::Ack {
            result: Ok(ack), ..
        } = &out[0]
        else {
            panic!("expected a duplicate acknowledgement");
        };
        assert!(ack.duplicate);
        assert_eq!(ack.position, kept);
    }

    #[test]
    fn writes_past_an_unrecovered_end_stay_within_both_budgets() {
        let cap = |used: Option<u64>| {
            move |shard: &mut autobus_core::registry::ShardView| {
                shard.write_cap = Some(WriteCap {
                    since_ms: 0,
                    used_bytes: used,
                });
            }
        };
        // An earlier successor used all but 100 bytes of the 64 MiB.
        let used = (64 << 20) - 100;
        let mut seq = successor(
            successor_view(Phase::Decided, 12, cap(Some(used))),
            IdReadiness::Ready,
        );
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        let first = seq.admitted_bytes();
        assert!(first > 0 && first <= 100, "{first}");
        seq.publish(at(0), WALL, 2, message("orders", None), &mut out);
        assert_eq!(acks(&out), [(2, Err(PublishError::WriteCapReached))]);
        assert_eq!(
            seq.admitted_bytes(),
            first,
            "a refused publish charges nothing"
        );

        // Unknown usage of an earlier successor leaves no budget.
        let mut seq = successor(
            successor_view(Phase::Decided, 12, cap(None)),
            IdReadiness::Ready,
        );
        out.clear();
        seq.publish(at(0), WALL, 3, message("orders", None), &mut out);
        assert_eq!(acks(&out), [(3, Err(PublishError::WriteCapReached))]);

        // The age limit runs on registry time.
        let aged = successor_view(Phase::Decided, 12, cap(Some(0)));
        let mut aged = (*aged).clone();
        aged.time_ms = 600_000;
        let mut seq = successor(Arc::new(aged), IdReadiness::Ready);
        out.clear();
        seq.publish(at(0), WALL, 4, message("orders", None), &mut out);
        assert_eq!(acks(&out), [(4, Err(PublishError::WriteCapReached))]);
    }

    #[test]
    fn lag_replies_are_retried_within_a_budget_and_then_reseat() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        stored(&mut seq, at(1), 1, 1, &mut out);
        stored(&mut seq, at(1), 2, 1, &mut out);
        out.clear();
        answer(
            &mut seq,
            at(1),
            3,
            StoreAnswer::Lag(Lag::Behind { applied: Slot(7) }),
            &mut out,
        );
        assert!(out.is_empty());
        assert_eq!(seq.next_deadline(), Some(at(51)));
        // A publish meanwhile is not sent to the lagging member on its own.
        seq.publish(at(10), WALL, 2, message("orders", None), &mut out);
        assert_eq!(stores(&out), [(1, vec![2], 0), (2, vec![2], 0)]);
        stored(&mut seq, at(11), 1, 2, &mut out);
        stored(&mut seq, at(11), 2, 2, &mut out);
        out.clear();
        seq.on_timeout(at(51), &mut out);
        assert_eq!(stores(&out), [(3, vec![1, 2], 0)]);

        // It keeps answering busy until the budget is spent.
        for ms in (100..10_000).step_by(100) {
            answer(&mut seq, at(ms), 3, StoreAnswer::Lag(Lag::Busy), &mut out);
            seq.on_timeout(at(ms + 50), &mut out);
        }
        assert!(reseats(&out).is_empty());
        out.clear();
        seq.on_timeout(at(10_001), &mut out);
        assert_eq!(reseats(&out), [(vec![3], 0)]);
        // No new positions once a reseat is requested.
        out.clear();
        seq.publish(at(10_002), WALL, 3, message("orders", None), &mut out);
        assert_eq!(acks(&out), [(3, Err(PublishError::ShardUnavailable))]);
    }

    #[test]
    fn a_paused_shard_spends_no_lag_budget() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        for ms in (0..60_000).step_by(500) {
            answer(
                &mut seq,
                at(ms),
                1,
                StoreAnswer::Lag(Lag::RecoveryStalled),
                &mut out,
            );
            seq.on_timeout(at(ms + 500), &mut out);
        }
        assert!(reseats(&out).is_empty());
        stored(&mut seq, at(60_001), 1, 1, &mut out);
        assert_eq!(acks(&out), [(1, Ok((1, false)))]);
    }

    #[test]
    fn a_silent_member_is_named_in_a_reseat_with_commit_and_durable_progress() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        for node in 1..=3 {
            stored(&mut seq, at(1), node, 1, &mut out);
        }
        seq.on_reply(
            at(2),
            Reply::Durable {
                member: Member {
                    key: key(0, 1),
                    sequencer: me(),
                    replica: incarnation(2, 6),
                },
                through: offset(1),
            },
            &mut out,
        );
        seq.publish(at(100), WALL, 2, message("orders", None), &mut out);
        stored(&mut seq, at(101), 1, 2, &mut out);
        stored(&mut seq, at(101), 3, 2, &mut out);
        out.clear();
        // The store of offset 2 carried the commit of offset 1, so the only
        // timer left is the silent member's.
        assert_eq!(seq.next_deadline(), Some(at(3_100)));
        seq.on_timeout(at(3_099), &mut out);
        assert!(reseats(&out).is_empty());
        seq.on_timeout(at(3_100), &mut out);
        let reseat = out.iter().find_map(|output| match output {
            Output::Propose(command) => Some(command.clone()),
            _ => None,
        });
        let Some(Command::Reseat {
            key: reseat_key,
            sequencer,
            timed_out,
            committed,
            durable,
            unreleased_bytes,
        }) = reseat
        else {
            panic!("expected a reseat");
        };
        assert_eq!(reseat_key, key(0, 1));
        assert_eq!(sequencer, me());
        assert_eq!(timed_out, [NodeId(2)]);
        assert_eq!(committed, offset(1));
        assert_eq!(
            durable,
            [DurableReport {
                member: Member {
                    key: reseat_key,
                    sequencer: me(),
                    replica: incarnation(2, 6),
                },
                through: offset(1)
            }]
        );
        assert_eq!(unreleased_bytes, seq.admitted_bytes());

        // The request is repeated while the epoch stays current.
        out.clear();
        seq.on_timeout(at(6_100), &mut out);
        assert_eq!(reseats(&out), [(vec![2], 1)]);
        // A record sent before can still commit if the member answers.
        out.clear();
        stored(&mut seq, at(6_200), 2, 2, &mut out);
        assert_eq!(acks(&out), [(2, Ok((2, false)))]);
    }

    #[test]
    fn a_hole_is_refilled_from_what_the_member_expects() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        for token in 1..=3 {
            seq.publish(at(0), WALL, token, message("orders", None), &mut out);
        }
        out.clear();
        answer(
            &mut seq,
            at(1),
            1,
            StoreAnswer::Refused(Refusal::Hole {
                expected: offset(2),
            }),
            &mut out,
        );
        assert_eq!(stores(&out), [(1, vec![2, 3], 0)]);
        assert!(reseats(&out).is_empty());
    }

    #[test]
    fn a_member_that_will_not_store_is_given_up_on() {
        for refusal in [Refusal::Stale, Refusal::Dirty, Refusal::Conflict] {
            let mut seq = sequencer(3);
            let mut out = Vec::new();
            seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
            out.clear();
            answer(&mut seq, at(1), 2, StoreAnswer::Refused(refusal), &mut out);
            assert_eq!(reseats(&out), [(vec![2], 0)], "{refusal:?}");
            assert!(!seq.is_active());
        }
        // A fence means the epoch is already superseded: no reseat.
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        out.clear();
        answer(
            &mut seq,
            at(1),
            2,
            StoreAnswer::Refused(Refusal::Fenced),
            &mut out,
        );
        assert!(reseats(&out).is_empty());
        assert!(!seq.is_active());
    }

    // The open epoch of nodes 1 to 3 in a cluster of `nodes`, of which those
    // in `full` are known to have a full disk.
    fn view_with(applied: u64, nodes: u64, full: &[u64]) -> Arc<RegistryView> {
        let epochs = vec![epoch_view(1, me(), &replicas(3), 8, Phase::Open)];
        let mut view = view(applied, epochs);
        for node in 1..=nodes {
            view = with_node(&view, node, 4 + node);
        }
        let edited = Arc::make_mut(&mut view);
        for (id, node) in Arc::make_mut(&mut edited.nodes) {
            node.full = full.contains(&id.0);
        }
        view
    }

    #[test]
    fn a_full_member_is_given_up_on_if_others_have_room() {
        // Whether the registry knows of it already makes no difference.
        for full in [&[][..], &[2]] {
            let mut seq = sequencer(3);
            let mut out = Vec::new();
            seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
            seq.on_view(at(0), view_with(11, 4, full), &mut out);
            out.clear();
            let refused = StoreAnswer::Refused(Refusal::Full);
            answer(&mut seq, at(1), 2, refused, &mut out);
            assert_eq!(reseats(&out), [(vec![2], 0)]);
            assert!(!seq.is_active());
        }
    }

    #[test]
    fn a_full_member_is_waited_for_if_nobody_else_has_room() {
        // Three nodes that take a seat are too few if this one is among
        // them, so the registry need not know of it yet.
        for (nodes, full) in [(3, &[][..]), (3, &[2]), (4, &[2, 4])] {
            let mut seq = sequencer(3);
            let mut out = Vec::new();
            seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
            seq.on_view(at(0), view_with(11, nodes, full), &mut out);
            stored(&mut seq, at(1), 1, 1, &mut out);
            stored(&mut seq, at(1), 3, 1, &mut out);
            out.clear();
            let refused = || StoreAnswer::Refused(Refusal::Full);
            answer(&mut seq, at(1), 2, refused(), &mut out);
            for ms in (501..60_000).step_by(500) {
                assert_eq!(seq.next_deadline(), Some(at(ms)));
                out.clear();
                seq.on_timeout(at(ms), &mut out);
                assert_eq!(stores(&out), [(2, vec![1], 0)]);
                answer(&mut seq, at(ms), 2, refused(), &mut out);
                assert!(reseats(&out).is_empty());
            }
            // Nothing more is taken meanwhile, and the publisher is told why.
            out.clear();
            seq.publish(at(60_000), WALL, 2, message("orders", None), &mut out);
            assert_eq!(acks(&out), [(2, Err(PublishError::CapacityExhausted))]);

            // Room is made on another node: the epoch goes there.
            let mut moved = seq_with_room_elsewhere(&mut out);
            answer(&mut moved, at(502), 2, refused(), &mut out);
            assert_eq!(reseats(&out), [(vec![2], 0)]);

            // Or on the member: what waited is committed.
            out.clear();
            stored(&mut seq, at(60_100), 2, 1, &mut out);
            assert_eq!(acks(&out), [(1, Ok((1, false)))]);
            seq.on_view(at(60_100), view_with(12, nodes, &[]), &mut out);
            out.clear();
            seq.publish(at(60_101), WALL, 3, message("orders", None), &mut out);
            assert_eq!(stores(&out).len(), 3);
        }
    }

    #[test]
    fn a_repeated_publish_has_its_answer_although_a_disk_is_full() {
        for (nodes, why) in [
            (3, PublishError::CapacityExhausted),
            (4, PublishError::ShardUnavailable),
        ] {
            let mut seq = sequencer(3);
            let mut out = Vec::new();
            seq.publish(at(0), WALL, 1, message("orders", Some("m1")), &mut out);
            for member in 1..=3 {
                stored(&mut seq, at(0), member, 1, &mut out);
            }
            seq.publish(at(1), WALL, 2, message("orders", Some("m2")), &mut out);
            seq.on_view(at(1), view_with(11, nodes, &[2]), &mut out);
            out.clear();
            seq.publish(at(2), WALL, 3, message("orders", Some("m1")), &mut out);
            assert_eq!(acks(&out), [(3, Ok((1, true)))]);
            out.clear();
            // This one waits with the first.
            seq.publish(at(2), WALL, 4, message("orders", Some("m2")), &mut out);
            assert!(out.is_empty() && seq.is_active(), "{out:?}");
            seq.publish(at(2), WALL, 5, message("orders", Some("m3")), &mut out);
            assert_eq!(acks(&out), [(5, Err(why))]);
        }
    }

    #[test]
    fn a_member_that_holds_everything_is_not_given_up_on_for_an_old_answer() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.on_view(at(0), view_with(11, 4, &[]), &mut out);
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        stored(&mut seq, at(1), 2, 1, &mut out);
        out.clear();
        let refused = StoreAnswer::Refused(Refusal::Full);
        answer(&mut seq, at(2), 2, refused, &mut out);
        assert!(out.is_empty() && seq.is_active(), "{out:?}");
    }

    // A sequencer that waits for member 2 and learns that node 4 has room.
    fn seq_with_room_elsewhere(out: &mut Vec<Output>) -> Sequencer {
        let mut seq = sequencer(3);
        seq.publish(at(0), WALL, 1, message("orders", None), out);
        seq.on_view(at(0), view_with(11, 3, &[2]), out);
        let refused = StoreAnswer::Refused(Refusal::Full);
        answer(&mut seq, at(1), 2, refused, out);
        assert!(seq.is_active());
        seq.on_view(at(2), view_with(12, 4, &[2]), out);
        seq.on_timeout(at(501), out);
        out.clear();
        seq
    }

    #[test]
    fn a_member_that_waits_for_space_and_then_finds_its_disk_full_says_the_latter() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.on_view(at(0), view_with(11, 3, &[]), &mut out);
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        let stalled = StoreAnswer::Lag(Lag::RecoveryStalled);
        let full = StoreAnswer::Refused(Refusal::Full);
        for (at_ms, why, told) in [
            (0, stalled, PublishError::WriteCapReached),
            (500, full, PublishError::CapacityExhausted),
            (1_000, stalled, PublishError::WriteCapReached),
        ] {
            seq.on_timeout(at(at_ms), &mut out);
            answer(&mut seq, at(at_ms), 2, why, &mut out);
            out.clear();
            seq.publish(at(at_ms), WALL, 2, message("orders", None), &mut out);
            assert_eq!(acks(&out), [(2, Err(told))]);
        }
    }

    #[test]
    fn a_new_epoch_is_asked_for_again_after_the_store_timeout_in_force() {
        let with_timeout = |applied, ms| {
            let mut view = view_with(applied, 4, &[2]);
            let cluster = Arc::make_mut(&mut Arc::make_mut(&mut view).cluster);
            cluster.settings.store_timeout_ms = ms;
            view
        };
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.on_view(at(0), with_timeout(11, 60_000), &mut out);
        seq.publish(at(1), WALL, 1, message("orders", None), &mut out);
        assert_eq!(seq.next_deadline(), Some(at(60_001)));
        seq.on_view(at(1_000), with_timeout(12, 3_000), &mut out);
        assert_eq!(seq.next_deadline(), Some(at(3_001)));
        out.clear();
        seq.on_timeout(at(3_000), &mut out);
        assert!(reseats(&out).is_empty());
        seq.on_timeout(at(3_001), &mut out);
        assert_eq!(reseats(&out).len(), 1);
    }

    #[test]
    fn a_sequencer_whose_own_disk_is_full_gives_its_epoch_up() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        assert!(seq.stores_here());
        seq.on_view(at(0), view_with(11, 4, &[]), &mut out);
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        out.clear();
        // Others have room. The registry does not know yet that it has none.
        seq.set_full(true);
        seq.publish(at(1), WALL, 2, message("orders", None), &mut out);
        assert_eq!(acks(&out), [(2, Err(PublishError::CapacityExhausted))]);
        assert!(reseats(&out).is_empty() && seq.is_active());
        seq.on_view(at(1), view_with(12, 4, &[1]), &mut out);
        out.clear();
        seq.publish(at(2), WALL, 3, message("orders", None), &mut out);
        assert_eq!(acks(&out), [(3, Err(PublishError::ShardUnavailable))]);
        assert_eq!(reseats(&out), [(vec![], 0)]);
        assert!(!seq.is_active());
        // What it sent before can still be stored by all.
        out.clear();
        for member in 1..=3 {
            stored(&mut seq, at(3), member, 1, &mut out);
        }
        assert_eq!(acks(&out), [(1, Ok((1, false)))]);
    }

    #[test]
    fn a_superseded_sequencer_finishes_what_it_sent_and_issues_nothing_new() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        let closing = view(
            11,
            vec![epoch_view(1, me(), &replicas(1), 8, Phase::Closing)],
        );
        seq.on_view(at(1), closing, &mut out);
        out.clear();
        seq.publish(at(2), WALL, 2, message("orders", None), &mut out);
        assert_eq!(acks(&out), [(2, Err(PublishError::ShardUnavailable))]);
        // The member stored the record before any fence.
        out.clear();
        stored(&mut seq, at(3), 1, 1, &mut out);
        assert_eq!(acks(&out), [(1, Ok((1, false)))]);
    }

    #[test]
    fn a_closed_sequencer_puts_on_record_what_nobody_else_heard() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        let durable = |node: u64, through| Reply::Durable {
            member: Member {
                key: key(0, 1),
                sequencer: me(),
                replica: incarnation(node, 4 + node),
            },
            through: offset(through),
        };
        for token in 1..=2 {
            seq.publish(at(0), WALL, token, message("orders", None), &mut out);
            for node in 1..=3 {
                stored(&mut seq, at(1), node, token, &mut out);
            }
        }
        seq.on_reply(at(2), durable(2, 1), &mut out);
        seq.on_reply(at(2), durable(3, 2), &mut out);
        // The epoch is closed, and most are recovered within moments.
        let state = |applied, edit: fn(&mut EpochView)| {
            let mut epoch = epoch_view(1, me(), &replicas(3), 8, Phase::Decided);
            epoch.superseded = Some(Slot(11));
            edit(&mut epoch);
            view(applied, vec![epoch])
        };
        let told = |out: &[Output]| {
            out.iter().find_map(|output| match output {
                Output::Propose(Command::AdvanceProven {
                    commits, durable, ..
                }) => {
                    let commits: Vec<u64> = commits.iter().map(|c| c.committed.get()).collect();
                    let named = |r: &DurableReport| (r.member.replica.node.0, r.through.get());
                    Some((commits, durable.iter().map(named).collect::<Vec<_>>()))
                }
                _ => None,
            })
        };
        out.clear();
        seq.on_view(at(10), state(12, |_| {}), &mut out);
        seq.on_view(at(1_009), state(13, |_| {}), &mut out);
        assert_eq!(told(&out), None);
        // This one is not. Nobody else heard how far it was committed, and
        // which member had synced what.
        seq.on_view(at(1_010), state(14, |_| {}), &mut out);
        assert_eq!(told(&out), Some((vec![2], vec![(2, 1), (3, 2)])));
        // What is on record is not said again, and what is not only after
        // a while.
        out.clear();
        let partly = |epoch: &mut EpochView| {
            epoch.committed_prefix = offset(2);
            epoch.durable = vec![offset(2), offset(2), offset(1)];
        };
        seq.on_view(at(2_010), state(15, partly), &mut out);
        assert_eq!(told(&out), None);
        seq.on_view(at(6_010), state(16, partly), &mut out);
        assert_eq!(told(&out), Some((vec![], vec![(3, 2)])));
        // One of the two is banned: the other is still named.
        out.clear();
        let mut banned = (*with_node(&state(17, |_| {}), 3, 7)).clone();
        let nodes = Arc::make_mut(&mut banned.nodes);
        let boot = incarnation(3, 7);
        nodes.get_mut(&NodeId(3)).expect("node 3").banned = vec![boot];
        seq.on_view(at(12_000), Arc::new(banned), &mut out);
        assert_eq!(told(&out), Some((vec![2], vec![(2, 1)])));
        // Nothing past an end that was fixed below it.
        out.clear();
        let ended = |epoch: &mut EpochView| {
            epoch.decision = Some(Decision {
                decided_at: Slot(12),
                version: 0,
                end: offset(1),
                losses: Vec::new(),
                sources: Vec::new(),
                retained_bytes: Some(0),
            });
            epoch.committed_prefix = offset(1);
            epoch.durable = vec![offset(1); 3];
        };
        seq.on_view(at(20_000), state(18, ended), &mut out);
        assert_eq!(told(&out), None);
    }

    #[test]
    fn a_stop_freezes_commit_and_later_replies_are_ignored() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        stored(&mut seq, at(1), 1, 1, &mut out);
        seq.publish(at(2), WALL, 2, message("orders", Some("m2")), &mut out);
        out.clear();
        let stop = Stop {
            key: key(0, 1),
            sequencer: me(),
            required_slot: Slot(11),
        };
        // The sequencer has not applied the superseding slot yet.
        seq.on_stop(NodeId(9), stop, &mut out);
        assert_eq!(
            out,
            [
                Output::CatchUp { through: Slot(11) },
                Output::Reply {
                    to: NodeId(9),
                    reply: Reply::StopBehind {
                        key: key(0, 1),
                        sequencer: me(),
                        applied: Slot(10)
                    },
                },
            ]
        );
        let closing = view(
            11,
            vec![epoch_view(1, me(), &replicas(1), 8, Phase::Closing)],
        );
        seq.on_view(at(3), closing, &mut out);
        out.clear();
        seq.on_stop(NodeId(9), stop, &mut out);
        assert_eq!(acks(&out), [(2, Err(PublishError::UnknownOutcome))]);
        let stopped = Output::Reply {
            to: NodeId(9),
            reply: Reply::Stopped {
                key: key(0, 1),
                sequencer: me(),
                committed: offset(1),
            },
        };
        assert_eq!(out.last(), Some(&stopped));

        // The last storage reply arrives after the stop and changes nothing.
        out.clear();
        stored(&mut seq, at(4), 1, 2, &mut out);
        assert!(out.is_empty());
        assert_eq!(seq.committed(), offset(1));
        assert_eq!(seq.next_deadline(), None);
        // A repeated stop returns the same frozen commit.
        seq.on_stop(NodeId(9), stop, &mut out);
        assert_eq!(out, [stopped]);
        // A stop for another sequencer is not ours to answer.
        out.clear();
        let other = Stop {
            sequencer: incarnation(1, 99),
            ..stop
        };
        seq.on_stop(NodeId(9), other, &mut out);
        assert!(out.is_empty());
    }

    #[test]
    fn seeing_its_own_end_fixed_freezes_the_sequencer() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        let mut decided = epoch_view(1, me(), &replicas(1), 8, Phase::Decided);
        decided.decision = Some(Decision {
            decided_at: Slot(12),
            version: 0,
            end: Offset::ZERO,
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: Some(0),
        });
        out.clear();
        seq.on_view(at(1), view(12, vec![decided]), &mut out);
        assert_eq!(acks(&out), [(1, Err(PublishError::UnknownOutcome))]);
        stored(&mut seq, at(2), 1, 1, &mut out);
        assert_eq!(seq.committed(), Offset::ZERO);
    }

    #[test]
    fn an_idle_sequencer_sends_its_commit_on_its_own() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        for node in 1..=3 {
            stored(&mut seq, at(1), node, 1, &mut out);
        }
        out.clear();
        let due = at(1) + COMMIT_IDLE;
        assert_eq!(seq.next_deadline(), Some(due));
        seq.on_timeout(at(due.as_millis() - 1), &mut out);
        assert!(out.is_empty());
        seq.on_timeout(due, &mut out);
        let commits: Vec<(u64, u64)> = out
            .iter()
            .filter_map(|output| match output {
                Output::Send {
                    to,
                    request: Request::Commit(commit),
                } => Some((to.0, commit.committed.get())),
                _ => None,
            })
            .collect();
        assert_eq!(commits, [(1, 1), (2, 1), (3, 1)]);
        assert_eq!(seq.next_deadline(), None, "nothing left to do while idle");
    }

    #[test]
    fn a_full_window_refuses_instead_of_growing() {
        let view = open_view(1);
        let epoch = view.epoch(key(0, 1)).expect("epoch").clone();
        let limits = Limits {
            max_pending_records: 2,
            ..Limits::default()
        };
        let mut seq = Sequencer::new(&epoch, me(), view, limits, IdReadiness::Ready, at(0));
        let mut out = Vec::new();
        for token in 1..=3 {
            seq.publish(at(0), WALL, token, message("orders", None), &mut out);
        }
        assert_eq!(acks(&out), [(3, Err(PublishError::CapacityExhausted))]);
        out.clear();
        stored(&mut seq, at(1), 1, 2, &mut out);
        seq.publish(at(2), WALL, 4, message("orders", None), &mut out);
        assert_eq!(stores(&out), [(1, vec![3], 2)]);
    }

    // Epoch 2 with its own window, open after a recovered epoch 1.
    fn short_window_successor() -> Sequencer {
        let mut old = epoch_view(1, incarnation(3, 7), &replicas(1), 8, Phase::Recovered);
        old.decision = Some(Decision {
            decided_at: Slot(12),
            version: 0,
            end: offset(9),
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: Some(0),
        });
        let mut new = epoch_view(2, me(), &replicas(1), 9, Phase::Open);
        new.dedup_window_ms = 10_000;
        successor(view(13, vec![old, new]), IdReadiness::Incomplete)
    }

    #[test]
    fn a_loaded_id_keeps_its_own_window_and_its_latest_position() {
        let mut seq = short_window_successor();
        let position =
            |at: u64| Position::new(generation(), key(0, 1).epoch, offset(at)).expect("position");
        // The same ID survives twice in history; the later append is the
        // one a retry must be told about.
        let loaded = seq.load_ids(
            [
                (
                    queue("orders"),
                    Bytes::from_static(b"x"),
                    position(3),
                    120_000,
                ),
                (
                    queue("orders"),
                    Bytes::from_static(b"x"),
                    position(8),
                    120_000,
                ),
            ],
            at(0),
        );
        assert!(loaded);
        // The new epoch's window is 10 s. The ID came from one of 120 s.
        let mut out = Vec::new();
        seq.publish(at(11_000), WALL, 1, message("orders", Some("x")), &mut out);
        let Output::Ack {
            result: Ok(ack), ..
        } = &out[0]
        else {
            panic!("expected a duplicate, got {out:?}");
        };
        assert!(ack.duplicate);
        assert_eq!(ack.position, position(8));
        // An ID appended here expires on this epoch's own window.
        out.clear();
        seq.publish(at(11_000), WALL, 2, message("orders", Some("y")), &mut out);
        let stored = StoreAnswer::Stored { tail: offset(1) };
        answer_in(&mut seq, 2, at(11_001), 1, stored, &mut out);
        assert_eq!(seq.committed(), offset(1));
        out.clear();
        seq.publish(at(21_001), WALL, 3, message("orders", Some("y")), &mut out);
        assert_eq!(stores(&out), [(1, vec![2], 1)]);
    }

    #[test]
    fn ids_that_do_not_fit_are_not_loaded_and_the_wait_stays() {
        let mut old = epoch_view(1, incarnation(3, 7), &replicas(1), 8, Phase::Recovered);
        old.decision = Some(Decision {
            decided_at: Slot(12),
            version: 0,
            end: offset(9),
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: Some(0),
        });
        let view = view(
            13,
            vec![old, epoch_view(2, me(), &replicas(1), 9, Phase::Open)],
        );
        let epoch = view.epoch(key(0, 2)).expect("epoch").clone();
        let limits = Limits {
            max_ids: 2,
            ..Limits::default()
        };
        let mut seq = Sequencer::new(&epoch, me(), view, limits, IdReadiness::Incomplete, at(0));
        let position =
            |at: u64| Position::new(generation(), key(0, 1).epoch, offset(at)).expect("position");
        // History can be far larger than the table. Loading stops at the
        // first ID that does not fit and asks for no more.
        let ids = (1..).map(|n| {
            assert!(n <= 3, "asked for an ID past the one that did not fit");
            (
                queue("orders"),
                Bytes::from(format!("id{n}")),
                position(n),
                120_000,
            )
        });
        assert!(!seq.load_ids(ids, at(0)));
        let mut out = Vec::new();
        seq.publish(at(1), WALL, 1, message("orders", Some("id1")), &mut out);
        assert_eq!(acks(&out), [(1, Err(PublishError::IdNotReady))]);
    }

    #[test]
    fn the_wait_for_an_incomplete_table_starts_when_the_last_epoch_recovers() {
        // The successor starts while its predecessor is only decided.
        let mut seq = successor(
            successor_view(Phase::Decided, 12, |_| {}),
            IdReadiness::Incomplete,
        );
        let mut out = Vec::new();
        // Nothing may be loaded before recovery either.
        assert!(!seq.load_ids([], at(1)));
        // Recovery completes three minutes later and may have accepted a
        // record whose ID is not in the table.
        seq.on_view(
            at(180_000),
            successor_view(Phase::Recovered, 13, |_| {}),
            &mut out,
        );
        seq.publish(at(181_000), WALL, 1, message("orders", Some("x")), &mut out);
        seq.publish(at(299_999), WALL, 2, message("orders", Some("x")), &mut out);
        assert_eq!(
            acks(&out),
            [
                (1, Err(PublishError::IdNotReady)),
                (2, Err(PublishError::IdNotReady)),
            ]
        );
        out.clear();
        seq.publish(at(300_000), WALL, 3, message("orders", Some("x")), &mut out);
        assert_eq!(stores(&out), [(1, vec![1], 0)]);
    }

    fn required_slots(out: &[Output]) -> Vec<u64> {
        out.iter()
            .filter_map(|output| match output {
                Output::Send {
                    request: Request::Store(store),
                    ..
                } => Some(store.required_slot.0),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_store_requires_every_slot_its_admission_relied_on() {
        let mut seq = successor(
            successor_view(Phase::Decided, 12, |_| {}),
            IdReadiness::Ready,
        );
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        assert_eq!(required_slots(&out), [12]);
        // Recovery at slot 13 lifts the hold on message IDs, and the table
        // is loaded with what recovery accepted: "m" was in the uncertain
        // suffix of epoch 1.
        out.clear();
        seq.on_view(
            at(1),
            successor_view(Phase::Recovered, 13, |_| {}),
            &mut out,
        );
        let kept = Position::new(generation(), key(0, 1).epoch, offset(3)).expect("position");
        let history = [(queue("orders"), Bytes::from_static(b"m"), kept, 120_000)];
        assert!(seq.load_ids(history, at(1)));
        // A retry of "m" is told where it is and nothing is appended.
        seq.publish(at(2), WALL, 2, message("orders", Some("m")), &mut out);
        assert_eq!(
            out,
            [Output::Ack {
                token: 2,
                result: Ok(PublishAck {
                    shard: key(0, 2).shard,
                    position: kept,
                    duplicate: true,
                }),
            }]
        );
        // A new ID is admitted on that view. Its record must not be stored
        // by a member still at 12.
        out.clear();
        seq.publish(at(2), WALL, 3, message("orders", Some("n")), &mut out);
        assert_eq!(required_slots(&out), [13]);
        // A resend carries the high-water mark too.
        out.clear();
        answer_in(&mut seq, 2, at(3), 1, StoreAnswer::Lag(Lag::Busy), &mut out);
        seq.on_timeout(at(53), &mut out);
        assert_eq!(stores(&out), [(1, vec![1, 2], 0)]);
        assert_eq!(required_slots(&out), [13]);
    }

    #[test]
    fn a_stalled_member_pauses_the_shard_and_spends_no_lag_budget() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        stored(&mut seq, at(1), 1, 1, &mut out);
        stored(&mut seq, at(1), 2, 1, &mut out);
        // Member 3 is busy first, then cannot reserve space.
        answer(&mut seq, at(1), 3, StoreAnswer::Lag(Lag::Busy), &mut out);
        seq.on_timeout(at(51), &mut out);
        answer(
            &mut seq,
            at(52),
            3,
            StoreAnswer::Lag(Lag::RecoveryStalled),
            &mut out,
        );
        // No position is issued past the blocked store.
        out.clear();
        seq.publish(at(60), WALL, 2, message("orders", None), &mut out);
        assert_eq!(acks(&out), [(2, Err(PublishError::WriteCapReached))]);
        // The stall outlasts the lag budget without a reseat.
        for ms in (552..30_000).step_by(500) {
            seq.on_timeout(at(ms), &mut out);
            answer(
                &mut seq,
                at(ms + 1),
                3,
                StoreAnswer::Lag(Lag::RecoveryStalled),
                &mut out,
            );
        }
        assert!(reseats(&out).is_empty());
        assert!(seq.is_active());
        // Space returns: the record commits and publishes resume.
        out.clear();
        stored(&mut seq, at(30_100), 3, 1, &mut out);
        assert_eq!(acks(&out), [(1, Ok((1, false)))]);
        out.clear();
        seq.publish(at(30_101), WALL, 3, message("orders", None), &mut out);
        assert_eq!(stores(&out).len(), 3);
    }

    #[test]
    fn a_late_lag_or_hole_reply_for_records_since_stored_is_ignored() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        for token in 1..=3 {
            seq.publish(at(0), WALL, token, message("orders", None), &mut out);
        }
        // The member was syncing its open marker and answered busy to the
        // second store. The refill succeeds.
        answer(&mut seq, at(1), 1, StoreAnswer::Lag(Lag::Busy), &mut out);
        out.clear();
        seq.on_timeout(at(51), &mut out);
        assert_eq!(stores(&out), [(1, vec![1, 2, 3], 0)]);
        stored(&mut seq, at(52), 1, 3, &mut out);
        assert_eq!(seq.committed(), offset(3));
        // The busy reply to the third store arrives only now, and so does
        // a hole reported for it.
        out.clear();
        answer(&mut seq, at(53), 1, StoreAnswer::Lag(Lag::Busy), &mut out);
        answer(
            &mut seq,
            at(53),
            1,
            StoreAnswer::Refused(Refusal::Hole {
                expected: offset(2),
            }),
            &mut out,
        );
        assert!(out.is_empty());
        // Only the trailing commit is owed: no retry, no lag budget.
        assert_eq!(seq.next_deadline(), Some(at(52) + COMMIT_IDLE));
        seq.on_timeout(at(60_000), &mut out);
        assert!(reseats(&out).is_empty());
        assert!(seq.is_active());
    }

    #[test]
    fn a_superseded_sequencer_keeps_no_timer_it_cannot_act_on() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        answer(&mut seq, at(1), 2, StoreAnswer::Lag(Lag::Busy), &mut out);
        let closing = view(
            11,
            vec![epoch_view(1, me(), &replicas(3), 8, Phase::Closing)],
        );
        seq.on_view(at(2), closing, &mut out);
        // The retry of the lagging member is still owed; nothing else is.
        assert_eq!(seq.next_deadline(), Some(at(51)));
        out.clear();
        seq.on_timeout(at(51), &mut out);
        assert_eq!(stores(&out), [(2, vec![1], 0)]);
        assert_eq!(seq.next_deadline(), None);
        seq.on_timeout(at(60_000), &mut out);
        assert!(reseats(&out).is_empty());
        // A fence reply leaves nothing armed either.
        let mut seq = sequencer(3);
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        answer(
            &mut seq,
            at(1),
            2,
            StoreAnswer::Refused(Refusal::Fenced),
            &mut out,
        );
        let closing = view(
            11,
            vec![epoch_view(1, me(), &replicas(3), 8, Phase::Closing)],
        );
        seq.on_view(at(2), closing, &mut out);
        assert_eq!(seq.next_deadline(), None);
    }

    #[test]
    fn every_commit_advance_reaches_an_idle_member() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        seq.publish(at(0), WALL, 2, message("orders", None), &mut out);
        stored(&mut seq, at(10), 1, 1, &mut out);
        out.clear();
        seq.on_timeout(at(30), &mut out);
        let commits = |out: &[Output]| -> Vec<u64> {
            out.iter()
                .filter_map(|output| match output {
                    Output::Send {
                        request: Request::Commit(commit),
                        ..
                    } => Some(commit.committed.get()),
                    _ => None,
                })
                .collect()
        };
        assert_eq!(commits(&out), [1]);
        // The second record is stored after that commit went out.
        out.clear();
        stored(&mut seq, at(31), 1, 2, &mut out);
        let due = at(31) + COMMIT_IDLE;
        assert_eq!(seq.next_deadline(), Some(due));
        seq.on_timeout(due, &mut out);
        assert_eq!(commits(&out), [2]);
        assert_eq!(seq.next_deadline(), None);
    }

    #[test]
    fn retries_of_one_message_id_wait_on_it_only_up_to_a_bound() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        for token in 0..=MAX_JOINED as u64 {
            seq.publish(at(0), WALL, token, message("orders", Some("m")), &mut out);
        }
        // The append is in flight, so the retry that cannot wait on it
        // does not know its outcome.
        assert_eq!(
            acks(&out),
            [(MAX_JOINED as u64, Err(PublishError::UnknownOutcome))]
        );
        out.clear();
        stored(&mut seq, at(1), 1, 1, &mut out);
        assert_eq!(acks(&out).len(), MAX_JOINED);
    }

    #[test]
    fn a_stop_is_obeyed_only_once_the_epoch_is_superseded() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        out.clear();
        // The sequencer has applied the slot named, and still runs the
        // current epoch.
        let stop = Stop {
            key: key(0, 1),
            sequencer: me(),
            required_slot: Slot(10),
        };
        seq.on_stop(NodeId(9), stop, &mut out);
        assert!(out.is_empty());
        assert!(seq.is_active());
        stored(&mut seq, at(1), 1, 1, &mut out);
        assert_eq!(acks(&out), [(1, Ok((1, false)))]);
    }

    #[test]
    fn a_member_far_behind_is_sent_what_one_message_holds_and_then_the_rest() {
        use autobus_core::codec::Encode;
        use autobus_core::peer::PeerMessage;

        let mut seq = sequencer(3);
        let mut out = Vec::new();
        // Four records of the largest size a client may send.
        for token in 1..=4 {
            let mut publish = message("orders", None);
            publish.payload = Bytes::from(vec![token as u8; 1 << 20]);
            seq.publish(at(0), WALL, token, publish, &mut out);
        }
        // Two members take them as they come. The third lost its link and
        // holds nothing.
        for node in [1, 2] {
            stored(&mut seq, at(1), node, 4, &mut out);
        }
        out.clear();
        let nothing = StoreAnswer::Refused(Refusal::Hole {
            expected: Offset::new(1).expect("an offset"),
        });
        answer(&mut seq, at(2), 3, nothing, &mut out);
        // All four again would be more than a link carries in one message.
        assert_eq!(stores(&out), [(3, vec![1, 2, 3], 0)]);
        for output in &out {
            if let Output::Send { request, .. } = output {
                let wrapped = PeerMessage::Request(request.clone()).to_bytes().len();
                assert!(wrapped <= MAX_CHUNKED, "{wrapped}");
            }
        }
        // A late answer from before the link dropped does not count for
        // more than the member was sent again.
        out.clear();
        stored(&mut seq, at(3), 3, 4, &mut out);
        assert!(acks(&out).iter().all(|(token, _)| *token <= 3));
        // The rest follows what it took, and then everything commits.
        assert_eq!(stores(&out), [(3, vec![4], 3)]);
        out.clear();
        stored(&mut seq, at(4), 3, 4, &mut out);
        assert_eq!(acks(&out).last().map(|(token, _)| *token), Some(4));
    }

    #[test]
    fn a_commit_or_a_store_that_was_not_sent_is_owed_again() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        for node in 1..=3 {
            stored(&mut seq, at(1), node, 1, &mut out);
        }
        // The commit goes out on its own a moment after, and the link to
        // the third member does not take it.
        out.clear();
        let sent = at(1) + COMMIT_IDLE;
        seq.on_timeout(sent, &mut out);
        let lost = out
            .iter()
            .find_map(|output| match output {
                Output::Send {
                    to,
                    request: request @ Request::Commit(_),
                } if *to == NodeId(3) => Some(request.clone()),
                _ => None,
            })
            .expect("a commit for the third member");
        seq.on_unsent(sent, &lost);
        // Nothing else is published. The commit is sent to that member
        // again, and only to it. A link that is down is not asked as often as
        // a commit is sent.
        out.clear();
        let again = sent + LAG_RETRY;
        assert_eq!(seq.next_deadline(), Some(again));
        seq.on_timeout(at(again.as_millis() - 1), &mut out);
        assert!(out.is_empty());
        seq.on_timeout(again, &mut out);
        assert_eq!(
            out,
            [Output::Send {
                to: NodeId(3),
                request: lost.clone()
            }]
        );
        // What is committed meanwhile does not wait for that.
        seq.publish(again, WALL, 9, message("orders", None), &mut out);
        seq.on_unsent(again, &lost);
        for node in 1..=3 {
            stored(&mut seq, again, node, 2, &mut out);
        }
        assert_eq!(seq.next_deadline(), Some(again + COMMIT_IDLE));
        seq.on_timeout(again + COMMIT_IDLE, &mut out);
        // A store that was not sent goes again after a pause, long before
        // the member would count as silent.
        out.clear();
        seq.publish(at(70), WALL, 2, message("orders", None), &mut out);
        let unsent = out
            .iter()
            .find_map(|output| match output {
                Output::Send {
                    to,
                    request: request @ Request::Store(_),
                } if *to == NodeId(3) => Some(request.clone()),
                _ => None,
            })
            .expect("a store for the third member");
        seq.on_unsent(at(70), &unsent);
        out.clear();
        seq.on_timeout(at(70) + LAG_RETRY, &mut out);
        assert_eq!(stores(&out), [(3, vec![3], 2)]);
    }

    #[test]
    fn a_loss_after_the_wait_was_used_does_not_bring_history_back() {
        let view = successor_view(Phase::Recovered, 13, |_| {});
        let mut seq = successor(Arc::clone(&view), IdReadiness::Incomplete);
        let mut out = Vec::new();
        seq.on_view(at(0), view, &mut out);
        // The window is waited out and X is taken in this epoch.
        seq.publish(at(120_000), WALL, 1, message("orders", Some("x")), &mut out);
        let stored = StoreAnswer::Stored { tail: offset(1) };
        answer_in(&mut seq, 2, at(120_001), 1, stored, &mut out);
        assert_eq!(acks(&out), [(1, Ok((1, false)))]);
        // A loss is declared in the earlier epoch, and the wait starts
        // again. A scan of that epoch could now succeed where it failed
        // before. What it finds is still not wanted: the table has
        // entries of its own.
        let hold = |shard: &mut autobus_core::registry::ShardView| {
            shard.id_hold = Some(IdHold {
                since: Slot(14),
                base_ms: None,
                window_ms: 10_000,
            });
        };
        seq.on_view(
            at(121_000),
            successor_view(Phase::Recovered, 14, hold),
            &mut out,
        );
        assert!(!seq.ids_ready(at(121_001)), "the new wait runs");
        assert!(!seq.wants_ids(at(121_001)));
        let stale =
            Position::new(key(0, 1).generation, key(0, 1).epoch, offset(3)).expect("a position");
        let history = [(queue("orders"), Bytes::from_static(b"x"), stale, 120_000)];
        assert!(!seq.load_ids(history, at(121_001)));
    }

    #[test]
    fn a_refused_publish_with_an_id_leaves_history_open() {
        let view = successor_view(Phase::Recovered, 13, |_| {});
        let epoch = view.epoch(key(0, 2)).expect("epoch").clone();
        let limits = Limits {
            max_pending_records: 1,
            ..Limits::default()
        };
        let mut seq = Sequencer::new(
            &epoch,
            me(),
            Arc::clone(&view),
            limits,
            IdReadiness::Incomplete,
            MonoTime::ZERO,
        );
        let mut out = Vec::new();
        seq.on_view(at(0), view, &mut out);
        // The window is waited out. One record without an ID fills what
        // may be pending, and the first publish with an ID is refused.
        seq.publish(at(120_000), WALL, 1, message("orders", None), &mut out);
        seq.publish(at(120_000), WALL, 2, message("orders", Some("x")), &mut out);
        assert_eq!(acks(&out), [(2, Err(PublishError::CapacityExhausted))]);
        // Nothing of this epoch entered the table. When a loss starts
        // the wait again, history is still wanted and still loads.
        let hold = |shard: &mut autobus_core::registry::ShardView| {
            shard.id_hold = Some(IdHold {
                since: Slot(14),
                base_ms: None,
                window_ms: 10_000,
            });
        };
        seq.on_view(
            at(121_000),
            successor_view(Phase::Recovered, 14, hold),
            &mut out,
        );
        assert!(seq.wants_ids(at(121_001)));
        let earlier =
            Position::new(key(0, 1).generation, key(0, 1).epoch, offset(3)).expect("a position");
        let history = [(queue("orders"), Bytes::from_static(b"x"), earlier, 120_000)];
        assert!(seq.load_ids(history, at(121_001)));
    }

    #[test]
    fn an_unsent_store_that_carried_the_commit_still_owes_it() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        for token in 1..=3 {
            seq.publish(at(0), WALL, token, message("orders", None), &mut out);
        }
        // The first member holds all three. The second holds one and is
        // behind on the rest. The third holds one and then stalls, so
        // one record is committed and stays the only one.
        stored(&mut seq, at(1), 1, 3, &mut out);
        stored(&mut seq, at(1), 2, 1, &mut out);
        answer(&mut seq, at(1), 2, StoreAnswer::Lag(Lag::Busy), &mut out);
        // The second member is sent the rest again, before anything is
        // committed, and is busy once more.
        out.clear();
        seq.on_timeout(at(51), &mut out);
        assert_eq!(stores(&out), [(2, vec![2, 3], 0)]);
        answer(&mut seq, at(52), 2, StoreAnswer::Lag(Lag::Busy), &mut out);
        stored(&mut seq, at(55), 3, 1, &mut out);
        answer(
            &mut seq,
            at(55),
            3,
            StoreAnswer::Lag(Lag::RecoveryStalled),
            &mut out,
        );
        assert_eq!(acks(&out), [(1, Ok((1, false)))]);
        let unsent = |out: &[Output]| -> Vec<Request> {
            out.iter()
                .filter_map(|output| match output {
                    Output::Send { to, request } if *to == NodeId(2) => Some(request.clone()),
                    _ => None,
                })
                .collect()
        };
        // The commit goes out on its own. The second member's queue is
        // full, twice.
        for ms in [75, 95] {
            out.clear();
            seq.on_timeout(at(ms), &mut out);
            for request in unsent(&out) {
                assert!(matches!(request, Request::Commit(_)), "{request:?}");
                seq.on_unsent(at(ms), &request);
            }
        }
        // Its next store carries the commit, and is refused as well.
        out.clear();
        seq.on_timeout(at(102), &mut out);
        assert_eq!(stores(&out), [(2, vec![2, 3], 1)]);
        for request in unsent(&out) {
            seq.on_unsent(at(102), &request);
        }
        // Then the answer to the earlier store arrives: the member holds
        // everything, and nothing is left to send it but the commit.
        out.clear();
        stored(&mut seq, at(103), 2, 3, &mut out);
        // The queue has room again. Nothing else happens in the shard,
        // and the member still learns what committed.
        let mut told = Vec::new();
        for ms in (104..400).step_by(10) {
            out.clear();
            seq.on_timeout(at(ms), &mut out);
            told.extend(unsent(&out));
        }
        assert!(
            told.iter().any(|request| matches!(
                request,
                Request::Commit(commit) if commit.committed == offset(1)
            ) || matches!(
                request,
                Request::Store(store) if store.committed == offset(1)
            )),
            "{told:?}"
        );
    }

    #[test]
    fn history_loaded_after_the_wait_ran_out_changes_nothing() {
        // Epoch 2 follows a recovered epoch 1 and starts without its IDs.
        let view = successor_view(Phase::Recovered, 13, |_| {});
        let mut seq = successor(Arc::clone(&view), IdReadiness::Incomplete);
        let mut out = Vec::new();
        seq.on_view(at(0), view, &mut out);
        assert!(seq.wants_ids(at(119_999)));
        // It waits out a window, then takes X in its own epoch.
        seq.publish(at(120_000), WALL, 1, message("orders", Some("x")), &mut out);
        let stored = StoreAnswer::Stored { tail: offset(1) };
        answer_in(&mut seq, 2, at(120_001), 1, stored, &mut out);
        assert_eq!(acks(&out), [(1, Ok((1, false)))]);
        // A scan of epoch 1 that found X there completes only now. What
        // it found is not put beside what the sequencer holds.
        let stale =
            Position::new(key(0, 1).generation, key(0, 1).epoch, offset(3)).expect("a position");
        let history = [(queue("orders"), Bytes::from_static(b"x"), stale, 120_000)];
        assert!(!seq.wants_ids(at(120_002)));
        assert!(!seq.load_ids(history, at(120_002)));
        out.clear();
        seq.publish(at(120_003), WALL, 2, message("orders", Some("x")), &mut out);
        // The duplicate is the one of this epoch.
        let [(2, Ok(ack))] = &out
            .iter()
            .filter_map(|output| match output {
                Output::Ack { token, result } => Some((*token, *result)),
                _ => None,
            })
            .collect::<Vec<_>>()[..]
        else {
            panic!("expected one acknowledgement, got {out:?}");
        };
        assert!(ack.duplicate);
        assert_eq!(ack.position.epoch().get(), 2);
    }

    #[test]
    fn records_held_back_for_a_retry_are_sent_when_the_retry_is_cancelled() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        for token in 1..=3 {
            seq.publish(at(0), WALL, token, message("orders", None), &mut out);
        }
        // The member was busy for the second store, took the first, and is
        // sent the rest again.
        answer(&mut seq, at(1), 1, StoreAnswer::Lag(Lag::Busy), &mut out);
        stored(&mut seq, at(2), 1, 1, &mut out);
        out.clear();
        seq.on_timeout(at(51), &mut out);
        assert_eq!(stores(&out), [(1, vec![2, 3], 1)]);
        // Its busy answer to the third store arrives late and a retry is
        // owed again. A record admitted now is left for that retry.
        out.clear();
        answer(&mut seq, at(52), 1, StoreAnswer::Lag(Lag::Busy), &mut out);
        seq.publish(at(53), WALL, 4, message("orders", None), &mut out);
        assert!(stores(&out).is_empty());
        // The refill is stored, which cancels the retry. The fourth record
        // goes at once: no later publish and no timer would send it.
        out.clear();
        stored(&mut seq, at(54), 1, 3, &mut out);
        assert_eq!(stores(&out), [(1, vec![4], 3)]);
        // And it is timed like any other store.
        assert!(seq.next_deadline().is_some_and(|due| due > at(54)));
    }

    #[test]
    fn a_late_reply_to_an_earlier_store_does_not_lift_a_pause() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        seq.publish(at(0), WALL, 2, message("orders", None), &mut out);
        // The member cannot reserve space for the second record. Its
        // answer to the first arrives after that.
        answer(
            &mut seq,
            at(1),
            1,
            StoreAnswer::Lag(Lag::RecoveryStalled),
            &mut out,
        );
        stored(&mut seq, at(2), 1, 1, &mut out);
        out.clear();
        seq.publish(at(3), WALL, 3, message("orders", None), &mut out);
        assert_eq!(acks(&out), [(3, Err(PublishError::WriteCapReached))]);
        // Only holding the blocked record lifts the pause.
        out.clear();
        seq.on_timeout(at(501), &mut out);
        stored(&mut seq, at(502), 1, 2, &mut out);
        out.clear();
        seq.publish(at(503), WALL, 4, message("orders", None), &mut out);
        assert_eq!(stores(&out), [(1, vec![3], 2)]);
    }

    #[test]
    fn busy_answers_after_a_pause_spend_the_lag_budget() {
        let mut seq = sequencer(3);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        stored(&mut seq, at(1), 1, 1, &mut out);
        stored(&mut seq, at(1), 2, 1, &mut out);
        answer(
            &mut seq,
            at(1),
            3,
            StoreAnswer::Lag(Lag::RecoveryStalled),
            &mut out,
        );
        // From here the member only ever answers busy. The pause it once
        // reported does not shelter it: the budget runs and a reseat is
        // asked for.
        let budget = open_view(3).cluster.settings.lag_reply_budget_ms;
        let mut ms = 501;
        while ms <= 501 + budget + 100 {
            seq.on_timeout(at(ms), &mut out);
            answer(&mut seq, at(ms), 3, StoreAnswer::Lag(Lag::Busy), &mut out);
            ms += 50;
        }
        assert_eq!(reseats(&out).first(), Some(&(vec![3], 0)));
    }

    #[test]
    fn a_hold_that_is_older_than_the_sequencer_ends_by_registry_time() {
        let seen = |time_ms: u64, slot: u64, base_ms: Option<Option<u64>>| {
            let view = successor_view(Phase::Recovered, slot, |shard| {
                shard.id_hold = base_ms.map(|base_ms| IdHold {
                    since: Slot(13),
                    base_ms,
                    window_ms: 120_000,
                });
            });
            let mut view = Arc::unwrap_or_clone(view);
            view.time_ms = time_ms;
            Arc::new(view)
        };
        // Whether the sequencer that begins at 50 s of its own clock with
        // `first` takes an ID at `ms`, once it has seen `then`.
        let takes = |first: &Arc<RegistryView>, then: &[&Arc<RegistryView>], ms: u64| {
            let epoch = first.epoch(key(0, 2)).expect("epoch");
            let limits = Limits::default();
            let ids = IdReadiness::Incomplete;
            let mut seq = Sequencer::new(epoch, me(), Arc::clone(first), limits, ids, at(50_000));
            // It has all that history holds, so only the hold is left.
            assert!(seq.load_ids(std::iter::empty(), at(50_000)));
            let mut out = Vec::new();
            for view in then {
                seq.on_view(at(ms), Arc::clone(view), &mut out);
            }
            seq.ids_ready(at(ms))
        };
        // The hold began at 1 s of registry time, which is 90 s ago. The
        // registry drops it after its window, and the sequencer allows for a
        // clock that is a little slower.
        let running = seen(91_000, 14, Some(Some(1_000)));
        let over = 1_000 + window_over_ms(120_000);
        assert!(!takes(
            &running,
            &[&seen(120_999, 15, Some(Some(1_000)))],
            80_000
        ));
        assert!(!takes(&running, &[&seen(over - 1, 15, None)], 81_000));
        assert!(takes(&running, &[&seen(over, 15, None)], 82_000));
        // Its beginning can become known only later.
        let new = seen(900, 14, Some(None));
        let based = seen(1_000, 15, Some(Some(1_000)));
        assert!(!takes(&new, &[&based, &seen(over - 1, 16, None)], 80_000));
        assert!(takes(&new, &[&based, &seen(over, 16, None)], 80_000));
        // If it never does, the time since it was applied here decides.
        let late = seen(9_000_000, 16, None);
        assert!(!takes(&new, &[&late], 169_999));
        assert!(takes(&new, &[&late], 170_000));
    }

    #[test]
    fn a_loss_declared_after_recovery_restarts_the_wait_of_an_incomplete_table() {
        // Every earlier epoch is recovered when the sequencer starts, and
        // its table is incomplete: IDs wait 120 s from then.
        let mut seq = successor(
            successor_view(Phase::Recovered, 13, |_| {}),
            IdReadiness::Incomplete,
        );
        let mut out = Vec::new();
        // At 115 s a loss is declared in an epoch with a 10 s window.
        let hold = |shard: &mut autobus_core::registry::ShardView| {
            shard.id_hold = Some(IdHold {
                since: Slot(14),
                base_ms: None,
                window_ms: 10_000,
            });
        };
        seq.on_view(
            at(115_000),
            successor_view(Phase::Recovered, 14, hold),
            &mut out,
        );
        // Both the first wait and the hold are over at 125 s. What the
        // table does not know became uncertain again at 115 s, so the
        // longest window of the shard runs from there.
        for ms in [126_000, 234_999] {
            out.clear();
            seq.publish(at(ms), WALL, 1, message("orders", Some("m")), &mut out);
            assert_eq!(acks(&out), [(1, Err(PublishError::IdNotReady))], "at {ms}");
        }
        out.clear();
        seq.publish(at(235_000), WALL, 2, message("orders", Some("m")), &mut out);
        assert_eq!(stores(&out).len(), 1);
    }

    #[test]
    fn a_retry_to_a_blocked_member_offers_nothing_new() {
        let mut seq = sequencer(1);
        let mut out = Vec::new();
        seq.publish(at(0), WALL, 1, message("orders", None), &mut out);
        seq.publish(at(0), WALL, 2, message("orders", None), &mut out);
        // The member is behind for the second store, so a retry is owed.
        // A third record is admitted meanwhile and left for that retry.
        let behind = StoreAnswer::Lag(Lag::Behind { applied: Slot(7) });
        answer(&mut seq, at(1), 1, behind, &mut out);
        seq.publish(at(2), WALL, 3, message("orders", None), &mut out);
        // Then its answer to the first store arrives: no space reserved.
        // It was sent through 2, so that is what it is blocked on.
        answer(
            &mut seq,
            at(3),
            1,
            StoreAnswer::Lag(Lag::RecoveryStalled),
            &mut out,
        );
        out.clear();
        seq.on_timeout(at(503), &mut out);
        assert_eq!(stores(&out), [(1, vec![1, 2], 0)]);
        // Once it holds the blocked records the rest follows at once.
        out.clear();
        stored(&mut seq, at(504), 1, 2, &mut out);
        assert_eq!(stores(&out), [(1, vec![3], 2)]);
    }

    #[test]
    fn an_id_is_free_once_its_record_is_declared_lost() {
        let (n1, n2) = (incarnation(1, 5), incarnation(2, 11));
        let ended = |version, losses| {
            let mut epoch = epoch_view(1, n1, &[n1], 8, Phase::Recovered);
            epoch.recovered = Some(Slot(10));
            epoch.decision = Some(Decision {
                decided_at: Slot(9),
                version,
                end: offset(5),
                losses,
                sources: Vec::new(),
                retained_bytes: None,
            });
            epoch
        };
        let current = epoch_view(2, n2, &[n2], 12, Phase::Open);
        let at_time = |applied, epoch: Option<EpochView>, ms, hold| {
            let epochs = epoch.into_iter().chain([current.clone()]);
            let mut view = (*view(applied, epochs.collect())).clone();
            view.time_ms = ms;
            let mut shard = (*view.shards[0]).clone();
            shard.id_hold = hold;
            view.shards[0] = Arc::new(shard);
            Arc::new(view)
        };
        let window_ms = 120_000;
        let place = |n| Position::new(generation(), Epoch::FIRST, offset(n)).expect("a position");
        let loss = OffsetRange::new(offset(5), offset(5)).expect("a range");
        let lost = || Some(ended(1, vec![LossRange::bounded(loss)]));
        let hold = Some(IdHold {
            since: Slot(13),
            base_ms: Some(10_000),
            window_ms,
        });
        // The history is read 3 s after the registry has declared one of its
        // records lost, and before this node hears of that. So the ID is known
        // for longer than the hold lasts.
        let behind = || {
            let begun = at_time(12, Some(ended(0, Vec::new())), 10_000, None);
            let (limits, ids) = (Limits::default(), IdReadiness::Incomplete);
            let mut sequencer = Sequencer::new(&current, n2, begun, limits, ids, at(10_000));
            let known = [("m4", 4), ("m5", 5)];
            let known =
                known.map(|(id, n)| (queue("orders"), Bytes::from(id), place(n), window_ms));
            assert!(sequencer.load_ids(known, at(13_000)));
            let told = at_time(13, lost(), 13_000, hold);
            sequencer.on_view(at(13_000), told, &mut Vec::new());
            assert!(!sequencer.ids_ready(at(13_000)));
            sequencer
        };
        let over = 10_000 + window_over_ms(window_ms);
        let mut out = Vec::new();
        let mut sequencer = behind();
        sequencer.on_view(at(over), at_time(14, lost(), over, hold), &mut out);
        assert!(sequencer.ids_ready(at(over)));

        let again = |sequencer: &mut Sequencer, token, id: &'static str| {
            let publish = Publish {
                queue: queue("orders"),
                msg_id: Some(Bytes::from(id)),
                headers: Bytes::new(),
                payload: Bytes::from_static(b"again"),
                expected_generation: None,
                min_dedup_ms: None,
            };
            let mut out = Vec::new();
            sequencer.publish(at(over), 1_800_000_000_000, token, publish, &mut out);
            out.into_iter().find_map(|output| match output {
                Output::Ack { result, .. } => Some(result),
                _ => None,
            })
        };
        let kept = PublishAck {
            shard: key(0, 1).shard,
            position: place(4),
            duplicate: true,
        };
        assert_eq!(again(&mut sequencer, 1, "m4"), Some(Ok(kept)));
        let on_its_way = again(&mut sequencer, 2, "m5");
        assert_eq!(on_its_way, None, "it goes out as a new record");

        // The same if the epoch was trimmed as a whole meanwhile, and nothing
        // says any more what was lost there.
        let mut sequencer = behind();
        sequencer.on_view(at(over), at_time(14, None, over, hold), &mut out);
        assert!(sequencer.ids_ready(at(over)));
        assert_eq!(again(&mut sequencer, 1, "m5"), None);
    }
}
