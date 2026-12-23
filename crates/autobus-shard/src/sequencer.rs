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
use autobus_core::ingress::{Publish, PublishAck, PublishError};
use autobus_core::position::Position;
use autobus_core::queue::QueueName;
use autobus_core::record::{Record, RecordFields};
use autobus_core::registry::{Command, DurableReport, EpochView, RegistryView};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Commit, Lag, Refusal, Reply, Request, Stop, Store, StoreAnswer};
use bytes::Bytes;

/// How long the sequencer waits before it repeats a store that a member
/// answered with a lag reply.
const LAG_RETRY: Duration = Duration::from_millis(50);
/// How long the sequencer waits before it repeats a store that a member
/// could not reserve space for. The shard is paused, not failing.
const STALLED_RETRY: Duration = Duration::from_millis(500);
/// How long after the last store a commit is sent on its own.
const COMMIT_IDLE: Duration = Duration::from_millis(20);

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

/// Whether the sequencer may admit publishes that carry a message ID.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IdReadiness {
    /// The table holds every ID that could still be inside its window.
    Ready,
    /// History could not be examined in full. IDs are admitted once the
    /// local clock reaches this reading, a full window after recovery.
    WaitUntil(MonoTime),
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
}

#[derive(Clone, Copy, Debug, Default)]
struct MemberState {
    // Highest contiguous tail the member reported.
    tail: Offset,
    // Highest offset sent to the member.
    sent: Offset,
    // Highest commit sent to the member.
    commit_sent: Offset,
    durable: Option<Offset>,
    // When the oldest unanswered store was sent.
    awaiting_since: Option<MonoTime>,
    // When the member first answered with a lag reply it has not cured.
    lag_since: Option<MonoTime>,
    // When to repeat a store after a lag reply.
    retry_at: Option<MonoTime>,
    // The member said it will not store for this epoch.
    refused: bool,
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
    id_readiness: IdReadiness,
    // The registry hold currently honoured, by the slot that started it,
    // and when it ends on the local clock.
    id_hold: Option<(Slot, MonoTime)>,
    // The slot members must have applied before they store.
    required_slot: Slot,
    last_store_at: Option<MonoTime>,
    reseat_at: Option<MonoTime>,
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
            id_readiness,
            id_hold: None,
            required_slot: epoch.created,
            last_store_at: None,
            reseat_at: None,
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

    /// Whether the sequencer still issues positions.
    pub fn is_active(&self) -> bool {
        self.state == State::Active
    }

    /// Encoded bytes of every record this epoch admitted, committed or not.
    pub fn admitted_bytes(&self) -> u64 {
        self.admitted_bytes
    }

    /// Loads message IDs recovered from earlier epochs and marks the table
    /// complete. Their windows restart now: when each was committed is not
    /// known, and a longer wait is always safe.
    pub fn load_ids(
        &mut self,
        ids: impl IntoIterator<Item = (QueueName, Bytes, Position)>,
        now: MonoTime,
    ) {
        for (queue, msg_id, position) in ids {
            self.ids.entry((queue, msg_id)).or_insert(IdEntry {
                position,
                state: IdState::Committed { at: now },
            });
        }
        self.id_readiness = IdReadiness::Ready;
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
        if let Some(gate) = shard.store_gate {
            self.required_slot = self.required_slot.max(gate);
        }
        // A hold is measured on the local clock from the moment it is
        // applied here. A registry tick could carry time from before it.
        if let Some(hold) = shard.id_hold
            && self.id_hold.is_none_or(|(since, _)| since != hold.since)
        {
            let until = now + Duration::from_millis(hold.window_ms);
            self.id_hold = Some((hold.since, until));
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
        if let Some(msg_id) = &publish.msg_id {
            let ready = shard.unresolved().next().is_none()
                && self.id_hold.is_none_or(|(_, until)| now >= until)
                && match self.id_readiness {
                    IdReadiness::Ready => true,
                    IdReadiness::WaitUntil(until) => now >= until,
                };
            if !ready {
                return Err(Err(PublishError::IdNotReady));
            }
            let id_key = (publish.queue.clone(), msg_id.clone());
            match self.ids.get(&id_key) {
                Some(entry) if matches!(entry.state, IdState::Pending) => {
                    // The retry joins the append in flight and learns its
                    // outcome with it.
                    let position = entry.position;
                    let Some(record) = self.pending_at(position.offset()) else {
                        return Err(Err(PublishError::UnknownOutcome));
                    };
                    record.tokens.push(token);
                    return Ok(());
                }
                Some(IdEntry {
                    position,
                    state: IdState::Committed { at },
                }) if now.saturating_since(*at) < self.dedup_window => {
                    return Err(Ok(PublishAck {
                        shard: self.key.shard,
                        position: *position,
                        duplicate: true,
                    }));
                }
                _ => {}
            }
            self.expire_ids(now);
            if self.ids.len() >= self.limits.max_ids {
                return Err(Err(PublishError::CapacityExhausted));
            }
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
        self.last_timestamp_ms = timestamp_ms;
        self.pending_bytes += bytes;
        self.admitted_bytes += bytes;
        if let Some(msg_id) = msg_id {
            self.ids.insert(
                (publish.queue, msg_id),
                IdEntry {
                    position,
                    state: IdState::Pending,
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
                progress.retry_at = None;
                progress.awaiting_since = (progress.tail < progress.sent).then_some(now);
                self.advance_commit(now, out);
            }
            StoreAnswer::Lag(lag) => {
                let progress = &mut self.progress[index];
                // Rewind so the retry carries everything unanswered.
                progress.sent = progress.tail;
                progress.awaiting_since = None;
                let delay = match lag {
                    // A paused shard is not a failing member: this spends
                    // no budget and asks for no reseat.
                    Lag::RecoveryStalled => STALLED_RETRY,
                    Lag::Behind { .. } | Lag::Busy => {
                        progress.lag_since.get_or_insert(now);
                        LAG_RETRY
                    }
                };
                progress.retry_at = Some(now + delay);
            }
            StoreAnswer::Refused(Refusal::Hole { expected }) => {
                // The member lost track of where it was. Resend from what
                // it expects, if those records are still held here.
                let floor = Offset::new(expected.get().saturating_sub(1)).unwrap_or(Offset::ZERO);
                if floor >= self.committed {
                    let progress = &mut self.progress[index];
                    progress.sent = floor;
                    progress.tail = progress.tail.min(floor);
                    self.send_from(now, index, out);
                } else {
                    self.refused(now, index, out);
                }
            }
            // Someone sealed the epoch: it is superseded and a reseat would
            // be rejected.
            StoreAnswer::Refused(Refusal::Fenced) => {
                self.progress[index].refused = true;
                self.close();
            }
            StoreAnswer::Refused(_) => self.refused(now, index, out),
        }
    }

    fn refused(&mut self, now: MonoTime, index: usize, out: &mut Vec<Output>) {
        self.progress[index].refused = true;
        let node = self.members[index].replica.node;
        self.request_reseat(now, vec![node], out);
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
        if !failed.is_empty() || self.reseat_at.is_some_and(|at| now >= at) {
            self.request_reseat(now, failed, out);
        }
        if self
            .last_store_at
            .is_some_and(|at| now.saturating_since(at) >= COMMIT_IDLE)
        {
            self.last_store_at = None;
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
        let commit = self
            .last_store_at
            .filter(|_| self.progress.iter().any(|p| p.commit_sent < self.committed))
            .map(|at| at + COMMIT_IDLE);
        per_member.chain([commit, self.reseat_at]).flatten().min()
    }

    fn next_offset(&self) -> Option<Offset> {
        Offset::new(self.committed.get() + self.pending.len() as u64)?.next()
    }

    fn pending_at(&mut self, offset: Offset) -> Option<&mut PendingRecord> {
        let index = offset.get().checked_sub(self.committed.get() + 1)?;
        self.pending.get_mut(usize::try_from(index).ok()?)
    }

    // Sends member `index` every record it has not been sent yet.
    fn send_from(&mut self, now: MonoTime, index: usize, out: &mut Vec<Output>) {
        let progress = &mut self.progress[index];
        if progress.refused || progress.retry_at.is_some() {
            return;
        }
        let skip = (progress.sent.get() - self.committed.get().min(progress.sent.get())) as usize;
        let records: Vec<Record> = self
            .pending
            .iter()
            .skip(skip)
            .map(|pending| pending.record.clone())
            .collect();
        let Some(last) = records.last() else {
            return;
        };
        progress.sent = last.position().offset();
        progress.commit_sent = self.committed;
        progress.awaiting_since.get_or_insert(now);
        self.last_store_at = Some(now);
        out.push(Output::Send {
            to: self.members[index].replica.node,
            request: Request::Store(Store {
                member: self.members[index],
                required_slot: self.required_slot,
                committed: self.committed,
                records,
            }),
        });
    }

    fn advance_commit(&mut self, now: MonoTime, out: &mut Vec<Output>) {
        let committed = self
            .progress
            .iter()
            .map(|progress| progress.tail)
            .min()
            .unwrap_or(Offset::ZERO);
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
    }

    fn expire_ids(&mut self, now: MonoTime) {
        if self.ids.len() < self.limits.max_ids {
            return;
        }
        let window = self.dedup_window;
        self.ids.retain(|_, entry| match entry.state {
            IdState::Pending => true,
            IdState::Committed { at } => now.saturating_since(at) < window,
        });
    }

    // Stops issuing positions. Records already sent can still commit.
    fn close(&mut self) {
        if self.state == State::Active {
            self.state = State::Closed;
        }
    }

    // Freezes commit for good. Whatever is in flight has an unknown
    // outcome: recovery decides it.
    fn freeze(&mut self, out: &mut Vec<Output>) {
        if self.state == State::Stopped {
            return;
        }
        self.state = State::Stopped;
        self.reseat_at = None;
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
        let superseded = self
            .view
            .epoch(self.key)
            .is_none_or(|epoch| epoch.superseded.is_some());
        self.close();
        if superseded {
            self.reseat_at = None;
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
                progress.awaiting_since = None;
                progress.lag_since = None;
                progress.retry_at = None;
            }
        }
        timed_out.sort_unstable();
        let durable = self
            .members
            .iter()
            .zip(&self.progress)
            .filter_map(|(member, progress)| {
                Some(DurableReport {
                    member: member.replica,
                    through: progress.durable?,
                })
            })
            .collect();
        let store_timeout = Duration::from_millis(self.view.cluster.settings.store_timeout_ms);
        self.reseat_at = Some(now + store_timeout);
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
    use autobus_core::registry::{Decision, IdHold, Phase, WriteCap};

    use super::*;
    use crate::model::{epoch_view, generation, incarnation, key, offset, queue, view};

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

    fn answer(
        seq: &mut Sequencer,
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
                    key: key(0, 1),
                    sequencer: me(),
                    replica,
                },
                responder: replica,
                answer,
            },
            out,
        );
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
        assert_eq!(store.required_slot, Slot(8));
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
                retained_bytes: 0,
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

        // Recovered: IDs are admitted.
        out.clear();
        seq.on_view(
            at(2),
            successor_view(Phase::Recovered, 13, |_| {}),
            &mut out,
        );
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
        let mut seq = successor(Arc::clone(&view), IdReadiness::WaitUntil(at(120_000)));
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
        let mut seq = successor(view, IdReadiness::WaitUntil(at(120_000)));
        let kept = Position::new(generation(), key(0, 1).epoch, offset(3)).expect("position");
        seq.load_ids([(queue("orders"), Bytes::from_static(b"m1"), kept)], at(10));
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
                member: incarnation(2, 6),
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
        for refusal in [
            Refusal::Stale,
            Refusal::Dirty,
            Refusal::Full,
            Refusal::Conflict,
        ] {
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
            retained_bytes: 0,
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
        assert_eq!(seq.next_deadline(), Some(at(20)));
        seq.on_timeout(at(19), &mut out);
        assert!(out.is_empty());
        seq.on_timeout(at(20), &mut out);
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
}
