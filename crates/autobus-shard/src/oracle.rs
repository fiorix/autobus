//! What must hold of any run, checked from outside the machines.
//!
//! The oracle sees what a client and the wire see: publishes and their
//! outcomes, the records a sequencer sends to be stored, applied registry
//! states and read batches. It keeps its own account of them and fails the
//! run the moment an observation contradicts it. It shares no state with
//! the code under test, so a defect there cannot hide itself.
//!
//! The checks are those of the protocol simulator, restated over the real
//! types: a position names one record for ever, order of success is order
//! of position, a message ID names at most one append within its window,
//! an end and a loss never change once fixed, loss is released only after
//! the old sequencer is proven stopped, an acknowledged record is either
//! readable or inside a declared loss, and a read is a prefix of what is
//! released, in position order, with gaps exactly where losses are.

use std::collections::{BTreeMap, BTreeSet};

use autobus_core::id::{EpochKey, Offset, ShardId};
use autobus_core::ingress::{PublishAck, PublishError, ReadBatch, ReadItem};
use autobus_core::position::{Cursor, Position};
use autobus_core::queue::QueueName;
use autobus_core::range::LossRange;
use autobus_core::record::Record;
use autobus_core::registry::{Phase, RegistryView, ShardView};
use bytes::Bytes;

use crate::sequencer::Token;

macro_rules! ensure {
    ($test:expr, $($arg:tt)*) => {
        if !($test) {
            return Err(format!($($arg)*));
        }
    };
}

/// Ends the test on a violation. A harness passes every verdict through
/// here, so a run never continues on an account that no longer balances.
pub fn hold(verdict: Result<(), String>) {
    if let Err(violation) = verdict {
        panic!("oracle: {violation}");
    }
}

// One offset of one epoch of one shard.
type At = (EpochKey, Offset);

#[derive(Debug)]
struct Invoked {
    shard: ShardId,
    queue: QueueName,
    msg_id: Option<Bytes>,
    // The latest position any publish of the shard had been told about when
    // this one was invoked.
    floor: Option<Position>,
}

/// One thing a read is expected to deliver.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Entry {
    /// The record at a position.
    Data(Position),
    /// A gap that resumes at a cursor.
    Gap(Cursor),
}

/// The independent account of one run.
#[derive(Debug, Default)]
pub struct Oracle {
    // The longest deduplication window in play, in milliseconds.
    window_ms: u64,
    // Every record a sequencer sent to be stored.
    issued: BTreeMap<At, Record>,
    invoked: BTreeMap<Token, Invoked>,
    // Positions a client was told hold its record, and when.
    acked: BTreeMap<At, u64>,
    // Positions that count as appended: acknowledged, or kept by recovery.
    accepted: BTreeMap<At, u64>,
    succeeded: BTreeMap<ShardId, Position>,
    ends: BTreeMap<EpochKey, Offset>,
    losses: BTreeMap<EpochKey, Vec<LossRange>>,
    recovered: BTreeSet<EpochKey>,
}

impl Oracle {
    /// An oracle for a run whose longest deduplication window is
    /// `window_ms`.
    pub fn new(window_ms: u64) -> Self {
        Self {
            window_ms,
            ..Self::default()
        }
    }

    /// A client sends a publish.
    pub fn invoke(
        &mut self,
        token: Token,
        shard: ShardId,
        queue: QueueName,
        msg_id: Option<Bytes>,
    ) {
        let floor = self.succeeded.get(&shard).copied();
        self.invoked.insert(
            token,
            Invoked {
                shard,
                queue,
                msg_id,
                floor,
            },
        );
    }

    /// A sequencer sent `record` to the members of `key`.
    pub fn assigned(&mut self, key: EpochKey, record: &Record) -> Result<(), String> {
        let position = record.position();
        ensure!(
            position.epoch_key(key.shard) == key,
            "record at {position} sent under {key:?}"
        );
        let at = (key, position.offset());
        match self.issued.get(&at) {
            Some(first) => ensure!(first == record, "position reused: {position}"),
            None => {
                self.issued.insert(at, record.clone());
            }
        }
        Ok(())
    }

    /// A publish got its outcome under the applied state `view` at local
    /// time `now_ms`.
    pub fn outcome(
        &mut self,
        token: Token,
        result: &Result<PublishAck, PublishError>,
        view: &RegistryView,
        now_ms: u64,
    ) -> Result<(), String> {
        let Some(invoked) = self.invoked.remove(&token) else {
            return Err(format!("outcome for a publish never sent: {token}"));
        };
        // A refusal or an unknown outcome claims nothing.
        let Ok(ack) = result else {
            return Ok(());
        };
        ensure!(
            ack.shard == invoked.shard,
            "publish {token} answered for shard {:?}",
            ack.shard
        );
        let key = ack.position.epoch_key(ack.shard);
        let at = (key, ack.position.offset());
        let Some(record) = self.issued.get(&at) else {
            return Err(format!(
                "ack for a position never assigned: {}",
                ack.position
            ));
        };
        ensure!(
            record.queue() == &invoked.queue && record.msg_id() == invoked.msg_id.as_ref(),
            "publish {token} answered with another record at {}",
            ack.position
        );
        if invoked.msg_id.is_some() {
            // Message IDs are decided only on complete history: every epoch
            // before the one that answered is recovered. An append is
            // answered by its own epoch, a duplicate by the current one.
            let shard = view.shard(ack.shard).ok_or("ack for an unknown shard")?;
            let answered_by = if ack.duplicate {
                shard.current
            } else {
                Some(key)
            };
            let complete = shard
                .epochs
                .iter()
                .take_while(|epoch| Some(epoch.key) != answered_by)
                .all(|epoch| epoch.phase == Phase::Recovered);
            ensure!(
                complete || answered_by.is_none(),
                "message ID decided during recovery at {}",
                ack.position
            );
        }
        if ack.duplicate {
            ensure!(
                invoked.msg_id.is_some() && self.accepted.contains_key(&at),
                "unverified duplicate at {}",
                ack.position
            );
        } else {
            ensure!(
                !self.acked.contains_key(&at),
                "two publishes acknowledged at {}",
                ack.position
            );
            if let Some(floor) = invoked.floor {
                ensure!(
                    floor
                        .partial_cmp(&ack.position)
                        .is_none_or(|order| order.is_lt()),
                    "order inversion: {floor} succeeded before {} was sent",
                    ack.position
                );
            }
            self.acked.insert(at, now_ms);
            self.accept(at, now_ms)?;
        }
        let latest = self.succeeded.entry(ack.shard).or_insert(ack.position);
        if (*latest)
            .partial_cmp(&ack.position)
            .is_some_and(|order| order.is_lt())
        {
            *latest = ack.position;
        }
        Ok(())
    }

    // Counts `at` as appended from `now_ms`. An ID names at most one append
    // within the window.
    fn accept(&mut self, at: At, now_ms: u64) -> Result<(), String> {
        if self.accepted.contains_key(&at) {
            return Ok(());
        }
        let record = &self.issued[&at];
        if let Some(msg_id) = record.msg_id() {
            for (other, since) in &self.accepted {
                let earlier = &self.issued[other];
                let same = other.0.shard == at.0.shard
                    && earlier.queue() == record.queue()
                    && earlier.msg_id() == Some(msg_id);
                ensure!(
                    !same || now_ms.saturating_sub(*since) >= self.window_ms,
                    "message ID appended twice within the window: {} and {}",
                    earlier.position(),
                    record.position()
                );
            }
        }
        self.accepted.insert(at, now_ms);
        Ok(())
    }

    /// The registry applied `view`, seen at local time `now_ms`.
    pub fn applied(&mut self, view: &RegistryView, now_ms: u64) -> Result<(), String> {
        for shard in &view.shards {
            for epoch in &shard.epochs {
                let key = epoch.key;
                let Some(decision) = &epoch.decision else {
                    ensure!(!self.ends.contains_key(&key), "decision withdrawn: {key:?}");
                    continue;
                };
                let end = *self.ends.entry(key).or_insert(decision.end);
                ensure!(end == decision.end, "end changed: {key:?}");
                if epoch.phase != Phase::Recovered {
                    ensure!(!self.recovered.contains(&key), "recovery undone: {key:?}");
                    continue;
                }
                for loss in &decision.losses {
                    match loss.last() {
                        Some(last) => ensure!(
                            loss.first() <= last && last <= end,
                            "invalid gap in {key:?}: {loss:?}"
                        ),
                        None => ensure!(
                            loss.first().get() == end.get() + 1,
                            "invalid unknown tail in {key:?}: {loss:?}"
                        ),
                    }
                }
                ensure!(
                    decision.losses.is_empty() || epoch.stopped,
                    "loss released before the sequencer stopped: {key:?}"
                );
                // A loss may be added to a recovered epoch. One that was
                // released never changes or goes away.
                if let Some(before) = self.losses.get(&key) {
                    for loss in before {
                        ensure!(
                            decision.losses.contains(loss),
                            "released loss changed in {key:?}: {loss:?}"
                        );
                    }
                }
                self.losses.insert(key, decision.losses.clone());
                let lost = |offset: Offset| decision.losses.iter().any(|l| l.contains(offset));
                // Whatever a client was told is there or is declared lost.
                for (acked_key, offset) in self.acked.keys() {
                    ensure!(
                        *acked_key != key || *offset <= end || lost(*offset),
                        "acknowledged record silently discarded: {key:?} offset {offset:?}"
                    );
                }
                if self.recovered.insert(key) {
                    // Recovery keeps records nobody was told about. Their
                    // message IDs count from here.
                    let kept: Vec<At> = self
                        .issued
                        .range((key, Offset::ZERO)..=(key, end))
                        .map(|(at, _)| *at)
                        .filter(|(_, offset)| !lost(*offset))
                        .collect();
                    for at in kept {
                        self.accept(at, now_ms)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// What a read of `queue` from the oldest record may deliver under
    /// `shard`, where `open_committed` is the commit of its current epoch.
    pub fn released(
        &self,
        shard: &ShardView,
        queue: &QueueName,
        open_committed: Offset,
    ) -> Result<Vec<Entry>, String> {
        let mut expected = Vec::new();
        for epoch in &shard.epochs {
            let key = epoch.key;
            let recovered = epoch.phase == Phase::Recovered;
            let losses: &[LossRange] = epoch.decision.as_ref().map_or(&[], |d| &d.losses);
            let limit = match (&epoch.decision, epoch.phase) {
                (Some(decision), Phase::Recovered) => decision.end,
                (_, Phase::Open) if shard.current == Some(key) => open_committed,
                (Some(decision), _) => decision.end.min(epoch.committed_prefix),
                (None, _) => epoch.committed_prefix,
            };
            for offset in (1..=limit.get()).filter_map(Offset::new) {
                if let Some(loss) = losses.iter().find(|loss| loss.contains(offset)) {
                    // Nothing is released into a loss before recovery, and
                    // nothing after it either.
                    if !recovered {
                        return Ok(expected);
                    }
                    if loss.first() == offset
                        && let Some(last) = loss.last()
                    {
                        let position = Position::new(key.generation, key.epoch, last.min(limit));
                        expected.push(Entry::Gap(position.ok_or("loss at offset zero")?.cursor()));
                    }
                    continue;
                }
                let Some(record) = self.issued.get(&(key, offset)) else {
                    return Err(format!(
                        "released position never assigned: {key:?} {offset:?}"
                    ));
                };
                if record.queue() == queue {
                    expected.push(Entry::Data(record.position()));
                }
            }
            if !recovered {
                break;
            }
            if losses.iter().any(|loss| loss.last().is_none()) {
                expected.push(Entry::Gap(Cursor::EpochEnd {
                    generation: key.generation,
                    epoch: key.epoch,
                }));
            }
        }
        Ok(expected)
    }

    /// A read of `queue` from the oldest record returned `batch`. `complete`
    /// says the read ended because nothing more was released, not because
    /// the batch was full.
    pub fn read(
        &self,
        shard: &ShardView,
        queue: &QueueName,
        open_committed: Offset,
        batch: &ReadBatch,
        complete: bool,
    ) -> Result<(), String> {
        let expected = self.released(shard, queue, open_committed)?;
        let mut got = Vec::new();
        for item in &batch.items {
            match item {
                ReadItem::Record(record) => {
                    let position = record.position();
                    let at = (position.epoch_key(shard.shard), position.offset());
                    ensure!(
                        self.issued.get(&at) == Some(record),
                        "read delivered a record nobody sent at {position}"
                    );
                    got.push(Entry::Data(position));
                }
                ReadItem::Gap(gap) => got.push(Entry::Gap(gap.next_after)),
            }
        }
        ensure!(
            expected.starts_with(&got),
            "read passed an unresolved end, skipped or reordered: got {got:?}, released {expected:?}"
        );
        ensure!(
            !complete || got == expected,
            "read stopped before the release tip: got {got:?}, released {expected:?}"
        );
        // An acknowledgment means every member held the record, so the
        // commit of the open epoch covers it.
        if let Some(current) = shard.current {
            for (key, offset) in self.acked.keys() {
                ensure!(
                    *key != current || *offset <= open_committed,
                    "acknowledged past the commit: {key:?} {offset:?}"
                );
            }
        }
        Ok(())
    }

    /// How many records were sent to be stored, acknowledged and counted as
    /// appended. A run that exercised nothing proves nothing.
    pub fn stats(&self) -> (usize, usize, usize) {
        (self.issued.len(), self.acked.len(), self.accepted.len())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use autobus_core::id::Slot;
    use autobus_core::ingress::{Gap, GapKind};
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::Decision;

    use super::*;
    use crate::model::{epoch_view, incarnation, key, offset, queue, record, view};

    const WINDOW: u64 = 120_000;

    fn id(text: &'static str) -> Option<Bytes> {
        Some(Bytes::from_static(text.as_bytes()))
    }

    fn open() -> Arc<RegistryView> {
        let seq = incarnation(1, 5);
        view(9, vec![epoch_view(1, seq, &[seq], 8, Phase::Open)])
    }

    // Epoch 1 with a fixed end and epoch 2 open.
    fn ended(phase: Phase, end: u64, losses: Vec<LossRange>, stopped: bool) -> Arc<RegistryView> {
        let seq = incarnation(1, 5);
        let mut old = epoch_view(1, seq, &[seq], 8, phase);
        old.committed_prefix = offset(end);
        old.stopped = stopped;
        old.decision = Some(Decision {
            decided_at: Slot(12),
            version: 0,
            end: offset(end),
            losses,
            sources: Vec::new(),
            retained_bytes: 0,
        });
        view(13, vec![old, epoch_view(2, seq, &[seq], 9, Phase::Open)])
    }

    fn ack(epoch: u32, at: u64, duplicate: bool) -> Result<PublishAck, PublishError> {
        let key = key(0, epoch);
        Ok(PublishAck {
            shard: key.shard,
            position: Position::new(key.generation, key.epoch, offset(at)).expect("position"),
            duplicate,
        })
    }

    // Sends a publish, has its record assigned at `at` of `epoch` and
    // acknowledges it.
    fn publish(
        oracle: &mut Oracle,
        token: Token,
        epoch: u32,
        at: u64,
        msg_id: Option<Bytes>,
        now_ms: u64,
    ) -> Result<(), String> {
        let key = key(0, epoch);
        oracle.invoke(token, key.shard, queue("orders"), msg_id.clone());
        let text = msg_id
            .as_ref()
            .map(|id| std::str::from_utf8(id).expect("text"));
        oracle.assigned(key, &record(key, at, "orders", text))?;
        oracle.outcome(token, &ack(epoch, at, false), &open(), now_ms)
    }

    fn failure(result: Result<(), String>) -> String {
        result.expect_err("the oracle should have objected")
    }

    #[test]
    fn a_plain_run_passes() {
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, 1, None, 0).expect("first");
        publish(&mut oracle, 2, 1, 2, id("m"), 1).expect("second");
        // A retry of the same ID is told where the first one went.
        oracle.invoke(3, key(0, 1).shard, queue("orders"), id("m"));
        oracle
            .outcome(3, &ack(1, 2, true), &open(), 2)
            .expect("duplicate");
        oracle.applied(&open(), 2).expect("view");
        assert_eq!(oracle.stats(), (2, 2, 2));
    }

    #[test]
    fn a_position_names_one_record() {
        let mut oracle = Oracle::new(WINDOW);
        let key = key(0, 1);
        oracle
            .assigned(key, &record(key, 1, "orders", None))
            .expect("first");
        oracle
            .assigned(key, &record(key, 1, "orders", None))
            .expect("a resend of the same record");
        let error = failure(oracle.assigned(key, &record(key, 1, "other", None)));
        assert!(error.contains("position reused"), "{error}");
    }

    #[test]
    fn success_order_is_position_order() {
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, 5, None, 0).expect("first");
        // Sent after the first succeeded, and placed before it.
        let error = failure(publish(&mut oracle, 2, 1, 4, None, 1));
        assert!(error.contains("order inversion"), "{error}");
    }

    #[test]
    fn a_message_id_names_one_append_within_the_window() {
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, 1, id("m"), 0).expect("first");
        let error = failure(publish(&mut oracle, 2, 1, 2, id("m"), WINDOW - 1));
        assert!(error.contains("appended twice"), "{error}");
        // Past the window the ID is free again.
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, 1, id("m"), 0).expect("first");
        publish(&mut oracle, 2, 1, 2, id("m"), WINDOW).expect("after the window");
    }

    #[test]
    fn a_record_kept_by_recovery_holds_its_message_id() {
        let mut oracle = Oracle::new(WINDOW);
        let old = key(0, 1);
        // Sent to be stored, never acknowledged, and inside the end that
        // recovery fixed.
        oracle
            .assigned(old, &record(old, 1, "orders", Some("m")))
            .expect("assigned");
        oracle
            .applied(&ended(Phase::Recovered, 1, Vec::new(), false), 1_000)
            .expect("recovered");
        let new = key(0, 2);
        oracle.invoke(7, new.shard, queue("orders"), id("m"));
        oracle
            .assigned(new, &record(new, 1, "orders", Some("m")))
            .expect("assigned");
        let view = ended(Phase::Recovered, 1, Vec::new(), false);
        let error = failure(oracle.outcome(7, &ack(2, 1, false), &view, 2_000));
        assert!(error.contains("appended twice"), "{error}");
    }

    #[test]
    fn a_message_id_is_not_decided_during_recovery() {
        let mut oracle = Oracle::new(WINDOW);
        let new = key(0, 2);
        oracle.invoke(1, new.shard, queue("orders"), id("m"));
        oracle
            .assigned(new, &record(new, 1, "orders", Some("m")))
            .expect("assigned");
        let view = ended(Phase::Decided, 3, Vec::new(), false);
        let error = failure(oracle.outcome(1, &ack(2, 1, false), &view, 0));
        assert!(error.contains("during recovery"), "{error}");
    }

    #[test]
    fn a_duplicate_must_point_at_an_append() {
        let mut oracle = Oracle::new(WINDOW);
        let key = key(0, 1);
        oracle.invoke(1, key.shard, queue("orders"), id("m"));
        oracle
            .assigned(key, &record(key, 1, "orders", Some("m")))
            .expect("assigned");
        // Assigned, and nobody was told it was appended.
        let error = failure(oracle.outcome(1, &ack(1, 1, true), &open(), 0));
        assert!(error.contains("unverified duplicate"), "{error}");
    }

    #[test]
    fn an_end_and_a_released_loss_never_change() {
        let mut oracle = Oracle::new(WINDOW);
        oracle
            .applied(&ended(Phase::Decided, 6, Vec::new(), false), 0)
            .expect("decided");
        let error = failure(oracle.applied(&ended(Phase::Decided, 5, Vec::new(), false), 1));
        assert!(error.contains("end changed"), "{error}");

        let mut oracle = Oracle::new(WINDOW);
        let hole = LossRange::bounded(OffsetRange::new(offset(3), offset(4)).expect("range"));
        oracle
            .applied(&ended(Phase::Recovered, 6, vec![hole], true), 0)
            .expect("recovered with a loss");
        let error = failure(oracle.applied(&ended(Phase::Recovered, 6, Vec::new(), true), 1));
        assert!(error.contains("released loss changed"), "{error}");
    }

    #[test]
    fn loss_is_released_only_after_the_sequencer_stopped() {
        let mut oracle = Oracle::new(WINDOW);
        let tail = LossRange::unknown_tail(offset(3)).expect("tail");
        let error = failure(oracle.applied(&ended(Phase::Recovered, 2, vec![tail], false), 0));
        assert!(error.contains("before the sequencer stopped"), "{error}");
        oracle
            .applied(&ended(Phase::Recovered, 2, vec![tail], true), 0)
            .expect("stopped first");
        // A tail that does not start right after the end is no tail.
        let mut oracle = Oracle::new(WINDOW);
        let late = LossRange::unknown_tail(offset(5)).expect("tail");
        let error = failure(oracle.applied(&ended(Phase::Recovered, 2, vec![late], true), 0));
        assert!(error.contains("invalid unknown tail"), "{error}");
    }

    #[test]
    fn an_acknowledged_record_is_kept_or_declared_lost() {
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, 1, None, 0).expect("first");
        publish(&mut oracle, 2, 1, 2, None, 1).expect("second");
        // The end is fixed at 1 with nothing declared lost after it.
        let error = failure(oracle.applied(&ended(Phase::Recovered, 1, Vec::new(), true), 2));
        assert!(error.contains("silently discarded"), "{error}");
        // With the tail declared lost the account balances.
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, 1, None, 0).expect("first");
        publish(&mut oracle, 2, 1, 2, None, 1).expect("second");
        let tail = LossRange::unknown_tail(offset(2)).expect("tail");
        oracle
            .applied(&ended(Phase::Recovered, 1, vec![tail], true), 2)
            .expect("declared");
    }

    fn data(epoch: u32, at: u64) -> ReadItem {
        ReadItem::Record(record(key(0, epoch), at, "orders", None))
    }

    fn gap(next_after: Cursor) -> ReadItem {
        ReadItem::Gap(Gap {
            kind: GapKind::Loss,
            next_after,
            reason: None,
        })
    }

    // Six records in epoch 1 and two in epoch 2, all of one queue.
    fn filled() -> Oracle {
        let mut oracle = Oracle::new(WINDOW);
        for at in 1..=6 {
            oracle
                .assigned(key(0, 1), &record(key(0, 1), at, "orders", None))
                .expect("assigned");
        }
        for at in 1..=2 {
            oracle
                .assigned(key(0, 2), &record(key(0, 2), at, "orders", None))
                .expect("assigned");
        }
        oracle
    }

    fn batch(items: Vec<ReadItem>) -> ReadBatch {
        ReadBatch {
            items,
            next_after: Cursor::GenerationStart(key(0, 1).generation),
        }
    }

    #[test]
    fn a_read_is_a_prefix_of_what_is_released() {
        let oracle = filled();
        let orders = queue("orders");
        let hole = LossRange::bounded(OffsetRange::new(offset(3), offset(4)).expect("range"));
        let state = ended(Phase::Recovered, 6, vec![hole], true);
        let shard = &state.shards[0];
        let after_hole = Position::new(key(0, 1).generation, key(0, 1).epoch, offset(4))
            .expect("position")
            .cursor();
        let full = vec![
            data(1, 1),
            data(1, 2),
            gap(after_hole),
            data(1, 5),
            data(1, 6),
            data(2, 1),
            data(2, 2),
        ];
        oracle
            .read(shard, &orders, offset(2), &batch(full.clone()), true)
            .expect("the whole released log");
        oracle
            .read(shard, &orders, offset(2), &batch(full[..3].to_vec()), false)
            .expect("a full batch may stop anywhere");
        // Stopping early while claiming there is no more.
        let short = batch(full[..3].to_vec());
        let error = failure(oracle.read(shard, &orders, offset(2), &short, true));
        assert!(error.contains("before the release tip"), "{error}");
        // The lost records read through with no gap.
        let through = batch(vec![data(1, 1), data(1, 2), data(1, 3)]);
        let error = failure(oracle.read(shard, &orders, offset(2), &through, false));
        assert!(error.contains("skipped or reordered"), "{error}");
        // The gap left out.
        let skipped = batch(vec![data(1, 1), data(1, 2), data(1, 5)]);
        let error = failure(oracle.read(shard, &orders, offset(2), &skipped, false));
        assert!(error.contains("skipped or reordered"), "{error}");
    }

    #[test]
    fn a_read_never_passes_an_end_that_is_not_recovered() {
        let oracle = filled();
        let orders = queue("orders");
        // Decided through 6 with commit proven through 6, not recovered:
        // epoch 2 is not released, whatever its commit.
        let state = ended(Phase::Decided, 6, Vec::new(), false);
        let shard = &state.shards[0];
        let old: Vec<ReadItem> = (1..=6).map(|at| data(1, at)).collect();
        oracle
            .read(shard, &orders, offset(2), &batch(old.clone()), true)
            .expect("through the proven commit");
        let mut past = old;
        past.push(data(2, 1));
        let error = failure(oracle.read(shard, &orders, offset(2), &batch(past), false));
        assert!(error.contains("passed an unresolved end"), "{error}");
    }

    #[test]
    fn a_read_delivers_what_was_sent_and_an_ack_is_within_the_commit() {
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, 1, None, 0).expect("first");
        publish(&mut oracle, 2, 1, 2, None, 1).expect("second");
        let state = open();
        let shard = &state.shards[0];
        let orders = queue("orders");
        // Another record at an assigned position.
        let forged = ReadItem::Record(record(key(0, 1), 1, "orders", Some("x")));
        let error = failure(oracle.read(shard, &orders, offset(2), &batch(vec![forged]), false));
        assert!(error.contains("nobody sent"), "{error}");
        // Both were acknowledged, and the commit covers only one.
        let error = failure(oracle.read(shard, &orders, offset(1), &batch(vec![data(1, 1)]), true));
        assert!(error.contains("past the commit"), "{error}");
    }
}
