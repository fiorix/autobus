//! One outstanding source page per repair. The original control request
//! stays separate from each bulk call over the target's own link.

use std::time::Duration;

use autobus_core::hash::shard_of;
use autobus_core::id::{EpochKey, Member};
use autobus_core::ingress::MAX_MSG_ID_BYTES;
use autobus_core::peer::{LinkClass, MAX_RECORD_BYTES, Origin};
use autobus_core::range::OffsetRange;
use autobus_core::registry::EpochView;
use autobus_core::store::{Install, LocalStore, ReadItems, ReadPage, Select, StoreOp};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Fetch, RangeDone, RangeError, Reply, Request};

use super::{Step, Work};
use crate::{Output, Pending, Replica};

// Bound aggregate page credit even if every coordinator asks at once.
const MAX_PULLS: usize = 4;
// Waiting requests own no page credit. Keep at most this many per
// active repair, including while the disk is fencing or installing.
const MAX_ALTERNATES: usize = 2;
// The bytes of a page are bounded as well, and larger records reach that first.
// With few small ones in a page, the source reads the same part of a block
// again for each of the next ones. A source gives no more than this either.
pub(super) const PAGE_ITEMS: u32 = 16_384;

#[derive(Debug)]
pub(crate) struct Pull {
    work: Work,
    fetch: Fetch,
}

impl Replica {
    pub(crate) fn fail_ranges(&mut self, out: &mut Vec<Output>) {
        for pending in std::mem::take(&mut self.pending).into_values() {
            if let Pending::Range(work) = pending {
                work.answer(Err(RangeError::Io), out);
            }
        }
        self.range_count = 0;
        for pull in std::mem::take(&mut self.pulls).into_values() {
            pull.work.answer(Err(RangeError::Io), out);
        }
        for work in self.alternates.drain(..).chain(self.rechecks.drain(..)) {
            work.answer(Err(RangeError::Io), out);
        }
    }

    pub(super) fn repair_busy(&mut self, work: Work, out: &mut Vec<Output>) -> bool {
        let disk = self.pending.values().filter_map(|p| match p {
            Pending::Range(other) if other.source.is_some() => Some(other),
            _ => None,
        });
        let mut count = 0;
        for other in self.pulls.values().map(|p| &p.work).chain(disk) {
            if other.call.key != work.call.key {
                count += 1;
                continue;
            }
            // A second answer to the same call could race the first.
            let repeated = |w: &Work| {
                w.origin == work.origin && w.call == work.call && w.source == work.source
            };
            if repeated(other) || self.alternates.iter().any(repeated) {
                return true;
            }
            let mut waiting = self
                .alternates
                .iter()
                .filter(|w| w.call.key == work.call.key);
            if other.call.decision == work.call.decision
                && other.call.range == work.call.range
                && other.source != work.source
                && waiting.clone().count() < MAX_ALTERNATES
                && !waiting.any(|w| w.source == work.source)
            {
                self.alternates.push_back(work);
            } else {
                work.answer(Err(RangeError::RepairBusy), out);
            }
            return true;
        }
        if count >= MAX_PULLS {
            work.answer(Err(RangeError::Busy), out);
            return true;
        }
        false
    }

    fn next_source(&mut self, key: EpochKey, now: MonoTime, out: &mut Vec<Output>) -> Option<Work> {
        while let Some(index) = self.alternates.iter().position(|w| w.call.key == key) {
            let mut next = self.alternates.remove(index).expect("queued source");
            if let Err(error) = self.check_call(&next) {
                next.answer(Err(error), out);
                continue;
            }
            // A simultaneous offer must still get a turn when the first
            // source uses its entire budget. The asker times out separately.
            next.deadline = now + Duration::from_millis(next.call.timeout_ms);
            return Some(next);
        }
        None
    }

    pub(super) fn end_range(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        work: Work,
        result: Result<RangeDone, RangeError>,
        out: &mut Vec<Output>,
    ) {
        work.answer(result, out);
        // The next caller may have learned of damage after this read
        // but before its receipt synced. It needs its own observation.
        let next = if work.source.is_some() {
            self.next_source(work.call.key, now, out)
        } else {
            self.rechecks
                .iter()
                .position(|w| work.same_check(w))
                .map(|index| self.rechecks.swap_remove(index))
        };
        if let Some(next) = next {
            self.on_verify(store, now, next.origin, next.call, next.source, out);
        }
    }

    fn failed_pull(
        &mut self,
        work: Work,
        range: OffsetRange,
        now: MonoTime,
        error: RangeError,
        out: &mut Vec<Output>,
    ) {
        work.answer(Err(error), out);
        if let Some(mut next) = self.next_source(work.call.key, now, out) {
            // Only the unfilled suffix is left. Preserve the timestamp
            // check against the last page installed from the old source.
            next.step = work.step;
            self.ask(next, range, now, out);
        }
    }

    pub(super) fn ask(
        &mut self,
        mut work: Work,
        range: OffsetRange,
        now: MonoTime,
        out: &mut Vec<Output>,
    ) {
        let source = work.source.expect("only a repair asks a source");
        let timeout_ms = work.deadline.saturating_since(now).as_millis() as u64;
        if timeout_ms == 0 {
            return self.failed_pull(work, range, now, RangeError::OutOfTime, out);
        }
        let id = self.pull_seq;
        let Some(next) = id.checked_add(1) else {
            return self.failed_pull(work, range, now, RangeError::Unfinished, out);
        };
        self.pull_seq = next;
        let mut call = work.call;
        call.id = id;
        call.to = source;
        call.range = range;
        call.timeout_ms = timeout_ms;
        let fetch = Fetch {
            call,
            select: Select::Copy,
            start_ms: None,
            max_items: PAGE_ITEMS,
            max_bytes: MAX_RECORD_BYTES as u64,
        };
        // An alternate can start here, without a local scan of its own.
        work.observed = true;
        self.pulls.insert(
            id,
            Pull {
                work,
                fetch: fetch.clone(),
            },
        );
        out.push(Output::Ask {
            to: source.node,
            request: Request::Fetch(fetch),
        });
    }

    // A closed link may never deliver a reply. Make the next timer
    // turn release the pull and try any eligible waiting source.
    pub(crate) fn recheck_pulls(&mut self) {
        for pull in self.pulls.values_mut() {
            if pull.work.banned(&self.view) {
                pull.work.deadline = MonoTime::ZERO;
            }
        }
    }

    /// Earliest deadline of a source request awaiting a network reply.
    /// A ban makes the request due immediately.
    /// Disk work checks the same deadline on completion.
    pub fn next_deadline(&self) -> Option<MonoTime> {
        self.pulls.values().map(|p| p.work.deadline).min()
    }

    /// Expires unanswered source requests, including those lost to a
    /// disconnect. A waiting source gets the next turn immediately.
    pub fn on_timeout(&mut self, now: MonoTime, out: &mut Vec<Output>) {
        while let Some((&id, _)) = self.pulls.iter().find(|(_, p)| now >= p.work.deadline) {
            let pull = self.pulls.remove(&id).expect("expired pull");
            let error = if pull.work.banned(&self.view) {
                RangeError::Stale
            } else {
                RangeError::OutOfTime
            };
            self.failed_pull(pull.work, pull.fetch.call.range, now, error, out);
        }
    }

    /// Takes a reply to [`Output::Ask`] on the authenticated outbound
    /// bulk link that carried the request. Replica fetches reserve the
    /// high half of call IDs in this boot. Other replies are ignored.
    pub fn on_reply(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        origin: Origin,
        reply: Reply,
        out: &mut Vec<Output>,
    ) {
        let Reply::Range(answer) = reply else { return };
        let id = answer.call.id;
        let Some(pull) = self.pulls.get(&id) else {
            return;
        };
        if !origin.dialed
            || origin.class != LinkClass::Bulk
            || origin.peer.incarnation(self.boot.generation) != pull.work.source
            || answer.call != pull.fetch.call
        {
            return;
        }
        let pull = self.pulls.remove(&id).expect("matched source call");
        let mut work = pull.work;
        let (install, last_ms) = match self.source_page(now, &pull, answer.result) {
            Ok(page) => page,
            Err(error) => return self.failed_pull(work, pull.fetch.call.range, now, error, out),
        };
        work.step = Step::Install {
            page: install.range,
            through: pull.fetch.call.range.last(),
            last_ms,
        };
        self.start(
            store,
            now,
            StoreOp::Install(install),
            Pending::Range(work),
            out,
        );
    }

    fn source_page(
        &self,
        now: MonoTime,
        pull: &Pull,
        result: Result<RangeDone, RangeError>,
    ) -> Result<(Install, u64), RangeError> {
        let (_, epoch) = self.check_call(&pull.work)?;
        let page = match result {
            // The deadline rules out an install. A matching report
            // that the source lacks the bytes still matters, and so does
            // one that nobody needs them, before this view says it.
            Err(
                error @ (RangeError::Corrupt(_)
                | RangeError::Unavailable(_)
                | RangeError::Trimmed { .. }),
            ) => return Err(error),
            _ if now >= pull.work.deadline => return Err(RangeError::OutOfTime),
            Ok(RangeDone::Page(page)) => page,
            // A refusal to serve the page says nothing about the
            // target's earlier scan or the state of the stretch.
            Ok(RangeDone::Verified(_) | RangeDone::Counted(_)) | Err(_) => {
                return Err(RangeError::Unfinished);
            }
        };
        let min_ms = match pull.work.step {
            Step::Install { last_ms, .. } => last_ms,
            _ => 0,
        };
        self.check_copy(epoch, &pull.fetch, page, min_ms)
    }

    fn check_copy(
        &self,
        epoch: &EpochView,
        fetch: &Fetch,
        page: ReadPage,
        mut timestamp: u64,
    ) -> Result<(Install, u64), RangeError> {
        let ReadItems::Records(records) = page.items else {
            return Err(RangeError::Invalid);
        };
        let call = fetch.call;
        let range = OffsetRange::new(call.range.first(), page.scanned_through)
            .filter(|r| call.range.covers(r) && r.len() == records.len() as u64)
            .ok_or(RangeError::Invalid)?;
        if records.len() > fetch.max_items as usize {
            return Err(RangeError::Invalid);
        }
        let cluster = &self.view.cluster;
        let mut credit = fetch.max_bytes;
        // Record decoding already checked each CRC. Check the rest of
        // the binding independently of the source's scan watermark.
        for (index, record) in records.iter().enumerate() {
            let pos = record.position();
            if pos.epoch_key(call.key.shard) != call.key
                || pos.offset().get() != range.first().get() + index as u64
                || shard_of(record.queue(), cluster.shard_count) != call.key.shard
                || record.timestamp_ms() < timestamp
                || record.headers().len() + record.payload().len() > cluster.max_payload as usize
                || record
                    .msg_id()
                    .is_some_and(|id| id.len() > MAX_MSG_ID_BYTES)
            {
                return Err(RangeError::Invalid);
            }
            timestamp = record.timestamp_ms();
            credit = credit
                .checked_sub(record.encoded_len() as u64)
                .ok_or(RangeError::Invalid)?;
        }
        let original = epoch.replica(self.boot.node).map(|replica| Member {
            key: call.key,
            sequencer: epoch.sequencer,
            replica,
        });
        Ok((
            Install {
                key: call.key,
                decided_at: call
                    .decision
                    .expect("a copy requires a decision")
                    .decided_at,
                required_slot: call.required_slot,
                original,
                range,
                records,
            },
            timestamp,
        ))
    }
}
