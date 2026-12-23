//! One outstanding source page per repair. The original control request
//! stays separate from each bulk call over the target's own link.

use autobus_core::hash::shard_of;
use autobus_core::id::Member;
use autobus_core::peer::{LinkClass, Origin};
use autobus_core::range::OffsetRange;
use autobus_core::registry::EpochView;
use autobus_core::store::{Install, LocalStore, ReadItems, ReadPage, Select, StoreOp};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Fetch, RangeDone, RangeError, Reply, Request};

use super::{Step, Work, page_request};
use crate::{Output, Pending, Replica};

// Bound aggregate page credit even if every coordinator asks at once.
const MAX_PULLS: usize = 4;
const PAGE_ITEMS: u32 = 1024;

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
    }

    pub(super) fn repair_busy(&self, work: &Work, out: &mut Vec<Output>) -> bool {
        let disk = self.pending.values().filter_map(|p| match p {
            Pending::Range(other) if other.source.is_some() => Some(other),
            _ => None,
        });
        let mut count = 0;
        for other in self.pulls.values().map(|p| &p.work).chain(disk) {
            if other.call.key == work.call.key {
                // Sending Busy for a repeated in-flight call could race
                // the final answer to the very same caller.
                if other.call != work.call
                    || other.origin != work.origin
                    || other.source != work.source
                {
                    work.answer(Err(RangeError::Busy), out);
                }
                return true;
            }
            count += 1;
        }
        if count >= MAX_PULLS {
            work.answer(Err(RangeError::Busy), out);
            return true;
        }
        false
    }

    pub(super) fn ask(
        &mut self,
        work: Work,
        range: OffsetRange,
        now: MonoTime,
        out: &mut Vec<Output>,
    ) {
        let source = work.source.expect("only a repair asks a source");
        let id = self.pull_seq;
        let Some(next) = id.checked_add(1) else {
            return work.answer(Err(RangeError::Busy), out);
        };
        self.pull_seq = next;
        let timeout_ms = work.deadline.saturating_since(now).as_millis() as u64;
        if timeout_ms == 0 {
            return work.answer(Err(RangeError::Busy), out);
        }
        let mut call = work.call;
        call.id = id;
        call.to = source;
        call.range = range;
        call.timeout_ms = timeout_ms;
        let mut fetch = Fetch {
            call,
            select: Select::Copy,
            start_ms: None,
            max_items: PAGE_ITEMS,
            max_bytes: u64::MAX,
        };
        fetch.max_bytes = page_request(fetch.clone(), work.deadline).max_bytes;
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

    /// Earliest deadline of a source request awaiting a network reply.
    /// Disk work checks the same deadline on completion.
    pub fn next_deadline(&self) -> Option<MonoTime> {
        self.pulls.values().map(|p| p.work.deadline).min()
    }

    /// Expires unanswered source requests, including those lost to a
    /// disconnect. The coordinator can retry with a different holder.
    pub fn on_timeout(&mut self, now: MonoTime, out: &mut Vec<Output>) {
        self.pulls.retain(|_, pull| {
            if now < pull.work.deadline {
                return true;
            }
            pull.work.answer(Err(RangeError::Busy), out);
            false
        });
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
        let epoch = match self.check_range(store.startup(), &work) {
            Ok(epoch) => epoch,
            Err(error) => return work.answer(Err(error), out),
        };
        if now >= work.deadline {
            return work.answer(Err(RangeError::Busy), out);
        }
        let page = match answer.result {
            Ok(RangeDone::Page(page)) => page,
            Ok(RangeDone::Verified(_)) => return work.answer(Err(RangeError::Invalid), out),
            // The source catches up against its own registry. This
            // target has already applied through the required slot.
            Err(RangeError::Behind { .. }) => return work.answer(Err(RangeError::Busy), out),
            Err(error) => return work.answer(Err(error), out),
        };
        let min_ms = match work.step {
            Step::Install { last_ms, .. } => last_ms,
            _ => 0,
        };
        let (install, last_ms) = match self.check_copy(epoch, &pull.fetch, page, min_ms) {
            Ok(install) => install,
            Err(error) => return work.answer(Err(error), out),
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
                    .is_some_and(|id| id.len() > cluster.max_payload as usize)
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
