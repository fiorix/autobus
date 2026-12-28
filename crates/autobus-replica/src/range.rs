//! Evidence for one verification, repair, page or count. Admission and
//! completion use the same checks because a view can change while a disk is
//! busy.

mod pull;
pub(super) use pull::Pull;

use std::time::Duration;

use autobus_core::hash::shard_of;
use autobus_core::id::{Incarnation, Member, NodeId, Offset, Roles};
use autobus_core::peer::{LinkClass, MAX_CHUNKED, MAX_RECORD_BYTES, Origin, PAGE_ENVELOPE};
use autobus_core::range::{LossRange, OffsetRange, without};
use autobus_core::registry::{
    Decision, EpochView, Location, NodeState, Phase, RegistryView, RepairReceipt, ShardView,
    Trimmed,
};
use autobus_core::store::{
    CountOf, CountOp, CountPage, LocalStore, ReadOp, Select, Startup, StoreError, StoreOp,
    StoreReply,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{
    Count, DecisionRef, Fetch, RangeCall, RangeDone, RangeError, RangeReply, Reply,
};

use crate::{Output, Pending, Replica};

// A sparse queue or a long run without IDs can exhaust neither item
// nor byte credit. Bound the work even for an empty page.
const SCAN_OFFSETS: u64 = 4096;
// Seal barriers can accumulate behind one flush even when the reader
// pool is bounded. Include those waiters and unanswered pulls.
const MAX_RANGES: usize = 64;
// What the answer to a count takes on a link beside the queues: as much as a
// page, whether there is more, and what is trimmed or missing.
const COUNT_ENVELOPE: usize = PAGE_ENVELOPE + 1 + 17 + 4 + 16 * CountPage::MAX_MISSING;

#[derive(Clone, Copy, Debug)]
enum Step {
    Fence,
    Seal,
    Verify,
    Copy,
    Install {
        page: OffsetRange,
        through: Offset,
        last_ms: u64,
    },
    // A page or a count: what is released here bounds both.
    Page {
        ids: bool,
    },
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Work {
    origin: Origin,
    pub(super) call: RangeCall,
    deadline: MonoTime,
    step: Step,
    source: Option<Incarnation>,
    // A refusal can hide an observation of this store or its source.
    observed: bool,
}

impl Work {
    fn new(origin: Origin, call: RangeCall, now: MonoTime, step: Step) -> Self {
        Self {
            origin,
            call,
            deadline: now + Duration::from_millis(call.timeout_ms),
            step,
            source: None,
            observed: false,
        }
    }

    pub(super) fn note_pending(&mut self) {
        // A seal waiting for the disk can learn of damage during the
        // wait. Cached answers, fencing and flushing read no records.
        self.observed |= matches!(
            self.step,
            Step::Seal | Step::Verify | Step::Copy | Step::Page { .. }
        );
    }

    // A ban can come from another epoch while all three boots still
    // match this call. A later boot can serve the remaining history.
    fn banned(&self, view: &RegistryView) -> bool {
        let requester = self.origin.peer.incarnation(self.call.to.generation);
        let boots = [Some(self.call.to), requester, self.source];
        boots.into_iter().flatten().any(|boot| view.is_banned(boot))
    }

    fn verify(&mut self) -> StoreOp {
        self.step = Step::Verify;
        StoreOp::Verify {
            key: self.call.key,
            decided_at: self
                .call
                .decision
                .expect("verification requires a decision")
                .decided_at,
            range: self.call.range,
        }
    }

    fn proves(&self, receipt: &RepairReceipt, range: OffsetRange) -> bool {
        receipt.key == self.call.key
            && receipt.holder == self.call.to
            && self
                .call
                .decision
                .is_some_and(|d| d.decided_at == receipt.decided_at)
            && receipt.ranges == [range]
    }

    // A reconnect can change the link while the same boot waits for
    // the same bytes. Repairs have their own source queue.
    fn same_check(&self, check: &Self) -> bool {
        self.origin.class == LinkClass::Control
            && self.source.is_none()
            && self.origin.peer == check.origin.peer
            && self.call.key == check.call.key
            && self.call.to == check.call.to
            && self.call.decision == check.call.decision
            && self.call.range == check.call.range
    }

    fn answer(self, result: Result<RangeDone, RangeError>, out: &mut Vec<Output>) {
        if matches!(result, Err(RangeError::Behind { .. })) {
            out.push(Output::CatchUp {
                through: self.call.required_slot,
            });
        }
        out.push(Output::Reply {
            origin: self.origin,
            reply: Reply::Range(Box::new(RangeReply {
                call: self.call,
                result,
            })),
        });
    }
}

impl Replica {
    fn wait_for_check(&mut self, work: Work, out: &mut Vec<Output>) -> bool {
        let Some(active) = self.pending.ranges().find(|of| of.same_check(&work)) else {
            return false;
        };
        let repeated = |other: &Work| other.origin == work.origin && other.call == work.call;
        if repeated(active) {
            return true;
        }
        // Keep the running check for its observation and its timing.
        // Only the newest retry can still prove anything to this caller.
        if work.call.id <= active.call.id {
            work.answer(Err(RangeError::Busy), out);
        } else if let Some(waiting) = self.rechecks.iter_mut().find(|w| w.same_check(&work)) {
            if !repeated(waiting) {
                let skipped = if work.call.id > waiting.call.id {
                    std::mem::replace(waiting, work)
                } else {
                    work
                };
                skipped.answer(Err(RangeError::Busy), out);
            }
        } else {
            self.rechecks.push(work);
        }
        true
    }

    pub(super) fn on_verify(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        origin: Origin,
        call: RangeCall,
        source: Option<Incarnation>,
        out: &mut Vec<Output>,
    ) {
        let mut work = Work::new(origin, call, now, Step::Fence);
        work.source = source;
        let member = match self.check_call(&work) {
            Ok((_, epoch)) => epoch.replica(self.boot.node).map(|replica| Member {
                key: call.key,
                sequencer: epoch.sequencer,
                replica,
            }),
            Err(error) => return work.answer(Err(error), out),
        };
        match source {
            Some(_) if self.repair_busy(work, out) => return,
            None if self.wait_for_check(work, out) => return,
            _ => {}
        }
        if self.pending.ranges().len() + self.pulls.len() >= MAX_RANGES {
            return work.answer(Err(RangeError::Busy), out);
        }
        let Some(member) = member else {
            // A spare holds no original assignment to fence. Ask the
            // store for evidence first, even on a retry after a crash.
            let op = work.verify();
            return self.start(store, now, op, Pending::Range(work), out);
        };
        // Another member may have supplied the decision before this one
        // ever saw a seal request. Close admission and settle its accepted
        // tail before asking the disk for evidence.
        let op = StoreOp::Fence {
            member,
            applied: self.view.applied,
        };
        self.start(store, now, op, Pending::Range(work), out);
    }

    pub(super) fn on_fetch(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        origin: Origin,
        fetch: Fetch,
        out: &mut Vec<Output>,
    ) {
        let step = match fetch.select {
            Select::Copy => Step::Copy,
            Select::Queue(_) => Step::Page { ids: false },
            Select::Ids => Step::Page { ids: true },
        };
        let work = Work::new(origin, fetch.call, now, step);
        let through = match self.check_range(store.startup(), &work) {
            Ok((_, through)) => through,
            Err(error) => return work.answer(Err(error), out),
        };
        let valid = match &fetch.select {
            Select::Ids | Select::Copy => fetch.start_ms.is_none(),
            Select::Queue(queue) => {
                shard_of(queue, self.view.cluster.shard_count) == fetch.call.key.shard
            }
        };
        if !valid || fetch.max_items == 0 {
            return work.answer(Err(RangeError::Invalid), out);
        }
        if self.pending.ranges().len() + self.pulls.len() >= MAX_RANGES {
            return work.answer(Err(RangeError::Busy), out);
        }
        let mut op = page_request(fetch, work.deadline);
        op.through = op.through.min(through);
        self.start(store, now, StoreOp::Read(op), Pending::Range(work), out);
    }

    pub(super) fn on_count(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        origin: Origin,
        count: Count,
        out: &mut Vec<Output>,
    ) {
        let work = Work::new(origin, count.call, now, Step::Page { ids: false });
        let through = match self.check_range(store.startup(), &work) {
            Ok((_, through)) => through,
            Err(error) => return work.answer(Err(error), out),
        };
        if let CountOf::Queue(queue) = &count.of
            && shard_of(queue, self.view.cluster.shard_count) != count.call.key.shard
        {
            return work.answer(Err(RangeError::Invalid), out);
        }
        if self.pending.ranges().len() + self.pulls.len() >= MAX_RANGES {
            return work.answer(Err(RangeError::Busy), out);
        }
        let op = count_request(count, through, work.deadline);
        self.start(store, now, StoreOp::Count(op), Pending::Range(work), out);
    }

    // Returns how far the stretch can be served, which is less than all of
    // it only for a page or a count.
    fn check_range(
        &self,
        startup: &Startup,
        work: &Work,
    ) -> Result<(&EpochView, Offset), RangeError> {
        let (shard, epoch) = self.check_call(work)?;
        let through = match work.step {
            Step::Page { ids } => self.check_page(startup, shard, epoch, &work.call, ids)?,
            _ => work.call.range.last(),
        };
        Ok((epoch, through))
    }

    // Copy requests can change sources on a timer. All their admission
    // checks depend only on the applied view.
    fn check_call(&self, work: &Work) -> Result<(&ShardView, &EpochView), RangeError> {
        let call = work.call;
        let current = |node, boot| {
            self.view.nodes.get(&node).is_some_and(|entry| {
                entry.boot == Some(boot)
                    && !matches!(entry.state, NodeState::Blocked | NodeState::Removed)
            })
        };
        if call.timeout_ms == 0 {
            return Err(RangeError::Invalid);
        }
        if call.to != self.boot
            || self.view.active_generation() != Some(self.boot.generation)
            || work.banned(&self.view)
            || !current(self.boot.node, self.boot.boot_slot)
            || !work
                .origin
                .peer
                .boot
                .is_some_and(|boot| current(work.origin.peer.node, boot))
        {
            return Err(RangeError::Stale);
        }
        if self.view.applied < call.required_slot {
            return Err(RangeError::Behind {
                applied: self.view.applied,
            });
        }
        let shard = self.view.shard(call.key.shard).ok_or(RangeError::Stale)?;
        self.check_trim(&call)?;
        let epoch = shard.epoch(call.key).ok_or(RangeError::Stale)?;
        if call.required_slot < epoch.created {
            return Err(RangeError::Invalid);
        }
        let decision = epoch.decision.as_ref();
        if call.decision
            != decision.map(|d| DecisionRef {
                decided_at: d.decided_at,
                version: d.version,
            })
        {
            return Err(RangeError::Stale);
        }
        if matches!(epoch.phase, Phase::Decided | Phase::Recovered) != decision.is_some() {
            return Err(RangeError::Stale);
        }
        if let Some(d) = decision {
            if call.required_slot < d.decided_at {
                return Err(RangeError::Invalid);
            }
            if !matches!(work.step, Step::Page { .. })
                && let Some(gap) = undecided(d, call.range)
            {
                return Err(RangeError::Unavailable(gap));
            }
        }
        if !matches!(work.step, Step::Page { .. }) {
            if decision.is_none() {
                return Err(RangeError::Invalid);
            }
            if let Some(source) = work.source {
                // Only a node that stores is given a copy it was not
                // assigned. What a node has it is asked for, copied from and
                // has made good again whatever its role is now: the role can
                // have been taken since, and the copy can be the last one.
                let me = self.boot.node;
                let is_storing = self.view.nodes.get(&me).is_some_and(|node| {
                    node.roles.contains(Roles::STORAGE)
                        && node.up
                        && node.state == NodeState::Active
                });
                let has = || {
                    epoch.replica(me).is_some()
                        || without(&[call.range], &epoch.on_record(me)).is_empty()
                };
                if !is_storing && !has() {
                    return Err(RangeError::Unavailable(call.range));
                }
                if source.node == self.boot.node {
                    return Err(RangeError::Invalid);
                }
                if source.generation != self.boot.generation
                    || !self.view.nodes.get(&source.node).is_some_and(|node| {
                        node.boot == Some(source.boot_slot)
                            && !matches!(node.state, NodeState::Blocked | NodeState::Removed)
                    })
                {
                    return Err(RangeError::Stale);
                }
            }
        }
        Ok((shard, epoch))
    }

    fn check_trim(&self, call: &RangeCall) -> Result<(), RangeError> {
        match self.view.trimmed(call.key) {
            Some(Trimmed::Whole) => Err(RangeError::Trimmed { floor: Offset::MAX }),
            Some(Trimmed::Through(floor)) if call.range.first() <= floor => {
                Err(RangeError::Trimmed { floor })
            }
            _ => Ok(()),
        }
    }

    fn check_page(
        &self,
        startup: &Startup,
        shard: &ShardView,
        epoch: &EpochView,
        call: &RangeCall,
        ids: bool,
    ) -> Result<Offset, RangeError> {
        let unavailable = RangeError::Unavailable(call.range);
        for earlier in shard.epochs.iter().take_while(|e| e.key != call.key) {
            if earlier.phase != Phase::Recovered {
                return Err(unavailable);
            }
            // One of an earlier generation can have recovered in this one.
            if earlier
                .recovered
                .is_some_and(|slot| slot > call.required_slot)
            {
                return Err(RangeError::Stale);
            }
        }
        if epoch.phase == Phase::Recovered {
            if epoch.recovered.is_none_or(|slot| slot > call.required_slot) {
                return Err(RangeError::Stale);
            }
            // Only recovered reads and repair can cross a bounded loss
            // by asking for the next intact stretch. Before recovery a
            // client read stops at the first loss in the epoch.
            let lost = epoch
                .decision
                .as_ref()
                .and_then(|d| undecided(d, call.range));
            let away = missing(&epoch.locations, self.boot.node, call.range);
            return before(call.range, lost.into_iter().chain(away).min());
        }
        let replica = epoch.replica(self.boot.node).ok_or(unavailable)?;
        if ids || self.faults.contains(&call.key) {
            return Err(unavailable);
        }
        let mut limit = if epoch.phase == Phase::Open {
            if shard.current != Some(call.key) {
                return Err(RangeError::Stale);
            }
            self.open_committed(call.key)
        } else {
            epoch.committed_prefix
        };
        // A loss is visible as a gap only after recovery. Until then
        // even intact records beyond it are behind the boundary.
        if let Some(decision) = &epoch.decision {
            limit = limit.min(decision.end);
            // One that is trimmed is behind every reader.
            let is_left = |loss: &&LossRange| loss.last().is_none_or(|last| last > epoch.floor);
            if let Some(loss) = decision.losses.iter().find(is_left) {
                limit = limit
                    .min(Offset::new(loss.first().get() - 1).expect("loss starts at a record"));
            }
        }
        // What the store found when it opened is of earlier boots, and it can
        // be very much.
        if replica != self.boot
            && let Some(saved) = startup
                .epochs
                .iter()
                .find(|s| s.key == call.key && !s.clean)
        {
            limit = limit.min(saved.saved_commit).min(saved.durable);
        }
        before(call.range, beyond(call.range, limit))
    }

    pub(super) fn finish_range(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        mut work: Work,
        result: Result<StoreReply, StoreError>,
        out: &mut Vec<Output>,
    ) {
        let (epoch, through) = match self.check_range(store.startup(), &work) {
            Ok(checked) => checked,
            Err(error) => return self.end_range(store, now, work, Err(error), out),
        };
        let call = work.call;
        let (op, step) = match (work.step, result) {
            (Step::Fence, Ok(StoreReply::Fenced(fence))) => {
                let member = Member {
                    key: call.key,
                    sequencer: epoch.sequencer,
                    replica: fence.member,
                };
                (StoreOp::Seal { member }, Step::Seal)
            }
            (Step::Seal, Ok(StoreReply::Sealed(_))) => (work.verify(), Step::Verify),
            (Step::Verify, Ok(StoreReply::Verified(receipt)))
                if work.proves(&receipt, call.range) =>
            {
                return self.end_range(store, now, work, Ok(RangeDone::Verified(receipt)), out);
            }
            (Step::Verify, Err(StoreError::Unavailable(gap) | StoreError::Corrupt(gap)))
                if work.source.is_some() =>
            {
                let Some(missing) = OffsetRange::new(
                    call.range.first().max(gap.first()),
                    call.range.last().min(gap.last()),
                ) else {
                    return self.end_range(store, now, work, Err(RangeError::Invalid), out);
                };
                return self.ask(work, missing, now, out);
            }
            (Step::Install { page, through, .. }, Ok(StoreReply::Verified(receipt)))
                if work.proves(&receipt, page) =>
            {
                if page == call.range {
                    return self.end_range(store, now, work, Ok(RangeDone::Verified(receipt)), out);
                }
                if let Some(more) = OffsetRange::after(page.last(), through) {
                    return self.ask(work, more, now, out);
                }
                // A page only proves itself. Rechecking the requested
                // stretch finds the next hole or proves the whole range.
                (work.verify(), Step::Verify)
            }
            // What this store had of the page was found damaged while the
            // rest was written. That is no word on the source. The check
            // finds what is missing by now, and it is asked for that.
            (Step::Install { .. }, Err(StoreError::Corrupt(_))) => (work.verify(), Step::Verify),
            (Step::Page { .. } | Step::Copy, Ok(StoreReply::Page(page))) => {
                let end = page.scanned_through;
                let result = released(call.range, through, end).map(|()| RangeDone::Page(page));
                return self.end_range(store, now, work, result, out);
            }
            (Step::Page { .. }, Ok(StoreReply::Counted(page))) => {
                let end = page.scanned_through;
                let result = released(call.range, through, end).map(|()| RangeDone::Counted(page));
                return self.end_range(store, now, work, result, out);
            }
            (_, Err(error)) => {
                let error = range_error(error, &work, now);
                return self.end_range(store, now, work, Err(error), out);
            }
            _ => return self.end_range(store, now, work, Err(RangeError::Invalid), out),
        };
        // Expiry prevents another operation. A final result already
        // on disk remains useful if its binding still holds.
        if now >= work.deadline {
            return self.end_range(store, now, work, Err(RangeError::OutOfTime), out);
        }
        work.step = step;
        self.start(store, now, op, Pending::Range(work), out);
    }
}

// The part of `range` that lies past `limit`.
fn beyond(range: OffsetRange, limit: Offset) -> Option<OffsetRange> {
    OffsetRange::new(range.first().max(limit.next()?), range.last())
}

// Less may be given out than when the read of `range` through `end` began.
fn released(range: OffsetRange, through: Offset, end: Offset) -> Result<(), RangeError> {
    match beyond(range, through) {
        Some(gap) if end > through => Err(RangeError::Unavailable(gap)),
        _ => Ok(()),
    }
}

// The first part of `range` that the decided epoch does not have.
fn undecided(decision: &Decision, range: OffsetRange) -> Option<OffsetRange> {
    let losses = decision.losses.iter().filter_map(|loss| {
        let last = loss.last().unwrap_or(Offset::MAX);
        OffsetRange::new(range.first().max(loss.first()), range.last().min(last))
    });
    losses.chain(beyond(range, decision.end)).min()
}

// A page ends in front of the first gap. Where the gap is first, there is
// none.
fn before(range: OffsetRange, gap: Option<OffsetRange>) -> Result<Offset, RangeError> {
    match gap {
        None => Ok(range.last()),
        Some(gap) => Offset::new(gap.first().get() - 1)
            .filter(|last| *last >= range.first())
            .ok_or(RangeError::Unavailable(gap)),
    }
}

fn missing(locations: &[Location], node: NodeId, range: OffsetRange) -> Option<OffsetRange> {
    let mut spans = Vec::new();
    for loc in locations.iter().filter(|loc| loc.node == node) {
        if loc.range.covers(&range) {
            return None;
        }
        if loc.range.first() <= range.last() && loc.range.last() >= range.first() {
            spans.push(loc.range);
        }
    }
    spans.sort_unstable();
    let mut next = range.first();
    for span in spans {
        if span.first() > next {
            return OffsetRange::new(
                next,
                Offset::new(span.first().get() - 1).expect("positive offset"),
            );
        }
        if span.last() >= range.last() {
            return None;
        }
        if span.last() >= next {
            next = span.last().next().expect("below the requested last offset");
        }
    }
    OffsetRange::new(next, range.last())
}

fn before_first(range: OffsetRange) -> Offset {
    Offset::new(range.first().get() - 1).expect("the first record offset is positive")
}

// The store bounds the work for one answer, however long the stretch is.
pub(super) fn count_request(count: Count, through: Offset, deadline: MonoTime) -> CountOp {
    let mut of = count.of;
    if let CountOf::Names { max_bytes, .. } = &mut of {
        *max_bytes = (*max_bytes).min((MAX_CHUNKED - COUNT_ENVELOPE) as u64);
    }
    CountOp {
        key: count.call.key,
        after: before_first(count.call.range),
        through,
        of,
        deadline,
    }
}

pub(super) fn page_request(fetch: Fetch, deadline: MonoTime) -> ReadOp {
    let call = fetch.call;
    let after = before_first(call.range);
    let most = match fetch.select {
        Select::Queue(_) | Select::Ids => SCAN_OFFSETS,
        // It takes every offset, so its items bound the work. A peer names them.
        Select::Copy => u64::from(fetch.max_items.min(pull::PAGE_ITEMS)),
    };
    let through = Offset::new(after.get() + call.range.len().min(most))
        .expect("the page ends within the requested range");
    ReadOp {
        key: call.key,
        after,
        through,
        select: fetch.select,
        start_ms: fetch.start_ms,
        max_items: fetch.max_items,
        max_bytes: fetch.max_bytes.min(MAX_RECORD_BYTES as u64),
        deadline,
    }
}

fn range_error(error: StoreError, work: &Work, now: MonoTime) -> RangeError {
    match error {
        StoreError::Busy | StoreError::Full | StoreError::RecoveryStalled => {
            if now >= work.deadline {
                RangeError::OutOfTime
            } else if work.observed {
                RangeError::Unfinished
            } else {
                RangeError::Busy
            }
        }
        StoreError::Stale | StoreError::GenerationOver | StoreError::Fenced => RangeError::Stale,
        StoreError::Dirty | StoreError::Hole { .. } => RangeError::Unavailable(work.call.range),
        StoreError::Trimmed { floor } => RangeError::Trimmed { floor },
        StoreError::Conflict => RangeError::Conflict,
        StoreError::Invalid => RangeError::Invalid,
        StoreError::Io => RangeError::Io,
        StoreError::Corrupt(range) => RangeError::Corrupt(range),
        StoreError::Unavailable(range) => RangeError::Unavailable(range),
        StoreError::TooLarge { required } => RangeError::TooLarge { required },
    }
}
