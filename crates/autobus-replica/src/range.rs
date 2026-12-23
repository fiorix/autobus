//! Evidence for one verification or one page. Admission and completion
//! use the same checks because a view can change while a disk is busy.

use std::time::Duration;

use autobus_core::codec::Encode;
use autobus_core::hash::shard_of;
use autobus_core::id::{Member, NodeId, Offset};
use autobus_core::peer::{MAX_CHUNKED, Origin, PeerMessage};
use autobus_core::range::OffsetRange;
use autobus_core::registry::{EpochView, Location, NodeState, Phase, ShardView};
use autobus_core::store::{
    LocalStore, ReadItems, ReadOp, ReadPage, Select, Startup, StoreError, StoreOp, StoreReply,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{DecisionRef, Fetch, RangeCall, RangeDone, RangeError, RangeReply, Reply};

use crate::{Output, Pending, Replica};

// A sparse queue or a long run without IDs can exhaust neither item
// nor byte credit. Bound the work even for an empty page.
const SCAN_OFFSETS: u64 = 4096;

#[derive(Clone, Copy, Debug)]
enum Step {
    Fence,
    Seal,
    Flush,
    Verify,
    Page { ids: bool },
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Work {
    origin: Origin,
    pub(super) call: RangeCall,
    deadline: MonoTime,
    step: Step,
}

impl Work {
    fn new(origin: Origin, call: RangeCall, now: MonoTime, step: Step) -> Self {
        Self {
            origin,
            call,
            deadline: now + Duration::from_millis(call.timeout_ms),
            step,
        }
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
    pub(super) fn on_verify(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        origin: Origin,
        call: RangeCall,
        out: &mut Vec<Output>,
    ) {
        let work = Work::new(origin, call, now, Step::Fence);
        let epoch = match self.check_range(store.startup(), now, &work) {
            Ok(epoch) => epoch,
            Err(error) => return work.answer(Err(error), out),
        };
        // Another member may have supplied the decision before this one
        // ever saw a seal request. Close admission and settle its accepted
        // tail before asking the disk for evidence.
        let member = Member {
            key: epoch.key,
            sequencer: epoch.sequencer,
            replica: epoch
                .replica(self.boot.node)
                .expect("verification requires an original member"),
        };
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
        let ids = matches!(fetch.select, Select::Ids);
        let work = Work::new(origin, fetch.call, now, Step::Page { ids });
        if let Err(error) = self.check_range(store.startup(), now, &work) {
            return work.answer(Err(error), out);
        }
        let valid = match &fetch.select {
            Select::Ids => fetch.start_ms.is_none(),
            Select::Queue(queue) => {
                shard_of(queue, self.view.cluster.shard_count) == fetch.call.key.shard
            }
        };
        if !valid || fetch.max_items == 0 {
            return work.answer(Err(RangeError::Invalid), out);
        }
        let op = StoreOp::Read(page_request(fetch, work.deadline));
        self.start(store, now, op, Pending::Range(work), out);
    }

    fn check_range(
        &self,
        startup: &Startup,
        now: MonoTime,
        work: &Work,
    ) -> Result<&EpochView, RangeError> {
        let call = work.call;
        if call.to != self.boot
            || self.view.active_generation() != Some(self.boot.generation)
            || self.view.nodes.get(&self.boot.node).is_some_and(|node| {
                node.boot != Some(self.boot.boot_slot)
                    || matches!(node.state, NodeState::Blocked | NodeState::Removed)
            })
        {
            return Err(RangeError::Stale);
        }
        if self.view.applied < call.required_slot {
            return Err(RangeError::Behind {
                applied: self.view.applied,
            });
        }
        if now >= work.deadline {
            return Err(RangeError::Busy);
        }
        let shard = self.view.shard(call.key.shard).ok_or(RangeError::Stale)?;
        self.check_trim(shard, &call)?;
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
            if call.range.last() > d.end
                || d.losses.iter().any(|loss| {
                    loss.first() <= call.range.last()
                        && loss.last().is_none_or(|last| last >= call.range.first())
                })
            {
                return Err(RangeError::Unavailable(call.range));
            }
        }
        if let Step::Page { ids } = work.step {
            self.check_page(startup, shard, epoch, &call, ids)?;
        } else {
            if decision.is_none() {
                return Err(RangeError::Invalid);
            }
            if epoch.replica(self.boot.node).is_none() {
                return Err(RangeError::Unavailable(call.range));
            }
        }
        Ok(epoch)
    }

    fn check_trim(&self, shard: &ShardView, call: &RangeCall) -> Result<(), RangeError> {
        let Some(trim) = shard.trim else {
            return Ok(());
        };
        // Generation IDs have no chronological ordering. Only the
        // registry knows where each one belongs in the history.
        let index = |generation| {
            self.view
                .cluster
                .generations
                .iter()
                .position(|g| *g == generation)
                .ok_or(RangeError::Stale)
        };
        let requested = (index(call.key.generation)?, call.key.epoch);
        let through = (index(trim.generation())?, trim.epoch());
        if requested < through {
            return Err(RangeError::Trimmed { floor: Offset::MAX });
        }
        if requested == through && call.range.first() <= trim.offset() {
            return Err(RangeError::Trimmed {
                floor: trim.offset(),
            });
        }
        Ok(())
    }

    fn check_page(
        &self,
        startup: &Startup,
        shard: &ShardView,
        epoch: &EpochView,
        call: &RangeCall,
        ids: bool,
    ) -> Result<(), RangeError> {
        let unavailable = RangeError::Unavailable(call.range);
        for earlier in shard.epochs.iter().take_while(|e| e.key != call.key) {
            if earlier.phase != Phase::Recovered {
                return Err(unavailable);
            }
            if earlier.key.generation == call.key.generation
                && earlier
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
            if !covers(&epoch.locations, self.boot.node, call.range) {
                return Err(unavailable);
            }
            return Ok(());
        }
        if ids || epoch.replica(self.boot.node).is_none() || self.faults.contains(&call.key) {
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
        if epoch.decision.as_ref().is_some_and(|d| {
            d.losses
                .iter()
                .any(|loss| loss.first() <= call.range.last())
        }) {
            return Err(unavailable);
        }
        if let Some(saved) = startup
            .epochs
            .iter()
            .find(|s| s.key == call.key && !s.clean)
        {
            limit = limit.min(saved.saved_commit).min(saved.durable);
        }
        if call.range.last() > limit {
            return Err(unavailable);
        }
        Ok(())
    }

    pub(super) fn finish_range(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        mut work: Work,
        result: Result<StoreReply, StoreError>,
        out: &mut Vec<Output>,
    ) {
        let epoch = match self.check_range(store.startup(), now, &work) {
            Ok(epoch) => epoch,
            Err(error) => return work.answer(Err(error), out),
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
            // Live damage can prevent a seal of the whole member. A
            // different, intact stretch can still be proven on disk.
            (Step::Seal, Err(StoreError::Corrupt(_))) => (StoreOp::Flush, Step::Flush),
            (Step::Seal, Ok(StoreReply::Sealed(_))) | (Step::Flush, Ok(StoreReply::Done)) => {
                let decided_at = call
                    .decision
                    .expect("verification requires a decision")
                    .decided_at;
                (
                    StoreOp::Verify {
                        key: call.key,
                        decided_at,
                        range: call.range,
                    },
                    Step::Verify,
                )
            }
            (Step::Verify, Ok(StoreReply::Verified(receipt)))
                if receipt.key == call.key
                    && receipt.holder == call.to
                    && call
                        .decision
                        .is_some_and(|d| d.decided_at == receipt.decided_at)
                    && receipt.ranges == [call.range] =>
            {
                return work.answer(Ok(RangeDone::Verified(receipt)), out);
            }
            (Step::Page { .. }, Ok(StoreReply::Page(page))) => {
                return work.answer(Ok(RangeDone::Page(page)), out);
            }
            (_, Err(error)) => return work.answer(Err(range_error(error, call.range)), out),
            _ => return work.answer(Err(RangeError::Invalid), out),
        };
        work.step = step;
        self.start(store, now, op, Pending::Range(work), out);
    }
}

fn covers(locations: &[Location], node: NodeId, range: OffsetRange) -> bool {
    let mut spans = Vec::new();
    for loc in locations.iter().filter(|loc| loc.node == node) {
        if loc.range.covers(&range) {
            return true;
        }
        if loc.range.first() <= range.last() && loc.range.last() >= range.first() {
            spans.push(loc.range);
        }
    }
    spans.sort_unstable();
    let mut next = range.first();
    for span in spans {
        if span.first() > next {
            break;
        }
        if span.last() >= range.last() {
            return true;
        }
        if span.last() >= next {
            next = span.last().next().expect("below the requested last offset");
        }
    }
    false
}

pub(super) fn page_request(fetch: Fetch, deadline: MonoTime) -> ReadOp {
    let call = fetch.call;
    let after =
        Offset::new(call.range.first().get() - 1).expect("the first record offset is positive");
    let through = Offset::new(after.get() + call.range.len().min(SCAN_OFFSETS))
        .expect("the page ends within the requested range");
    // Both item variants have one tag and a count. Encoding an empty
    // page charges exactly the framing in addition to the caller's
    // record or ID budget, including the optional decision.
    let page = ReadPage {
        items: ReadItems::Records(Vec::new()),
        scanned_through: through,
    };
    let wrapper = PeerMessage::Reply(Reply::Range(Box::new(RangeReply {
        call,
        result: Ok(RangeDone::Page(page)),
    })));
    let room = MAX_CHUNKED - wrapper.to_bytes().len();
    ReadOp {
        key: call.key,
        after,
        through,
        select: fetch.select,
        start_ms: fetch.start_ms,
        max_items: fetch.max_items,
        max_bytes: fetch.max_bytes.min(room as u64),
        deadline,
    }
}

fn range_error(error: StoreError, requested: OffsetRange) -> RangeError {
    match error {
        StoreError::Busy | StoreError::RecoveryStalled => RangeError::Busy,
        StoreError::Full => RangeError::Full,
        StoreError::Stale | StoreError::Fenced => RangeError::Stale,
        StoreError::Dirty | StoreError::Hole { .. } => RangeError::Unavailable(requested),
        StoreError::Trimmed { floor } => RangeError::Trimmed { floor },
        StoreError::Conflict => RangeError::Conflict,
        StoreError::Invalid => RangeError::Invalid,
        StoreError::Io => RangeError::Io,
        StoreError::Corrupt(range) => RangeError::Corrupt(range),
        StoreError::Unavailable(range) => RangeError::Unavailable(range),
        StoreError::TooLarge { required } => RangeError::TooLarge { required },
    }
}
