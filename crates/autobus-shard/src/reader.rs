//! The read planner: it turns one read request into reads of the local
//! store and reported gaps, in position order, and never past what is
//! released.
//!
//! Release follows log order. A recovered epoch is readable through its
//! end, with its declared losses reported as gaps. A superseded epoch that
//! is not recovered yet is readable through its proven commit and nothing
//! after it is, however far later epochs have advanced. The current epoch
//! is readable through the commit this node knows. What is trimmed is told
//! of as one gap, whatever was in it.
//!
//! A cluster that lost most of its voters goes on in a new generation, and
//! what the old one still did then, nobody knows. So every shard has a gap
//! between the two, also one that seems to have lost nothing.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use autobus_core::id::{Epoch, EpochKey, GenerationId, Offset, Slot};
use autobus_core::ingress::{
    Gap, GapKind, GapReason, ReadBatch, ReadError, ReadItem, ReadRequest, ReadStart,
};
use autobus_core::position::{Cursor, Position};
use autobus_core::range::LossRange;
use autobus_core::registry::{EpochView, Phase, RegistryView, ShardView};
use autobus_core::store::{ReadItems, ReadOp, ReadPage, Select, StoreError};
use autobus_core::time::MonoTime;

/// How often one read begins again before it gives up. A conflicting
/// change of decision is a rare act of an operator or of recovery, and a
/// read that meets several in a row lets its caller try afresh.
const MAX_RESTARTS: u8 = 3;

/// How many store pages one batch may take. A queue with few records on a
/// busy shard could otherwise scan for as long as others keep appending.
/// The batch then ends where the scan stands, and the watermark carries
/// the progress to the next read.
///
/// A read that is still looking for its starting time is not cut before it
/// has searched what was there when it began: the watermark of an empty
/// batch would let the next read start before that time, and a time newer
/// than every record must report the released tip. Past that the bound
/// applies again, or the search could chase a tip that keeps moving.
const MAX_PAGES: u32 = 64;

/// What the host does next for a read.
#[derive(Clone, Debug, PartialEq)]
pub enum Step {
    /// Submit `op` to the local store and report the page with
    /// [`Reader::on_page`], or the failure with [`Reader::on_error`].
    Read(ReadOp),
    /// Nothing more is released now. A read that waits calls
    /// [`Reader::step`] again when the commit or the registry moves; any
    /// read may end here with [`Reader::finish`].
    Idle,
    /// The batch is full or failed.
    Done(Result<ReadBatch, ReadError>),
}

/// One read in progress.
#[derive(Debug)]
pub struct Reader {
    request: ReadRequest,
    // Those of the cluster, oldest first. None is added while a node runs.
    generations: Vec<GenerationId>,
    // Where the scan stands. Everything through it is delivered, reported
    // as a gap or proven not to match.
    at: Cursor,
    items: Vec<ReadItem>,
    bytes: u64,
    // Skip records stamped before this, until the first one that is not.
    // While it is set the read is a search. It ends with a record or at the
    // end of what is released, and nowhere else: whoever goes on from there
    // does so without the time.
    since_ms: Option<u64>,
    failed: Option<ReadError>,
    // The store had nothing to add to the last stretch asked for.
    stalled: bool,
    // How far this node's own copy of an unrecovered epoch may be served.
    local: BTreeMap<EpochKey, Offset>,
    // Where the read began, to begin again from.
    start: Cursor,
    start_since_ms: Option<u64>,
    // The released tip when a read by time first found every epoch before
    // it recovered: how far its search for the starting time may run without
    // counting pages. Until then more that is old can be released, however
    // long the read is under way.
    seek_until: Option<Cursor>,
    // What the batch drew from each epoch, and under which decision.
    seen: BTreeMap<EpochKey, Drawn>,
    restarts: u8,
    pages: u32,
}

// The stretch of one epoch a batch covered: delivered, reported as a gap
// or proven not to match.
#[derive(Debug)]
struct Drawn {
    // The decision the stretch was covered under, with its losses.
    decision: Option<(Slot, u32)>,
    losses: Vec<LossRange>,
    // After `from`, through `through`. `u64::MAX` reaches past an unknown
    // tail.
    from: u64,
    through: u64,
}

impl Drawn {
    // Whether the epoch as it stands now contradicts what was covered: a
    // loss inside the stretch that was not there, or an end fixed below
    // it. A decision that appears or changes elsewhere, such as a clean
    // seal of an epoch read while it was open, contradicts nothing.
    fn contradicted_by(&self, epoch: &EpochView) -> bool {
        let Some(decision) = &epoch.decision else {
            return self.decision.is_some();
        };
        let within = |losses: &[LossRange]| -> Vec<LossRange> {
            losses
                .iter()
                .filter(|loss| {
                    loss.first().get() <= self.through
                        && loss.last().is_none_or(|last| last.get() > self.from)
                })
                .copied()
                .collect()
        };
        let cut_short = self.decision.is_none()
            && self.through != u64::MAX
            && decision.end.get() < self.through;
        cut_short || within(&decision.losses) != within(&self.losses)
    }
}

impl Reader {
    /// Starts a read of `shard`. `open_committed` is the commit this node
    /// knows for the shard's current epoch.
    pub fn new(
        request: ReadRequest,
        view: &RegistryView,
        shard: &ShardView,
        open_committed: Offset,
    ) -> Result<Self, ReadError> {
        let generations = view.cluster.generations.clone();
        let (Some(first), Some(active)) = (generations.first(), generations.last()) else {
            return Err(ReadError::Unavailable);
        };
        let entry = Cursor::GenerationStart(*first);
        // Right after what is trimmed, which is no gap for a reader that
        // asks for what there is.
        let oldest = shard.trim.unwrap_or(entry);
        let tip = release_tip(shard, *active, open_committed);
        let (at, since_ms) = match request.start {
            ReadStart::Oldest => (oldest, None),
            // In front of what is trimmed. The first step looks whether
            // anything the read asks for can have been there.
            ReadStart::Time(ms) => (entry, Some(ms)),
            ReadStart::Tail => (tip, None),
            ReadStart::After(cursor) => {
                check_cursor(view, shard, &cursor)?;
                (cursor, None)
            }
        };
        if request.max_items == 0 {
            return Err(ReadError::InvalidRequest);
        }
        Ok(Self {
            request,
            generations,
            at,
            items: Vec::new(),
            bytes: 0,
            since_ms,
            failed: None,
            stalled: false,
            local: BTreeMap::new(),
            start: at,
            start_since_ms: since_ms,
            seek_until: None,
            seen: BTreeMap::new(),
            restarts: 0,
            pages: 0,
        })
    }

    /// Bounds what this node serves from its own copy of epochs that are
    /// not recovered. A member that restarted uncleanly holds a verified
    /// prefix it cannot vouch for beyond the commit it had saved, whatever
    /// commit the registry has since proven.
    #[must_use]
    pub fn limit_local(mut self, saved_commits: BTreeMap<EpochKey, Offset>) -> Self {
        self.local = saved_commits;
        self
    }

    /// Whether the batch holds a record or a gap already. A read that
    /// waits returns as soon as it does.
    pub fn has_items(&self) -> bool {
        !self.items.is_empty()
    }

    /// Advances the read as far as the applied state allows without IO.
    pub fn step(&mut self, shard: &ShardView, open_committed: Offset, deadline: MonoTime) -> Step {
        if let Some(error) = self.failed.take() {
            return Step::Done(Err(error));
        }
        // A batch is gathered over time, and it must be a prefix of the log
        // as released when it is handed over. A loss declared in a stretch
        // the batch already covered, or an end fixed below it, leaves it a
        // mix of two states that never existed together, and the read
        // begins again from its cursor. The state does not change within
        // one call, so once is enough.
        if !self.stands(shard) {
            if self.restarts >= MAX_RESTARTS {
                return Step::Done(Err(ReadError::Unavailable));
            }
            self.restart();
        }
        if self.seek_until.is_none() && first_unrecovered(shard).is_none() {
            let active = self.generations.last();
            self.seek_until = active.map(|active| release_tip(shard, *active, open_committed));
        }
        loop {
            if self.is_full() && self.since_ms.is_none() {
                return Step::Done(Ok(self.batch()));
            }
            // A read that still looks for its starting time has missed
            // nothing of what is trimmed if all of that is older.
            if let Some(trim) = shard.trim
                && self.since_ms.is_some_and(|ms| ms > shard.trim_ms)
                && self.is_before(self.at, trim)
            {
                self.at = trim;
                self.stalled = false;
                continue;
            }
            // The floor can pass a read that is under way. What it has by
            // then was released and stays in the batch.
            if let Some(trim) = shard.trimmed_in(self.at.generation())
                && self.at < trim
            {
                self.at = trim;
                self.stalled = false;
                self.tell_gap(GapKind::Trimmed, None);
                continue;
            }
            // Bring the cursor into the form "after an offset of an epoch".
            let Some((index, offset, cursor)) = locate(shard, self.at) else {
                if self.enter_next_generation(shard) {
                    continue;
                }
                return Step::Idle;
            };
            // Release follows log order: nothing after the first epoch
            // that is not recovered is served, wherever the cursor points.
            // The watermark stays where it was: moving it would report
            // progress that was not made.
            if first_unrecovered(shard).is_some_and(|barrier| index > barrier) {
                return Step::Idle;
            }
            self.at = cursor;
            let epoch = &shard.epochs[index];
            self.seen.entry(epoch.key).or_insert_with(|| Drawn {
                decision: decision_of(epoch),
                losses: epoch
                    .decision
                    .as_ref()
                    .map_or_else(Vec::new, |d| d.losses.clone()),
                from: offset.get(),
                through: offset.get(),
            });
            match self.ahead(shard, open_committed, index, offset) {
                Ahead::Wait => return Step::Idle,
                Ahead::Consumed { tail_lost } => {
                    // An unknown tail is reported once, by moving to the
                    // cursor that resumes after it.
                    if tail_lost {
                        self.reach(epoch.key, u64::MAX);
                        self.at = Cursor::EpochEnd {
                            generation: epoch.key.generation,
                            epoch: epoch.key.epoch,
                        };
                        self.tell_gap(GapKind::Loss, None);
                        continue;
                    }
                    match next_in_generation(shard, index) {
                        Some(next) => self.at = start_of(next),
                        None if self.enter_next_generation(shard) => {}
                        None => return Step::Idle,
                    }
                }
                // A declared loss right ahead is reported instead of read.
                Ahead::Loss { last } => {
                    self.reach(epoch.key, last.get());
                    self.at = at(epoch, last);
                    self.tell_gap(GapKind::Loss, None);
                }
                Ahead::Records { through } => {
                    if self.stalled {
                        return Step::Idle;
                    }
                    if self.pages >= MAX_PAGES && !self.seeking() {
                        return Step::Done(Ok(self.batch()));
                    }
                    return Step::Read(ReadOp {
                        key: epoch.key,
                        after: offset,
                        through,
                        select: Select::Queue(self.request.queue.clone()),
                        start_ms: self.since_ms,
                        // One at least: a search with a batch full of gaps
                        // still has to find where it ends.
                        max_items: (self.request.max_items as usize)
                            .saturating_sub(self.items.len())
                            .max(1) as u32,
                        max_bytes: self.request.max_bytes.saturating_sub(self.bytes),
                        deadline,
                    });
                }
            }
        }
    }

    /// Lets the scan go on past the page bound. For a read that waits: a
    /// batch that ended empty at the bound has nothing to deliver, and the
    /// wait continues from where the scan stands.
    pub fn more_pages(&mut self) {
        self.pages = 0;
    }

    // Whether the read is still searching for its starting time within
    // what was there when it began.
    fn seeking(&self) -> bool {
        let is_within = |tip| self.is_before(self.at, tip);
        self.since_ms.is_some() && self.seek_until.is_none_or(is_within)
    }

    // Whether `a` stands before `b` in the history of the cluster.
    fn is_before(&self, a: Cursor, b: Cursor) -> bool {
        let place = |cursor: Cursor| {
            let generation = cursor.generation();
            self.generations.iter().position(|g| *g == generation)
        };
        a.partial_cmp(&b)
            .map_or_else(|| place(a) < place(b), Ordering::is_lt)
    }

    // Reports the gap at the end of the generation that the read stands in.
    // Returns whether there was one to report: not in the active generation,
    // and not before all that came earlier is recovered.
    fn enter_next_generation(&mut self, shard: &ShardView) -> bool {
        let generation = self.at.generation();
        let mut later = self.generations.iter().skip_while(|g| **g != generation);
        let Some(next) = later.nth(1) else {
            return false;
        };
        let next_after = Cursor::GenerationStart(*next);
        if first_unrecovered(shard)
            .is_some_and(|barrier| self.is_before(start_of(&shard.epochs[barrier]), next_after))
        {
            return false;
        }
        self.at = next_after;
        self.stalled = false;
        self.tell_gap(GapKind::Loss, Some(GapReason::ClusterRecovery));
        true
    }

    fn is_full(&self) -> bool {
        self.items.len() >= self.request.max_items as usize
    }

    // Puts the gap that ends where the read stands now into the batch. A
    // search goes on behind it, however many there are. If there is no room
    // for all, the last ones stay: each says that something in front of it may
    // be missing, so whatever the read has passed is told. That goes for a
    // trim behind a loss as well: what was lost there would be gone by now.
    fn tell_gap(&mut self, kind: GapKind, reason: Option<GapReason>) {
        if self.is_full() {
            self.items.remove(0);
        }
        self.items.push(ReadItem::Gap(Gap {
            kind,
            next_after: self.at,
            reason,
        }));
    }

    // Whether everything the batch covered still agrees with `shard`.
    fn stands(&mut self, shard: &ShardView) -> bool {
        let mut found = 0;
        for epoch in &shard.epochs {
            let Some(drawn) = self.seen.get_mut(&epoch.key) else {
                continue;
            };
            found += 1;
            if drawn.decision == decision_of(epoch) {
                continue;
            }
            if drawn.contradicted_by(epoch) {
                return false;
            }
            // The epoch moved on without touching the stretch.
            drawn.decision = decision_of(epoch);
            drawn.losses = epoch
                .decision
                .as_ref()
                .map_or_else(Vec::new, |d| d.losses.clone());
        }
        // An epoch that is trimmed by now contradicts nothing. Any other
        // that is no longer held does.
        let first = shard.epochs.first().map(|epoch| start_of(epoch));
        let gone = |key: &EpochKey| {
            let start = Cursor::At {
                generation: key.generation,
                epoch: key.epoch,
                offset: Offset::ZERO,
            };
            first.is_some_and(|first| self.is_before(start, first))
        };
        found + self.seen.keys().filter(|key| gone(key)).count() == self.seen.len()
    }

    fn restart(&mut self) {
        self.restarts += 1;
        self.at = self.start;
        self.since_ms = self.start_since_ms;
        self.items.clear();
        self.bytes = 0;
        self.stalled = false;
        self.seen.clear();
    }

    // Notes that the batch covered `key` through `through`.
    fn reach(&mut self, key: EpochKey, through: u64) {
        if let Some(drawn) = self.seen.get_mut(&key) {
            drawn.through = drawn.through.max(through);
        }
    }

    // What the applied state allows a read that stands after `offset` of
    // the epoch at `index`.
    fn ahead(
        &self,
        shard: &ShardView,
        open_committed: Offset,
        index: usize,
        offset: Offset,
    ) -> Ahead {
        let epoch = &shard.epochs[index];
        let losses: &[LossRange] = epoch.decision.as_ref().map_or(&[], |d| &d.losses);
        let (limit, complete) = match epoch.phase {
            Phase::Recovered => (
                epoch.decision.as_ref().map_or(Offset::ZERO, |d| d.end),
                true,
            ),
            Phase::Open if shard.current == Some(epoch.key) => (open_committed, false),
            _ => {
                let released = unrecovered_limit(epoch);
                let local = self.local.get(&epoch.key).copied();
                (local.map_or(released, |cap| cap.min(released)), false)
            }
        };
        if offset >= limit {
            if !complete {
                return Ahead::Wait;
            }
            return Ahead::Consumed {
                tail_lost: losses.iter().any(|loss| loss.last().is_none()),
            };
        }
        let next = offset
            .next()
            .expect("below a limit, so not the last offset");
        if complete
            && let Some(loss) = losses.iter().find(|loss| loss.contains(next))
            && let Some(last) = loss.last()
        {
            return Ahead::Loss {
                last: last.min(limit),
            };
        }
        // Up to the next declared loss, or to the limit.
        let through = losses
            .iter()
            .filter(|_| complete)
            .map(LossRange::first)
            .filter(|first| *first > next)
            .filter_map(|first| Offset::new(first.get() - 1))
            .min()
            .map_or(limit, |before_loss| before_loss.min(limit));
        Ahead::Records { through }
    }

    /// Takes the page the store returned for the last [`Step::Read`].
    ///
    /// `shard` and `open_committed` are the state as it is now, which may
    /// be newer than the state the read was issued under. A loss declared
    /// meanwhile inside the stretch, or an end fixed below it, must not be
    /// read through: the page is cut to what is still released, and the
    /// next step reports the gap or waits in front of it.
    pub fn on_page(
        &mut self,
        shard: &ShardView,
        open_committed: Offset,
        op: &ReadOp,
        page: ReadPage,
    ) {
        // Every page the store was asked for counts, taken or not.
        self.pages += 1;
        let ReadItems::Records(mut records) = page.items else {
            self.failed = Some(ReadError::Unavailable);
            return;
        };
        let allowed = position(shard, op.key.generation, op.key.epoch)
            .filter(|index| first_unrecovered(shard).is_none_or(|barrier| *index <= barrier))
            .and_then(
                |index| match self.ahead(shard, open_committed, index, op.after) {
                    Ahead::Records { through } => Some(through.min(op.through)),
                    _ => None,
                },
            );
        let Some(allowed) = allowed else {
            // Nothing of the stretch may be taken any more. The cursor
            // stays in front of it and the next step looks again.
            self.stalled = false;
            return;
        };
        let mut scanned = page.scanned_through.min(allowed);
        let cut = page.scanned_through > allowed;
        // What the search was for. If the gaps before it leave no room, the
        // batch ends right in front of it.
        let found = records.first().map(|record| record.position().offset());
        if let Some(found) = found.filter(|found| *found <= allowed)
            && self.since_ms.take().is_some()
            && self.is_full()
        {
            scanned = Offset::new(found.get() - 1).unwrap_or(op.after);
            records.clear();
        }
        self.reach(op.key, scanned.get());
        // The scan made no progress: the store holds no more of this
        // stretch than was already seen.
        self.stalled = !cut && found.is_none() && scanned <= op.after;
        if self.stalled && self.since_ms.is_some() {
            self.failed = Some(ReadError::Unavailable);
        }
        for record in records {
            if record.position().offset() > allowed {
                break;
            }
            self.bytes += record.encoded_len() as u64;
            self.items.push(ReadItem::Record(record));
        }
        if scanned > op.after {
            self.at = Cursor::At {
                generation: op.key.generation,
                epoch: op.key.epoch,
                offset: scanned,
            };
        }
    }

    /// Takes that no node serves the stretch `op` of the last
    /// [`Step::Read`].
    pub fn on_nobody(&mut self, op: &ReadOp) {
        let EpochKey {
            shard,
            generation,
            epoch,
        } = op.key;
        let next = op.after.next();
        let from = next.and_then(|next| Position::new(generation, epoch, next));
        match from {
            Some(from) if self.has_nothing() => {
                self.failed = Some(ReadError::OutOfReach { shard, from });
            }
            _ => self.on_error(StoreError::Io),
        }
    }

    // A search that is cut short has nothing to hand over, whatever gaps it
    // met.
    fn has_nothing(&self) -> bool {
        self.items.is_empty() || self.since_ms.is_some()
    }

    /// Takes the failure the store returned for the last [`Step::Read`].
    pub fn on_error(&mut self, error: StoreError) {
        let nothing = self.has_nothing();
        match error {
            // The first record alone does not fit the byte limit. With
            // something already in the batch, the batch simply ends here.
            StoreError::TooLarge { required } if nothing => {
                self.failed = Some(ReadError::TooLarge { required });
            }
            StoreError::TooLarge { .. } => self.stalled = true,
            _ if nothing => self.failed = Some(ReadError::Unavailable),
            // What was read so far is still a correct prefix.
            _ => self.stalled = true,
        }
    }

    /// Ends the read with what it has. The watermark never passes anything
    /// undelivered.
    pub fn finish(self) -> Result<ReadBatch, ReadError> {
        match self.failed {
            Some(error) => Err(error),
            None => Ok(self.batch()),
        }
    }

    fn batch(&self) -> ReadBatch {
        ReadBatch {
            items: self.items.clone(),
            next_after: self.at,
        }
    }
}

// What lies right after a position of an epoch.
enum Ahead {
    // Nothing more is released there now.
    Wait,
    // The epoch is recovered and read through its end.
    Consumed { tail_lost: bool },
    // A declared loss starts at the next offset and ends at `last`.
    Loss { last: Offset },
    // Records may be read through this offset.
    Records { through: Offset },
}

// What identifies the decision of an epoch: the slot that fixed its end and
// the count of loss declarations since. `None` before any end is fixed.
fn decision_of(epoch: &EpochView) -> Option<(Slot, u32)> {
    epoch
        .decision
        .as_ref()
        .map(|decision| (decision.decided_at, decision.version))
}

// The epoch a cursor stands in, the offset it stands after, and the same
// place as a cursor of that epoch. `None` when the cursor points past
// everything the shard holds of its generation.
//
// The cursor of a trimmed epoch stands in front of the oldest that is
// left: had it missed anything it would have been told so.
fn locate(shard: &ShardView, cursor: Cursor) -> Option<(usize, Offset, Cursor)> {
    let generation = cursor.generation();
    let first = shard
        .epochs
        .iter()
        .position(|epoch| epoch.key.generation == generation)?;
    let oldest = &shard.epochs[first];
    let entry = at(oldest, oldest.floor);
    if cursor < entry {
        return Some((first, oldest.floor, entry));
    }
    match cursor {
        // In front of every epoch, which is dealt with above.
        Cursor::GenerationStart(_) => None,
        Cursor::At { epoch, offset, .. } => {
            Some((position(shard, generation, epoch)?, offset, cursor))
        }
        Cursor::EpochEnd { epoch, .. } => {
            let index = position(shard, generation, epoch)?;
            let next = next_in_generation(shard, index)?;
            Some((index + 1, Offset::ZERO, start_of(next)))
        }
    }
}

// The epoch after the one at `index`, unless a new generation begins there.
fn next_in_generation(shard: &ShardView, index: usize) -> Option<&EpochView> {
    let generation = shard.epochs[index].key.generation;
    let next = shard.epochs.get(index + 1)?;
    (next.key.generation == generation).then_some(next)
}

fn position(shard: &ShardView, generation: GenerationId, epoch: Epoch) -> Option<usize> {
    shard
        .epochs
        .iter()
        .position(|e| e.key.generation == generation && e.key.epoch == epoch)
}

fn at(epoch: &EpochView, offset: Offset) -> Cursor {
    Cursor::At {
        generation: epoch.key.generation,
        epoch: epoch.key.epoch,
        offset,
    }
}

fn start_of(epoch: &EpochView) -> Cursor {
    at(epoch, Offset::ZERO)
}

// The first epoch in history order that is superseded and not recovered.
fn first_unrecovered(shard: &ShardView) -> Option<usize> {
    shard
        .epochs
        .iter()
        .position(|epoch| !matches!(epoch.phase, Phase::Open | Phase::Recovered))
}

// How far a superseded epoch that is not recovered is released: through
// its proven commit, capped at the end once that is fixed, and never into
// a declared loss. The gap for a loss is reported only after recovery, so
// a reader waits in front of it rather than being served stale bytes.
pub(crate) fn unrecovered_limit(epoch: &EpochView) -> Offset {
    let Some(decision) = &epoch.decision else {
        return epoch.committed_prefix;
    };
    let before_loss = decision
        .losses
        .iter()
        // One that is trimmed is behind every reader.
        .filter(|loss| loss.last().is_none_or(|last| last > epoch.floor))
        .map(|loss| loss.first().get() - 1)
        .min()
        .and_then(Offset::new);
    let limit = decision.end.min(epoch.committed_prefix);
    let limit = before_loss.map_or(limit, |before| before.min(limit));
    limit.max(epoch.floor)
}

// The cursor after everything released: where a read of the tail starts.
fn release_tip(shard: &ShardView, active: GenerationId, open_committed: Offset) -> Cursor {
    // Nothing of the active generation is there, so what is released ends
    // with the gap in front of it.
    let mut tip = Cursor::GenerationStart(active);
    for epoch in &shard.epochs {
        match (epoch.phase, &epoch.decision) {
            (Phase::Recovered, _) if epoch.key.generation != active => {}
            (Phase::Recovered, Some(decision)) => {
                let tail_lost = decision.losses.iter().any(|loss| loss.last().is_none());
                tip = if tail_lost {
                    Cursor::EpochEnd {
                        generation: epoch.key.generation,
                        epoch: epoch.key.epoch,
                    }
                } else {
                    at(epoch, decision.end)
                };
            }
            (Phase::Open, _) if shard.current == Some(epoch.key) => {
                // This node can know of the floor and not yet of the commit
                // above it.
                return at(epoch, open_committed.max(epoch.floor));
            }
            _ => return at(epoch, unrecovered_limit(epoch)),
        }
    }
    tip
}

/// Rejects a cursor that can never be valid for this shard. A cursor of a
/// generation this node does not know is reported as such; the host first
/// brings the registry up to date and asks again.
pub fn check_cursor(
    view: &RegistryView,
    shard: &ShardView,
    cursor: &Cursor,
) -> Result<(), ReadError> {
    if !view.cluster.generations.contains(&cursor.generation()) {
        return Err(ReadError::HistoryUnavailable);
    }
    let (generation, epoch, offset) = match *cursor {
        Cursor::GenerationStart(_) => return Ok(()),
        Cursor::At {
            generation,
            epoch,
            offset,
        } => (generation, epoch, Some(offset)),
        Cursor::EpochEnd { generation, epoch } => (generation, epoch, None),
    };
    let active = view.active_generation() == Some(generation);
    if active && shard.high_water.is_none_or(|high| epoch > high) {
        return Err(ReadError::InvalidCursor);
    }
    let Some(index) = position(shard, generation, epoch) else {
        // Below what is retained: the read begins with a gap, if it missed
        // anything at all. In an earlier generation it can also be above
        // all that is known of that. The gap after it is then what it missed.
        return Ok(());
    };
    let found = &shard.epochs[index];
    let decision = found
        .decision
        .as_ref()
        .filter(|_| found.phase == Phase::Recovered);
    let tail_lost = decision.is_some_and(|d| d.losses.iter().any(|loss| loss.last().is_none()));
    match (offset, decision) {
        // The decision that this one goes back to can be among what the
        // cluster has forgotten, and another one can stand in its place,
        // also with a lower end.
        _ if !active => Ok(()),
        // The cursor after an unknown tail exists only once the epoch is
        // recovered with one.
        (None, _) if !tail_lost => Err(ReadError::InvalidCursor),
        // Past a known end with nothing lost after it.
        (Some(offset), Some(decision)) if offset > decision.end && !tail_lost => {
            Err(ReadError::InvalidCursor)
        }
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use autobus_core::id::{Member, Slot};
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::Decision;
    use autobus_core::store::{Append, LocalStore, Started, StoreOp, StoreReply};

    use super::*;
    use crate::model::{
        ModelStore, epoch_view, generation, incarnation, key, offset, queue, record, view,
    };

    fn member(epoch: u32) -> autobus_core::id::Member {
        autobus_core::id::Member {
            key: key(0, epoch),
            sequencer: incarnation(1, 5),
            replica: incarnation(1, 5),
        }
    }

    // A store holding `count` records in `epoch`, alternating two queues:
    // odd offsets belong to "orders", even ones to "other".
    fn fill(store: &mut ModelStore, epoch: u32, count: u64) {
        let records = (1..=count)
            .map(|at| {
                let name = if at % 2 == 1 { "orders" } else { "other" };
                record(key(0, epoch), at, name, None)
            })
            .collect();
        store
            .submit(
                StoreOp::Append(Append {
                    member: member(epoch),
                    required_slot: Slot(8),
                    records,
                    committed: Offset::ZERO,
                }),
                MonoTime::ZERO,
            )
            .expect("append accepted");
        store.settle();
        while store.poll().is_some() {}
    }

    fn booted() -> ModelStore {
        let mut store = ModelStore::new();
        store
            .submit(StoreOp::BeginBoot(incarnation(1, 5)), MonoTime::ZERO)
            .expect("boot accepted");
        store.settle();
        while store.poll().is_some() {}
        store
    }

    fn request(start: ReadStart, max_items: u32) -> ReadRequest {
        ReadRequest {
            queue: queue("orders"),
            start,
            max_items,
            max_bytes: 1 << 20,
            wait_ms: 0,
        }
    }

    fn cursor(text: &str) -> Cursor {
        format!("{}:{text}", generation()).parse().expect("cursor")
    }

    // Runs a read to its end against the store, as a host would.
    fn run(
        store: &mut ModelStore,
        view: &RegistryView,
        open_committed: u64,
        request: ReadRequest,
    ) -> Result<ReadBatch, ReadError> {
        let shard = view.shard(autobus_core::id::ShardId(0)).expect("shard");
        let mut reader = Reader::new(request, view, shard, offset(open_committed))?;
        let mut turns = 0..150;
        loop {
            assert!(turns.next().is_some(), "the read does not end");
            match reader.step(shard, offset(open_committed), MonoTime::ZERO) {
                Step::Read(op) => match store.submit(StoreOp::Read(op.clone()), MonoTime::ZERO) {
                    Ok(Started::Ready(StoreReply::Page(page))) => {
                        reader.on_page(shard, offset(open_committed), &op, page);
                    }
                    Ok(other) => panic!("unexpected {other:?}"),
                    Err(error) => reader.on_error(error),
                },
                Step::Idle => return reader.finish(),
                Step::Done(result) => return result,
            }
        }
    }

    // What a batch delivered: offsets of records and cursors of gaps.
    fn shape(batch: &ReadBatch) -> (Vec<String>, String) {
        let items = batch
            .items
            .iter()
            .map(|item| match item {
                ReadItem::Record(record) => {
                    let position = record.position();
                    format!("{}:{}", position.epoch(), position.offset())
                }
                ReadItem::Gap(gap) => {
                    let text = gap.next_after.to_string();
                    format!("gap>{}", &text[GenerationId::TEXT_LEN + 1..])
                }
            })
            .collect();
        let watermark = batch.next_after.to_string();
        (items, watermark[GenerationId::TEXT_LEN + 1..].to_owned())
    }

    fn open(applied: u64) -> Arc<RegistryView> {
        view(
            applied,
            vec![epoch_view(
                1,
                incarnation(1, 5),
                &[incarnation(1, 5)],
                8,
                Phase::Open,
            )],
        )
    }

    #[test]
    fn an_open_epoch_is_read_through_its_commit_and_no_further() {
        let mut store = booted();
        fill(&mut store, 1, 10);
        let view = open(9);
        // Ten records are stored, six are committed.
        let batch = run(&mut store, &view, 6, request(ReadStart::Oldest, 100)).expect("batch");
        assert_eq!(
            shape(&batch),
            (vec!["1:1".into(), "1:3".into(), "1:5".into()], "1:6".into())
        );

        // The watermark steps over the other queue's record at 6, and a
        // read from it returns nothing new until the commit moves.
        let batch = run(
            &mut store,
            &view,
            6,
            request(ReadStart::After(cursor("1:6")), 100),
        )
        .expect("batch");
        assert_eq!(shape(&batch), (vec![], "1:6".into()));
        let batch = run(
            &mut store,
            &view,
            10,
            request(ReadStart::After(cursor("1:6")), 100),
        )
        .expect("batch");
        assert_eq!(
            shape(&batch),
            (vec!["1:7".into(), "1:9".into()], "1:10".into())
        );
    }

    #[test]
    fn limits_end_a_batch_without_skipping_anything() {
        let mut store = booted();
        fill(&mut store, 1, 10);
        let view = open(9);
        let batch = run(&mut store, &view, 10, request(ReadStart::Oldest, 2)).expect("batch");
        // The watermark stops before offset 5, a match that was not
        // delivered. This store ends a limited page at its last item.
        assert_eq!(
            shape(&batch),
            (vec!["1:1".into(), "1:3".into()], "1:3".into())
        );

        let one = record(key(0, 1), 1, "orders", None).encoded_len() as u64;
        let mut small = request(ReadStart::Oldest, 100);
        small.max_bytes = 2 * one + 1;
        let batch = run(&mut store, &view, 10, small).expect("batch");
        assert_eq!(shape(&batch).0, ["1:1", "1:3"]);

        // A limit below the first record reports the size it needs.
        let mut tiny = request(ReadStart::Oldest, 100);
        tiny.max_bytes = one - 1;
        assert_eq!(
            run(&mut store, &view, 10, tiny),
            Err(ReadError::TooLarge { required: one })
        );
        let mut none = request(ReadStart::Oldest, 0);
        none.max_items = 0;
        assert_eq!(
            run(&mut store, &view, 10, none),
            Err(ReadError::InvalidRequest)
        );
    }

    // Epoch 1 in `phase` with `end` and `losses`, epoch 2 open.
    fn two_epochs(
        phase: Phase,
        committed: u64,
        decision: Option<(u64, Vec<LossRange>)>,
    ) -> Arc<RegistryView> {
        let seq = incarnation(1, 5);
        let mut old = epoch_view(1, seq, &[seq], 8, phase);
        old.committed_prefix = offset(committed);
        old.decision = decision.map(|(end, losses)| Decision {
            decided_at: Slot(12),
            version: 0,
            end: offset(end),
            losses,
            sources: Vec::new(),
            retained_bytes: Some(0),
        });
        view(13, vec![old, epoch_view(2, seq, &[seq], 9, Phase::Open)])
    }

    fn two_filled() -> ModelStore {
        let mut store = booted();
        fill(&mut store, 1, 6);
        fill(&mut store, 2, 4);
        store
    }

    #[test]
    fn nothing_is_released_past_an_epoch_that_is_not_recovered() {
        let mut store = two_filled();
        for (phase, decision) in [
            (Phase::Closing, None),
            (Phase::Fenced, None),
            (Phase::Decided, Some((6, Vec::new()))),
        ] {
            // Commit is proven through 3; epoch 2 has four committed
            // records that must stay hidden.
            let view = two_epochs(phase, 3, decision);
            let batch = run(&mut store, &view, 4, request(ReadStart::Oldest, 100)).expect("batch");
            assert_eq!(
                shape(&batch),
                (vec!["1:1".into(), "1:3".into()], "1:3".into()),
                "{phase:?}"
            );
            // Reading the tail starts at the same boundary.
            let batch = run(&mut store, &view, 4, request(ReadStart::Tail, 100)).expect("batch");
            assert_eq!(shape(&batch), (vec![], "1:3".into()), "{phase:?}");
        }
    }

    #[test]
    fn a_recovered_epoch_is_crossed_and_its_losses_are_reported_as_gaps() {
        let mut store = two_filled();
        // Clean end at 6: both epochs read in order.
        let view = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        let batch = run(&mut store, &view, 4, request(ReadStart::Oldest, 100)).expect("batch");
        assert_eq!(
            shape(&batch),
            (
                vec![
                    "1:1".into(),
                    "1:3".into(),
                    "1:5".into(),
                    "2:1".into(),
                    "2:3".into()
                ],
                "2:4".into()
            )
        );

        // Offsets 3 and 4 declared lost: a bounded gap, then the rest.
        let hole = LossRange::bounded(OffsetRange::new(offset(3), offset(4)).expect("range"));
        let view = two_epochs(Phase::Recovered, 6, Some((6, vec![hole])));
        let batch = run(&mut store, &view, 4, request(ReadStart::Oldest, 100)).expect("batch");
        assert_eq!(shape(&batch).0, ["1:1", "gap>1:4", "1:5", "2:1", "2:3"]);
        // A cursor inside the gap receives the remainder of it.
        let batch = run(
            &mut store,
            &view,
            4,
            request(ReadStart::After(cursor("1:3")), 2),
        )
        .expect("batch");
        assert_eq!(
            shape(&batch),
            (vec!["gap>1:4".into(), "1:5".into()], "1:6".into())
        );
    }

    #[test]
    fn an_unknown_tail_is_one_gap_that_resumes_after_the_epoch() {
        let mut store = two_filled();
        let tail = LossRange::unknown_tail(offset(3)).expect("tail");
        let view = two_epochs(Phase::Recovered, 2, Some((2, vec![tail])));
        let batch = run(&mut store, &view, 4, request(ReadStart::Oldest, 100)).expect("batch");
        // Records 3 to 6 are still on disk and must stay hidden.
        assert_eq!(shape(&batch).0, ["1:1", "gap>1:end", "2:1", "2:3"]);

        // A reader already beyond the surviving tail still gets the gap.
        let batch = run(
            &mut store,
            &view,
            4,
            request(ReadStart::After(cursor("1:5")), 1),
        )
        .expect("batch");
        assert_eq!(shape(&batch), (vec!["gap>1:end".into()], "1:end".into()));
        // The gap cursor resumes with the next epoch, and is not repeated.
        let batch = run(
            &mut store,
            &view,
            4,
            request(ReadStart::After(cursor("1:end")), 100),
        )
        .expect("batch");
        assert_eq!(
            shape(&batch),
            (vec!["2:1".into(), "2:3".into()], "2:4".into())
        );
    }

    #[test]
    fn a_lossy_last_epoch_without_a_successor_keeps_its_gap_cursor_valid() {
        let mut store = booted();
        fill(&mut store, 1, 2);
        let seq = incarnation(1, 5);
        let mut only = epoch_view(1, seq, &[seq], 8, Phase::Recovered);
        only.decision = Some(Decision {
            decided_at: Slot(12),
            version: 0,
            end: offset(2),
            losses: vec![LossRange::unknown_tail(offset(3)).expect("tail")],
            sources: Vec::new(),
            retained_bytes: Some(0),
        });
        let view = view(13, vec![only]);
        let batch = run(&mut store, &view, 0, request(ReadStart::Oldest, 100)).expect("batch");
        assert_eq!(
            shape(&batch),
            (vec!["1:1".into(), "gap>1:end".into()], "1:end".into())
        );
        let batch = run(
            &mut store,
            &view,
            0,
            request(ReadStart::After(cursor("1:end")), 100),
        )
        .expect("batch");
        assert_eq!(shape(&batch), (vec![], "1:end".into()));
        let batch = run(&mut store, &view, 0, request(ReadStart::Tail, 100)).expect("batch");
        assert_eq!(shape(&batch), (vec![], "1:end".into()));
    }

    #[test]
    fn cursors_that_can_never_be_valid_are_rejected() {
        let mut store = two_filled();
        let view = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        let invalid = |text: &str| {
            let request = request(ReadStart::After(cursor(text)), 10);
            Reader::new(
                request,
                &view,
                view.shard(autobus_core::id::ShardId(0)).expect("shard"),
                offset(4),
            )
            .map(|_| ())
        };
        // An epoch above the high-water mark.
        assert_eq!(invalid("3:1"), Err(ReadError::InvalidCursor));
        // An offset above a known end with nothing lost.
        assert_eq!(invalid("1:7"), Err(ReadError::InvalidCursor));
        // The end cursor of an epoch that lost no tail.
        assert_eq!(invalid("1:end"), Err(ReadError::InvalidCursor));
        assert_eq!(invalid("1:6"), Ok(()));
        assert_eq!(invalid("0:0"), Ok(()));
        // A generation this cluster never had.
        let foreign: Cursor = format!("{}:1:1", "ab".repeat(16)).parse().expect("cursor");
        let request_foreign = request(ReadStart::After(foreign), 10);
        assert_eq!(
            run(&mut store, &view, 4, request_foreign),
            Err(ReadError::HistoryUnavailable)
        );
    }

    #[test]
    fn a_time_bound_finds_the_start_and_then_follows_position_order() {
        let mut store = two_filled();
        let view = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        // Records of epoch 1 are stamped base + offset. Start at offset 3.
        let base = 1_800_000_000_000;
        let batch = run(
            &mut store,
            &view,
            4,
            request(ReadStart::Time(base + 3), 100),
        )
        .expect("batch");
        // Epoch 2 restarts its stamps below the bound and is still read.
        assert_eq!(shape(&batch).0, ["1:3", "1:5", "2:1", "2:3"]);
        // A bound past every record returns nothing and the tip.
        let batch = run(
            &mut store,
            &view,
            4,
            request(ReadStart::Time(base + 1_000), 100),
        )
        .expect("batch");
        assert_eq!(shape(&batch), (vec![], "2:4".into()));
    }

    #[test]
    fn an_empty_shard_reports_the_entry_of_the_active_generation() {
        let mut store = booted();
        let view = view(1, Vec::new());
        let batch = run(&mut store, &view, 0, request(ReadStart::Oldest, 10)).expect("batch");
        assert_eq!(shape(&batch), (vec![], "0:0".into()));
    }

    #[test]
    fn a_cursor_in_a_later_epoch_waits_behind_an_unrecovered_one() {
        let mut store = two_filled();
        for phase in [Phase::Closing, Phase::Fenced, Phase::Decided] {
            let decision = (phase == Phase::Decided).then(|| (6, Vec::new()));
            let view = two_epochs(phase, 3, decision);
            // The cursor of a publish into epoch 2, and the start of it.
            for text in ["2:1", "2:0"] {
                let batch = run(
                    &mut store,
                    &view,
                    4,
                    request(ReadStart::After(cursor(text)), 100),
                )
                .expect("batch");
                assert_eq!(shape(&batch), (vec![], text.to_owned()), "{phase:?} {text}");
            }
        }
        // Once epoch 1 is recovered the same cursor reads on.
        let view = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        let batch = run(
            &mut store,
            &view,
            4,
            request(ReadStart::After(cursor("2:1")), 100),
        )
        .expect("batch");
        assert_eq!(shape(&batch).0, ["2:3"]);
    }

    #[test]
    fn a_declared_loss_is_not_read_through_before_recovery() {
        let mut store = two_filled();
        // Commit is proven through 6, and offsets 3 and 4 are declared lost
        // while the epoch is still only decided. The bytes are still on
        // this disk.
        let hole = LossRange::bounded(OffsetRange::new(offset(3), offset(4)).expect("range"));
        let view = two_epochs(Phase::Decided, 6, Some((6, vec![hole])));
        let batch = run(&mut store, &view, 4, request(ReadStart::Oldest, 100)).expect("batch");
        assert_eq!(shape(&batch), (vec!["1:1".into()], "1:2".into()));
        // The tail starts in front of the loss, so the gap is not missed.
        let batch = run(&mut store, &view, 4, request(ReadStart::Tail, 100)).expect("batch");
        assert_eq!(shape(&batch), (vec![], "1:2".into()));
        // A cursor inside the loss waits too: no gap is reported yet.
        let batch = run(
            &mut store,
            &view,
            4,
            request(ReadStart::After(cursor("1:3")), 100),
        )
        .expect("batch");
        assert_eq!(shape(&batch), (vec![], "1:3".into()));
        // After recovery the gap is delivered and the read goes on.
        let view = two_epochs(Phase::Recovered, 6, Some((6, vec![hole])));
        let batch = run(
            &mut store,
            &view,
            4,
            request(ReadStart::After(cursor("1:2")), 100),
        )
        .expect("batch");
        assert_eq!(shape(&batch).0, ["gap>1:4", "1:5", "2:1", "2:3"]);
    }

    #[test]
    fn a_restarted_member_serves_an_unrecovered_epoch_only_through_its_saved_commit() {
        let mut store = two_filled();
        // The registry has proven commit through 6. This node restarted
        // uncleanly with commit 3 saved.
        let view = two_epochs(Phase::Closing, 6, None);
        let shard = view.shard(autobus_core::id::ShardId(0)).expect("shard");
        let caps = BTreeMap::from([(key(0, 1), offset(3))]);
        let mut reader = Reader::new(request(ReadStart::Oldest, 100), &view, shard, offset(4))
            .expect("valid")
            .limit_local(caps);
        let batch = loop {
            match reader.step(shard, offset(4), MonoTime::ZERO) {
                Step::Read(op) => match store.submit(StoreOp::Read(op.clone()), MonoTime::ZERO) {
                    Ok(Started::Ready(StoreReply::Page(page))) => {
                        reader.on_page(shard, offset(4), &op, page);
                    }
                    other => panic!("unexpected {other:?}"),
                },
                Step::Idle => break reader.finish().expect("batch"),
                Step::Done(result) => break result.expect("batch"),
            }
        };
        assert_eq!(
            shape(&batch),
            (vec!["1:1".into(), "1:3".into()], "1:3".into())
        );
    }

    // Issues the first store read under `before`, holds its page while the
    // registry moves to `after`, then lets the read run to its end there.
    fn read_across(
        before: &RegistryView,
        after: &RegistryView,
        queue_name: &str,
    ) -> (Vec<String>, String) {
        let mut store = two_filled();
        let shard_id = autobus_core::id::ShardId(0);
        let request = ReadRequest {
            queue: queue(queue_name),
            ..request(ReadStart::Oldest, 100)
        };
        let old = before.shard(shard_id).expect("shard");
        let mut reader = Reader::new(request, before, old, offset(4)).expect("valid");
        let Step::Read(held) = reader.step(old, offset(4), MonoTime::ZERO) else {
            panic!("expected a store read");
        };
        assert_eq!((held.after, held.through), (offset(0), offset(6)));
        let Ok(Started::Ready(StoreReply::Page(page))) =
            store.submit(StoreOp::Read(held.clone()), MonoTime::ZERO)
        else {
            panic!("expected a page");
        };
        let shard = after.shard(shard_id).expect("shard");
        reader.on_page(shard, offset(4), &held, page);
        let batch = loop {
            match reader.step(shard, offset(4), MonoTime::ZERO) {
                Step::Read(op) => match store.submit(StoreOp::Read(op.clone()), MonoTime::ZERO) {
                    Ok(Started::Ready(StoreReply::Page(page))) => {
                        reader.on_page(shard, offset(4), &op, page);
                    }
                    other => panic!("unexpected {other:?}"),
                },
                Step::Idle => break reader.finish().expect("batch"),
                Step::Done(result) => break result.expect("batch"),
            }
        };
        shape(&batch)
    }

    // `view` once everything through `trim` is trimmed, which is the end of
    // what the epochs before `epoch` had or the record at `floor` of it.
    fn trimmed(view: &RegistryView, epoch: usize, floor: u64, trim: &str) -> Arc<RegistryView> {
        let mut view = view.clone();
        let mut shard = (*view.shards[0]).clone();
        shard.epochs.drain(..epoch - 1);
        let mut first = (*shard.epochs[0]).clone();
        first.floor = offset(floor);
        shard.epochs[0] = Arc::new(first);
        shard.trim = Some(cursor(trim));
        view.shards[0] = Arc::new(shard);
        Arc::new(view)
    }

    // What a read of `view` from `start` delivers.
    fn delivered(view: &RegistryView, start: ReadStart, max_items: u32) -> (Vec<String>, String) {
        let batch = run(&mut two_filled(), view, 4, request(start, max_items));
        shape(&batch.expect("batch"))
    }

    fn after(text: &str) -> ReadStart {
        ReadStart::After(cursor(text))
    }

    #[test]
    fn a_reader_below_what_is_trimmed_is_told_of_it_once() {
        let whole = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        let view = trimmed(&whole, 1, 3, "1:3");
        let rest = ["1:5", "2:1", "2:3"].map(String::from).to_vec();
        for below in ["1:0", "1:1", "1:2"] {
            let (items, next) = delivered(&view, after(below), 100);
            assert_eq!(items[0], "gap>1:3", "{below}");
            assert_eq!((&items[1..], next.as_str()), (&rest[..], "2:4"), "{below}");
        }
        // Whoever read all of it has missed nothing, and whoever asks for
        // what there is did not ask for that.
        for start in [after("1:3"), ReadStart::Oldest] {
            assert_eq!(delivered(&view, start, 100), (rest.clone(), "2:4".into()));
        }
        // The gap is an item like any other and is not told again.
        let gap = delivered(&view, after("1:1"), 1);
        assert_eq!(gap, (vec!["gap>1:3".into()], "1:3".into()));
        let batch = run(&mut two_filled(), &view, 4, request(after("1:1"), 1));
        let gap = Gap {
            kind: GapKind::Trimmed,
            next_after: cursor("1:3"),
            reason: None,
        };
        assert_eq!(batch.expect("batch").items, [ReadItem::Gap(gap)]);
    }

    #[test]
    fn an_epoch_that_is_gone_is_a_gap_only_for_who_had_not_read_all_of_it() {
        let whole = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        let view = trimmed(&whole, 2, 0, "1:6");
        let rest = ["2:1", "2:3"].map(String::from).to_vec();
        for start in [after("1:6"), after("2:0"), ReadStart::Oldest] {
            assert_eq!(delivered(&view, start, 100), (rest.clone(), "2:4".into()));
        }
        assert_eq!(delivered(&view, after("1:5"), 100).0[0], "gap>1:6");
        assert_eq!(delivered(&view, after("1:5"), 100).0[1..], rest);

        // Of an unknown tail nobody has read all before being told so.
        let tail = LossRange::unknown_tail(offset(3)).expect("tail");
        let whole = two_epochs(Phase::Recovered, 2, Some((2, vec![tail])));
        let view = trimmed(&whole, 2, 0, "1:end");
        assert_eq!(delivered(&view, after("1:end"), 100).0, rest);
        for below in ["1:2", "1:6"] {
            assert_eq!(delivered(&view, after(below), 100).0[0], "gap>1:end");
        }
    }

    #[test]
    fn a_read_by_time_is_told_of_a_trim_only_if_it_can_have_missed_something() {
        // Records are stamped base + offset, in both epochs.
        let base = 1_800_000_000_000;
        let whole = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        let from = |view: &RegistryView, ms| delivered(view, ReadStart::Time(ms), 100);
        for (epoch, floor, trim, newest, rest) in [
            (1, 3, "1:3", 3, vec!["1:5", "2:1", "2:3"]),
            (2, 0, "1:6", 6, vec![]),
            (2, 4, "2:4", 6, vec![]),
        ] {
            let mut view = (*trimmed(&whole, epoch, floor, trim)).clone();
            let mut shard = (*view.shards[0]).clone();
            shard.trim_ms = base + newest;
            view.shards[0] = Arc::new(shard);
            // It asks for the time of the last that is gone, or before.
            for ms in [0, base + 1, base + newest] {
                let (items, next) = from(&view, ms);
                assert_eq!(items[0], format!("gap>{trim}"), "{ms}");
                assert_eq!(next, "2:4", "{ms}");
            }
            // One that starts later has missed nothing.
            let after = from(&view, base + newest + 1);
            let rest: Vec<String> = rest.into_iter().map(String::from).collect();
            assert_eq!(after, (rest, "2:4".into()), "{trim}");
        }
        // Where nothing is trimmed there is nothing to tell.
        assert_eq!(from(&whole, 0).0[0], "1:1");
    }

    #[test]
    fn a_floor_that_passes_a_search_for_a_time_is_told_if_it_took_what_was_searched() {
        let base = 1_800_000_000_000;
        let whole = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        for (start, told) in [(base + 5, true), (base + 6, true), (base + 7, false)] {
            let mut later = (*trimmed(&whole, 2, 0, "1:6")).clone();
            let mut shard = (*later.shards[0]).clone();
            shard.trim_ms = base + 6;
            later.shards[0] = Arc::new(shard);
            let (old, new) = (&whole.shards[0], &later.shards[0]);
            let request = request(ReadStart::Time(start), 100);
            let mut reader = Reader::new(request, &whole, old, offset(4)).expect("a read");
            // The page is on its way when the floor rises, and is refused.
            let Step::Read(_) = reader.step(old, offset(4), MonoTime::ZERO) else {
                panic!("nothing to read");
            };
            let _ = reader.step(new, offset(4), MonoTime::ZERO);
            let (items, _) = shape(&reader.finish().expect("batch"));
            assert_eq!(items.first().is_some_and(|item| item == "gap>1:6"), told);
        }
    }

    #[test]
    fn the_tail_is_never_below_the_floor() {
        // This node knows of the floor and not of the commit above it.
        let whole = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        let view = trimmed(&whole, 2, 3, "2:3");
        for known in [0, 2] {
            let request = request(ReadStart::Tail, 100);
            let batch = run(&mut two_filled(), &view, known, request).expect("batch");
            assert_eq!(shape(&batch), (vec![], "2:3".into()), "{known}");
        }
        // Nor in an epoch that is not recovered yet, where a loss that is
        // trimmed holds nobody up either.
        let hole = LossRange::bounded(OffsetRange::new(offset(2), offset(2)).expect("range"));
        let whole = two_epochs(Phase::Decided, 6, Some((6, vec![hole])));
        let view = trimmed(&whole, 1, 4, "1:4");
        assert_eq!(
            delivered(&view, ReadStart::Tail, 100),
            (vec![], "1:6".into())
        );
        assert_eq!(delivered(&view, ReadStart::Oldest, 100).0, ["1:5"]);
    }

    #[test]
    fn a_shard_of_which_everything_is_trimmed_has_a_place_to_go_on_from() {
        let whole = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        let view = trimmed(&whole, 2, 4, "2:4");
        let nothing = (Vec::new(), "2:4".to_owned());
        for start in [ReadStart::Oldest, ReadStart::Tail, after("2:4")] {
            assert_eq!(delivered(&view, start, 100), nothing);
        }
        for below in ["1:1", "1:6", "2:0", "2:3"] {
            let told = (vec!["gap>2:4".to_owned()], "2:4".to_owned());
            assert_eq!(delivered(&view, after(below), 100), told, "{below}");
        }
    }

    #[test]
    fn a_floor_inside_a_loss_leaves_the_rest_of_the_loss_to_be_told() {
        let hole = LossRange::bounded(OffsetRange::new(offset(3), offset(4)).expect("range"));
        let whole = two_epochs(Phase::Recovered, 6, Some((6, vec![hole])));
        let view = trimmed(&whole, 1, 3, "1:3");
        let (items, _) = delivered(&view, after("1:1"), 100);
        assert_eq!(items, ["gap>1:3", "gap>1:4", "1:5", "2:1", "2:3"]);
        let (items, _) = delivered(&view, ReadStart::Oldest, 100);
        assert_eq!(items, ["gap>1:4", "1:5", "2:1", "2:3"]);
    }

    #[test]
    fn a_floor_that_passes_a_read_leaves_it_what_it_has() {
        // The first page brings 1:1 and 1:3, each a full page. Then the
        // floor rises, in the epoch or beyond it.
        let whole = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        for (epoch, floor, trim, rest) in [
            (1, 2, "1:2", vec!["1:3", "1:5", "2:1", "2:3"]),
            (1, 4, "1:4", vec!["gap>1:4", "1:5", "2:1", "2:3"]),
            (2, 0, "1:6", vec!["gap>1:6", "2:1", "2:3"]),
            (2, 3, "2:3", vec!["gap>2:3"]),
        ] {
            let later = trimmed(&whole, epoch, floor, trim);
            let mut store = two_filled();
            let shard = |view: &RegistryView| Arc::clone(&view.shards[0]);
            let (old, new) = (shard(&whole), shard(&later));
            let mut reader = Reader::new(request(ReadStart::Oldest, 100), &whole, &old, offset(4))
                .expect("a read");
            let Step::Read(mut op) = reader.step(&old, offset(4), MonoTime::ZERO) else {
                panic!("nothing to read");
            };
            op.through = offset(2);
            let page = |store: &mut ModelStore, op: &ReadOp| match store
                .submit(StoreOp::Read(op.clone()), MonoTime::ZERO)
            {
                Ok(Started::Ready(StoreReply::Page(page))) => page,
                other => panic!("unexpected {other:?}"),
            };
            let first = page(&mut store, &op);
            reader.on_page(&old, offset(4), &op, first);
            let batch = loop {
                match reader.step(&new, offset(4), MonoTime::ZERO) {
                    Step::Read(op) => {
                        let next = page(&mut store, &op);
                        reader.on_page(&new, offset(4), &op, next);
                    }
                    Step::Idle => break reader.finish(),
                    Step::Done(result) => break result,
                }
            };
            let (items, next) = shape(&batch.expect("batch"));
            assert_eq!(items[0], "1:1", "{trim}");
            assert_eq!(items[1..], rest, "{trim}");
            assert_eq!(next, "2:4", "{trim}");
        }
    }

    #[test]
    fn a_page_in_flight_is_cut_to_what_is_still_released_when_it_arrives() {
        // The read is issued while epoch 1 is decided through 6 with
        // nothing lost. Before the page arrives, offsets 3 and 4 are
        // declared lost and the epoch is recovered.
        let before = two_epochs(Phase::Decided, 6, Some((6, Vec::new())));
        let hole = LossRange::bounded(OffsetRange::new(offset(3), offset(4)).expect("range"));
        let after = two_epochs(Phase::Recovered, 6, Some((6, vec![hole])));
        // The page holds 1, 3 and 5. The lost record is dropped, the gap
        // is reported in its place and the later epoch follows it.
        assert_eq!(
            read_across(&before, &after, "orders"),
            (
                vec![
                    "1:1".into(),
                    "gap>1:4".into(),
                    "1:5".into(),
                    "2:1".into(),
                    "2:3".into()
                ],
                "2:4".into()
            )
        );
        // A page with no matching record still may not carry the cursor
        // over the loss.
        assert_eq!(
            read_across(&before, &after, "nothing"),
            (vec!["gap>1:4".into()], "2:4".into())
        );
    }

    #[test]
    fn a_page_in_flight_is_dropped_when_the_end_is_fixed_below_it() {
        // Issued under a proven commit of 6. The end is then fixed at 2
        // and everything after it is lost: nothing past 2 is released,
        // and the gap waits for recovery.
        let before = two_epochs(Phase::Fenced, 6, None);
        let tail = LossRange::unknown_tail(offset(3)).expect("tail");
        let after = two_epochs(Phase::Decided, 2, Some((2, vec![tail])));
        assert_eq!(
            read_across(&before, &after, "orders"),
            (vec!["1:1".into()], "1:2".into())
        );
    }

    #[test]
    fn a_cursor_behind_the_barrier_does_not_move_while_it_waits() {
        let mut store = two_filled();
        let seq = incarnation(1, 5);
        let first = epoch_view(1, seq, &[seq], 8, Phase::Closing);
        let mut second = epoch_view(2, seq, &[seq], 9, Phase::Recovered);
        second.decision = Some(Decision {
            decided_at: Slot(12),
            version: 0,
            end: offset(2),
            losses: vec![LossRange::unknown_tail(offset(3)).expect("tail")],
            sources: Vec::new(),
            retained_bytes: Some(0),
        });
        let third = epoch_view(3, seq, &[seq], 10, Phase::Open);
        let view = view(13, vec![first, second, third]);
        // The cursor after the lost tail of epoch 2 is valid, and epoch 1
        // is not recovered: the read waits where it stands.
        let batch = run(
            &mut store,
            &view,
            0,
            request(ReadStart::After(cursor("2:end")), 100),
        )
        .expect("batch");
        assert_eq!(shape(&batch), (vec![], "2:end".into()));
    }

    // Reads epoch 1 while it is recovered with nothing lost, holds the
    // first page of epoch 2, then has offsets 3 and 4 of epoch 1 declared
    // lost and more committed in epoch 2 before that page arrives.
    fn read_across_a_later_loss(queue_name: &str) -> (Vec<String>, String) {
        let mut store = two_filled();
        let shard_id = autobus_core::id::ShardId(0);
        let before = two_epochs(Phase::Recovered, 6, Some((6, Vec::new())));
        let hole = LossRange::bounded(OffsetRange::new(offset(3), offset(4)).expect("range"));
        // A loss added to a recovered epoch is a new version of its
        // decision.
        let mut after = (*two_epochs(Phase::Recovered, 6, Some((6, vec![hole])))).clone();
        let mut shard = (*after.shards[0]).clone();
        let mut lossy = (*shard.epochs[0]).clone();
        lossy.decision.as_mut().expect("decided").version = 1;
        shard.epochs[0] = Arc::new(lossy);
        after.shards = vec![Arc::new(shard)];

        let request = ReadRequest {
            queue: queue(queue_name),
            ..request(ReadStart::Oldest, 100)
        };
        let old = before.shard(shard_id).expect("shard");
        let mut reader = Reader::new(request, &before, old, offset(1)).expect("valid");
        // The page of epoch 1 is taken while nothing is lost.
        let Step::Read(first) = reader.step(old, offset(1), MonoTime::ZERO) else {
            panic!("expected a read of epoch 1");
        };
        assert_eq!(first.key, key(0, 1));
        let Ok(Started::Ready(StoreReply::Page(page))) =
            store.submit(StoreOp::Read(first.clone()), MonoTime::ZERO)
        else {
            panic!("expected a page");
        };
        reader.on_page(old, offset(1), &first, page);
        // The page of epoch 2 is held while the registry moves.
        let Step::Read(held) = reader.step(old, offset(1), MonoTime::ZERO) else {
            panic!("expected a read of epoch 2");
        };
        assert_eq!(held.key, key(0, 2));
        let Ok(Started::Ready(StoreReply::Page(page))) =
            store.submit(StoreOp::Read(held.clone()), MonoTime::ZERO)
        else {
            panic!("expected a page");
        };
        let shard = after.shard(shard_id).expect("shard");
        reader.on_page(shard, offset(3), &held, page);
        let batch = loop {
            match reader.step(shard, offset(3), MonoTime::ZERO) {
                Step::Read(op) => match store.submit(StoreOp::Read(op.clone()), MonoTime::ZERO) {
                    Ok(Started::Ready(StoreReply::Page(page))) => {
                        reader.on_page(shard, offset(3), &op, page);
                    }
                    other => panic!("unexpected {other:?}"),
                },
                Step::Idle => break reader.finish().expect("batch"),
                Step::Done(result) => break result.expect("batch"),
            }
        };
        shape(&batch)
    }

    #[test]
    fn a_batch_is_never_a_mix_of_two_states_of_an_epoch_it_already_passed() {
        // One batch must not hold a record of epoch 1 that was declared
        // lost before the batch was handed over, next to a record of
        // epoch 2 committed after that. The read begins again and reports
        // the gap.
        assert_eq!(
            read_across_a_later_loss("orders"),
            (
                vec![
                    "1:1".into(),
                    "gap>1:4".into(),
                    "1:5".into(),
                    "2:1".into(),
                    "2:3".into()
                ],
                "2:3".into()
            )
        );
        // A read that delivered nothing from epoch 1 still owes the gap.
        assert_eq!(
            read_across_a_later_loss("nothing"),
            (vec!["gap>1:4".into()], "2:3".into())
        );
    }

    // The page a step asks for, read from the store.
    fn page_for(store: &mut ModelStore, step: Step) -> (ReadOp, ReadPage) {
        let Step::Read(op) = step else {
            panic!("expected a store read, got {step:?}");
        };
        let Ok(Started::Ready(StoreReply::Page(page))) =
            store.submit(StoreOp::Read(op.clone()), MonoTime::ZERO)
        else {
            panic!("expected a page");
        };
        (op, page)
    }

    #[test]
    fn a_clean_end_of_an_epoch_read_while_open_does_not_start_the_read_again() {
        let mut store = two_filled();
        let shard_id = autobus_core::id::ShardId(0);
        let seq = incarnation(1, 5);
        let recovered = |epoch: u32, created: u64, end: u64| {
            let mut view = epoch_view(epoch, seq, &[seq], created, Phase::Recovered);
            view.committed_prefix = offset(end);
            view.decision = Some(Decision {
                decided_at: Slot(12 + u64::from(epoch)),
                version: 0,
                end: offset(end),
                losses: Vec::new(),
                sources: Vec::new(),
                retained_bytes: Some(0),
            });
            view
        };
        let before = view(
            13,
            vec![
                recovered(1, 8, 6),
                epoch_view(2, seq, &[seq], 9, Phase::Open),
            ],
        );
        // Epoch 2 is sealed clean at what was read of it and more, and a
        // third epoch opens, while the page of epoch 2 is out.
        let after = view(
            15,
            vec![
                recovered(1, 8, 6),
                recovered(2, 9, 4),
                epoch_view(3, seq, &[seq], 14, Phase::Open),
            ],
        );
        let old = before.shard(shard_id).expect("shard");
        let mut reader =
            Reader::new(request(ReadStart::Oldest, 100), &before, old, offset(2)).expect("valid");
        let (first, page) = page_for(&mut store, reader.step(old, offset(2), MonoTime::ZERO));
        assert_eq!(first.key, key(0, 1));
        reader.on_page(old, offset(2), &first, page);
        let (held, page) = page_for(&mut store, reader.step(old, offset(2), MonoTime::ZERO));
        assert_eq!(held.key, key(0, 2));
        let shard = after.shard(shard_id).expect("shard");
        reader.on_page(shard, Offset::ZERO, &held, page);
        // The read goes on from where it stood: epoch 1 is not read again.
        let mut asked = Vec::new();
        let batch = loop {
            match reader.step(shard, Offset::ZERO, MonoTime::ZERO) {
                Step::Read(op) => {
                    asked.push(op.key);
                    let (op, page) = page_for(&mut store, Step::Read(op));
                    reader.on_page(shard, Offset::ZERO, &op, page);
                }
                Step::Idle => break reader.finish().expect("batch"),
                Step::Done(result) => break result.expect("batch"),
            }
        };
        assert!(!asked.contains(&key(0, 1)), "{asked:?}");
        assert_eq!(shape(&batch).0, ["1:1", "1:3", "1:5", "2:1", "2:3"]);
    }

    #[test]
    fn a_read_gives_up_after_beginning_again_too_often() {
        let mut store = two_filled();
        let shard_id = autobus_core::id::ShardId(0);
        // Each round a loss is declared inside the stretch just read.
        let lossy = |holes: u64| {
            let losses = (0..holes)
                .map(|n| {
                    let at = offset(1 + n);
                    LossRange::bounded(OffsetRange::new(at, at).expect("range"))
                })
                .collect();
            let mut state = (*two_epochs(Phase::Recovered, 6, Some((6, losses)))).clone();
            let mut shard = (*state.shards[0]).clone();
            let mut epoch = (*shard.epochs[0]).clone();
            epoch.decision.as_mut().expect("decided").version = holes as u32;
            shard.epochs[0] = Arc::new(epoch);
            state.shards = vec![Arc::new(shard)];
            state
        };
        let start = lossy(0);
        let shard = start.shard(shard_id).expect("shard");
        let mut reader =
            Reader::new(request(ReadStart::Oldest, 100), &start, shard, offset(4)).expect("valid");
        let mut outcome = None;
        for holes in 0..6 {
            let state = lossy(holes);
            let shard = state.shard(shard_id).expect("shard");
            // Skip the gaps reported at the head of the epoch, take one
            // page, and let the next round declare one more loss in it.
            match reader.step(shard, offset(4), MonoTime::ZERO) {
                Step::Read(op) => {
                    let (op, page) = page_for(&mut store, Step::Read(op));
                    reader.on_page(shard, offset(4), &op, page);
                }
                Step::Done(result) => {
                    outcome = Some((holes, result));
                    break;
                }
                Step::Idle => panic!("the read went idle"),
            }
        }
        // Three fresh starts are allowed. The fourth conflict ends it, and
        // the caller may ask again.
        assert_eq!(
            outcome,
            Some((MAX_RESTARTS as u64 + 1, Err(ReadError::Unavailable)))
        );
    }

    #[test]
    fn a_batch_ends_after_a_bounded_number_of_pages() {
        let mut store = booted();
        fill(&mut store, 1, 200);
        let state = open(9);
        let shard = state.shard(autobus_core::id::ShardId(0)).expect("shard");
        // Nothing of this queue is in the log, and the commit moves on by
        // one record after every page.
        let request = ReadRequest {
            queue: queue("nothing"),
            ..request(ReadStart::Oldest, 100)
        };
        let mut reader = Reader::new(request, &state, shard, offset(1)).expect("valid");
        let mut committed = 1;
        let batch = loop {
            match reader.step(shard, offset(committed), MonoTime::ZERO) {
                Step::Read(op) => {
                    let (op, page) = page_for(&mut store, Step::Read(op));
                    reader.on_page(shard, offset(committed), &op, page);
                    committed += 1;
                }
                Step::Done(result) => break result.expect("batch"),
                Step::Idle => panic!("the read went idle with more committed"),
            }
        };
        // The batch is empty, and its watermark keeps what was scanned.
        assert_eq!(shape(&batch), (vec![], format!("1:{MAX_PAGES}")));
    }

    #[test]
    fn a_page_that_is_dropped_still_counts() {
        let mut store = booted();
        fill(&mut store, 1, 200);
        let shard_id = autobus_core::id::ShardId(0);
        // Epoch 1 recovered through 200. Each time a page is out, the very
        // next offset is declared lost: the page is dropped, the gap is
        // reported and the read asks again.
        let lossy = |holes: u64| {
            let losses = (1..=holes)
                .map(|at| {
                    let at = offset(at);
                    LossRange::bounded(OffsetRange::new(at, at).expect("range"))
                })
                .collect();
            let mut state = (*two_epochs(Phase::Recovered, 200, Some((200, losses)))).clone();
            let mut shard = (*state.shards[0]).clone();
            let mut epoch = (*shard.epochs[0]).clone();
            epoch.decision.as_mut().expect("decided").version = holes as u32;
            shard.epochs[0] = Arc::new(epoch);
            state.shards = vec![Arc::new(shard)];
            state
        };
        let start = lossy(0);
        let shard = start.shard(shard_id).expect("shard");
        let request = ReadRequest {
            max_items: 150,
            ..request(ReadStart::Oldest, 150)
        };
        let mut reader = Reader::new(request, &start, shard, Offset::ZERO).expect("valid");
        let mut asked = 0;
        let mut holes = 0;
        let mut turns = 0..150;
        loop {
            assert!(turns.next().is_some(), "the read does not end");
            let state = lossy(holes);
            let shard = state.shard(shard_id).expect("shard");
            match reader.step(shard, Offset::ZERO, MonoTime::ZERO) {
                Step::Read(op) => {
                    asked += 1;
                    let (op, page) = page_for(&mut store, Step::Read(op));
                    holes += 1;
                    let state = lossy(holes);
                    let shard = state.shard(shard_id).expect("shard");
                    reader.on_page(shard, Offset::ZERO, &op, page);
                }
                Step::Done(result) => {
                    result.expect("batch");
                    break;
                }
                Step::Idle => panic!("the read went idle"),
            }
        }
        assert_eq!(asked, MAX_PAGES);
    }

    // More epochs than one batch may take pages.
    const EPOCHS: u32 = MAX_PAGES + 2;

    // Recovered epochs of one record each, and an empty one that is open.
    // Only the last record is stamped at `base` plus 500, the others before.
    fn one_record_each(count: u32, base: u64) -> (ModelStore, Vec<EpochView>) {
        let seq = incarnation(1, 5);
        let mut store = booted();
        let mut epochs = Vec::new();
        for epoch in 1..=count {
            let stamp = if epoch == count { base + 500 } else { base + 1 };
            let key = key(0, epoch);
            let record = autobus_core::record::Record::new(autobus_core::record::RecordFields {
                position: autobus_core::position::Position::new(
                    key.generation,
                    key.epoch,
                    offset(1),
                )
                .expect("position"),
                queue: queue("orders"),
                timestamp_ms: stamp,
                msg_id: None,
                headers: bytes::Bytes::new(),
                payload: bytes::Bytes::from(format!("payload-{epoch}")),
            });
            store
                .submit(
                    StoreOp::Append(Append {
                        member: member(epoch),
                        required_slot: Slot(8),
                        records: vec![record],
                        committed: Offset::ZERO,
                    }),
                    MonoTime::ZERO,
                )
                .expect("append accepted");
            store.settle();
            while store.poll().is_some() {}
            let mut ended = epoch_view(epoch, seq, &[seq], 8 + u64::from(epoch), Phase::Recovered);
            ended.committed_prefix = offset(1);
            ended.decision = Some(Decision {
                decided_at: Slot(100 + u64::from(epoch)),
                version: 0,
                end: offset(1),
                losses: Vec::new(),
                sources: Vec::new(),
                retained_bytes: Some(0),
            });
            epochs.push(ended);
        }
        epochs.push(epoch_view(count + 1, seq, &[seq], 500, Phase::Open));
        (store, epochs)
    }

    #[test]
    fn a_time_seek_goes_on_through_what_is_recovered_meanwhile() {
        // When it begins, the first epoch has ended and is not recovered, so
        // nothing behind it is released.
        let base = 1_800_000_000_000_u64;
        let (mut store, epochs) = one_record_each(EPOCHS, base);
        let after = view(600, epochs.clone());
        let mut epochs = epochs;
        epochs[0].phase = Phase::Closing;
        epochs[0].decision = None;
        let before = view(400, epochs);
        let shard_id = autobus_core::id::ShardId(0);
        let shard = before.shard(shard_id).expect("shard");
        let start = request(ReadStart::Time(base + 500), 100);
        let mut reader = Reader::new(start, &before, shard, Offset::ZERO).expect("valid");
        let first = reader.step(shard, Offset::ZERO, MonoTime::ZERO);
        let (op, page) = page_for(&mut store, first);
        let shard = after.shard(shard_id).expect("shard");
        reader.on_page(shard, Offset::ZERO, &op, page);
        let batch = loop {
            match reader.step(shard, Offset::ZERO, MonoTime::ZERO) {
                Step::Done(result) => break result.expect("batch"),
                Step::Idle => break reader.finish().expect("batch"),
                step => {
                    let (op, page) = page_for(&mut store, step);
                    reader.on_page(shard, Offset::ZERO, &op, page);
                }
            }
        };
        assert_eq!(shape(&batch).0, [format!("{EPOCHS}:1")]);
    }

    #[test]
    fn a_time_seek_is_not_cut_short_by_the_page_bound() {
        let base = 1_800_000_000_000_u64;
        let (mut store, epochs) = one_record_each(EPOCHS, base);
        let state = view(600, epochs);
        // The seek goes on past the page bound to its first record.
        let batch = run(
            &mut store,
            &state,
            0,
            request(ReadStart::Time(base + 500), 100),
        )
        .expect("batch");
        assert_eq!(shape(&batch).0, [format!("{EPOCHS}:1")]);
        // A time newer than every record ends at the released tip, not at
        // wherever the bound fell.
        let batch = run(
            &mut store,
            &state,
            0,
            request(ReadStart::Time(base + 1_000), 100),
        )
        .expect("batch");
        assert_eq!(shape(&batch), (vec![], format!("{}:0", EPOCHS + 1)));
    }

    #[test]
    fn a_time_seek_does_not_chase_a_tip_that_keeps_moving() {
        let mut store = booted();
        fill(&mut store, 1, 200);
        let state = open(9);
        let shard = state.shard(autobus_core::id::ShardId(0)).expect("shard");
        // A time newer than every record, on a queue with nothing in it,
        // while the commit moves on by one record after every page.
        let request = ReadRequest {
            queue: queue("nothing"),
            ..request(ReadStart::Time(1_900_000_000_000), 100)
        };
        let mut reader = Reader::new(request, &state, shard, offset(1)).expect("valid");
        let mut committed = 1;
        let mut pages = 0;
        let batch = loop {
            match reader.step(shard, offset(committed), MonoTime::ZERO) {
                Step::Read(op) => {
                    pages += 1;
                    let (op, page) = page_for(&mut store, Step::Read(op));
                    reader.on_page(shard, offset(committed), &op, page);
                    committed += 1;
                }
                Step::Done(result) => break result.expect("batch"),
                Step::Idle => panic!("the read went idle with more committed"),
            }
        };
        // What was released when the read began is one record. Past it the
        // page bound holds, and the watermark is where the search stands.
        assert_eq!(pages, MAX_PAGES);
        assert_eq!(shape(&batch), (vec![], format!("1:{MAX_PAGES}")));
        // A read that waits may ask to go on from there.
        reader.more_pages();
        assert!(matches!(
            reader.step(shard, offset(committed), MonoTime::ZERO),
            Step::Read(_)
        ));
    }

    // The generation that took over from `generation()`.
    fn next_generation() -> GenerationId {
        GenerationId([0x05; 16])
    }

    // The same place in the next generation.
    fn later(key: EpochKey) -> EpochKey {
        EpochKey {
            generation: next_generation(),
            ..key
        }
    }

    fn later_cursor(text: &str) -> Cursor {
        let cursor = format!("{}:{text}", next_generation());
        cursor.parse().expect("cursor")
    }

    // A store with six records in epoch 1 of the first generation and four
    // in epoch 1 of the next one.
    fn filled_across() -> ModelStore {
        let mut store = booted();
        fill(&mut store, 1, 6);
        let of_next = Member {
            key: later(key(0, 1)),
            ..member(1)
        };
        let records = (1..=4)
            .map(|at| {
                let name = if at % 2 == 1 { "orders" } else { "other" };
                record(of_next.key, at, name, None)
            })
            .collect();
        let append = StoreOp::Append(Append {
            member: of_next,
            required_slot: Slot(8),
            records,
            committed: Offset::ZERO,
        });
        store
            .submit(append, MonoTime::ZERO)
            .expect("append accepted");
        store.settle();
        while store.poll().is_some() {}
        store
    }

    // What the cluster knows once a generation has taken over: `old` is what
    // is left of the first one, and the next one has an open epoch if asked.
    fn taken_over(old: Vec<EpochView>, is_open: bool) -> RegistryView {
        let mut epochs = old;
        if is_open {
            let seq = incarnation(1, 5);
            let mut open = epoch_view(1, seq, &[seq], 9, Phase::Open);
            open.key = later(open.key);
            epochs.push(open);
        }
        let mut view = (*view(13, epochs)).clone();
        let mut cluster = (*view.cluster).clone();
        cluster.generations = vec![generation(), next_generation()];
        view.cluster = Arc::new(cluster);
        view
    }

    // Epoch 1 of the first generation in `phase`, with six records.
    fn old_epoch(phase: Phase, losses: Vec<LossRange>) -> EpochView {
        let seq = incarnation(1, 5);
        let mut old = epoch_view(1, seq, &[seq], 8, phase);
        old.committed_prefix = offset(3);
        old.decision = (phase == Phase::Recovered).then(|| Decision {
            decided_at: Slot(12),
            version: 0,
            end: offset(6),
            losses,
            sources: Vec::new(),
            retained_bytes: Some(0),
        });
        old
    }

    // Trims `view` through `trim`, whose newest record is from `trim_ms`.
    fn trimmed_through(
        mut view: RegistryView,
        trim: Cursor,
        trim_ms: u64,
        floor: u64,
    ) -> RegistryView {
        let mut shard = (*view.shards[0]).clone();
        shard.trim = Some(trim);
        shard.trim_ms = trim_ms;
        Arc::make_mut(&mut shard.epochs[0]).floor = offset(floor);
        let mut shards = view.shards.to_vec();
        shards[0] = Arc::new(shard);
        view.shards = shards;
        view
    }

    // What a read from `start` to the end gives. One item at a time gives
    // the same, except from a time on: only the first of those reads knows
    // of the time. Positions of the next generation carry a prime.
    fn walk(view: &RegistryView, start: ReadStart) -> (Vec<String>, String) {
        let name = |cursor: Cursor| {
            let mark = if cursor.generation() == generation() {
                ""
            } else {
                "'"
            };
            let text = cursor.to_string();
            format!("{}{mark}", &text[GenerationId::TEXT_LEN + 1..])
        };
        let names = |batch: &ReadBatch| -> Vec<String> {
            let items = batch.items.iter();
            items
                .map(|item| match item {
                    ReadItem::Record(record) => name(record.position().cursor()),
                    ReadItem::Gap(gap) => {
                        let reason = gap.reason.map_or("", |_| " recovery");
                        format!("{:?}{reason}>{}", gap.kind, name(gap.next_after))
                    }
                })
                .collect()
        };
        let mut store = filled_across();
        let whole = run(&mut store, view, 4, request(start, 100)).expect("batch");
        if matches!(start, ReadStart::Time(_)) {
            return (names(&whole), name(whole.next_after));
        }
        let (mut found, mut from) = (Vec::new(), start);
        let end = loop {
            let batch = run(&mut store, view, 4, request(from, 1)).expect("batch");
            if batch.items.is_empty() {
                break batch.next_after;
            }
            found.extend(names(&batch));
            from = ReadStart::After(batch.next_after);
        };
        assert_eq!(names(&whole), found, "in one read and in many");
        assert_eq!(whole.next_after, end);
        (found, name(end))
    }

    fn strings(items: &[&str]) -> Vec<String> {
        items.iter().map(ToString::to_string).collect()
    }

    const BOUNDARY: &str = "Loss recovery>0:0'";

    #[test]
    fn a_gap_lies_between_two_generations_whether_or_not_anything_is_lost() {
        let view = taken_over(vec![old_epoch(Phase::Recovered, Vec::new())], true);
        let rest = [BOUNDARY, "1:1'", "1:3'"];
        let all = [&["1:1", "1:3", "1:5"][..], &rest].concat();
        for (start, items) in [
            (ReadStart::Oldest, &all[..]),
            (ReadStart::Time(0), &all[..]),
            (
                ReadStart::After(Cursor::GenerationStart(generation())),
                &all[..],
            ),
            (ReadStart::After(cursor("1:5")), &rest[..]),
            (ReadStart::After(cursor("1:6")), &rest[..]),
            // Of an epoch that the cluster has forgotten.
            (ReadStart::After(cursor("267:5")), &rest[..]),
            (ReadStart::After(cursor("267:end")), &rest[..]),
            (ReadStart::After(later_cursor("0:0")), &rest[1..]),
            (ReadStart::After(later_cursor("1:2")), &rest[2..]),
            (ReadStart::Tail, &[]),
        ] {
            let expected = (strings(items), "1:4'".to_owned());
            assert_eq!(walk(&view, start), expected, "{start:?}");
        }
        // In the active generation nothing is forgotten.
        let shard = view.shard(autobus_core::id::ShardId(0)).expect("shard");
        for ahead in ["2:5", "2:end", "1:end"] {
            let start = ReadStart::After(later_cursor(ahead));
            assert_eq!(
                Reader::new(request(start, 1), &view, shard, offset(4)).err(),
                Some(ReadError::InvalidCursor),
                "{ahead}"
            );
        }
    }

    #[test]
    fn a_shard_without_a_new_epoch_ends_with_the_gap() {
        // One that never had an epoch may have had one that is forgotten.
        let unused = taken_over(Vec::new(), false);
        let unused_so_far = taken_over(Vec::new(), true);
        let used = taken_over(vec![old_epoch(Phase::Recovered, Vec::new())], false);
        for (view, items, end) in [
            (&unused, &[BOUNDARY][..], "0:0'"),
            (&unused_so_far, &[BOUNDARY, "1:1'", "1:3'"], "1:4'"),
            (&used, &["1:1", "1:3", "1:5", BOUNDARY], "0:0'"),
        ] {
            assert_eq!(
                walk(view, ReadStart::Oldest),
                (strings(items), end.to_owned())
            );
            assert_eq!(
                walk(view, ReadStart::Tail),
                (Vec::new(), end.to_owned()),
                "the tail is behind the gap"
            );
        }
    }

    #[test]
    fn nothing_of_a_generation_is_released_before_the_one_before_it_is_recovered() {
        for phase in [Phase::Closing, Phase::Fenced] {
            let view = taken_over(vec![old_epoch(phase, Vec::new())], true);
            for (start, items, end) in [
                (ReadStart::Oldest, &["1:1", "1:3"][..], "1:3"),
                (ReadStart::Tail, &[], "1:3"),
                (ReadStart::After(cursor("1:5")), &[], "1:5"),
                // Both can be of a time that the cluster has forgotten.
                (ReadStart::After(cursor("1:end")), &[], "1:end"),
                (ReadStart::After(cursor("267:5")), &[], "267:5"),
                (ReadStart::After(later_cursor("0:0")), &[], "0:0'"),
                (ReadStart::After(later_cursor("1:2")), &[], "1:2'"),
            ] {
                let expected = (strings(items), end.to_owned());
                assert_eq!(walk(&view, start), expected, "{phase:?} {start:?}");
            }
        }
    }

    #[test]
    fn a_lost_end_of_the_last_old_epoch_is_a_gap_of_its_own() {
        let lost = vec![LossRange::unknown_tail(offset(7)).expect("range")];
        let view = taken_over(vec![old_epoch(Phase::Recovered, lost)], true);
        let rest = strings(&["Loss>1:end", BOUNDARY, "1:1'", "1:3'"]);
        let end = "1:4'".to_owned();
        for (start, skipped) in [("1:5", 0), ("1:9", 0), ("1:end", 1)] {
            let found = walk(&view, ReadStart::After(cursor(start)));
            assert_eq!(found, (rest[skipped..].to_vec(), end.clone()), "{start}");
        }
    }

    #[test]
    fn what_is_trimmed_and_the_gap_between_generations_are_told_apart() {
        const LATE: u64 = 1_800_000_000_000;
        // All of the first generation is trimmed, and nothing of the next.
        let view = trimmed_through(taken_over(Vec::new(), true), cursor("1:6"), LATE + 6, 0);
        let rest = [BOUNDARY, "1:1'", "1:3'"];
        let all = [&["Trimmed>1:6"][..], &rest].concat();
        for (start, items) in [
            (ReadStart::Oldest, &rest[..]),
            (ReadStart::After(cursor("1:2")), &all[..]),
            (ReadStart::After(cursor("1:6")), &rest[..]),
            // The records of the next generation are stamped like those of
            // the first, so none is new enough.
            (ReadStart::Time(LATE + 6), &all[..2]),
            (ReadStart::Time(LATE + 7), &[BOUNDARY]),
        ] {
            let expected = (strings(items), "1:4'".to_owned());
            assert_eq!(walk(&view, start), expected, "{start:?}");
        }

        // Part of the next generation is trimmed as well.
        let view = trimmed_through(
            taken_over(Vec::new(), true),
            later_cursor("1:2"),
            LATE + 2,
            2,
        );
        let all = [BOUNDARY, "Trimmed>1:2'", "1:3'"];
        for (start, items) in [
            (ReadStart::Oldest, &all[2..]),
            (ReadStart::After(cursor("1:2")), &all[..]),
            (ReadStart::After(later_cursor("0:0")), &all[1..]),
            (ReadStart::Time(LATE + 2), &all[..]),
            (ReadStart::Time(LATE + 3), &all[2..]),
        ] {
            let expected = (strings(items), "1:4'".to_owned());
            assert_eq!(walk(&view, start), expected, "{start:?}");
        }
    }

    #[test]
    fn every_generation_in_between_has_its_gap() {
        let mut view = taken_over(vec![old_epoch(Phase::Recovered, Vec::new())], true);
        let mut cluster = (*view.cluster).clone();
        cluster.generations.insert(1, GenerationId([0x77; 16]));
        view.cluster = Arc::new(cluster);
        let shard = view.shard(autobus_core::id::ShardId(0)).expect("shard");
        let start = ReadStart::After(cursor("1:6"));
        let mut reader = Reader::new(request(start, 2), &view, shard, offset(4)).expect("read");
        let Step::Done(Ok(batch)) = reader.step(shard, offset(4), MonoTime::ZERO) else {
            panic!("two gaps fill the batch");
        };
        let entries: Vec<_> = batch
            .items
            .iter()
            .map(|item| match item {
                ReadItem::Gap(gap) => gap.next_after,
                ReadItem::Record(record) => panic!("{record:?}"),
            })
            .collect();
        assert_eq!(
            entries,
            [GenerationId([0x77; 16]), next_generation()].map(Cursor::GenerationStart)
        );
    }

    #[test]
    fn a_read_goes_on_when_the_generation_that_it_came_through_is_trimmed() {
        let before = taken_over(vec![old_epoch(Phase::Recovered, Vec::new())], true);
        let after = trimmed_through(
            taken_over(Vec::new(), true),
            later_cursor("1:2"),
            1_800_000_000_002,
            2,
        );
        let id = autobus_core::id::ShardId(0);
        let (before_shard, after_shard) = (
            before.shard(id).expect("shard"),
            after.shard(id).expect("shard"),
        );
        let mut store = filled_across();
        let start = request(ReadStart::Oldest, 100);
        let mut reader = Reader::new(start, &before, before_shard, offset(4)).expect("read");
        let Step::Read(op) = reader.step(before_shard, offset(4), MonoTime::ZERO) else {
            panic!("reads the old epoch");
        };
        let Ok(Started::Ready(StoreReply::Page(page))) =
            store.submit(StoreOp::Read(op.clone()), MonoTime::ZERO)
        else {
            panic!("the model answers at once");
        };
        reader.on_page(before_shard, offset(4), &op, page);
        let Step::Read(op) = reader.step(after_shard, offset(4), MonoTime::ZERO) else {
            panic!("goes on in the next generation");
        };
        assert_eq!((op.key, op.after), (later(key(0, 1)), offset(2)));
        let batch = reader.finish().expect("batch");
        // The three records, the gap between the generations and what of the
        // next one is trimmed.
        assert_eq!(batch.items.len(), 5);
        assert_eq!(batch.next_after, later_cursor("1:2"));
    }

    fn one(view: &RegistryView, start: ReadStart, max: u32) -> Result<ReadBatch, ReadError> {
        run(&mut filled_across(), view, 4, request(start, max))
    }

    const LATE: u64 = 1_800_000_000_000;

    // `--since X --limit 1` as the command line does it: one item, and on
    // from there without the time.
    #[test]
    fn a_search_by_time_goes_on_behind_a_generation() {
        let view = taken_over(vec![old_epoch(Phase::Recovered, Vec::new())], true);
        // The model stamps base + offset in both generations. From offset 3
        // on, only 1:3' and later of the next one are wanted, but 1:3 and 1:5
        // of the first match as well, so ask for what only comes last.
        let first = one(&view, ReadStart::Time(LATE + 7), 1).expect("batch");
        let second = one(&view, ReadStart::After(first.next_after), 1).expect("batch");
        if let Some(ReadItem::Record(record)) = second.items.first() {
            assert!(
                record.timestamp_ms() >= LATE + 7,
                "asked from {} on, got one of {}",
                LATE + 7,
                record.timestamp_ms()
            );
        }
    }

    // The same with a loss inside one generation.
    #[test]
    fn a_search_by_time_goes_on_behind_a_loss() {
        let hole = LossRange::bounded(OffsetRange::new(offset(1), offset(2)).expect("range"));
        let view = two_epochs(Phase::Recovered, 6, Some((6, vec![hole])));
        let read = |start| run(&mut two_filled(), &view, 4, request(start, 1)).expect("batch");
        let first = read(ReadStart::Time(LATE + 5));
        let second = read(ReadStart::After(first.next_after));
        if let Some(ReadItem::Record(record)) = second.items.first() {
            assert!(
                record.timestamp_ms() >= LATE + 5,
                "asked from {} on, got one of {}",
                LATE + 5,
                record.timestamp_ms()
            );
        }
    }

    // What is in the batch by then is a correct prefix, and the next read says
    // what is missing behind it.
    #[test]
    fn a_stretch_that_no_node_serves_is_named_unless_something_came_before_it() {
        let view = taken_over(vec![old_epoch(Phase::Recovered, Vec::new())], true);
        let shard = view.shard(autobus_core::id::ShardId(0)).expect("shard");
        for served in [0, 1] {
            let mut store = filled_across();
            let request = request(ReadStart::Oldest, 100);
            let mut reader = Reader::new(request, &view, shard, offset(4)).expect("read");
            let mut asked = 0;
            let mut missed = None;
            let result = loop {
                match reader.step(shard, offset(4), MonoTime::ZERO) {
                    Step::Read(op) if asked == served => {
                        missed = Position::new(
                            op.key.generation,
                            op.key.epoch,
                            op.after.next().expect("a record"),
                        );
                        reader.on_nobody(&op);
                    }
                    Step::Read(op) => {
                        asked += 1;
                        let (op, page) = page_for(&mut store, Step::Read(op));
                        reader.on_page(shard, offset(4), &op, page);
                    }
                    Step::Idle => break reader.finish(),
                    Step::Done(result) => break result,
                }
            };
            let from = missed.expect("a stretch that is missed");
            let shard = autobus_core::id::ShardId(0);
            match served {
                0 => assert_eq!(result, Err(ReadError::OutOfReach { shard, from })),
                _ => assert!(!result.expect("a prefix").items.is_empty()),
            }
        }
    }

    // The store has an error behind the gap while the time is searched, or
    // less than the state says. Who got the gap alone would go on without the
    // time.
    #[test]
    fn a_search_by_time_that_is_cut_short_has_nothing_to_tell() {
        let view = taken_over(vec![old_epoch(Phase::Recovered, Vec::new())], true);
        let shard = view.shard(autobus_core::id::ShardId(0)).expect("shard");
        let too_large = StoreError::TooLarge { required: 9 };
        for (error, expected) in [
            (Some(StoreError::Io), ReadError::Unavailable),
            (Some(too_large), ReadError::TooLarge { required: 9 }),
            (None, ReadError::Unavailable),
        ] {
            let mut store = filled_across();
            let request = request(ReadStart::Time(LATE + 7), 100);
            let mut reader = Reader::new(request, &view, shard, offset(4)).expect("read");
            let result = loop {
                match reader.step(shard, offset(4), MonoTime::ZERO) {
                    Step::Read(op) if op.key.generation == next_generation() => {
                        assert!(reader.has_items(), "the gap is met");
                        let nothing = ReadPage {
                            items: ReadItems::Records(Vec::new()),
                            scanned_through: op.after,
                        };
                        match error {
                            Some(error) => reader.on_error(error),
                            None => reader.on_page(shard, offset(4), &op, nothing),
                        }
                    }
                    Step::Read(op) => {
                        let (op, page) = page_for(&mut store, Step::Read(op));
                        reader.on_page(shard, offset(4), &op, page);
                    }
                    Step::Idle => break reader.finish(),
                    Step::Done(result) => break result,
                }
            };
            assert_eq!(result, Err(expected));
        }
    }

    // `1:end` was given out while the first decision held. It is forgotten,
    // and the epoch ends without a loss this time.
    #[test]
    fn the_end_of_an_old_epoch_is_a_cursor_also_if_it_is_decided_again() {
        let view = taken_over(vec![old_epoch(Phase::Recovered, Vec::new())], true);
        one(&view, ReadStart::After(cursor("1:end")), 100).expect("it goes on");
    }

    struct Dice(u64);
    impl Dice {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            (self.0 >> 11) % n
        }
    }

    // Generation, epoch, offset. `u64::MAX` is after an unknown tail.
    type Spot = (usize, u32, u64);

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Told {
        Record(Spot),
        Loss(Spot),
        Trimmed(Spot),
        Boundary(usize),
    }

    fn gen_of(n: usize) -> GenerationId {
        GenerationId([0x20 + n as u8; 16])
    }

    fn spot(cursor: Cursor) -> Spot {
        let g = (0..9)
            .find(|n| gen_of(*n) == cursor.generation())
            .expect("known");
        match cursor {
            Cursor::GenerationStart(_) => (g, 0, 0),
            Cursor::At { epoch, offset, .. } => (g, epoch.get(), offset.get()),
            Cursor::EpochEnd { epoch, .. } => (g, epoch.get(), u64::MAX),
        }
    }

    fn cursor_of((g, e, o): Spot) -> Cursor {
        let generation = gen_of(g);
        if e == 0 {
            return Cursor::GenerationStart(generation);
        }
        let epoch = Epoch::new(e).expect("epoch");
        match o {
            u64::MAX => Cursor::EpochEnd { generation, epoch },
            _ => Cursor::At {
                generation,
                epoch,
                offset: offset(o),
            },
        }
    }

    const MOST: u64 = 4;

    fn everything(gens: usize) -> ModelStore {
        let mut store = booted();
        for g in 0..gens {
            for e in 1..=3 {
                let mut m = member(e);
                m.key.generation = gen_of(g);
                let records = (1..=MOST)
                    .map(|at| {
                        record(
                            m.key,
                            at,
                            if at % 2 == 1 { "orders" } else { "other" },
                            None,
                        )
                    })
                    .collect();
                let append = StoreOp::Append(Append {
                    member: m,
                    required_slot: Slot(8),
                    records,
                    committed: Offset::ZERO,
                });
                store.submit(append, MonoTime::ZERO).expect("accepted");
                store.settle();
                while store.poll().is_some() {}
            }
        }
        store
    }

    // A state of a shard, and how far its open epoch is committed.
    fn some_state(dice: &mut Dice, gens: usize) -> (Vec<EpochView>, u64) {
        let seq = incarnation(1, 5);
        let mut epochs = Vec::new();
        for g in 0..gens {
            let count = dice.below(4) as u32;
            for e in 1..=count {
                let is_open = g + 1 == gens && e == count;
                let phase = match dice.below(8) {
                    _ if is_open => Phase::Open,
                    0 => Phase::Closing,
                    1 => Phase::Decided,
                    _ => Phase::Recovered,
                };
                let mut epoch = epoch_view(e, seq, &[seq], 8, phase);
                epoch.key.generation = gen_of(g);
                let end = dice.below(MOST + 1);
                epoch.committed_prefix = offset(dice.below(end + 1));
                if matches!(phase, Phase::Decided | Phase::Recovered) {
                    let mut losses = Vec::new();
                    if end >= 2 && dice.below(3) == 0 {
                        let first = 1 + dice.below(end);
                        let last = first + dice.below(end - first + 1);
                        let range = OffsetRange::new(offset(first), offset(last));
                        losses.push(LossRange::bounded(range.expect("range")));
                    }
                    if dice.below(3) == 0 {
                        losses.push(LossRange::unknown_tail(offset(end + 1)).expect("tail"));
                    }
                    epoch.decision = Some(Decision {
                        decided_at: Slot(12),
                        version: 0,
                        end: offset(end),
                        losses,
                        sources: Vec::new(),
                        retained_bytes: Some(0),
                    });
                }
                epochs.push(epoch);
            }
        }
        (epochs, dice.below(MOST + 1))
    }

    fn released(epoch: &EpochView, committed: u64) -> u64 {
        match (epoch.phase, &epoch.decision) {
            (Phase::Open, _) => committed,
            (Phase::Recovered, Some(d)) => d.end.get(),
            _ => unrecovered_limit(epoch).get(),
        }
    }

    // What a reader of "orders" is owed from the very beginning, and the
    // place behind all of it.
    fn owed(epochs: &[EpochView], committed: u64, gens: usize) -> (Vec<Told>, Spot) {
        let mut told = Vec::new();
        let mut tip = (0, 0, 0);
        for g in 0..gens {
            for epoch in epochs.iter().filter(|e| e.key.generation == gen_of(g)) {
                let e = epoch.key.epoch.get();
                let limit = released(epoch, committed);
                let is_whole = epoch.phase == Phase::Recovered;
                let none = Vec::new();
                let losses = epoch.decision.as_ref().filter(|_| is_whole);
                let losses = losses.map_or(&none, |d| &d.losses);
                tip = (g, e, limit);
                for at in 1..=limit {
                    let hole = losses.iter().find(|l| l.contains(offset(at)));
                    match hole.and_then(|l| l.last()) {
                        Some(last) if last.get() == at => told.push(Told::Loss((g, e, at))),
                        Some(_) => {}
                        None if at % 2 == 1 => told.push(Told::Record((g, e, at))),
                        None => {}
                    }
                }
                if losses.iter().any(|l| l.last().is_none()) {
                    tip = (g, e, u64::MAX);
                    told.push(Told::Loss(tip));
                }
                if epoch.phase != Phase::Recovered {
                    return (told, tip);
                }
            }
            if g + 1 < gens {
                tip = (g + 1, 0, 0);
                told.push(Told::Boundary(g + 1));
            }
        }
        (told, tip)
    }

    fn place_of(told: &Told) -> Spot {
        match *told {
            Told::Record(at) | Told::Loss(at) | Told::Trimmed(at) => at,
            Told::Boundary(g) => (g, 0, 0),
        }
    }

    // Trims at a random place that is released.
    fn trimmed_somewhere(
        dice: &mut Dice,
        epochs: &[EpochView],
        committed: u64,
        gens: usize,
    ) -> (RegistryView, Option<Spot>) {
        let mut left = epochs.to_vec();
        let mut trim = None;
        let barrier = left.iter().position(|e| e.phase != Phase::Recovered);
        let reach = barrier.map_or(left.len(), |b| b + 1) as u64;
        if reach > 0 && dice.below(3) > 0 {
            let at = dice.below(reach) as usize;
            for gone in left.drain(..at) {
                let d = gone.decision.as_ref().expect("recovered");
                let spot = (spot(start_of(&gone)).0, gone.key.epoch.get());
                if d.losses.iter().any(|l| l.last().is_none()) {
                    trim = Some((spot.0, spot.1, u64::MAX));
                } else if d.end > Offset::ZERO {
                    trim = Some((spot.0, spot.1, d.end.get()));
                }
            }
            let floor = dice.below(released(&left[0], committed) + 1);
            left[0].floor = offset(floor);
            if floor > 0 {
                trim = Some((spot(start_of(&left[0])).0, left[0].key.epoch.get(), floor));
            }
        }
        (view_of(left, trim, gens), trim)
    }

    fn view_of(epochs: Vec<EpochView>, trim: Option<Spot>, gens: usize) -> RegistryView {
        let mut view = (*view(13, epochs)).clone();
        let mut cluster = (*view.cluster).clone();
        cluster.generations = (0..gens).map(gen_of).collect();
        view.cluster = Arc::new(cluster);
        let mut shard = (*view.shards[0]).clone();
        shard.trim = trim.map(cursor_of);
        let last = shard.epochs.last();
        shard.high_water = last
            .filter(|e| e.key.generation == gen_of(gens - 1))
            .map(|e| e.key.epoch);
        view.shards = vec![Arc::new(shard)];
        view
    }

    fn told_of(batch: &ReadBatch) -> Vec<Told> {
        let items = batch.items.iter();
        items
            .map(|item| match item {
                ReadItem::Record(r) => Told::Record(spot(r.position().cursor())),
                ReadItem::Gap(gap) => match (gap.kind, gap.reason) {
                    (GapKind::Trimmed, None) => Told::Trimmed(spot(gap.next_after)),
                    (GapKind::Loss, None) => Told::Loss(spot(gap.next_after)),
                    (GapKind::Loss, Some(_)) => Told::Boundary(spot(gap.next_after).0),
                    other => panic!("{other:?}"),
                },
            })
            .collect()
    }

    fn read_from(
        store: &mut ModelStore,
        view: &RegistryView,
        committed: u64,
        from: ReadStart,
        max: u32,
    ) -> Result<(Vec<Told>, Cursor), ReadError> {
        let batch = run(store, view, committed, request(from, max))?;
        Ok((told_of(&batch), batch.next_after))
    }

    // From every cursor that a cluster can have given out, also in a time of
    // an old generation that is forgotten: a read brings all that is owed
    // after it and ends at the tip, or it waits in front of what is not
    // recovered.
    #[test]
    fn every_cursor_ever_given_out_reads_all_that_is_owed() {
        const GENS: usize = 3;
        let mut store = everything(GENS);
        let (mut cursors, mut waits, mut untold) = (0, 0, 0);
        for seed in 1..=2_500_u64 {
            let mut dice = Dice(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let (epochs, committed) = some_state(&mut dice, GENS);
            let (all, tip) = owed(&epochs, committed, GENS);
            let (view, trim) = trimmed_somewhere(&mut dice, &epochs, committed, GENS);
            let mut starts = Vec::new();
            for g in 0..GENS {
                starts.push((g, 0, 0));
                for e in 1..=5_u32 {
                    let known = epochs
                        .iter()
                        .find(|x| x.key.generation == gen_of(g) && x.key.epoch.get() == e);
                    let is_old = g + 1 < GENS;
                    let decision = known
                        .filter(|x| x.phase == Phase::Recovered)
                        .and_then(|x| x.decision.as_ref());
                    let tail =
                        decision.is_some_and(|d| d.losses.iter().any(|l| l.last().is_none()));
                    let most = match (known, decision) {
                        (Some(_), Some(d)) if !tail && !is_old => d.end.get(),
                        (Some(x), _) if !is_old => released(x, committed),
                        (None, _) if !is_old => continue,
                        _ => MOST + 2,
                    };
                    starts.extend((0..=most).map(|o| (g, e, o)));
                    if tail || is_old {
                        starts.push((g, e, u64::MAX));
                    }
                }
            }
            for start in starts {
                cursors += 1;
                let max = 1 + dice.below(4) as u32;
                let (mut found, mut from) = (Vec::new(), cursor_of(start));
                let mut rounds = 0;
                loop {
                    let read = ReadStart::After(from);
                    let read = read_from(&mut store, &view, committed, read, max);
                    let (items, next) = match read {
                        Ok(read) => read,
                        Err(error) => {
                            panic!("seed {seed}: {start:?} at {from}: {error:?}\n{epochs:#?}");
                        }
                    };
                    assert!(
                        spot(next) >= spot(from),
                        "seed {seed}: back from {from} to {next}"
                    );
                    let is_end = items.is_empty();
                    found.extend(items);
                    if is_end && next == from {
                        break;
                    }
                    from = next;
                    rounds += 1;
                    assert!(rounds < 200, "seed {seed}: no end from {start:?}");
                }
                // What is owed: a trim in the generation of the reader, or in
                // one that it comes to, takes the place of what it covers. Of
                // a generation before that nobody can tell yet.
                let mut expected = Vec::new();
                match trim {
                    Some(trim) if start < trim => {
                        for g in start.0 + 1..=trim.0 {
                            expected.push(Told::Boundary(g));
                        }
                        expected.push(Told::Trimmed(trim));
                        untold += usize::from(start.0 < trim.0);
                        expected.extend(all.iter().filter(|t| place_of(t) > trim));
                    }
                    _ => expected.extend(all.iter().filter(|t| place_of(t) > start)),
                }
                assert_eq!(
                    found, expected,
                    "seed {seed} from {start:?}, trim {trim:?}, tip {tip:?}, max {max}\n{epochs:#?}"
                );
                if start > tip {
                    waits += 1;
                    assert_eq!(spot(from), start, "seed {seed}: moved while it waits");
                } else {
                    assert!(
                        spot(from) >= tip.min(trim.unwrap_or(tip)),
                        "seed {seed}: stops at {from}"
                    );
                }
            }
        }
        println!("{cursors} cursors, {waits} wait, {untold} over a trimmed old one");
    }

    // From every time: the first record that is not older and all that follow
    // it, however small the batches. Of the gaps in front of it the last ones
    // are told, as many as there is room for.
    #[test]
    fn a_read_by_time_brings_all_from_the_first_that_is_not_older() {
        const GENS: usize = 3;
        let mut store = everything(GENS);
        let (mut full, mut empty) = (0, 0);
        for seed in 1..=2_500_u64 {
            let mut dice = Dice(seed.wrapping_mul(0xA076_1D64_78BD_642F) | 1);
            let (epochs, committed) = some_state(&mut dice, GENS);
            let (all, _) = owed(&epochs, committed, GENS);
            let (mut view, trim) = trimmed_somewhere(&mut dice, &epochs, committed, GENS);
            if trim.is_some() {
                let mut shard = (*view.shards[0]).clone();
                shard.trim_ms = LATE + MOST;
                view.shards = vec![Arc::new(shard)];
            }
            let behind = trim.unwrap_or((0, 0, 0));
            for since in 1..=MOST + 1 {
                let mut owed: Vec<Told> = Vec::new();
                if let Some(trim) = trim
                    && since <= MOST
                {
                    owed.extend((1..=trim.0).map(Told::Boundary));
                    owed.push(Told::Trimmed(trim));
                }
                owed.extend(all.iter().filter(|told| place_of(told) > behind));
                let is_due = |told: &Told| matches!(told, Told::Record((.., at)) if *at >= since);
                let due = owed.iter().position(is_due).unwrap_or(owed.len());
                let max = 1 + dice.below(4) as usize;
                let mut expected = owed[..due].to_vec();
                expected.retain(|told| !matches!(told, Told::Record(_)));
                full += usize::from(expected.len() > max);
                expected.drain(..expected.len().saturating_sub(max));
                expected.extend(&owed[due..]);
                empty += usize::from(expected.is_empty());

                let (mut found, mut start) = (Vec::new(), ReadStart::Time(LATE + since));
                let mut turns = 0..40;
                loop {
                    assert!(turns.next().is_some(), "seed {seed}: no end");
                    let read = read_from(&mut store, &view, committed, start, max as u32);
                    let (items, next) = read.expect("a batch");
                    assert!(items.len() <= max, "seed {seed}: {items:?}");
                    if items.is_empty() && start == ReadStart::After(next) {
                        break;
                    }
                    found.extend(items);
                    start = ReadStart::After(next);
                }
                assert_eq!(
                    found, expected,
                    "seed {seed} since {since}, trim {trim:?}, max {max}\n{epochs:#?}"
                );
            }
        }
        assert!(
            full > 100 && empty > 100,
            "{full} full of gaps, {empty} empty"
        );
    }

    // The same while things go on: a batch begins under one state and ends
    // under a later one, in which more is recovered, trimmed and committed.
    #[test]
    fn a_read_skips_nothing_while_the_state_moves_on() {
        const GENS: usize = 3;
        let mut store = everything(GENS);
        let (mut reads, mut passed, mut unavailable) = (0, 0, 0);
        for seed in 1..=60_000_u64 {
            let mut dice = Dice(seed.wrapping_mul(0xD1B5_4A32_D192_ED03) | 1);
            let (later, committed) = some_state(&mut dice, GENS);
            let more_committed = committed + dice.below(MOST - committed + 1);
            // Go back in time: some recovered epoch was not yet recovered.
            let first = {
                let mut first = later.clone();
                if let Some(at) = first.iter().position(|e| e.phase == Phase::Recovered)
                    && dice.below(2) == 0
                {
                    let end = first[at].decision.as_ref().expect("decided").end.get();
                    let clean = first[at]
                        .decision
                        .as_ref()
                        .expect("decided")
                        .losses
                        .is_empty();
                    first[at].phase = Phase::Closing;
                    first[at].decision = None;
                    first[at].committed_prefix =
                        offset(if clean { dice.below(end + 1) } else { 0 });
                }
                first
            };
            let (old, old_trim) = trimmed_somewhere(&mut dice, &first, committed, GENS);
            let (new, new_trim) = trimmed_somewhere(&mut dice, &later, more_committed, GENS);
            if new_trim < old_trim {
                continue;
            }
            let (all, _) = owed(&later, more_committed, GENS);
            let start = if dice.below(2) == 0 {
                ReadStart::Oldest
            } else {
                let g = dice.below(3) as usize;
                let e = dice.below(4) as u32;
                let o = if e == 0 { 0 } else { dice.below(MOST + 1) };
                ReadStart::After(cursor_of((g, e, o)))
            };
            let from = match start {
                ReadStart::After(c) => spot(c),
                _ => old_trim.unwrap_or((0, 0, 0)),
            };
            let shard = |view: &RegistryView| Arc::clone(&view.shards[0]);
            let (before, after) = (shard(&old), shard(&new));
            let max = 1 + dice.below(12) as u32;
            let Ok(mut reader) = Reader::new(request(start, max), &old, &before, offset(committed))
            else {
                continue;
            };
            reads += 1;
            let mut turns = dice.below(6);
            let batch = loop {
                let (now, commit) = if turns > 0 {
                    turns -= 1;
                    (&before, committed)
                } else {
                    (&after, more_committed)
                };
                match reader.step(now, offset(commit), MonoTime::ZERO) {
                    Step::Read(op) => {
                        let read = store.submit(StoreOp::Read(op.clone()), MonoTime::ZERO);
                        let Ok(Started::Ready(StoreReply::Page(page))) = read else {
                            panic!("a page");
                        };
                        let (now, commit) = if turns > 0 {
                            turns -= 1;
                            (&before, committed)
                        } else {
                            (&after, more_committed)
                        };
                        reader.on_page(now, offset(commit), &op, page);
                    }
                    Step::Idle if turns > 0 => turns -= 1,
                    Step::Idle => break reader.finish(),
                    Step::Done(result) => break result,
                }
            };
            let Ok(batch) = batch else {
                unavailable += 1;
                continue;
            };
            let found = told_of(&batch);
            let end = spot(batch.next_after);
            let places: Vec<Spot> = found.iter().map(place_of).collect();
            assert!(places.is_sorted_by(|a, b| a < b), "seed {seed}: {found:?}");
            assert!(
                places.iter().all(|p| *p > from && *p <= end),
                "seed {seed}: {from:?} {found:?} {end:?}"
            );
            // Whatever is owed between the start and the end is there, or a
            // trim that is told covers it, or its whole generation is gone.
            for entry in all
                .iter()
                .filter(|t| place_of(t) > from && place_of(t) <= end)
            {
                let at = place_of(entry);
                let covered = found
                    .iter()
                    .any(|t| matches!(t, Told::Trimmed(trim) if *trim >= at && trim.0 == at.0));
                let gone = new_trim.is_some_and(|trim| at.0 < trim.0 && at.1 > 0);
                if gone && !found.contains(entry) && !covered {
                    passed += 1;
                    continue;
                }
                assert!(
                    found.contains(entry) || covered,
                    "seed {seed}: {entry:?} is skipped from {from:?} to {end:?}: {found:?}\ntrims {old_trim:?} {new_trim:?}\n{later:#?}"
                );
            }
        }
        println!(
            "{reads} reads, {passed} entries of a trimmed old generation not told, {unavailable} given up"
        );
    }

    #[test]
    fn a_search_that_passes_a_trim_tells_it_however_small_the_batch() {
        let mut store = booted();
        fill(&mut store, 1, 20);
        let mut epoch = epoch_view(1, incarnation(1, 5), &[incarnation(1, 5)], 8, Phase::Open);
        epoch.floor = offset(10);
        let mut view = (*view(10, vec![epoch])).clone();
        // The generation before left nothing but the gap at its end.
        let before = GenerationId([0x10; 16]);
        let mut cluster = (*view.cluster).clone();
        cluster.generations.insert(0, before);
        cluster.begins.insert(0, Slot(0));
        view.cluster = Arc::new(cluster);
        let mut shard = (*view.shards[0]).clone();
        let trim = Cursor::At {
            generation: generation(),
            epoch: Epoch::FIRST,
            offset: offset(10),
        };
        (shard.trim, shard.trim_ms) = (Some(trim), LATE + 10);
        view.shards[0] = Arc::new(shard);

        let from = request(ReadStart::Time(LATE + 5), 1);
        let batch = run(&mut store, &view, 20, from).expect("a batch");
        let told = ReadItem::Gap(Gap {
            kind: GapKind::Trimmed,
            next_after: trim,
            reason: None,
        });
        assert_eq!((batch.items, batch.next_after), (vec![told], trim));
    }
}
