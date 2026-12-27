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
//! released, in position order, with gaps exactly where losses are and a
//! watermark that covers what it delivered and passes nothing it owed.
//! What is trimmed was readable for the whole retention first, and a read
//! that misses it says so.
//!
//! The oracle tells publishes apart by their bodies, so a harness gives
//! every publish a body of its own.

use std::collections::{BTreeMap, BTreeSet};

use autobus_core::id::{EpochKey, GenerationId, Offset, ShardId, Slot};
use autobus_core::ingress::{
    GapKind, GapReason, Publish, PublishAck, PublishError, ReadBatch, ReadItem, ReadStart,
};
use autobus_core::position::{Cursor, LogPoint, Position};
use autobus_core::queue::QueueName;
use autobus_core::range::LossRange;
use autobus_core::record::Record;
use autobus_core::registry::{EpochView, Phase, RegistryView, ShardView};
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
    headers: Bytes,
    payload: Bytes,
    // The latest position any publish of the shard had been told about when
    // this one was invoked.
    floor: Option<Position>,
}

// A publish as it was sent, kept for good under its body.
#[derive(Debug)]
struct Sent {
    shard: ShardId,
    queue: QueueName,
    msg_id: Option<Bytes>,
    headers: Bytes,
    // Where its record was first sent to be stored.
    placed: Option<At>,
    // The latest position any publish of the shard had been told about
    // when this one was sent. Its record belongs after that position,
    // by whatever route it comes to count as appended.
    floor: Option<Position>,
}

// One thing a read is expected to deliver.
#[derive(Clone, Debug, Eq, PartialEq)]
enum Entry {
    // The record at a position.
    Data(Position),
    // A gap that resumes at a cursor.
    Gap(Cursor),
}

// A place in the history of one shard: the how manieth generation, the number
// of an epoch in it and an offset in that, with `u64::MAX` for the cursor after
// an unknown tail. Places order as the log does, and an epoch keeps its own
// when those before it are trimmed. Zero is before every epoch.
type Place = (u32, u32, u64);

// An entry and the first and the last place it covers.
#[derive(Debug)]
struct Expected {
    entry: Entry,
    first: Place,
    last: Place,
}

// A hold on message IDs after a loss was released: the slot that began it
// and when it ends.
#[derive(Clone, Copy, Debug)]
struct Hold {
    since: Slot,
    until_ms: u64,
}

/// How a read began.
#[derive(Clone, Copy, Debug)]
pub struct Began {
    /// What it asked for.
    pub start: ReadStart,
    /// Where what was trimmed of the shard ended by then.
    pub trim: Option<Cursor>,
    /// The newest timestamp of it, by the state.
    pub trim_ms: u64,
    /// How many items its batch has room for.
    pub room: usize,
}

impl Began {
    /// A read that began and ended under one state of `shard`.
    pub fn under(shard: &ShardView, start: ReadStart) -> Self {
        Self {
            start,
            trim: shard.trim,
            trim_ms: shard.trim_ms,
            room: usize::MAX,
        }
    }
}

// What the states of the registry have said so far.
#[derive(Clone, Debug, Default)]
struct Decided {
    ends: BTreeMap<EpochKey, Offset>,
    // Losses as declared, from the decision on.
    losses: BTreeMap<EpochKey, Vec<LossRange>>,
    // Losses a reader can have been told about.
    released: BTreeSet<(EpochKey, LossRange)>,
    recovered: BTreeSet<EpochKey>,
    holds: BTreeMap<ShardId, Hold>,
    // Shards with a released loss and an epoch still to recover, with the
    // longest window of an epoch that lost something since: the hold runs for
    // that from the last recovery.
    loss_pending: BTreeMap<ShardId, u64>,
    // Shards that have epochs of an earlier generation to recover: nobody knows
    // which message IDs were lost with the end of it.
    begun_anew: BTreeSet<ShardId>,
    // Every epoch a state has shown, with the window of its message IDs.
    seen: BTreeMap<EpochKey, u64>,
    // Since when each epoch can be read how far: `u64::MAX` for all of it,
    // which is once it is recovered.
    readable: BTreeMap<EpochKey, Vec<(u64, u64)>>,
    // Where what is trimmed of each shard has ended so far, and the last
    // state that was looked at for it.
    trims: BTreeMap<ShardId, BTreeSet<Place>>,
    newest: BTreeMap<ShardId, Slot>,
    // The latest timestamp each shard has named for what is trimmed.
    trim_ms: BTreeMap<ShardId, u64>,
}

/// The independent account of one run.
#[derive(Debug, Default)]
pub struct Oracle {
    // The longest deduplication window in play, in milliseconds.
    window_ms: u64,
    // Every record a sequencer sent to be stored.
    issued: BTreeMap<At, Record>,
    // Every publish a client ever sent, by its body.
    sent: BTreeMap<Bytes, Sent>,
    // Publishes without an outcome yet.
    invoked: BTreeMap<Token, Invoked>,
    // Positions a client was told hold its record, and when.
    acked: BTreeMap<At, u64>,
    // Positions that count as appended: acknowledged, or kept by recovery.
    accepted: BTreeMap<At, u64>,
    succeeded: BTreeMap<ShardId, Position>,
    // Bodies of publishes that were refused outright.
    refused: BTreeSet<Bytes>,
    // How far each epoch was committed by its sequencer.
    commits: BTreeMap<EpochKey, Offset>,
    // Those of the cluster, in history order.
    generations: Vec<GenerationId>,
    state: Decided,
    // Where epochs ended that did not go on into the new generation: what
    // was behind it was discarded, and readers may have been told so.
    discarded: BTreeMap<EpochKey, Offset>,
    // Epochs that did not go on into it at all. Everything in them is lost.
    forgotten: BTreeSet<EpochKey>,
    // What it was after each slot, if the run goes back to one of them.
    before: Option<BTreeMap<Slot, Decided>>,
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

    /// Keeps in mind what each state said, for a run that goes back to one
    /// of them with [`begun_anew`](Self::begun_anew).
    #[must_use]
    pub fn keeping_states(mut self) -> Self {
        self.before = Some(BTreeMap::new());
        self
    }

    // Which generation of the history this is. One that no state has shown
    // comes after all others.
    fn generation(&self, id: GenerationId) -> u32 {
        let known = self.generations.iter().position(|known| *known == id);
        known.unwrap_or(self.generations.len()) as u32
    }

    // Where an epoch stands among those of its shard.
    fn order(&self, key: &EpochKey) -> (u32, u32) {
        (self.generation(key.generation), key.epoch.get())
    }

    // Where a cursor stands in the history of its shard.
    fn place(&self, cursor: &Cursor) -> Place {
        let generation = self.generation(cursor.generation());
        match *cursor {
            Cursor::GenerationStart(_) => (generation, 0, 0),
            Cursor::At { epoch, offset, .. } => (generation, epoch.get(), offset.get()),
            Cursor::EpochEnd { epoch, .. } => (generation, epoch.get(), u64::MAX),
        }
    }

    // Whether `a` comes before `b` in the history of their shard.
    fn is_before(&self, a: Position, b: Position) -> bool {
        self.place(&a.cursor()) < self.place(&b.cursor())
    }

    // Where a gap for a loss resumes.
    fn gap_after(&self, item: &ReadItem) -> Option<Place> {
        match item {
            ReadItem::Gap(gap) if gap.kind == GapKind::Loss => Some(self.place(&gap.next_after)),
            _ => None,
        }
    }

    // Every epoch of `shard` that a state has shown, in history order.
    fn history(&self, shard: ShardId) -> Vec<EpochKey> {
        let seen = self.state.seen.keys().filter(|key| key.shard == shard);
        let mut seen: Vec<EpochKey> = seen.copied().collect();
        seen.sort_by_key(|key| self.order(key));
        seen
    }

    /// The voters are gone for good, and `view` is the first state of a new
    /// generation, seen at local time `now_ms`. It goes on from the state
    /// after `through`, and whatever was decided after that never was.
    ///
    /// What clients were told stands: a record that they have an answer for
    /// is still to be read at its place, or in a loss that is declared. Where
    /// the new generation does not know the epoch, that is the gap in front
    /// of it, which every read has to tell of.
    pub fn begun_anew(
        &mut self,
        through: Slot,
        view: &RegistryView,
        now_ms: u64,
    ) -> Result<(), String> {
        let before = self.before.as_mut().ok_or("no state was kept")?;
        before.retain(|slot, _| *slot <= through);
        let (_, state) = before.last_key_value().ok_or("no state to go back to")?;
        let forgotten = std::mem::replace(&mut self.state, state.clone());
        self.discarded.extend(forgotten.ends);
        let gone = forgotten.seen.into_keys();
        let known = &self.state.seen;
        self.forgotten
            .extend(gone.filter(|key| !known.contains_key(key)));
        // The sequencers that committed more than the state says are gone.
        let epochs = view.shards.iter().flat_map(|shard| &shard.epochs);
        for epoch in epochs.clone().filter(|epoch| epoch.decision.is_none()) {
            // Members can have told more of an epoch than the state said that
            // an earlier recovery began with.
            let last = (epoch.key, epoch.committed_prefix);
            ensure!(
                last.1 == Offset::ZERO || self.accepted.contains_key(&last),
                "the new generation takes {last:?} for committed, and nobody committed it"
            );
        }
        let known = epochs.map(|epoch| (epoch.key, epoch.committed_prefix));
        let known: BTreeMap<_, _> = known.collect();
        self.commits.retain(|key, commit| {
            let said = known.get(key).copied();
            *commit = said.unwrap_or(Offset::ZERO).min(*commit);
            said.is_some()
        });
        let all = &view.cluster.generations;
        ensure!(
            all.len() == self.generations.len() + 1 && all.starts_with(&self.generations),
            "the generations {all:?} do not follow {:?}",
            self.generations
        );
        for shard in &view.shards {
            // Any ID can have been taken after that slot. So none is decided
            // for the longest window, from when the old history is whole.
            self.state.begun_anew.insert(shard.shard);
            let hold = Hold {
                since: view.applied,
                until_ms: u64::MAX,
            };
            self.state.holds.insert(shard.shard, hold);
        }
        self.applied(view, now_ms)
    }

    /// A client sends `publish` to `shard` at local time `now_ms`.
    pub fn invoke(&mut self, token: Token, shard: ShardId, publish: &Publish) {
        let floor = self.succeeded.get(&shard).copied();
        let before = self.sent.insert(
            publish.payload.clone(),
            Sent {
                shard,
                queue: publish.queue.clone(),
                msg_id: publish.msg_id.clone(),
                headers: publish.headers.clone(),
                placed: None,
                floor,
            },
        );
        assert!(
            before.is_none(),
            "a harness gives every publish its own body"
        );
        self.invoked.insert(
            token,
            Invoked {
                shard,
                queue: publish.queue.clone(),
                msg_id: publish.msg_id.clone(),
                headers: publish.headers.clone(),
                payload: publish.payload.clone(),
                floor,
            },
        );
    }

    /// A sequencer sent `record` to the members of `key`, under the applied
    /// state `view` at local time `now_ms`.
    ///
    /// What a record may be is settled here, the first time it is seen, and
    /// not when its publisher is answered: the answer can be lost, and
    /// recovery can keep the record all the same.
    pub fn assigned(
        &mut self,
        key: EpochKey,
        record: &Record,
        view: &RegistryView,
        now_ms: u64,
    ) -> Result<(), String> {
        let position = record.position();
        ensure!(
            position.epoch_key(key.shard) == key,
            "record at {position} sent under {key:?}"
        );
        let at = (key, position.offset());
        if let Some(first) = self.issued.get(&at) {
            // The same record sent again, to another member or once more.
            ensure!(first == record, "position reused: {position}");
            return Ok(());
        }
        ensure!(
            !self.refused.contains(record.payload()),
            "a refused publish was sent to be stored at {position}"
        );
        let Some(sent) = self.sent.get_mut(record.payload()) else {
            return Err(format!("a record nobody sent was stored at {position}"));
        };
        ensure!(
            sent.shard == key.shard
                && sent.queue == *record.queue()
                && sent.msg_id.as_ref() == record.msg_id()
                && sent.headers == *record.headers(),
            "a publish was stored with other content at {position}"
        );
        ensure!(
            sent.placed.is_none(),
            "one publish was stored at two positions, the second {position}"
        );
        if record.msg_id().is_some() {
            // A message ID is appended only on complete history: every
            // epoch before its own is recovered, and no hold after a loss
            // is running.
            let shard = view.shard(key.shard).ok_or("record for an unknown shard")?;
            let complete = shard
                .epochs
                .iter()
                .take_while(|epoch| epoch.key != key)
                .all(|epoch| epoch.phase == Phase::Recovered);
            ensure!(
                complete,
                "message ID appended during recovery at {position}"
            );
            ensure!(
                self.state
                    .holds
                    .get(&key.shard)
                    .is_none_or(|hold| now_ms >= hold.until_ms),
                "message ID appended inside the hold after a loss at {position}"
            );
        }
        sent.placed = Some(at);
        self.issued.insert(at, record.clone());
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
        if let Ok(ack) = result
            && ack.duplicate
        {
            let shard = view.shard(ack.shard).ok_or("ack for an unknown shard")?;
            let own = ack.position.epoch_key(ack.shard);
            self.duplicate(shard.current.unwrap_or(own), ack, view, now_ms)?;
        }
        self.told(token, result, now_ms)
    }

    /// The sequencer of `by`, whose node had applied `view`, called a
    /// publish a duplicate in `ack` at local time `now_ms`. Part of
    /// [`outcome`](Self::outcome), for a harness in which the answer
    /// travels before its publisher has it.
    pub fn duplicate(
        &self,
        by: EpochKey,
        ack: &PublishAck,
        view: &RegistryView,
        now_ms: u64,
    ) -> Result<(), String> {
        let at = (ack.position.epoch_key(ack.shard), ack.position.offset());
        let Some(record) = self.issued.get(&at) else {
            return Err(format!(
                "duplicate of a position never assigned: {}",
                ack.position
            ));
        };
        let Some(msg_id) = record.msg_id() else {
            return Err(format!(
                "duplicate of a record without a message ID at {}",
                ack.position
            ));
        };
        // A duplicate is answered on complete history and outside any
        // hold, like an append: every epoch before that of the sequencer
        // is recovered.
        let shard = view.shard(ack.shard).ok_or("ack for an unknown shard")?;
        ensure!(
            shard
                .epochs
                .iter()
                .take_while(|epoch| epoch.key != by)
                .all(|epoch| epoch.phase == Phase::Recovered),
            "message ID decided during recovery at {}",
            ack.position
        );
        // A sequencer whose epoch was closed still answers for what it had
        // taken before: a retry that joined a record on its way to the
        // members. That record is in its own log and nowhere else.
        ensure!(
            shard.current.is_none_or(|current| current == by) || at.0 == by,
            "duplicate at {} by the sequencer of a closed epoch before it",
            ack.position
        );
        // A node that has yet to apply the loss knows of no hold.
        ensure!(
            self.state
                .holds
                .get(&ack.shard)
                .is_none_or(|hold| view.applied < hold.since || now_ms >= hold.until_ms),
            "message ID decided inside the hold after a loss at {}",
            ack.position
        );
        // It points at the latest append of the ID that is still in the
        // log, not at an older one and not into a loss.
        let latest = self
            .accepted
            .keys()
            .filter(|other| {
                let known = &self.issued[*other];
                other.0.shard == ack.shard
                    && known.queue() == record.queue()
                    && known.msg_id() == Some(msg_id)
                    && !self.lost(**other)
            })
            .max_by_key(|other| (self.order(&other.0), other.1));
        ensure!(
            latest == Some(&at),
            "duplicate at {} does not point at the latest surviving append of its ID",
            ack.position
        );
        Ok(())
    }

    /// The publisher of `token` was told `result` at local time `now_ms`.
    /// Part of [`outcome`](Self::outcome): everything but whether a
    /// duplicate could be called one.
    pub fn told(
        &mut self,
        token: Token,
        result: &Result<PublishAck, PublishError>,
        now_ms: u64,
    ) -> Result<(), String> {
        let Some(invoked) = self.invoked.remove(&token) else {
            return Err(format!("outcome for a publish never sent: {token}"));
        };
        let ack = match result {
            Ok(ack) => ack,
            // Nothing is claimed either way.
            Err(PublishError::UnknownOutcome) => return Ok(()),
            // A refusal says the record is not in the log and never will
            // be.
            Err(_) => {
                let stored = self
                    .issued
                    .values()
                    .find(|record| record.payload() == &invoked.payload);
                if let Some(record) = stored {
                    return Err(format!(
                        "publish {token} was refused after its record was sent to be stored at {}",
                        record.position()
                    ));
                }
                self.refused.insert(invoked.payload);
                return Ok(());
            }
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
        // A new append holds exactly what was sent. A duplicate points at
        // an earlier append of the ID, whatever that one carried.
        ensure!(
            ack.duplicate
                || (record.payload() == &invoked.payload && record.headers() == &invoked.headers),
            "publish {token} was stored with other content at {}",
            ack.position
        );
        if ack.duplicate {
            // The publish that placed a record is never told that the
            // record was there before it.
            ensure!(
                self.sent.get(&invoked.payload).and_then(|sent| sent.placed) != Some(at),
                "publish {token} was answered as a duplicate of its own record at {}",
                ack.position
            );
            ensure!(
                invoked.msg_id.is_some(),
                "duplicate without a message ID at {}",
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
                    self.is_before(floor, ack.position),
                    "order inversion: {floor} succeeded before {} was sent",
                    ack.position
                );
            }
            self.acked.insert(at, now_ms);
            self.accept(at, now_ms)?;
        }
        let latest = self.succeeded.get(&ack.shard);
        if latest.is_none_or(|latest| self.is_before(*latest, ack.position)) {
            self.succeeded.insert(ack.shard, ack.position);
        }
        Ok(())
    }

    // Whether `at` is inside a declared loss of its epoch, or in an epoch that
    // is lost as a whole.
    fn lost(&self, at: At) -> bool {
        let losses = self.state.losses.get(&at.0).into_iter().flatten();
        let is_declared = losses.into_iter().any(|loss| loss.contains(at.1));
        is_declared || self.forgotten.contains(&at.0)
    }

    // Counts `at` as appended from `now_ms`. An ID names at most one append
    // within the window.
    fn accept(&mut self, at: At, now_ms: u64) -> Result<(), String> {
        if self.accepted.contains_key(&at) {
            return Ok(());
        }
        let record = &self.issued[&at];
        // Order of success is order of position, also for a record whose
        // publisher never hears of it: a commit or a recovery makes it
        // count all the same.
        if let Some(floor) = self.sent.get(record.payload()).and_then(|sent| sent.floor) {
            ensure!(
                self.is_before(floor, record.position()),
                "order inversion: {floor} succeeded before {} was sent",
                record.position()
            );
        }
        if let Some(msg_id) = record.msg_id() {
            // Counted on the window of the epoch that takes it.
            let window_ms = self.state.seen.get(&at.0).copied();
            let window_ms = window_ms.unwrap_or(self.window_ms);
            for (other, since) in &self.accepted {
                let earlier = &self.issued[other];
                let same = other.0.shard == at.0.shard
                    && earlier.queue() == record.queue()
                    && earlier.msg_id() == Some(msg_id);
                ensure!(
                    !same || now_ms.saturating_sub(*since) >= window_ms,
                    "message ID appended twice within the window: {} and {}",
                    earlier.position(),
                    record.position()
                );
            }
        }
        self.accepted.insert(at, now_ms);
        let commit = self.commits.entry(at.0).or_insert(Offset::ZERO);
        *commit = at.1.max(*commit);
        self.note_readable(at.0.shard, now_ms);
        Ok(())
    }

    /// The sequencer of `key` has committed through `through`, seen at
    /// local time `now_ms`.
    ///
    /// What is committed is appended, whether or not its publisher ever
    /// hears of it: an answer can be lost on the way, and a retry is then
    /// rightly told of a record nobody was told about. A harness whose
    /// answers always arrive need not report commits.
    pub fn committed(&mut self, key: EpochKey, through: Offset, now_ms: u64) -> Result<(), String> {
        let covered: Vec<At> = self
            .issued
            .range((key, Offset::ZERO)..=(key, through))
            .map(|(at, _)| *at)
            .collect();
        ensure!(
            covered.len() as u64 == through.get(),
            "commit of {key:?} at {through:?} covers a position never assigned"
        );
        // Nobody stores for an epoch while one before it could still take a
        // record.
        let earlier = self.history(key.shard).into_iter();
        let mut earlier = earlier.filter(|other| self.order(other) < self.order(&key));
        let without_end = earlier.find(|other| !self.state.ends.contains_key(other));
        ensure!(
            covered.is_empty() || without_end.is_none(),
            "commit of {key:?} at {through:?} while {without_end:?} before it has no end"
        );
        for at in covered {
            self.accept(at, now_ms)?;
            // A commit that comes after the end was fixed is held to it
            // like one that came before.
            if let Some(end) = self.state.ends.get(&key) {
                ensure!(
                    at.1 <= *end || self.lost(at),
                    "committed record silently discarded: {key:?} offset {:?}",
                    at.1
                );
            }
        }
        Ok(())
    }

    /// The registry applied `view`, seen at local time `now_ms`.
    pub fn applied(&mut self, view: &RegistryView, now_ms: u64) -> Result<(), String> {
        self.generations.clone_from(&view.cluster.generations);
        for shard in &view.shards {
            for epoch in &shard.epochs {
                let key = epoch.key;
                self.state.seen.insert(key, epoch.dedup_window_ms);
                ensure!(
                    epoch.phase != Phase::Open || self.generations.last() == Some(&key.generation),
                    "{key:?} is open, and its generation is over"
                );
                let Some(decision) = &epoch.decision else {
                    ensure!(
                        !self.state.ends.contains_key(&key),
                        "decision withdrawn: {key:?}"
                    );
                    continue;
                };
                let end = *self.state.ends.entry(key).or_insert(decision.end);
                ensure!(end == decision.end, "end changed: {key:?}");
                if let Some(before) = self.discarded.get(&key) {
                    ensure!(
                        end <= *before,
                        "{key:?} ended at {before:?} before, and what was discarded behind that \
                         is back up to {end:?}"
                    );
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
                // A loss may be added. One that was declared never changes
                // or goes away, recovered or not.
                if let Some(before) = self.state.losses.get(&key) {
                    for loss in before {
                        ensure!(
                            decision.losses.contains(loss),
                            "declared loss changed in {key:?}: {loss:?}"
                        );
                    }
                }
                let known = self.state.losses.insert(key, decision.losses.clone());
                for loss in &decision.losses {
                    ensure!(
                        loss.first() > epoch.floor
                            || known.as_ref().is_some_and(|known| known.contains(loss)),
                        "declared lost what was trimmed: {key:?} {loss:?}"
                    );
                }
                if epoch.phase != Phase::Recovered {
                    ensure!(
                        !self.state.recovered.contains(&key),
                        "recovery undone: {key:?}"
                    );
                    continue;
                }
                ensure!(
                    decision.losses.is_empty() || epoch.stopped,
                    "loss released before the sequencer stopped: {key:?}"
                );
                // A loss a reader can now be told about takes its message
                // IDs with it: none is decided for a full window, counted
                // on the window of the epoch that lost them.
                for loss in &decision.losses {
                    if self.state.released.insert((key, *loss)) {
                        let until_ms = now_ms + epoch.dedup_window_ms;
                        let hold = self.state.holds.entry(key.shard).or_insert(Hold {
                            since: view.applied,
                            until_ms,
                        });
                        // One that was over by then began anew.
                        if hold.until_ms <= now_ms {
                            hold.since = view.applied;
                        }
                        hold.until_ms = hold.until_ms.max(until_ms);
                        let owed = self.state.loss_pending.entry(key.shard).or_insert(0);
                        *owed = epoch.dedup_window_ms.max(*owed);
                    }
                }
                let lost = |offset: Offset| decision.losses.iter().any(|l| l.contains(offset));
                // Whatever a client was told, and whatever a sequencer
                // committed without anybody being told, is there or is
                // declared lost.
                for (appended_key, offset) in self.accepted.keys() {
                    ensure!(
                        *appended_key != key || *offset <= end || lost(*offset),
                        "appended record silently discarded: {key:?} offset {offset:?}"
                    );
                }
                if self.state.recovered.insert(key) {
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
            // With a loss released and an epoch still to recover, the hold
            // runs a full window from the moment the last one is recovered.
            // Losses from before that had their own.
            let is_whole = shard.unresolved().next().is_none();
            if is_whole
                && let Some(window) = self.state.loss_pending.remove(&shard.shard)
                && let Some(hold) = self.state.holds.get_mut(&shard.shard)
            {
                hold.until_ms = hold.until_ms.max(now_ms + window);
            }
            if is_whole && self.state.begun_anew.contains(&shard.shard) {
                self.state.begun_anew.remove(&shard.shard);
                if let Some(hold) = self.state.holds.get_mut(&shard.shard) {
                    hold.until_ms = now_ms + self.window_ms;
                }
            }
            self.note_readable(shard.shard, now_ms);
            self.trimmed(view, shard, now_ms)?;
        }
        if let Some(before) = &mut self.before {
            before.entry(view.applied).or_insert(self.state.clone());
        }
        Ok(())
    }

    // Notes what of `shard` can be read from `now_ms` on: every epoch up to
    // the first that is not recovered, and that one through its commit.
    fn note_readable(&mut self, shard: ShardId, now_ms: u64) {
        for key in self.history(shard) {
            let recovered = self.state.recovered.contains(&key);
            let through = match recovered {
                true => u64::MAX,
                false => self.commits.get(&key).map_or(0, |commit| commit.get()),
            };
            let steps = self.state.readable.entry(key).or_default();
            if steps.last().map_or(0, |(last, _)| *last) < through {
                steps.push((through, now_ms));
            }
            if !recovered {
                break;
            }
        }
    }

    // Judges how far `shard` is trimmed in `view`. A record goes only when
    // it could be read for the whole retention, and for the longest window
    // of its message ID, by the clock of whoever looks from outside.
    fn trimmed(
        &mut self,
        view: &RegistryView,
        shard: &ShardView,
        now_ms: u64,
    ) -> Result<(), String> {
        let history = self.history(shard.shard);
        let newest = self.state.newest.entry(shard.shard).or_insert(Slot(0));
        if view.applied <= *newest {
            return Ok(());
        }
        *newest = view.applied;
        let Some(first) = shard.epochs.first() else {
            ensure!(
                history.is_empty(),
                "every epoch of {:?} is gone",
                shard.shard
            );
            return Ok(());
        };
        let age = view.cluster.settings.trim_after_ms(self.window_ms);
        let floor = first.floor.get();
        let readable_for = |key: &EpochKey, through: u64| {
            let steps = self.state.readable.get(key).into_iter().flatten();
            let since = steps.filter(|(reached, _)| *reached >= through);
            since.map(|(_, since)| now_ms - since).max()
        };
        // Where what is trimmed of each generation ends, by this account of ends
        // and losses.
        let mut ended = BTreeMap::<u32, Place>::new();
        for key in &history {
            if shard.epochs.iter().any(|epoch| epoch.key == *key) {
                continue;
            }
            ensure!(
                self.order(key) < self.order(&first.key) && self.state.recovered.contains(key),
                "an epoch is gone that was not recovered and trimmed: {key:?}"
            );
            let whole = readable_for(key, u64::MAX);
            ensure!(
                whole.is_some_and(|ms| ms >= age),
                "{key:?} is trimmed after it could be read for {whole:?} of {age} ms"
            );
            let end = self.state.ends.get(key).map_or(0, |end| end.get());
            let (generation, epoch) = self.order(key);
            if self.lost_tail(key) {
                ended.insert(generation, (generation, epoch, u64::MAX));
            } else if end > 0 {
                ended.insert(generation, (generation, epoch, end));
            }
        }
        if floor > 0 {
            let part = readable_for(&first.key, floor);
            ensure!(
                part.is_some_and(|ms| ms >= age),
                "{:?} is trimmed through {floor} after that could be read for {part:?} of {age} ms",
                first.key
            );
            let (generation, epoch) = self.order(&first.key);
            ended.insert(generation, (generation, epoch, floor));
        }
        // A mark that ages faster than what it covers was readable would let
        // records go too early, and that shows here long before any does.
        for mark in &shard.marks {
            let Some(since) = mark.since_ms else {
                continue;
            };
            let aged = view.time_ms.saturating_sub(since);
            let LogPoint {
                generation,
                epoch,
                offset,
            } = mark.through;
            let last = (self.generation(generation), epoch.get());
            for key in history.iter().filter(|key| self.order(key) <= last) {
                let through = match self.order(key) == last {
                    true => offset.get(),
                    false => u64::MAX,
                };
                let readable = readable_for(key, through);
                ensure!(
                    through == 0 || readable.is_some_and(|ms| ms >= aged),
                    "a mark through {:?} of {:?} is {aged} ms old, and {key:?} could be read \
                     through {through} for {readable:?}",
                    mark.through,
                    shard.shard
                );
            }
        }
        let most = match first.phase {
            Phase::Open => Offset::MAX,
            Phase::Recovered => first.decision.as_ref().map_or(Offset::ZERO, |d| d.end),
            // The rest is still to be compared and copied.
            _ => first.committed_prefix.min(first.durable_prefix()),
        };
        ensure!(
            first.floor <= most,
            "{:?} is trimmed through {floor}, and only {most:?} may go",
            first.key
        );
        for later in shard.epochs.iter().skip(1) {
            ensure!(
                later.floor == Offset::ZERO,
                "{:?} has a floor behind an epoch that is retained",
                later.key
            );
        }
        let told = shard.earlier_trims.iter().chain(&shard.trim);
        let told: Vec<Place> = told.map(|trim| self.place(trim)).collect();
        ensure!(
            told.iter().eq(ended.values()),
            "{:?} is trimmed to {ended:?}, and its state says {told:?}",
            shard.shard
        );
        let trim = told.last().copied();
        let trims = self.state.trims.entry(shard.shard).or_default();
        ensure!(
            trims.last().copied() <= trim,
            "the floor of {:?} fell from {:?} to {trim:?}",
            shard.shard,
            trims.last()
        );
        // What the state says of the timestamps of all that is gone. A read
        // by time is told of a trim or not by that alone.
        let known = self.state.trim_ms.entry(shard.shard).or_default();
        ensure!(
            shard.trim_ms >= *known,
            "the newest timestamp trimmed of {:?} fell from {known} to {}",
            shard.shard,
            shard.trim_ms
        );
        ensure!(
            shard.trim_ms == *known || trim > trims.last().copied(),
            "the newest timestamp trimmed of {:?} went from {known} to {}, and nothing with it",
            shard.shard,
            shard.trim_ms
        );
        *known = shard.trim_ms;
        let before = trims.last().copied().unwrap_or((0, 0, 0));
        trims.extend(told);
        for key in &history {
            let (generation, epoch) = self.order(key);
            if (generation, epoch) < (before.0, before.1) {
                continue;
            }
            let end = self.state.ends.get(key).copied().unwrap_or(Offset::MAX);
            for ((_, offset), record) in self.issued.range((*key, Offset::ZERO)..=(*key, end)) {
                let at = (generation, epoch, offset.get());
                ensure!(
                    at <= before || Some(at) > trim || record.timestamp_ms() <= shard.trim_ms,
                    "{:?} is trimmed to {trim:?}, of {} at the latest, and {at:?} was of {}",
                    shard.shard,
                    shard.trim_ms,
                    record.timestamp_ms()
                );
            }
        }
        Ok(())
    }

    // Whether some read could stand at `cursor` once: all through there was
    // committed, whatever became of it.
    fn was_released(&self, shard: ShardId, cursor: &Cursor) -> bool {
        let &Cursor::At {
            generation,
            epoch,
            offset,
        } = cursor
        else {
            return false;
        };
        let key = EpochKey {
            generation,
            shard,
            epoch,
        };
        let commit = self.commits.get(&key);
        commit.is_some_and(|commit| offset <= *commit)
    }

    // Whether the end of `key` is one of which nobody knows how much was
    // behind it.
    fn lost_tail(&self, key: &EpochKey) -> bool {
        let losses = self.state.losses.get(key).into_iter().flatten();
        losses.into_iter().any(|loss| loss.last().is_none())
    }

    // What a read of `queue` from the first record ever may deliver under
    // `shard`, also of what is trimmed by now, and the place the release
    // reaches. `open_committed` is the commit of the current epoch. With
    // `by_commit` a closed epoch counts as far as its sequencer committed it,
    // and not only as far as the state says.
    fn released(
        &self,
        shard: &ShardView,
        queue: &QueueName,
        open_committed: Offset,
        by_commit: bool,
    ) -> Result<(Vec<Expected>, Place), String> {
        let mut expected = Vec::new();
        let mut tip: Place = (0, 0, 0);
        let none = Vec::new();
        // An epoch that is gone was recovered, and ended as it was known to.
        let first = shard.epochs.first().map(|epoch| self.order(&epoch.key));
        let gone = self.history(shard.shard).into_iter();
        let gone = gone
            .filter(|key| Some(self.order(key)) < first)
            .filter_map(|key| {
                let losses = self.state.losses.get(&key).unwrap_or(&none);
                Some((key, true, *self.state.ends.get(&key)?, losses))
            });
        let held = shard.epochs.iter().map(|epoch| {
            let losses = epoch.decision.as_ref().map_or(&none, |d| &d.losses);
            let recovered = epoch.phase == Phase::Recovered;
            let mut limit = limit(shard, epoch, open_committed);
            if by_commit {
                limit = limit.max(self.committed_of(shard, epoch));
            }
            (epoch.key, recovered, limit, losses)
        });
        for (key, recovered, limit, losses) in gone.chain(held) {
            let (generation, number) = self.order(&key);
            self.cross(&mut expected, &mut tip, generation);
            tip = (generation, number, 0);
            for offset in (1..=limit.get()).filter_map(Offset::new) {
                let first = (generation, number, offset.get());
                if let Some(loss) = losses.iter().find(|loss| loss.contains(offset)) {
                    // Nothing is released into a loss before recovery, and
                    // nothing after it either.
                    if !recovered {
                        return Ok((expected, tip));
                    }
                    if loss.first() == offset
                        && let Some(last) = loss.last()
                    {
                        let last = last.min(limit);
                        let position = Position::new(key.generation, key.epoch, last);
                        let after = position.ok_or("loss at offset zero")?.cursor();
                        expected.push(Expected {
                            entry: Entry::Gap(after),
                            first,
                            last: (generation, number, last.get()),
                        });
                    }
                    tip = first;
                    continue;
                }
                let Some(record) = self.issued.get(&(key, offset)) else {
                    return Err(format!(
                        "released position never assigned: {key:?} {offset:?}"
                    ));
                };
                if record.queue() == queue {
                    expected.push(Expected {
                        entry: Entry::Data(record.position()),
                        first,
                        last: first,
                    });
                }
                tip = first;
            }
            if !recovered {
                return Ok((expected, tip));
            }
            if losses.iter().any(|loss| loss.last().is_none()) {
                expected.push(Expected {
                    entry: Entry::Gap(Cursor::EpochEnd {
                        generation: key.generation,
                        epoch: key.epoch,
                    }),
                    first: (generation, number, limit.get() + 1),
                    last: (generation, number, u64::MAX),
                });
                tip = (generation, number, u64::MAX);
            }
        }
        let newest = self.generations.len().saturating_sub(1) as u32;
        self.cross(&mut expected, &mut tip, newest);
        Ok((expected, tip))
    }

    // Goes from `tip`, where everything is recovered, to the start of a later
    // generation. Each one begins behind a gap, whether or not anything was
    // lost: nobody can say that nothing was.
    fn cross(&self, expected: &mut Vec<Expected>, tip: &mut Place, generation: u32) {
        for next in tip.0 + 1..=generation {
            let start = self.generations[next as usize];
            expected.push(Expected {
                entry: Entry::Gap(Cursor::GenerationStart(start)),
                first: (next - 1, u32::MAX, u64::MAX),
                last: (next, 0, 0),
            });
            *tip = (next, 0, 0);
        }
    }

    // Leaves of what a read is owed what one that starts at `since_ms` is:
    // the first record that is not older and all that follow, whatever their
    // timestamps. A record that is trimmed and was not older has to be told
    // of. What is in front of `cut` the batch had no room to tell.
    fn since(
        &self,
        shard: &ShardView,
        expected: &mut Vec<Expected>,
        since_ms: u64,
        batch: &ReadBatch,
        cut: Option<Place>,
    ) -> Result<(), String> {
        let is_due = |entry: &Expected| match &entry.entry {
            Entry::Data(position) => {
                let at = (position.epoch_key(shard.shard), position.offset());
                self.issued[&at].timestamp_ms() >= since_ms
            }
            Entry::Gap(_) => false,
        };
        let mut begun = (u32::MAX, u32::MAX, u64::MAX);
        let mut told = (0, 0, 0);
        for item in &batch.items {
            match item {
                ReadItem::Record(record) => {
                    ensure!(
                        record.timestamp_ms() >= since_ms,
                        "read from {since_ms} began at {}, which is of {}",
                        record.position(),
                        record.timestamp_ms()
                    );
                    begun = self.place(&record.position().cursor());
                    break;
                }
                ReadItem::Gap(gap) if gap.kind == GapKind::Trimmed => {
                    told = self.place(&gap.next_after)
                }
                ReadItem::Gap(_) => {}
            }
        }
        let trim = shard
            .trim
            .as_ref()
            .map_or((0, 0, 0), |trim| self.place(trim));
        let passed = trim.min(self.place(&batch.next_after));
        let known = cut.map_or(told, |cut| cut.max(told));
        let missed = expected.iter().find(|entry| {
            let is_gone = entry.last > known && entry.last <= passed && entry.last < begun;
            // One that is still there ends the search.
            let is_passed = entry.last > trim && cut.is_some_and(|cut| entry.last < cut);
            (is_gone || is_passed) && is_due(entry)
        });
        ensure!(
            missed.is_none(),
            "read from {since_ms} was not told that {missed:?} is trimmed, or passed it"
        );
        ensure!(
            told == (0, 0, 0) || since_ms <= shard.trim_ms,
            "read from {since_ms} was told of a trim of {} at the latest",
            shard.trim_ms
        );
        // A gap that was trimmed before the read came to it is not told of
        // unless a record is.
        let delivered: BTreeSet<Place> = batch
            .items
            .iter()
            .filter_map(|item| self.gap_after(item))
            .collect();
        expected.retain(|entry| match entry.entry {
            Entry::Data(_) => is_due(entry) || entry.last >= begun,
            Entry::Gap(_) => entry.last > trim || delivered.contains(&entry.last),
        });
        Ok(())
    }

    /// A read of `queue` returned `batch`. `complete` says the read ended
    /// because nothing more was released, not because the batch was full.
    pub fn read(
        &self,
        shard: &ShardView,
        queue: &QueueName,
        began: Began,
        open_committed: Offset,
        batch: &ReadBatch,
        complete: bool,
    ) -> Result<(), String> {
        // One that has all there is has what the state releases. Any other
        // may have come further while an epoch was open.
        let (mut expected, tip) = self.released(shard, queue, open_committed, !complete)?;
        // Up to where it was told that something is trimmed. Each generation
        // has a trim of its own.
        let told = batch.items.iter().filter_map(|item| match item {
            ReadItem::Gap(gap) if gap.kind == GapKind::Trimmed => Some(self.place(&gap.next_after)),
            _ => None,
        });
        let told: Vec<Place> = told.collect();
        // One that looks for a time puts every gap that it passes into its batch.
        // If there is no room for all of them, the last ones are there, and this
        // is where the first of those ends.
        let is_gap = |item: &ReadItem| matches!(item, ReadItem::Gap(_));
        let is_full = batch.items.len() >= began.room && batch.items.iter().all(is_gap);
        let cut = match batch.items.first() {
            Some(ReadItem::Gap(first)) if is_full && matches!(began.start, ReadStart::Time(_)) => {
                Some(self.place(&first.next_after))
            }
            _ => None,
        };
        if let ReadStart::Time(since_ms) = began.start {
            // Nobody knows what a lost record was of, so the state alone says
            // whether something may be missing.
            ensure!(
                !told.is_empty()
                    || cut.is_some()
                    || began.trim.is_none()
                    || since_ms > began.trim_ms,
                "read from {since_ms} was not told of a trim of {} at the latest",
                began.trim_ms
            );
            self.since(shard, &mut expected, since_ms, batch, cut)?;
        }
        let none = BTreeSet::new();
        let trims = self.state.trims.get(&shard.shard).unwrap_or(&none);
        let trimmed = shard.trim.as_ref().map(|trim| self.place(trim));
        let mark = self.place(&batch.next_after);
        // The entry a reader at a place is owed next.
        let next = |at: Place| expected.iter().find(|entry| entry.last > at);
        // What was trimmed when the read began, it can neither deliver nor
        // pass in silence.
        let trim = began
            .trim
            .as_ref()
            .map_or((0, 0, 0), |trim| self.place(trim));
        let ended = trims.iter().filter(|place| **place <= trim);
        let ended: BTreeMap<u32, Place> = ended.map(|place| (place.0, *place)).collect();
        let from = match began.start {
            ReadStart::After(cursor) => Some(cursor),
            _ => None,
        };
        // One that looks for a time passes what is older as a whole.
        let passes_older =
            matches!(began.start, ReadStart::Time(since_ms) if since_ms > began.trim_ms);
        let mut at = match began.start {
            ReadStart::Oldest => trim,
            ReadStart::After(cursor) => self.place(&cursor),
            ReadStart::Time(_) if let Some(first) = cut => {
                let gaps = expected.iter().map(|entry| entry.last);
                let start = (first.0, 0, 0);
                let before = gaps.chain(trims.iter().copied()).chain([start]);
                before.filter(|at| *at < first).max().unwrap_or((0, 0, 0))
            }
            ReadStart::Time(_) if !told.is_empty() && !passes_older => (0, 0, 0),
            ReadStart::Time(_) => trim,
            // Nobody says where that was. It delivers all that follows on
            // whatever comes first.
            ReadStart::Tail if !told.is_empty() => trim,
            ReadStart::Tail => {
                let first = batch.items.first().map(|item| match item {
                    ReadItem::Record(record) => self.place(&record.position().cursor()),
                    ReadItem::Gap(gap) => self.place(&gap.next_after),
                });
                let before = |first| {
                    let before = expected.iter().rev().find(|entry| entry.last < first);
                    before.map_or(trim, |entry| entry.last.max(trim))
                };
                first.map_or(mark, before)
            }
        };
        for end in ended.values().filter(|end| at < **end && !passes_older) {
            let is_told = |told: &Place| told.0 == end.0 && told >= end;
            ensure!(
                !batch.items.is_empty() && (mark < *end || told.iter().any(is_told)),
                "read from {at:?} was not told that {end:?} was trimmed"
            );
        }
        for item in &batch.items {
            let (got, reached) = match item {
                ReadItem::Record(record) => {
                    let position = record.position();
                    let at = (position.epoch_key(shard.shard), position.offset());
                    ensure!(
                        self.issued.get(&at) == Some(record),
                        "read delivered a record nobody sent at {position}"
                    );
                    ensure!(
                        !self.refused.contains(record.payload()),
                        "read delivered a refused publish at {position}"
                    );
                    (Entry::Data(position), self.place(&position.cursor()))
                }
                ReadItem::Gap(gap) if gap.kind == GapKind::Trimmed => {
                    let through = self.place(&gap.next_after);
                    ensure!(
                        trims.contains(&through) && Some(through) <= trimmed,
                        "read told of a trim that never was, to {}",
                        gap.next_after
                    );
                    // Nobody says where a read of the tail stood.
                    ensure!(
                        at.0 == through.0 || matches!(began.start, ReadStart::Tail),
                        "read skipped the end of a generation at {at:?}, and told of a trim to {}",
                        gap.next_after
                    );
                    ensure!(
                        at < through,
                        "read told at {at:?} of a trim it was past, to {}",
                        gap.next_after
                    );
                    at = through;
                    continue;
                }
                ReadItem::Gap(gap) => {
                    // The reason is told exactly where a generation begins.
                    let is_start = matches!(gap.next_after, Cursor::GenerationStart(_));
                    ensure!(
                        gap.reason == is_start.then_some(GapReason::ClusterRecovery),
                        "a loss in front of {} is told with the reason {:?}",
                        gap.next_after,
                        gap.reason
                    );
                    (Entry::Gap(gap.next_after), self.place(&gap.next_after))
                }
            };
            let owed = next(at).map(|entry| &entry.entry);
            ensure!(
                owed == Some(&got),
                "read passed an unresolved end, skipped or reordered: got {got:?} at {at:?}, \
                 where {owed:?} is released"
            );
            ensure!(
                reached.1 == 0 || ended.get(&reached.0).is_none_or(|end| *end < reached),
                "read delivered {got:?}, and that was trimmed when it began"
            );
            at = reached;
        }
        // What a read had not reached when it was trimmed it was told of,
        // so everything is owed that is behind the last item.
        let owed = next(at);
        ensure!(
            !complete || owed.is_none(),
            "read stopped before the release tip: at {at:?}, where {owed:?} is released"
        );
        // The watermark is where the next read starts. It is a cursor a
        // read can resume from, it covers what was delivered, passes
        // nothing that was owed and stays within what is released. One that
        // did not move can name a record that was lost since. For a read of
        // the tail that is where the tail was when it began, which only its
        // node knows.
        let waited = batch.items.is_empty()
            && matches!(began.start, ReadStart::Tail)
            && self.was_released(shard.shard, &batch.next_after);
        if from != Some(batch.next_after) && !waited {
            self.resumes(shard, open_committed, &batch.next_after)?;
        }
        ensure!(
            mark >= at,
            "watermark {} is behind the last item delivered",
            batch.next_after
        );
        if let Some(owed) = owed {
            ensure!(
                mark < owed.last && (mark < owed.first || at >= owed.first),
                "watermark {} passes {:?}, which was not delivered",
                batch.next_after,
                owed.entry
            );
        }
        ensure!(
            mark <= tip.max(at),
            "watermark {} is past what is released",
            batch.next_after
        );
        // A read that ended for want of more has seen everything, the
        // records of other queues too. One that says less has the next
        // read go over them again, and one that waits never get past
        // them. An epoch that holds nothing yet has no place of its own.
        ensure!(
            !complete
                || mark >= tip
                || (tip.2 == 0 && mark >= self.last_before(shard, tip, open_committed)),
            "watermark {} stops short of what is released",
            batch.next_after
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

    // Whether a read can go on from `cursor` under `shard`: it names a
    // position that is released, or an end that nobody knows. That it is
    // trimmed by now does not matter.
    fn resumes(
        &self,
        shard: &ShardView,
        open_committed: Offset,
        cursor: &Cursor,
    ) -> Result<(), String> {
        let (generation, epoch) = match *cursor {
            Cursor::GenerationStart(generation) => {
                ensure!(
                    self.generations.contains(&generation),
                    "cursor {cursor} names a generation that never was"
                );
                return Ok(());
            }
            Cursor::At {
                generation, epoch, ..
            }
            | Cursor::EpochEnd { generation, epoch } => (generation, epoch),
        };
        let key = EpochKey {
            generation,
            shard: shard.shard,
            epoch,
        };
        let held = shard.epochs.iter().find(|epoch| epoch.key == key);
        let first = shard.epochs.first();
        let gone = first.is_some_and(|first| self.order(&key) < self.order(&first.key));
        match *cursor {
            Cursor::At { offset, .. } => {
                let through = match held {
                    Some(epoch) => {
                        let limit = limit(shard, epoch, open_committed);
                        Some(limit.max(self.committed_of(shard, epoch)))
                    }
                    None => self.state.ends.get(&key).copied().filter(|_| gone),
                };
                ensure!(
                    through.is_some_and(|through| offset <= through),
                    "watermark {cursor} is not a position of the released log"
                );
            }
            _ => {
                let recovered = match held {
                    Some(epoch) => epoch.phase == Phase::Recovered,
                    None => gone,
                };
                ensure!(
                    recovered && self.lost_tail(&key),
                    "watermark {cursor} names the end of an epoch with no released lost tail"
                );
            }
        }
        Ok(())
    }

    // How far the sequencer of an epoch that is closed by now had committed
    // it, where that still counts. A read that came so far while the epoch
    // was open keeps what it has, also if the registry did not hear of it.
    fn committed_of(&self, shard: &ShardView, epoch: &EpochView) -> Offset {
        if shard.current == Some(epoch.key) {
            return Offset::ZERO;
        }
        let committed = self.commits.get(&epoch.key).copied();
        let end = epoch.decision.as_ref().map_or(Offset::MAX, |d| d.end);
        committed.unwrap_or(Offset::ZERO).min(end)
    }

    // The last place released in `shard` before the epoch at `tip`.
    fn last_before(&self, shard: &ShardView, tip: Place, open_committed: Offset) -> Place {
        let trim = shard.trim.as_ref().map(|trim| self.place(trim));
        let mut last = trim.unwrap_or((0, 0, 0)).max((tip.0, 0, 0));
        for earlier in &shard.epochs {
            let (generation, number) = self.order(&earlier.key);
            if (generation, number) >= (tip.0, tip.1) {
                break;
            }
            let end = limit(shard, earlier, open_committed).get();
            if self.lost_tail(&earlier.key) {
                last = last.max((generation, number, u64::MAX));
            } else if end > 0 {
                last = last.max((generation, number, end));
            }
        }
        last
    }

    /// The record that a sequencer sent to be stored at `offset` of `key`.
    pub fn record(&self, key: EpochKey, offset: Offset) -> Option<&Record> {
        self.issued.get(&(key, offset))
    }

    /// Every record that a sequencer sent to be stored, with its place.
    pub fn records(&self) -> impl Iterator<Item = (EpochKey, Offset, &Record)> {
        let issued = self.issued.iter();
        issued.map(|((key, offset), record)| (*key, *offset, record))
    }

    /// How many items a read of `queue` from the oldest record owes by
    /// `shard` alone, where the commit of the current epoch is known to be
    /// `open_committed` at least. A node that knows of a state has no
    /// reason to give less than that state releases.
    pub fn owed(
        &self,
        shard: &ShardView,
        queue: &QueueName,
        open_committed: Offset,
    ) -> Result<usize, String> {
        let (expected, _) = self.released(shard, queue, open_committed, false)?;
        let trim = shard
            .trim
            .as_ref()
            .map_or((0, 0, 0), |trim| self.place(trim));
        Ok(expected.iter().filter(|entry| entry.last > trim).count())
    }

    /// How many records were sent to be stored, acknowledged and counted as
    /// appended. A run that exercised nothing proves nothing.
    pub fn stats(&self) -> (usize, usize, usize) {
        (self.issued.len(), self.acked.len(), self.accepted.len())
    }
}

// How far `epoch` of `shard` is released, where `open_committed` is the
// commit of the current epoch.
fn limit(shard: &ShardView, epoch: &EpochView, open_committed: Offset) -> Offset {
    match (&epoch.decision, epoch.phase) {
        (Some(decision), Phase::Recovered) => decision.end,
        (_, Phase::Open) if shard.current == Some(epoch.key) => open_committed,
        (Some(decision), _) => decision.end.min(epoch.committed_prefix),
        (None, _) => epoch.committed_prefix,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use autobus_core::ingress::Gap;
    use autobus_core::range::OffsetRange;
    use autobus_core::record::RecordFields;
    use autobus_core::registry::{Decision, Mark, window_over_ms};

    use super::*;
    use crate::model::{epoch_view, incarnation, key, offset, queue, view};

    // The record at each offset is stamped that much later, in any epoch.
    const BASE: u64 = 1_800_000_000_000;
    const WINDOW: u64 = 120_000;

    fn id(text: &str) -> Bytes {
        Bytes::copy_from_slice(text.as_bytes())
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
            retained_bytes: Some(0),
        });
        view(13, vec![old, epoch_view(2, seq, &[seq], 9, Phase::Open)])
    }

    fn at(epoch: u32, at: u64) -> Position {
        let key = key(0, epoch);
        Position::new(key.generation, key.epoch, offset(at)).expect("position")
    }

    fn ack(epoch: u32, offset: u64, duplicate: bool) -> Result<PublishAck, PublishError> {
        Ok(PublishAck {
            shard: key(0, epoch).shard,
            position: at(epoch, offset),
            duplicate,
        })
    }

    // The body of the publish that belongs at `offset` of `epoch`. Every
    // publish has its own.
    fn body(epoch: u32, offset: u64) -> Bytes {
        Bytes::from(format!("body-{epoch}-{offset}"))
    }

    fn sent(payload: Bytes, msg_id: Option<&str>) -> Publish {
        Publish {
            queue: queue("orders"),
            msg_id: msg_id.map(id),
            headers: Bytes::new(),
            payload,
            expected_generation: None,
            min_dedup_ms: None,
        }
    }

    // A record at `offset` of `epoch` that carries `payload`.
    fn carrying(epoch: u32, offset: u64, msg_id: Option<&str>, payload: Bytes) -> Record {
        Record::new(RecordFields {
            position: at(epoch, offset),
            queue: queue("orders"),
            timestamp_ms: BASE + offset,
            msg_id: msg_id.map(id),
            headers: Bytes::new(),
            payload,
        })
    }

    fn record(epoch: u32, offset: u64, msg_id: Option<&str>) -> Record {
        carrying(epoch, offset, msg_id, body(epoch, offset))
    }

    // Sends the publish that belongs at `offset` of `epoch` and has its
    // record sent to be stored there.
    fn place(
        oracle: &mut Oracle,
        token: Token,
        epoch: u32,
        offset: u64,
        msg_id: Option<&str>,
        view: &RegistryView,
        now_ms: u64,
    ) -> Result<(), String> {
        let key = key(0, epoch);
        oracle.invoke(token, key.shard, &sent(body(epoch, offset), msg_id));
        oracle.assigned(key, &record(epoch, offset, msg_id), view, now_ms)
    }

    // The same, and the publisher is told.
    fn publish(
        oracle: &mut Oracle,
        token: Token,
        offset: u64,
        msg_id: Option<&str>,
        now_ms: u64,
    ) -> Result<(), String> {
        place(oracle, token, 1, offset, msg_id, &open(), now_ms)?;
        oracle.outcome(token, &ack(1, offset, false), &open(), now_ms)
    }

    // A retry of the ID `msg_id`, answered as a duplicate of `offset`.
    fn retry(
        oracle: &mut Oracle,
        token: Token,
        msg_id: &str,
        offset: u64,
        view: &RegistryView,
        now_ms: u64,
    ) -> Result<(), String> {
        let again = sent(Bytes::from(format!("retry-{token}")), Some(msg_id));
        oracle.invoke(token, key(0, 1).shard, &again);
        oracle.outcome(token, &ack(1, offset, true), view, now_ms)
    }

    fn failure(result: Result<(), String>) -> String {
        result.expect_err("the oracle should have objected")
    }

    #[test]
    fn a_plain_run_passes() {
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, None, 0).expect("first");
        publish(&mut oracle, 2, 2, Some("m"), 1).expect("second");
        // A retry of the same ID is told where the first one went.
        retry(&mut oracle, 3, "m", 2, &open(), 2).expect("duplicate");
        oracle.applied(&open(), 2).expect("view");
        assert_eq!(oracle.stats(), (2, 2, 2));
    }

    #[test]
    fn a_position_names_one_record() {
        let mut oracle = Oracle::new(WINDOW);
        let shard = key(0, 1);
        place(&mut oracle, 1, 1, 1, None, &open(), 0).expect("first");
        oracle
            .assigned(shard, &record(1, 1, None), &open(), 0)
            .expect("the same record sent again");
        // Another publish stored at the position already taken.
        oracle.invoke(2, shard.shard, &sent(body(1, 2), None));
        let other = carrying(1, 1, None, body(1, 2));
        let error = failure(oracle.assigned(shard, &other, &open(), 0));
        assert!(error.contains("position reused"), "{error}");
    }

    #[test]
    fn a_stored_record_is_what_one_publish_sent() {
        let shard = key(0, 1);
        // A body nobody sent. No acknowledgement is needed to see it: the
        // publisher may never hear back and recovery keep the record.
        let mut oracle = Oracle::new(WINDOW);
        oracle.invoke(1, shard.shard, &sent(body(1, 1), None));
        let forged = carrying(1, 1, None, body(1, 7));
        let error = failure(oracle.assigned(shard, &forged, &open(), 0));
        assert!(error.contains("nobody sent"), "{error}");
        // The body that was sent, under a message ID that was not.
        let mut oracle = Oracle::new(WINDOW);
        oracle.invoke(1, shard.shard, &sent(body(1, 1), None));
        let relabelled = carrying(1, 1, Some("x"), body(1, 1));
        let error = failure(oracle.assigned(shard, &relabelled, &open(), 0));
        assert!(error.contains("other content"), "{error}");
        // One publish stored at two positions.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, None, &open(), 0).expect("first");
        let twice = carrying(1, 2, None, body(1, 1));
        let error = failure(oracle.assigned(shard, &twice, &open(), 0));
        assert!(error.contains("two positions"), "{error}");
    }

    #[test]
    fn an_acknowledgement_names_the_record_of_its_publish() {
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, None, &open(), 0).expect("first");
        place(&mut oracle, 2, 1, 2, None, &open(), 0).expect("second");
        // The first publisher is told the position of the second record.
        let error = failure(oracle.outcome(1, &ack(1, 2, false), &open(), 0));
        assert!(error.contains("other content"), "{error}");
    }

    #[test]
    fn success_order_is_position_order() {
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 5, None, 0).expect("first");
        // Sent after the first succeeded, and placed before it.
        let error = failure(publish(&mut oracle, 2, 4, None, 1));
        assert!(error.contains("order inversion"), "{error}");
    }

    #[test]
    fn success_order_holds_for_a_record_nobody_was_told_about() {
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 5, None, 0).expect("first");
        // Sent after the first succeeded, placed before it, and its
        // publisher never hears of it. Recovery keeps it.
        place(&mut oracle, 2, 1, 4, None, &open(), 1).expect("assigned");
        let error = failure(oracle.applied(&ended(Phase::Recovered, 5, Vec::new(), false), 2));
        assert!(error.contains("order inversion"), "{error}");
        // Sent before the first succeeded, it may lie before it.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 2, 1, 4, None, &open(), 0).expect("assigned");
        publish(&mut oracle, 1, 5, None, 1).expect("first");
        oracle
            .applied(&ended(Phase::Recovered, 5, Vec::new(), false), 2)
            .expect("in order");
    }

    #[test]
    fn a_message_id_names_one_append_within_the_window() {
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, Some("m"), 0).expect("first");
        let error = failure(publish(&mut oracle, 2, 2, Some("m"), WINDOW - 1));
        assert!(error.contains("appended twice"), "{error}");
        // Past the window the ID is free again.
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, Some("m"), 0).expect("first");
        publish(&mut oracle, 2, 2, Some("m"), WINDOW).expect("after the window");
    }

    #[test]
    fn a_record_kept_by_recovery_holds_its_message_id() {
        let mut oracle = Oracle::new(WINDOW);
        // Sent to be stored, never acknowledged, and inside the end that
        // recovery fixed.
        place(&mut oracle, 1, 1, 1, Some("m"), &open(), 0).expect("assigned");
        let recovered = ended(Phase::Recovered, 1, Vec::new(), false);
        oracle.applied(&recovered, 1_000).expect("recovered");
        place(&mut oracle, 7, 2, 1, Some("m"), &recovered, 2_000).expect("assigned");
        let error = failure(oracle.outcome(7, &ack(2, 1, false), &recovered, 2_000));
        assert!(error.contains("appended twice"), "{error}");
    }

    #[test]
    fn a_message_id_is_not_appended_during_recovery() {
        let mut oracle = Oracle::new(WINDOW);
        let decided = ended(Phase::Decided, 3, Vec::new(), false);
        // No answer is needed: the record alone shows it.
        let error = failure(place(&mut oracle, 1, 2, 1, Some("m"), &decided, 0));
        assert!(error.contains("during recovery"), "{error}");
        // A record without an ID may be stored once the end is fixed.
        place(&mut oracle, 2, 2, 2, None, &decided, 0).expect("no ID");
    }

    #[test]
    fn a_duplicate_points_at_the_latest_surviving_append() {
        // Assigned, and nobody was told it was appended.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, Some("m"), &open(), 0).expect("assigned");
        let error = failure(retry(&mut oracle, 2, "m", 1, &open(), 0));
        assert!(error.contains("latest surviving"), "{error}");
        // Appended twice, a window apart. A retry is told of the second.
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, Some("m"), 0).expect("first");
        publish(&mut oracle, 2, 2, Some("m"), WINDOW).expect("second");
        let error = failure(retry(&mut oracle, 3, "m", 1, &open(), WINDOW));
        assert!(error.contains("latest surviving"), "{error}");
        retry(&mut oracle, 4, "m", 2, &open(), WINDOW).expect("the later one");
        // Assigned and committed, and the answer to its publisher never
        // arrived. The record is in the log, and a retry is told so.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, Some("m"), &open(), 0).expect("assigned");
        oracle
            .committed(key(0, 1), offset(1), 0)
            .expect("committed");
        retry(&mut oracle, 2, "m", 1, &open(), 0).expect("a duplicate of it");
        // And the ID is then taken for a window like any other.
        let error = failure(
            place(&mut oracle, 3, 1, 2, Some("m"), &open(), 1_000)
                .and_then(|()| oracle.committed(key(0, 1), offset(2), 1_000)),
        );
        assert!(error.contains("appended twice"), "{error}");
        // A commit cannot cover what no sequencer sent.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, None, &open(), 0).expect("assigned");
        let error = failure(oracle.committed(key(0, 1), offset(2), 0));
        assert!(error.contains("never assigned"), "{error}");
        // The publish that placed the record is told it was a duplicate:
        // of itself.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, Some("m"), &open(), 0).expect("assigned");
        oracle
            .committed(key(0, 1), offset(1), 0)
            .expect("committed");
        let error = failure(oracle.outcome(1, &ack(1, 1, true), &open(), 0));
        assert!(error.contains("its own record"), "{error}");
        // The only append of the ID was lost. Long after the hold a retry
        // must not be pointed into the gap.
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, None, 0).expect("kept");
        publish(&mut oracle, 2, 2, Some("m"), 0).expect("lost later");
        let tail = LossRange::unknown_tail(offset(2)).expect("tail");
        let recovered = ended(Phase::Recovered, 1, vec![tail], true);
        oracle.applied(&recovered, 10_000).expect("recovered");
        let later = 10_000 + WINDOW;
        let error = failure(retry(&mut oracle, 3, "m", 2, &recovered, later));
        assert!(error.contains("latest surviving"), "{error}");
    }

    #[test]
    fn an_end_and_a_declared_loss_never_change() {
        let mut oracle = Oracle::new(WINDOW);
        oracle
            .applied(&ended(Phase::Decided, 6, Vec::new(), false), 0)
            .expect("decided");
        let error = failure(oracle.applied(&ended(Phase::Decided, 5, Vec::new(), false), 1));
        assert!(error.contains("end changed"), "{error}");

        let hole = LossRange::bounded(OffsetRange::new(offset(3), offset(4)).expect("range"));
        // Declared with the end, gone at recovery.
        let mut oracle = Oracle::new(WINDOW);
        oracle
            .applied(&ended(Phase::Decided, 6, vec![hole], false), 0)
            .expect("decided with a loss");
        let error = failure(oracle.applied(&ended(Phase::Recovered, 6, Vec::new(), true), 1));
        assert!(error.contains("declared loss changed"), "{error}");
        // Released, gone afterwards.
        let mut oracle = Oracle::new(WINDOW);
        oracle
            .applied(&ended(Phase::Recovered, 6, vec![hole], true), 0)
            .expect("recovered with a loss");
        let error = failure(oracle.applied(&ended(Phase::Recovered, 6, Vec::new(), true), 1));
        assert!(error.contains("declared loss changed"), "{error}");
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
        publish(&mut oracle, 1, 1, None, 0).expect("first");
        publish(&mut oracle, 2, 2, None, 1).expect("second");
        // The end is fixed at 1 with nothing declared lost after it.
        let error = failure(oracle.applied(&ended(Phase::Recovered, 1, Vec::new(), true), 2));
        assert!(error.contains("silently discarded"), "{error}");
        // With the tail declared lost the account balances.
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, None, 0).expect("first");
        publish(&mut oracle, 2, 2, None, 1).expect("second");
        let tail = LossRange::unknown_tail(offset(2)).expect("tail");
        oracle
            .applied(&ended(Phase::Recovered, 1, vec![tail], true), 2)
            .expect("declared");
    }

    #[test]
    fn a_committed_record_is_kept_or_declared_lost_whoever_was_told() {
        // Two records are committed and nobody hears of the second. The
        // end is fixed below it with nothing declared lost.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, None, &open(), 0).expect("assigned");
        place(&mut oracle, 2, 1, 2, None, &open(), 0).expect("assigned");
        oracle
            .committed(key(0, 1), offset(2), 1)
            .expect("committed");
        let error = failure(oracle.applied(&ended(Phase::Recovered, 1, Vec::new(), true), 2));
        assert!(error.contains("silently discarded"), "{error}");
        // With the tail declared lost the account balances.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, None, &open(), 0).expect("assigned");
        place(&mut oracle, 2, 1, 2, None, &open(), 0).expect("assigned");
        oracle
            .committed(key(0, 1), offset(2), 1)
            .expect("committed");
        let tail = LossRange::unknown_tail(offset(2)).expect("tail");
        oracle
            .applied(&ended(Phase::Recovered, 1, vec![tail], true), 2)
            .expect("declared");
        // The commit is seen only after the end was fixed.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, None, &open(), 0).expect("assigned");
        place(&mut oracle, 2, 1, 2, None, &open(), 0).expect("assigned");
        oracle
            .applied(&ended(Phase::Decided, 1, Vec::new(), false), 1)
            .expect("decided");
        let error = failure(oracle.committed(key(0, 1), offset(2), 2));
        assert!(error.contains("silently discarded"), "{error}");
        // A record that was only sent to be stored may be dropped.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, None, &open(), 0).expect("assigned");
        place(&mut oracle, 2, 1, 2, None, &open(), 0).expect("assigned");
        oracle
            .applied(&ended(Phase::Recovered, 1, Vec::new(), false), 1)
            .expect("the second never counted");
    }

    #[test]
    fn a_refused_publish_is_nowhere_in_the_log() {
        let shard = key(0, 1);
        let refused = Err(PublishError::ShardUnavailable);
        // Refused after its record went to the members.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, None, &open(), 0).expect("assigned");
        let error = failure(oracle.outcome(1, &refused, &open(), 0));
        assert!(error.contains("was refused after"), "{error}");
        // Refused first and sent to the members afterwards.
        let mut oracle = Oracle::new(WINDOW);
        oracle.invoke(1, shard.shard, &sent(body(1, 1), None));
        oracle.outcome(1, &refused, &open(), 0).expect("a refusal");
        let error = failure(oracle.assigned(shard, &record(1, 1, None), &open(), 0));
        assert!(error.contains("refused publish was sent"), "{error}");
        // An unknown outcome claims nothing either way.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, None, &open(), 0).expect("assigned");
        oracle
            .outcome(1, &Err(PublishError::UnknownOutcome), &open(), 0)
            .expect("unknown");
    }

    #[test]
    fn no_message_id_is_appended_inside_the_hold_after_a_loss() {
        let tail = LossRange::unknown_tail(offset(3)).expect("tail");
        let recovered = ended(Phase::Recovered, 2, vec![tail], true);
        // The loss is released at 10 s. A fresh ID a second later would be
        // appended at once: every epoch is recovered, there is no
        // duplicate, and still nothing is known of the IDs that were lost.
        // The record alone shows it, whatever becomes of the reply.
        let mut oracle = Oracle::new(WINDOW);
        oracle.applied(&recovered, 10_000).expect("recovered");
        let error = failure(place(&mut oracle, 1, 2, 1, Some("m"), &recovered, 11_000));
        assert!(error.contains("inside the hold"), "{error}");
        // A record without an ID is not held back.
        place(&mut oracle, 2, 2, 2, None, &recovered, 11_000).expect("no ID");
        // Once the window has run out an ID may be appended.
        let mut oracle = Oracle::new(WINDOW);
        oracle.applied(&recovered, 10_000).expect("recovered");
        let later = 10_000 + WINDOW;
        place(&mut oracle, 1, 2, 1, Some("m"), &recovered, later).expect("after the hold");
        oracle
            .outcome(1, &ack(2, 1, false), &recovered, later)
            .expect("acknowledged");
    }

    #[test]
    fn a_hold_after_a_loss_is_as_long_as_the_window_of_what_was_lost_since() {
        // The first epoch had the long window, and lost something long ago.
        // The second one has a short window and loses something now.
        let tail = LossRange::unknown_tail(offset(3)).expect("tail");
        let first = ended(Phase::Recovered, 2, vec![tail], true);
        let mut second = RegistryView::clone(&first);
        second.applied = Slot(20);
        let shard = Arc::make_mut(&mut second.shards[0]);
        let mut lost = EpochView::clone(&shard.epochs[1]);
        (lost.phase, lost.dedup_window_ms) = (Phase::Recovered, 10_000);
        (lost.stopped, lost.superseded) = (true, Some(Slot(18)));
        lost.decision.clone_from(&shard.epochs[0].decision);
        lost.committed_prefix = shard.epochs[0].committed_prefix;
        let mut open = EpochView::clone(&shard.epochs[1]);
        open.key = key(0, 3);
        shard.epochs = vec![Arc::clone(&shard.epochs[0]), Arc::new(lost), Arc::new(open)];
        shard.current = Some(key(0, 3));
        let now = 10_000 + 2 * WINDOW;
        let known = || {
            let mut oracle = Oracle::new(WINDOW);
            oracle.applied(&first, 10_000).expect("recovered");
            oracle.applied(&second, now).expect("recovered as well");
            oracle
        };
        let error = failure(place(
            &mut known(),
            1,
            3,
            1,
            Some("m"),
            &second,
            now + 9_999,
        ));
        assert!(error.contains("inside the hold"), "{error}");
        place(&mut known(), 1, 3, 1, Some("m"), &second, now + 10_000).expect("after the hold");
    }

    fn data(epoch: u32, offset: u64) -> ReadItem {
        ReadItem::Record(record(epoch, offset, None))
    }

    fn gap(next_after: Cursor) -> ReadItem {
        ReadItem::Gap(Gap {
            kind: GapKind::Loss,
            next_after,
            reason: None,
        })
    }

    // `first` records sent to be stored in epoch 1 and `second` in epoch 2,
    // all of one queue.
    fn filled(first: u64, second: u64) -> Oracle {
        let mut oracle = Oracle::new(WINDOW);
        oracle.applied(&open(), 0).expect("the first state");
        let mut token = 100;
        for (epoch, count) in [(1, first), (2, second)] {
            for offset in 1..=count {
                token += 1;
                place(&mut oracle, token, epoch, offset, None, &open(), 0).expect("assigned");
            }
        }
        oracle
    }

    // A batch whose watermark stands right after its last item.
    fn batch(items: Vec<ReadItem>) -> ReadBatch {
        let next_after = match items.last() {
            Some(ReadItem::Record(record)) => record.position().cursor(),
            Some(ReadItem::Gap(gap)) => gap.next_after,
            None => Cursor::GenerationStart(key(0, 1).generation),
        };
        ReadBatch { items, next_after }
    }

    fn marked(items: Vec<ReadItem>, next_after: Cursor) -> ReadBatch {
        ReadBatch { items, next_after }
    }

    #[test]
    fn a_read_is_a_prefix_of_what_is_released() {
        let oracle = filled(6, 2);
        let orders = queue("orders");
        let hole = LossRange::bounded(OffsetRange::new(offset(3), offset(4)).expect("range"));
        let state = ended(Phase::Recovered, 6, vec![hole], true);
        let shard = &state.shards[0];
        let full = vec![
            data(1, 1),
            data(1, 2),
            gap(at(1, 4).cursor()),
            data(1, 5),
            data(1, 6),
            data(2, 1),
            data(2, 2),
        ];
        oracle
            .read(
                shard,
                &orders,
                Began::under(shard, ReadStart::Oldest),
                offset(2),
                &batch(full.clone()),
                true,
            )
            .expect("the whole released log");
        oracle
            .read(
                shard,
                &orders,
                Began::under(shard, ReadStart::Oldest),
                offset(2),
                &batch(full[..3].to_vec()),
                false,
            )
            .expect("a full batch may stop anywhere");
        // Stopping early while claiming there is no more.
        let short = batch(full[..3].to_vec());
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            offset(2),
            &short,
            true,
        ));
        assert!(error.contains("before the release tip"), "{error}");
        // The lost records read through with no gap.
        let through = batch(vec![data(1, 1), data(1, 2), data(1, 3)]);
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            offset(2),
            &through,
            false,
        ));
        assert!(error.contains("skipped or reordered"), "{error}");
        // The gap left out.
        let skipped = batch(vec![data(1, 1), data(1, 2), data(1, 5)]);
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            offset(2),
            &skipped,
            false,
        ));
        assert!(error.contains("skipped or reordered"), "{error}");
    }

    #[test]
    fn a_read_never_passes_an_end_that_is_not_recovered() {
        let oracle = filled(6, 2);
        let orders = queue("orders");
        // Decided through 6 with commit proven through 6, not recovered:
        // epoch 2 is not released, whatever its commit.
        let state = ended(Phase::Decided, 6, Vec::new(), false);
        let shard = &state.shards[0];
        let old: Vec<ReadItem> = (1..=6).map(|offset| data(1, offset)).collect();
        oracle
            .read(
                shard,
                &orders,
                Began::under(shard, ReadStart::Oldest),
                offset(2),
                &batch(old.clone()),
                true,
            )
            .expect("through the proven commit");
        let mut past = old;
        past.push(data(2, 1));
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            offset(2),
            &batch(past),
            false,
        ));
        assert!(error.contains("passed an unresolved end"), "{error}");
    }

    #[test]
    fn a_read_delivers_what_was_sent_and_an_ack_is_within_the_commit() {
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, None, 0).expect("first");
        publish(&mut oracle, 2, 2, None, 1).expect("second");
        let state = open();
        let shard = &state.shards[0];
        let orders = queue("orders");
        // Another record at an assigned position.
        let forged = ReadItem::Record(carrying(1, 1, None, body(1, 9)));
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            offset(2),
            &batch(vec![forged]),
            false,
        ));
        assert!(error.contains("nobody sent"), "{error}");
        // Both were acknowledged, and the commit covers only one.
        let one = batch(vec![data(1, 1)]);
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            offset(1),
            &one,
            true,
        ));
        assert!(error.contains("past the commit"), "{error}");
    }

    #[test]
    fn a_watermark_covers_what_was_delivered_and_passes_nothing_owed() {
        let oracle = filled(6, 2);
        let orders = queue("orders");
        let state = ended(Phase::Recovered, 6, Vec::new(), false);
        let shard = &state.shards[0];
        // A full batch of one item may stop after it.
        let honest = marked(vec![data(1, 1)], at(1, 1).cursor());
        oracle
            .read(
                shard,
                &orders,
                Began::under(shard, ReadStart::Oldest),
                offset(2),
                &honest,
                false,
            )
            .expect("stands after its last item");
        // One record delivered and the watermark after the second: the
        // next read would never see it.
        let skipping = marked(vec![data(1, 1)], at(1, 2).cursor());
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            offset(2),
            &skipping,
            false,
        ));
        assert!(error.contains("passes"), "{error}");
        // A watermark before the item delivered: the next read repeats it.
        let repeating = marked(vec![data(1, 1), data(1, 2)], at(1, 1).cursor());
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            offset(2),
            &repeating,
            false,
        ));
        assert!(error.contains("behind the last item"), "{error}");
    }

    #[test]
    fn a_read_that_ended_for_want_of_more_has_seen_everything() {
        let oracle = filled(2, 2);
        let state = ended(Phase::Recovered, 2, Vec::new(), true);
        let shard = &state.shards[0];
        let none = queue("nothing-here");
        // Every record is of another queue. The next read must not go
        // over them again.
        let seen = marked(Vec::new(), at(2, 2).cursor());
        oracle
            .read(
                shard,
                &none,
                Began::under(shard, ReadStart::Oldest),
                offset(2),
                &seen,
                true,
            )
            .expect("nothing to deliver, and all of it seen");
        let short = marked(Vec::new(), at(2, 1).cursor());
        let error = failure(oracle.read(
            shard,
            &none,
            Began::under(shard, ReadStart::Oldest),
            offset(2),
            &short,
            true,
        ));
        assert!(error.contains("stops short"), "{error}");
        oracle
            .read(
                shard,
                &none,
                Began::under(shard, ReadStart::Oldest),
                offset(2),
                &short,
                false,
            )
            .expect("a node that may know less");
        // Nothing in the open epoch yet: the end of the one before is as
        // far as there is to see.
        let seen = marked(Vec::new(), at(1, 2).cursor());
        oracle
            .read(
                shard,
                &none,
                Began::under(shard, ReadStart::Oldest),
                Offset::ZERO,
                &seen,
                true,
            )
            .expect("the end of the epoch before");
        let start = Cursor::GenerationStart(key(0, 1).generation);
        let error = failure(oracle.read(
            shard,
            &none,
            Began::under(shard, ReadStart::Oldest),
            Offset::ZERO,
            &marked(Vec::new(), start),
            true,
        ));
        assert!(error.contains("stops short"), "{error}");
        // A start of a generation that the shard never had.
        let nowhere = Cursor::GenerationStart(autobus_core::id::GenerationId([0xee; 16]));
        let error = failure(oracle.read(
            shard,
            &none,
            Began::under(shard, ReadStart::Oldest),
            offset(2),
            &marked(Vec::new(), nowhere),
            false,
        ));
        assert!(error.contains("names a generation"), "{error}");
    }

    #[test]
    fn a_sequencer_answers_for_what_it_took_before_its_epoch_was_closed() {
        // A record of epoch 1 with an ID, committed. The epoch is closed
        // and not recovered, and epoch 2 is open.
        let mut oracle = Oracle::new(WINDOW);
        place(&mut oracle, 1, 1, 1, Some("m"), &open(), 0).expect("assigned");
        oracle
            .committed(key(0, 1), offset(1), 0)
            .expect("committed");
        let closing = ended(Phase::Decided, 1, Vec::new(), false);
        let said = ack(1, 1, true).expect("an answer");
        // The old sequencer says it to a retry that had joined the record.
        oracle
            .duplicate(key(0, 1), &said, &closing, 1_000)
            .expect("its own log");
        // The new one cannot know what the epoch before it holds.
        let error = failure(oracle.duplicate(key(0, 2), &said, &closing, 1_000));
        assert!(error.contains("during recovery"), "{error}");
        // And the old one knows nothing of what came after it.
        let recovered = ended(Phase::Recovered, 1, Vec::new(), false);
        place(&mut oracle, 2, 2, 1, Some("n"), &recovered, 0).expect("assigned");
        oracle
            .committed(key(0, 2), offset(1), 0)
            .expect("committed");
        let later = ack(2, 1, true).expect("an answer");
        let error = failure(oracle.duplicate(key(0, 1), &later, &closing, 1_000));
        assert!(error.contains("of a closed epoch"), "{error}");
    }

    #[test]
    fn a_node_that_has_yet_to_hear_of_a_loss_knows_of_no_hold() {
        // Offset 2 of epoch 1 is lost, and the hold begins. A retry of the
        // ID at offset 1 is answered by a sequencer whose node applied the
        // loss, and by one whose node has not.
        let mut oracle = Oracle::new(WINDOW);
        publish(&mut oracle, 1, 1, Some("m"), 0).expect("kept");
        let tail = LossRange::unknown_tail(offset(2)).expect("tail");
        let recovered = ended(Phase::Recovered, 1, vec![tail], true);
        oracle.applied(&recovered, 10_000).expect("recovered");
        assert!(open().applied < recovered.applied);
        let error = failure(retry(&mut oracle, 2, "m", 1, &recovered, 11_000));
        assert!(error.contains("inside the hold"), "{error}");
        retry(&mut oracle, 3, "m", 1, &open(), 11_000).expect("as far as that node knew");
    }

    #[test]
    fn a_watermark_is_a_cursor_a_read_can_resume_from() {
        // Epoch 1 recovered through its only record with nothing lost, and
        // epoch 2 open and empty.
        let oracle = filled(1, 0);
        let orders = queue("orders");
        let state = ended(Phase::Recovered, 1, Vec::new(), false);
        let shard = &state.shards[0];
        let whole = vec![data(1, 1)];
        oracle
            .read(
                shard,
                &orders,
                Began::under(shard, ReadStart::Oldest),
                Offset::ZERO,
                &batch(whole.clone()),
                true,
            )
            .expect("the whole log");
        // Each of these sorts between the record and the tip, and the next
        // read would be refused it.
        let end = Cursor::EpochEnd {
            generation: key(0, 1).generation,
            epoch: key(0, 1).epoch,
        };
        let no_tail = marked(whole.clone(), end);
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            Offset::ZERO,
            &no_tail,
            true,
        ));
        assert!(error.contains("no released lost tail"), "{error}");
        let beyond = marked(whole.clone(), at(1, 2).cursor());
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            Offset::ZERO,
            &beyond,
            true,
        ));
        assert!(
            error.contains("not a position of the released log"),
            "{error}"
        );
        // Past the commit of the open epoch.
        let ahead = marked(whole, at(2, 1).cursor());
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            Offset::ZERO,
            &ahead,
            true,
        ));
        assert!(
            error.contains("not a position of the released log"),
            "{error}"
        );
    }

    #[test]
    fn a_read_of_the_tail_that_waited_can_name_where_the_tail_was() {
        // All that was left of three records is the first.
        let mut oracle = filled(3, 0);
        oracle
            .committed(key(0, 1), offset(3), 0)
            .expect("all three");
        let orders = queue("orders");
        let state = ended(
            Phase::Recovered,
            1,
            vec![LossRange::unknown_tail(offset(2)).expect("a tail")],
            true,
        );
        let shard = &state.shards[0];
        let read = |start, items, through| {
            let batch = marked(items, at(1, through).cursor());
            let began = Began::under(shard, start);
            oracle.read(shard, &orders, began, Offset::ZERO, &batch, false)
        };
        read(ReadStart::Tail, Vec::new(), 3).expect("the tail when it began");
        for (start, items, through) in [
            // Nobody ever came so far.
            (ReadStart::Tail, Vec::new(), 4),
            // One that began at the front knows where that was.
            (ReadStart::Oldest, vec![data(1, 1)], 3),
            // One that got something has gone on from there.
            (ReadStart::Tail, vec![data(1, 1)], 3),
        ] {
            let error = failure(read(start, items, through));
            assert!(
                error.contains("not a position of the released log"),
                "{error}"
            );
        }
    }

    #[test]
    fn a_gap_says_what_kind_it_is() {
        let oracle = filled(6, 2);
        let orders = queue("orders");
        let hole = LossRange::bounded(OffsetRange::new(offset(3), offset(4)).expect("range"));
        let state = ended(Phase::Recovered, 6, vec![hole], true);
        let shard = &state.shards[0];
        let trimmed = ReadItem::Gap(Gap {
            kind: GapKind::Trimmed,
            next_after: at(1, 4).cursor(),
            reason: None,
        });
        let items = vec![data(1, 1), data(1, 2), trimmed];
        let error = failure(oracle.read(
            shard,
            &orders,
            Began::under(shard, ReadStart::Oldest),
            offset(2),
            &batch(items),
            false,
        ));
        assert!(error.contains("a trim that never was"), "{error}");
    }

    // The default retention, in milliseconds.
    const RETENTION: u64 = 72 * 3_600_000;

    // `state` at slot `applied`, once what it retains begins after `floor`
    // of its `epoch`, and what is trimmed ends at `trim`.
    fn floored(
        state: &RegistryView,
        applied: u64,
        epoch: usize,
        floor: u64,
        trim: Position,
    ) -> Arc<RegistryView> {
        let mut state = state.clone();
        state.applied = Slot(applied);
        let mut shard = (*state.shards[0]).clone();
        shard.epochs.drain(..epoch - 1);
        let mut first = (*shard.epochs[0]).clone();
        first.floor = offset(floor);
        shard.epochs[0] = Arc::new(first);
        shard.trim = Some(trim.cursor());
        shard.trim_ms = BASE + 6;
        state.shards[0] = Arc::new(shard);
        Arc::new(state)
    }

    // Three records of epoch 1 are committed after 1 s and three after 5 s,
    // two of epoch 2 after 7 s, and epoch 1 is recovered after 9 s.
    fn aged() -> (Oracle, Arc<RegistryView>) {
        let mut oracle = filled(6, 2);
        oracle.applied(&open(), 0).expect("the first state");
        let first = key(0, 1);
        oracle.committed(first, offset(3), 1_000).expect("commit");
        oracle.committed(first, offset(6), 5_000).expect("commit");
        let closing = ended(Phase::Decided, 6, Vec::new(), true);
        oracle.applied(&closing, 6_000).expect("superseded");
        let second = key(0, 2);
        oracle.committed(second, offset(2), 7_000).expect("commit");
        let mut state = (*ended(Phase::Recovered, 6, Vec::new(), true)).clone();
        state.applied = Slot(14);
        oracle.applied(&state, 9_000).expect("recovered");
        (oracle, Arc::new(state))
    }

    #[test]
    fn a_record_is_trimmed_only_after_it_could_be_read_for_the_retention() {
        for (epoch, floor, trim, since) in [
            (1, 1, at(1, 1), 1_000),
            (1, 3, at(1, 3), 1_000),
            (1, 4, at(1, 4), 5_000),
            (1, 6, at(1, 6), 5_000),
            // An epoch goes as a whole once nothing can be added to it, and
            // what was committed behind it was hidden until then.
            (2, 0, at(1, 6), 9_000),
            (2, 1, at(2, 1), 9_000),
        ] {
            let judged = |now_ms| {
                let (mut oracle, state) = aged();
                oracle.applied(&floored(&state, 15, epoch, floor, trim), now_ms)
            };
            assert_eq!(judged(since + RETENTION), Ok(()), "{trim}");
            let error = failure(judged(since + RETENTION - 1));
            assert!(error.contains("is trimmed"), "{trim}: {error}");
        }
        // Nor before the longest window of a message ID is over for certain.
        let over = window_over_ms(RETENTION + 50);
        let judged = |now_ms| {
            let (mut oracle, state) = aged();
            oracle.window_ms = RETENTION + 50;
            oracle.applied(&floored(&state, 15, 1, 3, at(1, 3)), now_ms)
        };
        assert_eq!(judged(1_000 + over), Ok(()));
        assert!(judged(999 + over).is_err());
    }

    #[test]
    fn a_mark_is_never_older_than_what_it_covers_was_readable_for() {
        for (through, since) in [
            (at(1, 1), 1_000),
            (at(1, 3), 1_000),
            (at(1, 4), 5_000),
            (at(1, 6), 5_000),
            // It covers all before it as well, and that was not whole earlier.
            (at(2, 1), 9_000),
        ] {
            let judged = |early_ms: u64| {
                let (mut oracle, state) = aged();
                let mut state = (*state).clone();
                state.applied = Slot(15);
                state.time_ms = 50_000;
                let shard = Arc::make_mut(&mut state.shards[0]);
                shard.marks.push(Mark {
                    through: LogPoint {
                        generation: through.generation(),
                        epoch: through.epoch(),
                        offset: through.offset(),
                    },
                    since_ms: Some(40_000 - early_ms),
                    newest_ms: BASE + 6,
                });
                oracle.applied(&state, since + 10_000)
            };
            assert_eq!(judged(0), Ok(()), "{through}");
            let error = failure(judged(1));
            assert!(error.contains("a mark through"), "{through}: {error}");
        }
    }

    #[test]
    fn a_floor_never_falls_and_says_where_it_is() {
        let late = 9_000 + RETENTION;
        let (mut oracle, state) = aged();
        let high = floored(&state, 15, 1, 5, at(1, 5));
        oracle.applied(&high, late).expect("a floor");
        // A node that is behind shows an earlier state.
        oracle.applied(&state, late).expect("an earlier state");
        let error = failure(oracle.applied(&floored(&state, 16, 1, 4, at(1, 4)), late));
        assert!(error.contains("fell from"), "{error}");

        // An epoch cannot go that is not recovered, whatever its age.
        let mut oracle = filled(6, 2);
        let decided = ended(Phase::Decided, 6, Vec::new(), true);
        oracle.applied(&decided, 0).expect("decided");
        let gone = floored(&decided, 15, 2, 0, at(1, 6));
        let error = failure(oracle.applied(&gone, late));
        assert!(error.contains("not recovered"), "{error}");

        // The state names another end than what is trimmed had.
        for (epoch, floor, told) in [(1, 5, at(1, 4)), (2, 0, at(1, 5)), (2, 1, at(1, 6))] {
            let (mut oracle, state) = aged();
            let state = floored(&state, 15, epoch, floor, told);
            let error = failure(oracle.applied(&state, late));
            assert!(error.contains("its state says"), "{error}");
        }
    }

    #[test]
    fn a_state_names_the_newest_timestamp_that_is_trimmed() {
        let late = 9_000 + RETENTION;
        let of = |state: &RegistryView, applied, floor, newest| {
            let mut state = (*floored(state, applied, 1, floor, at(1, floor))).clone();
            let mut shard = (*state.shards[0]).clone();
            shard.trim_ms = BASE + newest;
            state.shards[0] = Arc::new(shard);
            state
        };
        // It can be more than the newest there was, and not less.
        for (newest, ok) in [(3, true), (900, true), (2, false)] {
            let (mut oracle, state) = aged();
            let judged = oracle.applied(&of(&state, 15, 3, newest), late);
            assert_eq!(judged.is_ok(), ok, "{judged:?}");
        }
        let (mut oracle, state) = aged();
        oracle.applied(&of(&state, 15, 3, 9), late).expect("floor");
        let error = failure(oracle.applied(&of(&state, 16, 4, 8), late));
        assert!(error.contains("fell from"), "{error}");
        oracle.applied(&of(&state, 17, 5, 9), late).expect("floor");
        // The end of a trimmed epoch counts as much as what is below a floor.
        let (mut oracle, state) = aged();
        let mut gone = (*floored(&state, 15, 2, 0, at(1, 6))).clone();
        let mut shard = (*gone.shards[0]).clone();
        shard.trim_ms = BASE + 5;
        gone.shards[0] = Arc::new(shard);
        let error = failure(oracle.applied(&gone, late));
        assert!(error.contains("at the latest"), "{error}");
    }

    #[test]
    fn a_read_by_time_is_owed_what_is_not_older_and_word_of_what_is_gone() {
        let late = 9_000 + RETENTION;
        let (mut oracle, state) = aged();
        let state = floored(&state, 15, 1, 3, at(1, 3));
        oracle.applied(&state, late).expect("a floor");
        let orders = queue("orders");
        let judged = |since: u64, items: Vec<ReadItem>| {
            let start = ReadStart::Time(BASE + since);
            let (shard, batch) = (&state.shards[0], batch(items));
            let began = Began::under(shard, start);
            oracle.read(shard, &orders, began, offset(2), &batch, true)
        };
        let told = ReadItem::Gap(Gap {
            kind: GapKind::Trimmed,
            next_after: at(1, 3).cursor(),
            reason: None,
        });
        let rest = |from: u64| {
            let first = (from..=6).map(|offset| data(1, offset));
            first.chain([data(2, 1), data(2, 2)]).collect::<Vec<_>>()
        };
        let with_gap = |from: u64| {
            let gap = [told.clone()].into_iter();
            gap.chain(rest(from)).collect::<Vec<_>>()
        };
        // Nothing that is gone was as late as 4. The state knows only that
        // nothing was later than offset 6, and goes by that.
        for since in [0, 1, 3, 4] {
            assert_eq!(judged(since, with_gap(4)), Ok(()));
            let error = failure(judged(since, rest(4)));
            assert!(error.contains("was not told"), "{since}: {error}");
        }
        let error = failure(judged(7, vec![told.clone()]));
        assert!(error.contains("of a trim of"), "{error}");
        // What follows the first is owed whatever its timestamp, and what
        // comes before it is not delivered.
        assert_eq!(judged(5, with_gap(5)), Ok(()));
        let error = failure(judged(5, with_gap(4)));
        assert!(error.contains("began at"), "{error}");
        assert!(judged(5, with_gap(6)).is_err());
        assert!(judged(5, vec![told.clone(), data(1, 5), data(1, 6)]).is_err());
        // Nobody published that late.
        let nothing = marked(Vec::new(), at(2, 2).cursor());
        let start = ReadStart::Time(BASE + 7);
        let shard = &state.shards[0];
        let began = Began::under(shard, start);
        let judged = oracle.read(shard, &orders, began, offset(2), &nothing, true);
        assert_eq!(judged, Ok(()));
    }

    #[test]
    fn a_read_that_misses_what_is_trimmed_says_so() {
        let late = 9_000 + RETENTION;
        let orders = queue("orders");
        let all = |items: &[ReadItem]| {
            let mut items = items.to_vec();
            items.extend([data(1, 4), data(1, 5), data(1, 6), data(2, 1), data(2, 2)]);
            batch(items)
        };
        let gap = |through: Position| {
            ReadItem::Gap(Gap {
                kind: GapKind::Trimmed,
                next_after: through.cursor(),
                reason: None,
            })
        };
        // The floor was at `began` of the first epoch then, and is at 3 now.
        let judged = |from: Option<Position>, began: u64, batch: &ReadBatch| {
            let (mut oracle, state) = aged();
            for (applied, trim) in [(15, 2), (16, 3)] {
                let state = floored(&state, applied, 1, trim, at(1, trim));
                oracle.applied(&state, late).expect("a floor");
            }
            let state = floored(&state, 16, 1, 3, at(1, 3));
            let start = from.map_or(ReadStart::Oldest, |at| ReadStart::After(at.cursor()));
            let trim = (began > 0).then(|| at(1, began).cursor());
            let trim_ms = 0;
            let began = Began {
                start,
                trim,
                trim_ms,
                room: usize::MAX,
            };
            oracle.read(&state.shards[0], &orders, began, offset(2), batch, true)
        };
        // The oldest there was when the read began, and the gap where the
        // floor passed the read or was above it from the start.
        let trimmed = gap(at(1, 3));
        for (from, began, before) in [
            (None, 3, vec![]),
            (None, 2, vec![data(1, 3)]),
            (None, 2, vec![trimmed.clone()]),
            (None, 0, vec![data(1, 1), trimmed.clone()]),
            (None, 0, vec![data(1, 1), gap(at(1, 2)), data(1, 3)]),
            (Some(at(1, 1)), 3, vec![trimmed.clone()]),
            (Some(at(1, 1)), 0, vec![gap(at(1, 2)), trimmed.clone()]),
            (Some(at(1, 2)), 2, vec![data(1, 3)]),
            (Some(at(1, 3)), 3, vec![]),
        ] {
            let judged = judged(from, began, &all(&before));
            assert_eq!(judged, Ok(()), "{from:?} {began} {before:?}");
        }
        for (from, began, before, why) in [
            (Some(at(1, 1)), 0, vec![], "skipped"),
            (Some(at(1, 1)), 3, vec![], "was not told"),
            (
                Some(at(1, 1)),
                3,
                vec![gap(at(1, 2)), data(1, 3)],
                "was not told",
            ),
            (None, 0, vec![data(1, 1)], "skipped"),
            (None, 0, vec![data(1, 2), data(1, 3)], "skipped"),
            // It cannot have what was gone before it began.
            (None, 2, vec![data(1, 2), data(1, 3)], "skipped"),
            (
                Some(at(1, 1)),
                0,
                vec![gap(at(1, 1))],
                "a trim that never was",
            ),
            (Some(at(1, 3)), 3, vec![trimmed.clone()], "it was past"),
            (None, 3, vec![trimmed.clone()], "it was past"),
            (None, 2, vec![data(1, 3), trimmed.clone()], "it was past"),
        ] {
            let error = failure(judged(from, began, &all(&before)));
            assert!(error.contains(why), "{from:?} {began} {before:?}: {error}");
        }
        // One that delivers nothing passes nothing in silence either.
        let nothing = marked(Vec::new(), at(2, 2).cursor());
        let error = failure(judged(Some(at(1, 1)), 0, &nothing));
        assert!(error.contains("stopped before"), "{error}");
        // Nor does it stay where it was: no copy is needed to say so.
        let error = failure(judged(
            Some(at(1, 1)),
            2,
            &marked(vec![], at(1, 1).cursor()),
        ));
        assert!(error.contains("was not told"), "{error}");
    }

    // The generation after that of `generation()`. Its bytes order before
    // those, and that means nothing.
    const NEXT: GenerationId = GenerationId([0x05; 16]);

    fn next(offset: u64) -> Cursor {
        let epoch = key(0, 1).epoch;
        let position = Position::new(NEXT, epoch, Offset::new(offset).expect("an offset"));
        position.expect("a position").cursor()
    }

    // Sends the publish of the first epoch of the new generation at `offset`,
    // and has its record stored.
    fn place_next(
        oracle: &mut Oracle,
        offset: u64,
        msg_id: Option<&str>,
        view: &RegistryView,
        now_ms: u64,
    ) -> Result<(), String> {
        let key = EpochKey {
            generation: NEXT,
            ..key(0, 1)
        };
        let payload = Bytes::from(format!("next-{offset}"));
        oracle.invoke(900 + offset, key.shard, &sent(payload, msg_id));
        oracle.assigned(key, &next_record(offset, msg_id), view, now_ms)
    }

    fn next_record(offset: u64, msg_id: Option<&str>) -> Record {
        let Cursor::At { epoch, offset, .. } = next(offset) else {
            unreachable!("a cursor after a record");
        };
        Record::new(RecordFields {
            position: Position::new(NEXT, epoch, offset).expect("a position"),
            queue: queue("orders"),
            timestamp_ms: BASE + 100 + offset.get(),
            msg_id: msg_id.map(id),
            headers: Bytes::new(),
            payload: Bytes::from(format!("next-{}", offset.get())),
        })
    }

    // Two epochs of the old generation, the first with an end at 3 and the
    // second as given, and one of the new generation if that has begun.
    fn after(applied: u64, second: EpochView, begun: bool) -> Arc<RegistryView> {
        let seq = incarnation(1, 5);
        let mut state = (*ended(Phase::Recovered, 3, Vec::new(), true)).clone();
        state.applied = Slot(applied);
        let cluster = Arc::make_mut(&mut state.cluster);
        cluster.generations.push(NEXT);
        cluster.begins.push(Slot(15));
        let shard = Arc::make_mut(&mut state.shards[0]);
        shard.epochs[1] = Arc::new(second);
        shard.current = None;
        if begun {
            let mut open = epoch_view(1, seq, &[seq], 16, Phase::Open);
            open.key.generation = NEXT;
            shard.current = Some(open.key);
            shard.epochs.push(Arc::new(open));
        }
        Arc::new(state)
    }

    // The second epoch of the old generation as the new one ends it: nobody
    // that is left knows of a commit past `end`.
    fn cut(phase: Phase, end: u64, losses: Vec<LossRange>) -> EpochView {
        let seq = incarnation(1, 5);
        let mut second = epoch_view(2, seq, &[seq], 9, phase);
        second.stopped = true;
        second.decision = Some(Decision {
            decided_at: Slot(16),
            version: 0,
            end: offset(end),
            losses,
            sources: Vec::new(),
            retained_bytes: Some(0),
        });
        second
    }

    fn unknown_from(first: u64) -> LossRange {
        LossRange::unknown_tail(offset(first)).expect("a loss")
    }

    // Three records of epoch 1 and two of epoch 2 are acknowledged by slot 14.
    // Later epoch 2 ends at 2, and one more is acknowledged in epoch 3. Then
    // the voters are gone, and slot 14 is all that is left.
    fn struck() -> Oracle {
        struck_with(None)
    }

    // The last state of the old generation, which nobody that is left knows of.
    fn last() -> Arc<RegistryView> {
        let seq = incarnation(1, 5);
        let first = ended(Phase::Recovered, 3, Vec::new(), true).shards[0].epochs[0].clone();
        let second = cut(Phase::Recovered, 2, Vec::new());
        let third = epoch_view(3, seq, &[seq], 18, Phase::Open);
        let mut lost = (*view(20, vec![(*first).clone(), second, third])).clone();
        lost.applied = Slot(20);
        Arc::new(lost)
    }

    // The same with a message ID for the last record that slot 14 knows of.
    fn struck_with(msg_id: Option<&str>) -> Oracle {
        let mut oracle = Oracle::new(WINDOW).keeping_states();
        oracle.applied(&open(), 0).expect("the first state");
        let mut token = 100;
        let mut told = |oracle: &mut Oracle, epoch, offset, view: &RegistryView| {
            token += 1;
            let msg_id = msg_id.filter(|_| (epoch, offset) == (2, 2));
            place(oracle, token, epoch, offset, msg_id, view, 1_000).expect("assigned");
            let outcome = oracle.outcome(token, &ack(epoch, offset, false), view, 1_000);
            outcome.expect("acknowledged");
        };
        (1..=3).for_each(|at| told(&mut oracle, 1, at, &open()));
        let mut state = (*ended(Phase::Recovered, 3, Vec::new(), true)).clone();
        state.applied = Slot(14);
        oracle.applied(&state, 2_000).expect("recovered");
        (1..=2).for_each(|at| told(&mut oracle, 2, at, &state));
        let lost = last();
        oracle.applied(&lost, 3_000).expect("the last state");
        told(&mut oracle, 3, 1, &lost);
        oracle
    }

    fn border() -> ReadItem {
        ReadItem::Gap(Gap {
            kind: GapKind::Loss,
            next_after: Cursor::GenerationStart(NEXT),
            reason: Some(GapReason::ClusterRecovery),
        })
    }

    #[test]
    fn a_new_generation_takes_nothing_for_committed_that_nobody_committed() {
        let seq = incarnation(1, 5);
        let begun = |through| {
            let mut epoch = epoch_view(2, seq, &[seq], 9, Phase::Closing);
            epoch.committed_prefix = offset(through);
            struck().begun_anew(Slot(14), &after(14, epoch, false), 10_000)
        };
        assert_eq!((begun(0), begun(1), begun(2)), (Ok(()), Ok(()), Ok(())));
        let error = failure(begun(3));
        assert!(error.contains("nobody committed it"), "{error}");
    }

    #[test]
    fn a_new_generation_begins_behind_a_gap_and_the_old_one_is_whole_or_said_not_to_be() {
        let orders = queue("orders");
        let mut oracle = struck();
        let seq = incarnation(1, 5);
        let closing = after(14, epoch_view(2, seq, &[seq], 9, Phase::Closing), false);
        oracle
            .begun_anew(Slot(14), &closing, 10_000)
            .expect("a new generation");
        // Nothing of the new one is to be seen while the old one has no end.
        let shard = &closing.shards[0];
        let judged = |oracle: &Oracle, shard: &ShardView, start, commit, batch: &ReadBatch| {
            let began = Began::under(shard, start);
            oracle.read(shard, &orders, began, offset(commit), batch, true)
        };
        let old = || (1..=3).map(|at| data(1, at));
        let some = batch(old().collect());
        assert_eq!(judged(&oracle, shard, ReadStart::Oldest, 0, &some), Ok(()));
        let early = batch(old().chain([border()]).collect());
        failure(judged(&oracle, shard, ReadStart::Oldest, 0, &early));

        // That epoch 2 was once ended at 2 was never decided. But both of its
        // records were acknowledged.
        let silent = after(16, cut(Phase::Recovered, 1, Vec::new()), true);
        let error = failure(oracle.applied(&silent, 11_000));
        assert!(error.contains("silently discarded"), "{error}");
        let mut oracle = struck();
        oracle.begun_anew(Slot(14), &closing, 10_000).expect("anew");
        let state = after(16, cut(Phase::Recovered, 1, vec![unknown_from(2)]), true);
        oracle.applied(&state, 11_000).expect("a loss that is told");
        place_next(&mut oracle, 1, None, &state, 11_000).expect("assigned");

        let shard = &state.shards[0];
        let end = Cursor::EpochEnd {
            generation: key(0, 2).generation,
            epoch: key(0, 2).epoch,
        };
        let new = || ReadItem::Record(next_record(1, None));
        let all: Vec<ReadItem> = old()
            .chain([data(2, 1), gap(end), border(), new()])
            .collect();
        let read = |start, items: Vec<ReadItem>| judged(&oracle, shard, start, 1, &batch(items));
        assert_eq!(read(ReadStart::Oldest, all.clone()), Ok(()));
        // Whoever stands in what was forgotten is told of the border as well.
        for from in [at(2, 2).cursor(), end, at(3, 1).cursor(), at(7, 9).cursor()] {
            let mut rest = vec![border(), new()];
            if from == at(2, 2).cursor() {
                rest.insert(0, gap(end));
            }
            assert_eq!(read(ReadStart::After(from), rest), Ok(()), "{from}");
        }
        let start = Cursor::GenerationStart(NEXT);
        assert_eq!(read(ReadStart::After(start), vec![new()]), Ok(()));
        // Each of them has to be there, and the border with its reason.
        for missing in 0..all.len() - 1 {
            let mut items = all.clone();
            items.remove(missing);
            let error = failure(read(ReadStart::Oldest, items));
            assert!(error.contains("skipped"), "{missing}: {error}");
        }
        let mut items = all.clone();
        items[5] = gap(start);
        let error = failure(read(ReadStart::Oldest, items));
        assert!(error.contains("with the reason"), "{error}");
        // What only the lost part of the history knew of does not come back.
        let mut items = all.clone();
        items.insert(5, data(3, 1));
        failure(read(ReadStart::Oldest, items));
    }

    #[test]
    fn no_message_id_is_taken_for_a_window_after_the_old_generation_is_whole() {
        let mut oracle = struck();
        let seq = incarnation(1, 5);
        let closing = after(14, epoch_view(2, seq, &[seq], 9, Phase::Closing), false);
        oracle.begun_anew(Slot(14), &closing, 10_000).expect("anew");
        let whole = after(16, cut(Phase::Recovered, 2, Vec::new()), true);
        // Nothing of what is known was lost, and all the same somebody can
        // have been told of an ID that nobody knows of any more.
        oracle.applied(&whole, 50_000).expect("whole again");
        let early = 50_000 + WINDOW - 1;
        let error = failure(place_next(&mut oracle, 1, Some("a"), &whole, early));
        assert!(error.contains("inside the hold"), "{error}");
        place_next(&mut oracle, 2, None, &whole, early).expect("without an ID");
        place_next(&mut oracle, 3, Some("b"), &whole, early + 1).expect("after the hold");
    }

    #[test]
    fn what_was_discarded_before_the_disaster_does_not_come_back() {
        let seq = incarnation(1, 5);
        let closing = after(14, epoch_view(2, seq, &[seq], 9, Phase::Closing), false);
        // Epoch 2 had an end at 2 by the time of the disaster.
        for (end, error) in [(2, None), (3, Some("is back up to"))] {
            let mut oracle = struck();
            oracle.begun_anew(Slot(14), &closing, 10_000).expect("anew");
            let state = after(16, cut(Phase::Decided, end, Vec::new()), true);
            let judged = oracle.applied(&state, 11_000);
            match error {
                None => assert_eq!(judged, Ok(())),
                Some(error) => assert!(failure(judged).contains(error)),
            }
        }
    }

    #[test]
    fn a_shard_that_was_idle_has_the_border_too() {
        let mut state = (*view(14, Vec::new())).clone();
        let mut oracle = Oracle::new(WINDOW).keeping_states();
        oracle.applied(&state, 0).expect("nothing yet");
        let cluster = Arc::make_mut(&mut state.cluster);
        cluster.generations.push(NEXT);
        cluster.begins.push(Slot(15));
        oracle.begun_anew(Slot(14), &state, 1_000).expect("anew");
        let shard = &state.shards[0];
        let judged = |items| {
            let began = Began::under(shard, ReadStart::Oldest);
            let batch = batch(items);
            oracle.read(shard, &queue("orders"), began, Offset::ZERO, &batch, true)
        };
        assert_eq!(judged(vec![border()]), Ok(()));
        let error = failure(judged(Vec::new()));
        assert!(error.contains("stopped before"), "{error}");
    }

    #[test]
    fn each_generation_says_how_far_it_was_trimmed() {
        let mut oracle = struck();
        let seq = incarnation(1, 5);
        let closing = after(14, epoch_view(2, seq, &[seq], 9, Phase::Closing), false);
        oracle.begun_anew(Slot(14), &closing, 10_000).expect("anew");
        let state = after(16, cut(Phase::Recovered, 2, Vec::new()), true);
        oracle.applied(&state, 11_000).expect("whole again");
        place_next(&mut oracle, 1, None, &state, 12_000).expect("assigned");
        let of_next = state.shards[0].current.expect("an epoch");
        oracle
            .committed(of_next, offset(1), 12_000)
            .expect("commit");
        let late = 12_000 + RETENTION;
        let trimmed = |earlier: Vec<Cursor>| {
            let mut state = (*state).clone();
            state.applied = Slot(17);
            let shard = Arc::make_mut(&mut state.shards[0]);
            shard.epochs.drain(..2);
            Arc::make_mut(&mut shard.epochs[0]).floor = offset(1);
            shard.earlier_trims = earlier;
            shard.trim = Some(next(1));
            shard.trim_ms = BASE + 101;
            state
        };
        let error = failure(oracle.applied(&trimmed(Vec::new()), late));
        assert!(error.contains("its state says"), "{error}");
        let told = trimmed(vec![at(2, 2).cursor()]);
        let mut oracle = struck();
        oracle.begun_anew(Slot(14), &closing, 10_000).expect("anew");
        oracle.applied(&state, 11_000).expect("whole again");
        place_next(&mut oracle, 1, None, &state, 12_000).expect("assigned");
        oracle
            .committed(of_next, offset(1), 12_000)
            .expect("commit");
        assert_eq!(oracle.applied(&told, late), Ok(()));
        // The border is behind what is trimmed as well.
        let shard = &told.shards[0];
        let began = Began::under(shard, ReadStart::Oldest);
        let none = marked(Vec::new(), next(1));
        let read = oracle.read(shard, &queue("orders"), began, offset(1), &none, true);
        assert_eq!(read, Ok(()));

        // Whoever comes from before is told of each of them.
        place_next(&mut oracle, 2, None, &told, late).expect("assigned");
        oracle.committed(of_next, offset(2), late).expect("commit");
        let trimmed = |next_after| {
            let kind = GapKind::Trimmed;
            let reason = None;
            ReadItem::Gap(Gap {
                kind,
                next_after,
                reason,
            })
        };
        let new = |at| ReadItem::Record(next_record(at, None));
        let all = [
            trimmed(at(2, 2).cursor()),
            border(),
            trimmed(next(1)),
            new(2),
        ];
        let read = |start, items: Vec<ReadItem>| {
            let began = Began::under(shard, start);
            let batch = batch(items);
            oracle.read(shard, &queue("orders"), began, offset(2), &batch, true)
        };
        let from = |cursor| ReadStart::After(cursor);
        let behind = from(at(1, 1).cursor());
        assert_eq!(read(behind, all.to_vec()), Ok(()));
        assert_eq!(read(ReadStart::Time(BASE), all.to_vec()), Ok(()));
        assert_eq!(read(from(at(2, 2).cursor()), all[1..].to_vec()), Ok(()));
        let start = Cursor::GenerationStart(NEXT);
        assert_eq!(read(from(start), all[2..].to_vec()), Ok(()));
        assert_eq!(read(from(next(1)), all[3..].to_vec()), Ok(()));
        for (missing, why) in [(0, "was not told"), (1, "skipped"), (2, "was not told")] {
            let mut items = all.to_vec();
            items.remove(missing);
            let error = failure(read(behind, items));
            assert!(error.contains(why), "{missing}: {error}");
        }
        // A search for a time tells the last of the gaps if it has room for no
        // more, and the next read goes on behind them.
        let search = |room, items: &[ReadItem], next_after| {
            let start = ReadStart::Time(BASE);
            let began = Began {
                room,
                ..Began::under(shard, start)
            };
            let batch = marked(items.to_vec(), next_after);
            oracle.read(shard, &queue("orders"), began, offset(2), &batch, false)
        };
        for room in 1..=3 {
            let last = &all[3 - room..3];
            assert_eq!(search(room, last, next(1)), Ok(()), "{room}");
            // With more room it is owed the others too.
            let judged = search(room + 1, last, next(1));
            assert_eq!(judged.is_ok(), room == 3, "{room}: {judged:?}");
        }
        // It cannot have gone past the last of them without a word, and not past
        // a record that is there.
        let error = failure(search(2, &all[..2], next(1)));
        assert!(error.contains("was not told"), "{error}");
        let error = failure(search(3, &all[..3], next(2)));
        assert!(error.contains("which was not delivered"), "{error}");
        // What was gone when it began it cannot have.
        let items = vec![border(), new(1), trimmed(next(1)), new(2)];
        failure(read(from(at(2, 2).cursor()), items));
    }

    #[test]
    fn nothing_is_committed_while_an_epoch_before_has_no_end() {
        let mut oracle = struck();
        let seq = incarnation(1, 5);
        let closing = epoch_view(2, seq, &[seq], 9, Phase::Closing);
        let anew = after(14, closing.clone(), false);
        oracle.begun_anew(Slot(14), &anew, 10_000).expect("anew");
        let state = after(16, closing, true);
        oracle.applied(&state, 11_000).expect("open");
        place_next(&mut oracle, 1, None, &state, 11_000).expect("it may be sent");
        let of_next = state.shards[0].current.expect("an epoch");
        let commit = |oracle: &mut Oracle| oracle.committed(of_next, offset(1), 12_000);
        assert!(failure(commit(&mut oracle)).contains("has no end"));
        let state = after(17, cut(Phase::Decided, 2, Vec::new()), true);
        oracle.applied(&state, 12_000).expect("an end");
        assert_eq!(commit(&mut oracle), Ok(()));
    }

    #[test]
    fn no_epoch_of_a_generation_that_is_over_is_open() {
        let mut oracle = struck();
        let seq = incarnation(1, 5);
        let open = after(14, epoch_view(2, seq, &[seq], 9, Phase::Open), false);
        let error = failure(oracle.begun_anew(Slot(14), &open, 10_000));
        assert!(error.contains("its generation is over"), "{error}");
    }

    #[test]
    fn a_duplicate_never_points_into_what_was_forgotten() {
        let mut oracle = struck_with(Some("k"));
        // The ID is taken once more, in an epoch that only the lost knew of.
        let later = 1_000 + WINDOW;
        place(&mut oracle, 300, 3, 2, Some("k"), &last(), later).expect("assigned");
        let outcome = oracle.outcome(300, &ack(3, 2, false), &last(), later);
        outcome.expect("acknowledged");
        let seq = incarnation(1, 5);
        let closing = after(14, epoch_view(2, seq, &[seq], 9, Phase::Closing), false);
        let now = later + 1_000;
        oracle.begun_anew(Slot(14), &closing, now).expect("anew");
        let whole = after(16, cut(Phase::Recovered, 2, Vec::new()), true);
        oracle.applied(&whole, now).expect("whole again");
        let by = whole.shards[0].current.expect("an epoch");
        let judged = |epoch| {
            let ack = ack(epoch, 2, true).expect("an ack");
            oracle.duplicate(by, &ack, &whole, now + WINDOW)
        };
        assert_eq!(judged(2), Ok(()));
        let error = failure(judged(3));
        assert!(error.contains("latest surviving"), "{error}");
    }

    #[test]
    fn a_hold_that_is_over_begins_anew_with_the_next_loss() {
        let mut oracle = struck();
        let seq = incarnation(1, 5);
        let closing = after(14, epoch_view(2, seq, &[seq], 9, Phase::Closing), false);
        oracle.begun_anew(Slot(14), &closing, 10_000).expect("anew");
        let whole = after(16, cut(Phase::Recovered, 2, Vec::new()), true);
        oracle.applied(&whole, 11_000).expect("whole again");
        let now = 11_000 + WINDOW;
        place_next(&mut oracle, 1, Some("a"), &whole, now).expect("after the hold");
        let by = whole.shards[0].current.expect("an epoch");
        oracle.committed(by, offset(1), now).expect("commit");
        let mut state = (*whole).clone();
        state.applied = Slot(50);
        let shard = Arc::make_mut(&mut state.shards[0]);
        let last = Arc::make_mut(&mut shard.epochs[2]);
        last.phase = Phase::Recovered;
        last.stopped = true;
        last.decision = cut(Phase::Recovered, 1, vec![unknown_from(2)]).decision;
        shard.current = None;
        oracle.applied(&state, now + 1).expect("a loss");
        let ack = PublishAck {
            shard: by.shard,
            position: next_record(1, None).position(),
            duplicate: true,
        };
        // The sequencer has yet to hear of the loss.
        assert_eq!(oracle.duplicate(by, &ack, &whole, now + 2), Ok(()));
        let error = failure(oracle.duplicate(by, &ack, &state, now + 2));
        assert!(error.contains("inside the hold"), "{error}");
    }

    #[test]
    fn nothing_goes_into_the_old_generation_after_a_success_in_the_new_one() {
        let mut oracle = struck();
        let seq = incarnation(1, 5);
        let closing = after(14, epoch_view(2, seq, &[seq], 9, Phase::Closing), false);
        oracle.begun_anew(Slot(14), &closing, 10_000).expect("anew");
        let state = after(16, cut(Phase::Decided, 2, Vec::new()), true);
        oracle.applied(&state, 11_000).expect("an end");
        place_next(&mut oracle, 1, None, &state, 11_000).expect("assigned");
        let ack = |position| {
            let shard = key(0, 1).shard;
            let duplicate = false;
            Ok(PublishAck {
                shard,
                position,
                duplicate,
            })
        };
        let first = ack(next_record(1, None).position());
        oracle.told(901, &first, 11_000).expect("acknowledged");
        place(&mut oracle, 300, 2, 3, None, &state, 12_000).expect("assigned");
        let error = failure(oracle.told(300, &ack(at(2, 3)), 12_000));
        assert!(error.contains("order inversion"), "{error}");
    }

    #[test]
    fn a_message_id_counts_for_the_window_of_the_epoch_that_takes_it() {
        for (window_ms, again) in [(WINDOW, false), (10_000, true)] {
            let mut oracle = Oracle::new(WINDOW);
            let mut state = (*open()).clone();
            let shard = Arc::make_mut(&mut state.shards[0]);
            Arc::make_mut(&mut shard.epochs[0]).dedup_window_ms = window_ms;
            oracle.applied(&state, 0).expect("a state");
            publish(&mut oracle, 1, 1, Some("m"), 0).expect("first");
            let second = publish(&mut oracle, 2, 2, Some("m"), 10_000);
            assert_eq!(second.is_ok(), again, "{second:?}");
        }
    }
}
