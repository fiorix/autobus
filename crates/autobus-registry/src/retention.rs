//! Deterministic apply: what was readable for long enough is trimmed.
//!
//! A sequencer tells how far its epoch is committed, and a mark notes it.
//! The first tick after a mark starts its age. Once it is old enough, a
//! later tick raises the floor of the shard to it. No clock but the
//! registry's has a part in that, so nobody's word about time can trim a
//! record early.

use std::collections::BTreeMap;
use std::iter;
use std::sync::Arc;

use autobus_core::id::{EpochKey, Incarnation, Offset};
use autobus_core::position::{Cursor, LogPoint};
use autobus_core::registry::{Applied, Mark, Outcome, Phase, Rejected, Release};

use crate::apply::Changes;
use crate::state::{Cluster, EpochState, Shard, State};

impl State {
    /// Marks what `from` has committed, wherever that can be marked now.
    pub(crate) fn released(
        &mut self,
        from: Incarnation,
        commits: &[Release],
        changes: &mut Changes,
    ) -> Outcome {
        if commits.is_empty() {
            return Err(Rejected::Invalid);
        }
        let mut committed: BTreeMap<EpochKey, (Offset, u64)> = BTreeMap::new();
        for release in commits {
            let report = &release.commit;
            let known = self.locate(report.key).map(|at| self.epoch(at).sequencer);
            if report.sequencer != from || known.is_ok_and(|known| known != from) {
                return Err(Rejected::NotPermitted);
            }
            let (through, newest_ms) = committed.entry(report.key).or_default();
            *through = report.committed.max(*through);
            *newest_ms = release.newest_ms.max(*newest_ms);
        }
        let now_ms = self.clock.time_ms;
        let every_ms = self
            .cluster
            .settings
            .mark_every_ms(self.cluster.max_dedup_window_ms);
        for (key, (through, newest_ms)) in committed {
            let Some(shard) = self.shards.get_mut(key.shard.0 as usize) else {
                continue;
            };
            if shard.may_mark(key, through, now_ms, every_ms) {
                shard.mark(key, through, newest_ms);
                changes.shards.insert(key.shard);
            }
        }
        Ok(Applied::Released)
    }

    /// Why `key` is not among the epochs of `shard`: it is trimmed, or this
    /// state has not heard of it.
    pub(crate) fn why_missing(&self, shard: &Shard, key: EpochKey) -> Rejected {
        let place = |generation| self.cluster.place(generation);
        let before = |floor: &LogPoint| {
            let floor = (place(floor.generation), floor.epoch);
            place(key.generation).is_some_and(|of| (Some(of), key.epoch) < floor)
        };
        match shard.floor().filter(before) {
            Some(floor) => Rejected::Trimmed { floor },
            None => Rejected::UnknownEpoch,
        }
    }
}

impl Shard {
    /// How far the shard is trimmed.
    pub(crate) fn floor(&self) -> Option<LogPoint> {
        self.epochs.first().map(|epoch| epoch.point(epoch.floor))
    }

    /// Whether there is to be a new mark at `committed` of `key`. What is
    /// committed is readable only in the open epoch, and only while no epoch
    /// before it is unresolved.
    fn may_mark(&self, key: EpochKey, committed: Offset, now_ms: u64, every_ms: u64) -> bool {
        let Some(open) = self.open().filter(|open| open.key == key) else {
            return false;
        };
        let last = self.marks.last();
        let soon = last.is_some_and(|last| {
            last.since_ms
                .is_none_or(|since| now_ms.saturating_sub(since) < every_ms)
        });
        // Whatever is not in the open epoch is before it.
        let known = last.map(|last| last.through).or(self.floor());
        let is_known = known
            .is_some_and(|known| known.offset >= committed && open.point(known.offset) == known);
        !(soon || is_known || self.has_unresolved())
    }

    /// Notes that everything through `committed` of `key` is readable, and
    /// has no later timestamp than `newest_ms`.
    fn mark(&mut self, key: EpochKey, committed: Offset, newest_ms: u64) {
        // The clock of this sequencer can be behind that of an earlier one,
        // whose records the mark covers as well. Not all of them were marked
        // before their epoch ended.
        let before = self.marks.last().map_or(self.trim_ms, |m| m.newest_ms);
        let decisions = self
            .epochs
            .iter()
            .filter_map(|epoch| epoch.decision.as_ref());
        let before = decisions.map(|end| end.newest_ms).fold(before, u64::max);
        self.marks.push(Mark {
            through: LogPoint {
                generation: key.generation,
                epoch: key.epoch,
                offset: committed,
            },
            since_ms: None,
            newest_ms: newest_ms.max(before),
        });
    }

    /// Starts the age of a new mark at `now_ms`, the time after a tick, and
    /// trims through the marks that are `trim_after_ms` old. Returns whether
    /// anything changed.
    pub(crate) fn age(&mut self, now_ms: u64, trim_after_ms: u64) -> bool {
        let mut changed = false;
        for mark in self.marks.iter_mut().filter(|m| m.since_ms.is_none()) {
            mark.since_ms = Some(now_ms);
            changed = true;
        }
        let is_old = |mark: &&Mark| {
            let since = mark.since_ms.unwrap_or(now_ms);
            now_ms.saturating_sub(since) >= trim_after_ms
        };
        let old = self.marks.iter().take_while(is_old).count();
        let Some(latest) = old.checked_sub(1) else {
            return changed;
        };
        let before = self.floor();
        // The latest covers the others. It stays for as long as a repair
        // keeps the floor below it.
        let is_reached = self.trim_through(self.marks[latest]);
        let done = if is_reached { old } else { latest };
        self.marks.drain(..done);
        changed || done > 0 || self.floor() != before
    }

    /// Trims through `mark` as far as that is possible by now. Returns
    /// whether nothing is left to trim there.
    fn trim_through(&mut self, mark: Mark) -> bool {
        let point = mark.through;
        let before = self.trim;
        let is_named = |epoch: &Arc<EpochState>| epoch.point(point.offset) == point;
        let Some(at) = self.epochs.iter().position(is_named) else {
            return true;
        };
        // All of these are recovered: a mark is taken only then.
        let gone: Vec<_> = self.epochs.drain(..at).collect();
        for end in gone.iter().filter_map(|epoch| epoch.end_cursor()) {
            self.trimmed_to(end);
        }

        let epoch = &self.epochs[0];
        let (most, is_reached) = match (epoch.phase, &epoch.decision) {
            (Phase::Open, _) => (point.offset, true),
            (Phase::Recovered, Some(decision)) => (point.offset.min(decision.end), true),
            _ => {
                let most = point.offset.min(epoch.repair_from());
                (most, most == point.offset)
            }
        };
        if most > epoch.floor {
            let key = epoch.key;
            Arc::make_mut(&mut self.epochs[0]).raise_floor(most);
            self.trimmed_to(Cursor::At {
                generation: key.generation,
                epoch: key.epoch,
                offset: most,
            });
        }
        // Epochs that held nothing, or nothing any more, take nothing with
        // them. Whoever reads from a later time on has not missed them.
        if self.trim != before {
            self.trim_ms = mark.newest_ms;
        }
        is_reached
    }

    /// Moves the trim position on to `end`. Where it leaves a generation it
    /// stays on record: nobody else knows how far that one went.
    fn trimmed_to(&mut self, end: Cursor) {
        let before = self.trim.replace(end);
        let left = before.filter(|before| before.generation() != end.generation());
        self.earlier_trims.extend(left);
    }

    /// Checks what [`mark`](Self::mark) and [`age`](Self::age) maintain.
    pub(crate) fn check_retention(
        &self,
        cluster: &Cluster,
        now_ms: u64,
    ) -> Result<(), &'static str> {
        let ensure = |ok: bool, what| if ok { Ok(()) } else { Err(what) };
        let later = self.epochs.iter().skip(1);
        ensure(
            later.map(|epoch| epoch.floor).all(|f| f == Offset::ZERO),
            "a floor in a later epoch",
        )?;
        let first = self.epochs.first();
        ensure(
            first.is_none_or(|epoch| match (epoch.phase, &epoch.decision) {
                (Phase::Recovered, Some(decision)) => epoch.floor <= decision.end,
                _ => epoch.floor <= epoch.repair_from(),
            }),
            "a floor above what may be trimmed",
        )?;
        let trim = |epoch: &Arc<EpochState>| match self.trim {
            _ if epoch.floor > Offset::ZERO => self.trim == Some(epoch.cursor(epoch.floor)),
            // What was trimmed came before the first record of the epoch.
            Some(Cursor::At { offset, .. }) if offset == Offset::ZERO => false,
            Some(Cursor::GenerationStart(_)) => false,
            Some(trim) if trim.generation() == epoch.key.generation => {
                trim < epoch.cursor(Offset::ZERO)
            }
            Some(trim) => cluster
                .place(trim.generation())
                .is_some_and(|place| Some(place) < cluster.place(epoch.key.generation)),
            None => true,
        };
        ensure(
            first.map_or(self.trim.is_none(), trim),
            "a trim position that is not at the floor",
        )?;
        let is_end = |trim: &&Cursor| match trim {
            Cursor::At { offset, .. } => *offset > Offset::ZERO,
            Cursor::EpochEnd { .. } => true,
            Cursor::GenerationStart(_) => false,
        };
        let trims = self.earlier_trims.iter().filter(is_end).chain(&self.trim);
        let places: Vec<_> = trims.map(|trim| cluster.place(trim.generation())).collect();
        ensure(
            places.len() == self.earlier_trims.len() + usize::from(self.trim.is_some())
                && places.iter().all(Option::is_some)
                && places.is_sorted_by(|a, b| a < b)
                && (self.earlier_trims.is_empty() || self.trim.is_some()),
            "the end of a generation that was not trimmed",
        )?;
        ensure(
            self.trim.is_some() || self.trim_ms == 0,
            "a timestamp of what is trimmed, and nothing is",
        )?;
        let newest = self.marks.iter().map(|mark| mark.newest_ms);
        ensure(
            iter::once(self.trim_ms).chain(newest).is_sorted(),
            "a mark that covers less than the one before",
        )?;

        let place = |point: &LogPoint| {
            let mut epochs = self.epochs.iter();
            let at = epochs.position(|epoch| epoch.point(point.offset) == *point)?;
            Some((at, point.offset))
        };
        let marked = self.marks.iter().map(|mark| place(&mark.through));
        let points: Vec<_> = self.floor().iter().map(place).chain(marked).collect();
        ensure(
            points.iter().all(Option::is_some) && points.is_sorted_by(|a, b| a < b),
            "marks out of order",
        )?;
        // Only the newest can still wait for the first tick after it.
        let since = |mark: &Mark| mark.since_ms.unwrap_or(u64::MAX);
        ensure(
            self.marks.is_sorted_by(|a, b| since(a) < since(b))
                && self.marks.iter().all(|m| m.since_ms <= Some(now_ms)),
            "a mark from a later time",
        )?;
        let marked = points.last().copied().flatten().map_or(0, |(at, _)| at);
        ensure(
            self.epochs[..marked]
                .iter()
                .all(|epoch| epoch.phase == Phase::Recovered),
            "a mark behind an unresolved epoch",
        )?;
        ensure(
            self.chain
                .as_ref()
                .is_none_or(|chain| self.position(chain.first).is_some_and(|at| at >= marked)),
            "an unresolved chain without its first epoch",
        )
    }
}

impl EpochState {
    /// The place after `offset` in this epoch.
    pub(crate) fn point(&self, offset: Offset) -> LogPoint {
        LogPoint {
            generation: self.key.generation,
            epoch: self.key.epoch,
            offset,
        }
    }

    fn cursor(&self, offset: Offset) -> Cursor {
        Cursor::At {
            generation: self.key.generation,
            epoch: self.key.epoch,
            offset,
        }
    }

    /// The cursor after everything that this epoch had, or `None` if it had
    /// neither a record nor a gap.
    fn end_cursor(&self) -> Option<Cursor> {
        let decision = self.decision.as_ref()?;
        if decision.losses.iter().any(|loss| loss.last().is_none()) {
            Some(Cursor::EpochEnd {
                generation: self.key.generation,
                epoch: self.key.epoch,
            })
        } else {
            (decision.end > Offset::ZERO).then(|| self.cursor(decision.end))
        }
    }

    /// Everything through `floor` goes. Nobody needs a copy of it again.
    fn raise_floor(&mut self, floor: Offset) {
        self.floor = floor;
        // What an open epoch has committed was readable, and whatever its
        // members lack of it is not asked for any more.
        if self.phase == Phase::Open {
            self.committed = self.committed.max(floor);
            for member in &mut self.members {
                member.durable = member.durable.max(floor);
            }
        }
        self.withdraw();
        self.trim_lacks();
    }
}
