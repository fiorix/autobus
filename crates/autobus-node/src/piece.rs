//! How many records the store is asked to go through at once.

use std::time::Duration;

use autobus_core::id::Offset;
use autobus_core::range::OffsetRange;

pub(crate) const FIRST: u64 = 1024;
const QUICK: Duration = Duration::from_secs(1);
const SLOW: Duration = Duration::from_secs(2);

/// How many records to ask about next. How long the store takes for them is
/// not known here: it reads whole blocks, with what other shards have in
/// them. So the next piece is twice as long after one that was quick, and
/// half as long after one that was slow.
pub(crate) struct Piece(u64);

impl Default for Piece {
    fn default() -> Self {
        Self(FIRST)
    }
}

impl Piece {
    /// The start of `range`, or all of it if it is short enough.
    pub(crate) fn of(&self, range: OffsetRange) -> OffsetRange {
        let last = range.first().get().saturating_add(self.0 - 1);
        let last = Offset::new(last).map_or(range.last(), |last| last.min(range.last()));
        OffsetRange::new(range.first(), last).unwrap_or(range)
    }

    /// The store was done with `asked` after `took`.
    pub(crate) fn took(&mut self, asked: OffsetRange, took: Duration) {
        if took < QUICK {
            // One that was shorter than it could be says nothing of a longer
            // one.
            self.0 = self.0.max(asked.len().saturating_mul(2));
        } else if took > SLOW {
            self.halve(asked);
        }
    }

    /// The store was not done with `asked` in time.
    pub(crate) fn halve(&mut self, asked: OffsetRange) {
        self.0 = (asked.len() / 2).max(1);
    }
}
