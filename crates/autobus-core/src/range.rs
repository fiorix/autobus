//! Ranges of offsets within one epoch.

use std::fmt;

use crate::codec::{Decode, DecodeError, Encode, Reader};
use crate::id::Offset;

/// An inclusive, non-empty range of record offsets within one epoch.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct OffsetRange {
    first: Offset,
    last: Offset,
}

impl OffsetRange {
    /// The range `first..=last`, or `None` unless `1 <= first <= last`.
    pub fn new(first: Offset, last: Offset) -> Option<Self> {
        (Offset::ZERO < first && first <= last).then_some(Self { first, last })
    }

    /// The records after `after` through `through`, or `None` if there are
    /// none. This is the form in which progress pairs such as a repair
    /// floor and a decided end describe the stretch between them.
    pub fn after(after: Offset, through: Offset) -> Option<Self> {
        Self::new(after.next()?, through)
    }

    /// The first offset.
    pub fn first(&self) -> Offset {
        self.first
    }

    /// The last offset, inclusive.
    pub fn last(&self) -> Offset {
        self.last
    }

    /// The number of offsets covered.
    pub fn len(&self) -> u64 {
        self.last.get() - self.first.get() + 1
    }

    /// Always false: a range holds at least one offset.
    pub fn is_empty(&self) -> bool {
        false
    }

    /// Whether `offset` lies in the range.
    pub fn contains(&self, offset: Offset) -> bool {
        self.first <= offset && offset <= self.last
    }

    /// Whether every offset of `other` lies in the range.
    pub fn covers(&self, other: &Self) -> bool {
        self.first <= other.first && other.last <= self.last
    }
}

impl fmt::Display for OffsetRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.first, self.last)
    }
}

impl Encode for OffsetRange {
    fn encode(&self, out: &mut Vec<u8>) {
        self.first.encode(out);
        self.last.encode(out);
    }
}

impl Decode for OffsetRange {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let first = Offset::decode(reader)?;
        let last = Offset::decode(reader)?;
        Self::new(first, last).ok_or(DecodeError::InvalidValue("offset range"))
    }
}

/// A stretch of an epoch declared lost.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd)]
pub struct LossRange {
    first: Offset,
    last: Option<Offset>,
}

impl LossRange {
    /// A bounded gap covering exactly `range`.
    pub fn bounded(range: OffsetRange) -> Self {
        Self {
            first: range.first,
            last: Some(range.last),
        }
    }

    /// An unknown tail: everything from `first` through the epoch boundary,
    /// however many records that was. Returns `None` for offset zero.
    pub fn unknown_tail(first: Offset) -> Option<Self> {
        (first != Offset::ZERO).then_some(Self { first, last: None })
    }

    /// The first lost offset.
    pub fn first(&self) -> Offset {
        self.first
    }

    /// The last lost offset, or `None` for an unknown tail.
    pub fn last(&self) -> Option<Offset> {
        self.last
    }

    /// Whether `offset` lies in the gap.
    pub fn contains(&self, offset: Offset) -> bool {
        self.first <= offset && self.last.is_none_or(|last| offset <= last)
    }
}

impl Encode for LossRange {
    fn encode(&self, out: &mut Vec<u8>) {
        self.first.encode(out);
        self.last.encode(out);
    }
}

impl Decode for LossRange {
    fn decode(reader: &mut Reader<'_>) -> Result<Self, DecodeError> {
        let first = Offset::decode(reader)?;
        let last = Option::<Offset>::decode(reader)?;
        let valid = first != Offset::ZERO && last.is_none_or(|last| first <= last);
        if valid {
            Ok(Self { first, last })
        } else {
            Err(DecodeError::InvalidValue("loss range"))
        }
    }
}

/// The parts of `(after, end]` outside every range of `losses`, ascending.
///
/// `losses` must be ascending and disjoint. This is the one definition of
/// what an epoch retains above a floor: apply, the recovery coordinator and
/// the read path all split a decided epoch with it, so they agree on the
/// stretches that need copies and the stretches that are gaps.
pub fn retained(after: Offset, end: Offset, losses: &[LossRange]) -> Vec<OffsetRange> {
    let mut stretches = Vec::new();
    let mut floor = after;
    for loss in losses {
        let below = Offset::new(loss.first().get() - 1).unwrap_or(Offset::ZERO);
        stretches.extend(OffsetRange::after(floor, below.min(end)));
        match loss.last() {
            Some(last) => floor = floor.max(last),
            None => return stretches,
        }
    }
    stretches.extend(OffsetRange::after(floor, end));
    stretches
}

/// The offsets that `a` and `b` share.
pub fn intersect(a: OffsetRange, b: OffsetRange) -> Option<OffsetRange> {
    OffsetRange::new(a.first.max(b.first), a.last.min(b.last))
}

/// `ranges` in ascending order, with those that touch or overlap joined.
pub fn union(mut ranges: Vec<OffsetRange>) -> Vec<OffsetRange> {
    ranges.sort_unstable();
    let mut joined: Vec<OffsetRange> = Vec::with_capacity(ranges.len());
    for range in ranges {
        match joined.last_mut() {
            Some(last) if last.last.next().is_none_or(|next| range.first <= next) => {
                last.last = last.last.max(range.last);
            }
            _ => joined.push(range),
        }
    }
    joined
}

/// `ranges` as at most `most` of them, in ascending order: where there are
/// more, those with the fewest offsets between them are joined. So the result
/// covers all of `ranges`, and can cover more.
pub fn joined(ranges: Vec<OffsetRange>, most: usize) -> Vec<OffsetRange> {
    let ranges = union(ranges);
    let Some(surplus) = ranges.len().checked_sub(most.max(1)) else {
        return ranges;
    };
    let mut between: Vec<(u64, usize)> = ranges
        .windows(2)
        .enumerate()
        .map(|(at, pair)| (pair[1].first.get() - pair[0].last.get(), at))
        .collect();
    between.sort_unstable();
    let mut closed = vec![false; ranges.len()];
    for (_, at) in between.into_iter().take(surplus) {
        closed[at] = true;
    }
    let mut kept: Vec<OffsetRange> = Vec::with_capacity(ranges.len() - surplus);
    let mut goes_on = false;
    for (range, closed) in ranges.into_iter().zip(closed) {
        match kept.last_mut() {
            Some(last) if goes_on => last.last = range.last,
            _ => kept.push(range),
        }
        goes_on = closed;
    }
    kept
}

/// The parts of `ranges` outside `holes`. Both must be ascending and
/// disjoint, and so is the result.
pub fn without(ranges: &[OffsetRange], holes: &[OffsetRange]) -> Vec<OffsetRange> {
    let mut left = Vec::new();
    for range in ranges {
        let mut rest = Some(*range);
        for hole in holes {
            let Some(whole) = rest.filter(|rest| intersect(*rest, *hole).is_some()) else {
                continue;
            };
            let below = hole.first.get().checked_sub(1).and_then(Offset::new);
            left.extend(below.and_then(|below| OffsetRange::new(whole.first, below)));
            let above = hole.last.next();
            rest = above.and_then(|above| OffsetRange::new(above, whole.last));
        }
        left.extend(rest);
    }
    left
}

#[cfg(test)]
mod tests {
    use super::*;

    fn offset(value: u64) -> Offset {
        Offset::new(value).expect("offset")
    }

    fn range(first: u64, last: u64) -> OffsetRange {
        OffsetRange::new(offset(first), offset(last)).expect("range")
    }

    #[test]
    fn a_range_is_inclusive_and_never_empty() {
        assert_eq!(OffsetRange::new(offset(0), offset(5)), None);
        assert_eq!(OffsetRange::new(offset(6), offset(5)), None);
        let one = range(5, 5);
        assert_eq!(one.len(), 1);
        assert!(one.contains(offset(5)));
        assert!(!one.contains(offset(4)) && !one.contains(offset(6)));
        assert!(range(51, 100).covers(&range(60, 100)));
        assert!(!range(51, 100).covers(&range(50, 60)));
        assert_eq!(range(51, 100).to_string(), "51:100");
    }

    #[test]
    fn after_names_the_stretch_between_two_progress_points() {
        assert_eq!(
            OffsetRange::after(offset(50), offset(100)),
            Some(range(51, 100))
        );
        assert_eq!(OffsetRange::after(offset(0), offset(1)), Some(range(1, 1)));
        assert_eq!(OffsetRange::after(offset(100), offset(100)), None);
        assert_eq!(OffsetRange::after(Offset::MAX, Offset::MAX), None);
    }

    #[test]
    fn stretches_that_are_too_many_are_joined_where_the_least_lies_between() {
        let some = vec![range(30, 31), range(1, 2), range(5, 5), range(9, 20)];
        let ascending = [range(1, 2), range(5, 5), range(9, 20), range(30, 31)];
        assert_eq!(joined(some.clone(), 5), ascending);
        assert_eq!(joined(some.clone(), 4), ascending);
        assert_eq!(
            joined(some.clone(), 3),
            [range(1, 5), range(9, 20), range(30, 31)]
        );
        assert_eq!(joined(some.clone(), 2), [range(1, 20), range(30, 31)]);
        assert_eq!(joined(some.clone(), 1), [range(1, 31)]);
        assert_eq!(joined(some, 0), [range(1, 31)]);
        assert_eq!(joined(Vec::new(), 1), []);
        // Two that are apart by as much, but not beside each other.
        let some = vec![range(1, 1), range(3, 3), range(9, 9), range(11, 11)];
        assert_eq!(joined(some, 2), [range(1, 3), range(9, 11)]);
    }

    #[test]
    fn a_loss_is_bounded_or_runs_to_the_epoch_boundary() {
        let gap = LossRange::bounded(range(2, 4));
        assert!(gap.contains(offset(2)) && gap.contains(offset(4)));
        assert!(!gap.contains(offset(1)) && !gap.contains(offset(5)));
        let tail = LossRange::unknown_tail(offset(7)).expect("tail");
        assert!(tail.contains(offset(7)) && tail.contains(Offset::MAX));
        assert!(!tail.contains(offset(6)));
        assert_eq!(LossRange::unknown_tail(Offset::ZERO), None);
    }

    #[test]
    fn ranges_join_where_they_touch_and_split_around_holes() {
        assert_eq!(intersect(range(1, 5), range(5, 9)), Some(range(5, 5)));
        assert_eq!(intersect(range(1, 4), range(5, 9)), None);
        assert_eq!(
            union(vec![range(7, 9), range(1, 3), range(4, 5), range(2, 2)]),
            [range(1, 5), range(7, 9)]
        );
        let top = Offset::MAX.get();
        assert_eq!(union(vec![range(1, top), range(9, top)]), [range(1, top)]);
        assert_eq!(
            without(&[range(1, 9), range(20, 30)], &[range(3, 4), range(9, 22)]),
            [range(1, 2), range(5, 8), range(23, 30)]
        );
        assert_eq!(without(&[range(3, 4)], &[range(1, 9)]), []);
        assert_eq!(without(&[range(1, top)], &[range(2, top)]), [range(1, 1)]);
        assert_eq!(without(&[range(1, 9)], &[]), [range(1, 9)]);
    }

    #[test]
    fn retained_splits_a_stretch_around_its_losses() {
        let bounded = |first, last| LossRange::bounded(range(first, last));
        let tail = |first| LossRange::unknown_tail(offset(first)).expect("tail");
        let retained =
            |after, end, losses: &[LossRange]| retained(offset(after), offset(end), losses);

        assert_eq!(retained(50, 100, &[]), [range(51, 100)]);
        assert_eq!(retained(100, 100, &[]), []);
        // A hole in the middle leaves two stretches.
        assert_eq!(
            retained(50, 100, &[bounded(60, 69)]),
            [range(51, 59), range(70, 100)]
        );
        // Losses at either edge and below the floor.
        assert_eq!(
            retained(
                50,
                100,
                &[bounded(10, 20), bounded(40, 55), bounded(95, 100)]
            ),
            [range(56, 94)]
        );
        // An unknown tail starts right after the end and removes nothing.
        assert_eq!(retained(0, 40, &[tail(41)]), [range(1, 40)]);
        // Offset 1 lost, 2 retained.
        assert_eq!(retained(0, 2, &[bounded(1, 1)]), [range(2, 2)]);
        // Everything lost.
        assert_eq!(retained(0, 0, &[tail(1)]), []);
        assert_eq!(retained(0, 9, &[bounded(1, 9)]), []);
        // Adjacent losses leave nothing between them.
        assert_eq!(
            retained(0, 9, &[bounded(2, 3), bounded(4, 5)]),
            [range(1, 1), range(6, 9)]
        );
    }

    #[test]
    fn decoding_rejects_inverted_and_zero_based_ranges() {
        for value in [range(1, 1), range(3, 9)] {
            assert_eq!(OffsetRange::from_slice(&value.to_bytes()), Ok(value));
        }
        let inverted = (offset(9), offset(3)).to_bytes();
        assert_eq!(
            OffsetRange::from_slice(&inverted),
            Err(DecodeError::InvalidValue("offset range"))
        );
        for value in [
            LossRange::bounded(range(3, 9)),
            LossRange::unknown_tail(offset(3)).expect("tail"),
        ] {
            assert_eq!(LossRange::from_slice(&value.to_bytes()), Ok(value));
        }
        let zero = (offset(0), None::<Offset>).to_bytes();
        assert_eq!(
            LossRange::from_slice(&zero),
            Err(DecodeError::InvalidValue("loss range"))
        );
        let inverted = (offset(9), Some(offset(3))).to_bytes();
        assert_eq!(
            LossRange::from_slice(&inverted),
            Err(DecodeError::InvalidValue("loss range"))
        );
    }
}
