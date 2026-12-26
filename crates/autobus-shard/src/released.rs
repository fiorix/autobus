//! What of a shard is released, as stretches of offsets.
//!
//! A read takes one stretch after the other and stops when it has enough.
//! Whoever counts what is there needs all of them, and can ask for several
//! at a time.

use std::cmp::Ordering;
use std::collections::BTreeMap;

use autobus_core::id::{EpochKey, GenerationId, Offset};
use autobus_core::position::Cursor;
use autobus_core::range::{OffsetRange, retained};
use autobus_core::registry::{Phase, ShardView};

use crate::reader::unrecovered_limit;

/// The stretches of `shard` that hold released records, in history order:
/// all that a read from the oldest record on asks a store for. What is
/// trimmed or lost is in none of them.
///
/// `open_committed` is what is known to be committed in the open epoch, and
/// `local` caps epochs of which this node has the only copy, as
/// [`Reader::limit_local`](crate::reader::Reader::limit_local) does.
pub fn stretches(
    shard: &ShardView,
    open_committed: Offset,
    local: &BTreeMap<EpochKey, Offset>,
) -> Vec<(EpochKey, OffsetRange)> {
    let mut found = Vec::new();
    for epoch in &shard.epochs {
        let key = epoch.key;
        let begin = Cursor::At {
            generation: key.generation,
            epoch: key.epoch,
            offset: epoch.floor,
        };
        let after = match shard.trimmed_in(key.generation) {
            Some(Cursor::At {
                epoch: trimmed,
                offset,
                ..
            }) if trimmed == key.epoch => Some(offset.max(epoch.floor)),
            Some(trim) if trim > begin => None,
            _ => Some(epoch.floor),
        };
        let recovered = epoch.phase == Phase::Recovered;
        let decision = epoch.decision.as_ref().filter(|_| recovered);
        let end = match epoch.phase {
            Phase::Recovered => decision.map_or(Offset::ZERO, |decision| decision.end),
            Phase::Open if shard.current == Some(key) => open_committed,
            _ => {
                let released = unrecovered_limit(epoch);
                local.get(&key).map_or(released, |cap| released.min(*cap))
            }
        };
        let losses = decision.map_or(&[][..], |decision| &decision.losses);
        if let Some(after) = after {
            let kept = retained(after, end, losses);
            found.extend(kept.into_iter().map(|range| (key, range)));
        }
        // Nothing behind it is released before it is recovered.
        if !recovered {
            break;
        }
    }
    found
}

/// The part of `range` of epoch `key` that is behind `cursor`, or `None` if
/// a reader with that cursor has been given all of it. `generations` are
/// those of the cluster, oldest first, and `cursor` is of one of them.
pub fn behind(
    generations: &[GenerationId],
    cursor: Cursor,
    key: EpochKey,
    range: OffsetRange,
) -> Option<OffsetRange> {
    let place = |generation| generations.iter().position(|known| *known == generation);
    match place(key.generation).cmp(&place(cursor.generation())) {
        Ordering::Less => return None,
        Ordering::Greater => return Some(range),
        Ordering::Equal => {}
    }
    match cursor {
        Cursor::GenerationStart(_) => Some(range),
        Cursor::At { epoch, .. } | Cursor::EpochEnd { epoch, .. } if epoch < key.epoch => {
            Some(range)
        }
        Cursor::At { epoch, offset, .. } if epoch == key.epoch => {
            let first = offset.next()?.max(range.first());
            OffsetRange::new(first, range.last())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use autobus_core::id::{Epoch, ShardId, Slot};
    use autobus_core::ingress::{ReadRequest, ReadStart};
    use autobus_core::range::LossRange;
    use autobus_core::registry::{Decision, RegistryView};
    use autobus_core::store::{ReadItems, ReadPage};
    use autobus_core::time::MonoTime;

    use super::*;
    use crate::model::{epoch_view, incarnation, offset, queue, view};
    use crate::reader::{Reader, Step};

    struct Dice(u64);

    impl Dice {
        // A number from 0 to `below - 1`.
        fn roll(&mut self, below: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % below
        }
    }

    const GENERATIONS: [GenerationId; 3] = [
        GenerationId([9; 16]),
        GenerationId([5; 16]),
        GenerationId([7; 16]),
    ];

    // Losses in an epoch that ends at `end`, the last one without an end now
    // and then.
    fn losses(dice: &mut Dice, end: u64) -> Vec<LossRange> {
        let mut found = Vec::new();
        let mut at = 1 + dice.roll(4);
        while at <= end && found.len() < 3 && dice.roll(3) > 0 {
            let last = (at + dice.roll(3)).min(end);
            let range = OffsetRange::new(offset(at), offset(last)).expect("a range");
            found.push(LossRange::bounded(range));
            at = last + 2 + dice.roll(4);
        }
        if dice.roll(5) == 0 {
            found.extend(LossRange::unknown_tail(offset(end + 1)));
        }
        found
    }

    // A shard with a history over up to three generations, all recovered but
    // now and then one, with something trimmed at the front now and then.
    // Also says what is committed in the open epoch, if there is one.
    fn history(dice: &mut Dice) -> (Arc<RegistryView>, Offset) {
        let boot = incarnation(1, 5);
        let mut epochs = Vec::new();
        let count = 1 + dice.roll(5);
        let (mut generation, mut number) = (dice.roll(2) as usize, 0);
        for at in 0..count {
            if generation < 2 && dice.roll(4) == 0 {
                (generation, number) = (generation + 1, 0);
            }
            number += 1;
            let phase = match dice.roll(8) {
                0 => Phase::Decided,
                1 => Phase::Closing,
                _ if at + 1 == count && dice.roll(3) > 0 => Phase::Open,
                _ => Phase::Recovered,
            };
            let mut epoch = epoch_view(number, boot, &[boot], 8 + at, phase);
            epoch.key.generation = GENERATIONS[generation];
            let end = dice.roll(13);
            epoch.committed_prefix = offset(dice.roll(end + 1));
            epoch.decision = matches!(phase, Phase::Decided | Phase::Recovered).then(|| Decision {
                decided_at: Slot(12),
                version: 0,
                end: offset(end),
                losses: losses(dice, end),
                sources: Vec::new(),
                retained_bytes: Some(0),
            });
            epochs.push(epoch);
        }
        let committed = offset(dice.roll(13));
        let mut trim = None;
        if dice.roll(2) == 0 {
            let first = &mut epochs[0];
            let end = first
                .decision
                .as_ref()
                .map_or(first.committed_prefix, |d| d.end);
            let released = match first.phase {
                Phase::Recovered => end,
                Phase::Open => committed,
                _ => unrecovered_limit(first),
            };
            first.floor = offset(dice.roll(released.get() + 1));
            // What is trimmed is of this epoch, or it ends in front of it.
            trim = match dice.roll(3) {
                0 if first.key.epoch.get() > 1 => Some(Cursor::EpochEnd {
                    generation: first.key.generation,
                    epoch: Epoch::new(first.key.epoch.get() - 1).expect("an epoch"),
                }),
                _ => Some(Cursor::At {
                    generation: first.key.generation,
                    epoch: first.key.epoch,
                    offset: first.floor,
                }),
            };
            if matches!(trim, Some(Cursor::EpochEnd { .. })) {
                first.floor = Offset::ZERO;
            }
        }
        let mut view = (*view(20, epochs)).clone();
        let mut cluster = (*view.cluster).clone();
        cluster.generations = GENERATIONS.to_vec();
        view.cluster = Arc::new(cluster);
        let mut shard = (*view.shards[0]).clone();
        shard.trim = trim;
        view.shards = vec![Arc::new(shard)];
        (Arc::new(view), committed)
    }

    // The offsets that a read from `start` to the end asks the store for.
    fn read(view: &RegistryView, committed: Offset, start: ReadStart) -> Vec<(EpochKey, u64)> {
        let shard = view.shard(ShardId(0)).expect("the shard");
        let request = ReadRequest {
            queue: queue("orders"),
            start,
            max_items: 1_000,
            max_bytes: 1 << 20,
            wait_ms: 0,
        };
        let mut reader = Reader::new(request, view, shard, committed).expect("a valid read");
        let mut asked = Vec::new();
        loop {
            match reader.step(shard, committed, MonoTime::ZERO) {
                Step::Read(op) => {
                    asked.extend((op.after.get() + 1..=op.through.get()).map(|at| (op.key, at)));
                    let page = ReadPage {
                        items: ReadItems::Records(Vec::new()),
                        scanned_through: op.through,
                    };
                    reader.on_page(shard, committed, &op, page);
                }
                Step::Idle => return asked,
                Step::Done(done) => panic!("the read ends early: {done:?}"),
            }
        }
    }

    fn offsets(found: impl IntoIterator<Item = (EpochKey, OffsetRange)>) -> Vec<(EpochKey, u64)> {
        let each = |(key, range): (EpochKey, OffsetRange)| {
            (range.first().get()..=range.last().get()).map(move |at| (key, at))
        };
        found.into_iter().flat_map(each).collect()
    }

    #[test]
    fn the_stretches_are_what_a_read_from_the_oldest_record_asks_for() {
        let mut dice = Dice(0x9e37_79b9_7f4a_7c15);
        let (mut with_some, mut cut) = (0, 0);
        for _ in 0..20_000 {
            let (view, committed) = history(&mut dice);
            let shard = view.shard(ShardId(0)).expect("the shard");
            let found = stretches(shard, committed, &BTreeMap::new());
            let read = read(&view, committed, ReadStart::Oldest);
            assert_eq!(offsets(found.clone()), read, "{shard:?}");
            with_some += u32::from(!found.is_empty());
            cut += u32::from(shard.trim.is_some());
        }
        assert!(with_some > 10_000 && cut > 5_000, "{with_some} {cut}");
    }

    #[test]
    fn what_is_behind_a_cursor_is_what_a_read_from_it_asks_for() {
        let mut dice = Dice(0x2545_f491_4f6c_dd1d);
        let mut split = 0;
        for _ in 0..20_000 {
            let (view, committed) = history(&mut dice);
            let shard = view.shard(ShardId(0)).expect("the shard");
            let known = &view.cluster.generations;
            let found = stretches(shard, committed, &BTreeMap::new());
            let mut cursors: Vec<Cursor> =
                known.iter().copied().map(Cursor::GenerationStart).collect();
            // Any place that a read can have been left at.
            for epoch in &shard.epochs {
                let EpochKey {
                    generation, epoch, ..
                } = epoch.key;
                let ours = found.iter().filter(|(key, _)| key.epoch == epoch);
                let ours = ours.filter(|(key, _)| key.generation == generation);
                let last = ours.map(|(_, range)| range.last().get()).max();
                let some = offset(dice.roll(last.unwrap_or(0) + 1));
                for offset in [Offset::ZERO, some] {
                    cursors.push(Cursor::At {
                        generation,
                        epoch,
                        offset,
                    });
                }
            }
            for cursor in cursors {
                let rest = found.iter().copied();
                let rest: Vec<_> = rest
                    .filter_map(|(key, range)| Some((key, behind(known, cursor, key, range)?)))
                    .collect();
                split += u32::from(!rest.is_empty() && rest.len() < found.len());
                let read = read(&view, committed, ReadStart::After(cursor));
                assert_eq!(offsets(rest), read, "after {cursor} of {shard:?}");
            }
        }
        assert!(split > 10_000, "{split}");
    }
}
