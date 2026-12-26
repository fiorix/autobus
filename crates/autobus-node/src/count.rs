//! What queues there are, and what they have.
//!
//! A queue is in one shard, but its records can be spread over several
//! epochs, and over nodes that each hold a part. [`Tally`] knows what is
//! still to be counted and adds up the answers. Whom to ask, and when, is
//! up to its caller.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use autobus_core::hash::shard_of;
use autobus_core::id::{EpochKey, GenerationId, NodeId, Offset};
use autobus_core::ingress::{QueueEntry, QueueInfo, QueuePage};
use autobus_core::position::{Cursor, Position};
use autobus_core::queue::QueueName;
use autobus_core::range::{OffsetRange, intersect};
use autobus_core::store::{CountOf, CountPage};
use autobus_shard::released::{Released, behind};

/// Room for the names of one answer.
const PAGE_BYTES: u64 = 1 << 20;

/// What somebody wants to know.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum About {
    /// One queue, and how many records it has after a cursor.
    Queue(QueueName, Option<Cursor>),
    /// All queues with a name after this one, and how many at most.
    Names(Option<QueueName>, u32),
}

/// The answer, in the form of the question.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Counted {
    /// One queue.
    Queue(QueueInfo),
    /// One page of all queues.
    Names(QueuePage),
}

/// Offsets that are still to be counted.
#[derive(Clone, Debug)]
pub(crate) struct Stretch {
    pub key: EpochKey,
    pub range: OffsetRange,
    // The place of the epoch in the history of its shard.
    place: usize,
    // Not set for what is in front of the cursor. That can still have the
    // first record of the queue.
    counts: bool,
    /// The nodes that cannot tell what is there.
    pub failed: BTreeSet<NodeId>,
    /// Those that could not in this round, and may in the next one.
    pub turned: BTreeSet<NodeId>,
    /// How many rounds there were.
    pub rounds: u32,
}

impl Stretch {
    /// The same, but only `range` of it.
    pub fn part(&self, range: OffsetRange) -> Self {
        Self {
            range,
            ..self.clone()
        }
    }
}

struct Found {
    first: (usize, Position),
    last: (usize, Position),
    records: u64,
}

pub(crate) struct Tally {
    about: About,
    /// What is left. The caller takes a stretch out while it asks for it.
    pub todo: VecDeque<Stretch>,
    found: BTreeMap<QueueName, Found>,
    // Names behind this one are not counted everywhere.
    cut: Option<QueueName>,
    uncounted: u64,
}

impl Tally {
    pub fn new(about: About) -> Self {
        Self {
            about,
            todo: VecDeque::new(),
            found: BTreeMap::new(),
            cut: None,
            uncounted: 0,
        }
    }

    pub fn is_list(&self) -> bool {
        matches!(self.about, About::Names(..))
    }

    /// Adds what there is of one shard. `generations` are those of the
    /// cluster, oldest first.
    pub fn add(&mut self, generations: &[GenerationId], shard: Released) {
        self.uncounted += shard.waiting;
        for (place, (key, range)) in shard.stretches.into_iter().enumerate() {
            let counted = match &self.about {
                About::Queue(_, Some(cursor)) => behind(generations, *cursor, key, range),
                _ => Some(range),
            };
            let end = counted.map_or(Some(range.last()), |counted| {
                Offset::new(counted.first().get() - 1)
            });
            let front = end.and_then(|end| OffsetRange::new(range.first(), end));
            for (range, counts) in [(front, false), (counted, true)] {
                self.todo.extend(range.map(|range| Stretch {
                    key,
                    range,
                    place,
                    counts,
                    failed: BTreeSet::new(),
                    turned: BTreeSet::new(),
                    rounds: 0,
                }));
            }
        }
    }

    /// What to ask a store for, in a cluster with so many shards.
    pub fn question(&self, shards: u32) -> CountOf {
        match &self.about {
            About::Queue(queue, _) => CountOf::Queue(queue.clone()),
            // The names of a page come from all shards. Each has about its
            // part of them, and with some to spare it is rarely one of them
            // that ends the page early.
            About::Names(after, max_items) => CountOf::Names {
                after: after.clone(),
                max_items: (max_items.saturating_mul(4) / shards.max(1))
                    .saturating_add(32)
                    .min(*max_items),
                max_bytes: PAGE_BYTES,
            },
        }
    }

    /// `from` answered what was asked of it: `of` in `stretch`, in a cluster
    /// with so many shards. What it could not count goes back to what is
    /// left. An answer that is none counts as no answer.
    pub fn on_page(
        &mut self,
        mut stretch: Stretch,
        of: &CountOf,
        shards: u32,
        from: NodeId,
        page: CountPage,
    ) {
        if !answers(&stretch, of, shards, &page) {
            stretch.failed.insert(from);
            self.todo.push_front(stretch);
            return;
        }
        let rest = OffsetRange::after(page.scanned_through, stretch.range.last());
        self.todo.extend(rest.map(|rest| stretch.part(rest)));
        if page.more {
            let last = page.queues.last().map(|found| &found.queue);
            self.cut_at(last.cloned());
        }
        for found in page.queues {
            let at = |offset| {
                let EpochKey {
                    generation, epoch, ..
                } = stretch.key;
                Position::new(generation, epoch, offset).map(|at| (stretch.place, at))
            };
            let Some((first, last)) = at(found.span.first()).zip(at(found.span.last())) else {
                continue;
            };
            let before = |a: &(usize, Position), b: &(usize, Position)| {
                (a.0, a.1.offset()) < (b.0, b.1.offset())
            };
            let records = if stretch.counts { found.records } else { 0 };
            let sum = self.found.entry(found.queue).or_insert(Found {
                first,
                last,
                records: 0,
            });
            sum.records += records;
            if before(&first, &sum.first) {
                sum.first = first;
            }
            if before(&sum.last, &last) {
                sum.last = last;
            }
        }
        // What does not fit on the page any more need not be kept.
        if let About::Names(_, max_items) = &self.about
            && let Some((name, _)) = self.found.iter().nth(*max_items as usize)
        {
            let behind = name.clone();
            self.found.split_off(&behind);
            let last = self.found.last_key_value().map(|(name, _)| name.clone());
            self.cut_at(last);
        }
        stretch.failed.insert(from);
        let missing = page.missing.into_iter();
        self.todo.extend(missing.map(|range| stretch.part(range)));
    }

    fn cut_at(&mut self, last: Option<QueueName>) {
        if let Some(last) = last
            && self.cut.as_ref().is_none_or(|cut| last < *cut)
        {
            self.cut = Some(last);
        }
    }

    /// Nobody can tell what is in `stretch`.
    pub fn give_up(&mut self, stretch: &Stretch) {
        self.uncounted += stretch.range.len();
    }

    /// The answer, once nothing is left.
    pub fn finish(mut self) -> Counted {
        match &self.about {
            About::Queue(queue, _) => {
                let found = self.found.remove(queue);
                Counted::Queue(QueueInfo {
                    first: found.as_ref().map(|found| found.first.1),
                    last: found.as_ref().map(|found| found.last.1),
                    records: found.map_or(0, |found| found.records),
                    uncounted: self.uncounted,
                })
            }
            About::Names(..) => {
                let cut = self.cut;
                let found = self.found.into_iter();
                let whole = found.filter(|(name, _)| cut.as_ref().is_none_or(|cut| name <= cut));
                let queues = whole.map(|(queue, found)| QueueEntry {
                    queue,
                    first: found.first.1,
                    last: found.last.1,
                    records: found.records,
                });
                Counted::Names(QueuePage {
                    queues: queues.collect(),
                    next_after: cut,
                    uncounted: self.uncounted,
                })
            }
        }
    }
}

// Whether `page` can be an answer to `of` for `stretch`. It comes from
// another node, and a sum that takes in anything would be wrong and not say
// so.
fn answers(stretch: &Stretch, of: &CountOf, shards: u32, page: &CountPage) -> bool {
    let Some(covered) = OffsetRange::new(stretch.range.first(), page.scanned_through) else {
        return false;
    };
    let within = |range: &OffsetRange| covered.covers(range);
    let asked = |name: &QueueName| match of {
        CountOf::Queue(queue) => name == queue,
        CountOf::Names { after, .. } => after.as_ref().is_none_or(|after| name > after),
    };
    let max_items = match of {
        CountOf::Queue(_) => 1,
        CountOf::Names { max_items, .. } => *max_items as usize,
    };
    let names = page.queues.iter().map(|found| &found.queue);
    let mut found = page.queues.iter();
    let missing = &page.missing;
    stretch.range.covers(&covered)
        && page.queues.len() <= max_items
        && !(page.more && page.queues.is_empty())
        && names.is_sorted_by(|a, b| a < b)
        && found.all(|found| {
            within(&found.span)
                && asked(&found.queue)
                && shard_of(&found.queue, shards) == stretch.key.shard
                && (1..=found.span.len()).contains(&found.records)
        })
        && page.trimmed.as_ref().is_none_or(within)
        && missing.iter().all(within)
        && missing.is_sorted_by(|a, b| a.last() < b.first())
        && !missing.iter().any(|gap| {
            page.trimmed
                .is_some_and(|gone| intersect(gone, *gap).is_some())
        })
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{Epoch, ShardId};
    use autobus_core::store::QueueCount;

    use super::*;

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

    const GENERATION: GenerationId = GenerationId([7; 16]);
    const SHARDS: u32 = 3;
    const NODES: u64 = 3;

    fn offset(at: u64) -> Offset {
        Offset::new(at).expect("an offset")
    }

    fn range(first: u64, last: u64) -> OffsetRange {
        OffsetRange::new(offset(first), offset(last)).expect("a range")
    }

    fn key(shard: u32, epoch: u32) -> EpochKey {
        EpochKey {
            generation: GENERATION,
            shard: ShardId(shard),
            epoch: Epoch::new(epoch).expect("an epoch"),
        }
    }

    // The records of each epoch by offset, and which nodes have each.
    #[derive(Default)]
    struct World {
        records: BTreeMap<EpochKey, Vec<(QueueName, BTreeSet<u64>)>>,
    }

    impl World {
        fn new(dice: &mut Dice) -> Self {
            let names: Vec<QueueName> = (0..12)
                .map(|n| QueueName::new(&format!("queue-{n:02}")).expect("a name"))
                .collect();
            let mut world = Self::default();
            for shard in 0..SHARDS {
                let ours: Vec<&QueueName> = names
                    .iter()
                    .filter(|name| shard_of(name, SHARDS) == ShardId(shard))
                    .collect();
                for epoch in 1..=dice.roll(4) as u32 {
                    let mut records = Vec::new();
                    // Damage comes in stretches, and rarely on all nodes.
                    let mut without = BTreeSet::new();
                    for _ in 0..dice.roll(25) {
                        for node in 1..=NODES {
                            if dice.roll(8) == 0 && !without.remove(&node) {
                                without.insert(node);
                            }
                        }
                        let nodes = (1..=NODES).filter(|node| !without.contains(node));
                        let name = ours[dice.roll(ours.len() as u64) as usize];
                        records.push((name.clone(), nodes.collect()));
                    }
                    world.records.insert(key(shard, epoch), records);
                }
            }
            world
        }

        fn released(&self, shard: u32) -> Released {
            let ours = self.records.iter();
            let ours = ours.filter(|(key, records)| key.shard.0 == shard && !records.is_empty());
            let stretches = ours.map(|(key, records)| (*key, range(1, records.len() as u64)));
            Released {
                stretches: stretches.collect(),
                waiting: 0,
            }
        }

        // What `node` answers. It stops where it likes.
        fn answer(&self, dice: &mut Dice, node: u64, stretch: &Stretch, of: &CountOf) -> CountPage {
            let first = stretch.range.first().get();
            let through = first + dice.roll(stretch.range.len());
            let (mut found, mut missing) = (BTreeMap::new(), Vec::<OffsetRange>::new());
            for at in first..=through {
                let (name, nodes) = &self.records[&stretch.key][at as usize - 1];
                if !nodes.contains(&node) {
                    match missing.last_mut() {
                        Some(last) if last.last().get() + 1 == at => {
                            *last = range(last.first().get(), at);
                        }
                        _ => missing.push(range(at, at)),
                    }
                    continue;
                }
                let sum = found.entry(name.clone()).or_insert((at, at, 0));
                *sum = (sum.0, at, sum.2 + 1);
            }
            let (all, max_items) = match of {
                CountOf::Queue(queue) => {
                    found.retain(|name, _| name == queue);
                    (found.len(), 1)
                }
                CountOf::Names {
                    after, max_items, ..
                } => {
                    found.retain(|name, _| after.as_ref().is_none_or(|after| name > after));
                    // It can also stop for the size of the names.
                    (found.len(), (1 + dice.roll(u64::from(*max_items))) as usize)
                }
            };
            let queues = found.into_iter().take(max_items);
            CountPage {
                queues: queues
                    .map(|(queue, (first, last, records))| QueueCount {
                        queue,
                        span: range(first, last),
                        records,
                    })
                    .collect(),
                more: all > max_items,
                trimmed: None,
                missing,
                scanned_through: offset(through),
            }
        }

        // The answer, from whoever is asked in whatever order.
        fn count(&self, dice: &mut Dice, about: About) -> Counted {
            let mut tally = Tally::new(about);
            for shard in 0..SHARDS {
                tally.add(&[GENERATION], self.released(shard));
            }
            while !tally.todo.is_empty() {
                let at = dice.roll(tally.todo.len() as u64) as usize;
                let stretch = tally.todo.remove(at).expect("a stretch");
                let left: Vec<u64> = (1..=NODES)
                    .filter(|node| !stretch.failed.contains(&NodeId(*node)))
                    .collect();
                if left.is_empty() {
                    tally.give_up(&stretch);
                    continue;
                }
                let node = left[dice.roll(left.len() as u64) as usize];
                let of = tally.question(SHARDS);
                let page = self.answer(dice, node, &stretch, &of);
                tally.on_page(stretch, &of, SHARDS, NodeId(node), page);
            }
            tally.finish()
        }

        // Every record that anybody has, in order, and how many nobody has.
        fn all(&self) -> (BTreeMap<QueueName, Vec<Position>>, u64) {
            let (mut all, mut nowhere) = (BTreeMap::<_, Vec<_>>::new(), 0);
            for (key, records) in &self.records {
                for (at, (name, nodes)) in (1..).zip(records) {
                    if nodes.is_empty() {
                        nowhere += 1;
                        continue;
                    }
                    let position = Position::new(GENERATION, key.epoch, offset(at));
                    let places = all.entry(name.clone()).or_default();
                    places.push(position.expect("a position"));
                }
            }
            (all, nowhere)
        }
    }

    #[test]
    fn the_pages_of_a_list_name_every_queue_once_with_all_it_has() {
        let mut dice = Dice(0x9e37_79b9_7f4a_7c15);
        let (mut pages, mut with_loss) = (0, 0);
        for _ in 0..3_000 {
            let world = World::new(&mut dice);
            let (all, nowhere) = world.all();
            let expected: Vec<QueueEntry> = all
                .into_iter()
                .map(|(queue, places)| QueueEntry {
                    queue,
                    first: places[0],
                    last: places[places.len() - 1],
                    records: places.len() as u64,
                })
                .collect();
            let max_items = 1 + dice.roll(14) as u32;
            let (mut found, mut after) = (Vec::new(), None);
            loop {
                let about = About::Names(after.clone(), max_items);
                let Counted::Names(page) = world.count(&mut dice, about) else {
                    panic!("not a page");
                };
                assert!(page.queues.len() <= max_items as usize);
                assert_eq!(page.uncounted, nowhere);
                found.extend(page.queues);
                pages += 1;
                if page.next_after.is_none() {
                    break;
                }
                assert!(page.next_after > after, "it goes on");
                after = page.next_after;
            }
            assert_eq!(found, expected);
            with_loss += u32::from(nowhere > 0);
        }
        assert!(pages > 6_000 && with_loss > 100, "{pages} {with_loss}");
    }

    #[test]
    fn a_queue_has_what_is_behind_the_cursor_and_its_first_and_last_record() {
        let mut dice = Dice(0x2545_f491_4f6c_dd1d);
        let mut split = 0;
        for _ in 0..5_000 {
            let world = World::new(&mut dice);
            let (all, _) = world.all();
            let name = format!("queue-{:02}", dice.roll(12));
            let queue = QueueName::new(&name).expect("a name");
            let shard = shard_of(&queue, SHARDS);
            let places = all.get(&queue).cloned().unwrap_or_default();
            let cursor = (dice.roll(4) > 0).then(|| Cursor::At {
                generation: GENERATION,
                epoch: Epoch::new(1 + dice.roll(4) as u32).expect("an epoch"),
                offset: offset(dice.roll(25)),
            });
            // Only the shard of the queue has anything to say.
            let mut only = World::default();
            let ours = world.records.into_iter();
            only.records = ours.filter(|(key, _)| key.shard == shard).collect();
            let about = About::Queue(queue, cursor);
            let Counted::Queue(info) = only.count(&mut dice, about) else {
                panic!("not a queue");
            };
            let behind = places.iter();
            let behind = behind.filter(|place| cursor.is_none_or(|from| place.cursor() > from));
            let records = behind.count() as u64;
            let nowhere = only.all().1;
            let expected = QueueInfo {
                first: places.first().copied(),
                last: places.last().copied(),
                records,
                uncounted: nowhere,
            };
            assert_eq!(info, expected, "after {cursor:?}");
            split += u32::from(records > 0 && records < places.len() as u64);
        }
        assert!(split > 500, "{split}");
    }

    #[test]
    fn an_answer_that_cannot_be_one_is_not_added_up() {
        let name = |n: u32| QueueName::new(&format!("queue-{n:02}")).expect("a name");
        let shard = shard_of(&name(1), 1);
        let ask = || {
            let mut tally = Tally::new(About::Names(Some(name(0)), 2));
            let shard = Released {
                stretches: vec![(key(shard.0, 1), range(5, 20))],
                waiting: 0,
            };
            tally.add(&[GENERATION], shard);
            tally
        };
        let count = |n, first, last, records| QueueCount {
            queue: name(n),
            span: range(first, last),
            records,
        };
        let page = |queues: Vec<QueueCount>| CountPage {
            queues,
            more: false,
            trimmed: None,
            missing: Vec::new(),
            scanned_through: offset(20),
        };
        let good = page(vec![count(1, 5, 9, 2), count(2, 6, 20, 3)]);
        let bad = [
            page(vec![count(2, 6, 20, 3), count(1, 5, 9, 2)]),
            page(vec![count(1, 5, 9, 2), count(1, 5, 9, 2)]),
            page(vec![count(0, 5, 9, 2)]),
            page(vec![count(1, 4, 9, 2)]),
            page(vec![count(1, 5, 21, 2)]),
            page(vec![count(1, 5, 9, 6)]),
            page(vec![count(1, 5, 9, 0)]),
            page((1..=3).map(|n| count(n, 5, 9, 1)).collect()),
            CountPage {
                more: true,
                ..page(Vec::new())
            },
            CountPage {
                scanned_through: offset(4),
                ..page(Vec::new())
            },
            CountPage {
                scanned_through: offset(21),
                ..page(Vec::new())
            },
            CountPage {
                missing: vec![range(4, 5)],
                ..page(Vec::new())
            },
            CountPage {
                missing: vec![range(8, 9), range(6, 7)],
                ..page(Vec::new())
            },
            CountPage {
                trimmed: Some(range(5, 8)),
                missing: vec![range(8, 9)],
                ..page(Vec::new())
            },
        ];
        for (page, is_good) in [(good, true)]
            .into_iter()
            .chain(bad.map(|page| (page, false)))
        {
            let mut tally = ask();
            let stretch = tally.todo.pop_front().expect("a stretch");
            let of = tally.question(1);
            tally.on_page(stretch, &of, 1, NodeId(4), page.clone());
            let failed = tally.todo.front().map(|left| left.failed.clone());
            let expected = (!is_good).then(|| BTreeSet::from([NodeId(4)]));
            assert_eq!(failed, expected, "{page:?}");
            assert_eq!(tally.found.len(), if is_good { 2 } else { 0 });
        }
    }
}
