//! Counts what a stretch of an epoch has of each queue.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::sync::Arc;

use autobus_core::id::{EpochKey, Offset};
use autobus_core::queue::QueueName;
use autobus_core::range::OffsetRange;
use autobus_core::store::{CountOf, CountPage, QueueCount, StoreError};

use crate::blocks::Part;
use crate::index::{Contents, Directory, Lookup, Piece, extend};
use crate::io::{Device, ReadSlot};
use crate::partition::Block;
use crate::read::{self, Broken, By};

/// One answer's worth of a count.
pub(crate) struct Count {
    pub key: EpochKey,
    pub of: CountOf,
    /// What the answer speaks of, unless it stops earlier. What of it is
    /// neither in the blocks nor in memory is missing.
    pub range: OffsetRange,
    /// What is trimmed in front of it.
    pub trimmed: Option<OffsetRange>,
    /// Which block has which part of the range, in order.
    pub blocks: Vec<Part>,
    /// The records behind these that are not written yet.
    pub unwritten: Vec<(Offset, QueueName)>,
    /// Begin with no further block once this many bytes are read.
    pub budget: u64,
}

pub(crate) struct Outcome {
    pub result: Result<CountPage, StoreError>,
    pub broken: Vec<Broken>,
}

impl From<StoreError> for Outcome {
    fn from(error: StoreError) -> Self {
        Self {
            result: Err(error),
            broken: Vec::new(),
        }
    }
}

// Everything in front of `next` is counted, or is on the list of what is
// missing.
struct Tally {
    of: CountOf,
    queues: BTreeMap<QueueName, (OffsetRange, u64)>,
    bytes: u64,
    // The lowest name that was left out because of a limit. It only falls,
    // so a queue below it was never left out.
    cut: Option<QueueName>,
    missing: Vec<OffsetRange>,
    next: u64,
}

impl Tally {
    // Whether a name comes before the ones that are wanted, is one of them,
    // or comes behind.
    fn place(&self, name: &str) -> Ordering {
        match &self.of {
            CountOf::Queue(queue) => name.cmp(queue.as_str()),
            CountOf::Names { after, .. } => {
                if after.as_ref().is_some_and(|after| name <= after.as_str()) {
                    Ordering::Less
                } else if self.cut.as_ref().is_some_and(|cut| cut.as_str() <= name) {
                    Ordering::Greater
                } else {
                    Ordering::Equal
                }
            }
        }
    }

    // The first name that can be wanted.
    fn first(&self) -> Option<&QueueName> {
        match &self.of {
            CountOf::Queue(queue) => Some(queue),
            CountOf::Names { after, .. } => after.as_ref(),
        }
    }

    // Whether these are more names than one answer can have.
    fn is_over(&self, names: usize, bytes: u64) -> bool {
        match self.of {
            CountOf::Queue(_) => false,
            CountOf::Names {
                max_items,
                max_bytes,
                ..
            } => names > max_items as usize || bytes > max_bytes,
        }
    }

    fn add(&mut self, queue: QueueName, span: OffsetRange, records: u64) {
        if self.place(queue.as_str()).is_ne() {
            return;
        }
        if let Some((known, count)) = self.queues.get_mut(&queue) {
            *known = extend(*known, span);
            *count += records;
            return;
        }
        self.bytes += size(&queue);
        self.queues.insert(queue, (span, records));
        while self.is_over(self.queues.len(), self.bytes) {
            let (last, _) = self.queues.pop_last().expect("there is room for one");
            self.bytes -= size(&last);
            self.cut = Some(last);
        }
    }

    // Puts everything before `offset` that is still to come on the list of
    // what is missing. Returns whether there was room for it.
    fn lack_before(&mut self, offset: u64) -> bool {
        let gap = Offset::new(self.next).zip(Offset::new(offset - 1));
        let Some(gap) = gap.and_then(|(first, last)| OffsetRange::new(first, last)) else {
            return true;
        };
        let is_full = self.missing.len() == CountPage::MAX_MISSING;
        match self.missing.last_mut() {
            Some(last) if last.last().next() == Some(gap.first()) => *last = extend(*last, gap),
            _ if is_full => return false,
            _ => self.missing.push(gap),
        }
        self.next = offset;
        true
    }

    // Counts one record, and what is missing in front of it.
    fn record(&mut self, offset: Offset, queue: &QueueName) -> bool {
        let there = self.lack_before(offset.get());
        if there {
            let span = OffsetRange::new(offset, offset).expect("record offset");
            self.add(queue.clone(), span, 1);
            self.next = offset.get() + 1;
        }
        there
    }

    fn page(self, trimmed: Option<OffsetRange>) -> CountPage {
        let queues = self.queues.into_iter();
        CountPage {
            queues: queues
                .map(|(queue, (span, records))| QueueCount {
                    queue,
                    span,
                    records,
                })
                .collect(),
            more: self.cut.is_some(),
            trimmed,
            missing: self.missing,
            scanned_through: Offset::new(self.next - 1).expect("it was an offset"),
        }
    }
}

fn size(queue: &QueueName) -> u64 {
    (QueueCount::MAX_BYTES - QueueName::MAX_BYTES + queue.as_str().len()) as u64
}

// What a count needs while it goes from block to block.
struct Walk<'a> {
    d: &'a Device,
    slot: &'a mut ReadSlot,
    // The last file that did not tell of all of it at once.
    parted: Option<u64>,
    lookup: Lookup,
    broken: Vec<Broken>,
    read: u64,
}

// What a directory has of some blocks: how many of them it takes care of, the
// last offset of these, and the queues.
type Told = (usize, Offset, Vec<QueueCount>);

impl Count {
    pub async fn run_on(self, d: &Device, slot: &mut ReadSlot) -> Outcome {
        let mut tally = Tally {
            of: self.of.clone(),
            queues: BTreeMap::new(),
            bytes: 0,
            cut: None,
            missing: Vec::new(),
            next: self.range.first().get(),
        };
        let mut walk = Walk {
            d,
            slot,
            parted: None,
            lookup: Lookup::default(),
            broken: Vec::new(),
            read: 0,
        };
        let result = match self.walk(&mut walk, &mut tally).await {
            Ok(true) => {
                self.recall(&mut tally);
                Ok(tally.page(self.trimmed))
            }
            Ok(false) => Ok(tally.page(self.trimmed)),
            Err(error) => Err(error),
        };
        Outcome {
            result,
            broken: walk.broken,
        }
    }

    // Goes through the blocks. Returns whether it got past the last one.
    async fn walk(&self, walk: &mut Walk<'_>, tally: &mut Tally) -> Result<bool, StoreError> {
        let mut at = 0;
        while let Some((block, range)) = self.blocks.get(at) {
            if (at > 0 && walk.read >= self.budget) || !tally.lack_before(range.first().get()) {
                return Ok(false);
            }
            if let Some((blocks, last, queues)) = self.told(at, walk, tally).await {
                for of in queues {
                    tally.add(of.queue, of.span, of.records);
                }
                tally.next = last.get() + 1;
                at += blocks;
            } else if self.records(block, *range, walk, tally).await? {
                at += 1;
            } else {
                return Ok(false);
            }
        }
        Ok(true)
    }

    // Asks the index about the blocks from `at` on, and about as many of them
    // at once as it can tell of.
    async fn told(&self, at: usize, walk: &mut Walk<'_>, tally: &Tally) -> Option<Told> {
        let (block, _) = &self.blocks[at];
        let segment = *block.index.get().filter(|_| block.intact)?;
        let part = block.addr.part;
        if let Some(&file) = block.footer.get().and_then(|file| file.get())
            && walk.parted != Some(part)
        {
            let mut directory = Directory::new(walk.d, walk.slot, file);
            let told = self.by_file(at, &mut directory, tally).await;
            walk.read += directory.cost;
            if told.is_some() {
                return told;
            }
            walk.parted = Some(part);
        }
        let mut directory = Directory::new(walk.d, walk.slot, segment);
        let told = self.by_segment(at, &mut directory, tally).await;
        walk.read += directory.cost;
        told
    }

    // The blocks from `at` on that have an unbroken stretch between them.
    fn in_a_row(&self, at: usize, next: u64) -> impl Iterator<Item = &Part> {
        self.blocks[at..].iter().scan(next, |next, part| {
            let (block, range) = part;
            let follows = block.intact && range.first().get() == *next;
            *next = range.last().get() + 1;
            follows.then_some(part)
        })
    }

    async fn by_file(
        &self,
        at: usize,
        directory: &mut Directory<'_>,
        tally: &Tally,
    ) -> Option<Told> {
        let part = self.blocks[at].0.addr.part;
        let blocks = self.in_a_row(at, tally.next);
        let blocks = blocks.take_while(|(block, _)| block.addr.part == part);
        let (taken, last) = blocks.fold((0, None), |(n, _), (_, range)| (n + 1, Some(range)));
        let last = last?.last();
        let contents = directory.contents().await?;
        let epoch = directory.row(&contents, self.key, None).await?;
        let range = OffsetRange::new(Offset::new(tally.next)?, last)?;
        // For this all of them have to be in the file once, and no others. It
        // can have a copy of some as well, or what is before or behind them,
        // and then it is another number.
        if epoch.first()?.place.records != range.len() {
            return None;
        }
        let queues = self.gather(directory, &contents, tally, |_| true).await?;
        Some((taken, last, queues))
    }

    async fn by_segment(
        &self,
        at: usize,
        directory: &mut Directory<'_>,
        tally: &Tally,
    ) -> Option<Told> {
        let contents = directory.contents().await?;
        let epoch = directory.row(&contents, self.key, None).await?;
        let mut counts = vec![false; contents.blocks()];
        let mut taken = 0;
        let mut last = None;
        for (block, range) in self.in_a_row(at, tally.next) {
            // One that the range cuts, or a copy, has more than what counts.
            let Some(place) = contents.place(block.addr) else {
                break;
            };
            let from = epoch.partition_point(|run| run.block < place);
            let runs = epoch[from..].iter().take_while(|run| run.block == place);
            if runs.map(|run| run.place.span).reduce(extend) != Some(*range) {
                break;
            }
            counts[place as usize] = true;
            taken += 1;
            last = Some(range.last());
        }
        let last = last?;
        let counts = |block: u32| counts.get(block as usize) == Some(&true);
        let queues = self.gather(directory, &contents, tally, counts).await?;
        Some((taken, last, queues))
    }

    // What a directory has of the queues that are asked for, in the blocks
    // that count. It is none of it if a part of it does not read.
    async fn gather(
        &self,
        directory: &mut Directory<'_>,
        contents: &Contents,
        tally: &Tally,
        counts: impl Fn(u32) -> bool,
    ) -> Option<Vec<QueueCount>> {
        let mut found = Vec::new();
        let mut bytes = 0;
        let collect = |key: EpochKey, name: Option<&str>, pieces: &[Piece]| {
            if key != self.key {
                return Some(ControlFlow::Break(()));
            }
            let Some(name) = name else {
                return Some(ControlFlow::Continue(()));
            };
            match tally.place(name) {
                Ordering::Less => return Some(ControlFlow::Continue(())),
                Ordering::Equal => {}
                Ordering::Greater => return Some(ControlFlow::Break(())),
            }
            let pieces = pieces.iter().filter(|piece| counts(piece.block));
            let sum = pieces.map(|piece| piece.place).reduce(|mut sum, place| {
                sum.extend(place);
                sum
            });
            let Some(sum) = sum else {
                return Some(ControlFlow::Continue(()));
            };
            let queue = QueueName::new(name).ok()?;
            bytes += size(&queue);
            found.push(QueueCount {
                queue,
                span: sum.span,
                records: sum.records,
            });
            // They are in order, so of those behind there is none that the
            // answer has room for.
            Some(match tally.is_over(found.len(), bytes) {
                true => ControlFlow::Break(()),
                false => ControlFlow::Continue(()),
            })
        };
        let first = tally.first();
        directory.rows(contents, self.key, first, collect).await?;
        Some(found)
    }

    // Counts the records of a block one by one. Returns whether there was
    // room for all that is missing of them.
    async fn records(
        &self,
        block: &Arc<Block>,
        range: OffsetRange,
        walk: &mut Walk<'_>,
        tally: &mut Tally,
    ) -> Result<bool, StoreError> {
        let by = By::Index(&mut walk.lookup);
        let read = read::stretch(walk.d, walk.slot, block, self.key, range, by).await;
        let records = match read {
            Ok(found) => {
                walk.read += found.cost;
                walk.broken.extend(found.broken);
                found.records
            }
            // What was counted before stands. Whoever goes on from there
            // hears of this.
            Err(_) if tally.next > self.range.first().get() => return Ok(false),
            Err(_) => return Err(StoreError::Io),
        };
        for record in &records {
            if !tally.record(record.position().offset(), record.queue()) {
                return Ok(false);
            }
        }
        Ok(tally.lack_before(range.last().get() + 1))
    }

    // Goes on with what is in memory.
    fn recall(&self, tally: &mut Tally) {
        for (offset, queue) in &self.unwritten {
            if !tally.record(*offset, queue) {
                return;
            }
        }
        tally.lack_before(self.range.last().get() + 1);
    }
}
