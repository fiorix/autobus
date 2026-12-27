//! The flusher exclusively owns allocation, journal order and durability.

use std::collections::{BTreeMap, VecDeque};
use std::future::Future;
use std::io::{self, ErrorKind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use autobus_core::id::{EpochKey, Offset};
use autobus_core::range::OffsetRange;
use autobus_core::registry::RepairReceipt;
use autobus_core::store::{Install, StoreError, Ticket};

use crate::batch::{Batch, Chunk};
use crate::blocks::{Part, Placed};
use crate::check::{Check, Checked};
use crate::count::{self, Count};
use crate::io::{Device, ReadSlot, poll, step};
use crate::journal::{Entry, Journal};
use crate::partition::{self, Block, Flush, Partitions};
use crate::pins::{self, Update};
use crate::read::{self, Broken, By, Scan};
use autobus_core::time::MonoTime;

/// Independently scheduled workers on a memory image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Worker {
    /// All sequential data and journal writes.
    Flusher,
    /// One read slot, indexed from zero.
    Cold(usize),
    /// Removes files whose records are all trimmed.
    Remover,
    /// Reads all files through for damage.
    Checker,
}

pub(crate) enum Job {
    Journal(Vec<Entry>),
    Flush(Flush),
    Install(Box<Installation>),
    Capacity {
        now: MonoTime,
        // Whether anything is left to keep in the file that is written to,
        // or no reason to close it early.
        needed: bool,
    },
}

/// What a read slot is given.
pub(crate) enum Look {
    Read(Box<Scan>),
    Count(Count),
}

impl Look {
    pub fn key(&self) -> EpochKey {
        match self {
            Self::Read(scan) => scan.key,
            Self::Count(count) => count.key,
        }
    }

    pub fn blocks(&self) -> &[Part] {
        match self {
            Self::Read(scan) => &scan.blocks,
            Self::Count(count) => &count.blocks,
        }
    }

    pub async fn run_on(self, ticket: Ticket, d: &Device, slot: &mut ReadSlot) -> Output {
        let output = match self {
            Self::Read(scan) => Output::Read(ticket, scan.run_on(d, slot).await),
            Self::Count(count) => Output::Counted(ticket, count.run_on(d, slot).await),
        };
        // Hardly any other needs as much as one large record, and it would be
        // kept for good.
        slot.shrink(2 * read::AT_ONCE.max(d.alignment()));
        output
    }
}

pub(crate) enum Output {
    Written(io::Result<Vec<Placed>>, bool, Update, Vec<Broken>),
    Rejected(StoreError, Vec<Broken>),
    Fatal(io::Error),
    Read(Ticket, read::Outcome),
    Counted(Ticket, count::Outcome),
    Capacity(io::Result<bool>, Update),
    Removed(u64, io::Result<()>),
    /// With the number of bytes that were read.
    Checked(Checked, u64),
}

pub(crate) struct Installation {
    pub request: Install,
    pub receipt: RepairReceipt,
    /// Which block counts for which part of the page now.
    pub existing: Vec<(Arc<Block>, OffsetRange)>,
    pub now: MonoTime,
    pub estimate: u64,
}

impl Installation {
    // Compare before reserving space. A retry may span old payload, an
    // earlier partial copy and holes left by an interrupted flush. Blocks
    // that turn out to be broken reach beyond the page, and go to `broken`.
    async fn prepare(self, d: &Device, broken: &mut Vec<Broken>) -> Result<Flush, StoreError> {
        let page = self.request;
        let mut held = vec![false; page.records.len()];
        let mut slot = ReadSlot::default();
        for (entry, part) in &self.existing {
            // What is damaged is a hole, and so is what the disk does not give
            // back. Only verified records can contradict the source or
            // satisfy part of the install.
            let found = read::stretch(d, &mut slot, entry, page.key, *part, By::Head).await;
            let found = found.map_err(|_| StoreError::Io)?;
            broken.extend(found.broken);
            // A record that a copy has taken the place of is not among them. A
            // read does not get it, so it is no reason to leave the copy as it
            // is.
            for record in found.records {
                let index = record.position().offset().get() - page.range.first().get();
                let index = index as usize;
                if page.records[index] != record {
                    return Err(StoreError::Conflict);
                }
                held[index] = true;
            }
        }
        // A block that counts for several parts is read for each of them. One
        // that was broken once is withdrawn, so nothing of it may be relied on
        // because it read well another time.
        for (entry, part) in &self.existing {
            let same = broken.iter().filter(|of| Arc::ptr_eq(&of.block, entry));
            for lost in same.flat_map(|of| of.lost(page.key, &[*part])) {
                let at = |offset: Offset| (offset.get() - page.range.first().get()) as usize;
                held[at(lost.first())..=at(lost.last())].fill(false);
            }
        }
        let records = page
            .records
            .into_iter()
            .zip(held)
            .filter(|(_, held)| !held)
            .map(|(r, _)| (page.key, r))
            .collect();
        Ok(Flush {
            batch: Arc::new(Batch::of_copy(records)),
            commits: BTreeMap::from([(page.key, Offset::ZERO)]),
            copy: Some((self.receipt, page.required_slot)),
            now: self.now,
            estimate: self.estimate,
        })
    }
}

pub(crate) struct Writer {
    pub device: Device,
    pub journal: Journal,
    pub files: Partitions,
    pub full: bool,
}

impl Writer {
    pub async fn run(&mut self, job: Job) -> Output {
        let d = &self.device;
        let mut broken = Vec::new();
        let job = match job {
            Job::Install(install) => match install.prepare(d, &mut broken).await {
                Ok(flush) => Job::Flush(flush),
                Err(error) => return Output::Rejected(error, broken),
            },
            other => other,
        };
        let mut closing = false;
        let result = match job {
            Job::Install(_) => unreachable!("installation prepared above"),
            Job::Journal(entries) => {
                closing = entries.iter().any(|e| matches!(e, Entry::Clean(..)));
                if closing && let Err(e) = self.files.close(d).await {
                    let update = self.files.changes(d, true).await;
                    return Output::Written(Err(e), self.full, update, broken);
                }
                self.journal.append(d, entries).await.map(|()| Vec::new())
            }
            Job::Flush(flush) => match self
                .files
                .flush(d, &mut self.journal, &flush, &mut self.full)
                .await
            {
                Err(e) if self.journal.poisoned => return Output::Fatal(e),
                Err(e) => {
                    if let Err(error) = self.files.abandon(d, flush.now).await {
                        return Output::Fatal(error);
                    }
                    Err(e)
                }
                Ok(blocks) => Ok(blocks),
            },
            Job::Capacity { now, needed } => {
                if let Err(e) = self.files.tick(d, now, needed).await {
                    if let Err(error) = self.files.abandon(d, now).await {
                        return Output::Fatal(error);
                    }
                    self.full = true;
                    return Output::Capacity(Err(e), self.files.changes(d, false).await);
                }
                step().await;
                let full = d.full(0, self.full);
                self.full = full.as_ref().copied().unwrap_or(true);
                let mut update = self.files.changes(d, false).await;
                // Others write to the disk as well.
                if update.headroom.is_none() {
                    update.headroom = Some(pins::headroom(d).await);
                }
                return Output::Capacity(full, update);
            }
        };
        if result
            .as_ref()
            .is_err_and(|e| e.kind() == ErrorKind::StorageFull)
        {
            self.full = true;
        }
        let update = self.files.changes(d, closing).await;
        Output::Written(result, self.full, update, broken)
    }
}

pub(crate) trait Driver: Send {
    fn write(&mut self, job: Job);
    fn read(&mut self, ticket: Ticket, look: Look) -> Result<(), StoreError>;
    /// Frees records that nobody reads any more. Mostly whoever calls this
    /// does not wait until it is done.
    fn free(&mut self, chunks: Vec<Chunk>);
    /// What the records are charged for that are not free yet.
    fn unfreed(&self) -> usize;
    /// Removes a file, once the last removal has come back.
    fn remove(&mut self, part: u64);
    /// Reads the next piece of a block, once the last one has come back.
    fn check(&mut self, check: Box<Check>);
    fn next(&mut self) -> Option<Output>;
    /// The memory that the read slots keep.
    fn read_memory(&self) -> usize;
    fn step(&mut self, worker: Worker) -> bool;
}

type Task<T> = Pin<Box<dyn Future<Output = T> + Send>>;

pub(crate) struct Manual {
    _guard: Arc<()>,
    device: Device,
    writer: Option<Writer>,
    writing: Option<Task<(Writer, Output)>>,
    reading: Vec<Option<Task<(Output, ReadSlot)>>>,
    slots: Vec<ReadSlot>,
    removing: Option<Task<Output>>,
    checking: Option<Task<(Output, ReadSlot)>>,
    piece: ReadSlot,
    // Until the next step of the writer.
    waste: Vec<Chunk>,
    results: VecDeque<Output>,
}

impl Manual {
    pub fn new(writer: Writer, guard: Arc<()>) -> Self {
        let slots = writer.files.config.cold_slots;
        Self {
            _guard: guard,
            device: writer.device.clone(),
            writer: Some(writer),
            writing: None,
            reading: (0..slots).map(|_| None).collect(),
            slots: (0..slots).map(|_| ReadSlot::default()).collect(),
            removing: None,
            checking: None,
            piece: ReadSlot::default(),
            waste: Vec::new(),
            results: VecDeque::new(),
        }
    }
}

impl Driver for Manual {
    fn write(&mut self, job: Job) {
        let mut writer = self.writer.take().expect("one writer job at a time");
        self.writing = Some(Box::pin(async move {
            let output = writer.run(job).await;
            (writer, output)
        }));
    }
    fn read(&mut self, ticket: Ticket, look: Look) -> Result<(), StoreError> {
        let slot = self
            .reading
            .iter()
            .position(Option::is_none)
            .ok_or(StoreError::Busy)?;
        let d = self.device.clone();
        let mut buf = std::mem::take(&mut self.slots[slot]);
        self.reading[slot] = Some(Box::pin(async move {
            let output = look.run_on(ticket, &d, &mut buf).await;
            (output, buf)
        }));
        Ok(())
    }
    fn free(&mut self, chunks: Vec<Chunk>) {
        self.waste.extend(chunks);
    }
    fn unfreed(&self) -> usize {
        self.waste.iter().map(|chunk| chunk.bytes).sum()
    }
    fn remove(&mut self, part: u64) {
        assert!(self.removing.is_none(), "one removal at a time");
        let d = self.device.clone();
        self.removing = Some(Box::pin(async move {
            Output::Removed(part, partition::remove(&d, part).await)
        }));
    }
    fn check(&mut self, check: Box<Check>) {
        assert!(self.checking.is_none(), "one piece at a time");
        let d = self.device.clone();
        let mut buf = std::mem::take(&mut self.piece);
        self.checking = Some(Box::pin(async move {
            let (checked, bytes) = check.run_on(&d, &mut buf).await;
            (Output::Checked(checked, bytes), buf)
        }));
    }
    fn next(&mut self) -> Option<Output> {
        self.results.pop_front()
    }
    fn read_memory(&self) -> usize {
        let slots = self.slots.iter().chain([&self.piece]);
        slots.map(ReadSlot::bytes).sum()
    }
    fn step(&mut self, worker: Worker) -> bool {
        match worker {
            Worker::Flusher => {
                self.waste.clear();
                let Some(task) = &mut self.writing else {
                    return false;
                };
                if let Poll::Ready((writer, output)) = poll(task.as_mut()) {
                    self.writer = Some(writer);
                    self.writing = None;
                    self.results.push_back(output);
                }
            }
            Worker::Cold(n) => {
                let Some(Some(task)) = self.reading.get_mut(n) else {
                    return false;
                };
                if let Poll::Ready((output, buf)) = poll(task.as_mut()) {
                    self.reading[n] = None;
                    self.slots[n] = buf;
                    self.results.push_back(output);
                }
            }
            Worker::Remover => {
                let Some(task) = &mut self.removing else {
                    return false;
                };
                if let Poll::Ready(output) = poll(task.as_mut()) {
                    self.removing = None;
                    self.results.push_back(output);
                }
            }
            Worker::Checker => {
                let Some(task) = &mut self.checking else {
                    return false;
                };
                if let Poll::Ready((output, buf)) = poll(task.as_mut()) {
                    self.checking = None;
                    self.piece = buf;
                    self.results.push_back(output);
                }
            }
        }
        true
    }
}
