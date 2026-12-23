//! The flusher exclusively owns allocation, journal order and durability.

use std::collections::VecDeque;
use std::future::Future;
use std::io::{self, ErrorKind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use autobus_core::store::{StoreError, Ticket};

use crate::io::{Device, ReadSlot, poll, step};
use crate::journal::{Entry, Journal};
use crate::partition::{Block, Flush, Partitions};
use crate::read::{self, Scan};
use autobus_core::time::MonoTime;

/// Independently scheduled workers on a memory image.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Worker {
    /// All sequential data and journal writes.
    Flusher,
    /// One read slot, indexed from zero.
    Cold(usize),
}

pub(crate) enum Job {
    Journal(Vec<Entry>),
    Flush(Flush),
    Capacity(MonoTime),
}

pub(crate) enum Output {
    Written(io::Result<Vec<Arc<Block>>>, bool),
    Fatal(io::Error),
    Read(Ticket, read::Result),
    Capacity(io::Result<bool>),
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
        let result = match job {
            Job::Journal(entries) => {
                if entries.iter().any(|e| matches!(e, Entry::Clean(..)))
                    && let Err(e) = self.files.close(d).await
                {
                    return Output::Written(Err(e), self.full);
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
            Job::Capacity(now) => {
                if let Err(e) = self.files.tick(d, now).await {
                    if let Err(error) = self.files.abandon(d, now).await {
                        return Output::Fatal(error);
                    }
                    self.full = true;
                    return Output::Capacity(Err(e));
                }
                step().await;
                let full = d.full(0, self.full);
                self.full = full.as_ref().copied().unwrap_or(true);
                return Output::Capacity(full);
            }
        };
        if result
            .as_ref()
            .is_err_and(|e| e.kind() == ErrorKind::StorageFull)
        {
            self.full = true;
        }
        Output::Written(result, self.full)
    }
}

pub(crate) trait Driver: Send {
    fn write(&mut self, job: Job);
    fn read(&mut self, ticket: Ticket, scan: Scan) -> Result<(), StoreError>;
    fn next(&mut self) -> Option<Output>;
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
    fn read(&mut self, ticket: Ticket, scan: Scan) -> Result<(), StoreError> {
        let slot = self
            .reading
            .iter()
            .position(Option::is_none)
            .ok_or(StoreError::Busy)?;
        let d = self.device.clone();
        let mut buf = std::mem::take(&mut self.slots[slot]);
        self.reading[slot] = Some(Box::pin(async move {
            let output = Output::Read(ticket, scan.run_on(&d, &mut buf).await);
            (output, buf)
        }));
        Ok(())
    }
    fn next(&mut self) -> Option<Output> {
        self.results.pop_front()
    }
    fn step(&mut self, worker: Worker) -> bool {
        match worker {
            Worker::Flusher => {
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
        }
        true
    }
}
