//! The flusher exclusively owns allocation, journal order and durability.

use std::collections::VecDeque;
use std::future::Future;
use std::io::{self, ErrorKind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::Poll;

use autobus_core::store::{StoreError, Ticket};

use crate::io::{Device, poll, step};
use crate::journal::{Entry, Journal};
use crate::partition::{Block, Flush, Partitions};
use crate::read::{self, Scan};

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
    Capacity,
}

pub(crate) enum Output {
    Written(io::Result<Vec<Arc<Block>>>),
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
            Job::Journal(entries) => self.journal.append(d, entries).await.map(|()| Vec::new()),
            Job::Flush(flush) => self.files.flush(d, &mut self.journal, &flush).await,
            Job::Capacity => {
                step().await;
                let full = d.full(0, self.full);
                if let Ok(value) = full {
                    self.full = value;
                }
                return Output::Capacity(full);
            }
        };
        if result
            .as_ref()
            .is_err_and(|e| e.kind() == ErrorKind::StorageFull)
        {
            self.full = true;
        }
        Output::Written(result)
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
    device: Device,
    writer: Option<Writer>,
    writing: Option<Task<(Writer, Output)>>,
    reading: Vec<Option<Task<Output>>>,
    results: VecDeque<Output>,
}

impl Manual {
    pub fn new(writer: Writer) -> Self {
        let slots = writer.files.config.cold_slots;
        Self {
            device: writer.device.clone(),
            writer: Some(writer),
            writing: None,
            reading: (0..slots).map(|_| None).collect(),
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
            .iter_mut()
            .find(|s| s.is_none())
            .ok_or(StoreError::Busy)?;
        let d = self.device.clone();
        *slot = Some(Box::pin(
            async move { Output::Read(ticket, scan.run(&d).await) },
        ));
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
                if let Poll::Ready(output) = poll(task.as_mut()) {
                    self.reading[n] = None;
                    self.results.push_back(output);
                }
            }
        }
        true
    }
}
