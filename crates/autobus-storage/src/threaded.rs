//! One owner per stream, a fixed number of read slots and a shared
//! completion queue. The owner never waits for a worker in submit or poll.

use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc::{self, Receiver, Sender};
use std::task::Waker;
use std::thread::{self, JoinHandle};

use autobus_core::store::{StoreError, Ticket};

use crate::io::{ReadSlot, finish};
use crate::read::Scan;
use crate::worker::{Driver, Job, Output, Worker, Writer};

pub(crate) struct Threaded {
    writer: Option<Sender<Job>>,
    readers: Vec<Sender<(Ticket, Scan)>>,
    available: Vec<usize>,
    results: Receiver<(Option<usize>, Output)>,
    threads: Vec<JoinHandle<()>>,
}

impl Threaded {
    pub fn new(mut writer: Writer, waker: Waker) -> io::Result<Self> {
        let slots = writer.files.config.cold_slots;
        let device = &writer.device;
        let device = device.for_readers().unwrap_or_else(|| device.clone());
        let (tx, rx) = mpsc::channel();
        let (done, results) = mpsc::channel();
        let wake = waker.clone();
        let send = done.clone();
        let flusher = thread::Builder::new()
            .name("autobus-flush".into())
            .spawn(move || {
                for job in rx {
                    // A partially executed write cannot safely be retried.
                    let output = catch_unwind(AssertUnwindSafe(|| finish(writer.run(job))))
                        .unwrap_or_else(|_| Output::Fatal(io::Error::other("flusher panicked")));
                    let fatal = matches!(output, Output::Fatal(_));
                    if send.send((None, output)).is_err() {
                        break;
                    }
                    wake.wake_by_ref();
                    if fatal {
                        break;
                    }
                }
            })?;
        let mut driver = Self {
            writer: Some(tx),
            readers: vec![],
            available: (0..slots).rev().collect(),
            results,
            threads: vec![flusher],
        };
        for slot in 0..slots {
            let (tx, rx) = mpsc::channel::<(Ticket, Scan)>();
            let send = done.clone();
            let wake = waker.clone();
            let device = device.clone();
            let reader = thread::Builder::new()
                .name(format!("autobus-cold-{slot}"))
                .spawn(move || {
                    let mut slot_buf = ReadSlot::default();
                    for (ticket, scan) in rx {
                        let outcome = catch_unwind(AssertUnwindSafe(|| {
                            finish(scan.run_on(&device, &mut slot_buf))
                        }))
                        .unwrap_or_else(|_| {
                            slot_buf = ReadSlot::default();
                            StoreError::Io.into()
                        });
                        let output = Output::Read(ticket, outcome);
                        if send.send((Some(slot), output)).is_err() {
                            break;
                        }
                        wake.wake_by_ref();
                    }
                })?;
            driver.readers.push(tx);
            driver.threads.push(reader);
        }
        Ok(driver)
    }
}

impl Driver for Threaded {
    fn write(&mut self, job: Job) {
        self.writer
            .as_ref()
            .expect("writer owned until drop")
            .send(job)
            .expect("flusher runs until sender closes");
    }
    fn read(&mut self, ticket: Ticket, scan: Scan) -> Result<(), StoreError> {
        let slot = self.available.pop().ok_or(StoreError::Busy)?;
        self.readers[slot]
            .send((ticket, scan))
            .map_err(|_| StoreError::Io)
    }
    fn next(&mut self) -> Option<Output> {
        let (slot, out) = self.results.try_recv().ok()?;
        self.available.extend(slot);
        Some(out)
    }
    fn step(&mut self, _: Worker) -> bool {
        false
    }
}

impl Drop for Threaded {
    fn drop(&mut self) {
        self.writer.take();
        self.readers.clear();
        for handle in self.threads.drain(..) {
            if handle.join().is_err() {
                eprintln!("storage worker panicked");
            }
        }
    }
}
