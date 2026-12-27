//! One owner per stream, a fixed number of read slots and a shared
//! completion queue. The owner never waits for a worker in submit or poll.

use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::task::Waker;
use std::thread::{self, JoinHandle};
use std::time::Instant;

use autobus_core::store::{StoreError, Ticket};

use crate::batch::Chunk;
use crate::check::{Check, Checked, pause};
use crate::io::{ReadSlot, Role, finish};
use crate::partition;
use crate::worker::{Driver, Job, Look, Output, Worker, Writer};

// A read slot that is free again, with the memory that it keeps.
struct Slot {
    number: usize,
    bytes: usize,
}

// The one that reads all files through comes behind the read slots.
const CHECKER: usize = usize::MAX;

pub(crate) struct Threaded {
    writer: Option<Sender<Job>>,
    readers: Vec<Sender<(Ticket, Look)>>,
    available: Vec<usize>,
    freer: Option<Sender<Vec<Chunk>>>,
    // What it was given and has not done, and how much that may be.
    unfreed: Arc<AtomicUsize>,
    most_unfreed: usize,
    remover: Option<Sender<u64>>,
    checker: Option<Sender<Box<Check>>>,
    results: Receiver<(Option<Slot>, Output)>,
    // What each read slot kept when it was last done.
    memory: Vec<usize>,
    piece: usize,
    threads: Vec<JoinHandle<()>>,
}

impl Threaded {
    pub fn new(mut writer: Writer, waker: Waker) -> io::Result<Self> {
        let slots = writer.files.config.cold_slots;
        let check_pct = writer.files.config.check_pct;
        let buffer_bytes = writer.files.config.buffer_bytes;
        let device = writer.device.only(Role::Read);
        let files = writer.device.only(Role::Remove);
        let checked = writer.device.only(Role::Check);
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
        let (freer, waste) = mpsc::channel::<Vec<Chunk>>();
        let unfreed = Arc::new(AtomicUsize::new(0));
        let left = unfreed.clone();
        // To free the records of a flush takes longer than to take in as many.
        // Neither those who append nor the next flush wait for that.
        let freeing = thread::Builder::new()
            .name("autobus-free".into())
            .spawn(move || {
                for chunk in waste.into_iter().flatten() {
                    let bytes = chunk.bytes;
                    // It is gone after this, whatever its memory says to that.
                    let _freed = catch_unwind(AssertUnwindSafe(|| drop(chunk)));
                    left.fetch_sub(bytes, Ordering::Relaxed);
                }
            })?;
        let (remover, parts) = mpsc::channel();
        let send = done.clone();
        let wake = waker.clone();
        // Freeing a large file takes a while, and a flush must not wait.
        let removing = thread::Builder::new()
            .name("autobus-remove".into())
            .spawn(move || {
                for part in parts {
                    let removal = || finish(partition::remove(&files, part));
                    let result = catch_unwind(AssertUnwindSafe(removal))
                        .unwrap_or_else(|_| Err(io::Error::other("remover panicked")));
                    if send.send((None, Output::Removed(part, result))).is_err() {
                        break;
                    }
                    wake.wake_by_ref();
                }
            })?;
        let (checker, checks) = mpsc::channel::<Box<Check>>();
        let send = done.clone();
        let wake = waker.clone();
        let checking = thread::Builder::new()
            .name("autobus-check".into())
            .spawn(move || {
                let mut buf = ReadSlot::default();
                for check in &checks {
                    let since = Instant::now();
                    let run = || finish(check.run_on(&checked, &mut buf));
                    let (result, bytes) =
                        catch_unwind(AssertUnwindSafe(run)).unwrap_or_else(|_| {
                            buf = ReadSlot::default();
                            (Checked::Failed(io::Error::other("checker panicked")), 0)
                        });
                    // Nothing comes while one is on its way, so this ends
                    // early only if the store is closed.
                    let rest = checks.recv_timeout(pause(since.elapsed(), check_pct));
                    if matches!(rest, Err(RecvTimeoutError::Disconnected)) {
                        break;
                    }
                    let free = Slot {
                        number: CHECKER,
                        bytes: buf.bytes(),
                    };
                    if send
                        .send((Some(free), Output::Checked(result, bytes)))
                        .is_err()
                    {
                        break;
                    }
                    wake.wake_by_ref();
                }
            })?;
        let mut driver = Self {
            writer: Some(tx),
            freer: Some(freer),
            unfreed,
            most_unfreed: buffer_bytes,
            remover: Some(remover),
            checker: Some(checker),
            readers: vec![],
            available: (0..slots).rev().collect(),
            results,
            memory: vec![0; slots],
            piece: 0,
            threads: vec![flusher, freeing, removing, checking],
        };
        for slot in 0..slots {
            let (tx, rx) = mpsc::channel::<(Ticket, Look)>();
            let send = done.clone();
            let wake = waker.clone();
            let device = device.clone();
            let reader = thread::Builder::new()
                .name(format!("autobus-cold-{slot}"))
                .spawn(move || {
                    let mut slot_buf = ReadSlot::default();
                    for (ticket, look) in rx {
                        let counts = matches!(look, Look::Count(_));
                        let output = catch_unwind(AssertUnwindSafe(|| {
                            finish(look.run_on(ticket, &device, &mut slot_buf))
                        }))
                        .unwrap_or_else(|_| {
                            slot_buf = ReadSlot::default();
                            match counts {
                                true => Output::Counted(ticket, StoreError::Io.into()),
                                false => Output::Read(ticket, StoreError::Io.into()),
                            }
                        });
                        let bytes = slot_buf.bytes();
                        let free = Slot {
                            number: slot,
                            bytes,
                        };
                        if send.send((Some(free), output)).is_err() {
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
    fn read(&mut self, ticket: Ticket, look: Look) -> Result<(), StoreError> {
        let slot = self.available.pop().ok_or(StoreError::Busy)?;
        self.readers[slot]
            .send((ticket, look))
            .map_err(|_| StoreError::Io)
    }
    fn free(&mut self, chunks: Vec<Chunk>) {
        let bytes = chunks.iter().map(|chunk| chunk.bytes).sum();
        let waiting = self.unfreed();
        // This is far quicker than anybody who appends, unless the thread gets
        // no time. Then it is better to wait here than to run out of memory.
        if chunks.is_empty() || waiting > 0 && waiting + bytes > self.most_unfreed {
            return;
        }
        self.unfreed.fetch_add(bytes, Ordering::Relaxed);
        let freer = self.freer.as_ref().expect("owned until drop");
        if freer.send(chunks).is_err() {
            // The thread is gone, and all that it was given went with it. These
            // are free by now as well.
            self.unfreed.store(0, Ordering::Relaxed);
        }
    }
    fn unfreed(&self) -> usize {
        self.unfreed.load(Ordering::Relaxed)
    }
    fn remove(&mut self, part: u64) {
        let remover = self.remover.as_ref().expect("owned until drop");
        remover.send(part).expect("it runs until the sender closes");
    }
    fn check(&mut self, check: Box<Check>) {
        let checker = self.checker.as_ref().expect("owned until drop");
        checker
            .send(check)
            .expect("it runs until the sender closes");
    }
    fn next(&mut self) -> Option<Output> {
        let (slot, out) = self.results.try_recv().ok()?;
        match slot {
            Some(Slot { number, bytes }) if number == CHECKER => self.piece = bytes,
            Some(Slot { number, bytes }) => {
                self.available.push(number);
                self.memory[number] = bytes;
            }
            None => {}
        }
        Some(out)
    }
    fn read_memory(&self) -> usize {
        self.memory.iter().sum::<usize>() + self.piece
    }
    fn step(&mut self, _: Worker) -> bool {
        false
    }
}

impl Drop for Threaded {
    fn drop(&mut self) {
        self.writer.take();
        self.freer.take();
        self.remover.take();
        self.checker.take();
        self.readers.clear();
        for handle in self.threads.drain(..) {
            if handle.join().is_err() {
                eprintln!("storage worker panicked");
            }
        }
    }
}
