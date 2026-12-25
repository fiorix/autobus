//! What a disk was asked and has answered.
//!
//! A disk can stop answering without failing: a call on it never returns.
//! Whoever made the call cannot say so, as its thread is the one that
//! waits. So the calls are counted where they are made, and somebody else
//! looks at the count.

use std::sync::atomic::{AtomicU64, Ordering};

/// Counts the calls to one disk, from any thread.
#[derive(Debug, Default)]
pub struct DiskCalls {
    started: AtomicU64,
    finished: AtomicU64,
}

/// How many calls to a disk were started and how many of them returned, at
/// one moment.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DiskWork {
    /// Calls that were started.
    pub started: u64,
    /// Those of them that returned, with an error or without.
    pub finished: u64,
}

/// What a store asked of its disks. What is counted together does not go on
/// while a part of it is dead, so that the one cannot hide the other.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct StoreWork {
    /// The disk with the records, as asked by the one thread that writes,
    /// with what it reads there and its syncs.
    pub writes: DiskWork,
    /// The same disk, as asked by the threads that only read. One of them
    /// can wait for a bad spot while the others go on.
    pub reads: DiskWork,
    /// The same disk, as asked by the thread that removes files whose
    /// records are all trimmed. The others go on while it waits.
    pub removals: DiskWork,
    /// The disk with the journal, also when it is the same.
    pub journal: DiskWork,
}

/// Which disk of a node is meant, by what is on it. They can all be one.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Disk {
    /// The one with the records.
    Records,
    /// The one with the store's journal.
    Journal,
    /// The one with the registry's log.
    Registry,
}

impl DiskCalls {
    /// Makes one call to the disk: one open, one read, one write or one
    /// sync, which a working disk is done with in seconds. Work of many
    /// calls that is counted as one looks like a disk that hangs.
    pub fn count<T>(&self, call: impl FnOnce() -> T) -> T {
        // Counted as returned also when the call unwinds.
        struct Returned<'a>(&'a AtomicU64);
        impl Drop for Returned<'_> {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::Release);
            }
        }
        self.started.fetch_add(1, Ordering::Relaxed);
        let _returned = Returned(&self.finished);
        call()
    }

    /// The count so far.
    pub fn work(&self) -> DiskWork {
        // In this order, so that no call is seen to return before it was
        // started.
        let finished = self.finished.load(Ordering::Acquire);
        let started = self.started.load(Ordering::Relaxed);
        DiskWork { started, finished }
    }
}

impl DiskWork {
    /// Whether the disk still has to answer a call.
    pub fn owes(self) -> bool {
        self.started > self.finished
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use super::*;

    #[test]
    fn a_call_is_owed_until_it_returns() {
        let calls = DiskCalls::default();
        assert!(!calls.work().owes());
        let during = calls.count(|| calls.work());
        assert_eq!((during.started, during.finished), (1, 0));
        assert!(during.owes());
        assert_eq!((calls.work().started, calls.work().finished), (1, 1));
        assert!(!calls.work().owes());
    }

    #[test]
    fn a_call_that_unwinds_has_returned() {
        let calls = DiskCalls::default();
        let ended = catch_unwind(AssertUnwindSafe(|| calls.count(|| panic!("a test"))));
        assert!(ended.is_err());
        assert!(!calls.work().owes());
    }

    #[test]
    fn calls_of_several_threads_never_look_returned_before_they_started() {
        let calls = DiskCalls::default();
        std::thread::scope(|scope| {
            for _ in 0..4 {
                scope.spawn(|| (0..20_000).for_each(|_| calls.count(|| ())));
            }
            for _ in 0..20_000 {
                let DiskWork { started, finished } = calls.work();
                assert!(
                    started >= finished,
                    "{started} started, {finished} returned"
                );
            }
        });
        assert_eq!(
            (calls.work().started, calls.work().finished),
            (80_000, 80_000)
        );
    }
}
