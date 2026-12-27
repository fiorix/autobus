//! Append-only local storage for autobus. The host serializes calls to
//! [`Store`] through [`autobus_core::store::LocalStore`] and supplies
//! monotonic time. See [`Memory`] for deterministic scheduling and crash
//! injection.
//!
//! On Linux acquire `ProvisionLock` before creating a key or joining,
//! then turn that guard into a `StoreLock` once the node ID is known.
//! On restart acquire `StoreLock` before opening the registry. Match the
//! guard's node and store IDs against node.json, recover the registry,
//! and call `start` with those expected IDs and the event loop's waker.
//! Apply the registry through the startup report's highest slot before
//! serving. Submit BeginBoot and wait for its completion first.
//! Supply the applied recovery state with
//! [`SetPins`](autobus_core::store::StoreOp::SetPins) before serving
//! capped writes and update it even when no appends arrive.
//! [`Store::pin_usage`] reports disk allocation and pending growth.
//!
//! To see what is in a store that is not running, and what a start would do
//! to it, take a `ReadLock` instead. It writes nothing, and [`inspect`]
//! describes what it reports. Whoever changes the registry or node.json by
//! that takes the `StoreLock`, which looks into the store as well.
//!
//! Poll until empty after submissions and on wakeup. Call advance even
//! when idle. Drain closes admission. Shutdown needs outstanding reads
//! to finish, then flushes and records the clean marker. Drop the store
//! to join the workers and release their references to the locks.
//!
//! A copied block records the decision and the required registry slot.
//! An install compares overlaps, writes missing offsets, syncs and reads
//! them back before journaling completion. Startup verifies both block
//! formats. Only original blocks contribute to a member's tail. Apply
//! the registry through the reported highest slot before using copies,
//! and obtain new receipts on the current boot.
//!
//! A block has the records of an epoch in one stretch, but the blocks of a
//! member need not be in the order of the offsets. A later one can have
//! offsets that earlier ones have or skipped, also in part and beyond their
//! end. That is how records are written again whose block is damaged. Of
//! blocks with the same offset the last one counts that has it undamaged,
//! and if none has, the offset is lost. They cannot differ in more than
//! that, since an offset is given out once in an epoch. Once there are
//! copies of an epoch, the member writes no more of its own.
//!
//! Records count as damaged if they do not verify twice in a row. That does
//! not stop an epoch that is open, since they were synced: it takes more,
//! and tells how far those are durable. A seal that said that the damaged
//! ones are here is withdrawn, and the next one names them as unavailable,
//! as after a start. Stop serving on
//! [`autobus_core::store::StoreEvent::Halted`]. This is the last event,
//! even when reads are in flight. [`Store::is_halted`] stays true.
//!
//! Recovery discards a short final journal frame. It cannot distinguish
//! truncation of a synced tail from an interrupted append. A complete
//! invalid frame prevents startup. Legacy meta.head files stay unused.
//! For each store directory on ext4, Linux must report data=ordered or
//! data=journal. The unsafe filesystem override skips these checks and
//! is intended only for development and tests.

#![warn(missing_docs)]

mod block;
mod blocks;
mod check;
mod count;
mod engine;
mod index;
pub mod inspect;
mod io;
mod journal;
mod kept;
mod memory;
mod numbers;
mod packed;
mod partition;
mod pins;
mod read;
mod recent;
mod surplus;
mod trim;
mod worker;

pub use engine::Store;
#[cfg(any(test, feature = "testing"))]
pub use memory::trace;
pub use memory::{Fault, Memory};
pub use pins::PinUsage;
use std::time::Duration;
pub use worker::Worker;

/// Node-local limits. Use the cluster's actual shard count and payload
/// limit when opening the store. File limits are in bytes.
#[derive(Clone, Debug)]
pub struct Config {
    /// Number of shards, fixed by the cluster.
    pub shards: u32,
    /// Maximum headers plus payload, in bytes.
    pub max_payload: u32,
    /// Byte budget per write buffer. Each record reserves its full
    /// encoding, another copy of its ID and 128 bytes of framing.
    pub buffer_bytes: usize,
    /// Recently flushed payloads kept hot.
    pub tail_bytes: usize,
    /// Maximum encoded block and index segment span. Must be a multiple
    /// of the IO alignment and at most 64 MiB.
    pub segment_bytes: usize,
    /// Maximum size of one partition. Zero takes 1/64 of the disk that
    /// holds the data, but no less than one segment span and no more than
    /// 8 GiB. The disk is measured when the store opens, and partitions
    /// that are there already keep their size.
    pub partition_bytes: u64,
    /// Maximum size of one partition index, at least four segment spans.
    /// Zero takes 1/8 of a partition, from 256 MiB to 1 GiB.
    pub index_bytes: u64,
    /// Node budget for files held by recovery, including reservations
    /// for growth. Zero disables capped writes. Recovery itself can
    /// always pin existing data and install copies.
    ///
    /// Without a budget the disk sets the limit. Capped writes may
    /// reserve half of what is free above the reserve at the time, and
    /// files that are held already do not count, since the space they
    /// take is not free any more.
    pub max_pinned_partition_bytes: Option<u64>,
    /// Allocate disk space in increments of this size.
    pub allocation_step: u64,
    /// Journal size at which a checkpoint is installed.
    pub checkpoint_bytes: usize,
    /// Maximum interval between nonempty buffer swaps.
    pub flush_interval: Duration,
    /// Idle interval before a fully flushed epoch can quiesce.
    pub quiesce_after: Duration,
    /// Maximum partition lifetime.
    pub partition_age: Duration,
    /// Number of concurrent blocking readers. Each keeps one aligned
    /// buffer, grown on demand and shared between data and index reads.
    pub cold_slots: usize,
    /// The percentage of its time that the disk may spend on reading all
    /// files through, to find damage before somebody wants the record. A
    /// file is read a day after something was written to it and then once a
    /// week, a piece of 1 MiB at a time with a pause behind it. At 100 the
    /// pauses are as short as they get, and zero turns it off.
    pub check_pct: u8,
    /// Requested free space reserve as a percentage.
    pub reserve_pct: u8,
    /// Bytes reserved for metadata.
    pub meta_reserve: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            shards: 256,
            max_payload: 1 << 20,
            buffer_bytes: 256 << 20,
            tail_bytes: 256 << 20,
            segment_bytes: 64 << 20,
            partition_bytes: 0,
            index_bytes: 0,
            max_pinned_partition_bytes: None,
            allocation_step: 64 << 20,
            checkpoint_bytes: 16 << 20,
            flush_interval: Duration::from_secs(1),
            quiesce_after: Duration::from_secs(30),
            partition_age: Duration::from_secs(3600),
            cold_slots: 2,
            check_pct: 10,
            reserve_pct: 5,
            meta_reserve: 1 << 30,
        }
    }
}

const MAX_BLOCK: usize = 64 << 20;

impl Config {
    // A capped write reserves a whole partition with its index. Files of
    // full size would keep a small disk from ever taking one.
    fn fit(mut self, d: &io::Device) -> std::io::Result<Self> {
        const GIB: u64 = 1 << 30;
        if self.partition_bytes == 0 {
            self.partition_bytes = (d.capacity()? / 64)
                .max(self.segment_bytes as u64)
                .min(8 * GIB);
        }
        if self.index_bytes == 0 {
            self.index_bytes = (self.partition_bytes / 8).clamp(GIB / 4, GIB);
        }
        self.validate(d.alignment())?;
        Ok(self)
    }

    fn validate(&self, align: usize) -> std::io::Result<()> {
        // An ID may occupy almost all the original header budget and
        // occurs independently in the record and in its block summary.
        let max = 3 * self.max_payload as u64 + 1024;
        let segment = self.segment_bytes as u64;
        for (name, invalid) in [
            (
                "shards",
                self.shards == 0 || self.shards > autobus_core::registry::MAX_SHARDS,
            ),
            ("max_payload", self.max_payload == 0),
            (
                "segment_bytes",
                self.segment_bytes > MAX_BLOCK
                    || !self.segment_bytes.is_multiple_of(align)
                    || segment < max,
            ),
            ("buffer_bytes", (self.buffer_bytes as u64) < max),
            (
                "partition_bytes",
                self.partition_bytes < segment || self.partition_bytes > i64::MAX as u64,
            ),
            (
                "index_bytes",
                self.index_bytes < segment.saturating_mul(4) || self.index_bytes > i64::MAX as u64,
            ),
            (
                "allocation_step",
                self.allocation_step == 0 || !self.allocation_step.is_multiple_of(align as u64),
            ),
            ("checkpoint_bytes", self.checkpoint_bytes == 0),
            ("cold_slots", self.cold_slots == 0 || self.cold_slots > 256),
            ("check_pct", self.check_pct > 100),
            ("reserve_pct", self.reserve_pct >= 100),
            ("flush_interval", self.flush_interval.is_zero()),
            ("partition_age", self.partition_age.is_zero()),
        ] {
            if invalid {
                return Err(io::invalid(format!("invalid storage limit {name}")));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;

#[cfg(target_os = "linux")]
#[allow(unsafe_code)]
mod linux;
#[cfg(target_os = "linux")]
mod threaded;
#[cfg(target_os = "linux")]
pub use linux::{ProvisionLock, ReadLock, StoreLock};
