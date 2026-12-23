//! Append-only local storage for autobus. The host serializes calls to
//! [Store](crate::Store) and supplies monotonic time. See [Memory] for
//! deterministic scheduling and crash injection.

#![warn(missing_docs)]

mod block;
mod engine;
mod io;
mod journal;
mod memory;
mod partition;
mod read;
mod worker;

pub use engine::Store;
pub use memory::{Fault, Memory};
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
    /// Byte budget per write buffer.
    pub buffer_bytes: usize,
    /// Recently flushed payloads kept hot.
    pub tail_bytes: usize,
    /// Maximum encoded block and index segment span.
    pub segment_bytes: usize,
    /// Maximum size of one partition.
    pub partition_bytes: u64,
    /// Maximum size of one partition index.
    pub index_bytes: u64,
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
    /// Number of concurrent blocking readers.
    pub cold_slots: usize,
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
            partition_bytes: 8 << 30,
            index_bytes: 1 << 30,
            allocation_step: 64 << 20,
            checkpoint_bytes: 16 << 20,
            flush_interval: Duration::from_secs(1),
            quiesce_after: Duration::from_secs(30),
            partition_age: Duration::from_secs(3600),
            cold_slots: 2,
            reserve_pct: 5,
            meta_reserve: 1 << 30,
        }
    }
}

impl Config {
    fn validate(&self, align: usize) -> std::io::Result<()> {
        // An ID may occupy almost all the original header budget and
        // occurs independently in the record and in its block summary.
        let max = 3 * self.max_payload as u64 + 1024;
        if self.shards == 0
            || self.shards > autobus_core::registry::MAX_SHARDS
            || self.max_payload == 0
            || self.segment_bytes > 64 << 20
            || !(self.segment_bytes).is_multiple_of(align)
            || (self.segment_bytes as u64) < max
            || (self.buffer_bytes as u64) < max
            || self.partition_bytes < self.segment_bytes as u64
            || self.index_bytes < self.segment_bytes as u64
            || self.allocation_step == 0
            || !self.allocation_step.is_multiple_of(align as u64)
            || self.checkpoint_bytes == 0
            || self.cold_slots == 0
            || self.cold_slots > 256
            || self.reserve_pct >= 100
            || self.flush_interval.is_zero()
            || self.partition_age.is_zero()
        {
            return Err(io::invalid(
                "invalid storage limits or maximum record does not fit",
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
