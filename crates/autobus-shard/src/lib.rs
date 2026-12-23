//! Shard protocol without IO: the sequencer, the reader and the recovery
//! coordinator as state machines over explicit inputs and outputs. The
//! storage replica they talk to is a crate of its own, re-exported here.
//!
//! Nothing here reads a clock, opens a socket or touches a file. A host
//! feeds each machine the applied registry view, peer messages, store
//! events and the current monotonic time, and carries out what it returns.
//! The same code therefore runs in the daemon and under a deterministic
//! harness.

pub mod coordinator;
pub mod reader;
pub mod sequencer;

/// The storage replica, which lives in a crate of its own.
pub use autobus_replica as replica;

#[cfg(test)]
mod closed_loop;
#[cfg(test)]
mod harness;
#[cfg(test)]
mod model;
#[cfg(test)]
mod oracle;
#[cfg(test)]
mod replica_tests;
