//! Shard protocol without IO: the sequencer, the storage replica and the
//! recovery coordinator as state machines over explicit inputs and outputs.
//!
//! Nothing here reads a clock, opens a socket or touches a file. A host
//! feeds each machine the applied registry view, peer messages, store
//! events and the current monotonic time, and carries out what it returns.
//! The same code therefore runs in the daemon and under a deterministic
//! harness.

pub mod coordinator;
pub mod reader;
pub mod replica;
pub mod sequencer;

#[cfg(test)]
mod closed_loop;
#[cfg(test)]
mod harness;
#[cfg(test)]
mod model;
#[cfg(test)]
mod oracle;
