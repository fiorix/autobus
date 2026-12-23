//! The replicated registry of autobus.
//!
//! [`Registry`] is the state machine: it applies ordered proposals to
//! replicated state and is a pure function of them. Everything that
//! touches time, files or threads is built around it and never inside it.
//!
//! [`LocalRegistry`] keeps one in a directory for a cluster with a single
//! voter and implements the client side of the registry. [`TickTimer`]
//! tells its host when to advance registry time.

#![warn(missing_docs)]

mod apply;
mod client;
mod consensus;
mod engine;
mod files;
mod log;
mod machine;
mod placement;
mod recovery;
mod state;
#[cfg(any(test, feature = "testing"))]
mod testing;
#[cfg(test)]
mod tests;
mod tick;
mod view;

pub use client::LocalRegistry;
pub use log::OpenError;
pub use machine::{
    ApplyError, Entry, Registry, SlotEntries, SnapshotError, StateDigest, decode_proposal,
};
pub use state::SCHEMA_VERSION;
#[cfg(any(test, feature = "testing"))]
pub use testing::TestNode;
pub use tick::TickTimer;
