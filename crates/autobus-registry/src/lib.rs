//! The replicated registry of autobus.
//!
//! [`Registry`] is the state machine: it applies ordered proposals to
//! replicated state and is a pure function of them. Everything that
//! touches time, files or threads is built around it and never inside it.

#![warn(missing_docs)]

mod apply;
mod machine;
mod placement;
mod recovery;
mod state;
#[cfg(any(test, feature = "testing"))]
mod testing;
#[cfg(test)]
mod tests;
mod view;

pub use machine::{
    ApplyError, Entry, Registry, SlotEntries, SnapshotError, StateDigest, decode_proposal,
};
pub use state::SCHEMA_VERSION;
#[cfg(any(test, feature = "testing"))]
pub use testing::TestNode;
