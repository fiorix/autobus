//! The replicated registry of autobus.
//!
//! [`Registry`] is the state machine: it applies ordered proposals to
//! replicated state and is a pure function of them. Everything that
//! touches time, files or threads is built around it and never inside it.
//!
//! [`LocalRegistry`] keeps one in a directory, agrees with the other nodes
//! on what it applies, and implements the client side of the registry. It
//! reaches the others through an [`Outbox`] and is reached through its
//! [`Inbox`]. [`TickTimer`] tells its host when to advance registry time.
//!
//! [`inspect`](inspect()) looks into the directory of a registry that does
//! not run.

#![warn(missing_docs)]

mod admission;
mod apply;
mod client;
mod consensus;
mod counts;
mod descent;
mod dials;
mod digests;
mod engine;
mod events;
mod files;
mod holders;
mod inspect;
mod keys;
mod lacks;
mod liveness;
mod log;
mod machine;
mod metrics;
mod moves;
mod operator;
mod peer;
mod placement;
mod record;
mod recovery;
mod relay;
mod reports;
mod retention;
mod rewrite;
mod state;
#[cfg(any(test, feature = "testing"))]
mod testing;
#[cfg(test)]
mod tests;
mod tick;
mod transfer;
mod view;
mod voters;

pub use admission::{Admitted, token_hash};
pub use client::LocalRegistry;
pub use consensus::genesis;
pub use descent::{Departure, descends};
pub use inspect::{Export, Inspection, inspect, inspect_at};
pub use log::{OpenError, Place, Refusal, Torn};
pub use machine::{
    ApplyError, Entry, Registry, SlotEntries, SnapshotError, StateDigest, decode_proposal,
};
pub use peer::{Inbox, Outbox};
pub use record::Settled;
pub use rewrite::{Plan, RewriteError, Rewritten, last_start, rewrite, view_of};
pub use state::SCHEMA_VERSION;
#[cfg(any(test, feature = "testing"))]
pub use testing::{
    Flight, Landed, Network, OpenBarrier, ScriptedClient, ScriptedRegistry, Step, TestNode, Weather,
};
pub use tick::TickTimer;
pub use transfer::{PullError, Snapshot, SnapshotPull};
