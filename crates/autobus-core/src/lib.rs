//! Shared types and contracts of autobus.
//!
//! Everything a component needs in order to talk to another lives here:
//! identifiers, positions and cursors, queue names, the record and its
//! checksum, the placement hash and the canonical encoding. The crate does
//! no IO and holds no state.

#![warn(missing_docs)]

pub mod codec;
pub mod disk;
pub mod evidence;
pub mod hash;
pub mod id;
pub mod ingress;
pub mod metrics;
pub mod peer;
pub mod position;
pub mod queue;
pub mod range;
pub mod record;
pub mod registry;
pub mod store;
pub mod time;
pub mod wire;
