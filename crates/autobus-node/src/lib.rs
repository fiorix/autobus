//! The autobus node.
//!
//! [`Core`] joins the registry handle, the local store and the shard state
//! machines of one process. It does no IO of its own and reads no clock:
//! a host calls it with the current time, and it moves whatever the
//! registry and the store have reported since the last call.

mod asks;
mod bundle;
mod compare;
mod core;
mod count;
pub mod daemon;
mod disk;
mod format;
mod grants;
mod holdings;
pub mod host;
mod identity;
pub mod local;
mod look;
mod lookout;
mod mend;
mod peers;
mod piece;
mod rebind;
mod recover;
mod remote;
#[cfg(test)]
mod scratch;
mod starts;
mod trim;

pub use crate::core::{Alert, Answer, AskId, Clock, Config, Core, Outbound, Probe, ReadId, Status};
pub use crate::lookout::Lacks;

#[cfg(test)]
mod tests;
