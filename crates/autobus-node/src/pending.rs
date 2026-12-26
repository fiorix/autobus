//! Stands in for what the registry does not have yet.
use std::path::Path;

use autobus_core::id::ReplicaId;
use autobus_core::registry::Genesis;
use bytes::Bytes;

pub fn recover(_: &Path, _: &Genesis, _: &Bytes, _: ReplicaId) -> Result<(), String> {
    Err("not built yet".into())
}
