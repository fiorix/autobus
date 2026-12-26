//! Stands in for what the registry does not have yet.
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;

use autobus_core::id::{GenerationId, NodeId, ReplicaId};
use autobus_core::registry::{Genesis, RegistryView};
use autobus_core::wire::Digest;
use bytes::Bytes;

pub struct Plan {
    pub generation: GenerationId,
    pub voters: Vec<NodeId>,
    pub destroyed: BTreeSet<NodeId>,
}
pub struct Rewritten {
    pub genesis: Genesis,
    pub state: Digest,
    pub snapshot: Bytes,
    pub view: Arc<RegistryView>,
}
pub fn rewrite(_: &Bytes, _: &Genesis, _: &Plan) -> Result<Rewritten, String> {
    Err("not built yet".into())
}
pub fn view_of(_: &Bytes, _: &Genesis) -> Result<(Digest, Arc<RegistryView>), String> {
    Err("not built yet".into())
}
pub fn recover(_: &Path, _: &Genesis, _: &Bytes, _: ReplicaId) -> Result<(), String> {
    Err("not built yet".into())
}
