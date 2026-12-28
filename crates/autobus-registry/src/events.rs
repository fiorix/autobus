//! What a registry tells its client.

use std::sync::Arc;

use autobus_core::registry::{Changed, RegistryEvent, RegistryView};

/// Lets the newest state take the place of the one that was announced
/// before it, unless something stands between them that is about the older
/// one. A view can take half a mebibyte, and without this a client that is
/// slow to ask would find one for every slot. Returns what could not be
/// joined.
pub(crate) fn join_applied<'a>(
    newest_first: impl Iterator<Item = &'a mut RegistryEvent>,
    view: Arc<RegistryView>,
    changed: Changed,
) -> Option<(Arc<RegistryView>, Changed)> {
    for event in newest_first {
        match event {
            RegistryEvent::Applied {
                view: announced,
                changed: so_far,
            } => {
                *announced = view;
                join(so_far, changed);
                return None;
            }
            // They mean the same whatever state is known by then.
            RegistryEvent::Leads(_)
            | RegistryEvent::DialsFew(_)
            | RegistryEvent::ProbeNode { .. }
            | RegistryEvent::Refused { .. }
            | RegistryEvent::Unknown { .. } => {}
            // Whoever reads what came of a proposal has to have seen the state
            // behind its slot, and a later one shows that as well.
            RegistryEvent::Completed { .. } => {}
            // Whether voters hold all depends on who votes, and what is said
            // of it before a barrier is about the state which that proves.
            // What was rehearsed was tried on the state of that moment. So
            // all of these stay behind the state that they are about.
            _ => break,
        }
    }
    Some((view, changed))
}

fn join(so_far: &mut Changed, more: Changed) {
    so_far.all |= more.all;
    so_far.cluster |= more.cluster;
    so_far.keys |= more.keys;
    add(&mut so_far.nodes, more.nodes);
    add(&mut so_far.shards, more.shards);
}

fn add<T: Ord>(so_far: &mut Vec<T>, more: Vec<T>) {
    if !more.is_empty() {
        so_far.extend(more);
        so_far.sort();
        so_far.dedup();
    }
}
