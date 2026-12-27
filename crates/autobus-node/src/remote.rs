//! Where a read finds a stretch, and what it takes from another node.
//!
//! A node serves any queue, also of a shard it holds nothing of. What may
//! be released it knows from the registry and from the sequencer of the
//! open epoch. Where the records are, the registry says too.

use std::collections::BTreeSet;

use autobus_core::id::{EpochKey, Incarnation, NodeId, Offset};
use autobus_core::range::{OffsetRange, retained, union, without};
use autobus_core::registry::{EpochView, NodeState, Phase, RegistryView};
use autobus_core::store::{ReadItems, ReadOp, ReadPage, Select};

/// A node that has records of a stretch from its first offset on.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Holder {
    /// The boot that holds the store now.
    pub boot: Incarnation,
    /// How far it has them, within the stretch.
    pub through: Offset,
}

/// Who can serve the stretch `wanted`, in the order to ask: this node, then
/// those of its zone, then the others, and of each the ones that count as
/// up before the ones that do not. `saved` is the most this node can vouch
/// for in its own copy, where its store came back without its tail.
///
/// Whoever said that it lacks the first record comes after all others, and
/// is asked nevertheless: a node can name good records as lacking. Whoever
/// lacks a later one is asked for what is before that.
///
/// A recovered epoch is where its recorded locations say. Before that the
/// members have it. Bytes that a node has beside that are not on record,
/// and nobody has checked them.
pub(crate) fn holders(
    view: &RegistryView,
    epoch: &EpochView,
    wanted: OffsetRange,
    me: NodeId,
    saved: Option<Offset>,
) -> Vec<Holder> {
    let Some(generation) = view.active_generation() else {
        return Vec::new();
    };
    let zone = view.nodes.get(&me).and_then(|node| node.zone.as_ref());
    let mut found = Vec::new();
    for (id, node) in view.nodes.iter() {
        let recovered = epoch.phase == Phase::Recovered;
        let mut held = if recovered {
            // One node can have the stretch in pieces that touch.
            let ranges = epoch.locations.iter().filter(|copy| copy.node == *id);
            let pieces = union(ranges.map(|copy| copy.range).collect());
            pieces
                .iter()
                .find(|piece| piece.contains(wanted.first()))
                .map(|piece| piece.last())
        } else {
            epoch.replica(*id).map(|_| wanted.last())
        };
        if *id == me && !recovered {
            held = held.map(|last| saved.map_or(last, |cap| cap.min(last)));
        }
        // One that has not run since the cluster was recovered cannot answer.
        let boot = view
            .incarnation(*id)
            .filter(|boot| boot.generation == generation);
        let gone = matches!(node.state, NodeState::Blocked | NodeState::Removed);
        if let Some((boot, last)) = boot.zip(held)
            && last >= wanted.first()
            && !gone
            && !view.is_banned(boot)
        {
            let near = zone.is_some() && node.zone.as_ref() == zone;
            // The sequencer knows the latest commit first.
            let sequences = !recovered && epoch.sequencer == boot;
            let mut through = last.min(wanted.last());
            let mut holes = epoch.lacks(*id).iter();
            let hole = holes.find(|hole| hole.last() >= wanted.first());
            let lacks = hole.is_some_and(|hole| hole.contains(wanted.first()));
            if let Some(hole) = hole.filter(|hole| !lacks && hole.first() <= through) {
                let before = Offset::new(hole.first().get() - 1);
                through = before.unwrap_or(wanted.first());
            }
            let rank = (lacks, *id != me, !near, !node.up, !sequences);
            found.push((rank, Holder { boot, through }));
        }
    }
    found.sort_by_key(|(rank, holder)| (*rank, holder.boot.node));
    found.into_iter().map(|(_, holder)| holder).collect()
}

/// Whether `epoch`, which is being closed, may still need the node `me`
/// while that one stops. `lacks` says what its store does not have.
///
/// A store that is about to close takes no copy any more. Where it lacks
/// some of what is wanted, its copy cannot count before the node is back,
/// and the node is back the sooner the less it waits. Then all it can do is
/// hand over what no other node that is up is known to have.
pub(crate) fn needs(
    view: &RegistryView,
    epoch: &EpochView,
    me: NodeId,
    lacks: &dyn Fn(EpochKey, &[OffsetRange]) -> Vec<OffsetRange>,
) -> bool {
    let Some(decision) = &epoch.decision else {
        return epoch.replica(me).is_some() || epoch.sequencer.node == me;
    };
    // Nobody is told of a loss before the sequencer said that it stopped.
    if epoch.sequencer.node == me && !epoch.stopped && !decision.losses.is_empty() {
        return true;
    }
    let wanted = retained(epoch.repair_from(), decision.end, &decision.losses);
    let mut only_here = without(&wanted, &lacks(epoch.key, &wanted));
    if only_here == wanted {
        return true;
    }
    for (id, node) in view.nodes.iter() {
        if *id != me && node.up {
            let there = without(&epoch.on_record(*id), epoch.lacks(*id));
            only_here = without(&only_here, &there);
        }
    }
    !only_here.is_empty()
}

/// Where in `wanted` the next copy begins, if nobody has its first offset.
/// Those of the nodes in `failed` do not count.
pub(crate) fn next_copy(
    epoch: &EpochView,
    wanted: OffsetRange,
    failed: &BTreeSet<NodeId>,
) -> Option<Offset> {
    let copies = epoch.locations.iter();
    let copies = copies.filter(|copy| !failed.contains(&copy.node));
    let starts = copies.map(|copy| copy.range.first());
    let within = starts.filter(|at| *at > wanted.first() && *at <= wanted.last());
    within.min().filter(|_| epoch.phase == Phase::Recovered)
}

/// Whether `page` can be an answer to `op`. A page of the own store is
/// taken as it is. One of another node is taken only if it is what was
/// asked for: records of the queue and the epoch, in order, inside the
/// stretch that was scanned and within the room that was given. It has to
/// bring the read forward, too.
pub(crate) fn answers(op: &ReadOp, page: &ReadPage) -> bool {
    let (ReadItems::Records(records), Select::Queue(queue)) = (&page.items, &op.select) else {
        return false;
    };
    let mut last = op.after;
    let mut bytes = 0u64;
    for record in records {
        let position = record.position();
        let ours = position.epoch_key(op.key.shard) == op.key && record.queue() == queue;
        if !ours || position.offset() <= last {
            return false;
        }
        last = position.offset();
        bytes = bytes.saturating_add(record.encoded_len() as u64);
    }
    let scanned = page.scanned_through;
    scanned > op.after
        && scanned <= op.through
        && last <= scanned
        && records.len() as u64 <= u64::from(op.max_items)
        && bytes <= op.max_bytes
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use autobus_core::id::{
        ClusterId, Epoch, EpochKey, GenerationId, NodeKey, ReplicaId, Roles, ShardId, Slot,
    };
    use autobus_core::position::Position;
    use autobus_core::queue::QueueName;
    use autobus_core::range::LossRange;
    use autobus_core::record::{Record, RecordFields};
    use autobus_core::registry::{ClusterView, Decision, Lacking, Location, NodeView, Settings};
    use autobus_core::time::MonoTime;
    use bytes::Bytes;

    use super::*;

    const GENERATION: GenerationId = GenerationId([7; 16]);

    fn offset(value: u64) -> Offset {
        Offset::new(value).expect("offset")
    }

    fn boot(node: u64) -> Incarnation {
        Incarnation {
            generation: GENERATION,
            node: NodeId(node),
            boot_slot: Slot(10 + node),
        }
    }

    fn key(epoch: u32) -> EpochKey {
        EpochKey {
            generation: GENERATION,
            shard: ShardId(0),
            epoch: Epoch::new(epoch).expect("epoch"),
        }
    }

    fn stretch(after: u64, through: u64) -> ReadOp {
        ReadOp {
            key: key(1),
            after: offset(after),
            through: offset(through),
            select: Select::Queue(QueueName::new("orders").expect("a name")),
            start_ms: None,
            max_items: 3,
            max_bytes: 1_000,
            deadline: MonoTime::ZERO,
        }
    }

    // Nodes 1 to 5, each at its boot; `zones` names the zone of each.
    fn view(zones: &str) -> RegistryView {
        let node = |(at, zone): (usize, char)| {
            let id = at as u64 + 1;
            let view = NodeView {
                replica: ReplicaId(id as u32),
                rebind: None,
                key: NodeKey([id as u8; 32]),
                url: String::new(),
                zone: Some(zone.to_string()),
                roles: Roles::ALL,
                weight: 1,
                state: NodeState::Active,
                up: true,
                boot: Some(boot(id).boot_slot),
                binary: None,
                stopped: false,
                compared: false,
                suspected_by: BTreeMap::new(),
                banned: Vec::new(),
                changed: Slot(0),
                full: false,
            };
            (NodeId(id), view)
        };
        RegistryView {
            applied: Slot(30),
            time_ms: 0,
            tick_seq: 0,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([1; 16]),
                cluster_version: 1,
                generations: vec![GENERATION],
                begins: vec![Slot(0)],
                destroyed: std::collections::BTreeSet::new(),
                admins_only: false,
                shard_count: 1,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                voters: vec![ReplicaId(1)],
                change: None,
                configured: Slot(0),
                elected: Slot(0),
                rebalance: None,
            }),
            nodes: Arc::new(zones.chars().enumerate().map(node).collect()),
            keys: Arc::default(),
            tokens: Arc::default(),
            shards: Vec::new(),
        }
    }

    // An epoch of nodes 1 to 3 that node 2 sequences.
    fn epoch(phase: Phase, copies: &[(u64, u64, u64)]) -> EpochView {
        EpochView {
            key: key(1),
            sequencer: boot(2),
            replicas: vec![boot(1), boot(2), boot(3)],
            dedup_window_ms: 0,
            created: Slot(20),
            floor: Offset::ZERO,
            superseded: None,
            phase,
            last_transition_ms: 0,
            fenced: Vec::new(),
            committed_prefix: Offset::ZERO,
            durable: vec![Offset::ZERO; 3],
            decision: None,
            stopped: false,
            recovered: None,
            locations: copies
                .iter()
                .map(|(node, first, last)| Location {
                    node: NodeId(*node),
                    range: OffsetRange::new(offset(*first), offset(*last)).expect("range"),
                })
                .collect(),
            lacking: Vec::new(),
            evidence: Arc::default(),
        }
    }

    fn asked(
        view: &RegistryView,
        epoch: &EpochView,
        op: &ReadOp,
        me: u64,
        saved: Option<u64>,
    ) -> Vec<(u64, u64)> {
        let wanted = OffsetRange::after(op.after, op.through).expect("a stretch");
        holders(view, epoch, wanted, NodeId(me), saved.map(offset))
            .iter()
            .map(|holder| (holder.boot.node.0, holder.through.get()))
            .collect()
    }

    #[test]
    fn a_node_reads_its_own_copy_then_its_zone_then_the_rest() {
        let open = epoch(Phase::Open, &[]);
        let op = stretch(0, 9);
        // Node 3 has a copy, and node 1 is in its zone.
        assert_eq!(
            asked(&view("abaab"), &open, &op, 3, None),
            [(3, 9), (1, 9), (2, 9)]
        );
        // Node 5 has none. Its zone has node 2.
        assert_eq!(
            asked(&view("abaab"), &open, &op, 5, None),
            [(2, 9), (1, 9), (3, 9)]
        );
        // Of equals the sequencer comes first, and one that counts as
        // down comes last and is asked all the same.
        let mut nodes = view("aaaaa");
        let mut known = (*nodes.nodes).clone();
        known.get_mut(&NodeId(1)).expect("node 1").up = false;
        nodes.nodes = Arc::new(known.clone());
        assert_eq!(asked(&nodes, &open, &op, 5, None), [(2, 9), (3, 9), (1, 9)]);
        // Nobody asks a node that was removed, or a boot that is banned.
        known.get_mut(&NodeId(1)).expect("node 1").state = NodeState::Removed;
        known.get_mut(&NodeId(3)).expect("node 3").banned = vec![boot(3)];
        nodes.nodes = Arc::new(known);
        assert_eq!(asked(&nodes, &open, &op, 5, None), [(2, 9)]);
    }

    #[test]
    fn a_node_that_stops_is_needed_for_its_word_its_copy_and_what_only_it_has() {
        let nodes = view("aaaaa");
        let range = |(first, last)| OffsetRange::new(offset(first), offset(last)).expect("range");
        // Whether `me` is needed, with a store that lacks `gone`.
        let asks = |nodes: &RegistryView, closed: &EpochView, me: u64, gone: &[(u64, u64)]| {
            let gone: Vec<OffsetRange> = gone.iter().copied().map(range).collect();
            let lacks = |_: EpochKey, of: &[OffsetRange]| {
                let here = without(of, &gone);
                without(of, &here)
            };
            needs(nodes, closed, NodeId(me), &lacks)
        };
        // As long as no end is fixed, every member has a word to give.
        let mut closed = epoch(Phase::Closing, &[]);
        assert!(asks(&nodes, &closed, 1, &[(1, 9)]));
        assert!(!asks(&nodes, &closed, 4, &[(1, 9)]));
        // Nodes 2 and 3 have all nine, node 1 has eight.
        closed.phase = Phase::Decided;
        closed.durable = vec![Offset::ZERO, offset(9), offset(9)];
        closed.decision = Some(Decision {
            decided_at: Slot(25),
            version: 0,
            end: offset(9),
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: None,
        });
        assert!(asks(&nodes, &closed, 1, &[]), "its copy counts");
        assert!(!asks(&nodes, &closed, 1, &[(9, 9)]));
        assert!(!asks(&nodes, &closed, 4, &[(1, 9)]));
        // What the others lack, or what is on a node that is down, is only
        // here.
        closed.lacking = vec![Lacking {
            node: NodeId(3),
            ranges: vec![range((4, 5))],
            at: Slot(25),
        }];
        assert!(!asks(&nodes, &closed, 1, &[(9, 9)]), "node 2 has it");
        let mut known = (*nodes.nodes).clone();
        known.get_mut(&NodeId(2)).expect("node 2").up = false;
        let mut down = view("aaaaa");
        down.nodes = Arc::new(known);
        assert!(asks(&down, &closed, 1, &[(9, 9)]));
        assert!(!asks(&down, &closed, 1, &[(4, 5), (9, 9)]));
        // Before a loss is told, the sequencer has to say that it stopped.
        let decision = closed.decision.as_mut().expect("an end");
        decision.losses = vec![LossRange::bounded(range((9, 9)))];
        assert!(asks(&nodes, &closed, 2, &[(3, 5)]));
        closed.stopped = true;
        assert!(!asks(&nodes, &closed, 2, &[(3, 5)]));
    }

    #[test]
    fn a_recovered_epoch_is_where_its_locations_say() {
        // Node 1 has the start, node 4, a spare, the rest in two pieces
        // that touch, and node 3 is a member that nobody has on record.
        let closed = epoch(Phase::Recovered, &[(1, 1, 4), (4, 5, 6), (4, 7, 9)]);
        let nodes = view("aaaaa");
        assert_eq!(asked(&nodes, &closed, &stretch(0, 9), 3, None), [(1, 4)]);
        assert_eq!(asked(&nodes, &closed, &stretch(4, 9), 3, None), [(4, 9)]);
        assert_eq!(asked(&nodes, &closed, &stretch(5, 8), 4, None), [(4, 8)]);
        assert_eq!(asked(&nodes, &closed, &stretch(9, 12), 3, None), []);
    }

    #[test]
    fn whoever_lacks_a_record_is_asked_for_it_last() {
        let lacks = |node, first, last| Lacking {
            node: NodeId(node),
            ranges: vec![OffsetRange::new(offset(first), offset(last)).expect("range")],
            at: Slot(25),
        };
        for phase in [Phase::Open, Phase::Recovered] {
            let mut known = epoch(phase, &[(1, 1, 9), (2, 1, 9), (3, 1, 9)]);
            known.lacking = vec![lacks(1, 4, 6)];
            let nodes = view("aaaaa");
            let ask = |after, me| asked(&nodes, &known, &stretch(after, 9), me, None);
            // Node 1 has the first three itself.
            assert_eq!(ask(0, 1), [(1, 3), (2, 9), (3, 9)]);
            assert_eq!(ask(2, 1), [(1, 3), (2, 9), (3, 9)]);
            assert_eq!(ask(3, 1), [(2, 9), (3, 9), (1, 9)]);
            assert_eq!(ask(5, 1), [(2, 9), (3, 9), (1, 9)]);
            // Behind the hole it is as good as any.
            assert_eq!(ask(6, 1), [(1, 9), (2, 9), (3, 9)]);
        }
        // It is asked if nobody else is there: it may have the record.
        let mut known = epoch(Phase::Recovered, &[(1, 1, 9)]);
        known.lacking = vec![lacks(1, 1, 9)];
        assert_eq!(asked(&view("a"), &known, &stretch(0, 9), 1, None), [(1, 9)]);
    }

    #[test]
    fn a_store_that_lost_its_tail_serves_only_what_it_can_vouch_for() {
        let closing = epoch(Phase::Closing, &[]);
        let nodes = view("aaaaa");
        let (first, rest) = (stretch(0, 9), stretch(5, 9));
        assert_eq!(asked(&nodes, &closing, &first, 1, Some(5))[0], (1, 5));
        // Beyond that the others have it.
        assert_eq!(asked(&nodes, &closing, &rest, 1, Some(5)), [(2, 9), (3, 9)]);
    }

    fn record(name: &str, epoch: u32, at: u64) -> Record {
        let position = Position::new(GENERATION, Epoch::new(epoch).expect("epoch"), offset(at));
        Record::new(RecordFields {
            position: position.expect("position"),
            timestamp_ms: 0,
            queue: QueueName::new(name).expect("a name"),
            msg_id: None,
            headers: Bytes::new(),
            payload: Bytes::from_static(b"body"),
        })
    }

    #[test]
    fn a_page_of_another_node_has_to_be_an_answer() {
        let op = stretch(2, 9);
        let page = |scanned, records: &[Record]| ReadPage {
            items: ReadItems::Records(records.to_vec()),
            scanned_through: offset(scanned),
        };
        let ours = |at| record("orders", 1, at);
        assert!(answers(&op, &page(9, &[ours(3), ours(7)])));
        assert!(answers(&op, &page(5, &[])));
        let refused = [
            ("a page that brings the read nowhere", page(2, &[])),
            ("a scan past what was asked", page(10, &[ours(3)])),
            ("a record behind the scan", page(5, &[ours(6)])),
            ("a record the reader has", page(9, &[ours(2)])),
            ("the same record twice", page(9, &[ours(3), ours(3)])),
            ("records out of order", page(9, &[ours(4), ours(3)])),
            ("another queue", page(9, &[record("other", 1, 3)])),
            ("another epoch", page(9, &[record("orders", 2, 3)])),
            (
                "more than there is room for",
                page(9, &[ours(3), ours(4), ours(5), ours(6)]),
            ),
            (
                "another kind of page",
                ReadPage {
                    items: ReadItems::Ids(Vec::new()),
                    scanned_through: offset(9),
                },
            ),
        ];
        for (what, page) in &refused {
            assert!(!answers(&op, page), "{what}");
        }
        let small = ReadOp {
            max_bytes: 10,
            ..op
        };
        assert!(
            !answers(&small, &page(9, &[ours(3)])),
            "more bytes than asked"
        );
    }
}
