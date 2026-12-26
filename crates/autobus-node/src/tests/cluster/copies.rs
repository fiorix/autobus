//! A copy of a node's store starts under the name of the node, while nobody
//! reaches the node itself.

use super::moves::one_queue_per_shard;
use super::*;

const NAME: &str = "orders";

impl Cluster {
    // Nobody hears from the process of `node` any more, and one with `copy`
    // starts under its name.
    fn replace_by(&mut self, node: u64, copy: Memory) {
        self.crash(node);
        self.members[node as usize - 1].disk = copy;
        self.start(node);
        for _ in 0..20 {
            self.pass(1_000);
        }
    }

    // Where so many publishes were stored that a client was told of.
    fn publish_some(&mut self, count: usize) -> Vec<String> {
        let acked = std::iter::repeat_with(|| self.publish(3, NAME, None));
        let acked = acked.take(count).map(|acked| {
            let (epoch, offset, _) = acked.expect("acknowledged");
            format!("{epoch}:{offset}")
        });
        acked.collect()
    }

    // New epochs begin, and node 1 goes on in them with the boot it has.
    fn begin_anew(&mut self) {
        self.core(2).stop();
        for _ in 0..6 {
            self.pass(1_000);
        }
        self.stop(2);
        self.start(2);
        let view = self.view();
        let shard = view.shard(shard_of(&queue(NAME), SHARDS)).expect("a shard");
        let epoch = shard.current().expect("an epoch");
        assert!(epoch.created > view.nodes[&NodeId(1)].boot.expect("it runs"));
        assert!(epoch.replica(NodeId(1)).is_some());
    }
}

/// It has nothing of the epoch, and does not know that there was anything.
#[test]
fn a_copy_that_is_older_than_an_epoch_does_not_end_it() {
    let mut cluster = Cluster::new();
    let copy = cluster.copy_of(1);
    cluster.begin_anew();
    cluster.publish(3, NAME, None).expect("acknowledged");
    cluster.publish(3, NAME, None).expect("acknowledged");
    cluster.replace_by(1, copy);
    assert_eq!(cluster.read(3, NAME), ["2:1", "2:2"]);
}

/// It knows that it has not everything.
#[test]
fn a_copy_that_lacks_the_last_records_does_not_end_their_epoch() {
    let mut cluster = Cluster::new();
    cluster.begin_anew();
    cluster.publish(3, NAME, None).expect("acknowledged");
    cluster.pass(1_000);
    let copy = cluster.copy_of(1);
    cluster.publish(3, NAME, None).expect("acknowledged");
    cluster.replace_by(1, copy);
    assert_eq!(cluster.read(3, NAME), ["2:1", "2:2"]);
}

/// Nothing was sent for so long that the node noted on its disk that it has
/// all of the epoch. Then more came.
#[test]
fn a_copy_of_a_quiet_epoch_does_not_end_it() {
    let mut cluster = Cluster::new();
    cluster.begin_anew();
    let mut acked = cluster.publish_some(2);
    for _ in 0..40 {
        cluster.pass(1_000);
    }
    let copy = cluster.copy_of(1);
    acked.extend(cluster.publish_some(3));
    cluster.replace_by(1, copy);
    assert_eq!(cluster.read(3, NAME), acked);
}

/// Nobody is left that ran all the time. What the copy lacks is with the
/// others, and whatever is not is told as lost.
#[test]
fn a_copy_among_members_that_all_crashed_hides_no_loss() {
    let mut cluster = Cluster::new();
    cluster.begin_anew();
    let mut acked = cluster.publish_some(2);
    for _ in 0..40 {
        cluster.pass(1_000);
    }
    let copy = cluster.copy_of(1);
    acked.extend(cluster.publish_some(3));
    cluster.pass(1_000);
    for node in 1..=3 {
        cluster.crash(node);
    }
    cluster.members[0].disk = copy;
    for node in 1..=3 {
        cluster.start(node);
    }
    for _ in 0..20 {
        cluster.pass(1_000);
    }
    acked.push("gap>2:end".to_owned());
    assert_eq!(cluster.read(3, NAME), acked);
}

/// A process whose place in the cluster a copy has taken. It runs on, and
/// whatever it sends reaches nobody.
struct Original(Core<Stepped, Voice, TestClock>);

impl Original {
    // Cuts the process of `node` off and has one with `copy` start under its
    // name.
    fn beside(cluster: &mut Cluster, node: u64, copy: Memory) -> Self {
        let others = cluster.nodes().filter(|other| *other != node);
        let others: Vec<u64> = others.collect();
        for other in &others {
            cluster.cut(node, *other);
        }
        let member = &mut cluster.members[node as usize - 1];
        let original = member.core.take().expect("it runs");
        member.disk = copy;
        for other in &others {
            cluster.cut.remove(&(node, *other));
            cluster.cut.remove(&(*other, node));
        }
        cluster.start(node);
        Self(original)
    }

    fn publish(&mut self, cluster: &mut Cluster, name: &str) {
        cluster.token += 1;
        let publish = Publish {
            queue: queue(name),
            msg_id: None,
            headers: Bytes::new(),
            payload: Bytes::from(format!("payload-{}", cluster.token)),
            expected_generation: None,
            min_dedup_ms: None,
        };
        cluster.sent(cluster.token, &publish);
        self.0.publish(cluster.token, publish);
    }

    fn step(&mut self) {
        self.0.poll();
        for outbound in self.0.take_outbound() {
            if matches!(outbound, Outbound::To { .. }) {
                self.0.send_failed(outbound);
            }
        }
    }
}

#[test]
fn an_original_beside_its_copy_serves_nobody_and_ends_when_it_hears_of_it() {
    let mut cluster = Cluster::new();
    cluster.begin_anew();
    let names = one_queue_per_shard();
    let mut own = names
        .iter()
        .filter(|name| cluster.sequencer(name) == Some(1));
    let own = own.next().expect("it sequences a shard").clone();
    let mut acked = vec![cluster.publish(1, &own, None).expect("acknowledged")];
    cluster.pass(1_000);
    let copy = cluster.copy_of(1);
    acked.push(cluster.publish(1, &own, None).expect("acknowledged"));
    let mut original = Original::beside(&mut cluster, 1, copy);
    let by = cluster.view().nodes[&NodeId(1)].boot.expect("it runs");
    assert!(original.0.boot().is_some_and(|boot| boot.boot_slot < by));

    for second in 0..20 {
        original.publish(&mut cluster, &own);
        original.0.read(second, orders_from(ReadStart::Oldest, 0));
        original.step();
        cluster.pass(1_000);
        original.step();
        for (token, result) in original.0.take_acks() {
            assert!(result.is_err(), "{token}: {result:?}");
            let now_ms = cluster.clock.0.0.get();
            hold(cluster.log.borrow_mut().oracle.told(token, &result, now_ms));
        }
        // For a moment it may take itself for one of the cluster, as any node
        // whose links just went down.
        let served = original.0.take_reads();
        let served = served.iter().any(|(_, result)| result.is_ok());
        assert!(!served || second < 6, "after {second} s");
    }
    assert!(!original.0.is_ready());
    assert_eq!(original.0.status(), Status::Running);
    let after = cluster.publish(3, &own, None).expect("acknowledged");
    assert!(after.0 > acked[1].0, "in an epoch after it");
    acked.push(after);
    cluster.pass(1_000);

    assert!(cluster.log.borrow_mut().registry.show_replaced(NodeId(1)));
    original.step();
    let ended = Status::Halted(HaltReason::Superseded { by });
    assert_eq!(original.0.status(), ended);
    let places = acked
        .iter()
        .map(|(epoch, offset, _)| format!("{epoch}:{offset}"));
    let places: Vec<_> = places.collect();
    for node in 1..=3 {
        assert_eq!(cluster.read(node, &own), places, "by node {node}");
    }
}

/// The node has started again since it was made, so it gets no boot, and
/// nobody hears a word from it.
#[test]
fn a_copy_from_before_the_last_boot_has_no_say() {
    let mut cluster = Cluster::strict(3);
    let copy = cluster.copy_of(1);
    let own = cluster.members[0].disk.clone();
    cluster.crash(1);
    cluster.start(1);
    for _ in 0..5 {
        cluster.pass(1_000);
    }
    let acked = cluster.publish_some(2);
    let view = cluster.view();
    let last = view.nodes[&NodeId(1)].boot.expect("it runs");
    let shard = view.shard(shard_of(&queue(NAME), SHARDS)).expect("a shard");
    let written = shard.current().expect("an epoch").key;
    cluster.crash(1);
    cluster.members[0].disk = copy;
    cluster.start(1);
    let ended = Status::Halted(HaltReason::Superseded { by: last });
    assert_eq!(cluster.core(1).status(), ended);
    // That process ends, and the others go on without it.
    cluster.crash(1);
    for _ in 0..20 {
        cluster.pass(1_000);
    }
    let view = cluster.view();
    assert_eq!(view.nodes[&NodeId(1)].boot, Some(last));
    let word_of = |node| {
        let epoch = view.epoch(written).expect("on record");
        let evidence = epoch.evidence_of(NodeId(node)).expect("a member");
        evidence.reported_by
    };
    assert_eq!(word_of(1), None);
    // One that ran all the time is enough.
    assert!(word_of(2).or(word_of(3)).is_some());
    // The disk that is none comes back, and nothing is missing.
    cluster.members[0].disk = own;
    cluster.start(1);
    for _ in 0..20 {
        cluster.pass(1_000);
    }
    assert_eq!(cluster.read(3, NAME), acked);
}

/// It is asked to close an epoch before the cluster has let it in.
#[test]
fn a_copy_without_a_boot_gives_no_receipt() {
    let mut cluster = Cluster::strict(3);
    let copy = cluster.copy_of(1);
    cluster.begin_anew();
    cluster.publish_some(2);
    cluster.cut(1, 2);
    cluster.cut(1, 3);
    cluster.replace_by(1, copy);
    assert_eq!(cluster.core(1).status(), Status::Booting);
    let view = cluster.view();
    let shard = view.shard(shard_of(&queue(NAME), SHARDS)).expect("a shard");
    let mut closed = shard
        .epochs
        .iter()
        .filter(|epoch| epoch.superseded.is_some());
    let epoch = closed
        .rfind(|epoch| epoch.replica(NodeId(1)).is_some())
        .expect("one that it was a member of");
    let origin = Origin {
        peer: cluster.peer_id(2),
        class: LinkClass::Control,
        dialed: false,
        link: 1_000,
    };
    let seal = Request::Seal(Seal {
        member: Member {
            key: epoch.key,
            sequencer: epoch.sequencer,
            replica: epoch.replica(NodeId(1)).expect("a member"),
        },
        required_slot: Slot(1),
    });
    cluster.core(1).peer(origin, PeerMessage::Request(seal));
    cluster.core(1).poll();
    let said = cluster.core(1).take_outbound();
    let replies = said
        .iter()
        .filter(|out| matches!(out, Outbound::Reply { .. }));
    assert_eq!(replies.count(), 0, "{said:?}");
}
