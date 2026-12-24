//! Epochs that end in every way one can: what is kept, what is given up,
//! and who is told.

use super::*;

#[test]
fn a_shard_goes_on_without_a_sequencer_that_died() {
    let mut cluster = Cluster::strict(4);
    let old = cluster.sequencer("orders").expect("an epoch");
    for _ in 0..3 {
        cluster.publish(old, "orders", None).expect("acknowledged");
    }
    cluster.crash(old);
    // Within the timeout nobody takes over: it may only be slow.
    let other = (1..=4).find(|node| *node != old).expect("another node");
    cluster.pass(4_000);
    assert_eq!(cluster.sequencer("orders"), Some(old));
    let refused = cluster.publish(other, "orders", None);
    assert!(refused.is_err(), "{refused:?}");
    // Then the voters take it down, the epoch is closed by the members
    // that are left, and the shard goes on with nothing lost.
    for _ in 0..4 {
        cluster.pass(1_000);
    }
    assert_ne!(cluster.sequencer("orders"), Some(old));
    let acked = cluster.publish(other, "orders", None);
    assert_eq!(acked, Ok((2, 1, false)));
    // The old epoch has two of its three copies, and is recovered with the
    // third: here, when the node is back.
    cluster.start(old);
    for _ in 0..3 {
        cluster.pass(1_000);
    }
    for node in 1..=4 {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1", "1:2", "1:3", "2:1"],
            "at node {node}"
        );
    }
}
