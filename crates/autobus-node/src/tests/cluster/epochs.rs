//! Epochs that end in every way one can: what is kept, what is given up,
//! and who is told.

use autobus_core::id::Epoch;
use autobus_core::range::LossRange;
use autobus_core::record::RecordFields;
use autobus_core::registry::{
    CommitReport, DurableReport, EpochView, ExpectedState, NodeChange, Rejected, ReviewedEnd,
    StopEvidence,
};
use autobus_core::store::StoreOp;

use crate::Answer;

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

impl Cluster {
    // The epochs of the shard of a queue, the oldest first.
    pub(super) fn epochs(&self, name: &str) -> Vec<EpochView> {
        let view = self.view();
        let shard = view.shard(shard_of(&queue(name), SHARDS)).expect("known");
        shard.epochs.iter().map(|epoch| (**epoch).clone()).collect()
    }

    // The nodes with a copy of the open epoch, its sequencer first.
    fn copies(&self, name: &str) -> [u64; 3] {
        let epochs = self.epochs(name);
        let open = epochs.last().expect("an epoch");
        assert_eq!(open.phase, Phase::Open);
        let mut nodes: Vec<u64> = open.replicas.iter().map(|member| member.node.0).collect();
        nodes.sort_by_key(|node| *node != open.sequencer.node.0);
        nodes.try_into().expect("three copies")
    }

    fn seconds(&mut self, count: u64) {
        for _ in 0..count {
            self.pass(1_000);
        }
    }

    // Lets time pass until the oldest epoch of the shard of "orders" is
    // recovered, and stops there.
    fn recovered_epoch(&mut self) -> EpochView {
        for _ in 0..600 {
            let oldest = self.epochs("orders").swap_remove(0);
            if oldest.phase == Phase::Recovered {
                return oldest;
            }
            self.pass(100);
        }
        panic!("it is never recovered");
    }

    // Lets `node` say what it has to say now, and keeps back what `held`
    // picks. Everything else goes where it is sent.
    fn hold_back(&mut self, node: u64, held: impl Fn(&Outbound) -> bool) -> Vec<Outbound> {
        let mut kept = Vec::new();
        for _ in 0..3 {
            self.core(node).poll();
            self.stored(node);
            for outbound in self.core(node).take_outbound() {
                match held(&outbound) {
                    true => kept.push(outbound),
                    false => self.carry(node, outbound),
                }
            }
        }
        kept
    }

    // An admin has a node propose a command. Returns what it came to.
    fn command(&mut self, node: u64, command: Command) -> Outcome {
        let mut log = self.log.borrow_mut();
        log.registry
            .propose(NodeId(node), vec![command.clone()])
            .expect("a process that may propose");
        let before = log.applied.len();
        // One proposal lands at a time, and others may be ahead of it.
        for _ in 0..100 {
            log.serve(NodeId(node));
            let mut since = log.applied[before..].iter();
            if let Some((_, outcome)) = since.find(|(applied, _)| *applied == command) {
                return outcome.clone();
            }
        }
        panic!("it never applied: {command:?}");
    }

    // What `node` tells an admin about the oldest epoch of the shard of
    // "orders".
    fn shown(&mut self, node: u64) -> EpochView {
        self.core(node).fresh_view(50);
        self.settle();
        let answers = self.core(node).take_answers();
        let [(50, Answer::View(Ok(view)))] = &answers[..] else {
            panic!("{answers:?}");
        };
        let shard = view
            .shard(shard_of(&queue("orders"), SHARDS))
            .expect("known");
        (*shard.epochs[0]).clone()
    }

    // An admin has `node` do something, and is told what came of it.
    fn admin(&mut self, node: u64, command: Command) -> Outcome {
        self.core(node).admin(51, ADMIN, command);
        self.settle();
        let mut answers = self.core(node).take_answers();
        match answers.pop() {
            Some((51, Answer::Outcome(Ok(outcome)))) => outcome,
            other => panic!("{other:?}"),
        }
    }

    // The file and the place of the record of publish `token` on the disk
    // of a node.
    fn on_disk(&self, node: u64, token: u64) -> Option<(String, usize)> {
        let disk = &self.members[node as usize - 1].disk;
        let body = format!("payload-{token}");
        (0..64).find_map(|id| {
            let file = format!("log/p-{id:08}.data");
            let bytes = disk.bytes(&file)?;
            let mut parts = bytes.windows(body.len());
            let at = parts.position(|part| part == body.as_bytes())?;
            Some((file, at))
        })
    }

    // Flips a bit of the record of publish `token` on the disk of a node
    // that is down. Once it is up and the epoch is recovered, the node copies
    // the record again from whoever surely has it.
    fn damage(&mut self, node: u64, token: u64) {
        assert!(!self.running(node));
        self.damage_unnoticed(node, token);
    }

    // The same, also while the node runs. It finds out when it reads the
    // record.
    fn damage_unnoticed(&mut self, node: u64, token: u64) {
        let (file, at) = self.on_disk(node, token).expect("a record on that disk");
        let disk = &self.members[node as usize - 1].disk;
        disk.corrupt(&file, at, 1).expect("a byte that is there");
    }

    // The nodes with the record of publish `token` on their disks.
    fn all_with(&self, token: u64) -> BTreeSet<u64> {
        let has = |node: &u64| self.on_disk(*node, token).is_some();
        self.nodes().filter(has).collect()
    }

    // The boots that the registry knows of these nodes.
    fn boots(&self, nodes: &[u64]) -> Vec<Incarnation> {
        let view = self.view();
        let boot = |node: &u64| Incarnation {
            generation: GENERATION,
            node: NodeId(*node),
            boot_slot: view.nodes[&NodeId(*node)].boot.expect("booted"),
        };
        nodes.iter().map(boot).collect()
    }

    // Who proposed the commands that `of` picks, and what each came to.
    fn outcomes(&self, of: impl Fn(&Command) -> bool) -> Vec<(u64, Outcome)> {
        let log = self.log.borrow();
        let landed = log.registry.steps().iter().flat_map(|step| &step.landed);
        landed
            .flat_map(|landed| {
                let settled = landed.settled.as_ref().expect("on record");
                let each = landed.commands.iter().zip(&settled.outcomes);
                each.map(|(command, outcome)| (landed.node.0, command, outcome.clone()))
            })
            .filter(|(_, command, _)| of(command))
            .map(|(node, _, outcome)| (node, outcome))
            .collect()
    }

    // The node alone, from everybody else.
    pub(super) fn isolate(&mut self, node: u64) {
        for other in self.nodes().filter(|other| *other != node) {
            self.cut(node, other);
        }
    }

    // No request to close an epoch gets through to `node`, and nothing
    // else is kept from it.
    fn unasked(&mut self, node: u64) {
        for other in self.nodes().filter(|other| *other != node) {
            self.full.insert((other, node, LinkClass::Control));
        }
    }

    // Nothing that `node` asks of others arrives. It hears them.
    fn unheard(&mut self, node: u64) {
        for other in self.nodes().filter(|other| *other != node) {
            for class in [LinkClass::Control, LinkClass::Data, LinkClass::Bulk] {
                self.full.insert((node, other, class));
            }
        }
    }

    pub(super) fn reconnect(&mut self, node: u64) {
        for other in self.nodes().filter(|other| *other != node) {
            self.heal(node, other);
        }
    }
}

fn is_answer(outbound: &Outbound) -> bool {
    matches!(outbound, Outbound::Reply { .. })
}

// The member that a record is sent to be stored at.
fn store_to(outbound: &Outbound) -> Option<u64> {
    match outbound {
        Outbound::To {
            to,
            message: PeerMessage::Request(Request::Store(_)),
            ..
        } => Some(to.0),
        _ => None,
    }
}

// The tails on record of an epoch, by node, and whether each is clean.
fn tails(epoch: &EpochView) -> Vec<(u64, u64, bool)> {
    let members = epoch.replicas.iter().zip(&epoch.evidence.members);
    members
        .filter_map(|(member, known)| {
            let tail = known.tail.as_ref()?;
            Some((member.node.0, tail.tail.get(), tail.clean))
        })
        .collect()
}

#[test]
fn a_clean_handoff_ends_at_the_lowest_tail_and_forgets_what_is_above() {
    let mut cluster = Cluster::strict(3);
    let first = cluster.sequencer("orders").expect("an epoch");
    cluster
        .publish(first, "orders", Some("kept"))
        .expect("acknowledged");
    // The second record reaches the store of the sequencer and no other.
    // It asks for a new epoch when the two do not answer.
    cluster.lost.insert("Store");
    let token = cluster.submit(first, "orders", Some("cut off"));
    cluster.settle();
    cluster.lost.clear();
    let carried = cluster.carried.len();
    cluster.pass(3_001);
    // A member that had yet to hear of it is asked again in a moment.
    cluster.pass(50);
    let outcome = cluster.acked(first, token);
    assert_eq!(outcome, Some(Err(PublishError::UnknownOutcome)));
    // All three are clean, and the shortest of them holds everything that
    // was acknowledged. So nothing has to be copied or verified.
    let old = &cluster.epochs("orders")[0];
    let mut known = tails(old);
    known.sort_unstable_by_key(|(_, tail, _)| *tail);
    let lengths: Vec<_> = known
        .iter()
        .map(|(_, tail, clean)| (*tail, *clean))
        .collect();
    assert_eq!(lengths, [(1, true), (1, true), (2, true)]);
    assert_eq!(known[2].0, first);
    assert_eq!(old.phase, Phase::Recovered);
    let decision = old.decision.as_ref().expect("an end");
    assert_eq!((decision.end.get(), decision.losses.len()), (1, 0));
    let proposed = cluster.proposed();
    assert!(proposed.contains(&"SealClean"), "{proposed:?}");
    assert!(!proposed.contains(&"Decided"), "{proposed:?}");
    for kind in ["Verify", "Repair", "Fetch"] {
        assert!(!cluster.carried[carried..].contains(&kind), "{kind}");
    }
    // The message above the end is not in the log, so its ID is free. The
    // one below it is taken.
    let next = cluster.sequencer("orders").expect("an epoch");
    assert_eq!(
        cluster.publish(next, "orders", Some("cut off")),
        Ok((2, 1, false))
    );
    assert_eq!(
        cluster.publish(next, "orders", Some("kept")),
        Ok((1, 1, true))
    );
    cluster.pass(50);
    for node in 1..=3 {
        assert_eq!(cluster.read(node, "orders"), ["1:1", "2:1"], "at {node}");
    }
}

#[test]
fn a_record_whose_commit_only_its_dead_sequencer_knew_is_kept() {
    let mut cluster = Cluster::strict(4);
    let first = cluster.sequencer("orders").expect("an epoch");
    // All three store the record and its publisher is told. The members
    // never hear that it committed, and the sequencer dies.
    cluster.lost.insert("Commit");
    let acked = cluster.publish(first, "orders", Some("m"));
    assert_eq!(acked, Ok((1, 1, false)));
    cluster.crash(first);
    cluster.lost.clear();
    cluster.seconds(10);
    // The two that are left are clean, and hold it.
    let old = &cluster.epochs("orders")[0];
    assert_eq!(old.committed_prefix, Offset::ZERO);
    let decision = old.decision.as_ref().expect("an end");
    assert_eq!((decision.end.get(), decision.losses.len()), (1, 0));
    assert_eq!(old.phase, Phase::Recovered);
    // So a retry is told where the message is, and everybody reads it,
    // the node that had acknowledged it too once it is back.
    let next = cluster.sequencer("orders").expect("an epoch");
    assert_eq!(cluster.publish(next, "orders", Some("m")), Ok((1, 1, true)));
    cluster.start(first);
    cluster.seconds(5);
    for node in 1..=4 {
        assert_eq!(cluster.read(node, "orders"), ["1:1"], "at {node}");
    }
}

#[test]
fn a_message_above_a_fixed_end_is_gone_also_where_a_store_still_holds_it() {
    let mut cluster = Cluster::strict(4);
    let first = cluster.sequencer("orders").expect("an epoch");
    cluster
        .publish(first, "orders", None)
        .expect("acknowledged");
    // The sequencer stores one more, which nobody else gets, and is cut
    // off. The end is fixed without it, by the two that are left.
    cluster.lost.insert("Store");
    let token = cluster.submit(first, "orders", Some("m"));
    cluster.pass(100);
    cluster.isolate(first);
    cluster.lost.clear();
    cluster.seconds(10);
    let old = &cluster.epochs("orders")[0];
    assert_eq!(old.decision.as_ref().map(|d| d.end.get()), Some(1));
    let other = cluster.sequencer("orders").expect("an epoch");
    assert_ne!(other, first);
    // The node is back, with the record in its store. It is made the
    // sequencer, so that it looks up in that store what the shard holds.
    cluster.reconnect(first);
    cluster.seconds(5);
    let outcome = cluster.acked(first, token);
    assert_eq!(outcome, Some(Err(PublishError::UnknownOutcome)));
    assert_eq!(cluster.epochs("orders")[0].phase, Phase::Recovered);
    cluster.isolate(other);
    cluster.seconds(10);
    cluster.reconnect(other);
    cluster.seconds(5);
    assert_eq!(cluster.sequencer("orders"), Some(first));
    let acked = cluster.publish(first, "orders", Some("m"));
    let Ok((epoch, 1, false)) = acked else {
        panic!("{acked:?}");
    };
    cluster.pass(50);
    for node in 1..=4 {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1".to_owned(), format!("{epoch}:1")],
            "at {node}"
        );
    }
}

#[test]
fn nothing_follows_an_epoch_that_a_delayed_store_can_still_join() {
    let mut cluster = Cluster::strict(4);
    let [old, fenced, open] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    cluster.pass(1_000);
    // One more is on its way to one member, and never gets to the other.
    let late = cluster.submit(old, "orders", None);
    let mut on_its_way = cluster.hold_back(old, |outbound| store_to(outbound).is_some());
    on_its_way.retain(|outbound| store_to(outbound) == Some(open));
    assert_eq!(on_its_way.len(), 1);
    // The sequencer loses the voters. The member that the record goes to
    // is not reached by whoever closes the epoch, and the other one has
    // crashed and come back: it refuses the old sequencer from now on,
    // and cannot say what it had taken.
    for voter in (1..=3).filter(|voter| *voter != old) {
        cluster.cut(old, voter);
    }
    cluster.unasked(open);
    cluster.crash(fenced);
    cluster.start(fenced);
    cluster.seconds(8);
    let first = &cluster.epochs("orders")[0];
    assert_eq!(first.phase, Phase::Fenced);
    assert_eq!(first.fenced, [NodeId(fenced)]);
    // One fence is enough for the old sequencer to never commit again,
    // and not enough to publish anywhere else.
    let next = cluster.sequencer("orders").expect("an epoch");
    assert_ne!(next, old);
    let refused = Err(PublishError::RecoveryInProgress);
    assert_eq!(cluster.publish(next, "orders", None), refused);
    // For the record arrives now, and the open member takes it.
    for outbound in on_its_way {
        cluster.carry(old, outbound);
    }
    cluster.settle();
    assert_eq!(cluster.publish(next, "orders", None), refused);
    // When that member is reached it says how far the epoch goes, with
    // the late record in it. Only now does anything come after.
    cluster.full.clear();
    cluster.seconds(1);
    let first = &cluster.epochs("orders")[0];
    assert_eq!(first.decision.as_ref().map(|d| d.end.get()), Some(2));
    let acked = cluster.publish(next, "orders", None);
    let Ok((epoch, 1, false)) = acked else {
        panic!("{acked:?}");
    };
    // The old sequencer never had it on all three, and cannot say.
    cluster.reconnect(old);
    cluster.seconds(5);
    let outcome = cluster.acked(old, late);
    assert_eq!(outcome, Some(Err(PublishError::UnknownOutcome)));
    for node in 1..=4 {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1".to_owned(), "1:2".to_owned(), format!("{epoch}:1")],
            "at {node}"
        );
    }
}

#[test]
fn every_epoch_before_has_an_end_before_the_next_one_stores() {
    let mut cluster = Cluster::strict(6);
    let [old, first, second] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    cluster.pass(1_000);
    // One more is stored by all three, and the answers of the two
    // members are slow. So are their disks, from here on.
    let late = cluster.submit(old, "orders", None);
    cluster.hold_back(old, |_| false);
    let mut answers = Vec::new();
    for member in [first, second] {
        let held = cluster.hold_back(member, is_answer);
        assert_eq!(held.len(), 1);
        answers.push((member, held));
        cluster.core(member).store_mut().hold = true;
    }
    // The sequencer is lost to the voters and taken down. The next epoch
    // has not stored anything when one of its own members stops, says that
    // it has everything, and another epoch follows.
    for node in (1..=6).filter(|node| ![old, first, second].contains(node)) {
        cluster.cut(old, node);
    }
    cluster.seconds(7);
    let new = cluster
        .copies("orders")
        .into_iter()
        .find(|node| ![first, second].contains(node));
    let new = new.expect("a member that is new");
    cluster.core(new).stop();
    cluster.seconds(6);
    cluster.stop(new);
    cluster.start(new);
    cluster.seconds(3);
    let epochs = cluster.epochs("orders");
    let phases: Vec<Phase> = epochs.iter().map(|epoch| epoch.phase).collect();
    assert_eq!(phases, [Phase::Closing, Phase::Recovered, Phase::Open]);
    // The epoch right before has its end. The one before that has none,
    // and that is enough to publish nothing.
    let next = cluster.sequencer("orders").expect("an epoch");
    let refused = Err(PublishError::RecoveryInProgress);
    assert_eq!(cluster.publish(next, "orders", None), refused);
    // For the old sequencer can still commit there, and does.
    for (member, held) in answers {
        for outbound in held {
            cluster.carry(member, outbound);
        }
    }
    cluster.settle();
    assert_eq!(cluster.acked(old, late), Some(Ok((1, 2, false))));
    assert_eq!(cluster.publish(next, "orders", None), refused);
    // The disks recover, the members answer, and what was committed late
    // comes before everything that follows.
    for member in [first, second] {
        cluster.core(member).store_mut().hold = false;
    }
    cluster.seconds(5);
    assert_eq!(cluster.publish(next, "orders", None), Ok((3, 1, false)));
    cluster.reconnect(old);
    cluster.seconds(5);
    for node in 1..=6 {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1", "1:2", "3:1"],
            "at {node}"
        );
    }
}

#[test]
fn a_member_that_answered_and_vanished_counts_as_evidence_and_not_as_a_copy() {
    let mut cluster = Cluster::strict(4);
    let [old, slow, gone] = cluster.copies("orders");
    for _ in 0..2 {
        cluster.publish(old, "orders", None).expect("acknowledged");
    }
    cluster.pass(1_000);
    // The third is in memory everywhere and on no disk.
    cluster.publish(old, "orders", None).expect("acknowledged");
    // The sequencer dies. One member comes back from a crash, says what
    // it still has, and is gone again before the other has answered.
    cluster.core(slow).store_mut().hold = true;
    cluster.crash(old);
    cluster.crash(gone);
    cluster.start(gone);
    cluster.seconds(8);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(
        (epoch.phase, tails(epoch)),
        (Phase::Fenced, vec![(gone, 2, false)])
    );
    cluster.crash(gone);
    cluster.core(slow).store_mut().hold = false;
    cluster.seconds(60);
    // The other one supplies the end. What the first had proved stays on
    // record. It is no copy that anybody could read now, so with it there
    // would be three, and without it the epoch waits.
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(epoch.phase, Phase::Decided);
    assert_eq!(
        epoch
            .decision
            .as_ref()
            .map(|d| (d.end.get(), d.losses.len())),
        Some((3, 0))
    );
    assert!(
        tails(epoch).contains(&(gone, 2, false)),
        "{:?}",
        tails(epoch)
    );
    let at = epoch
        .replicas
        .iter()
        .position(|member| member.node.0 == gone);
    assert_eq!(epoch.durable[at.expect("a member")].get(), 2);
    // It comes back once more and copies what it lacks.
    cluster.start(gone);
    cluster.seconds(10);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(epoch.phase, Phase::Recovered);
    let mut holders: Vec<u64> = epoch
        .evidence
        .receipts
        .iter()
        .map(|receipt| receipt.holder.node.0)
        .collect();
    holders.sort_unstable();
    assert_eq!(holders, [2, slow, gone]);
    for node in 2..=4 {
        assert_eq!(
            cluster.read(node, "orders"),
            ["1:1", "1:2", "1:3"],
            "at {node}"
        );
    }
}

// An admin ends a fenced epoch by force, with `gone` given up for good.
fn force(epoch: &EpochView, gone: &[u64]) -> Command {
    let gone: BTreeSet<NodeId> = gone.iter().map(|node| NodeId(*node)).collect();
    let owners = epoch
        .replicas
        .iter()
        .filter(|member| gone.contains(&member.node));
    Command::ForceEnd {
        request_id: [5; 16],
        by: ADMIN,
        key: epoch.key,
        expect: ExpectedState {
            phase: epoch.phase,
            version: epoch.decision.as_ref().map(|decision| decision.version),
        },
        range: None,
        reviewed: epoch.review(&gone, Some(GENERATION)).ok(),
        gone: owners.copied().collect(),
        answers: Vec::new(),
        accept_loss: true,
        reason: "both disks are gone".to_owned(),
    }
}

// An admin declares `range` lost in an epoch whose end is fixed, with the
// boots in `gone` given up.
fn declare_lost(epoch: &EpochView, range: OffsetRange, gone: Vec<Incarnation>) -> Command {
    Command::ForceEnd {
        request_id: [6; 16],
        by: ADMIN,
        key: epoch.key,
        expect: ExpectedState {
            phase: epoch.phase,
            version: epoch.decision.as_ref().map(|decision| decision.version),
        },
        range: Some(range),
        reviewed: None,
        gone,
        answers: Vec::new(),
        accept_loss: true,
        reason: "no disk has it any more".to_owned(),
    }
}

// An operator vouches that the sequencer of an epoch does nothing more.
fn stopped(epoch: &EpochView) -> Command {
    Command::StopSequencer {
        key: epoch.key,
        sequencer: epoch.sequencer,
        evidence: StopEvidence::Operator {
            key: ADMIN,
            reason: "the board is in the bin".to_owned(),
        },
    }
}

#[test]
fn a_loss_is_told_only_once_the_sequencer_that_could_still_commit_has_stopped() {
    let mut cluster = Cluster::strict(6);
    let [old, crashed, slow] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    cluster.pass(1_000);
    // Two more are stored by all three and on no disk. The answers of
    // one member are slow, and so is its disk from here on.
    let mut late = Vec::new();
    for id in ["m", "n"] {
        let token = cluster.submit(old, "orders", Some(id));
        cluster.hold_back(old, |_| false);
        cluster.hold_back(crashed, |_| false);
        let mut held = cluster.hold_back(slow, is_answer);
        assert_eq!(held.len(), 1);
        late.push((token, held.remove(0)));
    }
    cluster.core(slow).store_mut().hold = true;
    // The sequencer is lost to all but that member. The third one comes
    // back from a crash with what was on its disk.
    for node in (1..=6).filter(|node| ![old, slow].contains(node)) {
        cluster.cut(old, node);
    }
    cluster.unasked(old);
    cluster.crash(crashed);
    cluster.start(crashed);
    cluster.seconds(8);
    // An operator takes the two that do not answer for lost.
    let epoch = cluster.epochs("orders")[0].clone();
    let outcome = cluster.command(2, force(&epoch, &[old, slow]));
    assert!(
        matches!(outcome, Ok(Applied::ForceEnd { .. })),
        "{outcome:?}"
    );
    // The end is fixed and what follows it is given up, also where the
    // slow disk now has it after all. Three hold what is left. Yet nobody
    // is told for as long as the sequencer may still run.
    cluster.core(slow).store_mut().hold = false;
    cluster.seconds(30);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!((epoch.phase, epoch.stopped), (Phase::Decided, false));
    let decision = epoch.decision.as_ref().expect("an end");
    assert_eq!((decision.end.get(), decision.losses.len()), (1, 1));
    for node in (1..=6).filter(|node| *node != old) {
        let read = cluster.read(node, "orders");
        assert!(!read.iter().any(|item| item.starts_with("gap")), "{read:?}");
    }
    // And it does run: the answer to the first of the two gets to it, it
    // commits, and its publisher is told.
    let (second, second_answer) = late.pop().expect("two");
    let (first, first_answer) = late.pop().expect("two");
    cluster.carry(slow, first_answer);
    cluster.settle();
    assert_eq!(cluster.acked(old, first), Some(Ok((1, 2, false))));
    // The sequencer is reached and stops. The other answer comes after
    // that and changes nothing.
    cluster.full.clear();
    cluster.reconnect(old);
    cluster.pass(600);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!((epoch.phase, epoch.stopped), (Phase::Recovered, true));
    assert_eq!(epoch.evidence.final_commit.map(Offset::get), Some(2));
    cluster.carry(slow, second_answer);
    cluster.settle();
    let outcome = cluster.acked(old, second);
    assert_eq!(outcome, Some(Err(PublishError::UnknownOutcome)));
    // Now readers are told that something is missing, and go on.
    let next = cluster.sequencer("orders").expect("an epoch");
    assert_eq!(cluster.publish(next, "orders", None), Ok((3, 1, false)));
    cluster.pass(100);
    for node in 1..=6 {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "gap>1:end", "3:1"], "at {node}");
    }
    // The first message was acknowledged and is gone. A retry of it is
    // told neither until its window is over, counted from when the loss
    // was told, and then it is a message like any other.
    let not_yet = Err(PublishError::IdNotReady);
    assert_eq!(cluster.publish(next, "orders", Some("m")), not_yet);
    cluster.pass(119_899);
    assert_eq!(cluster.publish(next, "orders", Some("m")), not_yet);
    cluster.pass(1);
    assert_eq!(
        cluster.publish(next, "orders", Some("m")),
        Ok((3, 2, false))
    );
}

#[test]
fn two_that_step_in_for_a_coordinator_nobody_hears_come_to_one_end() {
    let mut cluster = Cluster::strict(6);
    let [old, first, second] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    cluster.pass(1_000);
    // All three store one more, and the sequencer hears of it from
    // nobody. It hands over, and its disk is stuck from then on. The node
    // that follows it keeps the registry, so it counts as up. Nothing it
    // sends arrives.
    cluster.submit(old, "orders", None);
    cluster.hold_back(old, |_| false);
    for member in [first, second] {
        assert_eq!(cluster.hold_back(member, is_answer).len(), 1);
    }
    cluster.lost.insert("Seal");
    cluster.pass(3_001);
    cluster.core(old).store_mut().hold = true;
    let followed = cluster.epochs("orders").pop().expect("an epoch");
    let unheard = followed.sequencer.node.0;
    cluster.unheard(unheard);
    // The two other members of the new epoch step in, one after the
    // other, fifteen seconds apart. Then their requests get through, and
    // both have an answer.
    let mut stepped_in = followed.replicas.iter().map(|member| member.node.0);
    let away = stepped_in.find(|node| ![old, unheard].contains(node));
    let away = away.expect("a member that is neither");
    cluster.seconds(31);
    let key = cluster.epochs("orders")[0].key;
    assert_eq!(cluster.epochs("orders")[0].phase, Phase::Closing);
    cluster.lost.clear();
    cluster.pass(1_000);
    // Both propose an end. One of them has no majority at that moment, so
    // its proposal waits, and is decided on after the other's.
    for voter in 1..=3 {
        cluster.cut(away, voter);
    }
    cluster.pass(600);
    cluster.reconnect(away);
    cluster.pass(100);
    let decided =
        |command: &Command| matches!(command, Command::Decided { key: of, .. } if *of == key);
    let ends = cluster.outcomes(decided);
    let [
        (_, Ok(Applied::Decided { end, repair, .. })),
        (last, Err(Rejected::WrongState { .. })),
    ] = &ends[..]
    else {
        panic!("{ends:?}");
    };
    assert_eq!((end.get(), *last), (2, away));
    let in_doubt: Vec<_> = repair
        .iter()
        .map(|range| (range.first().get(), range.last().get()))
        .collect();
    assert_eq!(in_doubt, [(2, 2)]);
    // The first coordinator is heard again and the disk is back. The one
    // record in doubt is checked once, and everybody serves it.
    cluster.full.clear();
    cluster.core(old).store_mut().hold = false;
    cluster.seconds(3);
    let recovered =
        |command: &Command| matches!(command, Command::Recovered { key: of, .. } if *of == key);
    let ends = cluster.outcomes(recovered);
    assert!(matches!(ends[..], [(_, Ok(_))]), "{ends:?}");
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(epoch.phase, Phase::Recovered);
    assert_eq!(
        epoch
            .decision
            .as_ref()
            .map(|d| (d.end.get(), d.losses.len())),
        Some((2, 0))
    );
    for node in 1..=6 {
        assert_eq!(cluster.read(node, "orders"), ["1:1", "1:2"], "at {node}");
    }
}

#[test]
fn whoever_steps_in_for_a_coordinator_nobody_hears_ends_the_epoch_in_one_turn() {
    let mut cluster = Cluster::strict(6);
    let [old, unheard, _] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    cluster.pass(1_000);
    let died = cluster.clock.0.0.get();
    cluster.crash(old);
    cluster.unheard(unheard);
    cluster.core(unheard).store_mut().hold = true;
    // It takes the voters five seconds to close the epoch. The node that
    // follows as the sequencer gets nowhere with it. The first of the
    // others has its turn fifteen seconds after that at the latest.
    cluster.seconds(18);
    let epochs = cluster.epochs("orders");
    let follows = epochs.last().map(|epoch| epoch.sequencer.node.0);
    assert_eq!((epochs[0].phase, follows), (Phase::Closing, Some(unheard)));
    while cluster.epochs("orders")[0].phase != Phase::Decided {
        cluster.pass(100);
        assert!(cluster.clock.0.0.get() - died <= 20_000, "no end yet");
    }
    // The node that fixed the end sees to the copies as well, and does
    // not wait for another turn with every step.
    cluster.core(unheard).store_mut().hold = false;
    cluster.recovered_epoch();
    let took = cluster.clock.0.0.get() - died;
    assert!(took <= 21_000, "{took} ms");
}

#[test]
fn what_no_disk_kept_is_a_gap_also_for_a_reader_that_had_seen_it() {
    let mut cluster = Cluster::strict(6);
    let [old, first, second] = cluster.copies("orders");
    // The disks of two members get stuck, one a record later than the
    // other, and the third has written one more. The last record is on
    // none of them. It is acknowledged like the others, and somebody
    // reads it.
    for stuck in [Some(second), Some(first), None] {
        cluster.publish(old, "orders", None).expect("acknowledged");
        cluster.pass(1_000);
        if let Some(stuck) = stuck {
            cluster.core(stuck).store_mut().hold = true;
        }
    }
    let acked = cluster.publish(old, "orders", Some("m"));
    assert_eq!(acked, Ok((1, 4, false)));
    cluster.pass(100);
    let seen = cluster.read_whole(2, "orders");
    assert_eq!(delivered(&seen), ["1:1", "1:2", "1:3", "1:4"]);
    // All three lose their power at once and come back.
    for node in [old, first, second] {
        cluster.crash(node);
    }
    for node in [old, first, second] {
        cluster.start(node);
    }
    let epoch = cluster.recovered_epoch();
    let mut known = tails(&epoch);
    known.sort_unstable_by_key(|(_, tail, _)| *tail);
    assert_eq!(
        known,
        [(second, 1, false), (first, 2, false), (old, 3, false)]
    );
    // The longest of the three is what is left, and it is copied to the
    // others. What came after it nobody can know.
    let decision = epoch.decision.as_ref().expect("an end");
    assert_eq!((decision.end.get(), decision.losses.len()), (3, 1));
    let next = cluster.sequencer("orders").expect("an epoch");
    let acked = cluster.publish(next, "orders", None);
    let Ok((after, 1, false)) = acked else {
        panic!("{acked:?}");
    };
    cluster.pass(50);
    let last = format!("{after}:1");
    for node in 1..=6 {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "1:2", "1:3", "gap>1:end", &last], "at {node}");
        // Whoever had read the lost record is told as well, and is not
        // simply sent on.
        let from = ReadStart::After(seen.next_after);
        cluster.core(node).read(2, orders_from(from, 0));
        cluster.settle();
        let read = delivered(&cluster.read_of(node, 2));
        assert_eq!(read, ["gap>1:end", &last], "at {node}");
    }
    // The ID of the lost message is free again once its window is over.
    cluster.pass(119_949);
    let not_yet = Err(PublishError::IdNotReady);
    assert_eq!(cluster.publish(next, "orders", Some("m")), not_yet);
    cluster.pass(1);
    let acked = cluster.publish(next, "orders", Some("m"));
    assert_eq!(acked, Ok((after, 2, false)));
}

// An operator gives up an epoch whose owners are all gone for good.
fn abandon(epoch: &EpochView) -> Command {
    Command::AbandonEpoch {
        request_id: [6; 16],
        by: ADMIN,
        key: epoch.key,
        sequencer: epoch.sequencer,
        members: epoch.replicas.clone(),
        waive_order: true,
        accept_loss: true,
        reason: "the rack burned".to_owned(),
    }
}

#[test]
fn an_epoch_that_no_member_can_fence_ends_only_when_it_is_given_up() {
    let mut cluster = Cluster::strict(6);
    let owners = cluster.copies("orders");
    let acked = cluster.publish(owners[0], "orders", Some("m"));
    assert_eq!(acked, Ok((1, 1, false)));
    cluster.pass(1_000);
    for node in owners {
        cluster.crash(node);
    }
    // Without a fence the old sequencer may still run somewhere and
    // commit. Nothing is published after it, however long that takes, and
    // an operator who only accepts the loss changes nothing.
    cluster.seconds(60);
    let epoch = cluster.epochs("orders")[0].clone();
    assert_eq!(epoch.phase, Phase::Closing);
    let next = cluster.sequencer("orders").expect("an epoch");
    let refused = Err(PublishError::RecoveryInProgress);
    assert_eq!(cluster.publish(next, "orders", None), refused);
    let forced = cluster.command(2, force(&epoch, &owners));
    assert!(
        matches!(forced, Err(Rejected::WrongState { .. })),
        "{forced:?}"
    );
    assert_eq!(cluster.publish(next, "orders", None), refused);
    // One who vouches that all of them are gone gives it up.
    let given_up = cluster.command(2, abandon(&epoch));
    assert!(
        matches!(given_up, Ok(Applied::AbandonEpoch { .. })),
        "{given_up:?}"
    );
    cluster.settle();
    let acked = cluster.publish(next, "orders", None);
    let Ok((after, 1, false)) = acked else {
        panic!("{acked:?}");
    };
    // The loss is told, also by an owner that comes back with everything
    // on its disk.
    cluster.start(owners[0]);
    cluster.pass(5_000);
    let last = format!("{after}:1");
    for node in [2, 3, 4, owners[0]] {
        assert_eq!(
            cluster.read(node, "orders"),
            ["gap>1:end", &last],
            "at {node}"
        );
    }
    // The ID in it waits for a whole window, and then it is free.
    cluster.pass(114_999);
    let next = cluster.sequencer("orders").expect("an epoch");
    let not_yet = Err(PublishError::IdNotReady);
    assert_eq!(cluster.publish(next, "orders", Some("m")), not_yet);
    cluster.pass(1);
    let acked = cluster.publish(next, "orders", Some("m"));
    assert_eq!(acked, Ok((after, 2, false)));
}

#[test]
fn an_id_of_a_healthy_epoch_outlives_the_loss_of_a_later_one() {
    let mut cluster = Cluster::strict(3);
    let [old, short, _] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    cluster.pass(1_000);
    // One more is stored by all three, and its sequencer never hears of
    // it. One of them crashes before it is on its disk. Two have it, and
    // for now nobody gets as far as to make the third copy.
    cluster.submit(old, "orders", Some("m"));
    cluster.hold_back(old, |_| false);
    for member in cluster.nodes().filter(|node| *node != old) {
        assert_eq!(cluster.hold_back(member, is_answer).len(), 1);
    }
    cluster.lost.extend(["Verify", "Repair"]);
    // Epochs from here on have half the window.
    let half = |settings: &mut Settings| settings.dedup_window_ms = 60_000;
    let changed = cluster.log.borrow_mut().registry.change_settings(half);
    changed.expect("a valid window");
    cluster.crash(short);
    cluster.start(short);
    cluster.seconds(3);
    // The next epoch takes a message without an ID, and all of the
    // cluster loses its power before that is on any disk.
    let next = cluster.sequencer("orders").expect("an epoch");
    assert_eq!(cluster.publish(next, "orders", None), Ok((2, 1, false)));
    for node in 1..=3 {
        cluster.crash(node);
    }
    for node in 1..=3 {
        cluster.start(node);
    }
    cluster.seconds(20);
    // So the later epoch is recovered, with a loss, and the one before it
    // is not.
    let epochs = cluster.epochs("orders");
    assert_eq!(
        (epochs[0].phase, epochs[1].phase),
        (Phase::Decided, Phase::Recovered)
    );
    let losses = epochs[1]
        .decision
        .as_ref()
        .map(|decision| decision.losses.len());
    assert_eq!(losses, Some(1));
    // The third copy is made. The wait for the lost IDs starts here, and
    // not when their own epoch was recovered.
    cluster.lost.clear();
    let first = cluster.recovered_epoch();
    assert_eq!(
        first
            .decision
            .as_ref()
            .map(|d| (d.end.get(), d.losses.len())),
        Some((2, 0))
    );
    let next = cluster.sequencer("orders").expect("an epoch");
    let not_yet = Err(PublishError::IdNotReady);
    cluster.pass(59_999);
    assert_eq!(cluster.publish(next, "orders", Some("m")), not_yet);
    assert_eq!(cluster.publish(next, "orders", Some("other")), not_yet);
    cluster.pass(1);
    // The wait is over. The ID that survived in the healthy epoch is
    // still inside the window it was sent under, and is known.
    let acked = cluster.publish(next, "orders", Some("other"));
    let Ok((now, 1, false)) = acked else {
        panic!("{acked:?}");
    };
    assert_eq!(cluster.publish(next, "orders", Some("m")), Ok((1, 2, true)));
    cluster.pass(59_999);
    assert_eq!(cluster.publish(next, "orders", Some("m")), Ok((1, 2, true)));
    cluster.pass(1);
    assert_eq!(
        cluster.publish(next, "orders", Some("m")),
        Ok((now, 2, false))
    );
    cluster.pass(50);
    let (other, again) = (format!("{now}:1"), format!("{now}:2"));
    for node in 1..=3 {
        let read = cluster.read(node, "orders");
        assert_eq!(
            read,
            ["1:1", "1:2", "gap>2:end", &other, &again],
            "at {node}"
        );
    }
}

#[test]
fn ids_are_taken_again_after_a_window_though_history_cannot_be_read() {
    let mut cluster = Cluster::strict(6);
    let holders = cluster.copies("orders");
    cluster
        .publish(holders[0], "orders", Some("m"))
        .expect("acknowledged");
    cluster.pass(1_000);
    let seen = cluster.read_whole(2, "orders");
    // The sequencer gets no answer to a store and hands over. All three
    // are clean, so nothing is copied to anybody else.
    cluster.lost.insert("Store");
    cluster.submit(holders[0], "orders", None);
    cluster.settle();
    cluster.lost.clear();
    cluster.pass(3_001);
    // A member that had yet to hear of it is asked again in a moment.
    cluster.pass(50);
    assert!(cluster.proposed().contains(&"SealClean"));
    assert!(!cluster.carried.contains(&"Repair"));
    // Then all three are gone. Nothing is lost, and nobody is left who
    // has it.
    for node in holders {
        cluster.crash(node);
    }
    cluster.seconds(10);
    let epochs = cluster.epochs("orders");
    let (open, before) = epochs.split_last().expect("epochs");
    for epoch in before {
        assert_eq!(epoch.phase, Phase::Recovered);
        let decision = epoch.decision.as_ref().expect("an end");
        assert!(decision.losses.is_empty(), "{decision:?}");
        assert!(
            open.replicas
                .iter()
                .all(|member| !holders.contains(&member.node.0))
        );
    }
    // What the next sequencer cannot look up it waits out, and takes
    // everything else meanwhile.
    let next = open.sequencer.node.0;
    let now = open.key.epoch.get();
    assert_eq!(cluster.publish(next, "orders", None), Ok((now, 1, false)));
    let not_yet = Err(PublishError::IdNotReady);
    cluster.seconds(110);
    assert_eq!(cluster.publish(next, "orders", Some("m")), not_yet);
    cluster.seconds(10);
    assert_eq!(
        cluster.publish(next, "orders", Some("m")),
        Ok((now, 2, false))
    );
    cluster.pass(50);
    for node in 2..=4 {
        // The old record is not there to be read, and that is no gap: its
        // holders may come back.
        cluster
            .core(node)
            .read(2, orders_from(ReadStart::Oldest, 0));
        cluster.seconds(10);
        let ended = cluster.core(node).take_reads();
        cluster.observe();
        assert_eq!(ended, [(2, Err(missed(1, 1)))], "at {node}");
        // Whoever has it already reads on.
        cluster
            .core(node)
            .read(3, orders_from(ReadStart::After(seen.next_after), 0));
        cluster.settle();
        let read = delivered(&cluster.read_of(node, 3));
        assert_eq!(read, [format!("{now}:1"), format!("{now}:2")], "at {node}");
    }
}

// An epoch without a clean tail and with one member gone: its sequencer,
// which had all three records on its disk. Of the two that came back one
// has two of them and the other has one. Returns the members in that
// order.
fn one_gone_and_nobody_clean() -> (Cluster, [u64; 3]) {
    let mut cluster = Cluster::strict(6);
    let [old, short, longer] = cluster.copies("orders");
    for stuck in [Some(short), Some(longer), None] {
        cluster.publish(old, "orders", None).expect("acknowledged");
        cluster.pass(1_000);
        if let Some(stuck) = stuck {
            cluster.core(stuck).store_mut().hold = true;
        }
    }
    for node in [old, short, longer] {
        cluster.crash(node);
    }
    cluster.start(short);
    cluster.start(longer);
    cluster.seconds(8);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(epoch.phase, Phase::Fenced);
    let mut known = tails(epoch);
    known.sort_unstable_by_key(|(_, tail, _)| *tail);
    assert_eq!(known, [(short, 1, false), (longer, 2, false)]);
    (cluster, [old, longer, short])
}

#[test]
fn an_operator_ends_an_epoch_whose_longest_copy_is_gone() {
    let (mut cluster, [old, ..]) = one_gone_and_nobody_clean();
    // Two that cannot say what they lack do not make up for the third,
    // however long it stays away.
    cluster.seconds(60);
    let next = cluster.sequencer("orders").expect("an epoch");
    let refused = Err(PublishError::RecoveryInProgress);
    assert_eq!(cluster.publish(next, "orders", None), refused);
    // A node without a copy shows the operator what there is. As long as
    // the one that is gone is not named there is nothing to accept.
    let epoch = cluster.shown(2);
    let missing = vec![NodeId(old)];
    assert_eq!(
        epoch.review(&BTreeSet::new(), Some(GENERATION)),
        Err(Rejected::IncompleteEvidence { missing })
    );
    let ended = cluster.admin(2, force(&epoch, &[old]));
    let Ok(Applied::ForceEnd { version: 0, losses }) = &ended else {
        panic!("{ended:?}");
    };
    assert_eq!(losses.len(), 1);
    let epoch = cluster.shown(2);
    assert_eq!(epoch.decision.as_ref().map(|d| d.end.get()), Some(2));
    // The shard takes messages again. The loss is told once the operator
    // vouches for the sequencer too, which nobody can ask any more.
    let acked = cluster.publish(next, "orders", None);
    let Ok((after, 1, false)) = acked else {
        panic!("{acked:?}");
    };
    cluster.seconds(30);
    let epoch = cluster.shown(2);
    assert_eq!((epoch.phase, epoch.stopped), (Phase::Decided, false));
    let stopped = cluster.admin(2, stopped(&epoch));
    assert!(stopped.is_ok(), "{stopped:?}");
    cluster.seconds(3);
    // The one that had the longest copy after all is found and started.
    // It serves what the operator decided, like everybody else.
    cluster.start(old);
    cluster.seconds(3);
    let last = format!("{after}:1");
    for node in 1..=6 {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "1:2", "gap>1:end", &last], "at {node}");
    }
}

#[test]
fn a_forced_end_that_was_reviewed_on_other_evidence_changes_nothing() {
    let (mut cluster, [old, longer, _]) = one_gone_and_nobody_clean();
    let reviewed = force(&cluster.shown(2), &[old]);
    // While the operator reads, the longer of the two copies is damaged.
    // Its node is back, and in time the record says so.
    cluster.crash(longer);
    cluster.damage(longer, 2);
    cluster.start(longer);
    for _ in 0..60 {
        if tails(&cluster.epochs("orders")[0]).contains(&(longer, 1, false)) {
            break;
        }
        cluster.seconds(1);
    }
    // What was accepted is not what would be lost now.
    let end = Offset::new(1).expect("an offset");
    let rest = end.next().and_then(LossRange::unknown_tail);
    let now = ReviewedEnd {
        end,
        losses: rest.into_iter().collect(),
    };
    assert_eq!(
        cluster.admin(2, reviewed),
        Err(Rejected::ReviewChanged { now })
    );
    let epoch = cluster.shown(2);
    assert_eq!((epoch.phase, &epoch.decision), (Phase::Fenced, &None));
    assert!(epoch.evidence.forced.is_empty());
    // The operator reads again and accepts that.
    let ended = cluster.admin(2, force(&epoch, &[old]));
    assert!(matches!(ended, Ok(Applied::ForceEnd { .. })), "{ended:?}");
    let epoch = cluster.shown(2);
    assert_eq!(epoch.decision.as_ref().map(|d| d.end.get()), Some(1));
}

#[test]
fn a_forced_end_does_not_give_up_a_member_that_came_back() {
    let (mut cluster, [old, ..]) = one_gone_and_nobody_clean();
    let reviewed = force(&cluster.shown(2), &[old]);
    // The member is back, and nobody has asked it yet what it holds. The
    // operator gave up the boot before this one.
    cluster.unasked(old);
    cluster.start(old);
    let refused = cluster.admin(2, reviewed.clone());
    assert!(
        matches!(refused, Err(Rejected::StaleIncarnation { .. })),
        "{refused:?}"
    );
    // It is asked, and has more than the others. The epoch ends by itself
    // with all of that, and the command that comes late still does
    // nothing.
    cluster.full.clear();
    cluster.seconds(3);
    let refused = cluster.admin(2, reviewed);
    assert!(
        matches!(refused, Err(Rejected::WrongState { .. })),
        "{refused:?}"
    );
    let epoch = cluster.shown(2);
    assert_eq!(epoch.phase, Phase::Recovered);
    assert!(epoch.evidence.forced.is_empty());
    for node in 1..=6 {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "1:2", "1:3", "gap>1:end"], "at {node}");
    }
}

// A cluster in which all nodes are down. The members of the first epoch of
// "orders" had both of its records and lost them. One node outside, the last
// of what is returned, has a copy of the second, and nothing on record tells
// of it. The end of the epoch is fixed.
fn only_copy_is_outside() -> (Cluster, [u64; 3], u64) {
    let mut cluster = Cluster::strict(6);
    let members = cluster.copies("orders");
    let [old, away, slow] = members;
    for id in ["one", "two"] {
        let acked = cluster.publish(old, "orders", Some(id));
        acked.expect("acknowledged");
        cluster.pass(1_000);
    }
    // All members lose their power. Each has both records on its disk,
    // and the commit of the first, so only the second has to be repaired.
    cluster.lost.extend(["Verify", "Repair"]);
    for node in members {
        cluster.crash(node);
    }
    for node in members {
        cluster.start(node);
    }
    cluster.seconds(5);
    // One is gone again, and another node makes the copy in its place.
    // The disk of the third is stuck, so the epoch stays open to repair,
    // and nothing on record tells of the copy that was made.
    cluster.crash(away);
    cluster.core(slow).store_mut().hold = true;
    cluster.lost.clear();
    cluster.seconds(5);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(epoch.phase, Phase::Decided);
    assert_eq!(epoch.decision.as_ref().map(|d| d.end.get()), Some(2));
    assert!(epoch.locations.is_empty());
    let mut everywhere = members.to_vec();
    everywhere.sort_unstable();
    assert_eq!(cluster.disks_with(1), everywhere);
    let spare: Vec<u64> = cluster
        .disks_with(2)
        .into_iter()
        .filter(|node| !members.contains(node))
        .collect();
    assert_eq!(spare.len(), 1);
    // Everybody who could know of it goes down, and what the members had
    // is damaged on every one of their disks.
    for node in cluster.nodes() {
        if cluster.running(node) {
            cluster.crash(node);
        }
    }
    for node in members {
        cluster.damage(node, 1);
        cluster.damage(node, 2);
    }
    assert_eq!(
        (cluster.disks_with(1), cluster.disks_with(2)),
        (vec![], spare.clone())
    );
    (cluster, members, spare[0])
}

#[test]
fn a_repaired_copy_outside_the_members_outlives_the_loss_of_all_of_theirs() {
    let (mut cluster, [old, away, slow], spare) = only_copy_is_outside();
    // The one with the copy comes back once two of the members have said what
    // they lack.
    let late = [slow, spare];
    for node in cluster.nodes().filter(|node| !late.contains(node)) {
        cluster.start(node);
    }
    cluster.seconds(10);
    assert_eq!(cluster.shown(2).phase, Phase::Decided);
    cluster.start(spare);
    cluster.seconds(5);
    // The second record is found there and copied back. Nobody has the
    // first, and nobody but an operator may say that it is lost.
    let epoch = cluster.shown(2);
    assert_eq!(epoch.phase, Phase::Recovered);
    let copies = BTreeSet::from_iter(cluster.disks_with(2));
    assert_eq!(copies, BTreeSet::from([old, away, spare]));
    cluster.start(slow);
    cluster.seconds(1);
    cluster.core(2).read(1, orders_from(ReadStart::Oldest, 0));
    cluster.settle();
    let reads = cluster.core(2).take_reads();
    assert_eq!(reads, [(1, Err(missed(1, 1)))]);
    cluster.observe();
    let first = Offset::new(1).expect("an offset");
    let range = OffsetRange::new(first, first).expect("a range");
    // Two of them have said that they lost it. The third came back after the
    // second record was found, was not heard any more and has to be given up.
    let epoch = cluster.shown(2);
    let two = declare_lost(&epoch, range, cluster.boots(&[old, away]));
    let missing = vec![NodeId(slow)];
    let refused = Err(Rejected::IncompleteEvidence { missing });
    assert_eq!(cluster.admin(2, two), refused);
    let last = declare_lost(&epoch, range, cluster.boots(&[slow]));
    let lost = cluster.admin(2, last);
    let Ok(Applied::ForceEnd { version: 1, losses }) = &lost else {
        panic!("{lost:?}");
    };
    assert_eq!(losses.first(), Some(&LossRange::bounded(range)));
    // The loss of the first is told everywhere, and the second is served
    // with the ID it was sent with.
    cluster.seconds(1);
    for node in cluster.nodes() {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["gap>1:1", "1:2", "gap>1:end"], "at {node}");
    }
    cluster.core(3).read(1, orders_from(ReadStart::Oldest, 0));
    cluster.settle();
    let batch = cluster.read_of(3, 1);
    let ids: Vec<Option<&[u8]>> = batch
        .items
        .iter()
        .filter_map(|item| match item {
            ReadItem::Record(record) => Some(record.msg_id().map(|id| &id[..])),
            ReadItem::Gap(_) => None,
        })
        .collect();
    assert_eq!(ids, [Some(&b"two"[..])]);
    // Neither ID is taken again before a window has passed since the
    // operator said so. One second of it has.
    let next = cluster.sequencer("orders").expect("an epoch");
    cluster.pass(118_999);
    for id in ["one", "two"] {
        let refused = Err(PublishError::IdNotReady);
        assert_eq!(cluster.publish(next, "orders", Some(id)), refused);
    }
    cluster.pass(1);
    let acked = cluster.publish(next, "orders", Some("one"));
    assert!(matches!(acked, Ok((_, 1, false))), "{acked:?}");
}

#[test]
fn what_the_members_lost_is_on_record_whoever_ends_the_epoch() {
    let (mut cluster, members, _) = only_copy_is_outside();
    // No node has another make a copy, so whoever hears the members does not
    // get to the end. Somebody else steps in, whom they told nothing.
    cluster.lost.insert("Repair");
    let before = cluster.log.borrow().registry.steps().len();
    for node in cluster.nodes() {
        cluster.start(node);
    }
    cluster.seconds(10);
    let epoch = cluster.shown(2);
    assert_eq!(epoch.phase, Phase::Recovered);
    let (mut heard_by, mut ended_by) = (BTreeSet::new(), BTreeSet::new());
    for step in &cluster.log.borrow().registry.steps()[before..] {
        for landed in &step.landed {
            for command in &landed.commands {
                match command {
                    Command::Fenced { key, .. } if *key == epoch.key => {
                        heard_by.insert(landed.node);
                    }
                    Command::Recovered { key, .. } if *key == epoch.key => {
                        ended_by.insert(landed.node);
                    }
                    _ => {}
                }
            }
        }
    }
    assert_eq!((heard_by.len(), ended_by.len()), (1, 1));
    assert_ne!(heard_by, ended_by);
    // All members said that they lost the first record, so an operator can
    // declare it lost and gives up none of them.
    let first = Offset::new(1).expect("an offset");
    let range = OffsetRange::new(first, first).expect("a range");
    let lost = cluster.admin(2, declare_lost(&epoch, range, Vec::new()));
    let Ok(Applied::ForceEnd { version: 1, losses }) = &lost else {
        panic!("{lost:?}, members {members:?}");
    };
    assert_eq!(losses.first(), Some(&LossRange::bounded(range)));
}

// An epoch that ended at 2 on the word of its sequencer, which alone has
// the second record. The first was acknowledged. Returns the members, the
// sequencer first.
fn ended_on_the_word_of_one() -> (Cluster, [u64; 3]) {
    let mut cluster = Cluster::strict(6);
    let members = cluster.copies("orders");
    let [old, others @ ..] = members;
    let acked = cluster.publish(old, "orders", Some("first"));
    assert_eq!(acked, Ok((1, 1, false)));
    cluster.pass(1_000);
    // The second never gets to the others, and they are not heard until
    // the end is fixed.
    cluster.lost.insert("Store");
    cluster.submit(old, "orders", Some("m"));
    for other in others {
        cluster.unasked(other);
    }
    for _ in 0..100 {
        if cluster.epochs("orders")[0].phase == Phase::Decided {
            break;
        }
        cluster.pass(100);
    }
    cluster.lost.clear();
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(tails(epoch), [(old, 2, true)]);
    assert_eq!(epoch.committed_prefix.get(), 1);
    let end = epoch
        .decision
        .as_ref()
        .map(|d| (d.end.get(), d.losses.len()));
    assert_eq!((epoch.phase, end), (Phase::Decided, Some((2, 0))));
    (cluster, members)
}

#[test]
fn what_one_disk_alone_holds_is_not_told_of_until_it_is_repaired() {
    let (mut cluster, [old, ..]) = ended_on_the_word_of_one();
    // That one is gone before anybody could copy it.
    cluster.crash(old);
    cluster.full.clear();
    cluster.seconds(60);
    assert_eq!(cluster.epochs("orders")[0].phase, Phase::Decided);
    // Readers get what is safe and stop there: no record, and no gap
    // either. The ID may be on that disk, so it is neither a duplicate
    // nor free.
    let next = cluster.sequencer("orders").expect("an epoch");
    let after = cluster.publish(next, "orders", None);
    let Ok((after, 1, false)) = after else {
        panic!("{after:?}");
    };
    let up: Vec<u64> = cluster.nodes().filter(|node| *node != old).collect();
    for node in &up {
        assert_eq!(cluster.read(*node, "orders"), ["1:1"], "at {node}");
    }
    let refused = Err(PublishError::IdNotReady);
    assert_eq!(cluster.publish(next, "orders", Some("m")), refused);
    // It is back, and the record is copied and served.
    cluster.start(old);
    cluster.seconds(1);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!((epoch.phase, epoch.locations.len()), (Phase::Recovered, 3));
    let last = format!("{after}:1");
    for node in cluster.nodes() {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "1:2", &last], "at {node}");
    }
}

#[test]
fn a_member_that_never_said_what_it_holds_is_taken_to_hold_nothing() {
    let mut cluster = Cluster::strict(6);
    let members = cluster.copies("orders");
    let [old, silent, _] = members;
    for _ in 0..3 {
        cluster.publish(old, "orders", None).expect("acknowledged");
        cluster.pass(1_000);
    }
    // All three records are on all three disks, and the registry knows of
    // no sync on the one that dies.
    cluster.crash(silent);
    let epoch = cluster.recovered_epoch();
    let at = epoch.replicas.iter().position(|m| m.node == NodeId(silent));
    assert_eq!(epoch.durable[at.expect("a member")], Offset::ZERO);
    // So a node in its place copies all of them, and not only what may
    // have followed the last commit.
    assert_eq!(epoch.repair_from(), Offset::ZERO);
    let copied: Vec<(NodeId, u64, u64)> = epoch
        .locations
        .iter()
        .filter(|copy| !members.contains(&copy.node.0))
        .map(|copy| (copy.node, copy.range.first().get(), copy.range.last().get()))
        .collect();
    let [(spare, 1, 3)] = copied[..] else {
        panic!("{copied:?}");
    };
    assert_eq!(epoch.locations.len(), 3);
    for token in 1..=3 {
        assert!(cluster.on_disk(spare.0, token).is_some(), "record {token}");
    }
}

// Ends the epoch of "orders" with one record, whose ID is "m". Everybody has
// it on disk, its sequencer never heard so, and nobody could seal it for
// longer than a window. Returns who takes the publishes from now on. If it is
// `alone` it gets nothing from those who have the record.
fn seal_late(cluster: &mut Cluster, alone: bool) -> u64 {
    let members = cluster.copies("orders");
    let [old, others @ ..] = members;
    cluster.submit(old, "orders", Some("m"));
    cluster.hold_back(old, |_| false);
    for other in others {
        assert_eq!(cluster.hold_back(other, is_answer).len(), 1);
    }
    cluster.pass(1_000);
    for member in members {
        cluster.core(member).store_mut().hold = true;
    }
    cluster.seconds(179);
    assert_eq!(cluster.epochs("orders")[0].phase, Phase::Closing);
    if alone {
        let next = cluster.sequencer("orders").expect("an epoch");
        assert!(!members.contains(&next));
        let links = members.map(|member| (next, member, LinkClass::Bulk));
        cluster.full.extend(links);
    }
    for member in members {
        cluster.core(member).store_mut().hold = false;
    }
    let epoch = cluster.recovered_epoch();
    let sealed = cluster.outcomes(|command| matches!(command, Command::SealClean { .. }));
    assert_eq!(sealed.len(), 1);
    let end = epoch
        .decision
        .as_ref()
        .map(|d| (d.end.get(), d.losses.len()));
    assert_eq!((epoch.committed_prefix.get(), end), (0, Some((1, 0))));
    cluster.sequencer("orders").expect("an epoch")
}

#[test]
fn an_id_that_a_clean_end_kept_is_not_taken_for_a_window_from_there() {
    // The record is served from now on, so its ID counts from now on, and
    // not from when it was written.
    let mut cluster = Cluster::strict(6);
    let next = seal_late(&mut cluster, false);
    let known = Ok((1, 1, true));
    assert_eq!(cluster.publish(next, "orders", Some("m")), known);
    cluster.pass(119_999);
    assert_eq!(cluster.publish(next, "orders", Some("m")), known);
    cluster.pass(1);
    let acked = cluster.publish(next, "orders", Some("m"));
    assert!(matches!(acked, Ok((_, 1, false))), "{acked:?}");
    assert_eq!(cluster.read(2, "orders")[0], "1:1");
}

#[test]
fn ids_that_nobody_can_tell_of_are_refused_for_a_window_from_a_clean_end() {
    let mut cluster = Cluster::strict(6);
    let next = seal_late(&mut cluster, true);
    // It cannot know which ones were taken, so it takes none, and those
    // that come without one.
    let refused = Err(PublishError::IdNotReady);
    for id in ["m", "new"] {
        assert_eq!(cluster.publish(next, "orders", Some(id)), refused, "{id}");
    }
    let plain = cluster.publish(next, "orders", None);
    let Ok((epoch, 1, false)) = plain else {
        panic!("{plain:?}");
    };
    cluster.pass(119_999);
    for id in ["m", "new"] {
        assert_eq!(cluster.publish(next, "orders", Some(id)), refused, "{id}");
    }
    // After a window it does not matter any more.
    cluster.pass(1);
    for (id, offset) in [("m", 2), ("new", 3)] {
        let acked = cluster.publish(next, "orders", Some(id));
        assert_eq!(acked, Ok((epoch, offset, false)), "{id}");
    }
}

#[test]
fn a_loss_can_be_declared_in_an_epoch_that_recovered_without_one() {
    let mut cluster = Cluster::strict(6);
    let [old, ..] = cluster.copies("orders");
    for _ in 0..3 {
        cluster.publish(old, "orders", None).expect("acknowledged");
        cluster.pass(1_000);
    }
    cluster.crash(old);
    let epoch = cluster.recovered_epoch();
    let end = |epoch: &EpochView| epoch.decision.as_ref().map(|d| d.end.get());
    assert_eq!(end(&epoch), Some(3));
    // Long after that IDs are taken, and nobody has asked the sequencer
    // to stop: nothing was lost.
    cluster.seconds(130);
    let next = cluster.sequencer("orders").expect("an epoch");
    let acked = cluster.publish(next, "orders", Some("before"));
    let Ok((after, 1, false)) = acked else {
        panic!("{acked:?}");
    };
    cluster.pass(100);
    let holders: Vec<u64> = epoch.locations.iter().map(|copy| copy.node.0).collect();
    let second = Offset::new(2).expect("an offset");
    let range = OffsetRange::new(second, second).expect("a range");
    let shown = cluster.shown(2);
    assert!(!shown.stopped);
    let lose = declare_lost(&shown, range, cluster.boots(&holders));
    assert_eq!(cluster.admin(2, lose.clone()), Err(Rejected::StopRequired));
    let done = cluster.admin(2, stopped(&shown));
    assert!(done.is_ok(), "{done:?}");
    let lost = cluster.admin(2, lose);
    assert!(
        matches!(lost, Ok(Applied::ForceEnd { version: 1, .. })),
        "{lost:?}"
    );
    // The end stays, and so does what lies on either side.
    assert_eq!(end(&cluster.shown(2)), Some(3));
    let last = format!("{after}:1");
    for node in cluster.nodes().filter(|node| *node != old) {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "gap>1:2", "1:3", &last], "at {node}");
    }
    // The ID of the lost record is unknown, so none is taken for a whole
    // window from here, also not one that was sent since.
    let refused = Err(PublishError::IdNotReady);
    for id in ["before", "after"] {
        assert_eq!(cluster.publish(next, "orders", Some(id)), refused);
    }
    cluster.pass(119_999);
    assert_eq!(cluster.publish(next, "orders", Some("after")), refused);
    cluster.pass(1);
    let acked = cluster.publish(next, "orders", Some("after"));
    assert_eq!(acked, Ok((after, 2, false)));
}

impl Cluster {
    // Sends one message to the sequencer that cannot be stored, and waits
    // for the epoch that comes of it.
    fn reseated(&mut self) -> [u64; 3] {
        let before = self.epochs("orders").len();
        let sequencer = self.sequencer("orders").expect("an epoch");
        self.submit(sequencer, "orders", None);
        let timeout = self.view().cluster.settings.store_timeout_ms;
        self.pass(timeout - 1);
        assert_eq!(self.epochs("orders").len(), before, "too early");
        self.pass(1);
        assert_eq!(self.epochs("orders").len(), before + 1);
        self.copies("orders")
    }
}

#[test]
fn a_sequencer_goes_on_without_one_it_cannot_reach_and_not_a_second_time() {
    let mut cluster = Cluster::strict(6);
    let [old, first, _] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    // Everybody else reaches both ends of the link that is gone.
    cluster.cut(old, first);
    let members = cluster.reseated();
    assert_eq!(members[0], old);
    assert!(!members.contains(&first), "{members:?}");
    cluster.seconds(1);
    // The next one is out of its reach too, though not a majority of the
    // voters. It is not the others that have trouble.
    let no_voter = |node: &&u64| **node != old && **node > VOTERS as u64;
    let second = *members.iter().find(no_voter).expect("one more");
    cluster.cut(old, second);
    let members = cluster.reseated();
    assert_ne!(members[0], old);
    let acked = cluster.publish(members[0], "orders", None);
    assert!(matches!(acked, Ok((3, 1, false))), "{acked:?}");
}

#[test]
fn a_sequencer_that_cannot_reach_two_is_replaced_at_once() {
    let mut cluster = Cluster::strict(6);
    let [old, others @ ..] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    for other in others {
        cluster.cut(old, other);
    }
    let members = cluster.reseated();
    assert_ne!(members[0], old);
    cluster.seconds(1);
    let acked = cluster.publish(members[0], "orders", None);
    assert!(matches!(acked, Ok((2, 1, false))), "{acked:?}");
}

#[test]
fn with_no_other_node_to_take_a_member_out_the_sequencer_moves() {
    let mut cluster = Cluster::strict(3);
    let [old, other, reaches_both] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    cluster.cut(old, other);
    // There are three nodes for three copies, so nobody can be left out,
    // and the same one tries again.
    assert_eq!(cluster.reseated()[0], old);
    cluster.seconds(1);
    let members = cluster.reseated();
    assert_eq!(members[0], reaches_both);
    let acked = cluster.publish(members[0], "orders", None);
    assert!(matches!(acked, Ok((3, 1, false))), "{acked:?}");
}

// Six nodes. The sequencer left, and one member of the epoch that follows
// has not heard of that. A message is on its way to it. Returns the
// sequencer now and the member that is behind.
fn one_member_is_behind() -> (Cluster, u64, u64, u64) {
    let mut cluster = Cluster::of(6);
    let [old, _, behind] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    cluster.pass(1_000);
    let hear = cluster.nodes().filter(|node| *node != behind);
    let hear = Some(hear.map(NodeId).collect());
    cluster.log.borrow_mut().served = hear;
    cluster.leave(old, &mut BTreeMap::new());
    let next = cluster.sequencer("orders").expect("an epoch");
    assert_eq!(cluster.epochs("orders").len(), 2);
    assert!(next != behind && cluster.copies("orders").contains(&behind));
    let token = cluster.submit(next, "orders", None);
    (cluster, next, behind, token)
}

#[test]
fn a_member_that_is_behind_is_waited_for_longer_than_one_that_is_silent() {
    let (mut cluster, next, _, token) = one_member_is_behind();
    let settings = cluster.view().cluster.settings.clone();
    // It answers all the time that it has yet to hear of the epoch.
    let lag = settings.lag_reply_budget_ms - 1_000;
    assert!(lag > settings.store_timeout_ms);
    for _ in 0..lag / 100 {
        cluster.pass(100);
    }
    assert_eq!(cluster.epochs("orders").len(), 2);
    assert_eq!(cluster.acked(next, token), None);
    cluster.log.borrow_mut().served = None;
    // It is asked again within that time.
    for _ in 0..3 {
        cluster.pass(100);
    }
    assert_eq!(cluster.acked(next, token), Some(Ok((2, 1, false))));
    assert_eq!(cluster.epochs("orders").len(), 2);
}

#[test]
fn a_member_that_stays_behind_is_left_out_once_its_time_is_up() {
    let (mut cluster, next, behind, token) = one_member_is_behind();
    let budget = cluster.view().cluster.settings.lag_reply_budget_ms;
    for _ in 0..budget / 100 - 1 {
        cluster.pass(100);
    }
    assert_eq!(cluster.epochs("orders").len(), 2);
    for _ in 0..12 {
        cluster.pass(100);
    }
    assert_eq!(cluster.epochs("orders").len(), 3);
    let members = cluster.copies("orders");
    assert!(!members.contains(&behind), "{members:?}");
    // Two members have the message, so it may come out either way.
    let unknown = Some(Err(PublishError::UnknownOutcome));
    assert_eq!(cluster.acked(next, token), unknown);
    let acked = cluster.publish(members[0], "orders", None);
    assert!(matches!(acked, Ok((3, 1, false))), "{acked:?}");
}

// Three records on three nodes. One of the nodes is gone for good, and the
// operator goes on with a single copy of each message. Returns the node
// that sequences then, after a minute.
fn on_two_of_three(gone: impl FnOnce([u64; 3]) -> u64) -> (Cluster, u64) {
    let mut cluster = Cluster::strict(3);
    let members = cluster.copies("orders");
    for _ in 0..3 {
        let acked = cluster.publish(members[0], "orders", None);
        acked.expect("acknowledged");
        cluster.pass(1_000);
    }
    cluster.crash(gone(members));
    cluster.seconds(10);
    let single = |settings: &mut Settings| settings.replication = 1;
    let changed = cluster.log.borrow_mut().registry.change_settings(single);
    changed.expect("a valid number");
    cluster.seconds(60);
    let next = cluster.sequencer("orders").expect("an epoch");
    let acked = cluster.publish(next, "orders", None);
    assert!(matches!(acked, Ok((2, 1, false))), "{acked:?}");
    cluster.pass(100);
    (cluster, next)
}

#[test]
fn what_the_sequencer_heard_stands_in_for_a_copy_that_nobody_can_make() {
    // It is there to say that the node that is gone had synced everything,
    // so no third copy is owed on two nodes.
    let (mut cluster, next) = on_two_of_three(|[_, gone, _]| gone);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(epoch.phase, Phase::Recovered);
    assert_eq!(epoch.repair_from().get(), 3);
    let running: Vec<u64> = cluster.nodes().filter(|n| cluster.running(*n)).collect();
    for node in running {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "1:2", "1:3", "2:1"], "at {node}");
    }
    assert_eq!(cluster.publish(next, "orders", None), Ok((2, 2, false)));
}

#[test]
fn proof_of_an_earlier_sync_stands_in_for_a_copy_that_nobody_can_make() {
    // The sequencer is the one that is gone, and nobody else had heard
    // what the disks had synced.
    let (mut cluster, next) = on_two_of_three(|[old, ..]| old);
    cluster.seconds(600);
    // The epoch before still wants three copies, on two nodes. Readers
    // get no further than that.
    let epoch = cluster.epochs("orders")[0].clone();
    assert_eq!(
        (epoch.phase, epoch.repair_from()),
        (Phase::Decided, Offset::ZERO)
    );
    assert_eq!(cluster.read(next, "orders"), ["1:1", "1:2", "1:3"]);
    // Somebody knows better. The one that is gone had synced the first
    // record at least, and with that much the others still want copies.
    let proven = |through: u64| {
        let through = Offset::new(through).expect("an offset");
        let member = |replica: &Incarnation| DurableReport {
            member: Member {
                key: epoch.key,
                sequencer: epoch.sequencer,
                replica: *replica,
            },
            through,
        };
        Command::AdvanceProven {
            key: epoch.key,
            commits: vec![CommitReport {
                key: epoch.key,
                sequencer: epoch.sequencer,
                committed: Offset::new(3).expect("an offset"),
            }],
            durable: epoch.replicas.iter().map(member).collect(),
        }
    };
    let rest = OffsetRange::after(
        Offset::new(1).expect("an offset"),
        Offset::new(3).expect("an offset"),
    );
    let applied = cluster.command(next, proven(1));
    let Ok(Applied::AdvanceProven { repair, .. }) = applied else {
        panic!("{applied:?}");
    };
    assert_eq!(repair, [rest.expect("a range")]);
    cluster.seconds(60);
    assert_eq!(cluster.epochs("orders")[0].phase, Phase::Decided);
    // It had synced all of them, so no copy is owed.
    cluster.command(next, proven(3)).expect("good evidence");
    cluster.seconds(1);
    assert_eq!(cluster.epochs("orders")[0].phase, Phase::Recovered);
    let read = cluster.read(next, "orders");
    assert_eq!(read, ["1:1", "1:2", "1:3", "2:1"]);
}

// The members of a decided epoch of four records come back with the disk
// of each damaged at the record in `damaged`.
fn put_together_from(damaged: [u64; 3]) {
    let mut cluster = Cluster::strict(6);
    let members = cluster.copies("orders");
    let [old, ..] = members;
    for _ in 0..4 {
        cluster.publish(old, "orders", None).expect("acknowledged");
        cluster.pass(1_000);
    }
    // The end is fixed with nothing lost, and nobody gets to verify what
    // there is.
    cluster.lost.extend(["Verify", "Repair"]);
    cluster.crash(old);
    cluster.seconds(10);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(epoch.phase, Phase::Decided);
    assert!(epoch.decision.as_ref().is_some_and(|d| d.losses.is_empty()));
    for node in members {
        if cluster.running(node) {
            cluster.crash(node);
        }
    }
    for (node, token) in members.into_iter().zip(damaged) {
        cluster.damage(node, token);
    }
    for node in members {
        cluster.start(node);
    }
    cluster.lost.clear();
    cluster.seconds(20);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(epoch.phase, Phase::Recovered, "{damaged:?}");
    for node in cluster.nodes() {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "1:2", "1:3", "1:4"], "{damaged:?} at {node}");
    }
    // Every member has every record now, each from whoever had it.
    for token in 1..=4 {
        for member in members {
            let found = cluster.on_disk(member, token);
            assert!(found.is_some(), "{damaged:?}: {token} at {member}");
        }
    }
}

#[test]
fn an_epoch_is_put_together_from_disks_that_each_lost_a_record() {
    // Nobody has it whole in any of these, and every record is somewhere:
    // two members lost the same one, or each another.
    for damaged in [[1, 1, 2], [1, 2, 2], [1, 2, 3]] {
        put_together_from(damaged);
    }
}

#[test]
fn one_clean_member_brings_back_what_the_two_others_lost() {
    let mut cluster = Cluster::strict(6);
    let [old, others @ ..] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    cluster.pass(1_000);
    // The second record is acknowledged by all three, and gets to the disk
    // of its sequencer only.
    for other in others {
        cluster.core(other).store_mut().hold = true;
    }
    cluster.publish(old, "orders", None).expect("acknowledged");
    cluster.pass(1_000);
    cluster.lost.extend(["Verify", "Repair"]);
    for other in others {
        cluster.crash(other);
    }
    for other in others {
        cluster.start(other);
    }
    cluster.seconds(3);
    let epoch = &cluster.epochs("orders")[0];
    let mut known = tails(epoch);
    known.sort_unstable_by_key(|(node, ..)| *node != old);
    assert_eq!(known[0], (old, 2, true));
    assert!(
        known[1..]
            .iter()
            .all(|(_, tail, clean)| (*tail, *clean) == (1, false))
    );
    // The end is that of the clean one, and nothing is lost.
    let end = epoch
        .decision
        .as_ref()
        .map(|d| (d.end.get(), d.losses.len()));
    assert_eq!((epoch.phase, end), (Phase::Decided, Some((2, 0))));
    // It takes three disks all the same.
    cluster.lost.clear();
    let epoch = cluster.recovered_epoch();
    let second = epoch
        .locations
        .iter()
        .filter(|copy| copy.range.last().get() == 2);
    assert_eq!(second.count(), 3);
    for node in [old].into_iter().chain(others) {
        assert!(cluster.on_disk(node, 2).is_some(), "at {node}");
    }
    for node in cluster.nodes() {
        assert_eq!(cluster.read(node, "orders"), ["1:1", "1:2"], "at {node}");
    }
}

#[test]
fn what_one_disk_alone_held_is_lost_only_on_the_word_of_an_operator() {
    let (mut cluster, [old, ..]) = ended_on_the_word_of_one();
    cluster.crash(old);
    cluster.full.clear();
    cluster.seconds(600);
    let epoch = cluster.shown(2);
    assert_eq!(epoch.phase, Phase::Decided);
    assert!(epoch.decision.as_ref().is_some_and(|d| d.losses.is_empty()));
    let second = Offset::new(2).expect("an offset");
    let range = OffsetRange::new(second, second).expect("a range");
    let gone = cluster.boots(&[old]);
    let lost = cluster.admin(2, declare_lost(&epoch, range, gone));
    assert!(
        matches!(lost, Ok(Applied::ForceEnd { version: 1, .. })),
        "{lost:?}"
    );
    // It could still commit the record, so nobody is told before it is
    // known to have stopped.
    cluster.seconds(10);
    let epoch = cluster.shown(2);
    assert_eq!(epoch.phase, Phase::Decided);
    assert_eq!(cluster.read(2, "orders"), ["1:1"]);
    let done = cluster.admin(2, stopped(&epoch));
    assert!(done.is_ok(), "{done:?}");
    cluster.seconds(3);
    // The end stays where it was, with a gap below it. The first record
    // is served by the two that had it all along.
    let epoch = cluster.shown(2);
    let end = epoch.decision.as_ref().map(|d| d.end.get());
    assert_eq!((epoch.phase, end), (Phase::Recovered, Some(2)));
    for node in cluster.nodes().filter(|node| *node != old) {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "gap>1:2"], "at {node}");
    }
}

// A cluster in which another node has just made a copy of the second
// record for a member that is away. A second member does not verify, so
// the epoch stays open. Returns the members and the node with the copy.
fn copied_for_one_that_is_away() -> (Cluster, [u64; 3], u64) {
    let mut cluster = Cluster::strict(6);
    let members = cluster.copies("orders");
    // The one that is away has no vote, so that the registry goes on when
    // the node with the copy goes down as well.
    let [old, slow, away] = members;
    for id in ["one", "two"] {
        cluster
            .publish(old, "orders", Some(id))
            .expect("acknowledged");
        cluster.pass(1_000);
    }
    cluster.lost.extend(["Verify", "Repair"]);
    for node in members {
        cluster.crash(node);
    }
    for node in members {
        cluster.start(node);
    }
    cluster.seconds(5);
    cluster.crash(away);
    cluster.core(slow).store_mut().hold = true;
    cluster.lost.clear();
    for _ in 0..100 {
        cluster.pass(100);
        let copied = |node: &u64| !members.contains(node) && cluster.on_disk(*node, 2).is_some();
        if let Some(spare) = cluster.nodes().find(copied) {
            return (cluster, members, spare);
        }
    }
    panic!("nobody made a copy");
}

#[test]
fn a_repaired_copy_on_a_node_that_is_down_is_not_declared_lost_unnamed() {
    // The node goes down once the copy is on record, or before that.
    for goes_first in [false, true] {
        let (mut cluster, members, spare) = copied_for_one_that_is_away();
        assert!(cluster.epochs("orders")[0].locations.is_empty());
        if goes_first {
            cluster.crash(spare);
        }
        cluster.seconds(2);
        let epoch = &cluster.epochs("orders")[0];
        assert_eq!(epoch.phase, Phase::Decided);
        let listed: Vec<u64> = epoch.locations.iter().map(|copy| copy.node.0).collect();
        assert_eq!(listed, [spare], "{goes_first}");

        // The members lose the record, and all but the node with the copy
        // come back.
        for node in cluster.nodes() {
            if cluster.running(node) {
                cluster.crash(node);
            }
        }
        for node in members {
            cluster.damage(node, 2);
        }
        for node in cluster.nodes().filter(|node| *node != spare) {
            cluster.start(node);
        }
        cluster.seconds(30);
        let asked = cluster
            .nodes()
            .find(|node| *node != spare)
            .expect("a node that is up");
        let epoch = cluster.shown(asked);
        assert_eq!(epoch.phase, Phase::Decided);
        let second = Offset::new(2).expect("an offset");
        let range = OffsetRange::new(second, second).expect("a range");
        let lost = cluster.admin(asked, declare_lost(&epoch, range, Vec::new()));
        let missing = vec![NodeId(spare)];
        assert_eq!(lost, Err(Rejected::IncompleteEvidence { missing }));

        // It comes back with the only copy, and nothing is lost.
        cluster.start(spare);
        cluster.seconds(20);
        let epoch = &cluster.epochs("orders")[0];
        assert_eq!(epoch.phase, Phase::Recovered);
        for node in cluster.nodes() {
            let read = cluster.read(node, "orders");
            assert!(read.starts_with(&["1:1".into(), "1:2".into()]), "{read:?}");
        }
    }
}

#[test]
fn a_repaired_copy_goes_on_record_after_its_node_has_left() {
    let (mut cluster, _, spare) = copied_for_one_that_is_away();
    // It leaves in good order, so everybody knows at once that it is down.
    cluster.core(spare).stop();
    cluster.pass(100);
    assert!(!cluster.view().nodes[&NodeId(spare)].up);
    assert!(cluster.epochs("orders")[0].locations.is_empty());
    cluster.crash(spare);
    cluster.seconds(2);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(epoch.phase, Phase::Decided);
    // Another node makes a copy in its place, and both are listed.
    let listed: Vec<u64> = epoch.locations.iter().map(|copy| copy.node.0).collect();
    assert_eq!(listed.len(), 2, "{listed:?}");
    assert!(listed.contains(&spare), "{listed:?}");
}

#[test]
fn a_disk_that_lost_a_record_after_the_end_was_fixed_does_not_have_to_be_given_up() {
    let (mut cluster, [old, ..]) = ended_on_the_word_of_one();
    let second = Offset::new(2).expect("an offset");
    let range = OffsetRange::new(second, second).expect("a range");
    let ended = cluster.shown(2);
    assert_eq!(ended.may_hold(range), BTreeSet::from([NodeId(old)]));
    // The only copy is damaged, and its node comes back without it.
    cluster.crash(old);
    cluster.damage(old, 2);
    cluster.start(old);
    cluster.full.clear();
    cluster.seconds(20);
    // The end stays, and the record says that nobody has it any more.
    let epoch = cluster.shown(2);
    assert_eq!(epoch.phase, Phase::Decided);
    assert_eq!(epoch.decision, ended.decision);
    assert_eq!(epoch.may_hold(range), BTreeSet::new());
    // That is said once, however long nobody decides.
    let answers = |cluster: &Cluster| {
        let of = |command: &Command| matches!(command, Command::Fenced { .. });
        cluster.outcomes(of).len()
    };
    let said = answers(&cluster);
    cluster.seconds(600);
    assert_eq!(answers(&cluster), said);
    let lost = cluster.admin(2, declare_lost(&epoch, range, Vec::new()));
    assert!(
        matches!(lost, Ok(Applied::ForceEnd { version: 1, .. })),
        "{lost:?}"
    );
    cluster.seconds(10);
    assert_eq!(cluster.epochs("orders")[0].phase, Phase::Recovered);
    for node in cluster.nodes() {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "gap>1:2"], "at {node}");
    }
}

#[test]
fn history_is_read_from_members_that_never_answered_the_seal() {
    let (mut cluster, [old, one, other]) = ended_on_the_word_of_one();
    // The others are heard again, copy the last record and say nothing of
    // the one before. Then the only one that did is gone.
    cluster.full.clear();
    let epoch = cluster.recovered_epoch();
    assert_eq!(tails(&epoch), [(old, 2, true)]);
    cluster.crash(old);
    cluster.seconds(60);
    for node in cluster.nodes().filter(|node| *node != old) {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "1:2"], "at {node}");
    }
    // What was proved once is no promise. The one that is asked first has
    // lost the record since, and nobody knows. Whoever asks it goes on to
    // the next, as it does itself, and it copies the record again.
    assert!(one < other);
    for node in cluster.nodes().filter(|node| ![old, other].contains(node)) {
        cluster.damage_unnoticed(one, 1);
        assert_eq!(cluster.all_with(1), BTreeSet::from([old, other]));
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "1:2"], "at {node}");
        cluster.seconds(10);
        assert!(cluster.all_with(1).contains(&one), "{node} did not ask it");
    }
    // Both copies are damaged before one can help the other. That is an
    // error, and no gap.
    for node in [one, other] {
        cluster.crash(node);
        cluster.damage(node, 1);
    }
    for node in [one, other] {
        cluster.start(node);
    }
    cluster.seconds(10);
    for node in cluster.nodes().filter(|node| *node != old) {
        cluster
            .core(node)
            .read(1, orders_from(ReadStart::Oldest, 0));
        cluster.settle();
        let reads = cluster.core(node).take_reads();
        assert_eq!(reads, [(1, Err(missed(1, 1)))], "at {node}");
        cluster.observe();
    }
}

#[test]
fn a_sequencer_knows_ids_it_never_reported_as_long_as_its_disk_has_them() {
    for damaged in [false, true] {
        let (mut cluster, [old, others @ ..]) = ended_on_the_word_of_one();
        cluster.full.clear();
        cluster.recovered_epoch();
        if damaged {
            // The one that is still there does not get to help them.
            cluster.lost.insert("Fetch");
            for other in others {
                cluster.crash(other);
                cluster.damage(other, 1);
            }
            for other in others {
                cluster.start(other);
            }
        }
        // Nobody else can sequence any more, so it is the turn of one that
        // never answered the seal.
        for node in cluster.nodes() {
            if node != old && !others.contains(&node) {
                let change = NodeChange {
                    roles: Some(Roles::STORAGE),
                    ..NodeChange::default()
                };
                cluster.insist(|cluster| cluster.update_of(node, change.clone()));
            }
        }
        cluster.crash(old);
        cluster.lost.clear();
        cluster.seconds(8);
        let next = cluster.sequencer("orders").expect("an epoch");
        assert!(others.contains(&next), "it is another one: {next}");
        assert_eq!(cluster.on_disk(next, 1).is_none(), damaged);
        let known = match damaged {
            false => Ok((1, 1, true)),
            // It cannot tell, and does not take the retry for a new one.
            true => Err(PublishError::IdNotReady),
        };
        let acked = cluster.publish(next, "orders", Some("first"));
        assert_eq!(acked, known, "damaged: {damaged}");
    }
}

#[test]
fn what_some_disk_still_has_is_kept_when_no_disk_has_it_all() {
    // Four records on three disks. All of them lose their power at once,
    // and each comes back with one record that is damaged. Only what is
    // damaged on all three is lost.
    let whole = ["1:1", "1:2", "1:3", "1:4", "gap>1:end"];
    let without_first = ["gap>1:1", "1:2", "1:3", "1:4", "gap>1:end"];
    for (damaged, holes, expected) in [
        ([1, 2, 3], 0, whole),
        ([1, 1, 2], 0, whole),
        ([1, 1, 1], 1, without_first),
    ] {
        let mut cluster = Cluster::strict(6);
        let members = cluster.copies("orders");
        for id in ["a", "b", "c", "d"] {
            let acked = cluster.publish(members[0], "orders", Some(id));
            acked.expect("acknowledged");
            cluster.pass(1_000);
        }
        for node in members {
            cluster.crash(node);
        }
        for (node, token) in members.into_iter().zip(damaged) {
            cluster.damage(node, token);
        }
        for node in members {
            cluster.start(node);
        }
        let epoch = cluster.recovered_epoch();
        assert!(tails(&epoch).iter().all(|(.., clean)| !clean));
        let decision = epoch.decision.as_ref().expect("an end");
        // What came after the last record nobody can know, so that is a
        // loss as well.
        let found = (decision.end.get(), decision.losses.len());
        assert_eq!(found, (4, holes + 1), "{damaged:?}");
        for node in cluster.nodes() {
            let read = cluster.read(node, "orders");
            assert_eq!(read, expected, "{damaged:?} at {node}");
        }
        // And every member has all there is again.
        for token in 1..=4 {
            let lost = damaged.iter().all(|at| *at == token);
            for member in members {
                let found = cluster.on_disk(member, token);
                assert!(lost || found.is_some(), "{damaged:?}: {token} at {member}");
            }
        }
        // A message with an ID waits for a whole window, whether it was
        // kept or lost.
        let next = cluster.sequencer("orders").expect("an epoch");
        for id in ["a", "d"] {
            let acked = cluster.publish(next, "orders", Some(id));
            assert_eq!(acked, Err(PublishError::IdNotReady), "{damaged:?}");
        }
    }
}

#[test]
fn readers_wait_one_turn_for_a_sequencer_that_cannot_reach_a_member() {
    // Whatever the rank of the nodes that could step in for it, it has no
    // turn itself.
    for nodes in 4..=9 {
        let mut cluster = Cluster::strict(nodes);
        let [old, other, _] = cluster.copies("orders");
        cluster.publish(old, "orders", None).expect("acknowledged");
        cluster.pass(1_000);
        cluster.cut(old, other);
        cluster.submit(old, "orders", None);
        for _ in 0..40 {
            if cluster.epochs("orders").len() == 1 {
                cluster.pass(100);
            }
        }
        assert_eq!(cluster.epochs("orders").len(), 2, "{nodes} nodes");
        // In small steps: each exchange between nodes takes one of them.
        for _ in 0..170 {
            cluster.pass(100);
        }
        let epoch = &cluster.epochs("orders")[0];
        assert_eq!(epoch.phase, Phase::Recovered, "{nodes} nodes");
    }
}

// A member dies, and the epoch goes on without it: once its sequencer has
// waited for it long enough, or if there is nothing to store, once the
// voters take it down. Returns how long the members that are left take
// from there to an end, whether the member was still up then, and the
// answers of each proposal that was accepted until there, with whether each
// has a tail.
// With `slow_ms` their disks take that long to say what the epoch has.
fn without_one_that_died(busy: bool, slow_ms: u64) -> (u64, bool, Vec<(&'static str, Vec<bool>)>) {
    let mut cluster = Cluster::strict(4);
    let [old, other, silent] = cluster.copies("orders");
    cluster.publish(old, "orders", None).expect("acknowledged");
    cluster.pass(1_000);
    let key = cluster.epochs("orders")[0].key;
    cluster.crash(silent);
    if slow_ms > 0 {
        for node in [old, other] {
            let store = cluster.core(node).store_mut();
            store.keep_back = Some(|op| matches!(op, StoreOp::Seal { .. }));
        }
    }
    if busy {
        cluster.submit(old, "orders", None);
    }
    let mut closed = None;
    for step in 0..200 {
        cluster.pass(50);
        let epochs = cluster.epochs("orders");
        if epochs.len() == 1 {
            continue;
        }
        let closed = *closed.get_or_insert(step);
        if (step - closed) * 50 == slow_ms {
            for node in [old, other] {
                cluster.core(node).store_mut().keep_back = None;
            }
        }
        if epochs[0].decision.is_none() {
            continue;
        }
        let up = cluster.view().nodes[&NodeId(silent)].up;
        let log = cluster.log.borrow();
        let accepted = log.applied.iter().filter(|(_, outcome)| outcome.is_ok());
        let proposed = accepted.filter_map(|(command, _)| {
            let (name, of, answers) = match command {
                Command::Fenced { key, answers } => ("Fenced", key, answers),
                Command::Decided { key, answers, .. } => ("Decided", key, answers),
                Command::SealClean { key, answers, .. } => ("SealClean", key, answers),
                _ => return None,
            };
            let tails = answers.iter().map(|answer| answer.tail.is_some());
            (*of == key).then(|| (name, tails.collect()))
        });
        let mut proposed: Vec<_> = proposed.collect();
        let end = proposed.iter().position(|(name, _)| *name != "Fenced");
        proposed.truncate(end.expect("an end") + 1);
        return ((step - closed) * 50, up, proposed);
    }
    panic!("the epoch never ends");
}

#[test]
fn a_handoff_waits_for_a_silent_member_only_until_the_voters_take_it_down() {
    let settings = Settings::default();
    // It may only be slow, so it gets its time to answer clean, and the
    // two others are heard meanwhile.
    let (waited, up, proposed) = without_one_that_died(true, 0);
    assert_eq!((waited, up), (settings.seal_clean_wait_ms, true));
    assert_eq!(proposed, [("Decided", vec![true, true])]);
    // It was taken down. The first tail that is read is the end. Whether the
    // fence before it goes on record by itself depends on how close they come.
    let (waited, up, proposed) = without_one_that_died(false, 0);
    assert_eq!((waited, up), (0, false));
    let (end, before) = proposed.split_last().expect("an end");
    assert_eq!(*end, ("Decided", vec![true]));
    assert!(before.iter().all(|fence| *fence == ("Fenced", vec![false])));
    // Where the disks take long, the fences go on record as they come, and
    // only the first tail is waited for.
    let (waited, up, proposed) = without_one_that_died(false, 200);
    assert_eq!((waited, up), (250, false));
    let fences = [vec![false], vec![false, false]].map(|tails| ("Fenced", tails));
    assert_eq!(proposed[..2], fences);
    assert_eq!(proposed[2..], [("Decided", vec![true, false])]);
}

#[test]
fn copies_are_made_while_no_majority_of_the_voters_is_left() {
    let mut cluster = Cluster::strict(7);
    let members = cluster.copies("orders");
    let [old, ..] = members;
    let voters: Vec<u64> = (1..=3).filter(|node| !members.contains(node)).collect();
    assert!(voters.len() == 2 && old > 3, "{members:?}");
    for _ in 0..3 {
        cluster.publish(old, "orders", None).expect("acknowledged");
        cluster.pass(1_000);
    }
    // The end is fixed without the sequencer, which comes back without the
    // second record. Nobody gets to find that out.
    cluster.lost.extend(["Verify", "Repair"]);
    cluster.crash(old);
    cluster.seconds(10);
    cluster.damage(old, 2);
    cluster.start(old);
    cluster.seconds(2);
    assert_eq!(cluster.epochs("orders")[0].phase, Phase::Decided);
    for voter in &voters {
        cluster.crash(*voter);
    }
    cluster.seconds(10);
    let left: Vec<u64> = cluster.nodes().filter(|n| cluster.running(*n)).collect();
    for node in &left {
        assert!(!cluster.core(*node).is_ready(), "{node}");
    }
    assert_eq!(cluster.on_disk(old, 2), None);
    let applied = cluster.view().applied;
    let carried = cluster.carried.len();
    // The nodes that are left serve nobody, and work for each other.
    cluster.lost.clear();
    cluster.seconds(60);
    assert!(cluster.on_disk(old, 2).is_some());
    for node in &left {
        assert!(!cluster.core(*node).is_ready(), "{node}");
    }
    assert_eq!(cluster.view().applied, applied);
    let repairs = |cluster: &Cluster| {
        let kinds = cluster.carried[carried..].iter();
        kinds.filter(|kind| **kind == "Repair").count()
    };
    assert_eq!(repairs(&cluster), 1);
    // A majority only has to put it on record.
    cluster.start(voters[0]);
    assert_eq!(cluster.epochs("orders")[0].phase, Phase::Recovered);
    assert_eq!(repairs(&cluster), 1);
    cluster.seconds(2);
    for node in left {
        assert!(cluster.core(node).is_ready(), "{node}");
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "1:2", "1:3"], "at {node}");
    }
}

fn just(at: u64) -> OffsetRange {
    let at = Offset::new(at).expect("an offset");
    OffsetRange::new(at, at).expect("a range")
}

// The nodes that are on record with the record at `at` of an epoch.
fn listed(epoch: &EpochView, at: u64) -> BTreeSet<u64> {
    let copies = epoch.locations.iter();
    let copies = copies.filter(|copy| copy.range.covers(&just(at)));
    copies.map(|copy| copy.node.0).collect()
}

impl Cluster {
    // `count` records of the first epoch, on the disks of all its members.
    // Returns those, the sequencer first.
    fn with_records(count: u64) -> (Self, [u64; 3]) {
        Self::strict(6).and_records(count)
    }

    fn and_records(mut self, count: u64) -> (Self, [u64; 3]) {
        let members = self.copies("orders");
        for _ in 0..count {
            let acked = self.publish(members[0], "orders", None);
            acked.expect("acknowledged");
            self.pass(1_000);
        }
        (self, members)
    }

    // The disks of `nodes` lose the record of publish `token`.
    fn lose(&mut self, nodes: &BTreeSet<u64>, token: u64) {
        for node in nodes {
            self.crash(*node);
            self.damage(*node, token);
        }
        for node in nodes {
            self.start(*node);
        }
        self.seconds(30);
    }

    // What `node` itself told of its own copies, by epoch, with one entry
    // for each command.
    fn told_by(&self, node: u64) -> BTreeMap<EpochKey, Vec<Vec<OffsetRange>>> {
        let log = self.log.borrow();
        let landed = log.registry.steps().iter().flat_map(|step| &step.landed);
        let mut told: BTreeMap<EpochKey, Vec<Vec<OffsetRange>>> = BTreeMap::new();
        for command in landed
            .filter(|landed| landed.node == NodeId(node))
            .flat_map(|landed| &landed.commands)
        {
            let Command::Repaired { key, receipts } = command else {
                continue;
            };
            let own = receipts.iter().filter(|r| r.holder.node.0 == node);
            let entries = told.entry(*key).or_default();
            entries.extend(own.map(|receipt| receipt.ranges.clone()));
        }
        told.retain(|_, commands| !commands.is_empty());
        told
    }

    // The nodes that have the record `token` on their disk.
    fn disks_with(&self, token: u64) -> Vec<u64> {
        let has = |node: &u64| self.on_disk(*node, token).is_some();
        self.nodes().filter(has).collect()
    }

    // The epochs of which `node` was a member and that were recovered while it
    // was down, without all that it may have being on record.
    fn recovered_without(&self, node: u64) -> BTreeSet<EpochKey> {
        let log = self.log.borrow();
        let mut recovered = BTreeSet::new();
        let mut missed = BTreeSet::new();
        for view in log.registry.steps().iter().map(|step| &step.view) {
            let is_down = !view.nodes[&NodeId(node)].up;
            let epochs = view.shards.iter().flat_map(|shard| &shard.epochs);
            for epoch in epochs.filter(|epoch| epoch.phase == Phase::Recovered) {
                let is_new = recovered.insert(epoch.key);
                let end = epoch.decision.as_ref().expect("an end").end.get();
                let is_listed = (1..=end).all(|at| listed(epoch, at).contains(&node));
                if is_new && is_down && !is_listed && epoch.replica(NodeId(node)).is_some() {
                    missed.insert(epoch.key);
                }
            }
        }
        missed
    }
}

// A member is away while its epoch of two records is recovered, and comes
// back with both on its disk. Then everybody who was listed until then
// loses the second one, and does not get to copy it again at first.
fn the_only_one_left_was_away(
    case: &str,
    place: usize,
    leaves: impl FnOnce(&mut Cluster, [u64; 3], u64),
    returns: impl FnOnce(&mut Cluster, u64),
) {
    let (mut cluster, members) = Cluster::with_records(2);
    let away = members[place];
    leaves(&mut cluster, members, away);
    let epoch = cluster.recovered_epoch();
    let others = listed(&epoch, 2);
    assert!(!others.contains(&away), "{case}: {others:?}");

    returns(&mut cluster, away);
    cluster.seconds(20);
    let epoch = &cluster.epochs("orders")[0];
    for at in [1, 2] {
        assert!(listed(epoch, at).contains(&away), "{case}: {epoch:?}");
    }
    cluster.lost.insert("Fetch");
    cluster.lose(&others, 2);
    let only = BTreeSet::from([away]);
    assert_eq!(cluster.all_with(2), only, "{case}");

    // An operator who does not know of it is told whom to ask, and nobody
    // has to give up the record.
    let epoch = cluster.shown(away);
    let done = cluster.admin(away, stopped(&epoch));
    assert!(done.is_ok(), "{case}: {done:?}");
    let named: Vec<u64> = others.iter().copied().collect();
    let gone = cluster.boots(&named);
    let lost = cluster.admin(away, declare_lost(&epoch, just(2), gone));
    let missing = vec![NodeId(away)];
    assert_eq!(
        lost,
        Err(Rejected::IncompleteEvidence { missing }),
        "{case}"
    );
    cluster.lost.clear();
    for node in cluster.nodes() {
        // Where all members had crashed, readers are told that nobody
        // knows what came after the two.
        let read = cluster.read(node, "orders");
        assert_eq!(read[..2], ["1:1", "1:2"], "{case}: at {node}");
    }
    assert_eq!(cluster.all_with(2), only, "{case}");
    // The others copy it from there once they have given up the calls that
    // were lost.
    cluster.seconds(150);
    assert!(cluster.all_with(2).is_superset(&others), "{case}");
}

#[test]
fn a_member_that_was_only_cut_off_is_the_one_that_still_has_a_record() {
    the_only_one_left_was_away(
        "cut off",
        2,
        |cluster, _, away| cluster.isolate(away),
        |cluster, away| cluster.reconnect(away),
    );
}

#[test]
fn a_member_that_was_down_is_the_one_that_still_has_a_record() {
    the_only_one_left_was_away(
        "down",
        2,
        |cluster, _, away| cluster.crash(away),
        |cluster, away| cluster.start(away),
    );
}

#[test]
fn the_sequencer_that_died_is_the_one_that_still_has_a_record() {
    the_only_one_left_was_away(
        "the sequencer, down",
        0,
        |cluster, _, away| cluster.crash(away),
        |cluster, away| cluster.start(away),
    );
    the_only_one_left_was_away(
        "the sequencer, cut off",
        0,
        |cluster, _, away| cluster.isolate(away),
        |cluster, away| cluster.reconnect(away),
    );
}

#[test]
fn a_member_that_left_before_it_was_verified_is_the_one_that_still_has_a_record() {
    the_only_one_left_was_away(
        "left after its report",
        2,
        |cluster, members, away| {
            // All report what they hold, and nobody gets to verify it.
            cluster.lost.extend(["Verify", "Repair"]);
            for node in members {
                cluster.crash(node);
            }
            for node in members {
                cluster.start(node);
            }
            cluster.seconds(5);
            assert_eq!(cluster.epochs("orders")[0].phase, Phase::Decided);
            cluster.crash(away);
            cluster.lost.clear();
        },
        |cluster, away| cluster.start(away),
    );
}

// An epoch of two records is recovered without its last member, which is on
// record with them and not listed among the copies. Then a disaster destroys
// all that are listed, and the other members. The one that is left has to tell
// of its copies by itself, in a generation in which it is a member of nothing.
fn the_only_one_left_after_a_disaster(case: &str, leaves: impl FnOnce(&mut Cluster, [u64; 3])) {
    let settings = Settings::default();
    let (mut cluster, members) = Cluster::mortal(8, settings).and_records(2);
    let [.., away] = members;
    leaves(&mut cluster, members);
    let epoch = cluster.recovered_epoch();
    let mut doomed = listed(&epoch, 2);
    assert!(!doomed.contains(&away), "{case}: {epoch:?}");
    let may_hold = epoch.may_hold(just(2));
    assert!(may_hold.contains(&NodeId(away)), "{case}: {epoch:?}");
    doomed.extend(members.iter().filter(|member| **member != away));

    let left = cluster.struck(&doomed);
    let mut disks = cluster.disks_with(2);
    disks.retain(|node| left.contains(node));
    assert_eq!(disks, [away], "{case}");
    for node in &left {
        let read = cluster.read(*node, "orders");
        assert_eq!(read[..2], ["1:1", "1:2"], "{case}: at {node}");
    }
    let epoch = &cluster.epochs("orders")[0];
    for at in [1, 2] {
        assert!(listed(epoch, at).contains(&away), "{case}: {epoch:?}");
    }
}

impl Cluster {
    // A disaster destroys `doomed`, and the others go on in a new generation
    // until it is whole. Returns those.
    fn struck(&mut self, doomed: &BTreeSet<u64>) -> Vec<u64> {
        let left: Vec<u64> = self.nodes().filter(|id| !doomed.contains(id)).collect();
        let (nobody, mut seen) = (BTreeSet::new(), BTreeMap::new());
        self.strike(doomed, &left, &nobody, false, &mut seen);
        self.mend(&mut seen);
        left
    }
}

#[test]
fn a_member_that_left_after_its_report_is_the_only_one_left_after_a_disaster() {
    let leaves = |stops: bool| {
        move |cluster: &mut Cluster, members: [u64; 3]| {
            // All report what they hold, and nobody gets to verify it.
            cluster.lost.extend(["Verify", "Repair"]);
            for node in members {
                cluster.crash(node);
            }
            for node in members {
                cluster.start(node);
            }
            cluster.seconds(5);
            assert_eq!(cluster.epochs("orders")[0].phase, Phase::Decided);
            match stops {
                true => cluster.crash(members[2]),
                false => cluster.isolate(members[2]),
            }
            cluster.lost.clear();
        }
    };
    the_only_one_left_after_a_disaster("down", leaves(true));
    the_only_one_left_after_a_disaster("cut off, and it runs", leaves(false));
}

#[test]
fn a_member_that_was_given_up_is_the_only_one_left_after_a_disaster() {
    the_only_one_left_after_a_disaster("given up", |cluster, members| {
        let [old, other, away] = members;
        for node in members {
            cluster.crash(node);
        }
        // One after the other says what it has, and only one of them stays.
        cluster.start(away);
        cluster.seconds(8);
        cluster.crash(away);
        cluster.start(other);
        cluster.seconds(8);
        let outside = cluster.nodes().find(|node| !members.contains(node));
        let outside = outside.expect("nodes without a copy");
        let epoch = cluster.shown(outside);
        let mut known = tails(&epoch);
        known.sort_unstable();
        let mut both = [(other, 2, false), (away, 2, false)];
        both.sort_unstable();
        assert_eq!((epoch.phase, &known[..]), (Phase::Fenced, &both[..]));
        let mut command = force(&epoch, &[old, away]);
        if let Command::ForceEnd { gone, .. } = &mut command {
            *gone = cluster.boots(&[old, away]);
        }
        let ended = cluster.admin(outside, command);
        assert!(matches!(ended, Ok(Applied::ForceEnd { .. })), "{ended:?}");
        let done = cluster.admin(outside, stopped(&epoch));
        assert!(done.is_ok(), "{done:?}");
    });
}

// The member was cut off before anybody had put on record that the records
// are on its disk.
#[test]
fn a_copy_that_was_never_on_record_does_not_fill_the_gap_after_a_disaster() {
    let mut cluster = Cluster::mortal(8, Settings::default());
    let [old, _, away] = cluster.copies("orders");
    for _ in 0..2 {
        cluster.publish(old, "orders", None).expect("acknowledged");
    }
    cluster.isolate(away);
    let doomed = listed(&cluster.recovered_epoch(), 2);
    assert!(!doomed.contains(&away), "{doomed:?}");
    let left = cluster.struck(&doomed);
    assert!(cluster.disks_with(2).contains(&away));
    // Its node may only look at it again after a while.
    for _ in 0..2 {
        for node in &left {
            let read = cluster.read(*node, "orders");
            assert_eq!(read[0], "gap>1:2", "at {node}: {read:?}");
        }
        cluster.seconds(60);
    }
}

impl Cluster {
    // Two records of which three nodes are on record with a copy, and one of
    // these was removed after that. Returns it, and the two others.
    fn with_one_removed() -> (Self, u64, BTreeSet<u64>) {
        let (mut cluster, members) = Self::mortal(8, Settings::default()).and_records(2);
        let gone = members.into_iter().max().expect("three members");
        let drain = cluster.drain_of(gone, true);
        cluster.admin(1, drain).expect("drains");
        cluster.recovered_epoch();
        {
            let registry = &mut cluster.log.borrow_mut().registry;
            registry.set_voters_hold_all(NodeId(1), true);
        }
        cluster.seconds(20);
        let remove = Command::Remove {
            by: ADMIN,
            node: NodeId(gone),
            expect: cluster.view().nodes[&NodeId(gone)].changed,
            force: true,
        };
        cluster.admin(1, remove).expect("removed");
        cluster.seconds(5);
        let mut others = listed(&cluster.recovered_epoch(), 2);
        assert!(others.remove(&gone) && others.len() == 2, "{others:?}");
        (cluster, gone, others)
    }
}

// Nobody thinks of naming the one that went long before.
#[test]
fn a_node_that_was_removed_keeps_no_loss_from_being_told_after_a_disaster() {
    let (mut cluster, gone, others) = Cluster::with_one_removed();
    let mut left: Vec<u64> = cluster.nodes().collect();
    left.retain(|node| *node != gone && !others.contains(node));
    let (off, mut seen) = (BTreeSet::from([gone]), BTreeMap::new());
    cluster.strike(&others, &left, &off, false, &mut seen);
    cluster.mend(&mut seen);
    for node in left {
        let read = cluster.read(node, "orders");
        assert_eq!(read[0], "gap>1:2", "at {node}: {read:?}");
    }
}

#[test]
fn a_loss_can_be_declared_once_the_node_that_was_removed_is_named_as_well() {
    let (mut cluster, gone, others) = Cluster::with_one_removed();
    for node in &others {
        cluster.crash(*node);
    }
    cluster.seconds(20);
    let asked = cluster.running_nodes()[0];
    let epoch = cluster.shown(asked);
    cluster.admin(asked, stopped(&epoch)).expect("noted");
    let mut lose = |named: &[u64]| {
        let command = Command::ForceEnd {
            request_id: [named.len() as u8; 16],
            by: ADMIN,
            key: epoch.key,
            expect: ExpectedState {
                phase: epoch.phase,
                version: epoch.decision.as_ref().map(|decision| decision.version),
            },
            range: OffsetRange::new(just(1).first(), just(2).last()),
            reviewed: None,
            gone: cluster.boots(named),
            answers: Vec::new(),
            accept_loss: true,
            reason: "all three are gone".to_owned(),
        };
        cluster.admin(asked, command)
    };
    let mut named = Vec::from_iter(others);
    let missing = vec![NodeId(gone)];
    let refused = Err(Rejected::IncompleteEvidence { missing });
    assert_eq!(lose(&named), refused);
    named.push(gone);
    let ended = lose(&named);
    assert!(matches!(ended, Ok(Applied::ForceEnd { .. })), "{ended:?}");
    cluster.seconds(5);
    let read = cluster.read(asked, "orders");
    assert_eq!(read[0], "gap>1:2", "{read:?}");
}

#[test]
fn a_member_that_comes_back_with_a_damaged_record_tells_of_the_others() {
    let (mut cluster, [.., away]) = Cluster::with_records(3);
    cluster.crash(away);
    let mut others = listed(&cluster.recovered_epoch(), 2);
    // Nobody can help it: the others have lost the record as well, but for
    // one that is down.
    let last = others.pop_last().expect("a copy");
    cluster.crash(last);
    cluster.lose(&others, 2);
    cluster.damage(away, 2);
    cluster.start(away);
    cluster.seconds(20);
    assert_eq!(cluster.all_with(2), BTreeSet::from([last]));
    let has = |cluster: &Cluster| {
        let epoch = &cluster.epochs("orders")[0];
        [1, 2, 3].map(|at| listed(epoch, at).contains(&away))
    };
    assert_eq!(has(&cluster), [true, false, true]);
    // What it does not have is not asked for or told of again and again.
    let told = cluster.told_by(away);
    let carried = cluster.carried.len();
    cluster.seconds(600);
    assert_eq!(cluster.told_by(away), told);
    assert!(!cluster.carried[carried..].contains(&"Fetch"));
    // Once that one is back, all of them copy the record from it.
    cluster.start(last);
    cluster.seconds(90);
    others.extend([away, last]);
    assert_eq!(cluster.all_with(2), others);
    assert_eq!(has(&cluster), [true, true, true]);
}

#[test]
fn a_member_that_comes_back_after_a_loss_was_declared_fills_no_gap() {
    let (mut cluster, [.., away]) = Cluster::with_records(3);
    cluster.crash(away);
    let epoch = cluster.recovered_epoch();
    cluster.lose(&listed(&epoch, 2), 2);
    let asked = cluster.nodes().find(|node| *node != away).expect("a node");
    let epoch = cluster.shown(asked);
    let done = cluster.admin(asked, stopped(&epoch));
    assert!(done.is_ok(), "{done:?}");
    let named: Vec<u64> = epoch.may_hold(just(2)).iter().map(|node| node.0).collect();
    let gone = cluster.boots(&named);
    let lost = cluster.admin(asked, declare_lost(&epoch, just(2), gone));
    assert!(matches!(lost, Ok(Applied::ForceEnd { .. })), "{lost:?}");
    cluster.seconds(10);

    cluster.start(away);
    cluster.seconds(20);
    // It has the record that was given up, and tells of the two others.
    // Nobody copies that from it.
    assert_eq!(cluster.all_with(2), BTreeSet::from([away]));
    let told = cluster.told_by(away).into_values().flatten().flatten();
    let told: BTreeSet<_> = told.collect();
    assert_eq!(told, BTreeSet::from([just(1), just(3)]));
    let epoch = &cluster.epochs("orders")[0];
    let has = [1, 2, 3].map(|at| listed(epoch, at).contains(&away));
    assert_eq!(has, [true, false, true]);
    assert_eq!(listed(epoch, 2), BTreeSet::new());
    for node in cluster.nodes() {
        let read = cluster.read(node, "orders");
        assert_eq!(read, ["1:1", "gap>1:2", "1:3"], "at {node}");
    }
}

#[test]
fn a_member_that_comes_back_with_more_than_the_end_tells_of_what_was_kept() {
    let (mut cluster, [old, ..]) = Cluster::with_records(2);
    // A third record gets to the disk of its sequencer and no further.
    cluster.lost.insert("Store");
    cluster.submit(old, "orders", None);
    cluster.pass(1_000);
    cluster.crash(old);
    cluster.lost.clear();
    assert!(cluster.on_disk(old, 3).is_some());
    let epoch = cluster.recovered_epoch();
    let end = epoch.decision.as_ref().map(|decision| decision.end.get());
    assert_eq!(end, Some(2));
    assert!(!listed(&epoch, 2).contains(&old));

    cluster.start(old);
    cluster.seconds(20);
    let epoch = &cluster.epochs("orders")[0];
    let own = epoch.locations.iter().filter(|copy| copy.node.0 == old);
    let own: Vec<_> = own
        .map(|copy| (copy.range.first().get(), copy.range.last().get()))
        .collect();
    assert_eq!(own, [(1, 2)]);
    for node in cluster.nodes() {
        assert_eq!(cluster.read(node, "orders"), ["1:1", "1:2"], "at {node}");
    }
}

#[test]
fn a_member_that_is_back_before_the_recovery_and_not_heard_is_listed_after_it() {
    let (mut cluster, [old, slow, away], spare) = copied_for_one_that_is_away();
    // It is back while the epoch waits for another member, and nothing
    // that anybody asks gets through to it.
    for other in cluster.nodes().filter(|other| *other != away) {
        for class in [LinkClass::Control, LinkClass::Data, LinkClass::Bulk] {
            cluster.full.insert((other, away, class));
        }
    }
    cluster.start(away);
    cluster.seconds(5);
    assert_eq!(cluster.epochs("orders")[0].phase, Phase::Decided);
    // As long as copies can count for the recovery they are for its
    // coordinator to tell of.
    assert!(cluster.told_by(away).is_empty());
    cluster.core(slow).store_mut().hold = false;
    cluster.recovered_epoch();
    cluster.seconds(10);
    // The three others were enough. It was on record with the first record,
    // which is known to have been on all disks, and tells of the second.
    let told: Vec<_> = cluster.told_by(away).into_values().collect();
    assert_eq!(told, [[vec![just(2)]]]);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(listed(epoch, 2), BTreeSet::from([old, slow, spare, away]));
}

#[test]
fn a_copy_that_is_finished_after_the_recovery_is_listed() {
    // The sequencer is gone, so another node makes a third copy.
    let one_is_gone = |slow: Option<u64>| {
        let (mut cluster, members) = Cluster::with_records(2);
        cluster.crash(members[0]);
        if let Some(slow) = slow {
            cluster.core(slow).store_mut().hold = true;
        }
        cluster.seconds(10);
        (cluster, members)
    };
    let (cluster, members) = one_is_gone(None);
    let epoch = &cluster.epochs("orders")[0];
    assert_eq!(epoch.phase, Phase::Recovered);
    let made = listed(epoch, 2);
    let made: Vec<u64> = made.into_iter().filter(|n| !members.contains(n)).collect();
    let [spare] = made[..] else {
        panic!("one more copy, not {made:?}");
    };
    // The same again, but the disk of that node takes its time, and the
    // sequencer is back before the copy is made.
    let (mut cluster, [old, ..]) = one_is_gone(Some(spare));
    assert_eq!(cluster.epochs("orders")[0].phase, Phase::Decided);
    cluster.start(old);
    let epoch = cluster.recovered_epoch();
    assert_eq!(listed(&epoch, 2), BTreeSet::from(members));
    assert!(cluster.on_disk(spare, 2).is_none());
    cluster.core(spare).store_mut().hold = false;
    cluster.seconds(20);
    assert!(cluster.on_disk(spare, 2).is_some());
    let epoch = &cluster.epochs("orders")[0];
    assert!(listed(epoch, 2).contains(&spare));
}

#[test]
fn many_epochs_are_told_of_once_each_and_not_again_after_a_restart() {
    // Every epoch has three of the four nodes, so whenever one goes down
    // all shards go on without it, and take in the one that is back.
    let mut cluster = Cluster::strict(4);
    let mut queues: BTreeMap<u32, String> = BTreeMap::new();
    for n in 0..100 {
        let name = format!("queue-{n}");
        let shard = shard_of(&queue(&name), SHARDS);
        queues.entry(shard.0).or_insert(name);
    }
    assert_eq!(queues.len(), SHARDS as usize);
    for round in 0..24 {
        for name in queues.values() {
            let sequencer = cluster.sequencer(name).expect("an epoch");
            let acked = cluster.publish(sequencer, name, None);
            acked.expect("acknowledged");
        }
        cluster.seconds(2);
        let away = round % 4 + 1;
        cluster.crash(away);
        cluster.seconds(12);
        cluster.start(away);
        cluster.seconds(12);
    }
    let told: Vec<_> = cluster.nodes().map(|node| cluster.told_by(node)).collect();
    for (told, node) in told.iter().zip(1..) {
        // What it had when it went down was copied by another node, so it
        // has a copy that nobody knows of.
        let missed = cluster.recovered_without(node);
        assert!(missed.len() > 10, "{node} missed {} epochs", missed.len());
        assert!(missed.iter().all(|key| told.contains_key(key)), "{node}");
        let once = told.values().all(|commands| commands.len() == 1);
        assert!(once, "{node}: {told:?}");
    }
    // Everybody runs, and nobody has lost anything: each member of each
    // epoch is on record with all of it.
    for epoch in cluster.view().shards.iter().flat_map(|s| &s.epochs) {
        let Some(decision) = &epoch.decision else {
            continue;
        };
        assert_eq!(epoch.phase, Phase::Recovered);
        let members: BTreeSet<u64> = epoch.replicas.iter().map(|m| m.node.0).collect();
        for at in 1..=decision.end.get() {
            let listed = listed(epoch, at);
            assert!(listed.is_superset(&members), "{at} of {epoch:?}");
        }
    }

    // All of them start twice more. What is on record is not told again.
    for _ in 0..2 {
        for node in cluster.nodes() {
            cluster.crash(node);
            cluster.start(node);
            cluster.seconds(12);
        }
    }
    for (before, node) in told.iter().zip(1..) {
        let now = cluster.told_by(node);
        for (key, commands) in before {
            assert_eq!(now[key], *commands, "{node}: {key:?}");
        }
        let once = now.values().all(|commands| commands.len() == 1);
        assert!(once, "{node}: {now:?}");
    }
}

// Whose disk completes nothing any more, while the node runs and answers.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stuck {
    Sequencer,
    Member,
    // The node that makes a copy in place of a member that is down.
    StandIn,
}

// Publishes a message every five seconds for a quarter of an hour, with
// the disk of one node stuck from the start, and the first sequencer down
// if `one_down`. The shard has to take writes again, and to go on doing so,
// with the settings that a cluster has if nobody changes any: shards that
// move by themselves must not go back to that disk.
fn writes_go_on_with_a_stuck_disk(stuck: Stuck, one_down: bool) {
    let begin = || {
        let mut cluster = Cluster::with(6, Settings::default());
        cluster.strict = true;
        cluster.and_records(2)
    };
    for ids in [false, true] {
        let (mut cluster, [old, first, _]) = begin();
        let held = match stuck {
            Stuck::Sequencer => old,
            Stuck::Member => first,
            Stuck::StandIn => {
                // The same cluster without a stuck disk shows who it is.
                let (mut same, members) = begin();
                same.crash(members[0]);
                let made = listed(&same.recovered_epoch(), 2);
                let mut made = made.into_iter().filter(|node| !members.contains(node));
                made.next().expect("a stand-in")
            }
        };
        assert!(!one_down || held != old, "it is down or stuck");
        if one_down {
            cluster.crash(old);
        }
        cluster.core(held).store_mut().hold = true;
        let members = cluster.copies("orders");
        let ingress = cluster
            .nodes()
            .find(|node| *node != held && !members.contains(node))
            .expect("a node that is none of them");
        let waits = |cluster: &Cluster| {
            let epochs = cluster.epochs("orders");
            epochs.iter().any(|epoch| epoch.phase == Phase::Decided)
        };
        let mut refused = Vec::new();
        let (mut acked, mut waited) = (0, 0);
        for second in 0..900 {
            if second % 5 == 0 {
                let id = format!("stuck-{second}");
                cluster.submit(ingress, "orders", ids.then_some(id.as_str()));
                // It leaves the node before the time it may wait there is up.
                cluster.settle();
            }
            cluster.pass(1_000);
            waited += u32::from(waits(&cluster));
            for (_, outcome) in cluster.acks(ingress) {
                match outcome {
                    Ok(_) => acked += 1,
                    Err(error) => refused.push((second, error)),
                }
            }
        }
        // Without a stuck disk the copies are made within seconds.
        assert!(waited >= 30, "with IDs: {ids}, only {waited} s");
        assert!(!waits(&cluster), "with IDs: {ids}");
        // An ID waits for the copies to be made. If the next sequencer is
        // the one that is stuck, it cannot read the IDs of before either,
        // and waits out the window of two minutes on top.
        let late = refused.iter().find(|(second, _)| *second >= 300);
        assert_eq!(late, None, "with IDs: {ids}");
        assert!(acked >= 120, "with IDs: {ids}, {acked} acknowledged");
    }
}

#[test]
fn a_shard_takes_writes_though_the_disk_of_its_sequencer_is_stuck() {
    writes_go_on_with_a_stuck_disk(Stuck::Sequencer, false);
}

#[test]
fn a_shard_takes_writes_though_the_disk_of_a_member_is_stuck() {
    writes_go_on_with_a_stuck_disk(Stuck::Member, false);
}

#[test]
fn a_shard_takes_writes_with_one_member_down_and_the_disk_of_another_stuck() {
    writes_go_on_with_a_stuck_disk(Stuck::Member, true);
}

#[test]
fn a_shard_takes_writes_with_one_member_down_and_the_disk_of_its_stand_in_stuck() {
    writes_go_on_with_a_stuck_disk(Stuck::StandIn, true);
}

// What a message without an ID counts for against the limit on writes
// behind an epoch that is not recovered. From token 100 on, where these
// tests begin, all are of one size.
fn charged(token: u64) -> u64 {
    let record = Record::new(RecordFields {
        position: Position::new(GENERATION, Epoch::FIRST, just(1).first()).expect("the first"),
        queue: queue("orders"),
        timestamp_ms: 0,
        msg_id: None,
        headers: Bytes::new(),
        payload: Bytes::from(format!("payload-{token}")),
    });
    record.encoded_len() as u64
}

impl Cluster {
    // The first sequencer died. Its epoch has an end, and for now nobody
    // gets to make the copy that is missing. The epochs after it may take
    // five messages together, and lack one byte for a sixth.
    fn with_room_for_five() -> Self {
        let (mut cluster, [old, ..]) = Self::with_records(2);
        cluster.token = 99;
        let cap = 6 * charged(100) - 1;
        let low = |settings: &mut Settings| settings.unrecovered_write_cap_bytes = cap;
        let changed = cluster.log.borrow_mut().registry.change_settings(low);
        changed.expect("a valid limit");
        cluster.lost.extend(["Verify", "Repair"]);
        cluster.crash(old);
        cluster.seconds(10);
        assert_eq!(cluster.phases(), [Phase::Decided, Phase::Open]);
        cluster
    }

    fn phases(&self) -> Vec<Phase> {
        let epochs = self.epochs("orders");
        epochs.iter().map(|epoch| epoch.phase).collect()
    }

    // Publishes to whoever sequences, a message a second.
    fn one_by_one(&mut self, count: u64) -> Vec<Acked> {
        let publish = |_| {
            let sequencer = self.sequencer("orders").expect("an epoch");
            let outcome = self.publish(sequencer, "orders", None);
            self.pass(1_000);
            outcome
        };
        (0..count).map(publish).collect()
    }

    // The messages since token 100 that are on any disk, also on one of a
    // node that is down, with the nodes that have them.
    fn since_100(&self) -> BTreeMap<u64, Vec<u64>> {
        let with = |token: u64| {
            let on = |node: &u64| self.on_disk(*node, token).is_some();
            (token, self.nodes().filter(on).collect::<Vec<_>>())
        };
        let all = (100..=self.token).map(with);
        all.filter(|(_, nodes)| !nodes.is_empty()).collect()
    }
}

#[test]
fn a_reseat_behind_an_unrepaired_epoch_leaves_what_is_left_of_the_room() {
    let full = Err(PublishError::WriteCapReached);
    let mut cluster = Cluster::with_room_for_five();
    assert_eq!(
        cluster.one_by_one(2),
        [Ok((2, 1, false)), Ok((2, 2, false))]
    );
    // One member is out of reach of the sequencer. The third message is
    // stored by the two others, and the shard gets a new epoch. Nothing is
    // stored in that before the one between has an end as well.
    let [next, other, third] = cluster.copies("orders");
    cluster.cut(next, other);
    let members = cluster.reseated();
    assert!(!members.contains(&other));
    assert_eq!(
        cluster.phases(),
        [Phase::Decided, Phase::Closing, Phase::Open]
    );
    let too_early = Err(PublishError::RecoveryInProgress);
    assert_eq!(cluster.one_by_one(1), [too_early]);
    let between = cluster.epochs("orders").swap_remove(1);
    let end = between.decision.expect("an end").end;
    assert_eq!((between.phase, end.get()), (Phase::Decided, 3));
    // Three of the five are used, and two are left.
    let taken = cluster.one_by_one(5);
    let two = [Ok((3, 1, false)), Ok((3, 2, false))];
    assert_eq!(taken[..2], two);
    assert_eq!(taken[2..], [full; 3]);
    let stored = cluster.since_100();
    let tokens: Vec<u64> = stored.keys().copied().collect();
    assert_eq!(tokens, [100, 101, 102, 104, 105]);
    for token in [104, 105] {
        let mut members = members.to_vec();
        members.sort_unstable();
        assert_eq!(stored[&token], members);
    }
    // One more epoch leaves nothing, also where its sequencer died and
    // did not say what it had taken.
    cluster.crash(members[0]);
    cluster.seconds(20);
    assert_eq!(
        cluster.phases()[1..],
        [Phase::Decided, Phase::Decided, Phase::Open]
    );
    assert_eq!(cluster.one_by_one(3), [full; 3]);
    assert_eq!(cluster.since_100(), stored);
    // With the copies made there is no limit any more.
    cluster.lost.clear();
    cluster.seconds(60);
    assert_eq!(cluster.phases()[..3], [Phase::Recovered; 3]);
    let taken = cluster.one_by_one(8);
    let all = (1..=8).map(|offset| Ok((4, offset, false)));
    assert_eq!(taken, all.collect::<Vec<_>>());
    let read = cluster.read(third, "orders");
    let before = ["1:1", "1:2", "2:1", "2:2", "2:3", "3:1", "3:2"];
    assert_eq!(read[..7], before);
    assert_eq!(read.len(), 15);
}

#[test]
fn what_a_dead_sequencer_took_leaves_no_room_until_its_epoch_has_an_end() {
    let full = Err(PublishError::WriteCapReached);
    let mut cluster = Cluster::with_room_for_five();
    assert_eq!(
        cluster.one_by_one(2),
        [Ok((2, 1, false)), Ok((2, 2, false))]
    );
    // A third message gets to one member. Then the sequencer dies, and
    // nobody knows how much it took. For now its epoch gets no end.
    let [next, other, third] = cluster.copies("orders");
    cluster.log.borrow_mut().loses_seals = true;
    cluster.submit(next, "orders", None);
    let kept = cluster.hold_back(next, |sent| store_to(sent) == Some(third));
    assert_eq!(kept.len(), 1);
    cluster.crash(next);
    cluster.seconds(8);
    assert_eq!(
        cluster.phases(),
        [Phase::Decided, Phase::Closing, Phase::Open]
    );
    let too_early = Err(PublishError::RecoveryInProgress);
    assert_eq!(cluster.one_by_one(8), [too_early; 8]);
    let before = cluster.since_100();
    assert_eq!(before.keys().copied().collect::<Vec<_>>(), [100, 101, 102]);
    assert_eq!(before[&102], [other]);
    // It ends where both that are left are. The third message is not kept
    // and takes no room.
    cluster.log.borrow_mut().loses_seals = false;
    cluster.seconds(5);
    let between = cluster.epochs("orders").swap_remove(1);
    let end = between.decision.expect("an end").end;
    assert_eq!((between.phase, end.get()), (Phase::Decided, 2));
    let taken = cluster.one_by_one(6);
    let three = [1, 2, 3].map(|offset| Ok((3, offset, false)));
    assert_eq!(taken[..3], three);
    assert_eq!(taken[3..], [full; 3]);
    let since: Vec<u64> = cluster.since_100().into_keys().skip(3).collect();
    assert_eq!(since, [111, 112, 113]);
    cluster.lost.clear();
    cluster.seconds(60);
    let read = cluster.read(third, "orders");
    assert_eq!(read, ["1:1", "1:2", "2:1", "2:2", "3:1", "3:2", "3:3"]);
}

#[test]
fn what_a_clean_end_drops_takes_no_room() {
    let mut cluster = Cluster::with_room_for_five();
    let [next, others @ ..] = cluster.copies("orders");
    // Records do not get from the sequencer to the others, so all that it
    // takes is on its own disk alone.
    for other in others {
        cluster.full.insert((next, other, LinkClass::Data));
    }
    for _ in 0..7 {
        cluster.submit(next, "orders", None);
    }
    cluster.seconds(10);
    cluster.full.clear();
    cluster.seconds(5);
    let outcomes = cluster.acks(next).into_iter().map(|(_, outcome)| outcome);
    let (full, unknown) = (PublishError::WriteCapReached, PublishError::UnknownOutcome);
    let told: Vec<_> = outcomes
        .map(|outcome| outcome.expect_err("one copy"))
        .collect();
    assert_eq!(told, [[full; 2].as_slice(), &[unknown; 5]].concat());
    let end = cluster.epochs("orders").swap_remove(1).decision;
    assert_eq!(end.expect("an end").end, Offset::ZERO);
    // The others had nothing, and that is where the epoch ended. The next
    // one has the whole room, though the five are on that disk for now.
    let taken = cluster.one_by_one(6);
    let five = (1..=5).map(|offset| Ok((3, offset, false)));
    assert_eq!(taken[..5], five.collect::<Vec<_>>());
    assert_eq!(taken[5], Err(full));
    let stored = cluster.since_100();
    let dropped = stored.values().filter(|nodes| **nodes == [next]).count();
    assert_eq!((stored.len(), dropped), (10, 5));
}

// Three messages behind an epoch that is not repaired, and each of the
// three disks loses another one of them. All three can be put together,
// but nobody's own tail says how many bytes that is. Returns what the next
// sequencer then says to six more, before and after the copies are made.
fn behind_an_end_that_nobody_has_alone(reported: bool) -> [Vec<Acked>; 2] {
    let mut cluster = Cluster::with_room_for_five();
    let [next, other, third] = cluster.copies("orders");
    cluster.log.borrow_mut().loses_seals = true;
    if reported {
        cluster.one_by_one(2);
        cluster.cut(next, other);
        cluster.reseated();
        cluster.heal(next, other);
    } else {
        cluster.one_by_one(3);
    }
    for (node, token) in [(next, 100), (other, 101), (third, 102)] {
        cluster.crash(node);
        cluster.damage(node, token);
        cluster.start(node);
        cluster.seconds(1);
    }
    cluster.log.borrow_mut().loses_seals = false;
    cluster.seconds(20);
    let between = cluster.epochs("orders").swap_remove(1);
    let decision = between.decision.expect("an end");
    assert_eq!((between.phase, decision.end.get()), (Phase::Decided, 3));
    // Nobody can say that there was no fourth.
    let losses: Vec<_> = decision
        .losses
        .iter()
        .map(|lost| (lost.first().get(), lost.last()))
        .collect();
    assert_eq!(losses, [(4, None)]);
    let before = cluster.one_by_one(6);
    cluster.lost.clear();
    cluster.seconds(60);
    [before, cluster.one_by_one(6)]
}

#[test]
fn what_a_sequencer_said_it_took_counts_where_no_tail_says_it() {
    let full = Err(PublishError::WriteCapReached);
    let [before, after] = behind_an_end_that_nobody_has_alone(true);
    assert!(before[..2].iter().all(Result::is_ok), "{before:?}");
    assert_eq!(before[2..], [full; 4]);
    assert!(after.iter().all(Result::is_ok), "{after:?}");
}

#[test]
fn with_neither_a_word_nor_a_tail_there_is_no_room_before_the_repair() {
    let full = Err(PublishError::WriteCapReached);
    let [before, after] = behind_an_end_that_nobody_has_alone(false);
    assert_eq!(before, [full; 6]);
    assert!(after.iter().all(Result::is_ok), "{after:?}");
}
