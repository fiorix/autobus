//! Epochs that end in every way one can: what is kept, what is given up,
//! and who is told.

use autobus_core::registry::{EpochView, ExpectedState, Rejected};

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
    fn epochs(&self, name: &str) -> Vec<EpochView> {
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

    // Time passes, and the registry is quicker than the links: what the
    // nodes then propose is known to all before anybody is sent anything.
    fn pass_with_news_first(&mut self, ms: u64) {
        self.watch();
        self.clock.0.0.set(self.clock.0.0.get() + ms);
        for _ in 0..3 {
            for node in self.running_nodes() {
                self.core(node).poll();
            }
        }
        self.settle();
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
    fn isolate(&mut self, node: u64) {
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

    fn reconnect(&mut self, node: u64) {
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
    cluster.pass_with_news_first(3_001);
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
    // has not stored anything when one of its own members crashes, and
    // another follows it.
    for node in (1..=6).filter(|node| ![old, first, second].contains(node)) {
        cluster.cut(old, node);
    }
    cluster.seconds(7);
    let crashed = cluster
        .copies("orders")
        .into_iter()
        .find(|node| ![first, second].contains(node));
    let crashed = crashed.expect("a member that is new");
    cluster.crash(crashed);
    cluster.start(crashed);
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
        reviewed: epoch.review(&gone).ok(),
        gone: owners.copied().collect(),
        answers: Vec::new(),
        accept_loss: true,
        reason: "both disks are gone".to_owned(),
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
    // other. Then their requests get through, and both have an answer.
    let mut stepped_in = followed.replicas.iter().map(|member| member.node.0);
    let away = stepped_in.find(|node| ![old, unheard].contains(node));
    let away = away.expect("a member that is neither");
    cluster.seconds(46);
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
