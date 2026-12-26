//! A cluster that has lost the majority of its voters for good goes on in a
//! new generation, from what the nodes that are left know of the registry.
//! Everything that was acknowledged is served or told to be lost.

use autobus_core::registry::{
    EpochView, Rejected, ReviewedEnd, SettingsChange, ShardView, StopEvidence,
};
use autobus_registry::{Plan, rewrite};

use super::moves::one_queue_per_shard;
use super::*;

// The generations after the first. Their bytes order against that, which means
// nothing.
const NEXT: GenerationId = GenerationId([0x21; 16]);
const THIRD: GenerationId = GenerationId([0x20; 16]);

impl Cluster {
    // The same cluster, held to what a majority can do and with an account
    // of the run that can go back to any slot from here on.
    fn mortal(count: usize, settings: Settings) -> Self {
        let mut cluster = Self::with(count, settings);
        cluster.strict = true;
        cluster.observe();
        let mut log = cluster.log.borrow_mut();
        let oracle = std::mem::take(&mut log.oracle).keeping_states();
        log.oracle = oracle;
        let view = log.registry.view();
        hold(log.oracle.applied(&view, cluster.clock.0.0.get()));
        drop(log);
        cluster
    }

    // Nobody of `these` reaches anybody else any more.
    fn part(&mut self, these: &BTreeSet<u64>) {
        for a in these {
            for b in self.nodes().filter(|b| !these.contains(b)) {
                self.cut(*a, b);
            }
        }
    }

    // All of `destroyed` end at once and never come back. The others are
    // stopped, or lose their power in the same moment, and with it what they
    // had not synced. They go on from the latest state that one of them had,
    // with `voters`. Those in `late` are only started later.
    fn strike(
        &mut self,
        destroyed: &BTreeSet<u64>,
        voters: &[u64],
        late: &BTreeSet<u64>,
        power: bool,
        seen: &mut BTreeMap<u64, Seen>,
    ) -> Aftermath {
        for node in self.running_nodes() {
            if power || destroyed.contains(&node) {
                self.drop_node(node, true, seen);
            }
        }
        for node in self.running_nodes() {
            self.leave(node, seen);
        }
        self.observe();
        for (a, b) in std::mem::take(&mut self.cut) {
            self.heal(a, b);
        }
        self.on_their_way.clear();
        self.silent.clear();
        let left = left_by(self, destroyed);
        let now = self.clock.0.0.get();
        let mut log = self.log.borrow_mut();
        log.served = None;
        log.stuck.clear();
        let reached = left.iter().map(|node| log.registry.position(NodeId(*node)));
        let through = reached.max().expect("somebody is left");
        let before = Arc::clone(&log.registry.steps()[through.0 as usize].view);
        let next = match before.cluster.generations.len() {
            1 => NEXT,
            _ => THIRD,
        };
        let plan = Plan {
            generation: next,
            voters: voters.iter().copied().map(NodeId).collect(),
            destroyed: destroyed.iter().copied().map(NodeId).collect(),
        };
        let (snapshot, genesis, _) = log.registry.snapshot(through);
        let made = rewrite(&snapshot, &genesis, &plan).expect("a state that can go on");
        log.registry.begin(&made);
        let view = made.view;
        check_anew(&before, &view, &plan);
        hold(log.oracle.begun_anew(through, &view, now));
        drop(log);
        let aftermath = self.aftermath(through, &view, &left);
        for node in left.iter().filter(|node| !late.contains(node)) {
            self.start(*node);
        }
        aftermath
    }

    // What has to be so when the epochs that `view` begins with are recovered.
    fn aftermath(&self, through: Slot, view: &RegistryView, left: &[u64]) -> Aftermath {
        let log = self.log.borrow();
        let mut made = Aftermath {
            through,
            kept: Vec::new(),
            unresolved: BTreeSet::new(),
        };
        for epoch in view.shards.iter().flat_map(|shard| &shard.epochs) {
            if epoch.phase != Phase::Recovered {
                made.unresolved.insert(epoch.key);
            }
            let decision = epoch.decision.as_ref();
            let losses = decision.map_or(&[][..], |decision| &decision.losses);
            let proved = decision.map_or(epoch.committed_prefix, |decision| decision.end);
            let offsets = epoch.floor.get() + 1..=proved.get();
            for at in offsets.filter_map(Offset::new) {
                let record = log.oracle.record(epoch.key, at);
                let disks = self.on_disks(record.expect("it was committed"));
                let is_lost = losses.iter().any(|loss| loss.contains(at));
                if !is_lost && disks.iter().any(|node| left.contains(node)) {
                    made.kept.push((epoch.key, at));
                }
            }
        }
        made
    }

    // What the registry makes of a command that an administrator gives `node`.
    // While voters are missing it can take until another one leads.
    fn order(&mut self, node: u64, command: Command) -> Outcome {
        self.core(node).admin(77, ADMIN, command.clone());
        self.settle();
        for _ in 0..60 {
            match self.core(node).take_answers().pop() {
                Some((77, Answer::Outcome(Ok(outcome)))) => return outcome,
                None => self.pass(500),
                other => panic!("node {node} answers {other:?}"),
            }
        }
        panic!("node {node} has no answer to {command:?}");
    }

    // What of the old generation has an end but no copy on a disk that is
    // left.
    fn without_a_copy(&self, epoch: &EpochView, left: &[u64]) -> Option<OffsetRange> {
        let decision = epoch.decision.as_ref()?;
        let log = self.log.borrow();
        let is_gone = |at: &Offset| {
            let is_lost = decision.losses.iter().any(|loss| loss.contains(*at));
            let record = log.oracle.record(epoch.key, *at);
            let disks = record.map_or(Vec::new(), |record| self.on_disks(record));
            !is_lost && !disks.iter().any(|node| left.contains(node))
        };
        let offsets = (epoch.floor.get() + 1..=decision.end.get()).filter_map(Offset::new);
        let mut offsets = offsets.skip_while(|at| !is_gone(at));
        let first = offsets.next()?;
        let last = offsets.take_while(is_gone).last().unwrap_or(first);
        OffsetRange::new(first, last)
    }

    // One thing that an operator has to do before the old generation is
    // whole, if there is any. Every command has an ID of its own.
    fn operator_owes(&self, left: &[u64], id: [u8; 16]) -> Option<Command> {
        let view = self.view();
        let active = view.cluster.generations.last().copied();
        let of_old = |epoch: &&Arc<EpochView>| Some(epoch.key.generation) != active;
        let epochs = view.shards.iter().flat_map(|shard| &shard.epochs);
        for epoch in epochs.filter(of_old) {
            let is_gone = |member: &Incarnation| !left.contains(&member.node.0);
            let members: Vec<_> = epoch.replicas.iter().copied().filter(is_gone).collect();
            // Whoever says that a node is gone names the last boot that it had.
            let last_boots = |nodes: BTreeSet<NodeId>| {
                let gone = nodes.into_iter().filter(|node| !left.contains(&node.0));
                gone.filter_map(|node| view.incarnation(node)).collect()
            };
            let reason = || "destroyed with the voters".to_owned();
            let expect = ExpectedState {
                phase: epoch.phase,
                version: epoch.decision.as_ref().map(|decision| decision.version),
            };
            let end = |range, reviewed, gone| Command::ForceEnd {
                request_id: id,
                by: ADMIN,
                key: epoch.key,
                expect,
                range,
                reviewed,
                gone,
                answers: Vec::new(),
                accept_loss: true,
                reason: reason(),
            };
            match epoch.phase {
                Phase::Open => {}
                Phase::Closing if members.len() < epoch.replicas.len() => {}
                Phase::Closing => {
                    return Some(Command::AbandonEpoch {
                        request_id: id,
                        by: ADMIN,
                        key: epoch.key,
                        sequencer: epoch.sequencer,
                        members,
                        waive_order: true,
                        accept_loss: true,
                        reason: reason(),
                    });
                }
                Phase::Fenced if members.is_empty() => {}
                Phase::Fenced => {
                    let nothing = ReviewedEnd {
                        end: Offset::ZERO,
                        losses: Vec::new(),
                    };
                    let gone = members.iter().map(|member| member.node).collect();
                    return Some(end(None, Some(nothing), last_boots(gone)));
                }
                Phase::Decided | Phase::Recovered => {
                    if let Some(range) = self.without_a_copy(epoch, left) {
                        // Others than the members can have had a copy, too.
                        let gone = last_boots(epoch.may_hold(range));
                        return Some(end(Some(range), None, gone));
                    }
                }
            }
        }
        None
    }

    // An operator does what is owed until every shard is open in the new
    // generation and its past is whole. Returns how much that was.
    fn mend(&mut self, left: &[u64], seen: &mut BTreeMap<u64, Seen>) -> u64 {
        match self.mend_for(200, left, seen) {
            (done, None) => done,
            (_, Some(refused)) => {
                let view = self.view();
                let owed: Vec<_> = view.shards.iter().flat_map(|s| s.unresolved()).collect();
                panic!("the old generation is never whole, {refused}: {owed:?}");
            }
        }
    }

    // The same for `looks` seconds at most. If that is too short, the second
    // value says what was refused last.
    fn mend_for(
        &mut self,
        looks: u8,
        left: &[u64],
        seen: &mut BTreeMap<u64, Seen>,
    ) -> (u64, Option<String>) {
        let mut done = 0;
        let mut refused = "nothing was refused".to_owned();
        for _ in 0..looks {
            self.pass(1_000);
            self.collect(seen);
            // No two commands of a run have the same ID.
            self.token += 1;
            let mut id = [0; 16];
            id[..8].copy_from_slice(&self.token.to_be_bytes());
            let Some(mut command) = self.operator_owes(left, id) else {
                let view = self.view();
                let active = view.cluster.generations.last().copied();
                let is_open = |shard: &Arc<ShardView>| {
                    let current = shard.current.map(|key| key.generation) == active;
                    current && shard.unresolved().next().is_none()
                };
                if view.shards.iter().all(is_open) {
                    return (done, None);
                }
                continue;
            };
            let node = self.running_nodes()[0];
            let mut outcome = self.order(node, command.clone());
            if let (
                Err(Rejected::ReviewChanged { now }),
                Command::ForceEnd {
                    reviewed,
                    request_id,
                    ..
                },
            ) = (outcome.clone(), &mut command)
            {
                *reviewed = Some(now);
                request_id[15] = 1;
                outcome = self.order(node, command.clone());
            }
            done += u64::from(outcome.is_ok());
            if let Err(error) = outcome {
                refused = format!("the last refusal is {error:?} of {command:?}");
            }
        }
        (done, Some(refused))
    }
}

// What a disaster left behind.
struct Aftermath {
    // The slot of the latest state that was left.
    through: Slot,
    // What was committed by that state and is on a disk that is left. It is
    // never to be given up.
    kept: Vec<(EpochKey, Offset)>,
    // The epochs that had yet to be recovered.
    unresolved: BTreeSet<EpochKey>,
}

// The state `after` a disaster has all of the one `before` that says what was,
// and nothing of what was going on.
fn check_anew(before: &RegistryView, after: &RegistryView, plan: &Plan) {
    let (was, is) = (&before.cluster, &after.cluster);
    let slot = before.applied;
    assert_eq!(
        (was.cluster_id, was.shard_count),
        (is.cluster_id, is.shard_count)
    );
    assert_eq!(was.settings, is.settings);
    assert_eq!(was.max_dedup_window_ms, is.max_dedup_window_ms);
    assert_eq!(is.generations[..was.generations.len()], was.generations);
    assert_eq!(is.begins[..was.begins.len()], was.begins);
    assert_eq!(is.begins[was.begins.len()..], [Slot(slot.0 + 1)]);
    assert_eq!(is.change, None);
    let left = is.rebalance.as_ref().and_then(|moves| moves.next);
    assert_eq!(
        (is.rebalance.is_some(), left),
        (was.rebalance.is_some(), None)
    );
    let replica = |node: &NodeId| after.nodes[node].replica;
    let voters: BTreeSet<_> = plan.voters.iter().map(replica).collect();
    assert!(is.voters.iter().eq(&voters));
    assert!(before.nodes.keys().eq(after.nodes.keys()));
    for (id, node) in after.nodes.iter() {
        let was = &before.nodes[id];
        assert_eq!((was.key, was.replica), (node.key, node.replica));
        assert_eq!((was.boot, node.up), (node.boot, false));
        match plan.destroyed.contains(id) && was.state != NodeState::Removed {
            true => {
                assert_eq!(node.state, NodeState::Blocked, "{id:?}");
                let last = before.incarnation(*id);
                assert!(last.is_none_or(|last| node.banned.contains(&last)));
            }
            false => assert_eq!(node.state, was.state, "{id:?}"),
        }
    }
    for (was, is) in before.shards.iter().zip(&after.shards) {
        assert_eq!((is.current, is.high_water), (None, None));
        assert_eq!((was.trim, was.trim_ms), (is.trim, is.trim_ms));
        assert_eq!(was.earlier_trims, is.earlier_trims);
        assert_eq!(was.epochs.len(), is.epochs.len());
        for (was, is) in was.epochs.iter().zip(&is.epochs) {
            let mut then = (**was).clone();
            if then.phase == Phase::Open {
                then.phase = Phase::Closing;
                then.superseded = is.superseded;
                then.last_transition_ms = is.last_transition_ms;
                assert_eq!(is.superseded, Some(slot));
            }
            if then.evidence.stop.is_none() {
                let generation = plan.generation;
                let evidence = Arc::make_mut(&mut then.evidence);
                evidence.stop = Some(StopEvidence::Recovery { generation });
                then.stopped = true;
            }
            // A mark can prove more than the epoch says itself. The account
            // of the run knows whether it is too much.
            if then.decision.is_none() {
                then.committed_prefix = is.committed_prefix.max(then.committed_prefix);
            }
            assert_eq!(format!("{then:?}"), format!("{is:?}"));
        }
    }
}

fn set(nodes: &[u64]) -> BTreeSet<u64> {
    nodes.iter().copied().collect()
}

impl Cluster {
    // Publishes `count` records through `node`, all of them acknowledged.
    fn fill(&mut self, node: u64, count: u64) {
        for _ in 0..count {
            let acked = self.publish(node, "orders", None);
            assert!(matches!(acked, Ok((_, _, false))), "{acked:?}");
        }
    }
}

#[test]
fn a_cluster_goes_on_after_two_of_three_voters_are_gone() {
    let mut cluster = Cluster::mortal(5, Settings::default());
    let mut seen = BTreeMap::new();
    cluster.fill(5, 4);
    cluster.strike(&set(&[1, 2]), &[3, 4, 5], &set(&[]), false, &mut seen);
    let left = [3, 4, 5];
    cluster.mend(&left, &mut seen);
    let view = cluster.view();
    assert_eq!(view.cluster.generations, [GENERATION, NEXT]);
    assert_eq!(cluster.publish(3, "orders", None), Ok((1, 1, false)));
    cluster.pass(100);
    let served: Vec<_> = left.map(|node| cluster.read_whole(node, "orders")).into();
    let records = |batch: &ReadBatch| {
        let items = batch.items.iter();
        items
            .filter(|item| matches!(item, ReadItem::Record(_)))
            .count()
    };
    // Those that are left have all of the four. But a member hears with the
    // next record that one is committed, so of the last one nobody knows, and
    // the voters that are gone may have ended the epoch before it.
    let told = delivered(&served[0]);
    let first = ["1:1", "1:2", "1:3", "gap>1:end"];
    assert_eq!(told[..4], first, "{told:?}");
    assert_eq!(told[told.len() - 2..], ["gap>0:0", "1:1"], "{told:?}");
    assert_eq!(records(&served[0]), 4, "{told:?}");
    assert!(served.iter().all(|batch| *batch == served[0]));
}

#[test]
fn what_was_acknowledged_after_the_latest_state_that_is_left_is_told_to_be_lost() {
    let mut cluster = Cluster::mortal(6, Settings::default());
    let mut seen = BTreeMap::new();
    cluster.fill(5, 3);
    // Those that are left hear nothing any more of what the others decide.
    let doomed = set(&[1, 2, 4]);
    cluster.part(&doomed);
    for _ in 0..60 {
        cluster.pass(1_000);
    }
    cluster.fill(1, 3);
    let last = cluster.view().applied;
    let struck = cluster.strike(&doomed, &[3, 5, 6], &set(&[]), false, &mut seen);
    assert!(struck.through < last);
    let left = [3, 5, 6];
    cluster.mend(&left, &mut seen);
    assert_eq!(cluster.publish(3, "orders", None), Ok((1, 1, false)));
    cluster.pass(100);
    for node in left {
        let batch = cluster.read_whole(node, "orders");
        let border = batch.items.iter().filter(|item| {
            matches!(item, ReadItem::Gap(gap) if gap.next_after == Cursor::GenerationStart(NEXT))
        });
        assert_eq!(border.count(), 1, "{:?}", delivered(&batch));
    }
}

// What the schedules through a disaster went through, all together.
#[derive(Debug, Default)]
struct Struck {
    acked: u64,
    // Acknowledged records that are lost, each told to every reader.
    lost: u64,
    // How often the latest state that was left was not the last one, and how
    // often an epoch had been acknowledged in that it knew nothing of.
    behind: u64,
    forgotten: u64,
    // Epochs that had an end which nobody knew any more.
    ends: u64,
    // How often a node that was left came back only later, how often there
    // was a second disaster, and how often that came before the operator was
    // done with the first.
    late: u64,
    again: u64,
    unmended: u64,
    // What an operator had to do before the old generation was whole.
    owed: u64,
    reads: u64,
}

// Publishes, pauses, crashes and cuts; then the majority of the voters is
// gone for good, maybe after those that are left heard nothing for a while.
// The others go on in a new generation, and everything goes on as before,
// maybe through a second disaster.
fn run_disaster(seed: u64, total: &mut Struck) {
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let count = 5 + dice.roll(3);
    let mut settings = Settings {
        dedup_window_ms: 30_000,
        ..Settings::default()
    };
    if dice.roll(2) == 0 {
        settings.replication = 1;
    }
    let needed = usize::from(settings.replication);
    let mut cluster = Cluster::mortal(count as usize, settings);
    // The window of new epochs is not the longest that there can be.
    if dice.roll(2) == 0 {
        cluster.configure(SettingsChange {
            dedup_window_ms: Some(10_000),
            ..SettingsChange::default()
        });
    }
    // Two of the voters or all three, with others as long as enough are left.
    let mut doomed = set(&[1, 2, 3]);
    if dice.roll(4) > 0 || count == 5 {
        doomed.remove(&(1 + dice.roll(3)));
    }
    if count == 6 && doomed.len() == 2 && dice.roll(2) == 0 {
        doomed.insert(4 + dice.roll(3));
    }
    let mut story = Story {
        sent: BTreeMap::new(),
        seen: BTreeMap::new(),
        ids: 0,
        gone: BTreeSet::new(),
        last: None,
    };
    let parts = [None, Some(12), Some(20)][dice.roll(3) as usize];
    for step in 0..30 {
        if parts == Some(step) {
            cluster.part(&doomed);
        }
        story.step(
            &mut cluster,
            &mut dice,
            step,
            parts.is_none_or(|at| step < at),
        );
    }
    let mut late = story.strike(&mut cluster, &mut dice, &doomed, total);
    // The clients are back at once, and wait until a shard takes something.
    for step in 30..36 {
        story.step(&mut cluster, &mut dice, step, false);
    }
    // Then the majority of the voters that are left, if enough others are.
    let voters = voters_of(&cluster.view());
    let more = set(&voters[..voters.len().div_ceil(2)]);
    let left = left_by(&cluster, &doomed);
    if left.len() >= needed + more.len() && dice.roll(4) > 0 {
        total.again += 1;
        let looks = 1 + dice.roll(12) as u8;
        let is_mended = match dice.roll(2) {
            0 => cluster.mend_for(looks, &left, &mut story.seen).1.is_none(),
            _ => {
                story.arrive(&mut cluster, &mut dice, &mut late, &left);
                total.owed += cluster.mend(&left, &mut story.seen);
                true
            }
        };
        total.unmended += u64::from(!is_mended);
        let parts = 36 + dice.roll(12);
        for step in 36..42 {
            if parts == step {
                cluster.part(&more);
            }
            story.step(&mut cluster, &mut dice, step, false);
        }
        doomed.extend(more);
        late = story.strike(&mut cluster, &mut dice, &doomed, total);
        for step in 42..48 {
            story.step(&mut cluster, &mut dice, step, false);
        }
    }
    let left = left_by(&cluster, &doomed);
    story.arrive(&mut cluster, &mut dice, &mut late, &left);
    total.owed += cluster.mend(&left, &mut story.seen);
    // Nothing waits for them any more, so they can be removed.
    let first = cluster.running_nodes()[0];
    let log = Rc::clone(&cluster.log);
    log.borrow_mut()
        .registry
        .set_voters_hold_all(NodeId(first), true);
    for node in &doomed {
        // What they had copies of is not whole any more, and nobody can help
        // that.
        cluster.insist(|cluster| Command::Remove {
            by: ADMIN,
            node: NodeId(*node),
            expect: cluster.view().nodes[&NodeId(*node)].changed,
            force: true,
        });
    }
    for step in 48..72 {
        story.step(&mut cluster, &mut dice, step, true);
    }
    story.rest(seed, &mut cluster, &left, total);
}

fn left_by(cluster: &Cluster, doomed: &BTreeSet<u64>) -> Vec<u64> {
    let nodes = cluster.nodes();
    nodes.filter(|node| !doomed.contains(node)).collect()
}

// What clients did so far in one run.
struct Story {
    sent: BTreeMap<u64, Sent>,
    seen: BTreeMap<u64, Seen>,
    ids: u64,
    gone: BTreeSet<u64>,
    // The last disaster.
    last: Option<Aftermath>,
}

impl Story {
    // All of `doomed` are gone, and the others go on as a new generation. One
    // of them may be off until later: that one is returned.
    fn strike(
        &mut self,
        cluster: &mut Cluster,
        dice: &mut Dice,
        doomed: &BTreeSet<u64>,
        total: &mut Struck,
    ) -> Option<u64> {
        self.gone.clone_from(doomed);
        let mut voters = left_by(cluster, doomed);
        let late = (voters.len() >= 3 && dice.roll(3) == 0)
            .then(|| voters[dice.roll(voters.len() as u64) as usize]);
        total.late += u64::from(late.is_some());
        if voters.len() > 3 && dice.roll(2) == 0 {
            voters.truncate(3);
        }
        let before = cluster.view();
        let power = dice.roll(4) == 0;
        let off = late.into_iter().collect();
        let struck = cluster.strike(doomed, &voters, &off, power, &mut self.seen);
        total.behind += u64::from(struck.through < before.applied);
        self.last = Some(struck);
        let after = cluster.view();
        let acked = self.seen.values().filter_map(|outcome| match outcome {
            Seen::Acked(ack, _) => Some(ack.position.epoch_key(ack.shard)),
            _ => None,
        });
        let known: BTreeSet<EpochKey> = acked.collect();
        let known = known.iter().filter(|key| before.epoch(**key).is_some());
        let forgotten = known.clone().filter(|key| after.epoch(**key).is_none());
        total.forgotten += u64::from(forgotten.count() > 0);
        let had_an_end = |key: &&EpochKey| {
            let end = |view: &RegistryView| view.epoch(**key)?.decision.as_ref().map(|d| d.end);
            end(&before).is_some() && end(&after).is_none()
        };
        total.ends += known.filter(had_an_end).count() as u64;
        late
    }

    // The one that was off is back, after the operator tried without it.
    fn arrive(
        &mut self,
        cluster: &mut Cluster,
        dice: &mut Dice,
        late: &mut Option<u64>,
        left: &[u64],
    ) {
        if let Some(node) = late.take() {
            let looks = dice.roll(20) as u8;
            cluster.mend_for(looks, left, &mut self.seen);
            cluster.start(node);
        }
    }

    fn step(&mut self, cluster: &mut Cluster, dice: &mut Dice, step: u64, troubled: bool) {
        // The last one that was left can have crashed.
        let left = left_by(cluster, &self.gone);
        if cluster.running_nodes().is_empty() {
            for node in &left {
                cluster.start(*node);
            }
        }
        let running = cluster.running_nodes();
        let node = running[dice.roll(running.len() as u64) as usize];
        // Somebody reads from the start, and somebody goes on from a place
        // that was given to anybody before.
        let handed = cluster.handed.len() as u64;
        let from = match handed {
            0 => ReadStart::Oldest,
            _ => ReadStart::After(cluster.handed[dice.roll(handed) as usize]),
        };
        let since = cluster.clock.wall_ms().saturating_sub(dice.roll(60_000));
        for (id, start) in [
            (100 + step, ReadStart::Oldest),
            (200 + step, from),
            (300 + step, ReadStart::Time(since)),
            (400 + step, ReadStart::Tail),
        ] {
            let request = ReadRequest {
                queue: queue("orders"),
                start,
                max_items: 1_000,
                max_bytes: 1 << 20,
                wait_ms: (step % 2) * 2_000,
            };
            cluster.core(node).read(id, request);
        }
        match dice.roll(100) {
            0..=59 => {
                let id = (dice.roll(10) < 3).then(|| {
                    self.ids += 1;
                    format!("id-{}", self.ids - dice.roll(3).min(self.ids - 1))
                });
                self.publish(cluster, node, id);
            }
            60..=79 => cluster.pass([25, 600, 3_100, 9_000][dice.roll(4) as usize]),
            80..=87 if troubled && running.len() == left.len() => {
                cluster.drop_node(node, true, &mut self.seen);
            }
            88..=91 if troubled => {
                for other in cluster.nodes().filter(|other| *other != node) {
                    cluster.cut(node, other);
                }
            }
            _ if troubled => {
                for (a, b) in cluster.cut.clone() {
                    cluster.heal(a, b);
                }
                for node in left {
                    if !cluster.running(node) {
                        cluster.start(node);
                    }
                }
            }
            _ => cluster.pass(1_000),
        }
        cluster.collect(&mut self.seen);
    }

    fn publish(&mut self, cluster: &mut Cluster, node: u64, id: Option<String>) -> u64 {
        let token = cluster.submit(node, "orders", id.as_deref());
        let at = cluster.clock.0.0.get();
        self.sent.insert(token, Sent { id, at });
        self.seen.insert(token, Seen::Waiting(node));
        cluster.settle();
        token
    }

    // Everything is healed. Then all that is left serves the same, and it is
    // what was acknowledged or says where that would have been.
    fn rest(mut self, seed: u64, cluster: &mut Cluster, left: &[u64], total: &mut Struck) {
        for (a, b) in cluster.cut.clone() {
            cluster.heal(a, b);
        }
        for node in left {
            if !cluster.running(*node) {
                cluster.start(*node);
            }
        }
        for _ in 0..60 {
            cluster.pass(1_000);
            cluster.collect(&mut self.seen);
        }
        // By now the hold on message IDs is over.
        for expected in [false, true] {
            let token = self.publish(cluster, left[0], Some("at-rest".to_owned()));
            cluster.pass(100);
            cluster.collect(&mut self.seen);
            assert!(
                matches!(self.seen.get(&token), Some(Seen::Acked(ack, _)) if ack.duplicate == expected),
                "seed {seed}: at rest a message ID ends as {:?}",
                self.seen.get(&token)
            );
        }
        let last = self.publish(cluster, left[0], None);
        cluster.pass(100);
        cluster.collect(&mut self.seen);
        assert!(
            matches!(self.seen.get(&last), Some(Seen::Acked(ack, _)) if !ack.duplicate),
            "seed {seed}: at rest a publish ends as {:?}",
            self.seen.get(&last)
        );
        let served = left.iter().map(|node| cluster.read_whole(*node, "orders"));
        let mut served: Vec<ReadBatch> = served.collect();
        for other in &served[1..] {
            assert_eq!(served[0], *other, "seed {seed}");
        }
        let struck = self.last.take().expect("a disaster");
        let history = History {
            view: cluster.view(),
            sent: self.sent,
            seen: self.seen,
            last,
            batch: served.swap_remove(0),
        };
        check_served(seed, &history);
        check_kept(seed, cluster, left, &struck);
        let items = history.batch.items.iter();
        let kept = items.filter_map(|item| match item {
            ReadItem::Record(record) => Some(record.position()),
            ReadItem::Gap(_) => None,
        });
        let kept: Vec<Position> = kept.collect();
        for outcome in history.seen.values() {
            if let Seen::Acked(ack, _) = outcome {
                total.acked += u64::from(!ack.duplicate);
                total.lost += u64::from(!ack.duplicate && !kept.contains(&ack.position));
            }
        }
        total.reads += cluster.reads;
    }
}

// Nothing was given up that is there, what was recovered since has the
// copies it needs, and every queue has its borders, also one without a record.
fn check_kept(seed: u64, cluster: &mut Cluster, left: &[u64], last: &Aftermath) {
    let view = cluster.view();
    for (key, at) in &last.kept {
        let epoch = view.epoch(*key).expect("nothing is trimmed here");
        let decision = epoch.decision.as_ref().expect("it is recovered");
        let is_lost = decision.losses.iter().any(|loss| loss.contains(*at));
        assert!(
            *at <= decision.end && !is_lost,
            "seed {seed}: {at:?} of {key:?} was committed and is on a disk, and given up: \
             {decision:?}"
        );
    }
    for key in &last.unresolved {
        let epoch = view.epoch(*key).expect("nothing is trimmed here");
        let decision = epoch.decision.as_ref().expect("it is recovered");
        let offsets = (1..=decision.end.get()).filter_map(Offset::new);
        let synced = epoch.durable.iter().copied().min();
        let synced = synced.map_or(Offset::ZERO, |all| all.min(epoch.committed_prefix));
        let is_lost = |at: &Offset| decision.losses.iter().any(|loss| loss.contains(*at));
        for at in offsets.filter(|at| !is_lost(at)) {
            let log = cluster.log.borrow();
            let record = log.oracle.record(*key, at).expect("it was sent");
            let mut disks = cluster.on_disks(record);
            disks.retain(|node| left.contains(node));
            // What every member has synced is not copied again when one of
            // them is gone, and the others have it still.
            let members = epoch.replicas.iter().map(|member| member.node.0);
            let mut left = members.filter(|node| left.contains(node));
            let is_there = if at <= synced {
                left.all(|node| disks.contains(&node))
            } else {
                disks.len() >= epoch.replicas.len()
            };
            assert!(
                is_there,
                "seed {seed}: {at:?} of {key:?} is on the disks of {disks:?} only, \
                 and all had it through {synced:?}"
            );
        }
    }
    let borders = view.cluster.generations.len() - 1;
    let is_border = |item: &&ReadItem| {
        matches!(item, ReadItem::Gap(gap)
            if matches!(gap.next_after, Cursor::GenerationStart(_)))
    };
    for name in one_queue_per_shard() {
        for node in left {
            let batch = cluster.read_whole(*node, &name);
            let found = batch.items.iter().filter(is_border).count();
            assert_eq!(found, borders, "seed {seed}: {name} at node {node}");
        }
        let acked = cluster.publish(left[0], &name, None);
        assert!(matches!(acked, Ok((_, _, false))), "seed {seed}: {acked:?}");
    }
}

#[test]
fn random_schedules_through_a_disaster_lose_nothing_in_silence() {
    let number = |name: &str, otherwise| {
        let given = std::env::var(name).ok();
        given.map_or(otherwise, |given| given.parse().expect("a number"))
    };
    let only = number("AUTOBUS_RANDOM_SEED", 0);
    if only > 0 {
        return run_disaster(only, &mut Struck::default());
    }
    let runs = number("AUTOBUS_RANDOM_RUNS", 20);
    let from = number("AUTOBUS_RANDOM_FROM", 1);
    let mut total = Struck::default();
    for seed in from..from + runs {
        let _named = Named(seed);
        run_disaster(seed, &mut total);
    }
    println!("{total:?}");
    assert!(total.acked >= 5 * runs, "{total:?}");
    assert!(total.behind >= runs / 4, "{total:?}");
    assert!(total.forgotten >= runs / 150, "{total:?}");
    assert!(total.lost >= runs / 10, "{total:?}");
    assert!(total.late >= runs / 5, "{total:?}");
    assert!(total.again >= runs / 10, "{total:?}");
    assert!(total.unmended >= runs / 100, "{total:?}");
    assert!(total.owed >= runs / 4, "{total:?}");
    assert!(total.reads >= 10 * runs, "{total:?}");
}
