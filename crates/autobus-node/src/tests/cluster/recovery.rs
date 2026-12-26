//! A cluster that has lost the majority of its voters for good goes on in a
//! new generation, from what the nodes that are left know of the registry.
//! Everything that was acknowledged is served or told to be lost.

use autobus_core::registry::{EpochView, Rejected, ReviewedEnd, ShardView, StopEvidence};

use super::*;

// Its bytes order before those of the first generation, which means nothing.
const NEXT: GenerationId = GenerationId([0x21; 16]);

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
    // with `voters`.
    fn strike(
        &mut self,
        destroyed: &BTreeSet<u64>,
        voters: &[u64],
        power: bool,
        seen: &mut BTreeMap<u64, Seen>,
    ) -> Slot {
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
        let left: Vec<u64> = self.nodes().filter(|n| !destroyed.contains(n)).collect();
        let now = self.clock.0.0.get();
        let mut log = self.log.borrow_mut();
        log.served = None;
        log.stuck.clear();
        let reached = left.iter().map(|node| log.registry.position(NodeId(*node)));
        let through = reached.max().expect("somebody is left");
        let voters: Vec<NodeId> = voters.iter().copied().map(NodeId).collect();
        let gone = destroyed.iter().copied().map(NodeId).collect();
        let view = log.registry.go_on_from(through, NEXT, &voters, &gone);
        hold(log.oracle.begun_anew(through, &view, now));
        drop(log);
        for node in left {
            self.start(node);
        }
        through
    }

    // What the registry makes of a command that an administrator gives `node`.
    fn order(&mut self, node: u64, command: Command) -> Outcome {
        self.core(node).admin(77, ADMIN, command);
        self.settle();
        match self.core(node).take_answers().pop() {
            Some((77, Answer::Outcome(Ok(outcome)))) => outcome,
            other => panic!("node {node} answers {other:?}"),
        }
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
        let of_old = |epoch: &&Arc<EpochView>| epoch.key.generation != NEXT;
        let epochs = view.shards.iter().flat_map(|shard| &shard.epochs);
        for epoch in epochs.filter(of_old) {
            let is_gone = |member: &Incarnation| !left.contains(&member.node.0);
            let members: Vec<_> = epoch.replicas.iter().copied().filter(is_gone).collect();
            // Whoever says that a node is gone names the last boot that it had.
            let last_boot = |member: &Incarnation| view.incarnation(member.node).unwrap_or(*member);
            let gone: Vec<_> = members.iter().map(last_boot).collect();
            let reason = || "destroyed with the voters".to_owned();
            let expect = ExpectedState {
                phase: epoch.phase,
                version: epoch.decision.as_ref().map(|decision| decision.version),
            };
            let end = |range, reviewed| Command::ForceEnd {
                request_id: id,
                by: ADMIN,
                key: epoch.key,
                expect,
                range,
                reviewed,
                gone: gone.clone(),
                answers: Vec::new(),
                accept_loss: true,
                reason: reason(),
            };
            match epoch.phase {
                Phase::Open => {}
                Phase::Closing if gone.len() < epoch.replicas.len() => {}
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
                Phase::Fenced if gone.is_empty() => {}
                Phase::Fenced => {
                    let nothing = ReviewedEnd {
                        end: Offset::ZERO,
                        losses: Vec::new(),
                    };
                    return Some(end(None, Some(nothing)));
                }
                Phase::Decided | Phase::Recovered => {
                    let losses = &epoch.decision.as_ref().expect("an end").losses;
                    let missing = self.without_a_copy(epoch, left);
                    let needs_stop = missing.is_some() || !losses.is_empty();
                    if needs_stop && !epoch.stopped && is_gone(&epoch.sequencer) {
                        return Some(Command::StopSequencer {
                            key: epoch.key,
                            sequencer: epoch.sequencer,
                            evidence: StopEvidence::Operator {
                                key: ADMIN,
                                reason: reason(),
                            },
                        });
                    }
                    if missing.is_some() {
                        return Some(end(missing, None));
                    }
                }
            }
        }
        None
    }

    // An operator does what is owed until every shard is open in the new
    // generation and its past is whole. Returns how much that was.
    fn mend(&mut self, left: &[u64], seen: &mut BTreeMap<u64, Seen>) -> u64 {
        let mut done = 0;
        let mut refused = None;
        for attempt in 0..200 {
            self.pass(1_000);
            self.collect(seen);
            let Some(mut command) = self.operator_owes(left, [attempt; 16]) else {
                let view = self.view();
                let is_open = |shard: &Arc<ShardView>| {
                    let current = shard.current.is_some_and(|key| key.generation == NEXT);
                    current && shard.unresolved().next().is_none()
                };
                if view.shards.iter().all(is_open) {
                    return done;
                }
                continue;
            };
            let mut outcome = self.order(left[0], command.clone());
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
                request_id[1] = !attempt;
                outcome = self.order(left[0], command.clone());
            }
            done += u64::from(outcome.is_ok());
            refused = outcome.err().map(|error| (error, command));
        }
        let view = self.view();
        let owed: Vec<_> = view.shards.iter().flat_map(|s| s.unresolved()).collect();
        panic!("the old generation is never whole, the last refusal is {refused:?}: {owed:?}");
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
    cluster.strike(&set(&[1, 2]), &[3, 4, 5], false, &mut seen);
    let left = [3, 4, 5];
    cluster.mend(&left, &mut seen);
    let view = cluster.view();
    assert_eq!(view.cluster.generations, [GENERATION, NEXT]);
    assert_eq!(cluster.publish(3, "orders", None), Ok((1, 1, false)));
    cluster.pass(100);
    let served: Vec<_> = left.map(|node| cluster.read_whole(node, "orders")).into();
    let records = |batch: &ReadBatch| {
        let items = batch.items.iter();
        items.filter(|item| matches!(item, ReadItem::Record(_))).count()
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
    let through = cluster.strike(&doomed, &[3, 5, 6], false, &mut seen);
    assert!(through < last);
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
    // What an operator had to do before the old generation was whole.
    owed: u64,
    reads: u64,
}

// Publishes, pauses, crashes and cuts; then the majority of the voters is
// gone for good, maybe after those that are left heard nothing for a while.
// The others go on in a new generation, and everything goes on as before.
fn run_disaster(seed: u64, total: &mut Struck) {
    let mut dice = Dice(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
    let count = 5 + dice.roll(2);
    let mut settings = Settings::default();
    if dice.roll(3) == 0 {
        settings.replication = 1;
    }
    let mut cluster = Cluster::mortal(count as usize, settings);
    // Two of the voters or all three, with others as long as enough are left.
    let mut doomed = set(&[1, 2, 3]);
    if dice.roll(4) > 0 || count == 5 {
        doomed.remove(&(1 + dice.roll(3)));
    }
    if count == 6 && doomed.len() == 2 && dice.roll(2) == 0 {
        doomed.insert(4 + dice.roll(3));
    }
    let left: Vec<u64> = cluster.nodes().filter(|n| !doomed.contains(n)).collect();
    let mut story = Story {
        sent: BTreeMap::new(),
        seen: BTreeMap::new(),
        ids: 0,
    };
    let parts = [None, Some(12), Some(20)][dice.roll(3) as usize];
    for step in 0..30 {
        if parts == Some(step) {
            cluster.part(&doomed);
        }
        story.step(&mut cluster, &mut dice, step, parts.is_none_or(|at| step < at));
    }
    let before = cluster.view();
    let through = cluster.strike(&doomed, &left, dice.roll(4) == 0, &mut story.seen);
    total.behind += u64::from(through < before.applied);
    let after = cluster.view();
    let acked = story.seen.values().filter_map(|outcome| match outcome {
        Seen::Acked(ack, _) => Some(ack.position.epoch_key(ack.shard)),
        _ => None,
    });
    let known: BTreeSet<EpochKey> = acked.collect();
    let forgotten = known.iter().filter(|key| after.epoch(**key).is_none());
    total.forgotten += u64::from(forgotten.count() > 0);
    let had_an_end = |key: &&EpochKey| {
        let end = |view: &RegistryView| view.epoch(**key)?.decision.as_ref().map(|d| d.end);
        end(&before).is_some() && end(&after).is_none()
    };
    total.ends += known.iter().filter(had_an_end).count() as u64;
    // The clients are back at once, and wait until a shard takes something.
    for step in 30..36 {
        story.step(&mut cluster, &mut dice, step, false);
    }
    total.owed += cluster.mend(&left, &mut story.seen);
    for step in 36..60 {
        story.step(&mut cluster, &mut dice, step, true);
    }
    story.rest(seed, &mut cluster, &left, total);
}

// What clients did so far in one run.
struct Story {
    sent: BTreeMap<u64, Sent>,
    seen: BTreeMap<u64, Seen>,
    ids: u64,
}

impl Story {
    fn step(&mut self, cluster: &mut Cluster, dice: &mut Dice, step: u64, troubled: bool) {
        let running = cluster.running_nodes();
        let node = running[dice.roll(running.len() as u64) as usize];
        // Somebody reads from the start, and somebody goes on from a place
        // that was given to anybody before.
        let handed = cluster.handed.len() as u64;
        let from = match handed {
            0 => ReadStart::Oldest,
            _ => ReadStart::After(cluster.handed[dice.roll(handed) as usize]),
        };
        for (id, start) in [(100 + step, ReadStart::Oldest), (200 + step, from)] {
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
            80..=87 if troubled && running.len() == cluster.in_service().len() => {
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
                for node in cluster.in_service() {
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
    fn rest(
        mut self,
        seed: u64,
        cluster: &mut Cluster,
        left: &[u64],
        total: &mut Struck,
    ) {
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
        let history = History {
            view: cluster.view(),
            sent: self.sent,
            seen: self.seen,
            last,
            batch: served.swap_remove(0),
        };
        check_served(seed, &history);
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
    assert!(total.forgotten >= runs / 20, "{total:?}");
    assert!(total.lost >= runs / 10, "{total:?}");
    assert!(total.owed >= runs / 4, "{total:?}");
    assert!(total.reads >= 10 * runs, "{total:?}");
}
