//! A cluster that has lost the majority of its voters for good goes on in a
//! new generation, from what the nodes that are left know of the registry.
//! Everything that was acknowledged is served or told to be lost.

use autobus_core::range::LossRange;
use autobus_core::registry::{EpochView, SettingsChange, ShardView, StopEvidence};
use autobus_registry::{Plan, rewrite};

use super::moves::one_queue_per_shard;
use super::*;
use crate::recover::losses;

// The generations after the first. Their bytes order against that, which means
// nothing.
pub(super) const NEXT: GenerationId = GenerationId([0x21; 16]);
const THIRD: GenerationId = GenerationId([0x20; 16]);

impl Cluster {
    // The same cluster, held to what a majority can do and with an account
    // of the run that can go back to any slot from here on.
    pub(super) fn mortal(count: usize, settings: Settings) -> Self {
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

    // `node` says goodbye, and the voters take it down if they hear it.
    // Nothing that follows from that is decided yet.
    fn say_goodbye(&mut self, node: u64) {
        let known = self.view().applied;
        self.core(node).stop();
        for _ in 0..100 {
            if self.view().applied != known || !self.round() {
                return;
            }
        }
        panic!("node {node} goes on and on");
    }

    // All of `destroyed` end at once and never come back. The others are
    // stopped, or lose their power in the same moment, and with it what they
    // had not synced. They go on from the latest state that one of them had,
    // with `voters`. Those in `late` are only started later.
    pub(super) fn strike(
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
        // From here on nothing is decided any more, whoever says goodbye.
        self.watch();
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
            // An operator names those that are gone since the last time. What
            // is known of the ones before has to outlive that.
            destroyed: destroyed
                .iter()
                .copied()
                .map(NodeId)
                .filter(|node| !before.cluster.destroyed.contains(node))
                .collect(),
        };
        let (snapshot, genesis, _) = log.registry.snapshot(through);
        let made = rewrite(&snapshot, &genesis, &plan).expect("a state that can go on");
        log.registry.begin(&made);
        let view = made.view;
        let (losing, doubtful) = check_anew(&before, &view, &plan);
        hold(log.oracle.begun_anew(through, &view, now));
        drop(log);
        let mut aftermath = self.aftermath(through, &view, &left);
        (aftermath.losing, aftermath.doubtful) = (losing, doubtful);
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
            endless: BTreeMap::new(),
            losing: Vec::new(),
            doubtful: Vec::new(),
        };
        for epoch in view.shards.iter().flat_map(|shard| &shard.epochs) {
            if epoch.phase != Phase::Recovered {
                made.unresolved.insert(epoch.key);
            }
            let decision = epoch.decision.as_ref();
            if decision.is_none() {
                let proved = epoch.committed_prefix;
                let behind = (proved.get() + 1..).map_while(|at| {
                    let at = Offset::new(at)?;
                    Some((at, log.oracle.record(epoch.key, at)?))
                });
                let is_there = |record: &&Record| {
                    let disks = self.on_disks(record);
                    disks.iter().any(|node| left.contains(node))
                };
                let behind = behind.filter(|(_, record)| is_there(record));
                let held = behind.map(|(at, _)| at).collect();
                made.endless.insert(epoch.key, Endless { proved, held });
            }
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

    // Lets the clients in, and waits until every shard is open in the new
    // generation and its past is whole. Nobody has to say of any shard what
    // became of it.
    pub(super) fn mend(&mut self, seen: &mut BTreeMap<u64, Seen>) {
        if !self.mend_for(200, seen) {
            let view = self.view();
            let owed: Vec<_> = view.shards.iter().flat_map(|s| s.unresolved()).collect();
            panic!("the old generation is never whole: {owed:?}");
        }
    }

    // The same for `looks` seconds at most. Returns whether that was enough.
    fn mend_for(&mut self, looks: u8, seen: &mut BTreeMap<u64, Seen>) -> bool {
        for _ in 0..looks {
            self.pass(1_000);
            self.collect(seen);
            let view = self.view();
            let active = view.active_generation();
            let is_open = |shard: &Arc<ShardView>| {
                let current = shard.current.map(|key| key.generation) == active;
                current && shard.unresolved().next().is_none()
            };
            if view.cluster.admins_only {
                self.insist(|cluster| Command::AdmitClients {
                    by: ADMIN,
                    generation: cluster.view().active_generation().expect("a cluster"),
                });
                assert!(!self.view().cluster.admins_only);
            } else if view.shards.iter().all(is_open) {
                return true;
            }
        }
        false
    }
}

// What a disaster left behind.
pub(super) struct Aftermath {
    // The slot of the latest state that was left.
    through: Slot,
    // What was committed by that state and is on a disk that is left. It is
    // never to be given up.
    kept: Vec<(EpochKey, Offset)>,
    // The epochs that had yet to be recovered.
    unresolved: BTreeSet<EpochKey>,
    // Those of them without an end.
    endless: BTreeMap<EpochKey, Endless>,
    // What the operator hears of it: the shards of which the only copies of
    // something were destroyed, and those that may lose more.
    losing: Vec<ShardId>,
    doubtful: Vec<ShardId>,
}

// An epoch that a disaster left without an end.
struct Endless {
    // How far it was committed by the latest state that was left.
    proved: Offset,
    // What of the rest is on a disk that is left.
    held: BTreeSet<Offset>,
}

// The state `after` a disaster has all of the one `before` that says what was,
// and nothing of what was going on. Returns how many epochs with an end lost
// something with the nodes that are gone.
fn check_anew(
    before: &RegistryView,
    after: &RegistryView,
    plan: &Plan,
) -> (Vec<ShardId>, Vec<ShardId>) {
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
    let destroyed: BTreeSet<_> = was.destroyed.union(&plan.destroyed).copied().collect();
    assert_eq!(is.destroyed, destroyed);
    // One that was removed gives no copy either, whether anybody named it.
    let nodes = before.nodes.iter();
    let removed = nodes.filter(|(_, node)| node.state == NodeState::Removed);
    let gone: BTreeSet<_> = destroyed
        .into_iter()
        .chain(removed.map(|(id, _)| *id))
        .collect();
    // What of keys and nodes is out of date an admin has to see first.
    assert!(is.admins_only && after.tokens.is_empty());
    assert_eq!(before.keys, after.keys);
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
    let (losing, doubtful) = losses(before, after);
    for (was, is) in before.shards.iter().zip(&after.shards) {
        let mut loses = false;
        assert_eq!((is.current, is.high_water), (None, None));
        assert_eq!((was.trim, was.trim_ms), (is.trim, is.trim_ms));
        assert_eq!(was.earlier_trims, is.earlier_trims);
        assert_eq!(was.epochs.len(), is.epochs.len());
        for (was, is) in was.epochs.iter().zip(&is.epochs) {
            let mut then = (**was).clone();
            let was_open = then.phase == Phase::Open;
            if was_open {
                then.phase = Phase::Closing;
                then.superseded = is.superseded;
                then.last_transition_ms = is.last_transition_ms;
                assert_eq!(is.superseded, Some(slot));
            }
            if then.evidence.stop.is_none() {
                let generation = plan.generation;
                let evidence = Arc::make_mut(&mut then.evidence);
                evidence.stop = Some(StopEvidence::Recovery {
                    generation,
                    was_open,
                });
                then.stopped = true;
            }
            // What nobody else had a copy of is lost with those that had it.
            if let (Some(then), Some(now)) = (&mut then.decision, &is.decision) {
                let copies = was.copies();
                let lost = |losses: &[LossRange], at| losses.iter().any(|loss| loss.contains(at));
                for at in (was.floor.get() + 1..=now.end.get()).filter_map(Offset::new) {
                    let mut holders = copies.iter().filter(|copy| copy.range.contains(at));
                    let had = holders.clone().next().is_some();
                    let is_gone = had && holders.all(|copy| gone.contains(&copy.node));
                    let was_lost = lost(&then.losses, at);
                    assert_eq!(
                        lost(&now.losses, at),
                        was_lost || is_gone,
                        "{at:?} of {is:?}"
                    );
                }
                if then.losses != now.losses {
                    assert!(then.version < now.version);
                    then.clone_from(now);
                    loses = true;
                }
            }
            if then.decision != was.decision {
                then.locations.clone_from(&is.locations);
            }
            // A mark can prove more than the epoch says itself. The account
            // of the run knows whether it is too much.
            if then.decision.is_none() {
                then.committed_prefix = is.committed_prefix.max(then.committed_prefix);
            }
            assert_eq!(format!("{then:?}"), format!("{is:?}"));
        }
        assert_eq!(losing.contains(&is.shard), loses);
    }
    (losing, doubtful)
}

pub(super) fn set(nodes: &[u64]) -> BTreeSet<u64> {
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
    cluster.mend(&mut seen);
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
    // A member of the epoch is gone, so it ends with what is proved, though
    // those that are left have all of the four. A member hears with the
    // next record that one is committed, so of the last one nobody knows, and
    // the voters that are gone may have ended the epoch before it.
    let told = delivered(&served[0]);
    let first = ["1:1", "1:2", "1:3", "gap>1:end"];
    assert_eq!(told[..4], first, "{told:?}");
    assert_eq!(told[told.len() - 2..], ["gap>0:0", "1:1"], "{told:?}");
    assert_eq!(records(&served[0]), 4, "{told:?}");
    assert!(served.iter().all(|batch| *batch == served[0]));
}

// Four records of an epoch whose members are all left, though two of the voters
// are gone. If `closed`, one of the members said goodbye before that. Returns
// what is served of them, and what follows in the new generation.
fn served_of_the_whole(closed: bool, power: bool) -> Vec<String> {
    let mut cluster = Cluster::mortal(6, Settings::default());
    let mut seen = BTreeMap::new();
    // An epoch that at most one of the voters is a member of.
    let view = cluster.view();
    let mut found = one_queue_per_shard().into_iter().zip(&view.shards);
    let (name, shard, members, doomed) = found
        .find_map(|(name, shard)| {
            let members = &shard.epochs.last()?.replicas;
            let members: Vec<u64> = members.iter().map(|member| member.node.0).collect();
            let others = [1, 2, 3].into_iter().filter(|id| !members.contains(id));
            let others: Vec<u64> = others.collect();
            (others.len() >= 2).then(|| (name, shard.shard, members, set(&others[..2])))
        })
        .expect("a shard on other nodes");
    let left = left_by(&cluster, &doomed);
    for _ in 0..4 {
        let acked = cluster.publish(left[0], &name, None);
        assert!(matches!(acked, Ok((_, _, false))), "{acked:?}");
    }
    // Every member has them on its disk after a while.
    cluster.pass(1_000);
    if closed {
        cluster.say_goodbye(members[0]);
        let view = cluster.view();
        let mut epochs = view.shards.iter().flat_map(|shard| &shard.epochs);
        let ended = |epoch: &Arc<EpochView>| epoch.phase == Phase::Closing;
        assert!(epochs.any(ended));
    }
    let told = cluster.strike(&doomed, &left[..3], &set(&[]), power, &mut seen);
    assert!(!told.losing.contains(&shard));
    assert_eq!(told.doubtful.contains(&shard), closed);
    cluster.mend(&mut seen);
    let acked = cluster.publish(left[0], &name, None);
    assert_eq!(acked, Ok((1, 1, false)));
    cluster.pass(100);
    let mut served = left.iter().map(|node| cluster.read_whole(*node, &name));
    let first = served.next().expect("somebody is left");
    assert!(served.all(|other| other == first));
    delivered(&first)
}

#[test]
fn what_all_members_of_an_epoch_still_have_is_kept_after_a_disaster() {
    let told = served_of_the_whole(false, false);
    assert_eq!(told, ["1:1", "1:2", "1:3", "1:4", "gap>0:0", "1:1"]);
}

#[test]
fn what_all_members_of_an_epoch_still_have_is_kept_though_their_power_went_too() {
    // Each of them may have lost what it did not confirm, as after any crash.
    let told = served_of_the_whole(false, true);
    let kept = ["1:1", "1:2", "1:3", "1:4", "gap>1:end", "gap>0:0", "1:1"];
    assert_eq!(told, kept);
}

#[test]
fn an_epoch_that_was_closed_before_a_disaster_keeps_its_records_and_tells_a_gap() {
    // The voters that are gone may have ended it, with more than there is now,
    // and somebody may have read that.
    let told = served_of_the_whole(true, false);
    let kept = ["1:1", "1:2", "1:3", "1:4", "gap>1:end"];
    assert_eq!(told[..5], kept, "{told:?}");
    assert_eq!(told[told.len() - 2..], ["gap>0:0", "1:1"], "{told:?}");
}

#[test]
fn what_only_a_destroyed_node_had_is_told_to_be_lost_with_it() {
    let settings = Settings {
        replication: 1,
        ..Settings::default()
    };
    let mut cluster = Cluster::mortal(6, settings);
    let mut seen = BTreeMap::new();
    let view = cluster.view();
    let mut found = one_queue_per_shard().into_iter().zip(&view.shards);
    let (name, shard, holder) = found
        .find_map(|(name, shard)| {
            let holder = shard.epochs.last()?.replicas[0].node.0;
            (holder <= 3).then_some((name, shard.shard, holder))
        })
        .expect("a shard on a voter");
    for _ in 0..2 {
        let acked = cluster.publish(4, &name, None);
        assert!(matches!(acked, Ok((_, _, false))), "{acked:?}");
    }
    // The epoch ends in order, with the only copy that there ever was of it.
    cluster.leave(holder, &mut seen);
    cluster.start(holder);
    for _ in 0..20 {
        cluster.pass(1_000);
    }
    let view = cluster.view();
    let epoch = &view.shards[shard.0 as usize].epochs[0];
    assert_eq!(epoch.phase, Phase::Recovered);
    let holders = epoch.copies().into_iter().map(|copy| copy.node.0);
    assert_eq!(holders.collect::<BTreeSet<_>>(), set(&[holder]));

    let other = if holder == 1 { 2 } else { 1 };
    let voters: Vec<u64> = (1..=6).filter(|id| ![holder, other].contains(id)).collect();
    let doomed = set(&[holder, other]);
    let told = cluster.strike(&doomed, &voters[..3], &set(&[]), false, &mut seen);
    assert_eq!(told.losing, [shard]);
    cluster.mend(&mut seen);
    let served = delivered(&cluster.read_whole(voters[0], &name));
    assert_eq!(served[0], "gap>1:2", "{served:?}");
}

#[test]
fn what_only_a_blocked_node_has_is_there_again_once_it_is_unblocked() {
    let settings = Settings {
        replication: 1,
        ..Settings::default()
    };
    let mut cluster = Cluster::mortal(6, settings);
    let mut seen = BTreeMap::new();
    let view = cluster.view();
    let mut found = one_queue_per_shard().into_iter().zip(&view.shards);
    let (name, shard, holder) = found
        .find_map(|(name, shard)| {
            let holder = shard.epochs.last()?.replicas[0].node.0;
            (holder > 3).then_some((name, shard.shard, holder))
        })
        .expect("a shard on a node that does not vote");
    for _ in 0..2 {
        let acked = cluster.publish(1, &name, None);
        assert!(matches!(acked, Ok((_, _, false))), "{acked:?}");
    }
    cluster.insist(|cluster| cluster.block_of(holder));
    let doomed = set(&[1, 2]);
    let left = left_by(&cluster, &doomed);
    let others: Vec<u64> = left.iter().copied().filter(|id| *id != holder).collect();
    let told = cluster.strike(&doomed, &others, &set(&[]), false, &mut seen);
    assert!(!told.losing.contains(&shard));
    // Nobody gives it up for the node, and what it has is not told to be lost.
    assert!(!cluster.mend_for(30, &mut seen));
    let view = cluster.view();
    assert_eq!(view.nodes[&NodeId(holder)].state, NodeState::Blocked);
    let owed = |cluster: &Cluster| {
        let view = cluster.view();
        let mut epochs = view.shards[shard.0 as usize].unresolved();
        epochs.next().is_some()
    };
    assert!(owed(&cluster));
    let before = delivered(&cluster.read_whole(others[0], &name));
    assert_eq!(before, Vec::<String>::new());
    cluster.insist(|cluster| cluster.unblock_of(holder));
    cluster.mend(&mut seen);
    assert!(!owed(&cluster));
    let served = delivered(&cluster.read_whole(others[0], &name));
    assert_eq!(served[..2], ["1:1", "1:2"], "{served:?}");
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
    cluster.mend(&mut seen);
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

#[test]
fn an_epoch_that_was_whole_is_read_in_front_of_the_break_and_a_forgotten_one_is_told() {
    let mut cluster = Cluster::mortal(6, Settings::default());
    let mut seen = BTreeMap::new();
    for _ in 0..3 {
        cluster.publish(5, "orders", None).expect("acknowledged");
    }
    // The epoch ends in order, and everybody hears that it is whole.
    let old = cluster.sequencer("orders").expect("a sequencer");
    cluster.leave(old, &mut seen);
    cluster.pass(1_000);
    cluster.start(old);
    let is_whole = |cluster: &Cluster| {
        let view = cluster.view();
        let shard = view.shard(shard_of(&queue("orders"), SHARDS));
        let first = &shard.expect("known").epochs[0];
        first.key.epoch.get() == 1 && first.phase == Phase::Recovered
    };
    for _ in 0..60 {
        cluster.pass(1_000);
    }
    assert!(is_whole(&cluster));

    // Epochs that those that are left never hear of.
    let known = cluster.current("orders").expect("an epoch");
    let doomed = set(&[1, 2, 4]);
    cluster.part(&doomed);
    for _ in 0..60 {
        cluster.pass(1_000);
    }
    let hidden = cluster.publish(1, "orders", None);
    let (forgotten, _, _) = hidden.expect("the majority goes on");
    assert!(forgotten > known, "{forgotten} after {known}");
    cluster.strike(&doomed, &[3, 5, 6], &set(&[]), false, &mut seen);
    assert!(is_whole(&cluster));
    let view = cluster.view();
    let shard = view.shard(shard_of(&queue("orders"), SHARDS));
    let mut epochs = shard.expect("known").epochs.iter();
    assert!(epochs.all(|epoch| epoch.key.epoch.get() < forgotten));
    cluster.mend(&mut seen);
    assert_eq!(cluster.publish(3, "orders", None), Ok((1, 1, false)));
    cluster.pass(100);

    let after = |epoch, offset| {
        ReadStart::After(Cursor::At {
            generation: GENERATION,
            epoch: Epoch::new(epoch).expect("an epoch"),
            offset: Offset::new(offset).expect("an offset"),
        })
    };
    // The last one they know of was open and lost its end with a member.
    let cut_off = format!("gap>{known}:end");
    for node in [3, 5, 6] {
        let all = cluster.read_from(node, ReadStart::Oldest);
        assert_eq!(all, ["1:1", "1:2", "1:3", &cut_off, "gap>0:0", "1:1"]);
        let rest = cluster.read_from(node, after(1, 2));
        assert_eq!(rest, all[2..]);
        // Of the forgotten one there is nothing to read, and it says so.
        let told = cluster.read_from(node, after(forgotten, 1));
        assert_eq!(told, ["gap>0:0", "1:1"]);
    }
}

#[test]
fn a_position_and_an_id_from_before_a_disaster_are_not_taken_for_new_ones() {
    let mut cluster = Cluster::mortal(6, Settings::default());
    let mut seen = BTreeMap::new();
    assert_eq!(cluster.publish(1, "orders", None), Ok((1, 1, false)));
    // Epochs that those that are left never hear of.
    let doomed = set(&[1, 2, 4]);
    cluster.part(&doomed);
    for _ in 0..60 {
        cluster.pass(1_000);
    }
    let (epoch, _, _) = cluster
        .publish(1, "orders", Some("order-7"))
        .expect("the majority goes on");
    assert!(epoch > 1);
    cluster.strike(&doomed, &[3, 5, 6], &set(&[]), false, &mut seen);
    cluster.mend(&mut seen);

    // Nobody can say whether the ID was taken, until its window is over.
    let not_yet = Err(PublishError::IdNotReady);
    assert_eq!(cluster.publish(3, "orders", Some("order-7")), not_yet);
    assert_eq!(cluster.publish(3, "orders", None), Ok((1, 1, false)));
    let window_ms = cluster.view().cluster.max_dedup_window_ms;
    cluster.pass(window_ms - 10_000);
    assert_eq!(cluster.publish(3, "orders", Some("order-7")), not_yet);
    cluster.pass(20_000);
    let taken = cluster.publish(3, "orders", Some("order-7"));
    assert_eq!(taken, Ok((1, 2, false)));
    let again = cluster.publish(3, "orders", Some("order-7"));
    assert_eq!(again, Ok((1, 2, true)));

    // The same numbers in another generation are another place. Whoever saw
    // the epoch that nobody knows is told of the break as everybody else.
    cluster.pass(100);
    let after = |generation, epoch| {
        ReadStart::After(Cursor::At {
            generation,
            epoch: Epoch::new(epoch).expect("an epoch"),
            offset: Offset::new(1).expect("an offset"),
        })
    };
    for node in [3, 5, 6] {
        let old = cluster.read_from(node, after(GENERATION, 1));
        assert_eq!(old[old.len() - 3..], ["gap>0:0", "1:1", "1:2"], "{old:?}");
        let unknown = cluster.read_from(node, after(GENERATION, epoch));
        assert_eq!(unknown, ["gap>0:0", "1:1", "1:2"]);
        assert_eq!(cluster.read_from(node, after(NEXT, 1)), ["1:2"]);
    }
}

#[test]
fn a_shard_that_moves_while_ids_wait_after_a_disaster_starts_no_new_wait() {
    let mut cluster = Cluster::mortal(6, Settings::default());
    let mut seen = BTreeMap::new();
    let first = cluster.publish(1, "orders", Some("order-7"));
    assert_eq!(first, Ok((1, 1, false)));
    cluster.strike(&set(&[1, 2]), &[3, 4, 5], &set(&[]), false, &mut seen);
    cluster.mend(&mut seen);
    let hold = |cluster: &Cluster| {
        let view = cluster.view();
        let shard = view.shard(shard_of(&queue("orders"), SHARDS));
        shard.expect("a shard").id_hold
    };
    let window_ms = cluster.view().cluster.max_dedup_window_ms;
    cluster.pass(window_ms / 2);
    // Its sequencer leaves halfway through.
    let old = cluster.sequencer("orders").expect("an epoch");
    let left = cluster.nodes().find(|node| ![1, 2, old].contains(node));
    let other = left.expect("another node");
    let drain = cluster.drain_of(old, false);
    assert!(matches!(cluster.ask(other, drain, false), Ok(Ok(_))));
    for _ in 0..50 {
        cluster.pass(20);
    }
    let new = cluster.sequencer("orders").expect("an epoch");
    assert_ne!(new, old);
    assert!(hold(&cluster).is_some());
    let taken = cluster.publish(new, "orders", Some("order-8"));
    assert_eq!(taken, Err(PublishError::IdNotReady));
    // It ends when that of the shard does, and not a window after the move.
    let mut waited = 0;
    while hold(&cluster).is_some() {
        cluster.pass(1_000);
        waited += 1_000;
        assert!(waited <= window_ms, "the hold does not end");
    }
    assert!(waited < window_ms * 5 / 8, "{waited}");
    cluster.pass(window_ms / 32);
    let taken = cluster.publish(new, "orders", Some("order-8"));
    assert!(matches!(taken, Ok((2.., 1, false))), "{taken:?}");
    let again = cluster.publish(new, "orders", Some("order-8"));
    assert!(matches!(again, Ok((2.., 1, true))), "{again:?}");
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
    // was a second disaster, and how often that came before the first was
    // got over.
    late: u64,
    again: u64,
    unmended: u64,
    // Epochs of the last generation before that had no end and lost a member,
    // and those that keep what their members have, also where one of them had
    // crashed. And what was acknowledged in these that the state did not
    // prove, and nothing else either where a member had crashed.
    bereft: u64,
    whole: u64,
    crashed: u64,
    saved: u64,
    regained: u64,
    // Epochs with an end that lost something with the nodes that are gone.
    declared: u64,
    // Shards with marks of more than one generation.
    marked: u64,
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
    // Every shard is marked again and again then, and nothing goes before the
    // run is over.
    if seed.is_multiple_of(2) {
        settings.retention_ms = 600_000;
    }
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
            0 => cluster.mend_for(looks, &mut story.seen),
            _ => {
                story.arrive(&mut cluster, &mut dice, &mut late);
                cluster.mend(&mut story.seen);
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
    story.arrive(&mut cluster, &mut dice, &mut late);
    cluster.mend(&mut story.seen);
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
        // One of them can have said goodbye right before.
        let running = cluster.running_nodes();
        let mut going = running.iter().filter(|node| !doomed.contains(node));
        if dice.roll(4) == 0
            && let Some(node) = going.next()
        {
            cluster.say_goodbye(*node);
        }
        let before = cluster.view();
        let power = dice.roll(4) == 0;
        // What the disks have by then is more than is known as committed.
        if power && dice.roll(2) == 0 {
            cluster.pass(1_000);
        }
        let off = late.into_iter().collect();
        let struck = cluster.strike(doomed, &voters, &off, power, &mut self.seen);
        total.behind += u64::from(struck.through < before.applied);
        total.declared += struck.losing.len() as u64;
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

    // The one that was off is back, after the others tried without it.
    fn arrive(&mut self, cluster: &mut Cluster, dice: &mut Dice, late: &mut Option<u64>) {
        if let Some(node) = late.take() {
            let looks = dice.roll(20) as u8;
            cluster.mend_for(looks, &mut self.seen);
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
        let current = |cluster: &Cluster| {
            let view = cluster.view();
            let shard = shard_of(&queue("orders"), view.cluster.shard_count);
            let current = view.shard(shard).and_then(|shard| shard.current);
            (current, cluster.clock.0.0.get())
        };
        let mut newest = current(cluster);
        for _ in 0..60 {
            cluster.pass(1_000);
            cluster.collect(&mut self.seen);
            let found = current(cluster);
            if found.0 != newest.0 {
                newest = found;
            }
        }
        // By now the hold on message IDs is over. Only where the shard was
        // moved since does the next sequencer wait for the same time again.
        let window_ms = cluster.view().cluster.max_dedup_window_ms;
        for attempt in 0.. {
            let token = self.publish(cluster, left[0], Some(format!("rest-{attempt}")));
            cluster.pass(100);
            cluster.collect(&mut self.seen);
            let is_early = Seen::Refused(PublishError::IdNotReady);
            if self.seen.get(&token) != Some(&is_early) {
                break;
            }
            let found = current(cluster);
            if found.0 != newest.0 {
                newest = found;
            }
            let waited = found.1 - newest.1;
            assert!(
                waited < window_ms + 2_000,
                "seed {seed}: no message ID is taken {waited} ms after the last move"
            );
            cluster.pass(1_000);
        }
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
        check_ends(seed, &history, left, &struck, total);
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
        for shard in &history.view.shards {
            let marks = shard.marks.iter().map(|mark| mark.through.generation);
            total.marked += u64::from(marks.collect::<BTreeSet<_>>().len() > 1);
        }
        total.reads += cluster.reads;
    }
}

// An epoch of which nobody knew an end keeps what its members have if all of
// them were left, and it was still open or they were all clean. Otherwise it
// has no more than what was proved. An acknowledged record is not on every
// disk yet, so it can be gone if each of them crashed.
fn check_ends(seed: u64, history: &History, left: &[u64], last: &Aftermath, total: &mut Struck) {
    for (key, Endless { proved, held }) in &last.endless {
        let epoch = history.view.epoch(*key).expect("nothing is trimmed here");
        let decision = epoch.decision.as_ref().expect("it is recovered");
        let members = || epoch.replicas.iter().map(|member| member.node);
        let known = members().filter_map(|node| epoch.evidence_of(node));
        let tails: Vec<_> = known.filter_map(|known| known.tail.as_ref()).collect();
        let clean = tails.iter().filter(|tail| tail.clean).count();
        let heard = tails.iter().map(|tail| tail.committed).max();
        let is_whole = members().all(|node| left.contains(&node.0));
        total.bereft += u64::from(!is_whole);
        let has_crashed = clean < members().count();
        if !is_whole || (has_crashed && !epoch.was_open()) {
            assert!(
                decision.end <= epoch.committed_prefix,
                "seed {seed}: more of {key:?} came back than is proved: {epoch:?}"
            );
            continue;
        }
        total.whole += 1;
        total.crashed += u64::from(has_crashed);
        for outcome in history.seen.values() {
            let Seen::Acked(ack, _) = outcome else {
                continue;
            };
            let at = ack.position.offset();
            if ack.position.epoch_key(ack.shard) != *key || (clean == 0 && !held.contains(&at)) {
                continue;
            }
            let is_lost = decision.losses.iter().any(|loss| loss.contains(at));
            assert!(
                at <= decision.end && !is_lost,
                "seed {seed}: {at:?} of {key:?} was acknowledged and a member has it: {epoch:?}"
            );
            if at > *proved && !ack.duplicate {
                total.regained += 1;
                total.saved += u64::from(has_crashed && Some(at) > heard);
            }
        }
        // The registry cannot tell a single clean one, which has started again
        // since, from one with a copy of its disk from before. So it says that
        // more can have followed, though here none did.
        assert!(
            !epoch.was_open() || clean < 2 || decision.losses.is_empty(),
            "seed {seed}: a loss of {key:?} that nobody had: {epoch:?}"
        );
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
    let failed = run_all(from..from + runs, |seed| run_disaster(seed, &mut total));
    println!("{total:?}");
    none_failed(&failed, runs);
    assert!(total.acked >= 5 * runs, "{total:?}");
    assert!(total.behind >= runs / 4, "{total:?}");
    assert!(total.forgotten >= runs / 150, "{total:?}");
    assert!(total.lost >= runs / 10, "{total:?}");
    assert!(total.late >= runs / 5, "{total:?}");
    assert!(total.again >= runs / 10, "{total:?}");
    assert!(total.unmended >= runs / 100, "{total:?}");
    assert!(total.bereft >= runs / 4, "{total:?}");
    assert!(total.whole >= runs / 10, "{total:?}");
    assert!(total.crashed >= runs / 20, "{total:?}");
    assert!(total.saved >= runs / 150, "{total:?}");
    assert!(total.regained >= runs / 20, "{total:?}");
    assert!(total.declared >= runs / 100, "{total:?}");
    assert!(total.marked >= runs / 2, "{total:?}");
    assert!(total.reads >= 10 * runs, "{total:?}");
}
