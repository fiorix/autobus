//! Random schedules in which the nodes hold records as well, and say of them
//! what is true. Epochs end in every way that there is, voters change while
//! that goes on, and after a disaster the cluster goes on from an older state
//! than the one that was lost. In the end no shard may be left without a way
//! on, and nothing that was acknowledged may be missing without a word.

use autobus_core::id::Paths;
use autobus_core::range::{union, without};
use autobus_core::registry::{ExpectedState, Release, StopEvidence};

use super::*;
use crate::voters::{Decided, LEAD_TIME};

/// What the stores hold of an epoch.
#[derive(Clone, Default)]
struct Held {
    /// How far each member has it, without a hole.
    tails: BTreeMap<u64, u64>,
    /// How far it was acknowledged. Every member has that.
    committed: u64,
    /// The members that were cut off in the middle of it.
    dirty: BTreeSet<u64>,
    /// What members said when they closed it. That is final.
    words: BTreeMap<u64, TailReport>,
    /// What consumers can have got once it had an end and its copies. That
    /// can be more than was acknowledged.
    read: BTreeSet<u64>,
}

#[derive(Clone)]
struct Stores {
    crowd: Crowd,
    held: BTreeMap<EpochKey, Held>,
    /// The latest slot that the store of a node knows of: it closed an epoch
    /// then, or has records of one that began or ended there.
    known: BTreeMap<u64, Slot>,
    /// The state that somebody still has when the others are lost.
    saved: Option<Rig>,
    /// The epochs that a disaster cut off, and whether they were open by the
    /// state that the next generation began with.
    cut_off: BTreeMap<EpochKey, bool>,
    /// The nodes that were destroyed in any disaster.
    destroyed: BTreeSet<u64>,
    /// Numbers what voters say, and names what nodes ask for.
    asked: u64,
    seen: BTreeMap<&'static str, u32>,
}

impl Stores {
    fn new(seed: u64) -> Self {
        let mut crowd = Crowd::new(seed);
        // Records are trimmed while the schedule runs.
        let from = crowd.rig.speaker();
        let change = set_config(Slot(0), short_retention(), true);
        crowd.rig.apply(from, change).expect("may change");
        Self {
            crowd,
            held: BTreeMap::new(),
            known: BTreeMap::new(),
            saved: None,
            cut_off: BTreeMap::new(),
            destroyed: BTreeSet::new(),
            asked: 0,
            seen: BTreeMap::new(),
        }
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.crowd.random.below(bound)
    }

    fn note(&mut self, what: &'static str) {
        *self.seen.entry(what).or_default() += 1;
    }

    fn view(&self) -> Arc<RegistryView> {
        self.crowd.rig.view()
    }

    fn admin(&self) -> ClientKey {
        self.crowd.admins()[0]
    }

    /// Whether the last boot of node `id` runs in this generation and counts.
    fn speaks(&self, id: u64) -> bool {
        let state = self.crowd.rig.registry.state().expect("a cluster");
        let is_heard = |boot| state.is_current(boot) && !state.is_shut_out(boot);
        let boot = state.incarnation(NodeId(id));
        boot.is_some_and(is_heard) && !state.nodes[&NodeId(id)].stopped
    }

    fn is_member(&self, id: u64) -> bool {
        self.crowd.node(id).state.is_member()
    }

    /// Somebody who can propose. If nobody runs, a node starts.
    fn speaker(&mut self) -> Incarnation {
        let id = (1..=NODES).find(|id| self.speaks(*id)).unwrap_or_else(|| {
            let id = (1..=NODES).find(|id| self.is_member(*id));
            let id = id.expect("most voters are");
            self.boot(id);
            id
        });
        self.crowd.rig.incarnation(id)
    }

    /// Applies the slot in which new voters begin, if that is the next one. It
    /// changes something by itself.
    fn begin_voters(&mut self) {
        let change = self.view().cluster.change.clone();
        let from = change.and_then(|change| change.effective);
        let rig = &mut self.crowd.rig;
        let slot = rig.registry.next_slot();
        if from == Some(slot) {
            rig.registry.apply_slot(slot, &[]).expect("the next one");
            rig.restored = Registry::from_snapshot(&rig.registry.snapshot()).expect("restores");
        }
    }

    /// Starts node `id`. Now and then the last process was cut off.
    fn boot(&mut self, id: u64) {
        self.begin_voters();
        if self.below(6) == 0 {
            for held in self.held.values_mut() {
                held.dirty.insert(id);
            }
        }
        self.crowd.rig.boot(id);
    }

    fn apply(&mut self, command: Command) -> Outcome {
        let from = self.speaker();
        self.apply_as(from, command)
    }

    fn apply_as(&mut self, from: Incarnation, command: Command) -> Outcome {
        self.begin_voters();
        self.crowd.rig.apply(Some(from), command)
    }

    fn tick(&mut self, delta_ms: u64) {
        let voter = loop {
            // Others can vote from the next slot on.
            self.begin_voters();
            let view = self.view();
            let votes = |id: &u64| {
                let replica = view.nodes[&NodeId(*id)].replica;
                view.cluster.voters.contains(&replica)
            };
            let voters: Vec<u64> = (1..=NODES).filter(votes).collect();
            if let Some(voter) = voters.iter().find(|id| self.speaks(**id)) {
                break *voter;
            }
            let voter = voters.iter().find(|id| self.is_member(**id));
            self.boot(*voter.expect("most voters are"));
        };
        let base_seq = self.view().tick_seq;
        let from = self.crowd.rig.incarnation(voter);
        self.apply_as(from, Command::Tick { base_seq, delta_ms })
            .expect("a tick of a voter");
    }

    /// What the members `ids` of `key` say when they are asked to close it.
    fn answers(&mut self, key: EpochKey, ids: &[u64]) -> Vec<SealAnswer> {
        let floor = self.crowd.rig.epoch(key).floor.get();
        let mut words = Vec::new();
        for id in ids {
            let held = self.held.entry(key).or_default();
            if let Some(word) = held.words.get(id) {
                words.push((*id, word.clone()));
                continue;
            }
            let tail = held.tails.get(id).copied().unwrap_or(0).max(floor);
            // It need not have heard of all that was acknowledged.
            let committed = self.crowd.random.below(held.committed + 1).max(floor);
            let word = TailReport {
                clean: !held.dirty.contains(id),
                floor: offset(floor),
                tail: offset(tail),
                beyond: Vec::new(),
                unavailable: Vec::new(),
                committed: offset(committed),
                retained_bytes: 100 * (tail - floor),
                newest_ms: if tail > floor { tail } else { 0 },
            };
            held.words.insert(*id, word.clone());
            words.push((*id, word));
            let now = self.crowd.rig.applied();
            self.learn(*id, now);
        }
        self.crowd.rig.answers(key, &words)
    }

    /// The store of `id` has something on disk that depends on `slot`.
    fn learn(&mut self, id: u64, slot: Slot) {
        let known = self.known.entry(id).or_insert(slot);
        *known = slot.max(*known);
    }

    fn request_id(&self) -> [u8; 16] {
        let mut id = [0xee; 16];
        id[..8].copy_from_slice(&self.crowd.rig.registry.next_slot().0.to_le_bytes());
        id
    }

    /// Does what may come next for `key`, or `all` that can be done.
    fn go_on(&mut self, key: EpochKey, all: bool) {
        let epoch = self.crowd.rig.epoch(key);
        let members: Vec<u64> = epoch.replicas.iter().map(|m| m.node.0).collect();
        let heard: Vec<u64> = members
            .iter()
            .copied()
            .filter(|id| self.speaks(*id))
            .collect();
        match epoch.phase {
            Phase::Closing if heard.is_empty() => {
                if all || self.below(3) == 0 {
                    self.abandon(&epoch);
                }
            }
            Phase::Closing | Phase::Fenced => {
                let is_missing = heard.len() < members.len();
                if epoch.phase == Phase::Fenced && is_missing && (all || self.below(4) == 0) {
                    self.force_end(&epoch, &heard);
                } else {
                    self.close(&epoch, &heard, all);
                }
            }
            Phase::Decided if !epoch.stopped => {
                let evidence = StopEvidence::Operator {
                    key: self.admin(),
                    reason: "stopped".to_owned(),
                };
                let sequencer = epoch.sequencer;
                self.apply(Command::StopSequencer {
                    key,
                    sequencer,
                    evidence,
                })
                .expect("noted");
            }
            Phase::Decided => self.repair(&epoch),
            Phase::Open | Phase::Recovered => {}
        }
    }

    /// Puts on record what some of the members in `heard` say, or `all`, and
    /// ends the epoch if that is enough.
    fn close(&mut self, epoch: &EpochView, heard: &[u64], all: bool) {
        let key = epoch.key;
        let mut some = heard.to_vec();
        some.retain(|_| all || self.crowd.random.below(3) > 0);
        if some.is_empty() && !(all && epoch.phase == Phase::Fenced) {
            return;
        }
        let answers = self.answers(key, &some);
        let clean = answers
            .iter()
            .filter(|answer| answer.tail.as_ref().is_some_and(|tail| tail.clean));
        let are_all_clean = clean.count() == epoch.replicas.len();
        let is_over = epoch.is_cut_off(self.view().active_generation());
        if are_all_clean && !is_over && (all || self.below(2) == 0) {
            let commits = Vec::new();
            self.apply(Command::SealClean {
                key,
                answers,
                commits,
            })
            .expect("all are clean");
            return;
        }
        // Without all of the members it cannot be forced before it is fenced.
        let is_first = epoch.phase == Phase::Closing && some.len() < epoch.replicas.len();
        if (all && is_first) || (!all && self.below(2) == 0) {
            let outcome = self.apply(Command::Fenced { key, answers });
            outcome.expect("what they say is true");
            return;
        }
        let outcome = self.apply(Command::Decided {
            key,
            answers,
            commits: Vec::new(),
            durable: Vec::new(),
        });
        match outcome {
            Ok(_) => self.check_end(key, &BTreeSet::new()),
            Err(Rejected::IncompleteEvidence { .. }) => {}
            Err(_) => panic!("{outcome:?} of {epoch:?}"),
        }
    }

    /// An epoch that a disaster cut off ends by what its members hold, if it
    /// was open and all of them are left. Nobody has ended it before then, and
    /// nothing is told as lost that one of them has. Otherwise somebody can
    /// have, and what follows the end is told as lost.
    fn check_end(&mut self, key: EpochKey, gone: &BTreeSet<NodeId>) {
        let Some(was_open) = self.cut_off.get(&key) else {
            return;
        };
        let epoch = self.crowd.rig.epoch(key);
        let decision = epoch.decision.as_ref().expect("it has just got one");
        let (end, floor) = (decision.end.get(), epoch.floor.get());
        let held = self.held.get(&key);
        let left = epoch.replicas.iter().map(|member| member.node);
        let left = left.filter(|id| !gone.contains(id) && !self.destroyed.contains(&id.0));
        let words = left.filter_map(|id| held?.words.get(&id.0));
        let words: Vec<&TailReport> = words.collect();
        let is_whole = words.len() == epoch.replicas.len();
        let clean = words.iter().filter(|word| word.clean);
        let clean: Vec<u64> = clean.map(|word| word.tail.get()).collect();
        let are_clean = clean.len() == epoch.replicas.len();
        let lowest = clean.into_iter().min().map(|tail| tail.max(floor));
        let highest = words.iter().map(|word| word.tail.get().max(floor)).max();
        let is_told = decision
            .losses
            .iter()
            .any(|loss| loss.contains(offset(end + 1)));
        let what = match lowest {
            Some(lowest) if *was_open && is_whole => {
                assert!(end == lowest && decision.losses.is_empty(), "{epoch:?}");
                "cut off, and nothing is lost"
            }
            None if *was_open && is_whole => {
                assert!(Some(end) == highest && is_told, "{epoch:?}");
                "cut off, and all have crashed"
            }
            Some(lowest) if are_clean => {
                assert!(end == lowest && is_told, "{epoch:?}");
                "cut off after others had taken over"
            }
            _ => {
                let committed = held.map_or(0, |held| held.committed).max(floor);
                assert!(end <= committed && is_told, "{committed} of {epoch:?}");
                "cut off, and only what is proved is kept"
            }
        };
        self.note(what);
    }

    /// An operator ends the epoch without the members that are not `heard`,
    /// after a look at what the others say.
    fn force_end(&mut self, epoch: &EpochView, heard: &[u64]) {
        let key = epoch.key;
        let answers = self.answers(key, heard);
        let mut rehearsal = self.crowd.rig.clone();
        if !answers.is_empty() {
            let from = Some(self.speaker());
            let answers = answers.clone();
            let told = rehearsal.apply(from, Command::Fenced { key, answers });
            told.expect("what they say is true");
        }
        let silent = epoch.replicas.iter().map(|member| member.node);
        let silent = silent.filter(|node| !heard.contains(&node.0));
        let gone: BTreeSet<NodeId> = silent.collect();
        let active = rehearsal.view().active_generation();
        let found = rehearsal.epoch(key).review(&gone, active);
        let command = Command::ForceEnd {
            request_id: self.request_id(),
            by: self.admin(),
            key,
            expect: ExpectedState {
                phase: epoch.phase,
                version: None,
            },
            range: None,
            reviewed: Some(found.expect("all the others have reported")),
            gone: self.boots_of(&gone),
            answers,
            accept_loss: true,
            reason: "gone".to_owned(),
        };
        self.apply(command).expect("as it was shown");
        self.check_end(key, &gone);
        self.note("an end without some members");
    }

    fn boots_of(&self, nodes: &BTreeSet<NodeId>) -> Vec<Incarnation> {
        let nodes = nodes.iter();
        nodes.map(|id| self.crowd.rig.incarnation(id.0)).collect()
    }

    fn abandon(&mut self, epoch: &EpochView) {
        let command = Command::AbandonEpoch {
            request_id: self.request_id(),
            by: self.admin(),
            key: epoch.key,
            sequencer: epoch.sequencer,
            members: epoch.replicas.clone(),
            waive_order: true,
            accept_loss: true,
            reason: "gone".to_owned(),
        };
        self.apply(command).expect("given up");
        self.note("given up as a whole");
    }

    /// Some of those that run get the copies that are missing, if there are
    /// enough of them.
    fn repair(&mut self, epoch: &EpochView) {
        let state = self.crowd.rig.registry.state().expect("a cluster");
        let shard = &state.shards[epoch.key.shard.0 as usize];
        let decided_at = epoch.decision.as_ref().expect("it has an end").decided_at;
        let missing = shard.epochs[shard.position(epoch.key).expect("kept")].repair();
        let mut current: Vec<u64> = (1..=NODES).filter(|id| self.speaks(*id)).collect();
        if !missing.is_empty() && current.len() < epoch.replicas.len() {
            return;
        }
        self.crowd.random.shuffle(&mut current);
        current.truncate(epoch.replicas.len());
        let mut receipts: Vec<_> = current.iter().map(|id| (*id, &missing[..])).collect();
        receipts.retain(|(_, ranges)| !ranges.is_empty());
        let command = self.crowd.rig.recovered(epoch.key, &receipts);
        let holders: Vec<u64> = receipts.iter().map(|(id, _)| *id).collect();
        self.apply(command).expect("copied");
        // They have it from a member, which does not serve before it knows of
        // the end.
        let tails = self.held.get(&epoch.key).map(|held| &held.tails);
        let most = tails.and_then(|tails| tails.iter().max_by_key(|(_, tail)| **tail));
        let source = most.map(|(id, _)| *id).filter(|_| !holders.is_empty());
        for id in holders.into_iter().chain(source) {
            self.learn(id, decided_at);
        }
        let epoch = self.crowd.rig.epoch(epoch.key);
        if let (Phase::Recovered, Some(decision)) = (epoch.phase, &epoch.decision) {
            let there = epoch.floor.get() + 1..=decision.end.get();
            let is_lost = |at: u64| decision.losses.iter().any(|loss| loss.contains(offset(at)));
            let held = self.held.entry(epoch.key).or_default();
            held.read.extend(there.filter(|at| !is_lost(*at)));
        }
    }

    fn some_epoch(&mut self, is_one: impl Fn(&EpochView) -> bool) -> Option<EpochView> {
        let view = self.view();
        let all = view.shards.iter().flat_map(|shard| &shard.epochs);
        let all: Vec<EpochView> = all
            .map(Arc::as_ref)
            .filter(|epoch| is_one(epoch))
            .cloned()
            .collect();
        (!all.is_empty()).then(|| self.crowd.one_of(&all))
    }

    /// Every member takes a few records more, and some that all of them have
    /// are acknowledged.
    fn write(&mut self, epoch: &EpochView) {
        let more = epoch.replicas.iter().map(|_| self.crowd.random.below(4));
        let more: Vec<u64> = more.collect();
        let held = self.held.entry(epoch.key).or_default();
        for (member, more) in epoch.replicas.iter().zip(more) {
            *held.tails.entry(member.node.0).or_default() += more;
        }
        let least = held.tails.values().min().copied().unwrap_or(0);
        held.committed += self.crowd.random.below(least - held.committed + 1);
        for member in &epoch.replicas {
            self.learn(member.node.0, epoch.created);
        }
    }

    /// The sequencer says how far everybody can read.
    fn release(&mut self, epoch: &EpochView) {
        if self.speaks(epoch.sequencer.node.0) {
            let committed = self.held.entry(epoch.key).or_default().committed;
            let commits = vec![Release {
                commit: self.crowd.rig.commit(epoch.key, committed),
                newest_ms: self.view().time_ms,
            }];
            self.apply_as(epoch.sequencer, Command::Released { commits })
                .expect("noted");
        }
    }

    /// Some of the members, or none, time out for the sequencer.
    fn reseat(&mut self, epoch: &EpochView) {
        if !self.speaks(epoch.sequencer.node.0) {
            return;
        }
        let mut timed_out: Vec<NodeId> = epoch.replicas.iter().map(|m| m.node).collect();
        self.crowd.random.shuffle(&mut timed_out);
        let most = timed_out.len() as u64 + 1;
        timed_out.truncate(self.below(most) as usize);
        let committed = self.held.entry(epoch.key).or_default().committed;
        let command = Command::Reseat {
            key: epoch.key,
            sequencer: epoch.sequencer,
            timed_out,
            committed: offset(committed),
            durable: Vec::new(),
            unreleased_bytes: 0,
        };
        let outcome = self.apply_as(epoch.sequencer, command);
        let is_fine = matches!(outcome, Ok(_) | Err(Rejected::RetryAfter { .. }));
        assert!(is_fine, "{outcome:?}");
    }

    /// Another voter hears nothing of node `id`, or hears it again.
    fn report(&mut self, id: u64) {
        let voter = 1 + self.below(NODES);
        let state = self.crowd.rig.registry.state().expect("a cluster");
        let votes = state.is_voter(NodeId(voter));
        if voter == id || !votes || !self.speaks(voter) || !self.speaks(id) {
            return;
        }
        self.asked += 1;
        let (target, seq) = (self.crowd.rig.incarnation(id), self.asked);
        let command = match self.below(3) {
            0 => Command::Suspect {
                target,
                seq,
                failed: Paths::HEARTBEAT,
            },
            _ => Command::Unsuspect { target, seq },
        };
        let from = self.crowd.rig.incarnation(voter);
        self.apply_as(from, command).expect("the word of a voter");
    }

    fn step(&mut self) {
        self.speaker();
        self.begin_voters();
        let is_open = |epoch: &EpochView| epoch.phase == Phase::Open;
        let id = 1 + self.below(NODES);
        let node = self.crowd.node(id);
        match self.below(42) {
            0..=4 => {
                let delta_ms = self.crowd.one_of(&[SECOND_MS, 20_000, MINUTE_MS]);
                self.tick(delta_ms);
            }
            5 => (0..6).for_each(|_| self.tick(MINUTE_MS)),
            6..=10 => {
                for shard in &self.view().shards {
                    if let Some(epoch) = shard.current().filter(|_| self.below(2) == 0) {
                        self.write(epoch);
                    }
                }
            }
            11..=13 => {
                if let Some(epoch) = self.some_epoch(is_open) {
                    self.release(&epoch);
                }
            }
            14..=23 => {
                if let Some(epoch) = self.some_epoch(is_unresolved) {
                    self.go_on(epoch.key, false);
                }
            }
            24 | 25 => {
                if let Some(epoch) = self.some_epoch(is_open) {
                    self.reseat(&epoch);
                }
            }
            26 if self.speaks(id) => drop(self.crowd.rig.down(id).expect("down")),
            27..=29 if node.state.is_member() => self.boot(id),
            30 | 31 => self.report(id),
            32..=34 => {
                let by = self.admin();
                let command = self.crowd.ask(by, id);
                drop(self.apply(command));
            }
            35 => {
                let cluster = self.view().cluster.clone();
                let command = match cluster.voters.contains(&node.replica) {
                    true => demote(cluster.elected.0, id),
                    false => promote(cluster.elected.0, &[id]),
                };
                let by = self.admin();
                drop(self.apply(signed(by, command)));
            }
            36 | 37 => self.decide_voters(),
            38 => {
                self.asked += 1;
                let command = Command::Rebind {
                    generation: self.view().active_generation().expect("one"),
                    node: NodeId(id),
                    expect: node.replica,
                    operation: [self.asked as u8; 16],
                    last_boot: Some(self.crowd.rig.incarnation(id)),
                };
                drop(self.apply(command));
            }
            39 => {
                // An operator who does not wait for those that can still
                // answer.
                let is_closing = |epoch: &EpochView| epoch.phase == Phase::Closing;
                let epoch = self.some_epoch(is_closing);
                if let Some(epoch) = epoch.filter(|_| self.below(3) == 0) {
                    self.abandon(&epoch);
                }
            }
            40 => self.lose_one(),
            41 => self.saved = Some(self.crowd.rig.clone()),
            _ => {}
        }
    }

    /// Consensus decides on the voters that somebody asked for. They begin a
    /// while later, and other commands come before that.
    fn decide_voters(&mut self) {
        let change = self.view().cluster.change.clone();
        let Some(change) = change.filter(|change| change.effective.is_none()) else {
            return;
        };
        let rig = &mut self.crowd.rig;
        let slot = rig.registry.next_slot();
        let decided = Decided {
            voters: change.voters,
            from: Slot(slot.0 + LEAD_TIME),
        };
        let applied = rig.registry.apply_decided(slot, Some(&decided), &[]);
        applied.expect("somebody asked for it");
        rig.restored = Registry::from_snapshot(&rig.registry.snapshot()).expect("restores");
    }

    /// An operator declares a record lost that an ended epoch should have.
    fn lose_one(&mut self) {
        let is_ended = |epoch: &EpochView| {
            epoch.stopped && matches!(epoch.phase, Phase::Decided | Phase::Recovered)
        };
        let Some(epoch) = self.some_epoch(is_ended) else {
            return;
        };
        let decision = epoch.decision.as_ref().expect("it has an end");
        let (floor, end) = (epoch.floor.get(), decision.end.get());
        if end <= floor {
            return;
        }
        let at = offset(floor + 1 + self.below(end - floor));
        if decision.losses.iter().any(|loss| loss.contains(at)) {
            return;
        }
        let range = OffsetRange::new(at, at).expect("one");
        let command = Command::ForceEnd {
            request_id: self.request_id(),
            by: self.admin(),
            key: epoch.key,
            expect: ExpectedState {
                phase: epoch.phase,
                version: Some(decision.version),
            },
            range: Some(range),
            reviewed: None,
            gone: self.boots_of(&epoch.may_hold(range)),
            answers: Vec::new(),
            accept_loss: true,
            reason: "no copy is left".to_owned(),
        };
        self.apply(command).expect("all that may hold it are named");
        self.note("a record without a copy");
    }

    /// Some nodes never come back, and the rest goes on in `generation`. If a
    /// state was saved, that is all that is left of the registry. A node that
    /// has started since, or whose store knows of a later slot, is kept out of
    /// the new generation.
    fn lose_nodes(&mut self, generation: u8) {
        self.begin_voters();
        let mut destroyed = BTreeSet::new();
        if let Some(back) = self.saved.take() {
            let (now, then) = (self.view(), back.view());
            let is_ahead = |id: &u64| {
                let boot = |view: &RegistryView| view.nodes[&NodeId(*id)].boot;
                boot(&now) != boot(&then) || self.known.get(id) > Some(&then.applied)
            };
            let ahead: BTreeSet<u64> = (1..=NODES).filter(is_ahead).collect();
            let is_left =
                |id: &u64| !ahead.contains(id) && then.nodes[&NodeId(*id)].state.is_member();
            let is_same = now.active_generation() == then.active_generation();
            if is_same && (1..=NODES).any(|id| is_left(&id)) {
                self.crowd.rig = back;
                self.begin_voters();
                destroyed = ahead;
                self.note("back to an earlier state");
            }
        }
        for _ in 0..self.below(3) {
            let id = 1 + self.below(NODES);
            let is_left = |other: &u64| !destroyed.contains(other) && self.is_member(*other);
            if (1..=NODES).filter(is_left).any(|other| other != id) {
                destroyed.insert(id);
            }
        }
        let is_left = |id: &u64| !destroyed.contains(id) && self.is_member(*id);
        let mut voters: Vec<u64> = (1..=NODES).filter(is_left).collect();
        self.crowd.random.shuffle(&mut voters);
        voters.truncate(1 + self.below(3) as usize);
        if self.view().cluster.change.is_some() {
            self.note("a disaster while voters change");
        }
        self.destroyed.extend(&destroyed);
        let destroyed: Vec<u64> = destroyed.into_iter().collect();
        let plan = Plan {
            generation: GenerationId([generation; 16]),
            ..plan(&voters, &destroyed)
        };
        let last = self.view();
        let ended = last.active_generation();
        let epochs = last.shards.iter().flat_map(|shard| &shard.epochs);
        let of_this = epochs.filter(|epoch| Some(epoch.key.generation) == ended);
        let of_this = of_this.filter(|epoch| epoch.decision.is_none());
        let cut_off = of_this.map(|epoch| (epoch.key, epoch.phase == Phase::Open));
        self.cut_off.extend(cut_off);
        self.crowd.rig = recovered(&self.crowd.rig, &plan).0;
        let view = self.view();
        let epochs = view.shards.iter().flat_map(|shard| &shard.epochs);
        let is_undone = |epoch: &&Arc<EpochView>| {
            let held = self.held.get(&epoch.key);
            let last = held.and_then(|held| Some((held.read.last()?, held.committed)));
            epoch.decision.is_none() && last.is_some_and(|(last, committed)| *last > committed)
        };
        let undone: Vec<GenerationId> = epochs
            .filter(is_undone)
            .map(|epoch| epoch.key.generation)
            .collect();
        for generation in undone {
            self.note(match Some(generation) == ended {
                true => "an end that was read up to is undone",
                false => "an end after a disaster is undone by the next one",
            });
        }
    }

    /// Everybody who is left comes back and does what it can. Then every shard
    /// has to have an open epoch and nothing behind it that waits.
    fn settle(&mut self) {
        let by = self.admin();
        let expect = self.view().cluster.configured;
        let change = SettingsChange {
            replication: Some(1),
            ..short_retention()
        };
        self.apply(signed(by, set_config(expect, change, true)))
            .expect("one copy is enough");
        for id in 1..=NODES {
            let node = self.crowd.node(id);
            if node.state == NodeState::Draining {
                self.apply(signed(by, undrain(id, node.changed)))
                    .expect("back");
            }
            if node.state != NodeState::Removed {
                for change in [weight(1), roles(Roles::ALL)] {
                    let changed = self.crowd.node(id).changed;
                    self.apply(signed(by, update(id, changed, change, true)))
                        .expect("may have seats");
                }
            }
            if node.state.is_member() {
                self.boot(id);
            }
        }
        for _ in 0..12 {
            self.end_all();
            (0..5).for_each(|_| self.tick(MINUTE_MS));
            for shard in &self.view().shards {
                if let Some(epoch) = shard.current() {
                    self.write(epoch);
                    self.release(epoch);
                }
            }
        }
        self.end_all();
        self.tell_copies();
        self.check_records();

        let running = (1..=NODES).filter(|id| self.speaks(*id)).count();
        let view = self.view();
        let waits = view.shards.iter().flat_map(|shard| shard.unresolved());
        let mut waits = waits.peekable();
        if waits.peek().is_some() {
            // An epoch gets as many copies as it had members, or none.
            let too_few =
                |epoch: &EpochView| epoch.phase == Phase::Decided && running < epoch.replicas.len();
            assert!(waits.all(too_few), "no way on: {view:?}");
            return self.note("fewer nodes than members");
        }
        let has_one = |shard: &Arc<ShardView>| shard.current().is_some();
        assert!(view.shards.iter().all(has_one), "nobody writes: {view:?}");
        self.note("all in place");
    }

    /// Nothing holds up the end of one of the epochs that wait for it.
    fn end_one(&mut self) {
        if let Some(epoch) = self.some_epoch(is_unresolved) {
            (0..6).for_each(|_| self.go_on(epoch.key, true));
        }
    }

    fn end_all(&mut self) {
        for shard in &self.view().shards {
            for epoch in shard.unresolved() {
                (0..6).for_each(|_| self.go_on(epoch.key, true));
            }
        }
    }

    /// A member that runs says what it has of epochs that recovered without it.
    fn tell_copies(&mut self) {
        let view = self.view();
        for epoch in view.shards.iter().flat_map(|shard| &shard.epochs) {
            let retained = epoch.retained().unwrap_or_default();
            if epoch.phase != Phase::Recovered || retained.is_empty() {
                continue;
            }
            let held = self.held.get(&epoch.key);
            let members = epoch.replicas.iter().map(|member| member.node.0);
            let news = members.filter(|id| self.speaks(*id)).filter_map(|id| {
                let tail = held?.words.get(&id)?.tail;
                let kept = retained.iter().filter(|range| range.first() <= tail);
                let kept = kept.map(|range| {
                    let last = range.last().min(tail);
                    OffsetRange::new(range.first(), last).expect("not empty")
                });
                let listed = epoch.locations.iter().filter(|copy| copy.node.0 == id);
                let listed: Vec<_> = listed.map(|copy| copy.range).collect();
                let news = without(&kept.collect::<Vec<_>>(), &union(listed));
                (!news.is_empty()).then_some((id, news))
            });
            let news: Vec<(u64, Vec<OffsetRange>)> = news.collect();
            if news.is_empty() {
                continue;
            }
            let receipts: Vec<_> = news.iter().map(|(id, held)| (*id, &held[..])).collect();
            let command = self.crowd.rig.repaired(epoch.key, &receipts);
            self.apply(command).expect("it has them");
            self.note("a copy that nobody knew of");
        }
    }

    /// Whatever was acknowledged or read in an epoch that is still on record is
    /// within its end, or told as lost. This holds also if it was read by an
    /// end that a disaster has undone.
    fn check_records(&self) {
        let view = self.view();
        for epoch in view.shards.iter().flat_map(|shard| &shard.epochs) {
            let (Some(held), Some(decision)) = (self.held.get(&epoch.key), &epoch.decision) else {
                continue;
            };
            let known = (1..=held.committed).chain(held.read.iter().copied());
            for at in known.filter(|at| *at > epoch.floor.get()).map(offset) {
                let is_told = decision.losses.iter().any(|loss| loss.contains(at));
                assert!(at <= decision.end || is_told, "{at:?} of {epoch:?}");
            }
            if epoch.phase != Phase::Recovered {
                continue;
            }
            // A copy that was destroyed in any disaster is none.
            let there = epoch.locations.iter();
            let there = there.filter(|copy| !self.destroyed.contains(&copy.node.0));
            for at in (epoch.floor.get() + 1..=decision.end.get()).map(offset) {
                let is_told = decision.losses.iter().any(|loss| loss.contains(at));
                let is_there = there.clone().any(|copy| copy.range.contains(at));
                assert!(is_there || is_told, "no copy of {at:?} of {epoch:?}");
            }
        }
    }
}

fn is_unresolved(epoch: &EpochView) -> bool {
    !matches!(epoch.phase, Phase::Open | Phase::Recovered)
}

fn short_retention() -> SettingsChange {
    SettingsChange {
        retention_ms: Some(3 * MINUTE_MS),
        ..SettingsChange::default()
    }
}

/// Names the schedule that failed.
struct Seed(u64);

impl Drop for Seed {
    fn drop(&mut self) {
        if std::thread::panicking() {
            eprintln!("AUTOBUS_RANDOM_FROM={} AUTOBUS_RANDOM_RUNS=1", self.0);
        }
    }
}

/// Runs `one` for each seed on a few threads, and prints what they saw.
/// Of the schedules that always run, `all` has to be seen.
fn each_seed(runs: u64, all: &[&str], one: fn(u64) -> BTreeMap<&'static str, u32>) {
    let given = |name| {
        let given = std::env::var(name).ok();
        given.map(|given| given.parse::<u64>().expect("a number"))
    };
    let (from, count) = (given("AUTOBUS_RANDOM_FROM"), given("AUTOBUS_RANDOM_RUNS"));
    let first = from.unwrap_or(1);
    let last = first + count.unwrap_or(runs);
    let batches: Vec<_> = (0..4)
        .map(|batch| {
            std::thread::spawn(move || {
                let mut seen = BTreeMap::new();
                for seed in (first + batch..last).step_by(4) {
                    let _named = Seed(seed);
                    for (what, count) in one(seed) {
                        *seen.entry(what).or_insert(0) += count;
                    }
                }
                seen
            })
        })
        .collect();
    let mut seen = BTreeMap::new();
    for batch in batches {
        for (what, count) in batch.join().expect("every schedule passes") {
            *seen.entry(what).or_insert(0) += count;
        }
    }
    println!("{seen:?}");
    let is_there = |what: &&str| seen.contains_key(*what);
    assert!(from.or(count).is_some() || all.iter().all(is_there));
}

#[test]
fn every_epoch_ends_whatever_was_going_on() {
    let all = [
        "a record without a copy",
        "all in place",
        "an end after a disaster is undone by the next one",
        "an end that was read up to is undone",
        "an end without some members",
        "back to an earlier state",
        "cut off after others had taken over",
        "cut off, and all have crashed",
        "cut off, and nothing is lost",
        "cut off, and only what is proved is kept",
        "given up as a whole",
    ];
    each_seed(24, &all, |seed| {
        let mut stores = Stores::new(seed);
        for next in 0..stores.below(4) as u8 {
            (0..stores.below(220)).for_each(|_| stores.step());
            if stores.below(2) == 0 {
                // A copy is often not much older than the disaster.
                stores.saved = Some(stores.crowd.rig.clone());
                (0..stores.below(60)).for_each(|_| stores.end_one());
                (0..stores.below(20)).for_each(|_| stores.step());
            }
            stores.lose_nodes(0x22 + next);
        }
        (0..stores.below(250)).for_each(|_| stores.step());
        stores.settle();
        stores.seen
    });
}

/// A cluster is set back to an earlier state, and both branches go on. If a
/// node has started on the older one, the other one does not come from it.
#[test]
fn two_branches_are_told_apart_once_a_node_has_started() {
    each_seed(48, &["the common state", "told apart"], |seed| {
        let mut one = Stores::new(seed);
        (0..one.below(150)).for_each(|_| one.step());
        if one.below(4) == 0 {
            one.lose_nodes(0x22);
            (0..one.below(60)).for_each(|_| one.step());
        }
        let parted = one.view().applied;
        let mut other = one.clone();
        other.crowd.random = Random::new(!seed);
        for (stores, generation) in [(&mut one, 0x33), (&mut other, 0x44)] {
            (0..stores.below(40)).for_each(|_| stores.step());
            if stores.below(3) == 0 {
                stores.saved = None;
                stores.lose_nodes(generation);
                (0..stores.below(40)).for_each(|_| stores.step());
            }
        }
        let mut both = [one, other].map(|stores| stores.crowd.rig);
        both.sort_by_key(Rig::applied);
        let [older, newer] = both;
        let told = newer.registry.comes_from(&older.registry);
        let (was, is) = (older.view(), newer.view());
        let has_started = was
            .nodes
            .iter()
            .any(|(id, node)| node.boot > Some(parted) && is.nodes[id].state != NodeState::Removed);
        // One that was recovered in the slot of the parting is another state.
        let is_common =
            was.applied == parted && is.cluster.generations.starts_with(&was.cluster.generations);
        let what = match told {
            Ok(()) if has_started => panic!("{seed}: parted at {parted}, not told: {was:?}"),
            Ok(()) if is_common => "the common state",
            Ok(()) => "not told apart, and nobody has started",
            Err(why) if is_common => panic!("{seed}: parted at {parted}, refused: {why:?}"),
            Err(_) => "told apart",
        };
        BTreeMap::from([(what, 1)])
    });
}
