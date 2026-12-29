//! Random schedules in which the nodes hold records as well, and say of them
//! what is true. Epochs end in every way that there is, voters change while
//! that goes on, and after a disaster the cluster goes on from an older state
//! than the one that was lost. One of the nodes can come back with a copy of
//! its disk from before. In the end no shard may be left without a way on, and
//! nothing that was acknowledged may be missing without a word.
//!
//! Records go bad on the disks at any time, and a store finds that later. The
//! nodes say what they lack, and what they say comes late, twice or in another
//! order. Whoever is taken to surely have a record must have had it when it
//! looked last.

use std::ops::Range;

use autobus_core::id::Paths;
use autobus_core::range::{joined, union, without};
use autobus_core::registry::{
    ExpectedState, Lacks, MAX_LACKS, MemberEvidence, Release, StopEvidence,
};

use super::super::lacks::without_words;
use super::super::model::{Clean, clean_end};
use super::*;
use crate::view::epoch_view;
use crate::voters::{Decided, LEAD_TIME};

/// What the stores hold of an epoch.
#[derive(Clone, Debug, Default)]
struct Held {
    /// How far each member has it, without a hole.
    tails: BTreeMap<u64, u64>,
    /// How far it was acknowledged. Every member has that.
    committed: u64,
    /// The members that were cut off in the middle of it.
    dirty: BTreeSet<u64>,
    /// What members said when they closed it. That is final.
    words: BTreeMap<u64, TailReport>,
    /// What nodes copied from others once it had an end.
    repaired: BTreeMap<u64, Vec<OffsetRange>>,
    /// The records that went bad on the disk of a node, by node and offset,
    /// and the moment in which its store found that.
    bad: BTreeMap<(u64, u64), Option<u64>>,
    /// What the store of a node ever found bad. A member does not tell of it any
    /// more when the epoch is closed, even if it has a copy again.
    holes: BTreeSet<(u64, u64)>,
    /// How far each member once had it, whatever its disk is now.
    synced: BTreeMap<u64, u64>,
    /// The floor that a copy of a disk still has it with.
    floors: BTreeMap<u64, u64>,
    /// What was on the disk of a node, by node and offset, and is not on the
    /// copy that it started with.
    taken: BTreeSet<(u64, u64)>,
    /// What consumers can have got once it had an end and its copies. That
    /// can be more than was acknowledged.
    read: BTreeSet<u64>,
}

impl Held {
    /// Whether the record at `at` is on the disk of node `id`, be it good or
    /// bad by now.
    fn is_on(&self, id: u64, at: Offset) -> bool {
        let is_stored = self.tails.get(&id).is_some_and(|tail| at.get() <= *tail);
        let copied = self.repaired.get(&id).into_iter().flatten();
        is_stored || copied.into_iter().any(|range| range.contains(at))
    }

    /// Whether node `id` can read the record at `at`.
    fn is_good(&self, id: u64, at: Offset) -> bool {
        self.is_on(id, at) && !self.bad.contains_key(&(id, at.get()))
    }

    /// What is on the disk of node `id`.
    fn on_disk(&self, id: u64) -> Vec<OffsetRange> {
        let tail = self.tails.get(&id).map_or(0, |tail| *tail);
        let stored = OffsetRange::after(Offset::ZERO, offset(tail));
        let copied = self.repaired.get(&id).into_iter().flatten().copied();
        union(stored.into_iter().chain(copied).collect())
    }

    /// What of `ranges` is not there, as far as the store of node `id` knows,
    /// and what else it found.
    fn lacks(&self, id: u64, ranges: &[OffsetRange]) -> Vec<OffsetRange> {
        let is_missing = |at: &Offset| {
            let found = self.bad.get(&(id, at.get())).copied().flatten();
            found.is_some() || !self.is_on(id, *at)
        };
        let missing = offsets(ranges).filter(is_missing);
        let own = self.bad.range((id, 0)..(id + 1, 0));
        let found = own.filter(|(_, found)| found.is_some());
        let found = found.map(|((_, at), _)| offset(*at));
        union(missing.chain(found).map(one).collect())
    }

    /// `word` of node `id` without what is gone from its disk since.
    fn without_holes(&self, id: u64, word: &TailReport) -> TailReport {
        let holes = self.holes.range((id, 0)..(id + 1, 0));
        let holes: Vec<_> = holes.map(|(_, at)| one(offset(*at))).collect();
        let left = without(&word.held(), &holes);
        if left == word.held() {
            return word.clone();
        }
        let is_first = |range: &&OffsetRange| Some(range.first()) == word.floor.next();
        let tail = left.first().filter(is_first).map(|range| range.last());
        let (tail, beyond) = (tail.unwrap_or(word.floor), left.into_iter());
        let beyond: Vec<_> = beyond.filter(|range| range.first() > tail).collect();
        let gone = without(&word.held(), &beyond).into_iter();
        let gone = gone.filter(|range| range.first() > tail);
        let mut gone: Vec<_> = gone.chain(word.unavailable.clone()).collect();
        gone.sort_unstable();
        TailReport {
            clean: false,
            tail,
            beyond,
            unavailable: union(gone),
            retained_bytes: 100 * (tail.get() - word.floor.get()),
            ..word.clone()
        }
    }
}

fn one(at: Offset) -> OffsetRange {
    OffsetRange::new(at, at).expect("one")
}

fn offsets(ranges: &[OffsetRange]) -> impl Iterator<Item = Offset> {
    let all = ranges.iter().flat_map(|r| r.first().get()..=r.last().get());
    all.map(offset)
}

/// What was on the disk of `node` when somebody copied it.
#[derive(Clone)]
struct DiskCopy {
    node: u64,
    /// The process that used the disk. A copy that is older than the last one
    /// to start gets no boot.
    boot: Option<Slot>,
    epochs: BTreeMap<EpochKey, OnCopy>,
    known: Option<Slot>,
}

#[derive(Clone)]
struct OnCopy {
    tail: u64,
    floor: u64,
    /// Whether the epoch had not been quiet for long enough to say on the disk
    /// that all of it is there.
    is_dirty: bool,
    word: Option<TailReport>,
    repaired: Vec<OffsetRange>,
    bad: Vec<u64>,
    holes: Vec<u64>,
}

/// What a node said that it lacks, on its way to the registry.
#[derive(Clone)]
struct Letter {
    from: Incarnation,
    command: Command,
    /// The moment in which it looked at its disk.
    made: u64,
}

/// The moments in which a node looked last, by the words that count.
#[derive(Clone, Default)]
struct Looked {
    /// At everything that was on record for it.
    whole: Option<u64>,
    /// At some epochs.
    epochs: BTreeMap<EpochKey, u64>,
}

/// What the registry was told of an epoch by its members.
#[derive(Clone, Default)]
struct Told {
    /// What the latest boot of each node said that spoke.
    words: BTreeMap<u64, (Slot, TailReport)>,
    /// The most that a node ever had, by its words and by its sequencer's.
    most: BTreeMap<u64, u64>,
    /// The highest commit that any of them knew of.
    committed: Offset,
}

type AllTold = BTreeMap<EpochKey, Told>;

impl Told {
    fn hear(&mut self, answer: &SealAnswer) {
        let Some(word) = &answer.tail else { return };
        let id = answer.fence.member.node.0;
        let boot = answer.fence.answered_by.boot_slot;
        let most = self.most.entry(id).or_default();
        *most = word.tail.get().max(*most);
        self.committed = self.committed.max(word.committed);
        // In one boot a store can only find more that is gone.
        let has_less = |known: &TailReport| {
            let (known, said) = (known.held(), word.held());
            known != said && without(&said, &known).is_empty()
        };
        let is_latest = self.words.get(&id).is_none_or(|(latest, known)| {
            let is_later = !word.clean && (known.clean || has_less(known));
            boot > *latest || boot == *latest && is_later
        });
        if is_latest {
            self.words.insert(id, (boot, word.clone()));
        }
    }
}

#[derive(Clone)]
struct Stores {
    crowd: Crowd,
    held: BTreeMap<EpochKey, Held>,
    told: AllTold,
    copy: Option<DiskCopy>,
    /// The node that has come back with a copy. There is one at most: of two
    /// nobody could tell what is missing.
    replaced: Option<u64>,
    /// The latest slot that the store of a node knows of: it closed an epoch
    /// then, or has records of one that began or ended there.
    known: BTreeMap<u64, Slot>,
    /// The state that somebody still has when the others are lost.
    saved: Option<(Rig, AllTold)>,
    /// The epochs that a disaster cut off, and whether they were open by the
    /// state that the next generation began with.
    cut_off: BTreeMap<EpochKey, bool>,
    /// The nodes that were destroyed in any disaster.
    destroyed: BTreeSet<u64>,
    /// Numbers what happens to the disks and who looks at them.
    moment: u64,
    /// What nodes said that they lack and is still on its way, or comes again.
    letters: Vec<Letter>,
    looked: BTreeMap<u64, Looked>,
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
            told: BTreeMap::new(),
            copy: None,
            replaced: None,
            known: BTreeMap::new(),
            saved: None,
            cut_off: BTreeMap::new(),
            destroyed: BTreeSet::new(),
            moment: 0,
            letters: Vec::new(),
            looked: BTreeMap::new(),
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
        self.look_anew(id);
    }

    /// A process of node `id` has just begun. It reads the whole disk.
    fn look_anew(&mut self, id: u64) {
        self.looked.remove(&id);
        self.find(id);
    }

    /// The store of node `id` finds all that went bad.
    fn find(&mut self, id: u64) {
        self.moment += 1;
        for held in self.held.values_mut() {
            for ((_, at), found) in held.bad.range_mut((id, 0)..(id + 1, 0)) {
                if found.is_none() {
                    *found = Some(self.moment);
                    held.holes.insert((id, *at));
                }
            }
        }
    }

    /// A record goes bad on one of the disks. Often nobody finds it before the
    /// next start.
    fn damage(&mut self) {
        // One that is about to end matters most.
        let any = |_: &EpochView| true;
        let ending = self.some_epoch(is_unresolved);
        let ending = ending.filter(|_| self.below(2) == 0);
        let Some(epoch) = ending.or_else(|| self.some_epoch(any)) else {
            return;
        };
        let id = 1 + self.below(NODES);
        let Some(held) = self.held.get(&epoch.key) else {
            return;
        };
        let most = held.synced.values().max().copied().unwrap_or(0);
        let good = (epoch.floor.get() + 1..=most).filter(|at| held.is_good(id, offset(*at)));
        let good: Vec<u64> = good.collect();
        if good.is_empty() {
            return;
        }
        let at = self.crowd.one_of(&good);
        let held = self.held.entry(epoch.key).or_default();
        held.bad.insert((id, at), None);
        self.note("a record went bad");
        if self.below(3) > 0 && self.speaks(id) {
            self.find(id);
        }
    }

    /// What node `id` has to say of what it lacks, by what is on record now.
    fn lacks(&self, id: u64) -> Vec<Lacks> {
        let (view, node) = (self.view(), NodeId(id));
        let epochs = view.shards.iter().flat_map(|shard| &shard.epochs);
        let words = epochs.filter_map(|epoch| {
            let ranges = epoch.on_record(node);
            let held = self.held.get(&epoch.key);
            let lacks = held.map_or_else(|| ranges.clone(), |held| held.lacks(id, &ranges));
            let ranges = joined(epoch.kept(lacks), MAX_LACKS);
            (ranges != epoch.lacks(node)).then_some(Lacks {
                key: epoch.key,
                ranges,
                seen: epoch.lacks_said(node),
            })
        });
        words.collect()
    }

    /// Node `id` compares, and says all that there is to say or a part of it.
    fn compare(&mut self, id: u64, is_whole: bool) -> Letter {
        self.moment += 1;
        let mut epochs = self.lacks(id);
        if !is_whole {
            self.crowd.random.shuffle(&mut epochs);
            epochs.truncate(1 + epochs.len() / 2);
        }
        let from = self.crowd.rig.incarnation(id);
        Letter {
            from,
            command: Command::Compared {
                holder: from,
                epochs,
                whole: is_whole.then(|| self.crowd.rig.applied()),
            },
            made: self.moment,
        }
    }

    /// What a node said gets there. It changes nothing but what the node lacks
    /// and whether it has compared.
    fn deliver(&mut self, letter: &Letter) {
        let Command::Compared { epochs, whole, .. } = &letter.command else {
            unreachable!("nothing else is a letter")
        };
        let node = letter.from.node;
        self.begin_voters();
        let before = self.view();
        let was = without_words(&self.crowd.rig.registry);
        let command = letter.command.clone();
        let outcome = self.crowd.rig.apply(Some(letter.from), command);
        let slot = self.crowd.rig.applied();
        match outcome {
            Ok(Applied::Compared) => {}
            Err(Rejected::StaleIncarnation { .. }) => {
                return self.note("a word of a process that is over");
            }
            Err(Rejected::NotPermitted) => return self.note("a word that nobody hears"),
            other => panic!("{other:?} of {:?}", letter.command),
        }
        let is = without_words(&self.crowd.rig.registry);
        assert!(is == was, "{:?} changed more", letter.command);
        let after = self.view();
        let looked = self.looked.entry(node.0).or_default();
        let mut is_late = false;
        for said in epochs {
            match after.epoch(said.key) {
                Some(epoch) if epoch.lacks_said(node) == slot => {
                    looked.epochs.insert(said.key, letter.made);
                }
                Some(_) => is_late = true,
                None => {}
            }
        }
        let is_new = !before.nodes[&node].compared && after.nodes[&node].compared;
        if is_new {
            assert!(whole.is_some() && !is_late, "{:?}", letter.command);
            looked.whole = Some(letter.made);
        }
        let is_waiting = whole.is_some() && !after.nodes[&node].compared;
        for (is_there, what) in [
            (is_late, "a word that came late"),
            (is_new, "a node that has compared"),
            (is_waiting, "a comparison that came late"),
        ] {
            if is_there {
                self.note(what);
            }
        }
    }

    /// Whoever counts as surely having a record had it when it looked last.
    fn check_sure(&mut self) {
        let state = self.crowd.rig.registry.state().expect("a cluster");
        let (mut sure_ones, mut excused) = (0, 0);
        for (node, _) in state.nodes.iter().filter(|(_, n)| n.up && n.has_compared()) {
            let boot = state.incarnation(*node).expect("it runs");
            let looked = self.looked.get(&node.0);
            for epoch in state.shards.iter().flat_map(|shard| &shard.epochs) {
                let view = epoch_view(epoch);
                let mut sure = epoch.sure_copies(&view, boot);
                let held = self.held.get(&epoch.key);
                if view.decision.is_none() {
                    // What was not acknowledged need not be there.
                    let most = held.map_or(0, |held| held.committed);
                    let rest = OffsetRange::after(offset(most), Offset::MAX);
                    sure = without(&sure, &Vec::from_iter(rest));
                }
                let last = looked.and_then(|looked| {
                    let of_this = looked.epochs.get(&epoch.key).copied();
                    of_this.max(looked.whole)
                });
                for at in offsets(&sure) {
                    let held = held.expect("somebody has it");
                    let found = held.bad.get(&(node.0, at.get())).copied().flatten();
                    let is_fine = held.is_on(node.0, at) && (found.is_none() || found > last);
                    assert!(is_fine, "{node} has no {at:?} of {view:?}: {held:?}");
                    excused += u32::from(found.is_some());
                    sure_ones += 1;
                }
            }
        }
        for (count, what) in [
            (sure_ones, "a copy that is surely there"),
            (excused, "a copy that went bad since"),
        ] {
            if count > 0 {
                *self.seen.entry(what).or_default() += count;
            }
        }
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
                let word = held.without_holes(*id, word);
                let last = held.words.insert(*id, word.clone());
                if last.is_some_and(|last| last != word) {
                    self.note("damage that was found after a word");
                }
                words.push((*id, word));
                continue;
            }
            // A copy need not have heard yet of what was trimmed since.
            let behind = held
                .floors
                .get(id)
                .filter(|_| self.crowd.random.below(2) == 0);
            let floor = behind.copied().unwrap_or(floor);
            let tail = held.tails.get(id).copied().unwrap_or(0).max(floor);
            // It need not have heard of all that was acknowledged.
            let known = held.committed.min(tail);
            let committed = self.crowd.random.below(known + 1).max(floor);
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
            let word = held.without_holes(*id, &word);
            held.words.insert(*id, word.clone());
            words.push((*id, word));
            let now = self.crowd.rig.applied();
            self.learn(*id, now);
        }
        self.crowd.rig.answers(key, &words)
    }

    /// The registry has applied what `answers` say.
    fn tell(&mut self, answers: &[SealAnswer]) {
        for answer in answers {
            let told = self.told.entry(answer.fence.key).or_default();
            told.hear(answer);
        }
    }

    /// The members of `epoch` that `told` has a word of, but for those that
    /// are `gone`, each with whether that is the process of the member.
    fn words<'a>(
        epoch: &EpochView,
        told: &'a Told,
        gone: &BTreeSet<NodeId>,
    ) -> Vec<(bool, u64, &'a TailReport)> {
        let left = epoch.replicas.iter().filter(|m| !gone.contains(&m.node));
        let words = left.filter_map(|member| {
            let (by, word) = told.words.get(&member.node.0)?;
            Some((*by == member.boot_slot, member.node.0, word))
        });
        words.collect()
    }

    /// Those that are clean, by what the registry knew of `epoch`.
    fn clean(epoch: &EpochView, told: &Told, words: &[(bool, u64, &TailReport)]) -> Vec<Clean> {
        let clean = words.iter().filter(|(_, _, word)| word.clean);
        let clean = clean.map(|(is_own, id, word)| {
            let tail = word.tail.get();
            let at = epoch.replicas.iter().position(|m| m.node.0 == *id);
            let durable = epoch.durable[at.expect("a member")].get();
            let all = epoch.committed_prefix.max(epoch.floor).max(told.committed);
            Clean {
                is_own: *is_own,
                tail,
                is_copy: !is_own && tail < all.get().max(durable).max(told.most[id]),
            }
        });
        clean.collect()
    }

    /// Somebody copies the disk of node `id`, which runs on.
    fn copy_disk(&mut self, id: u64) {
        if !self.speaks(id) || self.replaced.is_some_and(|node| node != id) {
            return;
        }
        let view = self.view();
        let random = &mut self.crowd.random;
        let known = self.held.iter().filter(|(_, held)| {
            held.tails.contains_key(&id)
                || held.words.contains_key(&id)
                || held.repaired.contains_key(&id)
        });
        let epochs = known.map(|(key, held)| {
            let tail = held.tails.get(&id).copied().unwrap_or(0);
            // Without a record there is nothing on the disk to say it of.
            let was_busy = tail > 0 && random.below(2) == 0;
            let on_copy = OnCopy {
                tail,
                floor: view.epoch(*key).map_or(0, |epoch| epoch.floor.get()),
                is_dirty: held.dirty.contains(&id) || was_busy,
                word: held.words.get(&id).cloned(),
                repaired: held.repaired.get(&id).cloned().unwrap_or_default(),
                bad: of_node(held.bad.keys(), id),
                holes: of_node(held.holes.iter(), id),
            };
            (*key, on_copy)
        });
        self.copy = Some(DiskCopy {
            node: id,
            boot: view.nodes[&NodeId(id)].boot,
            epochs: epochs.collect(),
            known: self.known.get(&id).copied(),
        });
    }

    /// The node that was copied starts on the copy. Of what came after it
    /// nothing is on its disk, and nothing says so.
    fn start_on_copy(&mut self) {
        let Some(copy) = self.copy.take() else { return };
        let id = copy.node;
        if self.crowd.node(id).boot != copy.boot || !self.is_member(id) {
            return self.note("a copy from before the last start");
        }
        let mut epochs = copy.epochs;
        for (key, held) in &mut self.held {
            let was = epochs.remove(key);
            let is_known = held.tails.contains_key(&id) || held.words.contains_key(&id);
            if was.is_none() && !is_known && !held.repaired.contains_key(&id) {
                continue;
            }
            let was = was.unwrap_or(OnCopy {
                tail: 0,
                floor: 0,
                is_dirty: false,
                word: None,
                repaired: Vec::new(),
                bad: Vec::new(),
                holes: Vec::new(),
            });
            let before = held.on_disk(id);
            held.bad.retain(|(node, _), _| *node != id);
            held.bad.extend(was.bad.iter().map(|at| ((id, *at), None)));
            held.holes.retain(|(node, _)| *node != id);
            held.holes.extend(was.holes.iter().map(|at| (id, *at)));
            held.tails.insert(id, was.tail);
            held.floors.insert(id, was.floor);
            held.repaired.insert(id, was.repaired);
            let taken = without(&before, &held.on_disk(id));
            held.taken.extend(offsets(&taken).map(|at| (id, at.get())));
            match was.is_dirty {
                true => held.dirty.insert(id),
                false => held.dirty.remove(&id),
            };
            match was.word {
                Some(word) => drop(held.words.insert(id, word)),
                None => drop(held.words.remove(&id)),
            }
        }
        match copy.known {
            Some(slot) => drop(self.known.insert(id, slot)),
            None => drop(self.known.remove(&id)),
        }
        self.replaced = Some(id);
        self.begin_voters();
        self.crowd.rig.boot(id);
        self.look_anew(id);
        self.note("a node on a copy of its disk");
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
        // Whoever has to start for that does so before somebody looks at what
        // there is.
        self.speaker();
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
            Phase::Decided => self.repair(&epoch, all),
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
            let mut told = self.told.get(&key).cloned().unwrap_or_default();
            answers.iter().for_each(|answer| told.hear(answer));
            let words = Self::words(epoch, &told, &BTreeSet::new());
            let end = clean_end(&Self::clean(epoch, &told, &words), epoch.replicas.len());
            // Nobody copies anything after it, so all of them need to have it.
            let is_there = |end: u64| {
                let mut tails = answers.iter().filter_map(|answer| answer.tail.as_ref());
                tails.all(|tail| tail.tail.get() >= end)
            };
            let outcome = self.apply(Command::SealClean {
                key,
                answers: answers.clone(),
                commits: Vec::new(),
            });
            if end.is_some_and(is_there) {
                assert!(outcome.is_ok(), "{outcome:?} of {epoch:?}");
                self.tell(&answers);
                return self.check_end(epoch, &BTreeSet::new());
            }
            let is_refused = matches!(outcome, Err(Rejected::IncompleteEvidence { .. }));
            assert!(is_refused, "{outcome:?} of {epoch:?}");
            self.note("a clean handoff that needs a copy");
        }
        // Without all of the members it cannot be forced before it is fenced.
        let is_first = epoch.phase == Phase::Closing && some.len() < epoch.replicas.len();
        if (all && is_first) || (!all && self.below(2) == 0) {
            let command = Command::Fenced {
                key,
                answers: answers.clone(),
            };
            self.apply(command).expect("what they say is true");
            return self.tell(&answers);
        }
        let outcome = self.apply(Command::Decided {
            key,
            answers: answers.clone(),
            commits: Vec::new(),
            durable: Vec::new(),
        });
        match outcome {
            Ok(_) => {
                self.tell(&answers);
                self.check_end(epoch, &BTreeSet::new());
            }
            Err(Rejected::IncompleteEvidence { .. }) => {}
            Err(_) => panic!("{outcome:?} of {epoch:?}"),
        }
    }

    /// An epoch ends where its members say that they have all of it, or with
    /// all that any of them has. The rest is told as lost then.
    ///
    /// One that a disaster cut off ends like that if it was open and all of its
    /// members are left, as nobody has ended it before then. Otherwise somebody
    /// can have, and what follows the end is told as lost. `before` is what was
    /// on record of it before then: what is behind the end is not any more.
    fn check_end(&mut self, before: &EpochView, gone: &BTreeSet<NodeId>) {
        let key = before.key;
        let epoch = self.crowd.rig.epoch(key);
        let decision = epoch.decision.as_ref().expect("it has just got one");
        let (end, floor) = (decision.end.get(), epoch.floor.get());
        let is_told = |at: u64| {
            let mut losses = decision.losses.iter();
            losses.any(|loss| loss.contains(offset(at)))
        };
        let (is_open_end, is_lossless) = (is_told(end + 1), decision.losses.is_empty());
        let mut gone = gone.clone();
        gone.extend(self.destroyed.iter().copied().map(NodeId));
        let told = self.told.get(&key).cloned().unwrap_or_default();
        let words = Self::words(&epoch, &told, &gone);
        let members = epoch.replicas.len();
        let is_whole = words.len() == members;
        let clean = Self::clean(before, &told, &words);
        let by_clean = clean_end(&clean, members).map(|end| end.max(floor));
        let last = |word: &TailReport| word.held().last().map_or(0, |range| range.last().get());
        let highest = words.iter().map(|(.., word)| last(word)).max();
        let highest = highest.unwrap_or(0).max(floor);
        // Whatever somebody still has is not told as lost, and what nobody has
        // only if none is clean.
        let anywhere = union(words.iter().flat_map(|(.., word)| word.held()).collect());
        for at in floor + 1..=end {
            let is_held = anywhere.iter().any(|range| range.contains(offset(at)));
            assert!(!is_told(at) || !is_held, "{at} is told as lost: {epoch:?}");
            assert!(
                is_told(at) || is_held || by_clean.is_some(),
                "{at} of {epoch:?}"
            );
        }
        let committed = self.held.get(&key).map_or(0, |held| held.committed);
        let committed = committed.max(floor);
        let is_copy = |word: &&Clean| !word.is_own && word.tail < committed;
        if let Some(copy) = clean.iter().find(is_copy) {
            self.note(match copy.is_copy {
                true => "a clean copy that is known as one",
                false => "a clean copy that nobody knows of",
            });
        }
        let was_open = self.cut_off.get(&key).copied();
        let is_like_any = was_open.is_none_or(|was_open| was_open && is_whole);
        let what = match by_clean {
            Some(by_clean) if is_like_any => {
                assert!(end == by_clean && is_lossless, "{by_clean} of {epoch:?}");
                match was_open {
                    Some(_) => "cut off, and nothing is lost",
                    None => "nothing is lost",
                }
            }
            None if is_like_any => {
                assert!(end == highest && is_open_end, "{highest} of {epoch:?}");
                match was_open {
                    Some(_) => "cut off, and all have crashed",
                    None => "all have crashed",
                }
            }
            _ => {
                let lowest = clean.iter().map(|word| word.tail.max(floor)).min();
                let lowest = lowest.filter(|_| clean.len() == members);
                if let Some(lowest) = lowest.filter(|lowest| *lowest >= committed) {
                    assert!(end == lowest && is_open_end, "{lowest} of {epoch:?}");
                    "cut off after others had taken over"
                } else {
                    let is_fine = end <= committed && is_open_end;
                    assert!(is_fine, "{committed} of {epoch:?}");
                    "cut off, and only what is proved is kept"
                }
            }
        };
        self.note(what);
        // Of an epoch with one member nobody else can say what is missing.
        let is_alone = members == 1 && self.replaced == Some(epoch.replicas[0].node.0);
        let missing = (floor + 1..=committed).find(|at| *at > end && !is_told(*at));
        match missing {
            Some(_) if is_alone => self.note("a copy of the only one"),
            Some(at) => panic!(
                "nobody tells of {at}: {:?} of {epoch:?}",
                self.held.get(&key)
            ),
            None => {}
        }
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
            answers: answers.clone(),
            accept_loss: true,
            reason: "gone".to_owned(),
        };
        self.apply(command).expect("as it was shown");
        self.tell(&answers);
        self.check_end(epoch, &gone);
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
    fn repair(&mut self, epoch: &EpochView, all: bool) {
        let state = self.crowd.rig.registry.state().expect("a cluster");
        let shard = &state.shards[epoch.key.shard.0 as usize];
        let decided_at = epoch.decision.as_ref().expect("it has an end").decided_at;
        let missing = shard.epochs[shard.position(epoch.key).expect("kept")].repair();
        let mut current: Vec<u64> = (1..=NODES).filter(|id| self.speaks(*id)).collect();
        if !missing.is_empty() && current.len() < epoch.replicas.len() {
            return;
        }
        let held = self.held.entry(epoch.key).or_default();
        let is_there = |at: Offset| current.iter().any(|id| held.is_good(*id, at));
        let ranges = missing.iter();
        let mut records = ranges.flat_map(|range| range.first().get()..=range.last().get());
        if let Some(at) = records.find(|at| !is_there(offset(*at))) {
            // The one that had it is out, or its disk is a copy by now.
            if all || self.below(4) == 0 {
                self.lose(epoch, offset(at));
                self.note("a record that nobody can copy");
            }
            return;
        }
        self.crowd.random.shuffle(&mut current);
        current.truncate(epoch.replicas.len());
        let mut receipts: Vec<_> = current.iter().map(|id| (*id, &missing[..])).collect();
        receipts.retain(|(_, ranges)| !ranges.is_empty());
        let command = self.crowd.rig.recovered(epoch.key, &receipts);
        let holders: Vec<u64> = receipts.iter().map(|(id, _)| *id).collect();
        self.apply(command).expect("copied");
        let held = self.held.entry(epoch.key).or_default();
        for id in &holders {
            let copied = held.repaired.entry(*id).or_default();
            copied.extend(&missing);
            for at in offsets(&missing) {
                held.bad.remove(&(*id, at.get()));
            }
        }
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
            let tail = held.tails.entry(member.node.0).or_default();
            *tail += more;
            held.synced.insert(member.node.0, *tail);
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

    /// The sequencer says how far some members once had it, which can be more
    /// than they have now. Often some of them have started again since.
    fn advance(&mut self) {
        let view = self.view();
        let is_over = |member: &Incarnation| {
            let known = view.nodes.get(&member.node);
            known.is_some_and(|node| node.boot != Some(member.boot_slot))
        };
        let has_older = |epoch: &EpochView| epoch.replicas.iter().any(is_over);
        let older = self.some_epoch(|epoch| is_unresolved(epoch) && has_older(epoch));
        let Some(epoch) = older.or_else(|| self.some_epoch(is_unresolved)) else {
            return;
        };
        let held = self.held.entry(epoch.key).or_default().clone();
        let mut durable = Vec::new();
        for member in &epoch.replicas {
            let id = member.node.0;
            let synced = held.synced.get(&id).copied().unwrap_or(0);
            // What is on record of the member itself says how much that was.
            let known = epoch.evidence_of(member.node);
            let own = known.filter(|known| known.reported_by == Some(member.boot_slot));
            let own = own.and_then(|MemberEvidence { tail, .. }| tail.as_ref());
            let most = own.map_or(synced, |own| synced.min(own.tail.get()));
            if self.below(3) > 0 {
                let through = self.below(most + 1);
                durable.push(self.crowd.rig.durable(epoch.key, id, through));
            }
        }
        let is_shut_out = |member: &Incarnation| {
            let state = self.crowd.rig.registry.state().expect("a cluster");
            state.is_shut_out(*member)
        };
        durable.retain(|report| !is_shut_out(&report.member.replica));
        let before = self.view();
        let command = Command::AdvanceProven {
            key: epoch.key,
            commits: Vec::new(),
            durable: durable.clone(),
        };
        self.apply(command).expect("they had it");
        let told = self.told.entry(epoch.key).or_default();
        for report in &durable {
            let most = told.most.entry(report.member.replica.node.0).or_default();
            *most = report.through.get().max(*most);
        }
        let after = self.view();
        let mut nodes = before.nodes.iter();
        if nodes.any(|(id, node)| node.compared && !after.nodes[id].compared) {
            self.note("an older process had more");
        }
    }

    /// A node copies again what it lacks of an epoch that is recovered, if
    /// somebody can still read it.
    fn mend(&mut self) {
        let view = self.view();
        let epochs = view.shards.iter().flat_map(|shard| &shard.epochs);
        let ended = epochs.filter(|epoch| epoch.phase == Phase::Recovered);
        let lacking = ended.flat_map(|epoch| {
            let nodes = epoch.lacking.iter().map(|said| said.node.0);
            let nodes = nodes.filter(|id| self.speaks(*id) && !epoch.lacks(NodeId(*id)).is_empty());
            nodes.map(|id| (id, epoch.clone()))
        });
        let lacking: Vec<_> = lacking.collect();
        if lacking.is_empty() {
            return;
        }
        let (id, epoch) = self.crowd.one_of(&lacking);
        let lacks = epoch.kept(epoch.lacks(NodeId(id)).to_vec());
        let others: Vec<u64> = (1..=NODES).filter(|other| self.speaks(*other)).collect();
        let held = self.held.entry(epoch.key).or_default();
        let mut mended = Vec::new();
        for at in offsets(&lacks) {
            if others.iter().any(|other| held.is_good(*other, at)) {
                held.bad.remove(&(id, at.get()));
                mended.push(one(at));
            }
        }
        if !mended.is_empty() {
            held.repaired.entry(id).or_default().extend(&mended);
            let command = self.crowd.rig.repaired(epoch.key, &[(id, &union(mended))]);
            self.apply(command).expect("it has them");
            self.note("a copy in place of a bad one");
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
        match self.below(60) {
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
            41 => self.save(),
            42 => self.copy_disk(id),
            43 => self.start_on_copy(),
            44..=46 => self.damage(),
            47 if self.speaks(id) => self.find(id),
            48..=52 if self.speaks(id) => {
                let is_whole = self.below(4) > 0;
                let letter = self.compare(id, is_whole);
                if self.below(2) == 0 {
                    self.deliver(&letter);
                }
                // It is still on its way then, or comes again, and more can
                // happen meanwhile.
                if self.below(2) == 0 {
                    if self.below(3) == 0 {
                        self.advance();
                        self.deliver(&letter);
                    }
                    self.letters.push(letter);
                }
            }
            53..=55 if !self.letters.is_empty() => {
                let which = self.below(self.letters.len() as u64) as usize;
                let letter = self.letters.swap_remove(which);
                self.deliver(&letter);
                if self.below(4) == 0 {
                    self.letters.push(letter);
                }
            }
            56 => self.advance(),
            57..=59 => self.mend(),
            _ => {}
        }
        self.check_sure();
    }

    fn save(&mut self) {
        self.saved = Some((self.crowd.rig.clone(), self.told.clone()));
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
        if !decision.losses.iter().any(|loss| loss.contains(at)) {
            self.lose(&epoch, at);
            self.note("a record without a copy");
        }
    }

    /// An operator names all that may hold the record at `at` as gone.
    fn lose(&mut self, epoch: &EpochView, at: Offset) {
        let decision = epoch.decision.as_ref().expect("it has an end");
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
    }

    /// An operator takes a node out for good, once others have what it has.
    fn retire(&mut self) {
        let view = self.view();
        let is_free = |id: &u64| {
            let replica = view.nodes[&NodeId(*id)].replica;
            self.speaks(*id) && self.is_member(*id) && !view.cluster.voters.contains(&replica)
        };
        let free: Vec<u64> = (1..=NODES).filter(is_free).collect();
        if free.is_empty() {
            return;
        }
        let (id, by) = (self.crowd.one_of(&free), self.admin());
        let node = self.crowd.node(id);
        if node.state == NodeState::Active {
            self.apply(signed(by, drain(id, node.changed, true)))
                .expect("it can go");
        }
        for _ in 0..4 {
            for shard in &self.view().shards {
                if let Some(epoch) = shard
                    .current()
                    .filter(|epoch| epoch.replica(NodeId(id)).is_some())
                {
                    self.reseat(epoch);
                }
            }
            self.tick(MINUTE_MS);
            self.end_all();
        }
        self.compare_all();
        let expect = self.crowd.node(id).changed;
        match self.apply(signed(by, remove(id, expect, true))) {
            Ok(_) => self.note("a node was retired"),
            // It votes by now, still has a seat, or has the last sure copy.
            Err(_) => self.note("a node could not be retired"),
        }
    }

    /// Some nodes never come back, and the rest goes on in `generation`. If a
    /// state was saved, that is all that is left of the registry. A node that
    /// has started since, or whose store knows of a later slot, is kept out of
    /// the new generation.
    fn lose_nodes(&mut self, generation: u8) {
        self.begin_voters();
        if self.below(4) == 0 {
            self.retire();
        }
        let mut destroyed = BTreeSet::new();
        if let Some((back, told)) = self.saved.take() {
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
                (self.crowd.rig, self.told) = (back, told);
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
        // Often it hits just those that a retired node had left its records to.
        let view = self.view();
        let is_removed = |node: &NodeId| view.nodes[node].state == NodeState::Removed;
        let had_one = |epoch: &EpochView| {
            let mut copies = epoch.copies().into_iter();
            copies.any(|copy| is_removed(&copy.node))
        };
        if let Some(epoch) = self.some_epoch(had_one) {
            let copies = epoch.copies().into_iter();
            let others = copies
                .map(|copy| copy.node)
                .filter(|node| !is_removed(node));
            let others: BTreeSet<u64> = others.map(|node| node.0).collect();
            let is_left = |id: &u64| !others.contains(id) && !destroyed.contains(id);
            if (1..=NODES).any(|id| is_left(&id) && self.is_member(id)) && self.below(2) == 0 {
                destroyed.extend(others);
                self.note("nobody is left with the records of a retired node");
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
        self.check_given_up();
        self.check_copies();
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

    /// Whether `node` never gives a copy again, since it was destroyed in any
    /// disaster or removed.
    fn is_gone(&self, view: &RegistryView, node: NodeId) -> bool {
        let is_removed = view.nodes[&node].state == NodeState::Removed;
        is_removed || self.destroyed.contains(&node.0)
    }

    /// Every record whose holders are all gone is told as lost right after a
    /// disaster. Asked at the end it may be trimmed already.
    fn check_given_up(&self) {
        let view = self.view();
        for epoch in view.shards.iter().flat_map(|shard| &shard.epochs) {
            let Some(decision) = &epoch.decision else {
                continue;
            };
            for at in (epoch.floor.get() + 1..=decision.end.get()).map(offset) {
                let holders = epoch.may_hold(one(at));
                let is_left = holders.iter().any(|node| !self.is_gone(&view, *node));
                let is_told = decision.losses.iter().any(|loss| loss.contains(at));
                assert!(is_left || is_told, "nobody tells of {at:?} of {epoch:?}");
            }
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
        self.check_ends();
        // What waits for one more node goes on with those that were shut out.
        self.let_all_in();
        self.end_all();
        self.check_ends();
        self.tell_copies();
        self.check_copies();
        self.give_up_bad_copies();
        self.check_records();
        self.compare_all();
    }

    /// Nothing waits, unless it is for more nodes to copy to.
    fn check_ends(&mut self) {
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

    /// Those that are blocked start as well, and can say what they have.
    fn let_all_in(&mut self) {
        let by = self.admin();
        for id in 1..=NODES {
            let node = self.crowd.node(id);
            if node.state == NodeState::Blocked && !self.destroyed.contains(&id) {
                self.apply(signed(by, unblock(id, node.changed)))
                    .expect("let in");
                self.boot(id);
                self.note("one that was shut out is let in at last");
            }
        }
    }

    /// Whatever is still on its way gets there. Then every node that runs says
    /// what it lacks, and one word each is enough.
    fn compare_all(&mut self) {
        for letter in std::mem::take(&mut self.letters) {
            self.deliver(&letter);
        }
        for id in (1..=NODES)
            .filter(|id| self.speaks(*id))
            .collect::<Vec<_>>()
        {
            let letter = self.compare(id, true);
            self.deliver(&letter);
            assert!(self.lacks(id).is_empty(), "node {id} has more to say");
            let state = self.crowd.rig.registry.state().expect("a cluster");
            let node = &state.nodes[&NodeId(id)];
            if !node.up {
                continue;
            }
            assert!(node.has_compared(), "node {id} is not through");
            // All that it can read and is on record counts, unless too much was
            // joined.
            let boot = state.incarnation(NodeId(id)).expect("it runs");
            for epoch in state.shards.iter().flat_map(|shard| &shard.epochs) {
                let view = epoch_view(epoch);
                let sure = epoch.sure_copies(&view, boot);
                let Some(held) = self.held.get(&epoch.key) else {
                    continue;
                };
                let is_joined = view.lacks(boot.node).len() == MAX_LACKS;
                let missing = without(&view.on_record(boot.node), &sure);
                let mut missing = offsets(&missing).filter(|at| held.is_good(id, *at));
                assert!(
                    is_joined || missing.next().is_none(),
                    "{view:?} of {held:?}"
                );
            }
        }
        self.check_sure();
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
    /// Its store reads that back, also if nobody ever asked it to close them.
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
                let held = held?;
                let kept = offsets(&retained).filter(|at| held.is_good(id, *at));
                let kept = union(kept.map(one).collect());
                let listed = epoch.locations.iter().filter(|copy| copy.node.0 == id);
                let listed: Vec<_> = listed.map(|copy| copy.range).collect();
                let news = without(&kept, &union(listed));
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

    /// Whoever is on record with a record has it on its disk, unless its disk
    /// was replaced by an older copy since.
    fn check_copies(&self) {
        let (view, none) = (self.view(), Held::default());
        for epoch in view.shards.iter().flat_map(|shard| &shard.epochs) {
            let held = self.held.get(&epoch.key).unwrap_or(&none);
            for copy in epoch.copies() {
                if self.is_gone(&view, copy.node) {
                    continue;
                }
                let id = copy.node.0;
                let missing = without(&[copy.range], &held.on_disk(id));
                let is_taken = |at: &Offset| held.taken.contains(&(id, at.get()));
                let missing = offsets(&missing).find(|at| !is_taken(at));
                assert_eq!(
                    missing, None,
                    "node {id} never had it: {held:?} of {epoch:?}"
                );
            }
        }
    }

    /// An operator declares lost what only bad copies are left of, or copies
    /// that are gone with a disk. The registry does not do that by itself, not
    /// even in a disaster: a node can have mended its copy and not said so yet.
    /// If none of the nodes is left that had a copy, the disaster has to have
    /// told so, and nobody mends it here.
    fn give_up_bad_copies(&mut self) {
        let view = self.view();
        for epoch in view.shards.iter().flat_map(|shard| &shard.epochs) {
            let (Some(held), Some(decision)) = (self.held.get(&epoch.key), &epoch.decision) else {
                continue;
            };
            let mut bad = Vec::new();
            for at in (epoch.floor.get() + 1..=decision.end.get()).map(offset) {
                let mut holders = epoch.may_hold(one(at));
                holders.retain(|node| !self.is_gone(&view, *node));
                let is_told = decision.losses.iter().any(|loss| loss.contains(at));
                let is_good = |node: &NodeId| held.is_good(node.0, at);
                if is_told || holders.is_empty() || holders.iter().any(is_good) {
                    continue;
                }
                let good = (1..=NODES).find(|id| self.speaks(*id) && held.is_good(*id, at));
                assert_eq!(good, None, "{at:?} is there: {held:?} of {epoch:?}");
                bad.push(at);
            }
            for at in bad {
                self.note("all copies that are left are bad");
                let now = self.crowd.rig.epoch(epoch.key);
                self.lose(&now, at);
            }
        }
    }

    /// Whatever was acknowledged or read in an epoch that is still on record is
    /// within its end, or told as lost. This holds also if it was read by an
    /// end that a disaster has undone. And of all that is not told as lost
    /// somebody has a good copy that is on record.
    fn check_records(&mut self) {
        let view = self.view();
        for epoch in view.shards.iter().flat_map(|shard| &shard.epochs) {
            let (Some(held), Some(decision)) = (self.held.get(&epoch.key), &epoch.decision) else {
                continue;
            };
            let known = (1..=held.committed).chain(held.read.iter().copied());
            // Of an epoch with one member nobody else can say what is missing.
            let member = epoch.replicas[0].node.0;
            let is_alone = epoch.replicas.len() == 1 && self.replaced == Some(member);
            let known = known.filter(|at| *at > epoch.floor.get() && !is_alone);
            let is_told = |at: Offset| decision.losses.iter().any(|loss| loss.contains(at));
            for at in known.map(offset) {
                assert!(at <= decision.end || is_told(at), "{at:?} of {epoch:?}");
            }
            // Whoever reads goes by these once it is recovered.
            let mut there = match epoch.phase {
                Phase::Recovered => epoch.locations.clone(),
                _ => epoch.copies(),
            };
            there.retain(|copy| !self.is_gone(&view, copy.node));
            for at in (epoch.floor.get() + 1..=decision.end.get()).map(offset) {
                let mut there = there.iter().filter(|copy| copy.range.contains(at));
                let is_there = there.any(|copy| held.is_good(copy.node.0, at));
                assert!(
                    is_there || is_told(at),
                    "no copy of {at:?}: {held:?} of {epoch:?}"
                );
            }
            if epoch.phase != Phase::Recovered {
                self.note("an end that is short of nodes to the last");
            }
        }
    }
}

/// The offsets of node `id` in `all`.
fn of_node<'a>(all: impl Iterator<Item = &'a (u64, u64)>, id: u64) -> Vec<u64> {
    let own = all.filter(|(node, _)| *node == id);
    own.map(|(_, at)| *at).collect()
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

/// One of the random schedules, by its seed. Returns what it saw how often.
type Schedule = fn(u64) -> BTreeMap<&'static str, u32>;

/// How many of the schedules that failed are named in the end.
const MAX_NAMED: usize = 100;

/// Runs `one` for each seed on a few threads, and prints what they saw. One
/// that fails keeps none of the others from running.
/// Of the schedules that always run, `all` has to be seen.
pub(in crate::tests) fn each_seed(runs: u64, all: &[&str], one: Schedule) {
    let given = |name| {
        let given = std::env::var(name).ok();
        given.map(|given| given.parse::<u64>().expect("a number"))
    };
    let (from, count) = (given("AUTOBUS_RANDOM_FROM"), given("AUTOBUS_RANDOM_RUNS"));
    let first = from.unwrap_or(1);
    let count_of = count.unwrap_or(runs);
    let (seen, failed) = run_seeds(first..first + count_of, one);
    println!("{seen:?}");
    let named = &failed[..failed.len().min(MAX_NAMED)];
    assert!(
        failed.is_empty(),
        "{} of {count_of} schedules failed. AUTOBUS_RANDOM_RUNS=1 runs one of them again, \
         with AUTOBUS_RANDOM_FROM as one of {named:?}",
        failed.len()
    );
    let missing: Vec<_> = all
        .iter()
        .filter(|what| !seen.contains_key(**what))
        .collect();
    assert!(
        from.or(count).is_some() || missing.is_empty(),
        "never: {missing:?}"
    );
}

/// What the schedules with these seeds saw, and those that failed, in order.
fn run_seeds(seeds: Range<u64>, one: Schedule) -> (BTreeMap<&'static str, u32>, Vec<u64>) {
    let batches: Vec<_> = (0..4)
        .map(|batch| {
            let seeds = (seeds.start + batch..seeds.end).step_by(4);
            std::thread::spawn(move || {
                let (mut seen, mut failed) = (BTreeMap::new(), Vec::new());
                for seed in seeds {
                    let ended = std::panic::catch_unwind(|| {
                        let _named = Seed(seed);
                        one(seed)
                    });
                    match ended {
                        Ok(saw) => add(&mut seen, saw),
                        Err(_) => failed.push(seed),
                    }
                }
                (seen, failed)
            })
        })
        .collect();
    let (mut seen, mut failed) = (BTreeMap::new(), Vec::new());
    for batch in batches {
        let (saw, without) = batch.join().expect("a schedule that fails is caught");
        add(&mut seen, saw);
        failed.extend(without);
    }
    failed.sort_unstable();
    (seen, failed)
}

fn add(seen: &mut BTreeMap<&'static str, u32>, more: BTreeMap<&'static str, u32>) {
    for (what, count) in more {
        *seen.entry(what).or_insert(0) += count;
    }
}

#[test]
fn a_schedule_that_fails_keeps_no_other_from_running() {
    let (seen, failed) = run_seeds(10..30, |seed| {
        assert!(![11, 12, 15].contains(&seed), "this one fails");
        BTreeMap::from([("ran", 1)])
    });
    assert_eq!(failed, [11, 12, 15]);
    assert_eq!(seen, BTreeMap::from([("ran", 17)]));
}

#[test]
fn every_epoch_ends_whatever_was_going_on() {
    let all = [
        "a record without a copy",
        "all in place",
        "an end after a disaster is undone by the next one",
        "an end that is short of nodes to the last",
        "an end that was read up to is undone",
        "an end without some members",
        "back to an earlier state",
        "cut off after others had taken over",
        "cut off, and all have crashed",
        "cut off, and nothing is lost",
        "cut off, and only what is proved is kept",
        "given up as a whole",
        "a comparison that came late",
        "a copy in place of a bad one",
        "a copy that is surely there",
        "a copy that went bad since",
        "a clean copy that is known as one",
        "a clean copy that nobody knows of",
        "a clean handoff that needs a copy",
        "a node on a copy of its disk",
        "a node that has compared",
        "a record that nobody can copy",
        "a record went bad",
        "a word of a process that is over",
        "a word that came late",
        "a word that nobody hears",
        "all have crashed",
        "an older process had more",
        "damage that was found after a word",
        "nobody is left with the records of a retired node",
        "nothing is lost",
        "one that was shut out is let in at last",
    ];
    each_seed(60, &all, |seed| {
        let mut stores = Stores::new(seed);
        for next in 0..stores.below(4) as u8 {
            (0..stores.below(220)).for_each(|_| stores.step());
            if stores.below(2) == 0 {
                // A copy is often not much older than the disaster.
                stores.save();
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
            stores.crowd.rig.part(generation);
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
