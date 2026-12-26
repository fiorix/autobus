//! The rule for the end of an epoch, in every case of a small world.
//!
//! The world knows which records each member took, what is on each disk, and
//! whether that is the disk of the member or an older copy of it. From that
//! alone it derives what a store says and what may be said of a record. It
//! does not know how the rule weighs a word. It asks for an end after each
//! one, in every order in which they can come.
//!
//! What a node says concerns only what is on record of its member. So every
//! life of one member is gone through first, and then every combination of
//! what they can leave on record.
//!
//! What the world leaves out, and nothing here speaks for: older copies on
//! two nodes at once, or on the only one, an end that lost voters had fixed,
//! and damage to a record that a process has just called clean, unless that
//! is trimmed.
//!
//! The larger worlds take minutes. They also print how often the rule waits
//! or tells of a loss, where nothing would have been lost:
//!
//! ```text
//! cargo test --release -p autobus-core --test ends -- --ignored --nocapture
//! ```

use std::collections::BTreeSet;
use std::fmt::Write;
use std::ops::AddAssign;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use autobus_core::id::{Epoch, EpochKey, GenerationId, Incarnation, NodeId, Offset, ShardId, Slot};
use autobus_core::range::OffsetRange;
use autobus_core::registry::{
    EpochEvidence, EpochView, FenceReceipt, MemberEvidence, Phase, Rejected, ReviewedEnd,
    SealAnswer, StopEvidence, TailReport,
};

const GENERATION: GenerationId = GenerationId([1; 16]);
const NEXT_GENERATION: GenerationId = GenerationId([2; 16]);

/// How many processes a node has after the member itself. A third one leaves
/// nothing on record that two do not.
const LATER: usize = 2;

fn offset(value: u64) -> Offset {
    Offset::new(value).expect("a small offset")
}

/// Records of the epoch, the first one as the lowest bit.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Records(u8);

impl Records {
    fn through(last: u64) -> Self {
        Self((1 << last) - 1)
    }

    /// Every choice of the first `last` records.
    fn any_of(last: u64) -> impl Iterator<Item = Self> {
        (0..1 << last).map(Self)
    }

    fn has(self, record: u64) -> bool {
        self.0 >> (record - 1) & 1 == 1
    }

    fn above(self, floor: u64) -> Self {
        Self(self.0 & !Self::through(floor).0)
    }

    fn ranges(self) -> Vec<OffsetRange> {
        let one = |record| OffsetRange::new(offset(record), offset(record)).expect("a record");
        let all = (1..=8).filter(|record| self.has(*record));
        autobus_core::range::union(all.map(one).collect())
    }
}

/// What a process of a node finds on its disk, or has put there if it is the
/// member itself.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct Disk {
    holds: Records,
    /// How many records it took, if it can tell that it lost none: it runs on,
    /// it was closed in order, or it had been at rest.
    whole: Option<u64>,
    /// Whether it is an older copy, and not the disk that the member wrote.
    is_copy: bool,
    /// Whether the process finds damage in what is trimmed, when it may have
    /// said already that it is clean. It is not from there on, though it has
    /// all that is left.
    is_hit: bool,
}

impl Disk {
    /// What the store says that has this disk and knows of `floor`, where the
    /// members heard of the commit through `committed`.
    fn report(&self, floor: u64, committed: u64) -> TailReport {
        let holds = self.holds.above(floor);
        let whole = self.whole.filter(|took| *took >= floor);
        let whole = whole.filter(|_| floor == 0 || !self.is_hit);
        let mut tail = floor;
        while holds.has(tail + 1) {
            tail += 1;
        }
        let beyond = holds.above(tail);
        let last = 8 - u64::from(beyond.0.leading_zeros());
        let holes = Records(Records::through(last).0 & !holds.0);
        TailReport {
            clean: whole.is_some_and(|took| holds == Records::through(took).above(floor)),
            floor: offset(floor),
            tail: offset(tail),
            beyond: beyond.ranges(),
            unavailable: holes.above(tail).ranges(),
            committed: offset(self.whole.map_or(committed, |took| committed.min(took))),
            retained_bytes: 100 * (tail - floor),
            newest_ms: 0,
        }
    }
}

/// Every life of a member that took `took` records: the disk of the member
/// itself, and then that of each later process of its node. With `copies` any
/// of those can be on a copy, and the next one on the real disk again.
///
/// One that says nothing leaves nothing on record. So each life stands for
/// the shorter ones as well.
fn lives(took: u64, floor: u64, copies: bool) -> Vec<Vec<Disk>> {
    let disk = |holds, whole| Disk {
        holds,
        whole,
        is_copy: false,
        is_hit: false,
    };
    let whole = |took| disk(Records::through(took), Some(took));
    // What a flush that failed left behind.
    let failed = (0..took).map(|durable| disk(Records::through(durable), None));
    let mut lives: Vec<_> = failed.chain([whole(took)]).map(|own| vec![own]).collect();
    for _ in 0..LATER {
        let next = |life: &Vec<Disk>| {
            let mut disks = Vec::new();
            // One that took nothing left nothing that could be lost.
            if took > 0 {
                disks.extend(Records::any_of(took).map(|holds| disk(holds, None)));
            }
            if copies {
                disks.extend((0..=took).map(whole));
                let copy = |disk| Disk {
                    is_copy: true,
                    ..disk
                };
                disks = disks.into_iter().map(copy).collect();
                if took > 0 {
                    disks.extend(Records::any_of(took).map(|holds| disk(holds, None)));
                }
            }
            // A disk that lost something is never whole again, unless that is
            // trimmed: nobody misses it then.
            let real = life.iter().rfind(|disk| !disk.is_copy);
            if real.is_some_and(|disk| disk.whole.is_some()) {
                let kept = Records::through(took).above(floor);
                let holds = Records::any_of(took).filter(|holds| holds.above(floor) == kept);
                disks.extend(holds.map(|holds| disk(holds, Some(took))));
            }
            let longer = disks
                .into_iter()
                .map(|disk| [life.clone(), vec![disk]].concat());
            longer.collect::<Vec<_>>()
        };
        lives = lives.iter().flat_map(next).collect();
    }
    if floor > 0 {
        for at in 0..=LATER {
            let hit = lives.iter().filter(|life| life[at].whole.is_some());
            let hit: Vec<_> = hit.cloned().collect();
            lives.extend(hit.into_iter().map(|mut life| {
                life[at].is_hit = true;
                life
            }));
        }
    }
    lives
}

fn incarnation(node: u64, later: u64) -> Incarnation {
    Incarnation {
        generation: GENERATION,
        node: NodeId(node),
        boot_slot: Slot(10 * node + later),
    }
}

fn key() -> EpochKey {
    EpochKey {
        generation: GENERATION,
        shard: ShardId(0),
        epoch: Epoch::new(1).expect("an epoch"),
    }
}

fn answer(node: u64, later: u64, tail: TailReport) -> SealAnswer {
    SealAnswer {
        fence: FenceReceipt {
            key: key(),
            member: incarnation(node, 0),
            answered_by: incarnation(node, later),
            applied: Slot(90),
        },
        tail: Some(tail),
    }
}

/// Something that a process of a node says.
struct Said {
    /// Which process, where the first is the member itself.
    by: usize,
    /// The floor that it knew of.
    floor: u64,
    tail: TailReport,
}

/// What each process of `life` says, once before a trim and once after it.
fn words(life: &[Disk], floor: u64, committed: u64) -> Vec<Said> {
    let mut words = Vec::new();
    for (by, disk) in life.iter().enumerate() {
        // One that lacks what is trimmed later is not whole before that.
        let missed = disk
            .whole
            .is_some_and(|took| disk.holds != Records::through(took));
        for floor in BTreeSet::from([0, floor]) {
            if floor > 0 || !missed {
                let tail = disk.report(floor, committed);
                words.push(Said { by, floor, tail });
            }
        }
    }
    words
}

/// What is on record of a member, and what is true of it.
#[derive(Clone, Debug)]
struct Known {
    evidence: MemberEvidence,
    durable: u64,
    /// The most that any of its words said of the commit.
    committed: u64,
    /// The disk of the last of its processes that has spoken.
    disk: Option<Disk>,
    has_itself_spoken: bool,
    /// How it came to that, for whoever has to understand a failure.
    history: String,
    /// What the same words leave on record in another order.
    otherwise: Vec<MemberEvidence>,
}

impl Known {
    fn new(took: u64, durable: u64) -> Self {
        Self {
            evidence: MemberEvidence::default(),
            durable,
            committed: 0,
            disk: None,
            has_itself_spoken: false,
            history: format!("took {took}, proved {durable} durable"),
            otherwise: Vec::new(),
        }
    }

    fn is_like(&self, other: &Self) -> bool {
        // The first fence stays, so that one is a matter of order.
        self.evidence.tail == other.evidence.tail
            && self.evidence.reported_by == other.evidence.reported_by
            && self.durable == other.durable
            && self.committed == other.committed
            && self.disk == other.disk
            && self.has_itself_spoken == other.has_itself_spoken
    }

    /// Puts on record what a process with `disk` says while the epoch is
    /// trimmed through `floor`, as apply does.
    fn hears(&mut self, said: &Said, disk: &Disk, floor: u64) {
        let name = match (said.by, disk.is_copy) {
            (0, _) => "the member itself".to_string(),
            (by, true) => format!("process {by} on a copy"),
            (by, false) => format!("process {by}"),
        };
        let clean = if said.tail.clean { "clean" } else { "dirty" };
        let held = said.tail.held();
        let held = held
            .iter()
            .map(|range| (range.first().get(), range.last().get()));
        let held: Vec<_> = held.collect();
        write!(self.history, "; {name} says {clean} {held:?}").expect("a string takes it");
        if said.floor > 0 {
            write!(self.history, " above {}", said.floor).expect("a string takes it");
        }

        let answer = answer(1, said.by as u64, said.tail.clone());
        let merged = self
            .evidence
            .merged(offset(floor), offset(self.durable), &answer);
        self.evidence = merged.unwrap_or_else(|e| {
            panic!("a true word is refused, {e:?}:\n{}", self.history);
        });
        self.durable = self.durable.max(said.tail.tail.get());
        self.committed = self.committed.max(said.tail.committed.get());
        self.has_itself_spoken |= said.by == 0;
    }
}

/// What holds for all members of an epoch.
#[derive(Clone, Copy, Debug)]
struct Terms {
    /// What is trimmed at last.
    floor: u64,
    /// What every member took.
    acknowledged: u64,
    heard: Heard,
}

/// Which nodes heard of all that is committed. The others heard of nothing.
#[derive(Clone, Copy, Debug)]
enum Heard {
    Nobody,
    First,
    All,
}

/// All that can be on record of a member that took `took` records, after any
/// of its words in any order. The trim comes at any time between them, and
/// what is on record is looked at after it.
fn on_record(took: u64, terms: Terms, is_first: bool, copies: bool) -> Vec<Known> {
    let committed = match terms.heard {
        Heard::All => terms.acknowledged,
        Heard::First if is_first => terms.acknowledged,
        Heard::First | Heard::Nobody => 0,
    };
    let mut all: Vec<Known> = Vec::new();
    for life in lives(took, terms.floor, copies) {
        let words = words(&life, terms.floor, committed);
        // The member never proved more than it had on its disk.
        let most = life[0].report(0, 0).tail.get();
        for durable in terms.floor..=most {
            for orders in after(Known::new(took, durable), &life, &words, terms.floor) {
                let first = orders[0].evidence.clone();
                for known in orders {
                    let at = all.iter().position(|other| other.is_like(&known));
                    let at = at.unwrap_or(all.len());
                    if at == all.len() {
                        all.push(known);
                    }
                    // What ends as the first of them does ends as all do.
                    let known = &mut all[at];
                    if known.evidence != first && !known.otherwise.contains(&first) {
                        known.otherwise.push(first.clone());
                    }
                }
            }
        }
    }
    all
}

/// What is on record after any of `words`, which the processes of `life` say.
/// What the same words leave in different orders is together.
fn after(start: Known, life: &[Disk], words: &[Said], floor: u64) -> Vec<Vec<Known>> {
    let mut found = Vec::new();
    // By the words that came, and by whether the trim did.
    let mut reached: Vec<Vec<Known>> = Vec::new();
    reached.resize_with(2 << words.len(), Vec::new);
    reached[0].push(start);
    for state in 0..reached.len() {
        let (came, is_trimmed) = (state >> 1, state & 1 == 1);
        let mut orders = std::mem::take(&mut reached[state]);
        let mut at = 0;
        while let Some(known) = orders.get(at).cloned() {
            at += 1;
            if !is_trimmed && floor > 0 {
                let mut next = known.clone();
                write!(next.history, "; trimmed through {floor}").expect("a string takes it");
                reached[state | 1].push(next);
            }
            for (word, said) in words.iter().enumerate() {
                if said.floor > 0 && !is_trimmed {
                    continue;
                }
                let mut next = known.clone();
                let now = if is_trimmed { floor } else { 0 };
                next.hears(said, &life[said.by], now);
                let before = words.iter().enumerate();
                let mut before = before.filter(|(other, _)| came >> other & 1 == 1);
                if before.all(|(_, other)| other.by <= said.by) {
                    next.disk = Some(life[said.by]);
                }
                // One that comes again can only do what another order does.
                let then = (came | 1 << word) << 1 | usize::from(is_trimmed);
                let there = match then == state {
                    true => &mut orders,
                    false => &mut reached[then],
                };
                if !there.iter().any(|other| other.is_like(&next)) {
                    there.push(next);
                }
            }
        }
        // Of two things that one process says the first stays. Which process
        // has the word is no matter of order.
        for other in orders.iter().skip(1) {
            let one = &orders[0];
            let is_of_one = one.evidence.reported_by == other.evidence.reported_by;
            let (one, other) = (&one.history, &other.history);
            assert!(floor > 0 && is_of_one, "the order decides:\n{one}\n{other}");
        }
        if !orders.is_empty() && is_trimmed == (floor > 0) {
            for known in &mut orders {
                forget_names(&mut known.evidence);
            }
            found.push(orders);
        }
    }
    found
}

/// Leaves out of `evidence` what is nothing to an end: the fence, and which of
/// the later processes spoke.
fn forget_names(evidence: &mut MemberEvidence) {
    evidence.fence = None;
    let itself = incarnation(1, 0).boot_slot.0;
    let later = evidence.reported_by.map(|by| by.0 - itself);
    evidence.reported_by = later.map(|later| Slot(later.min(1)));
}

/// Whether the generation of the epoch is over, and whether the epoch was open
/// in the state that the next one began with.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Kind {
    Active,
    CutOffOpen,
    CutOffClosed,
}

impl Kind {
    /// The generation that is active.
    fn active(self) -> GenerationId {
        match self {
            Self::Active => GENERATION,
            Self::CutOffOpen | Self::CutOffClosed => NEXT_GENERATION,
        }
    }
}

/// How often what happened. The same on record counts once, whatever led to
/// it.
#[derive(Clone, Copy, Debug, Default)]
struct Count {
    asked: u64,
    ended: u64,
    /// A loss is told of an acknowledged record that a node has which has
    /// spoken, and not from a copy.
    held_is_lost: u64,
    /// A loss is told, and every acknowledged record is kept.
    nothing_is_lost: u64,
    /// There is no end, and one node has spoken that lost nothing, or more
    /// than one.
    waits_beside_one: u64,
    waits_beside_two: u64,
    /// With what one process says before a trim and after it the other way
    /// round, there is another end or none yet.
    order_decides: u64,
}

impl AddAssign for Count {
    fn add_assign(&mut self, other: Self) {
        self.asked += other.asked;
        self.ended += other.ended;
        self.held_is_lost += other.held_is_lost;
        self.nothing_is_lost += other.nothing_is_lost;
        self.waits_beside_one += other.waits_beside_one;
        self.waits_beside_two += other.waits_beside_two;
        self.order_decides += other.order_decides;
    }
}

/// An epoch, with its members and whether each is given up.
struct World<'a> {
    kind: Kind,
    terms: Terms,
    /// The commit on record before any word.
    committed: u64,
    members: Vec<(&'a Known, bool)>,
}

impl World<'_> {
    /// What is on record as committed, with what the members said of it.
    fn committed(&self) -> u64 {
        let said = self.members.iter().map(|(known, _)| known.committed);
        said.fold(self.committed, u64::max)
    }

    fn view(&self) -> EpochView {
        let nodes = 1..=self.members.len() as u64;
        let evidence = |(node, (known, _)): (u64, &(&Known, bool))| {
            let itself = incarnation(node, 0).boot_slot.0;
            let mut evidence = known.evidence.clone();
            evidence.reported_by = evidence.reported_by.map(|later| Slot(itself + later.0));
            evidence
        };
        let durable = |(known, _): &(&Known, bool)| offset(known.durable);
        let recovery = StopEvidence::Recovery {
            generation: NEXT_GENERATION,
            was_open: self.kind == Kind::CutOffOpen,
        };
        let evidence = EpochEvidence {
            members: nodes.clone().zip(&self.members).map(evidence).collect(),
            stop: Some(recovery).filter(|_| self.kind != Kind::Active),
            ..EpochEvidence::default()
        };
        EpochView {
            key: key(),
            sequencer: incarnation(1, 0),
            replicas: nodes.map(|node| incarnation(node, 0)).collect(),
            dedup_window_ms: 0,
            created: Slot(8),
            floor: offset(self.terms.floor),
            superseded: Some(Slot(80)),
            phase: Phase::Fenced,
            last_transition_ms: 0,
            fenced: Vec::new(),
            committed_prefix: offset(self.committed()),
            durable: self.members.iter().map(durable).collect(),
            decision: None,
            stopped: false,
            recovered: None,
            locations: Vec::new(),
            lacking: Vec::new(),
            evidence: Arc::new(evidence),
        }
    }

    fn end(&self) -> Result<ReviewedEnd, Rejected> {
        let gone = (1..)
            .zip(&self.members)
            .filter(|(_, (_, is_gone))| *is_gone);
        let gone = gone.map(|(node, _)| NodeId(node)).collect();
        self.view().end_with([], &gone, Some(self.kind.active()))
    }

    fn fail(&self, what: &str) -> ! {
        let mut text = format!("{what}\n{:?}, {:?}", self.kind, self.terms);
        write!(text, ", {} on record as committed", self.committed).expect("a string takes it");
        for (node, (known, is_gone)) in (1..).zip(&self.members) {
            let gone = if *is_gone { "; given up" } else { "" };
            write!(text, "\nnode {node}: {}{gone}", known.history).expect("a string takes it");
        }
        panic!("{text}\n{:?}", self.end())
    }

    /// Holds the end against the disks, or that there is none.
    fn check(&self) -> Count {
        let end = self.end();
        let mut count = Count {
            asked: 1,
            order_decides: u64::from(self.has_other_ends(&end)),
            ..Count::default()
        };
        let here = || self.members.iter().filter(|(_, is_gone)| !is_gone);
        let disks = || here().filter_map(|(known, _)| known.disk);
        let have_all_spoken = disks().count() == here().count();
        let end = match end {
            Ok(end) => end,
            Err(Rejected::IncompleteEvidence { .. }) => {
                if have_all_spoken {
                    self.fail("there is no end, and all have spoken");
                }
                let is_real = |disk: &Disk| disk.whole.is_some() && !disk.is_copy && !disk.is_hit;
                let real = disks().filter(is_real).count();
                count.waits_beside_one = u64::from(real == 1);
                count.waits_beside_two = u64::from(real > 1);
                return count;
            }
            Err(_) => self.fail("a true word is refused"),
        };
        count.ended = 1;

        let Terms {
            floor,
            acknowledged,
            ..
        } = self.terms;
        let is_lost = |record: &u64| end.losses.iter().any(|loss| loss.contains(offset(*record)));
        let is_kept = |record: &u64| *record <= end.end.get() && !is_lost(record);
        let acknowledged = floor + 1..=acknowledged;
        let mut kept = (floor + 1..=end.end.get()).filter(is_kept);
        if acknowledged
            .clone()
            .any(|record| !is_kept(&record) && !is_lost(&record))
        {
            self.fail("an acknowledged record is gone without a word");
        }
        if !have_all_spoken && acknowledged.clone().any(|record| is_lost(&record)) {
            self.fail("an acknowledged record is given up while a member is awaited");
        }
        // What every member proved durable is not copied again. All else that
        // is kept has to come from somewhere.
        let durable = self.members.iter().map(|(known, _)| known.durable).min();
        let proven = durable.unwrap_or(0).min(self.committed());
        let is_held = |record: u64| disks().any(|disk| disk.holds.has(record));
        if kept
            .clone()
            .any(|record| record > proven && !is_held(record))
        {
            self.fail("a record is kept that nobody has");
        }
        // Voters that are lost can have ended the epoch with the word of any
        // member, and dropped what not all of them took. Only of one that was
        // still open, and with all members here, is it known that they did
        // not: whoever gave them a word is kept out of the next generation.
        let can_have_ended = match self.kind {
            Kind::Active => false,
            Kind::CutOffOpen => disks().count() < self.members.len(),
            Kind::CutOffClosed => true,
        };
        if can_have_ended && kept.any(|record| record > self.terms.acknowledged) {
            self.fail("a record comes back that may have been dropped");
        }

        count.nothing_is_lost = u64::from(
            !end.losses.is_empty() && acknowledged.clone().all(|record| is_kept(&record)),
        );
        let mut real = disks().filter(|disk| !disk.is_copy);
        let is_there = |record| real.any(|disk| disk.holds.has(record));
        count.held_is_lost = u64::from(acknowledged.clone().filter(is_lost).any(is_there));
        count
    }

    /// Whether the end is another one, or there is none, if the words of one
    /// member come in another order.
    fn has_other_ends(&self, end: &Result<ReviewedEnd, Rejected>) -> bool {
        let mut has_others = false;
        for (at, (known, is_gone)) in self.members.iter().enumerate() {
            for evidence in &known.otherwise {
                let mut known = (*known).clone();
                known.evidence = evidence.clone();
                let mut members = self.members.clone();
                members[at] = (&known, *is_gone);
                let other = World { members, ..*self }.end();
                has_others |= other != *end;
            }
        }
        has_others
    }
}

const KINDS: [Kind; 3] = [Kind::Active, Kind::CutOffOpen, Kind::CutOffClosed];

/// Goes through every epoch of `members` nodes that took up to `records`
/// each, and counts for each of [`KINDS`]. The first node can be on copies of
/// its disk, unless it is the only one: nobody is left then who could know
/// better.
///
/// To the rule all members are the same. So the others come in one order.
fn go_through(members: usize, records: u64) -> [Count; 3] {
    let mut epochs = Vec::new();
    for acknowledged in 0..=records {
        for floor in 0..=acknowledged {
            epochs.extend(
                [Heard::Nobody, Heard::First, Heard::All].map(|heard| Terms {
                    floor,
                    acknowledged,
                    heard,
                }),
            );
        }
    }
    let next = AtomicUsize::new(0);
    let work = || {
        let mut counts = [Count::default(); 3];
        while let Some(terms) = epochs.get(next.fetch_add(1, Ordering::Relaxed)) {
            go_through_terms(members, records, *terms, &mut counts);
        }
        counts
    };
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    std::thread::scope(|scope| {
        let working: Vec<_> = (0..threads).map(|_| scope.spawn(work)).collect();
        let mut counts = [Count::default(); 3];
        for thread in working {
            let found = thread.join();
            let found = found.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
            for (count, found) in counts.iter_mut().zip(found) {
                *count += found;
            }
        }
        counts
    })
}

fn go_through_terms(members: usize, records: u64, terms: Terms, counts: &mut [Count; 3]) {
    let any = |is_first| -> Vec<(u64, Known)> {
        let took = terms.acknowledged..=records;
        let known = |took| on_record(took, terms, is_first, is_first && members > 1).into_iter();
        took.flat_map(|took| known(took).map(move |known| (took, known)))
            .collect()
    };
    let (mut first, mut others) = (any(true), any(false));
    // The one that was open is the last to look at, as it takes less.
    for at in [0, 2, 1] {
        let kind = KINDS[at];
        if kind == Kind::CutOffOpen {
            // No word of a member was on record, and the processes of that
            // generation are gone.
            first.retain(|(_, known)| !known.has_itself_spoken);
            others.retain(|(_, known)| !known.has_itself_spoken);
        }
        for committed in terms.floor..=terms.acknowledged {
            let mut world = World {
                kind,
                terms,
                committed,
                members: Vec::new(),
            };
            for (took, known) in &first {
                for is_gone in [false, true] {
                    world.members.push((known, is_gone));
                    add(&mut world, &others, members - 1, *took, &mut counts[at]);
                    world.members.pop();
                }
            }
        }
    }
}

/// Adds `more` of `others` in every way, and looks at each epoch in which some
/// member took no more than what is acknowledged. `least` is what one took so
/// far.
fn add<'a>(
    world: &mut World<'a>,
    others: &'a [(u64, Known)],
    more: usize,
    least: u64,
    count: &mut Count,
) {
    if more == 0 {
        if least == world.terms.acknowledged {
            *count += world.check();
        }
        return;
    }
    for (at, (took, known)) in others.iter().enumerate() {
        for is_gone in [false, true] {
            world.members.push((known, is_gone));
            add(world, &others[at..], more - 1, least.min(*took), count);
            world.members.pop();
        }
    }
}

#[test]
fn no_end_drops_an_acknowledged_record_without_a_word() {
    for (members, records) in [(1, 2), (3, 1)] {
        for count in go_through(members, records) {
            assert!(count.ended > 0);
        }
    }
}

#[test]
#[ignore = "takes minutes, and far more without optimisation"]
fn no_end_in_a_larger_world_drops_one_either() {
    for (members, records) in [(2, 3), (3, 2)] {
        let start = std::time::Instant::now();
        for (kind, count) in KINDS.iter().zip(go_through(members, records)) {
            println!("{members} members, {records} records, {kind:?}: {count:?}");
        }
        println!("{:?}", start.elapsed());
    }
}

/// Every order of `0..count`.
fn orders(count: usize) -> Vec<Vec<usize>> {
    let mut orders = vec![Vec::new()];
    for next in 0..count {
        let longer = |order: &Vec<usize>| {
            let places = 0..=order.len();
            let with = |at| [&order[..at], &[next], &order[at..]].concat();
            places.map(with).collect::<Vec<_>>()
        };
        orders = orders.iter().flat_map(longer).collect();
    }
    orders
}

/// The words of two members give the same end in every order, and whether
/// they are put on record one by one or asked about all at once.
#[test]
fn what_comes_at_once_counts_as_one_by_one() {
    let orders = orders(2 * (1 + LATER) - 1);
    let second = lives(1, 0, false);
    for one in lives(1, 0, true) {
        for other in &second {
            // The second node has one process less, to keep it short.
            let lives = [&one[..], &other[..LATER]];
            for kind in [Kind::Active, Kind::CutOffClosed] {
                ends_as_one_by_one(kind, false, lives, &orders);
            }
            // What one says of the commit counts also if it is given up.
            ends_as_one_by_one(Kind::CutOffClosed, true, lives, &orders);
        }
    }
}

fn ends_as_one_by_one(kind: Kind, is_gone: bool, lives: [&[Disk]; 2], orders: &[Vec<usize>]) {
    let terms = Terms {
        floor: 0,
        acknowledged: 1,
        heard: Heard::First,
    };
    let words = [words(lives[0], 0, 1), words(lives[1], 0, 0)];
    let said = (0..)
        .zip(&words)
        .flat_map(|(at, said)| said.iter().map(move |said| (at, said)));
    let said: Vec<(usize, &Said)> = said.collect();
    let world = |known: &[Known; 2]| {
        let mut known = known.clone();
        for known in &mut known {
            forget_names(&mut known.evidence);
        }
        let world = World {
            kind,
            terms,
            committed: 0,
            members: vec![(&known[0], is_gone), (&known[1], false)],
        };
        (world.view(), world.end())
    };
    let nobody = [Known::new(1, 0), Known::new(1, 0)];
    let (begun, _) = world(&nobody);
    let gone = BTreeSet::from_iter(is_gone.then_some(NodeId(1)));
    let active = Some(kind.active());
    let ends = orders.iter().map(|order| {
        let mut known = nobody.clone();
        let mut answers = Vec::new();
        for (at, said) in order.iter().map(|word| said[*word]) {
            known[at].hears(said, &lives[at][said.by], 0);
            answers.push(answer(at as u64 + 1, said.by as u64, said.tail.clone()));
        }
        let at_once = begun.end_with(&answers, &gone, active);
        assert_eq!(at_once, world(&known).1, "{answers:?}");
        at_once
    });
    let ends: Vec<_> = ends.collect();
    assert!(ends.iter().all(|end| *end == ends[0]), "{lives:?}");
}
