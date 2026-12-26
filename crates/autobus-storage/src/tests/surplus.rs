use super::*;
use crate::inspect::{Look, Report};
use crate::surplus::{Count, Surplus, Why};
use autobus_core::id::{ClusterId, GenerationId};
use autobus_core::position::LogPoint;
use autobus_core::range::{LossRange, union};
use autobus_core::registry::{
    ClusterView, Decision, EpochView, Mark, Phase, RegistryView, Settings, ShardView,
};
use std::collections::BTreeSet;
use std::sync::Arc;

const SHARDS: u32 = 4;

// What a state knows of an epoch of `member`: committed through `committed`,
// and nothing else yet.
fn known(member: Member, committed: u64) -> EpochView {
    EpochView {
        key: member.key,
        sequencer: member.sequencer,
        replicas: vec![member.replica],
        dedup_window_ms: 120_000,
        created: Slot(2),
        floor: Offset::ZERO,
        superseded: None,
        phase: Phase::Open,
        last_transition_ms: 0,
        fenced: Vec::new(),
        committed_prefix: off(committed),
        durable: vec![Offset::ZERO],
        decision: None,
        stopped: false,
        recovered: None,
        locations: Vec::new(),
        evidence: Arc::default(),
        lacking: Vec::new(),
    }
}

fn ended(member: Member, end: u64, losses: Vec<LossRange>) -> EpochView {
    EpochView {
        phase: Phase::Recovered,
        superseded: Some(Slot(3)),
        decision: Some(Decision {
            decided_at: Slot(4),
            version: 0,
            end: off(end),
            losses,
            sources: Vec::new(),
            retained_bytes: Some(0),
        }),
        ..known(member, end)
    }
}

fn state(applied: u64, generations: Vec<GenerationId>, epochs: Vec<EpochView>) -> RegistryView {
    let shard = |shard| {
        let own = epochs.iter().filter(|epoch| epoch.key.shard == shard);
        Arc::new(ShardView {
            shard,
            current: None,
            epochs: own.cloned().map(Arc::new).collect(),
            high_water: None,
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        })
    };
    RegistryView {
        applied: Slot(applied),
        time_ms: 0,
        tick_seq: 0,
        cluster: Arc::new(ClusterView {
            cluster_id: ClusterId([1; 16]),
            cluster_version: 1,
            begins: (0..generations.len() as u64).map(Slot).collect(),
            generations,
            destroyed: Default::default(),
            admins_only: false,
            shard_count: SHARDS,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: Vec::new(),
            elected: Slot(1),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::default(),
        keys: Arc::default(),
        tokens: Arc::default(),
        shards: (0..SHARDS).map(|n| shard(ShardId(n))).collect(),
    }
}

// A state that has only `epochs`, all of the first generation.
fn knows(epochs: Vec<EpochView>) -> RegistryView {
    state(50, vec![member().key.generation], epochs)
}

fn mark(member: Member, through: u64) -> Mark {
    Mark {
        through: LogPoint {
            generation: member.key.generation,
            epoch: member.key.epoch,
            offset: off(through),
        },
        since_ms: None,
        newest_ms: 0,
    }
}

// Six records, of which the store knows four to be committed.
fn six_records(d: &Memory) -> [Report; 2] {
    let mut s = running(d);
    call(&mut s, append(1, 4)).unwrap();
    call(&mut s, append(5, 6)).unwrap();
    call(&mut s, StoreOp::Shutdown).unwrap();
    drop(s);
    [Look::Headers, Look::Records].map(|look| d.inspect(look).unwrap())
}

#[test]
fn what_a_state_does_not_know_of_is_told_with_the_reason() {
    let looks = six_records(&Memory::default());
    let other = Member {
        sequencer: boot(3),
        ..member()
    };
    let hole = LossRange::bounded(range(2, 3));
    let tail = LossRange::unknown_tail(off(6)).unwrap();
    let floor = |mut epoch: EpochView, through| {
        epoch.floor = off(through);
        epoch
    };
    let marked = |mut state: RegistryView, through| {
        Arc::make_mut(&mut state.shards[0]).marks = vec![mark(member(), through)];
        state
    };
    let all = [range(1, 6)];
    for (state, expected) in [
        (knows(vec![]), Some((Why::Forgotten, &all[..], 4))),
        // The same number for an epoch that others had.
        (
            knows(vec![known(other, 6)]),
            Some((Why::Forgotten, &all, 4)),
        ),
        (
            knows(vec![known(member(), 0)]),
            Some((Why::Unproven, &all, 4)),
        ),
        (
            knows(vec![known(member(), 3)]),
            Some((Why::Unproven, &[range(4, 6)], 1)),
        ),
        // Whoever has seen a record knows that it was committed.
        (
            marked(knows(vec![known(member(), 3)]), 5),
            Some((Why::Unproven, &[range(6, 6)], 0)),
        ),
        (
            knows(vec![floor(known(member(), 0), 2)]),
            Some((Why::Unproven, &[range(3, 6)], 2)),
        ),
        (knows(vec![known(member(), 6)]), None),
        // Records behind the end were never acknowledged.
        (knows(vec![ended(member(), 4, vec![])]), None),
        (
            knows(vec![ended(member(), 5, vec![hole, tail])]),
            Some((Why::Lost, &[range(2, 3), range(6, 6)], 2)),
        ),
        (
            knows(vec![floor(ended(member(), 5, vec![hole]), 2)]),
            Some((Why::Lost, &[range(3, 3)], 1)),
        ),
        (knows(vec![floor(ended(member(), 5, vec![hole]), 5)]), None),
    ] {
        for report in &looks {
            let surplus = report.surplus(&state);
            let found = surplus.epochs.iter();
            let found: Vec<_> = found
                .map(|epoch| (epoch.key, epoch.why, &epoch.ranges[..], epoch.proven))
                .collect();
            let expected =
                expected.map(|(why, ranges, proven)| (member().key, why, ranges, proven));
            assert_eq!(found, Vec::from_iter(expected), "{:?}", state.shards[0]);
        }
    }
}

#[test]
fn a_store_is_ahead_by_what_it_did_and_by_its_last_boot() {
    let d = Memory::default();
    let [_, report] = six_records(&d);
    // The epoch was opened at slot 12, by the boot of slot 1.
    let at = |applied| report.surplus(&state(applied, vec![], vec![]));
    let found = at(11);
    assert_eq!(
        (found.highest_slot, found.last_boot),
        (Slot(12), Some(boot(1)))
    );
    assert!(found.is_ahead());
    assert!(!at(12).is_ahead());

    // A boot that did nothing else is on record as well.
    let mut s = d.open(config()).unwrap();
    call(&mut s, StoreOp::BeginBoot(boot(40))).unwrap();
    call(&mut s, StoreOp::Shutdown).unwrap();
    drop(s);
    for look in [Look::Headers, Look::Records] {
        let report = d.inspect(look).unwrap();
        let ahead = |applied| report.surplus(&state(applied, vec![], vec![])).is_ahead();
        assert_eq!([12, 39, 40].map(ahead), [true, true, false]);
        assert_eq!(report.highest_slot, Slot(12));
    }

    // One that was never used is not.
    let unused = Memory::default();
    drop(unused.open(config()).unwrap());
    let unused = unused.inspect(Look::Records).unwrap();
    let nothing = unused.surplus(&state(0, vec![], vec![]));
    assert!(!nothing.is_ahead() && nothing.epochs.is_empty());
}

#[test]
fn an_epoch_without_a_record_is_told_if_nobody_else_knows_of_it() {
    let d = Memory::default();
    let mut s = running(&d);
    call(&mut s, fence()).unwrap();
    call(&mut s, StoreOp::Shutdown).unwrap();
    drop(s);
    let report = d.inspect(Look::Records).unwrap();
    let forgotten = report.surplus(&knows(vec![]));
    assert!(!forgotten.is_ahead(), "the fence is of slot 30");
    let count = Count {
        epochs: 1,
        ..Count::default()
    };
    let shards = forgotten.shards();
    assert_eq!(
        Vec::from_iter(shards),
        [((ShardId(0), Why::Forgotten), count)]
    );
    let is_known = report.surplus(&knows(vec![known(member(), 0)]));
    assert_eq!(is_known.epochs, []);
}

// What a state says of an epoch, in the words of the test.
#[derive(Debug)]
enum Says {
    Trimmed,
    Open { through: u64 },
    Ended { floor: u64, lost: BTreeSet<u64> },
    Nothing,
}

/// Compares `report` with a few states that are made up from it, offset by
/// offset.
pub(super) fn agrees(report: &Report) {
    for salt in 1..=3 {
        compare(report, salt);
    }
}

fn compare(report: &Report, salt: u64) {
    let mut dice = (report.highest_slot.0 << 8 | salt).wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
    let mut roll = |sides: u64| {
        dice ^= dice << 13;
        dice ^= dice >> 7;
        dice ^= dice << 17;
        (dice >> 9) % sides
    };
    let floor_of = |key: EpochKey| {
        let mut floors = report.floors.iter();
        let floor = floors
            .find(|floor| (floor.key.generation, floor.key.shard) == (key.generation, key.shard));
        match floor {
            Some(floor) if key.epoch < floor.key.epoch => u64::MAX,
            Some(floor) if key.epoch == floor.key.epoch => match floor.trimmed {
                Trimmed::Nothing => 0,
                Trimmed::Through(through) => through.get(),
                Trimmed::Whole => u64::MAX,
            },
            _ => 0,
        }
    };

    // What is there, one record at a time.
    let mut there = BTreeMap::<EpochKey, (Option<Member>, BTreeMap<u64, bool>)>::new();
    let mut add =
        |key, member: Option<Member>, ranges: Vec<OffsetRange>, proven: &dyn Fn(u64) -> bool| {
            let (known, records) = there.entry(key).or_default();
            *known = known.or(member);
            for at in ranges.iter().flat_map(|r| r.first().get()..=r.last().get()) {
                if at > floor_of(key) {
                    *records.entry(at).or_default() |= proven(at);
                }
            }
        };
    for epoch in report
        .epochs
        .iter()
        .filter(|epoch| floor_of(epoch.member.key) < u64::MAX)
    {
        let key = epoch.member.key;
        let vouched: Vec<_> = epoch
            .receipts
            .iter()
            .flat_map(|r| r.ranges.clone())
            .collect();
        let is_vouched = |at| vouched.iter().any(|range| range.contains(off(at)));
        let (ranges, commit) = match &report.checked {
            None => (
                Vec::from_iter(OffsetRange::after(Offset::ZERO, epoch.tail)),
                epoch.committed,
            ),
            Some(checked) => {
                let mut found = checked.startup.epochs.iter();
                let found = found.find(|found| found.key == key).unwrap();
                let mut ranges = found.beyond.clone();
                ranges.extend(OffsetRange::after(found.floor, found.durable));
                (ranges, found.saved_commit.max(epoch.committed))
            }
        };
        let proven = |at| at <= commit.get() || is_vouched(at);
        add(key, Some(epoch.member), ranges, &proven);
    }
    match &report.checked {
        None => {
            for (key, ranges) in &report.copies {
                add(*key, None, ranges.clone(), &|_| true);
            }
        }
        Some(checked) => {
            for copy in &checked.startup.copies {
                add(copy.key, None, vec![copy.range], &|_| true);
            }
        }
    }
    there.retain(|_, (member, records)| member.is_some() || !records.is_empty());

    // A state for each shard: some are trimmed, then come those that it knows,
    // and the last ones came after it.
    let mut generations = report.generations_left.clone();
    generations.extend(report.last_boot.map(|boot| boot.generation));
    let place = |key: &EpochKey| {
        let place = generations.iter().position(|of| *of == key.generation);
        (key.shard, place, key.epoch)
    };
    let mut keys: Vec<_> = there.keys().copied().collect();
    keys.sort_by_key(place);
    let mut says = BTreeMap::new();
    let mut epochs = Vec::new();
    let mut marks = Vec::new();
    for of in keys.chunk_by(|a, b| a.shard == b.shard) {
        let gone = roll(of.len() as u64 + 1) as usize / 2;
        let through = gone + roll((of.len() - gone) as u64 + 1) as usize;
        for (n, key) in of.iter().enumerate() {
            let (member, records) = &there[key];
            let last = records.keys().last().copied().unwrap_or(0);
            // Whoever has only copies does not know who the members were.
            let of_key = Member {
                key: *key,
                sequencer: boot(1),
                replica: boot(1),
            };
            let member = member.unwrap_or(of_key);
            if n < gone && through > gone {
                says.insert(*key, Says::Trimmed);
                continue;
            }
            if n >= through {
                says.insert(*key, Says::Nothing);
                continue;
            }
            let floor = if n == gone { roll(last + 1) } else { 0 };
            if roll(2) == 0 {
                let committed = roll(last + 2);
                let mut epoch = known(member, committed);
                epoch.floor = off(floor);
                let marked = roll(last + 1);
                if marked > committed {
                    marks.push((key.shard, mark(member, marked)));
                }
                epochs.push(epoch);
                let through = committed.max(floor).max(marked);
                says.insert(*key, Says::Open { through });
            } else {
                let end = roll(last + 2).max(floor);
                let mut losses = Vec::new();
                if end > 2 {
                    let first = 1 + roll(end - 1);
                    losses.push(LossRange::bounded(range(first, first + roll(end - first))));
                }
                if roll(2) == 0 {
                    losses.push(LossRange::unknown_tail(off(end + 1)).unwrap());
                }
                let is_lost = |at: &u64| losses.iter().any(|loss| loss.contains(off(*at)));
                let lost = (1..=last).filter(is_lost).collect();
                let mut epoch = ended(member, end, losses);
                epoch.floor = off(floor);
                let whole = epoch.trimmed() == Trimmed::Whole;
                epochs.push(epoch);
                let ended = Says::Ended { floor, lost };
                says.insert(*key, if whole { Says::Trimmed } else { ended });
            }
        }
    }
    let mut state = state(7, generations, epochs);
    for (shard, mark) in marks {
        Arc::make_mut(&mut state.shards[shard.0 as usize])
            .marks
            .push(mark);
    }

    let surplus = report.surplus(&state);
    let mut found = surplus
        .epochs
        .iter()
        .map(|epoch| (epoch.key, epoch))
        .peekable();
    let mut counts = BTreeMap::<_, Count>::new();
    for (key, (_, records)) in &there {
        let (why, is_news): (_, &dyn Fn(u64) -> bool) = match &says[key] {
            Says::Trimmed => (None, &|_| false),
            Says::Nothing => (Some(Why::Forgotten), &|_| true),
            Says::Open { through } => (Some(Why::Unproven), &move |at| at > *through),
            Says::Ended { floor, lost } => (Some(Why::Lost), &move |at| {
                at > *floor && lost.contains(&at)
            }),
        };
        let news: BTreeMap<_, _> = records.iter().filter(|(at, _)| is_news(**at)).collect();
        if news.is_empty() && why != Some(Why::Forgotten) {
            assert!(
                found.peek().is_none_or(|(next, _)| next != key),
                "{key}: {says:?}"
            );
            continue;
        }
        let (at, epoch) = found.next().expect("something is there");
        assert_eq!((at, Some(epoch.why)), (*key, why), "{says:?}");
        assert_eq!(union(epoch.ranges.clone()), epoch.ranges);
        let ranges = epoch.ranges.iter();
        let offsets: Vec<_> = ranges
            .flat_map(|r| r.first().get()..=r.last().get())
            .collect();
        assert_eq!(
            offsets,
            Vec::from_iter(news.keys().map(|at| **at)),
            "{key}: {says:?}"
        );
        let proven = news.values().filter(|proven| ***proven).count() as u64;
        assert_eq!(epoch.proven, proven, "{key}: {says:?}");
        let count = counts.entry((key.shard, epoch.why)).or_default();
        count.epochs += 1;
        count.records += offsets.len() as u64;
        count.proven += proven;
    }
    assert_eq!(found.next(), None);
    assert_eq!(surplus.shards(), counts);
    let startup = report.checked.as_ref().map(|checked| &checked.startup);
    let highest_slot = startup.map_or(report.highest_slot, |startup| startup.highest_slot);
    let expected = Surplus {
        applied: Slot(7),
        highest_slot,
        last_boot: report.last_boot,
        epochs: surplus.epochs.clone(),
    };
    assert_eq!(surplus, expected);
}
