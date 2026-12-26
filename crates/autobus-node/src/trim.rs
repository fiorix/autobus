//! What a node has to do so that old records can go.
//!
//! Its sequencers tell the registry how far they are committed, now and
//! then. The registry measures the age of that by itself and moves the
//! floors, and the node passes those on to its store.

use std::collections::BTreeMap;
use std::time::Duration;

use autobus_core::id::{Epoch, EpochKey, GenerationId, Offset, ShardId};
use autobus_core::position::LogPoint;
use autobus_core::registry::{Command, RegistryView, Release, ShardView, Trimmed, window_over_ms};
use autobus_core::store::Floor;
use autobus_core::time::MonoTime;

/// The most commits that go into one proposal. It stays well below what one
/// entry of the registry's log can carry.
const MAX_COMMITS: usize = 4_096;

/// The longest pause between two proposals. Shards that are due meanwhile
/// share the next.
const PAUSE: Duration = Duration::from_secs(5);

/// The reports of this node's sequencers on their way to the registry.
#[derive(Debug, Default)]
pub(crate) struct Reports {
    // When the next proposal may be made.
    at: Option<MonoTime>,
}

impl Reports {
    /// When to look again.
    pub fn next_deadline(&self) -> Option<MonoTime> {
        self.at
    }

    /// What to propose at `now`, if anything: the commits of those epochs
    /// for which the registry would take a new mark. Each comes with the
    /// newest timestamp in its own epoch. `latest_ms` is
    /// the latest that a record stamped by now can be of.
    pub fn due(
        &mut self,
        now: MonoTime,
        latest_ms: u64,
        view: &RegistryView,
        commits: impl IntoIterator<Item = Release>,
    ) -> Option<Command> {
        if self.at.is_some_and(|at| now < at) {
            return None;
        }
        let cluster = &view.cluster;
        let every = cluster.settings.mark_every_ms(cluster.max_dedup_window_ms);
        self.at = Some(now + PAUSE.min(Duration::from_millis(every)));
        let commits: Vec<Release> = commits
            .into_iter()
            .filter_map(|release| {
                let shard = view.shard(release.commit.key.shard)?;
                marked(shard, view.time_ms, every, latest_ms, release)
            })
            .take(MAX_COMMITS)
            .collect();
        (!commits.is_empty()).then_some(Command::Released { commits })
    }
}

// What to tell of `release` if the registry would mark it: its epoch is the
// current one, everything before it can be read, it says something new, and
// the last mark is old enough. The registry looks at all of that again.
fn marked(
    shard: &ShardView,
    time_ms: u64,
    every_ms: u64,
    latest_ms: u64,
    release: Release,
) -> Option<Release> {
    let commit = release.commit;
    if shard.current != Some(commit.key) || shard.unresolved().next().is_some() {
        return None;
    }
    let (last, is_due) = match shard.marks.last() {
        Some(mark) => (
            Some(mark.through),
            mark.since_ms
                .is_some_and(|since| time_ms.saturating_sub(since) >= every_ms),
        ),
        None => (shard.floor(), true),
    };
    // Whatever is marked and not in this epoch is before it.
    let is_own = |point: &LogPoint| {
        (point.generation, point.epoch) == (commit.key.generation, commit.key.epoch)
    };
    let own = last.filter(is_own);
    let is_news = own.is_none_or(|last| last.offset < commit.committed);
    // The mark is also the first for the end of the epoch before. Its
    // records were stamped by another node, and all of them before now.
    let newest_ms = match own {
        Some(_) => release.newest_ms,
        None => release.newest_ms.max(latest_ms),
    };
    (is_due && is_news).then_some(Release { commit, newest_ms })
}

/// What the store was last told of each shard, by generation.
#[derive(Debug, Default)]
pub(crate) struct Floors(BTreeMap<(GenerationId, ShardId), Floor>);

impl Floors {
    /// The floors in `view` that the store has not been told.
    pub fn news(&self, view: &RegistryView) -> Vec<Floor> {
        let shards = view.shards.iter();
        shards
            .flat_map(|shard| floors_of(&view.cluster.generations, shard))
            .filter(|floor| self.0.get(&place(floor)) != Some(floor))
            .collect()
    }

    /// The store has taken `floors`.
    pub fn told(&mut self, floors: Vec<Floor>) {
        let floors = floors.into_iter();
        self.0.extend(floors.map(|floor| (place(&floor), floor)));
    }
}

fn place(floor: &Floor) -> (GenerationId, ShardId) {
    (floor.key.generation, floor.key.shard)
}

// How far `shard` is trimmed. A floor speaks of its own generation only, so
// there is one more for each of `generations` that nothing is left of.
fn floors_of(generations: &[GenerationId], shard: &ShardView) -> impl Iterator<Item = Floor> {
    let first = shard.epochs.first();
    let trimmed = first.map(|first| (first.key, first.trimmed()));
    let own = trimmed
        .filter(|(key, trimmed)| key.epoch != Epoch::FIRST || *trimmed != Trimmed::Nothing)
        .map(|(key, trimmed)| Floor { key, trimmed });
    let gone = first
        .and_then(|first| {
            let generation = first.key.generation;
            generations.iter().position(|g| *g == generation)
        })
        .unwrap_or(0);
    let gone = generations[..gone].iter().map(|generation| Floor {
        key: EpochKey {
            generation: *generation,
            shard: shard.shard,
            epoch: Epoch::MAX,
        },
        trimmed: Trimmed::Whole,
    });
    gone.chain(own)
}

/// From where on the epoch `key` can still have message IDs inside their
/// window of `window_ms`, which began when their records were committed.
/// What was marked that long ago was committed before that. `None` where
/// the whole epoch was.
pub(crate) fn ids_after(
    view: &RegistryView,
    shard: &ShardView,
    key: EpochKey,
    window_ms: u64,
) -> Option<Offset> {
    let age = window_over_ms(window_ms);
    let over = shard.marks.iter().rev().find(|mark| {
        mark.through.generation == key.generation
            && mark
                .since_ms
                .is_some_and(|since| view.time_ms.saturating_sub(since) >= age)
    });
    let floor = shard.epoch(key).map_or(Offset::ZERO, |epoch| epoch.floor);
    match over.map(|mark| mark.through) {
        Some(through) if key.epoch < through.epoch => None,
        Some(through) if key.epoch == through.epoch => Some(floor.max(through.offset)),
        _ => Some(floor),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use autobus_core::id::{ClusterId, Incarnation, NodeId, ReplicaId, Slot};
    use autobus_core::registry::{
        ClusterView, CommitReport, Decision, EpochView, Mark, Phase, Settings,
    };

    use super::*;

    const GENERATION: GenerationId = GenerationId([7; 16]);
    const HOUR: u64 = 3_600_000;
    // With the default retention of three days, a mark every so often.
    const EVERY: u64 = 72 * HOUR / 16;

    fn offset(value: u64) -> Offset {
        Offset::new(value).expect("offset")
    }

    fn key(epoch: u32) -> EpochKey {
        EpochKey {
            generation: GENERATION,
            shard: ShardId(0),
            epoch: Epoch::new(epoch).expect("epoch"),
        }
    }

    fn me() -> Incarnation {
        Incarnation {
            generation: GENERATION,
            node: NodeId(1),
            boot_slot: Slot(5),
        }
    }

    // Epoch `number`: recovered with its end at 10, or open.
    fn epoch(number: u32, phase: Phase, floor: u64) -> EpochView {
        let decision = (phase == Phase::Recovered).then(|| Decision {
            decided_at: Slot(20),
            version: 0,
            end: offset(10),
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: None,
        });
        EpochView {
            key: key(number),
            sequencer: me(),
            replicas: vec![me()],
            dedup_window_ms: 120_000,
            created: Slot(8),
            floor: offset(floor),
            superseded: (phase != Phase::Open).then_some(Slot(9)),
            phase,
            last_transition_ms: 0,
            fenced: Vec::new(),
            committed_prefix: offset(10),
            durable: vec![offset(10)],
            recovered: decision.as_ref().map(|_| Slot(21)),
            decision,
            stopped: true,
            locations: Vec::new(),
            lacking: Vec::new(),
            evidence: Arc::default(),
        }
    }

    fn mark(epoch: u32, at: u64, since_ms: Option<u64>) -> Mark {
        Mark {
            through: LogPoint {
                generation: GENERATION,
                epoch: Epoch::new(epoch).expect("epoch"),
                offset: offset(at),
            },
            since_ms,
            newest_ms: 0,
        }
    }

    fn view(time_ms: u64, epochs: Vec<EpochView>, marks: Vec<Mark>) -> RegistryView {
        RegistryView {
            applied: Slot(40),
            time_ms,
            tick_seq: 0,
            cluster: Arc::new(ClusterView {
                cluster_id: ClusterId([1; 16]),
                cluster_version: 1,
                generations: vec![GENERATION],
                begins: vec![Slot(0)],
                destroyed: std::collections::BTreeSet::new(),
                admins_only: false,
                shard_count: 1,
                max_payload: 1,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                voters: vec![ReplicaId(1)],
                change: None,
                configured: Slot(0),
                elected: Slot(0),
                rebalance: None,
            }),
            nodes: Arc::default(),
            keys: Arc::default(),
            tokens: Arc::default(),
            shards: vec![Arc::new(ShardView {
                shard: ShardId(0),
                current: epochs.last().map(|epoch| epoch.key),
                epochs: epochs.into_iter().map(Arc::new).collect(),
                high_water: None,
                trim: None,
                earlier_trims: Vec::new(),
                trim_ms: 0,
                marks,
                store_gate: None,
                write_cap: None,
                id_hold: None,
            })],
        }
    }

    // The clock of this node, and the timestamp of the last record it gave.
    const WALL: u64 = 1_900_000_000_000;
    const NEWEST: u64 = WALL - 700;

    fn commit(epoch: u32, at: u64) -> Release {
        Release {
            commit: CommitReport {
                key: key(epoch),
                sequencer: me(),
                committed: offset(at),
            },
            newest_ms: NEWEST,
        }
    }

    // The timestamp that the registry of `view` is told with `release`, if
    // it is told.
    fn newest(view: &RegistryView, release: Release) -> Option<u64> {
        let due = Reports::default().due(MonoTime::ZERO, WALL, view, [release])?;
        let Command::Released { commits } = due else {
            panic!("{due:?}");
        };
        assert_eq!(commits.len(), 1);
        assert_eq!(commits[0].commit, release.commit);
        Some(commits[0].newest_ms)
    }

    fn told(view: &RegistryView, release: Release) -> bool {
        newest(view, release).is_some()
    }

    #[test]
    fn a_mark_covers_the_timestamps_of_what_came_before_its_epoch() {
        let epochs = || vec![epoch(1, Phase::Recovered, 0), epoch(2, Phase::Open, 0)];
        // The last of the first epoch was given by another node.
        let first = view(EVERY, epochs(), vec![mark(1, 5, Some(0))]);
        assert_eq!(newest(&first, commit(2, 3)), Some(WALL));
        let second = view(EVERY, epochs(), vec![mark(2, 1, Some(0))]);
        assert_eq!(newest(&second, commit(2, 3)), Some(NEWEST));
        // A clock that was set back does not hide its own records.
        let ahead = Release {
            newest_ms: WALL + 9,
            ..commit(2, 3)
        };
        assert_eq!(newest(&first, ahead), Some(WALL + 9));
        // Nothing came before the first epoch.
        let only = view(0, vec![epoch(1, Phase::Open, 0)], vec![]);
        assert_eq!(newest(&only, commit(1, 1)), Some(NEWEST));
    }

    #[test]
    fn a_new_generation_is_told_from_its_first_epoch_on() {
        let later = GenerationId([0x77; 16]);
        assert_ne!(later, GENERATION);
        let mut open = epoch(1, Phase::Open, 0);
        open.key.generation = later;
        let epochs = vec![epoch(5, Phase::Recovered, 0), open];
        let view = view(EVERY, epochs, vec![mark(5, 100, Some(0))]);
        let mut release = commit(1, 2);
        release.commit.key.generation = later;
        assert_eq!(newest(&view, release), Some(WALL));
    }

    #[test]
    fn a_commit_is_told_when_it_gives_a_new_mark() {
        let first = |marks| view(EVERY, vec![epoch(1, Phase::Open, 0)], marks);
        // Nothing is committed, and nothing came before.
        assert!(!told(&first(vec![]), commit(1, 0)));
        assert!(told(&first(vec![]), commit(1, 1)));
        // The last mark is new, or its time has not even begun.
        assert!(!told(&first(vec![mark(1, 3, Some(1))]), commit(1, 9)));
        assert!(!told(&first(vec![mark(1, 3, None)]), commit(1, 9)));
        assert!(told(&first(vec![mark(1, 3, Some(0))]), commit(1, 9)));
        assert!(!told(&first(vec![mark(1, 9, Some(0))]), commit(1, 9)));
        // What is trimmed already is no news.
        let floor = view(0, vec![epoch(1, Phase::Open, 9)], vec![]);
        assert!(!told(&floor, commit(1, 9)) && told(&floor, commit(1, 10)));
    }

    #[test]
    fn an_empty_epoch_is_told_for_what_came_before_it() {
        let both = |phase| {
            let epochs = vec![epoch(1, phase, 0), epoch(2, Phase::Open, 0)];
            view(EVERY, epochs, vec![mark(1, 5, Some(0))])
        };
        assert!(told(&both(Phase::Recovered), commit(2, 0)));
        // Not while anything before it can still change.
        for phase in [Phase::Closing, Phase::Fenced, Phase::Decided] {
            assert!(!told(&both(phase), commit(2, 7)), "{phase:?}");
        }
        // Nor by who has been replaced.
        assert!(!told(&both(Phase::Recovered), commit(1, 9)));
    }

    #[test]
    fn reports_wait_for_each_other() {
        let view = view(0, vec![epoch(1, Phase::Open, 0)], vec![]);
        let mut reports = Reports::default();
        assert_eq!(reports.next_deadline(), None);
        assert!(reports.due(MonoTime::ZERO, WALL, &view, []).is_none());
        let at = |ms| MonoTime::from_millis(ms);
        assert_eq!(reports.next_deadline(), Some(at(5_000)));
        assert!(
            reports
                .due(at(4_999), WALL, &view, [commit(1, 1)])
                .is_none()
        );
        assert!(
            reports
                .due(at(5_000), WALL, &view, [commit(1, 1)])
                .is_some()
        );
        // One command does not grow without bounds.
        let many = std::iter::repeat_n(commit(1, 1), MAX_COMMITS + 1);
        let Some(Command::Released { commits }) = reports.due(at(10_000), WALL, &view, many) else {
            panic!("nothing is due");
        };
        assert_eq!(commits.len(), MAX_COMMITS);
    }

    #[test]
    fn a_store_is_told_of_a_floor_once() {
        let mut floors = Floors::default();
        let of = |epochs| view(0, epochs, vec![]);
        assert_eq!(floors.news(&of(vec![epoch(1, Phase::Open, 0)])), []);
        let part = of(vec![
            epoch(1, Phase::Recovered, 4),
            epoch(2, Phase::Open, 0),
        ]);
        let news = floors.news(&part);
        let floor = |number, trimmed| Floor {
            key: key(number),
            trimmed,
        };
        assert_eq!(news, [floor(1, Trimmed::Through(offset(4)))]);
        // It is told again for as long as it has not taken it.
        assert_eq!(floors.news(&part), news);
        floors.told(news);
        assert_eq!(floors.news(&part), []);
        // The first epoch is gone, and nothing of the second is trimmed.
        let gone = of(vec![epoch(2, Phase::Open, 0)]);
        assert_eq!(floors.news(&gone), [floor(2, Trimmed::Nothing)]);
        let all = of(vec![epoch(1, Phase::Recovered, 10)]);
        assert_eq!(floors.news(&all), [floor(1, Trimmed::Whole)]);
    }

    #[test]
    fn a_store_is_told_when_nothing_is_left_of_a_generation() {
        let next = GenerationId([0x03; 16]);
        let later = |number, floor| {
            let mut later = epoch(number, Phase::Open, floor);
            later.key.generation = next;
            later
        };
        let of = |epochs| {
            let mut view = view(0, epochs, vec![]);
            Arc::make_mut(&mut view.cluster).generations = vec![GENERATION, next];
            view
        };
        let mut floors = Floors::default();
        // Something of the first generation is left, or nothing was there.
        let both = of(vec![epoch(4, Phase::Recovered, 3), later(1, 0)]);
        let part = Floor {
            key: key(4),
            trimmed: Trimmed::Through(offset(3)),
        };
        assert_eq!(floors.news(&both), [part]);
        assert_eq!(floors.news(&of(vec![])), []);
        floors.told(vec![part]);

        let whole = Floor {
            key: key(Epoch::MAX.get()),
            trimmed: Trimmed::Whole,
        };
        assert_eq!(floors.news(&of(vec![later(1, 0)])), [whole]);
        floors.told(vec![whole]);
        assert_eq!(floors.news(&of(vec![later(1, 0)])), []);
        // The epochs of the next one count from the start again, and do not
        // take back what was said of the first.
        let own = Floor {
            key: later(2, 0).key,
            trimmed: Trimmed::Nothing,
        };
        assert_eq!(floors.news(&of(vec![later(2, 0)])), [own]);
        floors.told(vec![own]);
        assert_eq!(floors.news(&of(vec![later(2, 0)])), []);
    }

    #[test]
    fn ids_are_looked_for_where_their_window_can_still_be_open() {
        // The window of two minutes, with the margin of a sixty-fourth.
        let over = 121_875;
        let from = |time_ms, marks: Vec<Mark>, number| {
            let epochs = vec![epoch(1, Phase::Recovered, 2), epoch(2, Phase::Open, 0)];
            let view = view(time_ms, epochs, marks);
            ids_after(&view, &view.shards[0], key(number), 120_000)
        };
        // No mark is old enough: all that is retained.
        assert_eq!(from(over, vec![], 1), Some(offset(2)));
        for since in [None, Some(1)] {
            assert_eq!(from(over, vec![mark(1, 6, since)], 1), Some(offset(2)));
        }
        assert_eq!(from(over, vec![mark(1, 6, Some(0))], 1), Some(offset(6)));
        // The newest that is old enough counts.
        let marks = vec![
            mark(1, 4, Some(0)),
            mark(1, 6, Some(1)),
            mark(1, 9, Some(2)),
        ];
        assert_eq!(from(over + 1, marks, 1), Some(offset(6)));
        // A mark in the epoch after it was made once this one had ended.
        assert_eq!(from(over, vec![mark(2, 0, Some(0))], 1), None);
        assert_eq!(from(over, vec![mark(2, 0, Some(0))], 2), Some(Offset::ZERO));
        assert_eq!(from(over, vec![mark(1, 9, Some(0))], 2), Some(Offset::ZERO));
    }
}
