//! The records that are due, each at a time that is fixed before it begins.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::mpsc::{Receiver, TryRecvError, sync_channel};
use std::thread;
use std::time::{Duration, Instant};

use autobus_core::hash::shard_of;
use autobus_core::id::{Epoch, EpochKey, Incarnation, Member, Offset};
use autobus_core::position::Position;
use autobus_core::queue::QueueName;
use autobus_core::record::{Record, RecordFields};
use autobus_core::store::Append;
use bytes::Bytes;

use crate::{SHARDS, Shape};

/// Records are due this many times a second, all those of a shard at once, as
/// a sequencer sends them.
pub const TICKS: u64 = 1_000;

/// 2026-01-01, in milliseconds.
const START_MS: u64 = 1_767_225_600_000;

/// How many threads make records, and how many ticks each is ahead.
const MAKERS: u64 = 3;
const AHEAD: usize = 32;

pub fn offset(n: u64) -> Offset {
    Offset::new(n).expect("an offset")
}

/// One shard, and how many records it gets while each queue gets one.
pub struct Lane {
    pub member: Member,
    pub each_round: u64,
}

struct Queue {
    name: QueueName,
    lane: usize,
    // Which of the records of a round in its lane this queue has.
    rank: u64,
}

/// The queues take turns, so what every record is follows from its number.
pub struct Load {
    shape: Shape,
    /// How many a second.
    pub rate: u64,
    pub lanes: Vec<Lane>,
    queues: Vec<Queue>,
    noise: Vec<u8>,
}

impl Load {
    /// Queues of `boot` in the lower half of all shards, or in the upper one
    /// if they are `old`.
    pub fn new(shape: Shape, rate: u64, boot: Incarnation, old: bool) -> Self {
        let mut lanes: Vec<Lane> = Vec::new();
        let mut of_shard = BTreeMap::new();
        let mut queues = Vec::new();
        for n in 0u64.. {
            if queues.len() == shape.queues {
                break;
            }
            let name = QueueName::new(&format!("speed.{n}")).expect("a name");
            let shard = shard_of(&name, 2 * SHARDS);
            if (shard.0 >= SHARDS) != old {
                continue;
            }
            let lane = *of_shard.entry(shard).or_insert_with(|| {
                let key = EpochKey {
                    generation: boot.generation,
                    shard,
                    epoch: Epoch::FIRST,
                };
                lanes.push(Lane {
                    member: Member {
                        key,
                        sequencer: boot,
                        replica: boot,
                    },
                    each_round: 0,
                });
                lanes.len() - 1
            });
            let rank = lanes[lane].each_round;
            lanes[lane].each_round += 1;
            queues.push(Queue { name, lane, rank });
        }
        // Something that a disk cannot make smaller.
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let noise = std::iter::repeat_with(|| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state.to_le_bytes()
        });
        Self {
            shape,
            rate,
            lanes,
            queues,
            noise: noise.take(1 << 17).flatten().collect(),
        }
    }

    /// The records before `tick`, of all queues.
    pub fn before(&self, tick: u64) -> u64 {
        (u128::from(tick) * u128::from(self.rate) / u128::from(TICKS)) as u64
    }

    pub fn queues(&self) -> usize {
        self.queues.len()
    }

    /// Queue `at` with its epoch, and the last offset of that once there are
    /// `records` of all queues.
    pub fn queue(&self, at: usize, records: u64) -> (&QueueName, EpochKey, u64) {
        let queue = &self.queues[at];
        let lane = &self.lanes[queue.lane];
        let rounds = records / self.queues.len() as u64;
        (&queue.name, lane.member.key, rounds * lane.each_round)
    }

    /// What is due at `tick`, by lane.
    pub fn due(&self, tick: u64) -> Vec<(usize, Append)> {
        let mut lanes: BTreeMap<usize, Vec<Record>> = BTreeMap::new();
        for n in self.before(tick)..self.before(tick + 1) {
            let queue = &self.queues[(n % self.queues.len() as u64) as usize];
            let record = self.record(n, tick, queue);
            lanes.entry(queue.lane).or_default().push(record);
        }
        let append = |(lane, records): (usize, Vec<Record>)| {
            let member = self.lanes[lane].member;
            let first = records[0].position().offset().get();
            let append = Append {
                member,
                required_slot: member.replica.boot_slot,
                committed: offset(first - 1),
                records,
            };
            (lane, append)
        };
        lanes.into_iter().map(append).collect()
    }

    fn record(&self, n: u64, tick: u64, queue: &Queue) -> Record {
        let round = n / self.queues.len() as u64;
        let at = round * self.lanes[queue.lane].each_round + queue.rank + 1;
        self.make(queue, at, n, tick, self.shape.bytes)
    }

    fn make(&self, queue: &Queue, at: u64, n: u64, ms: u64, bytes: usize) -> Record {
        let key = self.lanes[queue.lane].member.key;
        let from = (n.wrapping_mul(7_919) as usize) % (self.noise.len() - bytes);
        Record::new(RecordFields {
            position: Position::new(key.generation, key.epoch, offset(at)).expect("a position"),
            queue: queue.name.clone(),
            timestamp_ms: START_MS + ms,
            // As long as a UUID.
            msg_id: self.shape.ids.then(|| Bytes::from(format!("{n:036x}"))),
            headers: Bytes::new(),
            payload: Bytes::copy_from_slice(&self.noise[from..][..bytes]),
        })
    }

    /// What `lane` gets in second `at` if that is `each` records in every one,
    /// all of one queue.
    pub fn second(&self, lane: usize, at: u64, each: u64, bytes: usize) -> Append {
        let queue = self.queues.iter().find(|queue| queue.lane == lane);
        let queue = queue.expect("no lane is without a queue");
        let before = at * each;
        let record = |n| self.make(queue, n + 1, n, at * 1_000, bytes);
        let member = self.lanes[lane].member;
        Append {
            member,
            required_slot: member.replica.boot_slot,
            committed: offset(before),
            records: (before..before + each).map(record).collect(),
        }
    }
}

/// Makes the records ahead of time on threads of their own, so that whoever
/// drives the store has no more to do than in a node.
pub struct Makers {
    ready: Vec<Receiver<Vec<(usize, Append)>>>,
    next: u64,
    /// How long the store had to wait for its records. With more than a
    /// little of that a point says nothing of the store.
    pub late: Duration,
}

impl Makers {
    /// For the ticks from 0 to `ticks`.
    pub fn start(load: &Arc<Load>, ticks: u64) -> Self {
        let make = |first: u64| {
            let (to, ready) = sync_channel(AHEAD);
            let load = Arc::clone(load);
            let work = move || {
                for tick in (first..ticks).step_by(MAKERS as usize) {
                    // Nobody wants them any more once the point is over.
                    if to.send(load.due(tick)).is_err() {
                        return;
                    }
                }
            };
            let named = thread::Builder::new().name(format!("make-{first}"));
            named.spawn(work).expect("a thread");
            ready
        };
        Self {
            ready: (0..MAKERS).map(make).collect(),
            next: 0,
            late: Duration::ZERO,
        }
    }

    /// What is due at the next tick. `None` after the last one.
    pub fn next(&mut self) -> Option<Vec<(usize, Append)>> {
        let ready = &self.ready[(self.next % MAKERS) as usize];
        self.next += 1;
        match ready.try_recv() {
            Ok(due) => Some(due),
            Err(TryRecvError::Disconnected) => None,
            Err(TryRecvError::Empty) => {
                let since = Instant::now();
                let due = ready.recv().ok();
                self.late += since.elapsed();
                due
            }
        }
    }
}
