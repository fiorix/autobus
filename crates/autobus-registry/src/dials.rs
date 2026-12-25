//! New connections to the other nodes, as one voter has them opened.
//!
//! The links between nodes can be weeks old. A certificate that has expired
//! since, or a proxy that takes no new connections, shows in none of them.
//! So a voter has a new connection opened to every other node that runs,
//! once per interval, and learns which boot is at the other end.
//!
//! Two that fail in a row are a failed path. What failed while this voter
//! was cut off from the majority shows nothing of the others, so it counts
//! only if there was no cut since the first of the two began and a round that
//! a majority answered has left since the second did.
//!
//! Every node has its place in the interval, which follows from its number
//! and that of the voter. The first dial comes at the first such place. One
//! that failed is repeated at once, and a node that this voter suspects by
//! whatever path is tried every second until it is reached.

use std::collections::BTreeMap;
use std::time::Duration;

use autobus_core::id::{NodeId, Slot};
use autobus_core::peer::PeerId;
use autobus_core::time::MonoTime;

/// How often a node is tried that is suspected and was not reached since.
const RETRY: Duration = Duration::from_secs(1);

/// The other nodes, by when they were dialed and what came of it. It does no
/// IO: [`dial`](Self::dial) says whom to dial, and the answer comes back
/// through [`answered`](Self::answered).
#[derive(Debug, Default)]
pub(crate) struct Dials {
    interval: Duration,
    /// Since when that is the interval.
    since: MonoTime,
    /// How long an answer may take.
    timeout: Duration,
    me: NodeId,
    nodes: BTreeMap<NodeId, Dialed>,
}

#[derive(Debug)]
struct Dialed {
    boot: Slot,
    /// Since when it is known here.
    since: MonoTime,
    /// The question that is not answered yet.
    open: Option<u64>,
    /// When the last dial began.
    last: Option<MonoTime>,
    /// The dials that failed in a row.
    failed: Option<Failed>,
    /// Whether the last one failed after one that did not.
    again: bool,
    /// When the last dial began that this boot answered.
    worked: Option<MonoTime>,
    /// Since when this voter suspects the node.
    suspected: Option<MonoTime>,
}

#[derive(Clone, Copy, Debug)]
struct Failed {
    /// When the first of them began.
    first: MonoTime,
    /// When the one after it did, if that is over.
    second: Option<MonoTime>,
}

impl Dialed {
    fn new(boot: Slot, now: MonoTime) -> Self {
        Self {
            boot,
            since: now,
            open: None,
            last: None,
            failed: None,
            again: false,
            worked: None,
            suspected: None,
        }
    }

    /// Whether this boot was reached, and since it is suspected if it is.
    fn is_reached(&self) -> bool {
        self.failed.is_none() && self.worked.is_some() && self.worked >= self.suspected
    }

    fn begin(&mut self, now: MonoTime, question: u64) {
        self.open = Some(question);
        self.last = Some(now);
        self.again = false;
    }

    fn fail(&mut self) {
        let began = self.last.unwrap_or(self.since);
        self.open = None;
        self.again = self.failed.is_none();
        self.failed = Some(match self.failed {
            None => Failed {
                first: began,
                second: None,
            },
            Some(failed) => Failed {
                second: failed.second.or(Some(began)),
                ..failed
            },
        });
    }

    /// Whether the dials that failed are a failed path, as far as the rounds
    /// up to `end` show that they could have worked.
    fn is_failed(&self, end: MonoTime) -> bool {
        let second = self.failed.and_then(|failed| failed.second);
        second.is_some_and(|second| second <= end)
    }
}

impl Dials {
    /// Has this follow the state: `boots` are those of the other nodes that
    /// run, for `me` to dial.
    pub fn observe(
        &mut self,
        now: MonoTime,
        me: NodeId,
        boots: impl Iterator<Item = (NodeId, Slot)>,
        (interval, timeout): (Duration, Duration),
    ) {
        if self.interval != interval {
            (self.interval, self.since) = (interval, now);
        }
        (self.me, self.timeout) = (me, timeout);
        let mut known = std::mem::take(&mut self.nodes);
        let nodes = boots.map(|(id, boot)| {
            let same = known.remove(&id).filter(|node| node.boot == boot);
            (id, same.unwrap_or_else(|| Dialed::new(boot, now)))
        });
        self.nodes = nodes.collect();
    }

    /// Notes whether this voter suspects `id` by any path.
    pub fn suspect(&mut self, now: MonoTime, id: NodeId, is_suspected: bool) {
        if let Some(node) = self.nodes.get_mut(&id) {
            let since = node.suspected.unwrap_or(now);
            node.suspected = is_suspected.then_some(since);
        }
    }

    /// Forgets what failed of the dials to `id` if that began before `start`.
    /// This voter was cut off until then, and what it reached before that
    /// says no more either.
    pub fn forget(&mut self, id: NodeId, start: MonoTime) {
        if let Some(node) = self.nodes.get_mut(&id)
            && node.failed.is_some_and(|failed| failed.first < start)
        {
            (node.failed, node.worked, node.again) = (None, None, false);
        }
    }

    /// Whether new connections to `id` work, or `None` if they show nothing.
    /// The last round that a majority answered left at `end`.
    pub fn works(&self, id: NodeId, end: MonoTime) -> Option<bool> {
        let node = self.nodes.get(&id)?;
        if node.is_failed(end) {
            Some(false)
        } else {
            node.is_reached().then_some(true)
        }
    }

    /// Begins every dial that is due. `ask` puts the question and names it.
    /// One that nobody answered in time has failed.
    pub fn dial(&mut self, now: MonoTime, mut ask: impl FnMut(NodeId) -> u64) {
        let timeout = self.timeout;
        for node in self.nodes.values_mut() {
            let is_late = node.last.is_some_and(|last| last + timeout <= now);
            if node.open.is_some() && is_late {
                node.fail();
            }
        }
        let nodes = self.nodes.iter();
        let due = nodes.filter(|(id, node)| self.next(**id, node) <= now);
        let due: Vec<NodeId> = due.map(|(id, _)| *id).collect();
        for id in due {
            if let Some(node) = self.nodes.get_mut(&id) {
                node.begin(now, ask(id));
            }
        }
    }

    /// Takes the answer to `question`: the process that answered, or `None`
    /// if nobody did. Another boot than the one looked for says nothing of
    /// that one.
    pub fn answered(&mut self, question: u64, answer: Option<PeerId>) {
        let mut nodes = self.nodes.iter_mut();
        let asked = nodes.find(|(_, node)| node.open == Some(question));
        let Some((id, node)) = asked else {
            return;
        };
        let Some(peer) = answer else {
            return node.fail();
        };
        node.open = None;
        if peer.node == *id && peer.boot == Some(node.boot) {
            node.failed = None;
            node.worked = node.last;
        }
    }

    /// When the next dial is due, or an answer overdue.
    pub fn deadline(&self) -> Option<MonoTime> {
        let nodes = self.nodes.iter().map(|(id, node)| self.next(*id, node));
        nodes.min()
    }

    fn next(&self, id: NodeId, node: &Dialed) -> MonoTime {
        let last = node.last.unwrap_or(node.since);
        if node.open.is_some() {
            return last + self.timeout;
        }
        if node.again {
            return last;
        }
        if let Some(since) = node.suspected.filter(|_| !node.is_reached()) {
            return if node.last < Some(since) {
                since
            } else {
                last + spread(last, id)
            };
        }
        // Of another interval none has missed its place.
        self.place_after(last.max(self.since), id)
    }

    /// The first place of `id` in the interval that comes after `time`.
    fn place_after(&self, time: MonoTime, id: NodeId) -> MonoTime {
        // Numbers in a row get places that divide the interval evenly. So
        // do the nodes that one voter dials, and the voters that dial one
        // node.
        let interval = self.interval.as_nanos().max(1);
        let place = share(interval, id.0.wrapping_add(self.me.0));
        let rounds = (u128::from(time.as_nanos()) + interval - place) / interval;
        let at = place + rounds * interval;
        MonoTime::from_nanos(u64::try_from(at).unwrap_or(u64::MAX))
    }
}

/// How long to wait after a dial that began at `last` and did not reach the
/// node, a second more or less. Several nodes that fell silent together are
/// not dialed together for good.
fn spread(last: MonoTime, id: NodeId) -> Duration {
    let more = share(RETRY.as_nanos() / 2, last.as_nanos().wrapping_add(id.0));
    RETRY * 3 / 4 + Duration::from_nanos(u64::try_from(more).unwrap_or(u64::MAX))
}

/// A part of `span` for `number`. The parts of many numbers in a row are
/// spread evenly over it.
fn share(span: u128, number: u64) -> u128 {
    // The golden section of all numbers. Its multiples never come close to
    // each other early.
    const SECTION: u64 = 0x9E37_79B9_7F4A_7C15;
    (span * u128::from(number.wrapping_mul(SECTION))) >> 64
}
