//! New connections to the other nodes, as one voter has them opened.
//!
//! The links between nodes can be weeks old. A certificate that has expired
//! since, or a proxy that takes no new connections, shows in none of them.
//! So a voter has a new connection opened to every other node that runs,
//! once per interval, and learns which boot is at the other end.
//!
//! Two that fail in a row are a failed path, but only if somebody was reached
//! on a new connection between the two. Otherwise what fails can be this
//! voter, or something that all nodes share, like the authority that signed
//! their certificates. Then every voter would report every node, and a cluster
//! that goes on over the links it has would stop. Whoever was reached before
//! the first of the two shows nothing either: what they share can have failed
//! since.
//!
//! A voter that waits for this proof looks for it, with one more dial per
//! second. First it tries others that nothing speaks against until one
//! answers, and then again the ones that failed before that.
//!
//! One that is reached shows that this voter can open connections, but not that
//! each of the others is itself at fault. Certificates can expire one after the
//! other, and a node whose own has expired still reaches the rest. If one good
//! node were enough, all the others would be down in the end, although every
//! link lives. So failed dials count only as long as this voter reaches at
//! least half of the nodes whose links live. Below that they count against
//! nobody, not even against whom it reported before, and an operator has to
//! know: the links that are up hide it until something restarts. They count
//! again once half were reached for a whole interval, and only those that fail
//! after that. Without this pause the nodes that fail would come and go with
//! every dial of one that is reached now and then.
//!
//! What failed while this voter was cut off from the majority shows nothing of
//! the others. So all of this counts only if there was no cut since the first
//! dial that failed began, and once a round that a majority answered has left
//! since the last one that is needed did.
//!
//! The host opens the connections and says of each what came of it, also when
//! nobody answered. If it says nothing at all, it is busy itself, and that
//! shows nothing of the other node. Such a dial neither works nor fails. It is
//! made again.
//!
//! Every node has its place in the interval, which follows from its number
//! and that of the voter. The first dial comes at the first such place. One
//! that failed is repeated after a few seconds. What restarts can fail for a
//! moment, and the two should not both fall into it. A node that this voter
//! suspects by whatever path is tried every second until it is reached.

use std::collections::BTreeMap;
use std::time::Duration;

use autobus_core::id::{NodeId, Paths, Slot};
use autobus_core::peer::PeerId;
use autobus_core::registry::Reached;
use autobus_core::time::MonoTime;

/// How often a node is tried that is suspected and was not reached since.
const RETRY: Duration = Duration::from_secs(1);
/// The longest wait before a dial that failed is made again.
const LONGEST_PAUSE: Duration = Duration::from_secs(3);
/// How long the host may take to say who answers at the address of a node.
///
/// Its loop has to take the question and then the answer, and between the two
/// it tries for three seconds. A loop counts as hanging once a round takes ten,
/// and then nobody hears this node any more. So whatever the host has not said
/// by now, it will not say while this voter matters to anybody. This is about
/// the own node, so it does not follow from how long another may be silent.
pub(crate) const HOST_WAIT: Duration = Duration::from_secs(25);

/// The other nodes, by when they were dialed and what came of it. It does no
/// IO: [`dial`](Self::dial) says whom to dial, and the answer comes back
/// through [`answered`](Self::answered).
#[derive(Debug, Default)]
pub(crate) struct Dials {
    interval: Duration,
    /// Since when that is the interval.
    since: MonoTime,
    me: NodeId,
    nodes: BTreeMap<NodeId, Dialed>,
    /// When the last dial began that somebody answered.
    reached: Option<MonoTime>,
    /// When somebody was last dialed for a proof.
    looked: Option<MonoTime>,
    /// Whether too few are reached for a failure to count.
    is_void: bool,
    /// Since when it is enough again, if it is not over yet.
    enough: Option<MonoTime>,
}

/// How many nodes new connections reach, of those whose links live.
#[derive(Debug, Default)]
struct Reach {
    /// The last dial to these was answered, or the one before it.
    reached: u32,
    /// The last two to these were not.
    missed: u32,
    of: u32,
}

impl Reach {
    fn is_enough(&self) -> bool {
        self.of > 0 && u64::from(self.reached) * 2 >= self.of.into()
    }

    fn is_too_few(&self) -> bool {
        u64::from(self.missed) * 2 > self.of.into()
    }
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
    /// How the last ones ended, whatever boot answered.
    ended: Ended,
    /// When the last dial began that this boot answered.
    worked: Option<MonoTime>,
    /// Since when this voter suspects the node.
    suspected: Option<MonoTime>,
    /// Whether a link to it is silent.
    is_silent: bool,
}

#[derive(Clone, Copy, Debug)]
enum Ended {
    /// None has ended yet, or it says nothing any more.
    Unknown,
    Answered,
    /// One has failed. That can have been a short moment, so it shows nothing
    /// new of a node that was reached before it.
    FailedOnce {
        was_reached: bool,
    },
    /// Two or more have failed in a row. The second one began then.
    FailedTwice(MonoTime),
}

#[derive(Clone, Copy, Debug)]
struct Failed {
    /// When the first of them began.
    first: MonoTime,
    /// When the one after it did, if that is over.
    second: Option<MonoTime>,
    /// Whether anybody was reached after the first and before the last one
    /// began.
    is_vouched: bool,
    /// When the first one began that failed after somebody was reached.
    proven: Option<MonoTime>,
}

impl Dialed {
    fn new(boot: Slot, now: MonoTime) -> Self {
        Self {
            boot,
            since: now,
            open: None,
            last: None,
            failed: None,
            ended: Ended::Unknown,
            worked: None,
            suspected: None,
            is_silent: false,
        }
    }

    /// Whether this boot was reached, and since it is suspected if it is.
    fn is_reached(&self) -> bool {
        self.failed.is_none() && self.worked.is_some() && self.worked >= self.suspected
    }

    /// Begins the next dial. The last one that somebody answered began when
    /// `reached` says.
    fn begin(&mut self, now: MonoTime, question: u64, reached: Option<MonoTime>) {
        self.open = Some(question);
        self.last = Some(now);
        if let Some(failed) = &mut self.failed {
            failed.is_vouched = reached >= Some(failed.first);
        }
    }

    fn fail(&mut self) {
        let began = self.last.unwrap_or(self.since);
        self.open = None;
        self.ended = match self.ended {
            Ended::Unknown => Ended::FailedOnce { was_reached: false },
            Ended::Answered => Ended::FailedOnce { was_reached: true },
            Ended::FailedOnce { .. } => Ended::FailedTwice(began),
            Ended::FailedTwice(second) => Ended::FailedTwice(second),
        };
        self.failed = Some(match self.failed {
            None => Failed {
                first: began,
                second: None,
                is_vouched: false,
                proven: None,
            },
            Some(failed) => Failed {
                second: failed.second.or(Some(began)),
                proven: failed.proven.or(failed.is_vouched.then_some(began)),
                ..failed
            },
        });
    }

    /// Whether the dials that failed are a failed path, as far as the rounds
    /// up to `end` show that they could have worked.
    fn is_failed(&self, end: MonoTime) -> bool {
        let proven = self.failed.and_then(|failed| failed.proven);
        proven.is_some_and(|proven| proven <= end)
    }

    /// Since when it fails, if nothing shows whose fault that is and no answer
    /// is on its way that could.
    fn unproven(&self) -> Option<MonoTime> {
        let failed = self
            .failed
            .filter(|_| self.open.is_none() && !matches!(self.ended, Ended::Answered))?;
        let is_open = failed.second.is_some() && failed.proven.is_none();
        is_open.then_some(failed.first)
    }
}

impl Dials {
    /// Has this follow the state: `boots` are those of the other nodes that
    /// run, for `me` to dial once per `interval`.
    pub fn observe(
        &mut self,
        now: MonoTime,
        me: NodeId,
        boots: impl Iterator<Item = (NodeId, Slot)>,
        interval: Duration,
    ) {
        if self.interval != interval {
            (self.interval, self.since) = (interval, now);
        }
        self.me = me;
        let mut known = std::mem::take(&mut self.nodes);
        let nodes = boots.map(|(id, boot)| {
            let same = known.remove(&id).filter(|node| node.boot == boot);
            (id, same.unwrap_or_else(|| Dialed::new(boot, now)))
        });
        self.nodes = nodes.collect();
    }

    /// Notes by which paths this voter suspects `id`.
    pub fn suspect(&mut self, now: MonoTime, id: NodeId, paths: Paths) {
        if let Some(node) = self.nodes.get_mut(&id) {
            let since = node.suspected.unwrap_or(now);
            node.suspected = (paths != Paths::NONE).then_some(since);
            node.is_silent = paths.contains(Paths::HEARTBEAT) || paths.contains(Paths::PROBE);
        }
    }

    /// Forgets what failed of the dials to `id` if that began before `start`.
    /// This voter was cut off until then, and what it reached before that
    /// says no more either.
    pub fn forget(&mut self, id: NodeId, start: MonoTime) {
        if let Some(node) = self.nodes.get_mut(&id)
            && node.failed.is_some_and(|failed| failed.first < start)
        {
            (node.failed, node.worked) = (None, None);
            if !matches!(node.ended, Ended::Answered) {
                node.ended = Ended::Unknown;
            }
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

    /// Judges whether enough nodes are reached for a failure to count. The last
    /// round that a majority answered left at `end`.
    pub fn weigh(&mut self, now: MonoTime, end: MonoTime) {
        let reach = self.reach(end);
        self.is_void |= reach.is_too_few();
        if !self.is_void {
            return;
        }
        if !reach.is_enough() {
            self.enough = None;
        } else if *self.enough.get_or_insert(now) + self.interval <= now {
            (self.is_void, self.enough) = (false, None);
            for node in self.nodes.values_mut() {
                if let Some(failed) = &mut node.failed {
                    failed.proven = None;
                }
            }
        }
    }

    /// Whether a dial that fails counts against the node.
    pub fn count(&self) -> bool {
        !self.is_void
    }

    /// How many are reached if they are too few, and otherwise `Some(None)`.
    /// `None` if neither has shown.
    pub fn too_few(&self, end: MonoTime) -> Option<Option<Reached>> {
        let reach = self.reach(end);
        let few = self.is_void.then_some(Reached {
            nodes: reach.reached,
            of: reach.of,
        });
        (self.is_void || reach.is_enough()).then_some(few)
    }

    fn reach(&self, end: MonoTime) -> Reach {
        let mut reach = Reach::default();
        for node in self.nodes.values().filter(|node| !node.is_silent) {
            reach.of += 1;
            match node.ended {
                Ended::Answered | Ended::FailedOnce { was_reached: true } => reach.reached += 1,
                Ended::FailedTwice(second) if second <= end => reach.missed += 1,
                _ => {}
            }
        }
        reach
    }

    /// Begins every dial that is due. `ask` puts the question and names it.
    /// One that the host said nothing of in time is made again.
    pub fn dial(&mut self, now: MonoTime, mut ask: impl FnMut(NodeId) -> u64) {
        let nodes = self.nodes.iter();
        let due = nodes.filter(|(id, node)| self.next(**id, node) <= now);
        let due: Vec<NodeId> = due.map(|(id, _)| *id).collect();
        for id in due {
            self.begin(now, id, &mut ask);
        }
        if let Some((id, at)) = self.proof()
            && at <= now
        {
            self.looked = Some(now);
            self.begin(now, id, &mut ask);
        }
    }

    fn begin(&mut self, now: MonoTime, id: NodeId, ask: &mut impl FnMut(NodeId) -> u64) {
        if let Some(node) = self.nodes.get_mut(&id) {
            node.begin(now, ask(id), self.reached);
        }
    }

    /// Takes the answer to `question`: the process that answered, or `None`
    /// if nobody did. Another boot than the one looked for says nothing of
    /// that one, but it was reached. An answer to a dial that was made again
    /// since is not heard.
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
        self.reached = self.reached.max(node.last);
        node.ended = Ended::Answered;
        if peer.node == *id && peer.boot == Some(node.boot) {
            node.failed = None;
            node.worked = node.last;
        }
    }

    /// When the next dial is due.
    pub fn deadline(&self) -> Option<MonoTime> {
        let nodes = self.nodes.iter().map(|(id, node)| self.next(*id, node));
        nodes.chain(self.proof().map(|(_, at)| at)).min()
    }

    fn next(&self, id: NodeId, node: &Dialed) -> MonoTime {
        let last = node.last.unwrap_or(node.since);
        if node.open.is_some() {
            return last + HOST_WAIT;
        }
        if let Some(since) = node.suspected.filter(|_| !node.is_reached()) {
            return if node.last < Some(since) {
                since
            } else {
                last + spread(last, id)
            };
        }
        if matches!(node.ended, Ended::FailedOnce { .. }) {
            // Something that restarts can fail for a moment. A second dial in
            // that same moment would tell nothing new.
            return last + LONGEST_PAUSE.min(self.interval / 20);
        }
        // Of another interval none has missed its place.
        self.place_after(last.max(self.since), id)
    }

    /// Whom to dial for a proof of whose fault it is that others fail, and
    /// when, if that is open. If anybody was reached since, it is the one that
    /// failed and was not dialed for the longest time. Otherwise it is the one
    /// that was reached last of those that nothing speaks against.
    fn proof(&self) -> Option<(NodeId, MonoTime)> {
        let nodes = self.nodes.iter();
        let open = nodes.clone().filter(|(_, node)| node.unproven().is_some());
        open.clone().next()?;
        let failed = open.filter(|(_, node)| node.unproven() <= self.reached);
        let failed = failed.min_by_key(|(_, node)| node.last);
        let others = nodes.filter(|(_, node)| node.open.is_none() && node.failed.is_none());
        let (id, _) = failed.or_else(|| others.max_by_key(|(_, node)| node.worked))?;
        let at = self.looked.map_or(MonoTime::ZERO, |looked| looked + RETRY);
        Some((*id, at))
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
