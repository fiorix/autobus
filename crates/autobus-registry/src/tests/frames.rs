//! What the voters of a cluster send each other for consensus, byte by byte.
//!
//! Voters of two versions talk to each other for as long as an upgrade takes.
//! So these messages stay what they are, like the files beside them: see
//! [`version_1`](super::version_1).

use std::collections::{BTreeMap, VecDeque};

use autobus_core::time::MonoTime;
use bytes::Bytes;
use quepaxa::{Action, Input, Replica, Slot as Place};

use super::canonical::hex;
use super::format::bytes;
use super::voters::ids;
use super::*;
use crate::consensus::{config, genesis_of, mono_time, timestamp};

/// One message on each line: its kind, and the frame that it came in. The
/// dots stand for [`large`].
const MESSAGES: &str = include_str!("version-1/messages");

/// The kinds of messages, by the number that each has behind the header of a
/// frame. Two more measure how far the voters are from each other. Our nodes
/// do not ask for that, so they never send one.
const KINDS: [(u8, &str); 13] = [
    (SEVERAL, "Several"),
    (REQUEST, "RecordRequest"),
    (2, "RecordReply"),
    (3, "Decided"),
    (4, "CatchUp"),
    (ENTRIES, "Entries"),
    (6, "Forward"),
    (7, "Compacted"),
    (8, "ReadQuery"),
    (9, "ReadReply"),
    (ACK, "ForwardAck"),
    (DATA, "Data"),
    (14, "Fetch"),
];
/// No message has this one. It stands for a frame with more than one message.
const SEVERAL: u8 = 0;
const REQUEST: u8 = 1;
const ENTRIES: u8 = 5;
const ACK: u8 = 10;
const DATA: u8 = 13;
const HEADER: usize = 50;

/// Too large to go with the slot, so that the slot only names it.
fn large() -> Bytes {
    vec![b'x'; 1_100].into()
}

/// By kind, the first frame that has something of each part of a message.
type Frames = BTreeMap<u8, Bytes>;

fn fixed() -> Frames {
    let kind = |name| KINDS.iter().find(|(_, known)| *known == name);
    let frames = MESSAGES.lines().map(|line| {
        let (name, frame) = line.split_once(' ').expect("two words");
        let frame = frame.replace("..", &hex(&large()));
        (kind(name).expect("a known kind").0, bytes(&frame).into())
    });
    frames.collect()
}

/// The lines of [`MESSAGES`] as this build has them.
pub(super) fn written() -> String {
    let frames = talk(&Frames::new()).sent;
    let line = |(kind, frame): (&u8, &Bytes)| {
        let name = KINDS.iter().find(|(known, _)| known == kind);
        let frame = hex(frame).replace(&hex(&large()), "..");
        format!("{} {frame}\n", name.expect("a known kind").1)
    };
    frames.iter().map(line).collect()
}

/// Four replicas, of which the last one does not vote, under a clock and a
/// network that do the same every time.
struct Group {
    now: MonoTime,
    replicas: BTreeMap<u32, Replica>,
    flying: VecDeque<(u32, Bytes)>,
    /// To whom the next frame of a kind gets lost.
    loses: Option<(u32, u8)>,
    /// Which kind gets lost for now.
    mute: Option<u8>,
    /// All that was sent, with the time and behind how many arrivals.
    trace: Vec<(MonoTime, usize, u32, Bytes)>,
    arrived: usize,
    sent: Frames,
    /// What arrives in place of these. Nothing does if it is empty.
    instead: Frames,
    committed: BTreeMap<u32, Vec<Bytes>>,
    /// Who can read, or has to begin with the snapshot of another one.
    told: Vec<(u32, String)>,
}

fn replica(id: u32, now: MonoTime) -> Replica {
    let genesis = genesis_of(GENERATION, ids(&[1, 2, 3]), ids(&[1, 2, 3]));
    let config = config(&genesis, ReplicaId(id), [id as u8; 32], 1_000);
    Replica::bootstrap(config, timestamp(now)).expect("valid")
}

impl Group {
    fn new(instead: Frames) -> Self {
        let now = MonoTime::ZERO;
        Self {
            now,
            replicas: (1..=4).map(|id| (id, replica(id, now))).collect(),
            flying: VecDeque::new(),
            loses: None,
            mute: None,
            trace: Vec::new(),
            arrived: 0,
            sent: Frames::new(),
            instead,
            committed: BTreeMap::new(),
            told: Vec::new(),
        }
    }

    fn replica(&mut self, id: u32) -> &mut Replica {
        self.replicas.get_mut(&id).expect("one of them")
    }

    fn post(&mut self, to: u32, frame: Bytes) {
        let sent = (self.now, self.arrived, to, frame.clone());
        self.trace.push(sent);
        let header = quepaxa::peek_header(&frame).expect("a frame");
        let kind = if header.msg_count == 1 {
            frame[HEADER]
        } else {
            SEVERAL
        };
        // An answer that there is nothing new has no entry, and one of small
        // slots has none of what these only name.
        let is_full = kind != ENTRIES || frame.len() > large().len();
        let is_first = is_full && !self.sent.contains_key(&kind);
        if is_first {
            self.sent.insert(kind, frame.clone());
        }
        if self.loses == Some((to, kind)) {
            self.loses = None;
            return;
        }
        if self.mute == Some(kind) {
            return;
        }
        let instead = self.instead.get(&kind).filter(|_| is_first);
        let frame = instead.cloned().unwrap_or(frame);
        self.flying.push_back((to, frame));
    }

    /// Carries out what the replicas ask for.
    fn act(&mut self) {
        for id in self.replicas.keys().copied().collect::<Vec<_>>() {
            let mut actions = Vec::new();
            self.replica(id).poll_actions(&mut actions);
            while !actions.is_empty() {
                for action in std::mem::take(&mut actions) {
                    match action {
                        Action::Persist {
                            id: write, then, ..
                        } => {
                            for frame in then {
                                self.post(frame.to.0, frame.frame.into_bytes());
                            }
                            let now = timestamp(self.now);
                            let done = self.replica(id).handle(now, Input::Persisted(write));
                            done.expect("goes on");
                        }
                        Action::Send(frame) => self.post(frame.to.0, frame.frame.into_bytes()),
                        Action::Commit { entries, .. } => {
                            let payloads = entries.into_iter().map(|entry| entry.payload);
                            self.committed.entry(id).or_default().extend(payloads);
                        }
                        Action::ReadReady { .. } | Action::SnapshotNeeded { .. } => {
                            self.told.push((id, format!("{action:?}")));
                        }
                        _ => {}
                    }
                }
                self.replica(id).poll_actions(&mut actions);
            }
        }
    }

    /// Goes on until `done`, one frame or one moment at a time.
    fn until(&mut self, done: impl Fn(&Self) -> bool) {
        for _ in 0..10_000 {
            self.act();
            if done(self) {
                return;
            }
            if let Some((to, frame)) = self.flying.pop_front() {
                self.arrived += 1;
                if frame.is_empty() {
                    continue;
                }
                let now = timestamp(self.now);
                let taken = self.replica(to).handle(now, Input::Message(frame));
                taken.expect("goes on");
                continue;
            }
            let due = self.replicas.values().filter_map(Replica::next_deadline);
            self.now = self.now.max(mono_time(due.min().expect("they never rest")));
            let now = timestamp(self.now);
            for replica in self.replicas.values_mut() {
                replica.handle_timeout(now).expect("goes on");
            }
        }
        panic!("{:?} {:?}", self.told, self.replicas);
    }

    fn offer(&mut self, id: u32, payload: &Bytes) {
        self.act();
        let now = timestamp(self.now);
        let proposed = self.replica(id).propose(now, payload.clone());
        proposed.expect("takes it");
        self.act();
    }

    /// Waits until all have `payload`.
    fn arrive(&mut self, payload: &Bytes) {
        self.until(|group| {
            let has = |id| {
                let committed = group.committed.get(id);
                committed.is_some_and(|all| all.contains(payload))
            };
            group.replicas.keys().all(has)
        });
    }

    fn propose(&mut self, id: u32, payload: Bytes) {
        self.offer(id, &payload);
        self.arrive(&payload);
    }
}

/// Goes through all that leads to a message, with `instead` in place of what
/// is sent.
fn talk(instead: &Frames) -> Group {
    let mut group = Group::new(instead.clone());
    // The one that does not vote asks for whatever is decided.
    group.propose(1, Bytes::from_static(b"from the leader"));
    // The votes are asked for in vain at first, so that nothing but the ack
    // says that the leader has this.
    group.mute = Some(REQUEST);
    let other = Bytes::from_static(b"from another voter");
    group.offer(2, &other);
    let later = MonoTime::from_millis(group.now.as_millis() + 3_000);
    group.until(|group| group.now >= later);
    group.mute = None;
    group.arrive(&other);
    // One voter has to ask for this as well.
    group.loses = Some((3, DATA));
    group.propose(2, large());
    // Nobody hears of these two at first. When they go out again, they do so
    // in one frame.
    let two = ["one", "another"].map(|text| Bytes::from_static(text.as_bytes()));
    two.iter().for_each(|payload| group.offer(1, payload));
    group.flying.clear();
    two.iter().for_each(|payload| group.arrive(payload));
    let now = timestamp(group.now);
    group.replica(3).read_barrier(now).expect("asks");
    group.until(|group| group.told.iter().any(|(id, _)| *id == 3));

    // Another one comes when the first slots are gone.
    let now = timestamp(group.now);
    for id in 1..=3 {
        let replica = group.replica(id);
        let last = Place(replica.emitted_index() - 1);
        let core = replica.core_state();
        replica.compact(now, last, core).expect("applied");
    }
    group.act();
    group.replicas.insert(5, replica(5, group.now));
    group.until(|group| group.told.iter().any(|(id, _)| *id == 5));
    for (id, replica) in &group.replicas {
        assert_eq!(replica.metrics().messages_rejected, 0, "{id} refused one");
    }
    group
}

/// This also fails if a new release sends another message at that moment.
/// Whether the message still has its old form then, somebody has to look at.
#[test]
fn consensus_messages_are_written_as_before() {
    let (now, fixed) = (talk(&Frames::new()).sent, fixed());
    for (kind, name) in KINDS {
        let (now, fixed) = (now.get(&kind), fixed.get(&kind));
        assert!(now.is_some() && now == fixed, "{name}: {now:?}, {fixed:?}");
    }
}

/// Whoever gets one goes on as after the same message of this build, and not
/// as if it had got none.
#[test]
fn consensus_messages_of_before_are_read() {
    let own = talk(&Frames::new());
    let fixed = fixed();
    assert!(own.sent.keys().eq(fixed.keys()), "not all of them are sent");
    for (kind, name) in KINDS {
        let goes_on = |frame: Bytes| {
            let group = talk(&Frames::from([(kind, frame)]));
            group.trace == own.trace && group.told == own.told
        };
        assert!(goes_on(fixed[&kind].clone()), "{name} is read as another");
        assert!(!goes_on(Bytes::new()), "{name} makes no difference");
    }
}
