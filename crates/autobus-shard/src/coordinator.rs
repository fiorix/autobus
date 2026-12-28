//! The recovery coordinator: it closes superseded epochs.
//!
//! For each superseded epoch of a shard it acts for, the coordinator has
//! the original members refuse further stores and report their tails,
//! proposes the end to the registry, has the uncertain stretch verified,
//! obtains proof that the old sequencer stopped when data was lost, and
//! proposes the epoch recovered. It decides nothing itself: every proposal
//! carries evidence, and the registry derives the outcome.
//!
//! Proposals are conditional at the registry, so two coordinators that act
//! on the same epoch converge on one decision. A proposal whose fate is
//! unknown is simply made again.
//!
//! One node acts for a shard in the first place: the sequencer of its
//! current epoch, or the leading voter when it has none. When the
//! registry records no transition of an epoch for a while, other nodes
//! step in, one more with every takeover timeout that passes, so that
//! recovery does not depend on that one node or on anybody leading.

use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included};
use std::sync::Arc;
use std::time::Duration;

use autobus_core::hash::takeover_rank;

use autobus_core::id::{EpochKey, Incarnation, Member, NodeId, Offset, Roles, ShardId, Slot};
use autobus_core::range::{OffsetRange, retained, union, without};
use autobus_core::registry::{
    Command, Decision, EpochView, FenceReceipt, NodeState, NodeView, Phase, RegistryView,
    RepairReceipt, SealAnswer, ShardView, StopEvidence, TailReport,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{
    DecisionRef, RangeCall, RangeDone, RangeError, RangeReply, Repair, Reply, Request, Seal, Stop,
};

/// How long the coordinator waits for an answer before it asks again.
const ASK_AGAIN: Duration = Duration::from_millis(500);

/// For how many epochs it does so at that pace. With more it waits longer in
/// proportion: the members answer for so many at a time, most requests have yet
/// to leave this node, and to make all of them again would take all its time.
const ASKED_FOR: usize = 1_024;

/// The longest that it waits then.
const ASK_AGAIN_MAX: Duration = Duration::from_secs(30);

/// How many times the stretches of an epoch are cut at most. Each cut makes
/// one more piece, which every member is asked about by itself.
const MAX_CUTS: usize = 256;

/// How long a node that has yet to hear of a decision is left to catch up
/// before it is asked again. It said so itself, and will be there soon.
const BEHIND_AGAIN: Duration = Duration::from_millis(50);
/// How long the coordinator waits for a proposal to show in the registry
/// before it makes it again.
const PROPOSE_AGAIN: Duration = Duration::from_secs(1);
/// How long an epoch is left to be recovered before the copies made for it
/// go on record by themselves. The end of an ordinary recovery comes
/// sooner, and carries them.
const TELL_AFTER: Duration = Duration::from_secs(1);
/// How long a holder may take to read a stretch back and check it, the
/// first time it is asked.
const VERIFY_TIMEOUT: Duration = Duration::from_secs(10);
/// A holder that ran out of time is given twice as long the next time,
/// up to this. Silence alone gives no more: a call that was lost would
/// otherwise be waited for longer each time it happens. A holder is
/// given longer than this once one of its scans has shown, by ending
/// well after it was given up on, that it needs it.
const VERIFY_TIMEOUT_MAX: Duration = Duration::from_secs(640);
/// How long a node may take to copy a stretch from a holder.
const COPY_TIMEOUT: Duration = Duration::from_secs(60);

/// How long a holder that is up may say nothing of what its store has
/// before another node makes the copy. It can be a disk that completes
/// nothing, or a scan that takes long: it is asked all the same.
const STUCK: Duration = Duration::from_secs(60);
/// How long a holder that lacked a stretch is left alone while nobody is
/// known to hold it, before it is asked what it holds now.
const LOOK_AGAIN: Duration = Duration::from_secs(5);
/// How often every epoch is looked at, also one of which nothing is new and
/// nothing is due. Whether this node steps in for another is found out then.
const LOOK_AT_ALL: Duration = Duration::from_secs(1);

/// How long an epoch is passed over at most because nothing is due by what is
/// noted of it. Nothing should ever be missing there, but if it were, that
/// epoch would wait for ever.
const TRUSTED: Duration = Duration::from_secs(60);

/// How many steps are taken for an epoch at once, while each changes something.
const STEPS: usize = 4;
/// The longest a holder is ever given for one call, whatever it has
/// earned. Past a week nothing is gained, and a time that keeps doubling
/// would in the end not fit the clock or the wire.
const ALLOWANCE_MAX: Duration = Duration::from_secs(7 * 24 * 60 * 60);
/// How many calls that were given up on are remembered at least, for
/// what they may still report. The oldest are forgotten first.
const RETIRED: usize = 512;

/// What the host must do for the coordinator.
#[derive(Clone, Debug, PartialEq)]
pub enum Output {
    /// Send `request` to `to`. The node's own replica and sequencer are
    /// addressed like any other.
    Send {
        /// The peer.
        to: NodeId,
        /// The message.
        request: Request,
    },
    /// Propose `commands` to the registry as one payload.
    Propose(Vec<Command>),
}

// That a holder which was asked has not said what its store has of a stretch.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Silence {
    since: MonoTime,
    // Whether it was asked for a copy. Then it is since when it has not made
    // it, whatever it says: one that fails each time is of no more use than one
    // that hangs.
    copy: bool,
    // Since when the call that it is to answer waits at this node. That long it
    // stands still.
    held: Option<MonoTime>,
}

impl Silence {
    fn time(&self, now: MonoTime) -> Duration {
        self.held.unwrap_or(now).saturating_since(self.since)
    }

    fn goes_on(&mut self, now: MonoTime) {
        if let Some(held) = self.held.take() {
            self.since = self.since + now.saturating_since(held);
        }
    }
}

// A verification or a copy asked of one holder and not answered yet.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Asked {
    call: RangeCall,
    // The holder to copy from, for a copy.
    source: Option<Incarnation>,
    // When it left, or was made.
    at: MonoTime,
    // Whether it still waits at this node.
    waits: bool,
    // How long the holder was given.
    allowed: Duration,
    // The connection the call left on, once the transport has said. Its
    // answer comes back on that one or not at all.
    link: Option<u64>,
}

// What an answer is the answer to.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Verification,
    // With the holder it was to copy from.
    Copy(Incarnation),
    // A copy of an earlier turn, or one forgotten since: its number
    // says that it was one, and nothing says from whom.
    CopyFromSomebody,
}

// A call that was given up on before it was answered.
#[derive(Clone, Copy, Debug, PartialEq)]
struct Retired {
    // The holder to copy from, for a copy.
    source: Option<Incarnation>,
    // When the call was made.
    at: MonoTime,
}

// A holder's current boot and a stretch: what a call, a pause or a note
// about a holder is about. A later boot of the node starts afresh.
type Held = (Incarnation, OffsetRange);

// What the coordinator has gathered for one superseded epoch.
#[derive(Clone, Debug, Default, PartialEq)]
struct Recovery {
    // The phase the epoch was last seen in.
    phase: Option<Phase>,
    // The latest answer of each original member, by node.
    answers: BTreeMap<NodeId, SealAnswer>,
    // What each holder said it lacks of a stretch, where that is a part of
    // it, and the places at which stretches are cut because of it: each is
    // the first offset of a piece.
    holes: BTreeMap<Held, OffsetRange>,
    cuts: BTreeSet<u64>,
    // Until when the other members have time to answer clean, from the first
    // answer on.
    wait_until: Option<MonoTime>,
    // The wait for clean answers has run out or was skipped.
    waited: bool,
    // When a holder that could not verify or copy a stretch is asked
    // again.
    verify_again_at: BTreeMap<Held, MonoTime>,
    // When the members are asked again to seal, and the old sequencer to
    // stop. Each is repeated on its own schedule.
    seal_again_at: Option<MonoTime>,
    stop_again_at: Option<MonoTime>,
    // The members, and the old sequencer, that were behind when they were
    // asked, and when each is asked again.
    behind: BTreeMap<NodeId, MonoTime>,
    stop_behind: Option<MonoTime>,
    // This node acts in the place of whoever should, and the last thing
    // that happened to the epoch, at this registry time, was its own
    // doing. It goes on, and leaves again when somebody else moves the
    // epoch.
    own_move: Option<u64>,
    stop: Option<StopEvidence>,
    receipts: Vec<RepairReceipt>,
    // Who said that it holds a stretch and has not taken that back. A
    // failed copy casts doubt on its source, whose receipt counts no more
    // until it has looked again, but it is no reason to look elsewhere.
    vouched: BTreeSet<Held>,
    // Every receipt for something that is not on record, with the time it
    // came. `receipts` says who can be counted on now, and forgets a node
    // that is down. Its copy is there all the same, and somebody has to
    // know of it before its records are declared lost.
    untold: Vec<(MonoTime, RepairReceipt)>,
    // When the oldest of them is told, if it is not yet time.
    tell_at: Option<MonoTime>,
    // The verification or copy asked of each holder for each stretch.
    verifying: BTreeMap<Held, Asked>,
    // Holders that said they lack a stretch, or hold it damaged. They are
    // asked to copy it from one that holds it.
    lacking: BTreeSet<Held>,
    // The one call to each holder whose word that it holds its stretch
    // counts: the last one made, a verification or a copy. An answer to
    // an earlier call says how things were before, and a later call may
    // be about to say otherwise, so it proves nothing. Absent once the
    // holder was found without the stretch, until it is asked anew.
    latest: BTreeMap<Held, u64>,
    // Calls that were given up on, by their number. What they still
    // report is not lost: a holder's word that a stretch is missing or
    // damaged counts whichever call brings it, and a verification that
    // ends well after all tells how long that holder's scans take.
    retired: BTreeMap<u64, Retired>,
    // How many of them are kept: several times what can be out at once,
    // so that calls given up on together are not forgotten together.
    room: usize,
    // When a holder that lacks a stretch nobody is known to hold is
    // asked what it holds now. Another node may coordinate too and have
    // had it copy the stretch since: what is noted here of it is then
    // old, and nothing else would ever say so.
    look_again_at: BTreeMap<Held, MonoTime>,
    // How long the attempts at each copy that is still wanted have taken in
    // vain, with the pauses after them. What it waited for others is not in
    // it.
    failing: BTreeMap<Held, Duration>,
    // The holder each copy was last asked to copy from. The next attempt
    // tries another, so that one unreachable source does not stand in the
    // way of the others.
    last_source: BTreeMap<Held, NodeId>,
    // The holders that were asked and have said nothing of a stretch that is
    // still wanted.
    silent: BTreeMap<Held, Silence>,
    // When the next of them has said nothing for too long, or for twice as
    // long as that, and so on.
    stuck_at: Option<MonoTime>,
    // The number of the last call to anybody when a holder last said that
    // it lacks something. What it answers to that one or to an earlier one
    // can have been true before, and goes on no record.
    denied: BTreeMap<Incarnation, u64>,
    // The source a copy names again at its next attempt: the holder was
    // making another copy and never started this one, so the source was
    // not tried and nothing speaks against it.
    same_source: BTreeMap<Held, NodeId>,
    // How long the next verification is given, where one ran out of time,
    // and the same for the next copy.
    patience: BTreeMap<Held, Duration>,
    copy_patience: BTreeMap<Held, Duration>,
    // How many verifications of each holder were given their time and
    // got no answer in it, and how many of those had passed when a
    // success last came in from a call that is not remembered. Such a
    // success earns the holder more time once for each call that ran
    // out: a call that never left, or answers that come in a burst,
    // earn nothing more.
    expired: BTreeMap<Held, u64>,
    earned: BTreeMap<Held, u64>,
    // What the calls that are out rely on, the decision's version and the
    // holders' boots, and the registry slot at which that was first seen.
    // A holder is asked to have applied that slot and no later one: a
    // slot that moved with every retry could never be caught up with.
    basis: Option<(u32, Vec<Incarnation>, Slot)>,
    // The last proposal: when, which command led it and on how much
    // evidence.
    proposed: Option<(MonoTime, &'static str, usize)>,
    // Whether a member may have said something that is not on record yet.
    has_news: bool,
    // When this is to be looked at, as the agenda has it, and when that was
    // done last.
    due: Option<MonoTime>,
    looked_at: MonoTime,
}

impl Recovery {
    // How long `holder` has said nothing of something in `whole`, if that is
    // too long.
    fn stuck(
        &self,
        now: MonoTime,
        holder: &Incarnation,
        whole: &[OffsetRange],
    ) -> Option<Duration> {
        let of = self.silent.iter().filter(|((node, stretch), _)| {
            node == holder && whole.iter().any(|part| overlaps(part, stretch))
        });
        let longest = of.map(|(_, silence)| silence.time(now)).max();
        longest.filter(|time| *time >= STUCK)
    }

    // `call` was answered with what the store has: its stretch, or not all of
    // it. That can have been cut since, and the parts asked for anew.
    fn heard(&mut self, call: &RangeCall, held: bool) {
        let verifying = &self.verifying;
        self.silent.retain(|(holder, of), silence| {
            if *holder != call.to || !overlaps(of, &call.range) || (silence.copy && !held) {
                return true;
            }
            let later = verifying.get(&(*holder, *of));
            let later = later.filter(|asked| asked.call != *call);
            if let Some(asked) = later {
                *silence = Silence {
                    since: asked.at,
                    copy: asked.source.is_some(),
                    held: asked.waits.then_some(asked.at),
                };
            }
            later.is_some()
        });
    }

    // How long to wait before a copy by `held` from `source` is tried again
    // that failed after `took`. Both read anew all that they were counted for
    // each time, and count for nobody until then, so one that keeps failing
    // is tried less and less often. In the end that is seldom enough for the
    // longest that either was given to read something.
    fn pause(&mut self, held: Held, source: Incarnation, took: Duration) -> Duration {
        let given = self
            .patience
            .iter()
            .filter(|((holder, _), _)| *holder == held.0 || *holder == source);
        let longest = given.map(|(_, given)| *given * 2).max();
        let most = longest.unwrap_or_default().max(STUCK);
        let failed = self.failing.entry(held).or_default();
        let pause = (*failed / 8).clamp(ASK_AGAIN, most);
        *failed = failed.saturating_add(took).saturating_add(pause);
        pause
    }

    // Whether it was this node that brought `epoch` to where it stands:
    // the phase is the one it had proposed, or nothing has happened since
    // that was so. It can have proposed an end before its fence was on
    // record.
    fn moved(&self, epoch: &EpochView) -> bool {
        let proposed = self.proposed.map(|(_, kind, _)| kind);
        let own = matches!(
            (proposed, epoch.phase),
            (Some("fenced" | "decided" | "seal-clean"), Phase::Fenced)
                | (Some("decided"), Phase::Decided)
        );
        (self.phase != Some(epoch.phase) && own) || self.own_move == Some(epoch.last_transition_ms)
    }

    // Drops the answers that `holds` does not hold of.
    fn keep_answers(&mut self, holds: impl Fn(&SealAnswer) -> bool) {
        let held = self.answers.len();
        self.answers.retain(|_, answer| holds(answer));
        // With no answer left there is no first one either: the wait for
        // the others starts with the next that comes, with a deadline of
        // its own, and nothing is proposed on the strength of answers that
        // are gone.
        if held > 0 && self.answers.is_empty() {
            self.wait_until = None;
            self.waited = false;
        }
    }

    // Drops what `holder` answered if it listed some of `found` there, which
    // it has found damaged or missing since. It is asked again then.
    fn refute(&mut self, holder: Incarnation, found: &OffsetRange) {
        self.keep_answers(|answer| {
            let held = answer.tail.as_ref().map_or_else(Vec::new, TailReport::held);
            answer.fence.answered_by != holder || !held.iter().any(|held| overlaps(held, found))
        });
    }

    // Grows whenever new evidence arrives, so a proposal is repeated at
    // once when it can say more and otherwise only after a pause.
    fn evidence(&self) -> usize {
        let tails = self.answers.values().filter(|a| a.tail.is_some()).count();
        self.answers.len() + tails + self.receipts.len() + usize::from(self.stop.is_some())
    }
}

/// The recovery coordinator of one node incarnation.
#[derive(Debug)]
pub struct Coordinator {
    me: Incarnation,
    view: Arc<RegistryView>,
    leads: bool,
    recoveries: BTreeMap<EpochKey, Recovery>,
    // Numbers this boot's calls to holders.
    calls: u64,
    // Since when the oldest proposal waits for its answer.
    open_since: Option<MonoTime>,
    // Which recovery is to be looked at when.
    agenda: BTreeSet<(MonoTime, EpochKey)>,
    // What was gone by when the epochs were looked at last.
    driven: Option<Driven>,
    // How many steps were taken.
    #[cfg(test)]
    steps: usize,
}

// What a node has to do with an epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Part {
    // It acts for the shard, or steps in for the node that does.
    Acts,
    // Neither, but it made the last move and goes on.
    GoesOn,
}

// What the next step for an epoch depends on, beside what is gathered for it.
#[derive(Debug)]
struct Driven {
    view: Arc<RegistryView>,
    leads: bool,
    // When every epoch is looked at again, whatever is known of it.
    all_at: MonoTime,
}

impl Coordinator {
    /// A coordinator for the incarnation `me`.
    pub fn new(me: Incarnation, view: Arc<RegistryView>) -> Self {
        Self {
            me,
            view,
            leads: false,
            recoveries: BTreeMap::new(),
            calls: 0,
            open_since: None,
            agenda: BTreeSet::new(),
            driven: None,
            #[cfg(test)]
            steps: 0,
        }
    }

    /// Tells the coordinator whether this node should act for shards that
    /// have no current epoch. The host sets it on the voter that leads.
    pub fn set_leads(&mut self, leads: bool) {
        self.leads = leads;
    }

    /// Tells the coordinator since when the oldest of its proposals waits for
    /// an answer. What was proposed since then may still come true, however
    /// long that takes, and is not proposed again.
    pub fn set_open(&mut self, since: Option<MonoTime>) {
        self.open_since = since;
    }

    // Whether what was proposed at `at` may still wait for its answer.
    fn is_open(&self, at: MonoTime) -> bool {
        self.open_since.is_some_and(|since| since <= at)
    }

    /// Adopts a newer applied registry state and acts on it.
    pub fn on_view(&mut self, now: MonoTime, view: Arc<RegistryView>, out: &mut Vec<Output>) {
        if view.applied < self.view.applied {
            return;
        }
        let before = std::mem::replace(&mut self.view, view);
        if !has_same_nodes(&before, &self.view) {
            self.forget_shut_out();
        }
        self.forget_overruled(&before);
        self.drive(now, out);
    }

    // Drops what was gathered from a boot that is banned now, or whose node
    // was blocked or removed. The registry refuses the word of such a boot
    // whoever passes it on, so a proposal that carried it would be refused
    // for as long as it was held. The node's next boot, whose word counts,
    // would never be asked, and nor would the same one once its node is let
    // in again.
    fn forget_shut_out(&mut self) {
        let view = &self.view;
        for recovery in self.recoveries.values_mut() {
            recovery.keep_answers(|answer| !view.is_shut_out(answer.fence.answered_by));
            recovery
                .receipts
                .retain(|receipt| !view.is_shut_out(receipt.holder));
            recovery
                .untold
                .retain(|(_, receipt)| !view.is_shut_out(receipt.holder));
            let is_void = match &recovery.stop {
                Some(StopEvidence::Stopped { sequencer, .. }) => view.is_shut_out(*sequencer),
                Some(StopEvidence::ProcessExited { attested_by }) => view.is_shut_out(*attested_by),
                Some(StopEvidence::Operator { .. } | StopEvidence::Recovery { .. }) | None => false,
            };
            if is_void {
                recovery.stop = None;
            }
        }
    }

    // Whether `answer` counts for nothing beside what the registry has on
    // record of the epoch, for one of three reasons. A later boot of the
    // member has reported, and its word is the one that holds. Or the same
    // boot has reported since that it is not clean any more. Or apply would
    // refuse the answer, and with it all that is proposed at once. While such
    // an answer is kept its member is not asked for one that counts.
    fn overruled(view: &RegistryView, answer: &SealAnswer) -> bool {
        let fence = &answer.fence;
        view.epoch(fence.key).is_some_and(|epoch| {
            let known = epoch.evidence_of(fence.member.node);
            let by = known.and_then(|known| known.reported_by);
            let boot = Some(fence.answered_by.boot_slot);
            let is_clean = |tail: Option<&TailReport>| tail.is_some_and(|tail| tail.clean);
            let is_dirty_since = by == boot
                && is_clean(answer.tail.as_ref())
                && !is_clean(known.and_then(|known| known.tail.as_ref()));
            by > boot || is_dirty_since || epoch.would_learn(answer).is_err()
        })
    }

    // Drops the answers that the record overrules by now. Their members
    // are asked again, and say what holds today. In a shard that is as it
    // was `before` there are none.
    fn forget_overruled(&mut self, before: &RegistryView) {
        let view = &self.view;
        let changed = changed_shards(before, view);
        for (key, recovery) in &mut self.recoveries {
            if changed.contains(&key.shard) {
                recovery.keep_answers(|answer| !Self::overruled(view, answer));
            }
        }
    }

    /// Handles a reply from a member or from a superseded sequencer.
    pub fn on_reply(&mut self, now: MonoTime, reply: Reply, out: &mut Vec<Output>) {
        if self.take(now, reply) {
            self.drive(now, out);
        }
    }

    /// Takes in what such a reply says and does nothing about it. Returns
    /// whether there may be something to do now, which [`on_timeout`] then
    /// does, as it does what is due later. That goes through every shard, so
    /// whoever has many replies takes all of them in first.
    ///
    /// [`on_timeout`]: Self::on_timeout
    pub fn take(&mut self, now: MonoTime, reply: Reply) -> bool {
        let key = match &reply {
            Reply::Fenced(fence) => Some(fence.key),
            Reply::Sealed(answer) => Some(answer.fence.key),
            Reply::SealBehind { member, .. } => Some(member.key),
            Reply::StopBehind { key, .. }
            | Reply::Stopped { key, .. }
            | Reply::Exited { key, .. } => Some(*key),
            Reply::Range(reply) => Some(reply.call.key),
            Reply::Store { .. } | Reply::Durable { .. } => None,
        };
        let is_news = self.note(now, reply);
        if let Some(key) = key {
            if is_news {
                self.look_at(key, now);
            } else {
                self.look_when_due(key, now);
            }
        }
        is_news
    }

    fn note(&mut self, now: MonoTime, reply: Reply) -> bool {
        // What a boot that is shut out says is not kept, for the reason
        // that what it said before is dropped.
        let said_by = match &reply {
            Reply::Fenced(fence) => Some(fence.answered_by),
            Reply::Sealed(answer) => Some(answer.fence.answered_by),
            Reply::Stopped { sequencer, .. } => Some(*sequencer),
            Reply::Exited { attested_by, .. } => Some(*attested_by),
            Reply::Range(reply) => Some(reply.call.to),
            _ => None,
        };
        if said_by.is_some_and(|boot| self.view.is_shut_out(boot)) {
            return false;
        }
        let wait = self.clean_wait();
        match reply {
            Reply::Fenced(fence) => {
                if !self.is_member(&fence) {
                    return false;
                }
                let Some(recovery) = self.recoveries.get_mut(&fence.key) else {
                    return false;
                };
                recovery.wait_until.get_or_insert(now + wait);
                recovery.has_news = true;
                recovery
                    .answers
                    .entry(fence.member.node)
                    .or_insert(SealAnswer { fence, tail: None });
            }
            Reply::Sealed(answer) => {
                if !self.is_member(&answer.fence) {
                    return false;
                }
                let node = answer.fence.member.node;
                let overruled = Self::overruled(&self.view, &answer);
                let Some(recovery) = self.recoveries.get_mut(&answer.fence.key) else {
                    return false;
                };
                // Answers can overtake each other. A later boot has seen the
                // store since, and one that reported dirty never becomes
                // clean, nor has more again.
                let boot = answer.fence.answered_by.boot_slot;
                let is_before = |known: &TailReport| {
                    let said = answer.tail.as_ref();
                    said.is_some_and(|said| !known.clean && (said.clean || known.has_less(said)))
                };
                let earlier = recovery.answers.get(&node).is_some_and(|known| {
                    let by = known.fence.answered_by.boot_slot;
                    boot < by || (boot == by && known.tail.as_ref().is_some_and(is_before))
                });
                if overruled || earlier {
                    return false;
                }
                recovery.wait_until.get_or_insert(now + wait);
                recovery.has_news = true;
                recovery.answers.insert(node, answer);
            }
            Reply::SealBehind { member, .. } => {
                let ours = self.view.epoch(member.key).is_some_and(|epoch| {
                    epoch.replica(member.replica.node) == Some(member.replica)
                });
                if let Some(recovery) = self.recoveries.get_mut(&member.key).filter(|_| ours) {
                    recovery
                        .behind
                        .insert(member.replica.node, now + BEHIND_AGAIN);
                }
                return false;
            }
            Reply::StopBehind { key, sequencer, .. } => {
                let ours = self
                    .view
                    .epoch(key)
                    .is_some_and(|epoch| epoch.sequencer == sequencer);
                if let Some(recovery) = self.recoveries.get_mut(&key).filter(|_| ours) {
                    recovery.stop_behind = Some(now + BEHIND_AGAIN);
                }
                return false;
            }
            Reply::Stopped {
                key,
                sequencer,
                committed,
            } => self.stopped(
                key,
                sequencer,
                StopEvidence::Stopped {
                    key,
                    sequencer,
                    committed,
                },
            ),
            Reply::Exited {
                key,
                sequencer,
                attested_by,
            } => self.stopped(key, sequencer, StopEvidence::ProcessExited { attested_by }),
            Reply::Range(reply) => {
                // The last number given to a call so far.
                let made = self.calls * 2 + 1;
                let RangeReply { call, result } = *reply;
                let Some(recovery) = self.recoveries.get_mut(&call.key) else {
                    return false;
                };
                let held = (call.to, call.range);
                let out_now = recovery.verifying.get(&held).copied();
                let answers_it = out_now.is_some_and(|asked| asked.call == call);
                // What is remembered of a call that was given up on is
                // used once, by its answer, whatever the answer is.
                let retired = match answers_it {
                    true => None,
                    false => recovery.retired.remove(&call.id),
                };
                match result {
                    Ok(_) => recovery.heard(&call, true),
                    Err(RangeError::Unavailable(_) | RangeError::Corrupt(_)) => {
                        recovery.heard(&call, false);
                    }
                    Err(_) => {}
                }
                let proves = |receipt: &RepairReceipt| {
                    receipt.key == call.key
                        && receipt.holder == call.to
                        && receipt.ranges == [call.range]
                };
                // An answer that comes well after its call was given up
                // on shows how long this holder takes, if it is one that
                // took work: the stretch verified, or the time used up.
                // The next call is given twice that. Where the call is
                // not remembered any more the time is not known: the
                // next verification is given twice what the last was,
                // once for each call that ran out of time, so that a
                // holder which answers every call, however late, is
                // given enough in the end.
                let worked = match &result {
                    Ok(RangeDone::Verified(receipt)) => proves(receipt),
                    Err(RangeError::OutOfTime) => true,
                    _ => false,
                };
                if worked && !answers_it {
                    let counts = recovery.latest.get(&held) == Some(&call.id);
                    let present = recovery
                        .basis
                        .as_ref()
                        .is_some_and(|(_, holders, _)| holders.contains(&call.to));
                    match retired {
                        Some(Retired { source, at }) => {
                            let took = now.saturating_since(at);
                            let longer = took.checked_mul(2).unwrap_or(took);
                            give(recovery, held, source.is_some(), longer);
                        }
                        None if !counts && present => {
                            let ran_out = recovery.expired.get(&held).copied().unwrap_or(0);
                            let credited = recovery.earned.insert(held, ran_out).unwrap_or(0);
                            if ran_out > credited {
                                let last = recovery
                                    .patience
                                    .get(&held)
                                    .copied()
                                    .unwrap_or(VERIFY_TIMEOUT);
                                let longer = last.checked_mul(2).unwrap_or(last);
                                give(recovery, held, false, longer);
                            }
                        }
                        None => {}
                    }
                }
                let kind = match (out_now.filter(|_| answers_it), retired) {
                    (Some(Asked { source, .. }), _) | (None, Some(Retired { source, .. })) => {
                        source.map_or(Kind::Verification, Kind::Copy)
                    }
                    (None, None) if call.id % 2 == 1 => Kind::CopyFromSomebody,
                    (None, None) => Kind::Verification,
                };
                // Three refusals are given before anything is done: the
                // node was making another copy, had not caught up, or
                // had no reader or room for the call. Every other
                // answer is the end of a call that ran,
                // whether or not anybody still waited for it, and
                // whatever else was concluded when it was given up on:
                // the node may have gone on working after that.
                let ran = !matches!(
                    result,
                    Err(RangeError::RepairBusy | RangeError::Behind { .. } | RangeError::Busy)
                );
                // Where a part of the stretch was trimmed meanwhile, nobody
                // is to blame that it could not be copied.
                let well = match &result {
                    Ok(RangeDone::Verified(receipt)) => proves(receipt),
                    Err(RangeError::Trimmed { .. }) => true,
                    _ => false,
                };
                match kind {
                    Kind::Copy(source) if ran => {
                        copy_over(recovery, call.to, call.range, (!well).then_some(source));
                    }
                    Kind::CopyFromSomebody if ran && well => {
                        copy_over(recovery, call.to, call.range, None);
                    }
                    // One that did not end well may have found the store
                    // of the node that made it damaged, or been told so
                    // of its source, whoever that was. An earlier boot
                    // of that node says nothing of the store as its
                    // present boot has seen it since.
                    Kind::CopyFromSomebody if ran => {
                        let doubted: Vec<Incarnation> = match &recovery.basis {
                            Some((_, holders, _)) => holders
                                .iter()
                                .filter(|holder| **holder == call.to || holder.node != call.to.node)
                                .copied()
                                .collect(),
                            None => Vec::new(),
                        };
                        for holder in doubted {
                            doubt_all(recovery, holder);
                        }
                    }
                    // A damaged block can have more than what is named of it,
                    // on the other side of a copy. That is news once: who is
                    // asked again and again about damage that is known must
                    // get to the end of what else it is asked.
                    Kind::Verification => {
                        if let Err(RangeError::Corrupt(found)) = &result
                            && !recovery
                                .holes
                                .get(&held)
                                .is_some_and(|hole| hole.covers(found))
                        {
                            doubt_all(recovery, call.to);
                        }
                    }
                    _ => {}
                }
                match result {
                    // The holder's statement that it holds exactly the
                    // stretch asked. It counts from the last call made
                    // to that holder for the stretch, also when that
                    // call was given up on for taking too long. Whether
                    // it is about this decision and from the boot that
                    // holds the store now is checked where receipts are
                    // counted.
                    Ok(RangeDone::Verified(receipt)) if proves(&receipt) => {
                        let counts = recovery.latest.get(&held) == Some(&call.id);
                        // It goes on record also when it does not count here
                        // any more, because its node went down or less is
                        // left to verify: a node that is not listed is not
                        // asked before its record is given up. But not if
                        // the holder has said since that it lacks something.
                        let denied = recovery.denied.get(&call.to);
                        let stands = counts || denied.is_none_or(|made| call.id > *made);
                        if stands && recovery.untold.iter().all(|(_, known)| *known != receipt) {
                            recovery.untold.push((now, receipt.clone()));
                        }
                        if !counts {
                            // An answer to an earlier call proves
                            // nothing by itself. For a holder that is
                            // noted as lacking the stretch it is a
                            // reason to look once more before a copy is
                            // asked for: the copy may be there.
                            if answers_it {
                                // The call that is out stopped counting
                                // when the holder was doubted. It is
                                // answered, and the holder is asked what
                                // it holds, also after a copy.
                                recovery.verifying.remove(&held);
                            }
                            if answers_it || out_now.is_none() {
                                recovery.lacking.remove(&held);
                                if !matches!(kind, Kind::Verification) {
                                    recovery.verify_again_at.remove(&held);
                                }
                            }
                            return true;
                        }
                        recovery.receipts.retain(|known| *known != receipt);
                        recovery.receipts.push(receipt);
                        recovery.vouched.insert(held);
                        recovery.failing.remove(&held);
                        recovery.lacking.remove(&held);
                        recovery.holes.remove(&held);
                        if answers_it {
                            recovery.verifying.remove(&held);
                        }
                    }
                    // A holder's word that a stretch is missing or damaged
                    // counts whichever call brings it. The call may be
                    // one that was given up on, and its scan may have
                    // looked after the scan of a later call did: nobody
                    // can tell here which saw the store last. What it
                    // speaks against is taken back, and only a call made
                    // from now on counts again.
                    Err(RangeError::Unavailable(found) | RangeError::Corrupt(found))
                        if !answers_it =>
                    {
                        // Whose store the report is about.
                        let about: Vec<Incarnation> = match kind {
                            // The holder itself.
                            Kind::Verification => vec![call.to],
                            // The source it named, whether or not the
                            // node that copied has booted again, or that
                            // node's own store.
                            Kind::Copy(source) => vec![source, call.to],
                            // Any other node, or its own store. It need not
                            // be one that is still asked.
                            Kind::CopyFromSomebody => {
                                let holders = recovery.basis.iter().flat_map(|(_, all, _)| all);
                                let told = recovery.untold.iter().map(|(_, made)| &made.holder);
                                let others = holders.chain(told);
                                let others = others.filter(|other| other.node != call.to.node);
                                others.copied().chain([call.to]).collect()
                            }
                        };
                        // It counts also for one that is not asked any more:
                        // what it said before may still be told. Only the
                        // boot is meant that the call was made to. A later
                        // one has seen the store since.
                        for holder in about {
                            distrust(recovery, (holder, call.range), made);
                            distrust(recovery, (holder, found), made);
                        }
                    }
                    // Anything else counts only as the answer to the call
                    // that is out. What the end of an earlier call took
                    // back above is asked for anew below.
                    _ if !answers_it => {}
                    // The damage a holder reports may reach further than
                    // the stretch it was asked about, into another the
                    // holder was counted for: a block that cannot be
                    // read takes everything in it along. What it was
                    // counted for is taken back as far as the report
                    // goes.
                    Err(RangeError::Unavailable(found) | RangeError::Corrupt(found)) => {
                        recovery.verifying.remove(&held);
                        distrust(recovery, (call.to, found), made);
                        match out_now.and_then(|asked| asked.source) {
                            // It does not hold all of the stretch intact,
                            // whatever it said before: what it was
                            // counted for there is taken back. It is
                            // asked to copy the stretch as soon as
                            // somebody else holds it.
                            None => {
                                distrust(recovery, held, made);
                                recovery.lacking.insert(held);
                                recovery.vouched.remove(&held);
                                recovery.holes.insert(held, found);
                                recovery.refute(call.to, &found);
                            }
                            // Its source did not have what it had said it
                            // held. The source verifies again before its
                            // word counts, and the copy is tried again
                            // after a pause.
                            Some(source) => {
                                distrust(recovery, (source, call.range), made);
                                distrust(recovery, (source, found), made);
                                let took = out_now.map(|asked| now.saturating_since(asked.at));
                                let took = took.unwrap_or_default();
                                let again = now + recovery.pause(held, source, took);
                                recovery.verify_again_at.insert(held, again);
                            }
                        }
                    }
                    // The holder used up the time it was given, and was
                    // not done. Asked again with the same time it may
                    // end the same way for ever: it is given twice as
                    // long, whatever that comes to, since this is no
                    // silence.
                    Err(RangeError::OutOfTime) => {
                        recovery.verifying.remove(&held);
                        recovery.verify_again_at.insert(held, now + ASK_AGAIN);
                        if let Some(asked) = out_now {
                            let longer = asked.allowed.checked_mul(2).unwrap_or(asked.allowed);
                            give(recovery, held, asked.source.is_some(), longer);
                        }
                    }
                    // It could not: behind, busy, or a copy that failed.
                    // It is asked again after a pause. A copy that was
                    // never started, because the holder was making
                    // another, had no room for this one or was behind, names the
                    // same source again: several nodes that ask in turn
                    // would otherwise each move on from a source nobody
                    // had tried.
                    other => {
                        let unstarted = matches!(
                            other,
                            Err(RangeError::RepairBusy
                                | RangeError::Busy
                                | RangeError::Behind { .. })
                        );
                        // The one that finds a decision is often the first
                        // to hear of it, and the others are there soon.
                        let mut pause = match other {
                            Err(RangeError::Behind { .. }) => BEHIND_AGAIN,
                            _ => ASK_AGAIN,
                        };
                        if let Some(Asked {
                            source: Some(source),
                            at,
                            ..
                        }) = out_now
                        {
                            if unstarted {
                                recovery.same_source.insert(held, source.node);
                            } else {
                                let took = now.saturating_since(at);
                                pause = recovery.pause(held, source, took);
                            }
                        }
                        recovery.verifying.remove(&held);
                        recovery.verify_again_at.insert(held, now + pause);
                    }
                }
            }
            // A peer that is behind answers once it has caught up and is
            // asked again.
            _ => return false,
        }
        true
    }

    /// Runs whatever is due at `now`.
    pub fn on_timeout(&mut self, now: MonoTime, out: &mut Vec<Output>) {
        self.drive(now, out);
    }

    /// `call` has to wait at this node until its holder has answered others.
    /// That says nothing about the holder, and is not held against it.
    pub fn on_held(&mut self, now: MonoTime, call: &RangeCall) {
        let held = (call.to, call.range);
        if let Some(recovery) = self.recoveries.get_mut(&call.key)
            && let Some(asked) = recovery.verifying.get_mut(&held)
            && asked.call == *call
        {
            asked.waits = true;
            if let Some(silence) = recovery.silent.get_mut(&held) {
                silence.held.get_or_insert(now);
            }
        }
    }

    /// The calls that wait at this node, as far as this was told. For whoever
    /// checks that against what does wait there.
    pub fn held(&self) -> impl Iterator<Item = &RangeCall> {
        let asked = self
            .recoveries
            .values()
            .flat_map(|it| it.verifying.values());
        asked.filter(|asked| asked.waits).map(|asked| &asked.call)
    }

    /// `call`, which had to wait at this node, leaves. Or its holder answers
    /// nobody, and it might as well have left.
    pub fn on_left(&mut self, now: MonoTime, call: &RangeCall) {
        let Some(recovery) = self.recoveries.get_mut(&call.key) else {
            return;
        };
        let held = (call.to, call.range);
        let Some(asked) = recovery.verifying.get_mut(&held) else {
            return;
        };
        if asked.call != *call {
            return;
        }
        asked.at = now;
        asked.waits = false;
        if let Some(silence) = recovery.silent.get_mut(&held) {
            silence.goes_on(now);
            let look = look_at_silence(now, silence.since);
            recovery.stuck_at = Some(recovery.stuck_at.map_or(look, |at| at.min(look)));
        }
        self.look_when_due(call.key, now);
    }

    /// A request that never left this node. A verification or a copy
    /// among them told its holder nothing: it is asked again after a
    /// pause, and the holder is given no longer for it, since nothing
    /// was learned about how long it takes.
    /// A seal or a stop is repeated after the same pause.
    pub fn on_unsent(&mut self, now: MonoTime, request: &Request) {
        match request {
            Request::Verify(call) => self.make_again(now, call, None),
            Request::Repair(repair) => self.make_again(now, &repair.call, Some(repair.source)),
            Request::Seal(seal) => {
                self.repeat_soon(now, seal.member.key, |known| &mut known.seal_again_at);
            }
            Request::Stop(stop) => {
                self.repeat_soon(now, stop.key, |known| &mut known.stop_again_at);
            }
            _ => {}
        }
    }

    fn make_again(&mut self, now: MonoTime, call: &RangeCall, source: Option<Incarnation>) {
        let Some(recovery) = self.recoveries.get_mut(&call.key) else {
            return;
        };
        let held = (call.to, call.range);
        if recovery
            .verifying
            .get(&held)
            .is_none_or(|asked| asked.call != *call)
        {
            return;
        }
        recovery.verifying.remove(&held);
        recovery.verify_again_at.insert(held, now + ASK_AGAIN);
        // The source was not tried, and nothing speaks against it.
        if let Some(source) = source {
            recovery.same_source.insert(held, source.node);
        }
        self.look_when_due(call.key, now);
    }

    fn repeat_soon(
        &mut self,
        now: MonoTime,
        key: EpochKey,
        again: fn(&mut Recovery) -> &mut Option<MonoTime>,
    ) {
        if let Some(at) = self
            .recoveries
            .get_mut(&key)
            .and_then(|recovery| again(recovery).as_mut())
        {
            *at = (now + ASK_AGAIN).min(*at);
            self.look_when_due(key, now);
        }
    }

    /// Whether the answer to `request`, which this coordinator made and which
    /// has yet to leave this node, would still tell it something.
    pub fn waits_for(&self, request: &Request) -> bool {
        let known = |key| self.recoveries.get(&key);
        match request {
            Request::Seal(seal) => {
                known(seal.member.key).is_some_and(|known| known.seal_again_at.is_some())
            }
            Request::Stop(stop) => {
                known(stop.key).is_some_and(|known| known.stop_again_at.is_some())
            }
            Request::Verify(call) | Request::Repair(Repair { call, .. }) => {
                let held = (call.to, call.range);
                let asked = known(call.key).and_then(|known| known.verifying.get(&held));
                asked.is_some_and(|asked| asked.call == *call)
            }
            _ => true,
        }
    }

    /// A verification or a copy left this node on connection `link`.
    pub fn on_sent(&mut self, request: &Request, link: u64) {
        let call = match request {
            Request::Verify(call) => *call,
            Request::Repair(repair) => repair.call,
            _ => return,
        };
        if let Some(asked) = self
            .recoveries
            .get_mut(&call.key)
            .and_then(|recovery| recovery.verifying.get_mut(&(call.to, call.range)))
            .filter(|asked| asked.call == call)
        {
            asked.link = Some(link);
        }
    }

    /// Connection `link` is gone. An answer comes back on the connection
    /// its call went out on, so the calls that left on this one will not
    /// be answered. Each is made again after a pause, and its holder is
    /// given no longer for it.
    pub fn on_link_down(&mut self, now: MonoTime, link: u64) {
        let mut touched = Vec::new();
        for (key, recovery) in &mut self.recoveries {
            let lost: Vec<Held> = recovery
                .verifying
                .iter()
                .filter(|(_, asked)| asked.link == Some(link))
                .map(|(held, _)| *held)
                .collect();
            if !lost.is_empty() {
                touched.push(*key);
            }
            for held in lost {
                let Some(asked) = recovery.verifying.remove(&held) else {
                    continue;
                };
                retire(recovery, asked);
                recovery.verify_again_at.insert(held, now + ASK_AGAIN);
                // A copy may have been made all the same. The holder is
                // asked what it holds before it copies again.
                if let Some(source) = asked.source {
                    recovery.lacking.remove(&held);
                    copy_over(recovery, held.0, held.1, Some(source));
                }
            }
        }
        // Whoever a copy was made from is to be asked at once.
        for key in touched {
            self.look_at(key, now);
        }
    }

    // Puts `key` on the agenda for when there is something to do for it by all
    // that is known.
    fn look_when_due(&mut self, key: EpochKey, now: MonoTime) {
        if let Some(due) = self.recoveries.get(&key).and_then(|it| self.due(now, it)) {
            self.look_at(key, due);
        }
    }

    // Puts `key` on the agenda for `at`, unless it is there for before that.
    fn look_at(&mut self, key: EpochKey, at: MonoTime) {
        if let Some(recovery) = self.recoveries.get_mut(&key)
            && recovery.due.is_none_or(|due| at < due)
        {
            if let Some(due) = recovery.due.replace(at) {
                self.agenda.remove(&(due, key));
            }
            self.agenda.insert((at, key));
        }
    }

    /// When [`on_timeout`](Self::on_timeout) next has something to do.
    pub fn next_deadline(&self) -> Option<MonoTime> {
        self.agenda.first().map(|(at, _)| *at)
    }

    // How long to wait for an answer before the request is made again.
    fn ask_again(&self) -> Duration {
        let times = u32::try_from(self.recoveries.len() / ASKED_FOR).unwrap_or(u32::MAX);
        let longer = ASK_AGAIN.saturating_mul(times.saturating_add(1));
        longer.min(ASK_AGAIN_MAX)
    }

    // How long to wait for the other members after the first has answered. If
    // all are clean, one command ends the epoch, and it takes several if not.
    // The shard takes no publish until then, so this grows with nothing.
    fn clean_wait(&self) -> Duration {
        Duration::from_millis(self.view.cluster.settings.seal_clean_wait_ms)
    }

    // When there is something to do for this epoch without any news of it.
    fn due(&self, now: MonoTime, recovery: &Recovery) -> Option<MonoTime> {
        let verifying = recovery
            .verifying
            .values()
            .filter(|asked| !asked.waits)
            .map(|asked| asked.at + asked.allowed + ASK_AGAIN)
            .chain(recovery.verify_again_at.values().copied())
            .chain(recovery.look_again_at.values().copied())
            .min();
        [
            recovery.seal_again_at,
            recovery.behind.values().min().copied(),
            recovery.stop_behind,
            recovery.stop_again_at,
            // Nobody tells when the answer to a proposal comes.
            recovery.proposed.map(|(at, ..)| {
                let since = if self.is_open(at) { now } else { at };
                since + PROPOSE_AGAIN
            }),
            recovery.tell_at,
            recovery.stuck_at,
            verifying,
            recovery.wait_until.filter(|_| !recovery.waited),
        ]
        .into_iter()
        .flatten()
        .min()
    }

    fn stopped(&mut self, key: EpochKey, sequencer: Incarnation, evidence: StopEvidence) {
        let ours = self
            .view
            .epoch(key)
            .is_some_and(|epoch| epoch.sequencer == sequencer);
        if let Some(recovery) = self.recoveries.get_mut(&key).filter(|_| ours) {
            // A receipt from the sequencer itself carries its frozen commit
            // and is kept. An attestation is replaced by a newer one.
            if !matches!(recovery.stop, Some(StopEvidence::Stopped { .. })) {
                recovery.stop = Some(evidence);
            }
        }
    }

    // Whether a fence is about a member the epoch has. Anything else
    // would sit in the answers, keep the member from being asked again
    // and be refused by the registry every time.
    fn is_member(&self, fence: &FenceReceipt) -> bool {
        self.view
            .epoch(fence.key)
            .is_some_and(|epoch| epoch.replica(fence.member.node) == Some(fence.member))
    }

    // Whether this node acts for `shard` in the first place: the
    // sequencer of its current epoch does, and the leading voter when the
    // shard has none.
    fn acts_for(&self, shard: &ShardView) -> bool {
        match shard.current() {
            Some(current) => current.sequencer == self.me,
            None => self.leads,
        }
    }

    // Whether this node steps in for the recovery of `epoch` because
    // whoever acts for the shard got nowhere: the registry has recorded
    // no transition of the epoch for this node's place among the
    // candidates times the takeover timeout, in registry time. Several
    // nodes may step in at once. The registry applies each step only if
    // it still holds, so they arrive at one outcome.
    fn takes_over(&self, shard: &ShardView, epoch: &EpochView) -> bool {
        let step = self.view.cluster.settings.recovery_takeover_timeout_ms;
        let quiet = self.view.time_ms.saturating_sub(epoch.last_transition_ms);
        // Before the first turn has come nobody steps in, and nobody
        // needs to be ranked: the common case costs one comparison.
        if quiet < step {
            return false;
        }
        let candidates = self.candidates(shard, epoch);
        let Some(place) = candidates.iter().position(|node| *node == self.me.node) else {
            return false;
        };
        quiet >= step.saturating_mul(place as u64 + 1)
    }

    // The nodes beside the members of `epoch` that are asked for what is
    // left of it, `whole`. The first make a copy in place of a member that
    // is away, one for each. A node that has made one stays in, also when
    // the member is back: what it holds counts. So does one that is at it,
    // for a member that comes and goes would have it start over each time.
    // Otherwise those come first
    // that hold the shard's current epoch, and then by node, so that whoever
    // coordinates next picks the same. One more comes in for each holder
    // that is stuck, a member or one of these. It can be a copy that takes
    // long, and all who make another slow it down: the second such comes
    // after twice the time, the third after twice that.
    //
    // The second are asked for what they hold and are given no copy to
    // make. They are nodes that have one and are given nothing new. Every
    // other node is among them where a stretch is `lost` to all who were
    // asked, or too few can make a copy. One can have made it for somebody
    // who coordinated before and is gone, and nothing on record says so.
    fn spares(
        &self,
        epoch: &EpochView,
        recovery: &Recovery,
        now: MonoTime,
        whole: &[OffsetRange],
        lost: bool,
    ) -> (Vec<Incarnation>, Vec<Incarnation>) {
        let here = |node: &NodeId| {
            let known = self.view.nodes.get(node)?;
            // Booted in the generation of today, whatever that of the epoch.
            let boot = Incarnation {
                generation: self.me.generation,
                node: *node,
                boot_slot: known.boot?,
            };
            let kept = matches!(known.state, NodeState::Active | NodeState::Draining);
            (known.up && kept && !self.view.is_shut_out(boot)).then_some((boot, known))
        };
        // A view that does not know a member at all is a partial one.
        let away = epoch
            .replicas
            .iter()
            .filter(|member| {
                self.view.nodes.contains_key(&member.node) && here(&member.node).is_none()
            })
            .count();
        let current = self
            .view
            .shard(epoch.key.shard)
            .and_then(|shard| shard.current());
        let listed = |node: NodeId| {
            let mut copies = epoch.locations.iter().filter(|copy| copy.node == node);
            copies.any(|copy| whole.iter().any(|part| overlaps(part, &copy.range)))
        };
        let mut others: Vec<(bool, bool, Incarnation, bool)> = self
            .view
            .nodes
            .keys()
            .filter(|node| epoch.replica(**node).is_none())
            .filter_map(here)
            .map(|(boot, known)| {
                let made = recovery.receipts.iter().any(|made| made.holder == boot)
                    || recovery.vouched.iter().any(|(holder, _)| *holder == boot);
                let mut silent = recovery.silent.iter();
                let at_it = silent.any(|((holder, _), silence)| *holder == boot && silence.copy);
                let far = current.is_none_or(|current| current.replica(boot.node).is_none());
                // A node on its way out keeps what it has and is given
                // nothing new.
                let free = known.state == NodeState::Active
                    && known.weight > 0
                    && known.roles.contains(Roles::STORAGE);
                (!(made || at_it || listed(boot.node)), far, boot, free)
            })
            .collect();
        others.sort_unstable();
        let made = |(new, ..): &(bool, bool, Incarnation, bool)| !new;
        let (mut makers, mut rest): (Vec<_>, Vec<_>) =
            others.into_iter().partition(|(.., free)| *free);
        let members = epoch
            .replicas
            .iter()
            .filter_map(|member| here(&member.node));
        let mut stuck: Vec<Duration> = members
            .filter_map(|(boot, _)| recovery.stuck(now, &boot, whole))
            .collect();
        let mut taken = 0;
        let few = loop {
            let longest = stuck.iter().max().map_or(0, |time| time.as_secs());
            let doublings = (longest / STUCK.as_secs()).checked_ilog2();
            let more = doublings.map_or(0, |times| stuck.len().min(times as usize + 1));
            let enough = taken >= away + more;
            match makers.get(taken) {
                Some(other) if !enough || made(other) => {
                    taken += 1;
                    stuck.extend(recovery.stuck(now, &other.2, whole));
                }
                _ => break !enough,
            }
        };
        rest.extend(makers.split_off(taken));
        rest.retain(|other| lost || few || made(other));
        let boots = |others: Vec<_>| others.into_iter().map(|(_, _, boot, _)| boot).collect();
        (boots(makers), boots(rest))
    }

    // The nodes that may step in for `epoch`, in the order of their turn:
    // the storage members of the epoch after it, then its own members,
    // then the voters, each group by descending takeover rank and then
    // by node, and each node once. Only a node the registry shows as up
    // and not banned has a turn, so that one that is known to be away
    // does not hold up the next.
    fn candidates(&self, shard: &ShardView, epoch: &EpochView) -> Vec<NodeId> {
        let able = |node: &NodeId| {
            self.view.nodes.get(node).is_some_and(|known| {
                known.up && matches!(known.state, NodeState::Active | NodeState::Draining)
            })
        };
        let nodes = |members: &[Incarnation]| -> Vec<NodeId> {
            members.iter().map(|member| member.node).collect()
        };
        // The epoch after this one is the next entry of the shard's
        // history, whatever its number: a later generation may count
        // epochs anew.
        let successor = shard
            .epochs
            .iter()
            .position(|known| known.key == epoch.key)
            .and_then(|at| shard.epochs.get(at + 1))
            .map(|next| nodes(&next.replicas))
            .unwrap_or_default();
        let voters = self
            .view
            .nodes
            .iter()
            .filter(|(_, known)| self.view.cluster.voters.contains(&known.replica))
            .map(|(node, _)| *node)
            .collect();
        // The sequencer of the current epoch acts for the shard as it is.
        // The others are there for when it gets nowhere, and a turn of its
        // own would only make them wait.
        let acting = shard.current().map(|current| current.sequencer.node);
        let mut ordered = Vec::new();
        for mut group in [successor, nodes(&epoch.replicas), voters] {
            group.sort_by_key(|node| (Reverse(takeover_rank(epoch.key, *node)), *node));
            for node in group {
                if Some(node) != acting && able(&node) && !ordered.contains(&node) {
                    ordered.push(node);
                }
            }
        }
        ordered
    }

    // Does what there is to do for the epochs that are not recovered.
    //
    // With very many of them most only wait at any time, and what comes in is
    // about a few. So the others are passed over, or a node would do nothing
    // but look at them.
    fn drive(&mut self, now: MonoTime, out: &mut Vec<Output>) {
        let view = Arc::clone(&self.view);
        let before = self
            .driven
            .take()
            .filter(|driven| driven.leads == self.leads && has_same_nodes(&driven.view, &view));
        let all = || view.shards.iter().map(|shard| shard.shard).collect();
        let changed: BTreeSet<ShardId> = match &before {
            None => all(),
            Some(driven) => changed_shards(&driven.view, &view),
        };
        let all_at = before.map(|driven| driven.all_at).filter(|at| now < *at);
        let shards: BTreeSet<ShardId> = match all_at {
            None => all(),
            Some(_) => {
                let due = self.agenda.iter().take_while(|(at, _)| *at <= now);
                let due = due.map(|(_, key)| key.shard);
                due.chain(changed.iter().copied()).collect()
            }
        };
        for shard in shards {
            let is_changed = changed.contains(&shard);
            let Some(shard) = view.shard(shard) else {
                continue;
            };
            // Every outstanding epoch is fenced without waiting for the
            // repair of an older one. Unresolved epochs come oldest first.
            for epoch in shard.unresolved() {
                if is_changed || !self.only_waits(now, shard, epoch) {
                    self.drive_one(now, shard, epoch, out);
                }
            }
        }
        if !changed.is_empty() {
            let is_over = |key: &&EpochKey| {
                changed.contains(&key.shard)
                    && view
                        .epoch(**key)
                        .is_none_or(|epoch| matches!(epoch.phase, Phase::Open | Phase::Recovered))
            };
            let over: Vec<EpochKey> = self.recoveries.keys().filter(is_over).copied().collect();
            for key in over {
                self.let_go(key);
            }
        }
        self.driven = Some(Driven {
            view,
            leads: self.leads,
            all_at: all_at.unwrap_or(now + LOOK_AT_ALL),
        });
        #[cfg(debug_assertions)]
        self.check_passed_over(now);
    }

    // Everything that was passed over has nothing to do, and will have nothing
    // before it is looked at.
    #[cfg(debug_assertions)]
    fn check_passed_over(&mut self, now: MonoTime) {
        let view = Arc::clone(&self.view);
        for epoch in view.shards.iter().flat_map(|shard| shard.unresolved()) {
            let Some(known) = self.recoveries.get(&epoch.key) else {
                continue;
            };
            if known.due.is_some_and(|at| at <= now) {
                continue;
            }
            let (calls, mut known) = (self.calls, known.clone());
            // Nobody says when a proposal has its answer. The next look finds
            // that, within the time after which it would be made again.
            if let Some((at, ..)) = &mut known.proposed {
                *at = now;
            }
            let (mut out, mut recovery) = (Vec::new(), known.clone());
            for _ in 0..STEPS {
                self.step(now, epoch, &mut recovery, &mut out);
            }
            self.calls = calls;
            assert!(
                out.is_empty(),
                "at {now:?} passed over {known:?}, with {out:?} to do"
            );
            let due = self.due(now, &recovery);
            assert!(
                due.is_none_or(|due| known.due.is_some_and(|noted| noted <= due)),
                "at {now:?} passed over {known:?}, with {recovery:?} due before that"
            );
        }
    }

    fn drive_one(
        &mut self,
        now: MonoTime,
        shard: &ShardView,
        epoch: &EpochView,
        out: &mut Vec<Output>,
    ) {
        let known = self.let_go(epoch.key);
        let Some(mut recovery) = self.take_up(shard, epoch, known) else {
            return;
        };
        // What there is to do depends on what is noted, and a step notes what
        // it found and whom it asked. Only one that leaves everything as it
        // was shows that there is no more to do until something happens.
        recovery.looked_at = now;
        let mut is_settled = false;
        for _ in 0..STEPS {
            let before = recovery.clone();
            #[cfg(test)]
            {
                self.steps += 1;
            }
            self.step(now, epoch, &mut recovery, out);
            is_settled = recovery == before;
            if is_settled {
                break;
            }
        }
        self.recoveries.insert(epoch.key, recovery);
        self.look_when_due(epoch.key, now);
        if !is_settled {
            self.look_at(epoch.key, now + BEHIND_AGAIN);
        }
    }

    // Takes what is known of `key` out, and off the agenda.
    fn let_go(&mut self, key: EpochKey) -> Option<Recovery> {
        let mut recovery = self.recoveries.remove(&key)?;
        if let Some(due) = recovery.due.take() {
            self.agenda.remove(&(due, key));
        }
        Some(recovery)
    }

    // Whether there is nothing to do for `epoch`, of which the registry says
    // what it said before.
    fn only_waits(&self, now: MonoTime, shard: &ShardView, epoch: &EpochView) -> bool {
        let known = self.recoveries.get(&epoch.key);
        match (known, self.part_in(shard, epoch, known)) {
            (None, None) => true,
            (Some(known), Some(part)) => {
                let is_same = known.own_move.is_some() == (part == Part::GoesOn);
                let is_due = known.due.is_some_and(|due| due <= now);
                is_same && !is_due && now.saturating_since(known.looked_at) < TRUSTED
            }
            _ => false,
        }
    }

    // Whether this node is to act for `epoch`, of which it has gathered what
    // is `known`, and whether only because it began.
    fn part_in(
        &self,
        shard: &ShardView,
        epoch: &EpochView,
        known: Option<&Recovery>,
    ) -> Option<Part> {
        if self.acts_for(shard) || self.takes_over(shard, epoch) {
            return Some(Part::Acts);
        }
        let moved = known.is_some_and(|known| known.moved(epoch));
        moved.then_some(Part::GoesOn)
    }

    // What is `known` of `epoch`, or nothing yet, if this node is to act for
    // it. Otherwise that is forgotten.
    fn take_up(
        &self,
        shard: &ShardView,
        epoch: &EpochView,
        known: Option<Recovery>,
    ) -> Option<Recovery> {
        let part = self.part_in(shard, epoch, known.as_ref())?;
        let mut recovery = known.unwrap_or_default();
        recovery.own_move = (part == Part::GoesOn).then_some(epoch.last_transition_ms);
        Some(recovery)
    }

    // Does what there is to do for `epoch` now.
    fn step(
        &mut self,
        now: MonoTime,
        epoch: &EpochView,
        recovery: &mut Recovery,
        out: &mut Vec<Output>,
    ) {
        if recovery.phase != Some(epoch.phase) {
            // A proposal made in an earlier phase has had its
            // answer: the phase moved.
            recovery.phase = Some(epoch.phase);
            recovery.proposed = None;
        }
        // The note of a proposal only holds back its repeat for a
        // while, or for as long as that may still have its answer to come.
        // Past that it says nothing, and keeping it would leave a deadline
        // that is due for ever once the command no longer applies.
        if recovery
            .proposed
            .is_some_and(|(at, ..)| now.saturating_since(at) >= PROPOSE_AGAIN && !self.is_open(at))
        {
            recovery.proposed = None;
        }
        match epoch.phase {
            Phase::Closing | Phase::Fenced => self.seal(now, epoch, recovery, out),
            Phase::Decided => self.repair(now, epoch, recovery, out),
            Phase::Open | Phase::Recovered => {}
        }
    }

    // Whether the boot that gave `answer` is the one its node runs as.
    fn is_from_now(&self, answer: &SealAnswer) -> bool {
        let by = answer.fence.answered_by;
        // A view that does not know the node is a partial one.
        let node = self.view.nodes.get(&by.node);
        node.is_none_or(|node| node.boot == Some(by.boot_slot))
    }

    // Asks the members for what they hold, except those that said so since
    // they booted last.
    fn ask_members(
        &self,
        now: MonoTime,
        epoch: &EpochView,
        superseded: Slot,
        recovery: &mut Recovery,
        out: &mut Vec<Output>,
    ) {
        // Everybody who owes an answer is asked at a pace. One that was
        // behind is asked again as soon as it can have caught up: the
        // wait for clean answers is as long as that pace, and a member
        // that is well would miss it.
        let due = recovery.seal_again_at.is_none_or(|at| now >= at);
        let mut owed = false;
        let destroyed = &self.view.cluster.destroyed;
        let left = epoch.replicas.iter();
        for replica in left.filter(|member| !destroyed.contains(&member.node)) {
            let answered = recovery
                .answers
                .get(&replica.node)
                .is_some_and(|answer| answer.tail.is_some() && self.is_from_now(answer));
            if answered {
                recovery.behind.remove(&replica.node);
                continue;
            }
            owed = true;
            let caught_up = recovery
                .behind
                .get(&replica.node)
                .is_some_and(|at| now >= *at);
            if !due && !caught_up {
                continue;
            }
            recovery.behind.remove(&replica.node);
            out.push(Output::Send {
                to: replica.node,
                request: Request::Seal(Seal {
                    member: Member {
                        key: epoch.key,
                        sequencer: epoch.sequencer,
                        replica: *replica,
                    },
                    required_slot: superseded,
                }),
            });
        }
        if !owed {
            recovery.seal_again_at = None;
        } else if due {
            recovery.seal_again_at = Some(now + self.ask_again());
        }
    }

    // Before the end is fixed: fence the members and propose an end as soon
    // as the evidence allows one.
    fn seal(
        &self,
        now: MonoTime,
        epoch: &EpochView,
        recovery: &mut Recovery,
        out: &mut Vec<Output>,
    ) {
        let Some(superseded) = epoch.superseded else {
            return;
        };
        self.ask_members(now, epoch, superseded, recovery, out);

        let answers: Vec<SealAnswer> = recovery.answers.values().cloned().collect();
        // What each member is known to hold: its answer to this node, or
        // else what the registry has on record of it. A member may have
        // answered a coordinator that is gone and be gone itself, and
        // its word still counts towards an end. One that was destroyed
        // before the cluster was recovered is given up for every epoch.
        let destroyed = &self.view.cluster.destroyed;
        let active = self.view.active_generation();
        let end = epoch.end_with(&answers, destroyed, active).ok();
        let (all_answered, any_dirty) = {
            let members = epoch.replicas.iter();
            let left: Vec<_> = members
                .filter(|member| !destroyed.contains(&member.node))
                .collect();
            let tails: Vec<_> = left
                .iter()
                .filter_map(|member| {
                    let here = recovery.answers.get(&member.node);
                    here.and_then(|answer| answer.tail.as_ref()).or_else(|| {
                        epoch
                            .evidence_of(member.node)
                            .and_then(|known| known.tail.as_ref())
                    })
                })
                .collect();
            (
                tails.len() == left.len(),
                tails.iter().any(|tail| !tail.clean),
            )
        };
        // The handoff in one step takes every member's own clean answer,
        // and nobody verifies anything after it, so none of them may lack
        // anything through the end, and there may be no loss to tell of. One
        // of a boot that is over says nothing of what the store has now, and
        // what is on a node that was blocked or removed is no copy for
        // anybody.
        let clean_here = answers
            .iter()
            .filter(|answer| {
                let node = self.view.nodes.get(&answer.fence.member.node);
                let holds_all = |tail: &TailReport| {
                    let end = end.as_ref().filter(|end| end.losses.is_empty());
                    tail.clean && end.is_some_and(|end| end.end <= tail.tail)
                };
                answer.tail.as_ref().is_some_and(holds_all)
                    && self.is_from_now(answer)
                    && !node.is_some_and(is_shut_out)
            })
            .count();
        // The nodes that were lost with an earlier generation may have ended
        // the epoch elsewhere. Then no clean tail says where, and the end
        // takes the word of every member.
        let is_over = active != Some(epoch.key.generation);
        let command = if clean_here == epoch.replicas.len() && !is_over {
            // Every member is clean: the handoff completes in one step, and
            // there is nobody left to wait for.
            recovery.waited = true;
            Command::SealClean {
                key: epoch.key,
                answers,
                commits: Vec::new(),
            }
        } else {
            // Give the remaining members a moment to answer clean, unless
            // one already answered dirty or none remains. One that the
            // voters took down for its silence is not waited for, and nor
            // is one that is blocked or removed, whose word does not count.
            // One that reported its own shutdown is: it answers while it
            // stops. The wait runs from the first answer that came to this
            // node. It takes place once, but nothing is over with it before
            // there is an end to propose or the time has passed.
            let silent = epoch.replicas.iter().any(|member| {
                let known = self.view.nodes.get(&member.node);
                known.is_some_and(|node| !node.state.is_member() || (!node.up && !node.stopped))
                    && !recovery.answers.contains_key(&member.node)
            });
            let is_late = recovery.wait_until.is_some_and(|until| until <= now);
            if !any_dirty && !all_answered && !silent && !recovery.waited && !is_late {
                return;
            }
            recovery.waited |= end.is_some() || is_late;
            if end.is_some() {
                // A clean tail can supply the end. So do R dirty ones: the
                // longest verified prefix, with the rest declared lost.
                Command::Decided {
                    key: epoch.key,
                    answers,
                    commits: Vec::new(),
                    durable: Vec::new(),
                }
            } else if epoch.phase == Phase::Closing {
                // A fence is somebody's answer. Without one of its own
                // this node has nothing to propose.
                if answers.is_empty() {
                    return;
                }
                Command::Fenced {
                    key: epoch.key,
                    answers,
                }
            } else {
                // Fenced already, and no end yet: wait for more members.
                // What a member answered meanwhile is put on record all
                // the same, also where it takes back what an earlier boot
                // of it had reported. Whoever has to end the epoch by
                // force goes by the record, and must take neither a
                // member that answered for one that never did, nor a tail
                // for one that is still held.
                let news = answers
                    .iter()
                    .any(|answer| epoch.would_learn(answer) == Ok(true));
                if !news {
                    return;
                }
                Command::Fenced {
                    key: epoch.key,
                    answers,
                }
            }
        };
        self.propose(now, recovery, vec![command], out);
    }

    // After the end is fixed: have every member verify the uncertain
    // stretches, prove the old sequencer stopped if anything was lost, and
    // close the epoch.
    fn repair(
        &mut self,
        now: MonoTime,
        epoch: &EpochView,
        recovery: &mut Recovery,
        out: &mut Vec<Output>,
    ) {
        let (Some(decision), Some(superseded)) = (&epoch.decision, epoch.superseded) else {
            return;
        };
        recovery.waited = true;
        let stop_due = recovery.stop_again_at.is_none_or(|at| now >= at)
            || recovery.stop_behind.is_some_and(|at| now >= at);
        let whole = retained(epoch.repair_from(), decision.end, &decision.losses);
        let mut stretches = pieces(&whole, &recovery.cuts);
        // The boot that holds each member's store now. A receipt counts only
        // from that boot, so that is the one to ask. A node that has not
        // booted, or not since the cluster was recovered, or is blocked or
        // removed, or whose boot is banned, can give no word that counts and
        // is not asked.
        let mut holders: Vec<Incarnation> = epoch
            .replicas
            .iter()
            .filter_map(|member| match self.view.nodes.get(&member.node) {
                Some(node) if matches!(node.state, NodeState::Blocked | NodeState::Removed) => None,
                Some(_) => {
                    let boot = self.view.incarnation(member.node);
                    boot.filter(|boot| boot.generation == self.me.generation)
                }
                // The registry never forgets a node. A view without it is
                // a partial one, and the member is asked as assigned.
                None => Some(*member),
            })
            .filter(|holder| !self.view.is_shut_out(*holder))
            .collect();
        // The registry wants as many copies as the epoch had members, on
        // as many stores, and does not mind whose they are. For a member
        // that is away another node makes one.
        // Who can say now what is there: the members that are up, those that
        // stand in for the others, and those on record.
        let is_up = |holder: &Incarnation| {
            let node = self.view.nodes.get(&holder.node);
            node.is_none_or(|node| node.up)
        };
        let (makers, listed) = self.spares(epoch, recovery, now, &whole, false);
        let members = holders.iter().filter(|holder| is_up(holder));
        let here: Vec<Incarnation> = members.chain(&makers).chain(&listed).copied().collect();
        // It goes by the last word of each, also while they are asked again:
        // a search that ended then would be given up each time before a node
        // that takes long has answered. One that is stuck in it has none.
        let nobody = |recovery: &Recovery, stretch: &OffsetRange| {
            let made = &recovery.receipts;
            !made.iter().any(|by| holds(made, by.holder.node, stretch))
                && here.iter().all(|holder| {
                    recovery.holes.contains_key(&(*holder, *stretch))
                        || recovery.stuck(now, holder, &[*stretch]).is_some()
                })
        };
        // Who says that it has a stretch may serve it to nobody, for as long
        // as its link for that is down. Then it is worth a look elsewhere.
        // A copy that is only slow is given twice as long after each attempt,
        // and all of them together do not take three times what it is given.
        let fails = |recovery: &Recovery, stretch: &OffsetRange| {
            let mut failing = recovery.failing.iter().filter(|((_, of), _)| of == stretch);
            failing.any(|(held, time)| {
                let given = recovery.copy_patience.get(held);
                *time >= *given.unwrap_or(&COPY_TIMEOUT) * 3
            })
        };
        // A stretch that nobody has whole can still be there in pieces:
        // each holder lacks another part of it. It is cut where their
        // damage begins and ends, and each piece has its own holders. A
        // node that is still looking for the first time may have it whole.
        for stretch in &stretches {
            let looking = recovery.verifying.keys().any(|held| {
                held.1 == *stretch
                    && is_up(&held.0)
                    && !recovery.holes.contains_key(held)
                    && !recovery.expired.contains_key(held)
                    && recovery.stuck(now, &held.0, &[*stretch]).is_none()
            });
            let gone = nobody(recovery, stretch) || fails(recovery, stretch);
            if looking || recovery.cuts.len() >= MAX_CUTS || !gone {
                continue;
            }
            for ((_, of), hole) in &recovery.holes {
                if of == stretch {
                    let ends = [Some(hole.first()), hole.last().next()];
                    let inside = ends.into_iter().flatten().map(Offset::get);
                    recovery.cuts.extend(
                        inside.filter(|at| {
                            *at > stretch.first().get() && *at <= stretch.last().get()
                        }),
                    );
                }
            }
        }
        // Who lacks a stretch that is cut lacks the pieces that lie in the
        // damage. The others are asked about anew.
        let uncut = std::mem::replace(&mut stretches, pieces(&whole, &recovery.cuts));
        let mut lacked = Vec::new();
        for ((holder, of), hole) in &recovery.holes {
            if uncut.contains(of) && !stretches.contains(of) {
                let parts = stretches.iter().filter(|part| of.covers(part));
                let gone = parts.filter(|part| hole.covers(part));
                lacked.extend(gone.map(|part| (*holder, *part)));
            }
        }
        for held in lacked {
            recovery.lacking.insert(held);
            recovery.holes.insert(held, held.1);
        }
        let nowhere = stretches.iter().copied();
        let nowhere: Vec<_> = nowhere.filter(|of| nobody(recovery, of)).collect();
        let lost = !nowhere.is_empty();
        let search = lost || stretches.iter().any(|of| fails(recovery, of));
        // The end stands, and it can rest on a record that its source has
        // lost since, with its power or with its disk. Only the member can
        // say so, and the record has to say it: whoever may declare a
        // record lost goes by who is known to hold it. As long as all is
        // found there is no need to ask. But what was said goes on record at
        // once all the same: another node can be the one that ends this, and
        // it has not heard it.
        let mut news: Vec<SealAnswer> = Vec::new();
        if recovery.has_news {
            let answers = recovery.answers.values();
            let new = answers.filter(|answer| epoch.would_learn(answer) == Ok(true));
            news.extend(new.cloned());
            recovery.has_news = !news.is_empty();
        }
        if lost {
            self.ask_members(now, epoch, superseded, recovery, out);
        } else {
            recovery.seal_again_at = None;
            recovery.behind.clear();
        }
        // Who is only looked through is given no copy to make: it would be
        // given up when the search is over, and that casts doubt on where it
        // was made from.
        let (makers, searched) = self.spares(epoch, recovery, now, &whole, search);
        holders.extend(makers);
        holders.extend(&searched);
        recovery.room = holders.len() * stretches.len() * 4;
        // What the calls rely on. When it changes, the calls that are out
        // were made for something else and are given up.
        let relies_on = (decision.version, holders.clone());
        if recovery
            .basis
            .as_ref()
            .is_none_or(|(version, known, _)| (*version, known) != (relies_on.0, &relies_on.1))
        {
            let fits = recovery
                .basis
                .as_ref()
                .map(|(version, known, _)| (*version, known.clone()));
            recovery.basis = Some((relies_on.0, relies_on.1, self.view.applied));
            // A call made under another version of the decision, to a
            // holder that is gone or naming a source that is gone, is
            // given up on. The others still ask the right thing of the
            // right store and stay out: a set of holders that keeps
            // changing must not keep everybody from ever answering.
            let same_version = fits.is_some_and(|(version, _)| version == decision.version);
            let stale: Vec<Held> = recovery
                .verifying
                .iter()
                .filter(|((holder, _), asked)| {
                    !same_version
                        || !holders.contains(holder)
                        || asked
                            .source
                            .is_some_and(|source| !holders.contains(&source))
                })
                .map(|(held, _)| *held)
                .collect();
            for held in stale {
                if let Some(asked) = recovery.verifying.remove(&held) {
                    retire(recovery, asked);
                    if let Some(source) = asked.source {
                        copy_over(recovery, held.0, held.1, Some(source));
                    }
                }
            }
            recovery.verify_again_at.clear();
        }
        let required_slot = recovery
            .basis
            .as_ref()
            .map_or(self.view.applied, |(_, _, slot)| *slot);
        // Receipts taken against another decision say nothing about this
        // one, neither does the word of a boot that is gone, and a
        // receipt for offsets nobody needs verified is not carried along.
        recovery.receipts.retain(|receipt| {
            receipt.decided_at == decision.decided_at
                && holders.contains(&receipt.holder)
                && receipt
                    .ranges
                    .iter()
                    .any(|range| stretches.iter().any(|stretch| overlaps(stretch, range)))
        });
        let current =
            |(holder, stretch): &Held| holders.contains(holder) && stretches.contains(stretch);
        // A call for a stretch that changed, because more of the epoch
        // was proven since, is given up on.
        let changed: Vec<Held> = recovery
            .verifying
            .keys()
            .filter(|held| !current(held))
            .copied()
            .collect();
        for held in changed {
            if let Some(asked) = recovery.verifying.remove(&held) {
                retire(recovery, asked);
                if let Some(source) = asked.source {
                    copy_over(recovery, held.0, held.1, Some(source));
                }
            }
        }
        recovery.verify_again_at.retain(|held, _| current(held));
        recovery.look_again_at.retain(|held, _| current(held));
        recovery.earned.retain(|held, _| current(held));
        recovery.expired.retain(|held, _| current(held));
        recovery.lacking.retain(current);
        recovery.vouched.retain(current);
        recovery.holes.retain(|held, _| current(held));
        // A holder is no less silent for a stretch that was cut. But no copy
        // is waited for where there is nothing to copy from, or of one that
        // is given none to make any more.
        for ((holder, of), mut silence) in std::mem::take(&mut recovery.silent) {
            if holders.contains(&holder) {
                silence.copy &= !searched.contains(&holder);
                let parts = stretches.iter().filter(|part| overlaps(part, &of));
                for part in parts.filter(|part| !silence.copy || !nowhere.contains(part)) {
                    let known = recovery.silent.entry((holder, *part)).or_insert(silence);
                    let copy = known.copy || silence.copy;
                    if silence.time(now) > known.time(now) {
                        *known = silence;
                    }
                    known.copy = copy;
                }
            }
        }
        let wanted = |held: &Held| current(held) && !nowhere.contains(&held.1);
        recovery.failing.retain(|held, _| wanted(held));
        recovery.last_source.retain(|held, _| current(held));
        recovery.same_source.retain(|held, _| current(held));
        recovery.patience.retain(|held, _| current(held));
        recovery.copy_patience.retain(|held, _| current(held));
        // A note about a boot that is gone is about a store nobody is
        // asked any more.
        recovery.latest.retain(|held, _| current(held));
        // What has run out is retired before anything is decided on it,
        // so that nothing stays due once it is over.
        recovery.verify_again_at.retain(|_, at| now < *at);
        let overdue: Vec<Held> = recovery
            .verifying
            .iter()
            .filter(|(_, asked)| !asked.waits)
            .filter(|(_, asked)| now.saturating_since(asked.at) >= asked.allowed + ASK_AGAIN)
            .map(|(held, _)| *held)
            .collect();
        for held in overdue {
            let Some(asked) = recovery.verifying.remove(&held) else {
                continue;
            };
            retire(recovery, asked);
            match asked.source {
                // A verification that took too long is given twice as
                // long the next time, up to a limit. Its answer still
                // counts until the next call is made.
                None => {
                    let longer = (asked.allowed * 2).min(VERIFY_TIMEOUT_MAX);
                    give(recovery, held, false, longer);
                    *recovery.expired.entry(held).or_default() += 1;
                }
                // A copy that was never answered may have been made. The
                // holder is asked what it holds before it copies again, at
                // once unless this goes on for a while.
                Some(source) => {
                    recovery.lacking.remove(&held);
                    copy_over(recovery, held.0, held.1, Some(source));
                    let took = now.saturating_since(asked.at);
                    let pause = recovery.pause(held, source, took);
                    if pause > ASK_AGAIN {
                        recovery.verify_again_at.insert(held, now + pause);
                    }
                }
            }
        }
        // Every stretch has to be on as many stores as the epoch had
        // members. Where there is none to hold, the registry asks for no
        // receipt. Once enough hold a stretch the others are left alone.
        let mut covered = true;
        let mut waiting = BTreeSet::new();
        for stretch in &stretches {
            let held = |holder: &&Incarnation| holds(&recovery.receipts, holder.node, stretch);
            if holders.iter().filter(held).count() >= epoch.replicas.len() {
                recovery.silent.retain(|(_, of), _| of != stretch);
                recovery.failing.retain(|(_, of), _| of != stretch);
                continue;
            }
            covered = false;
            for holder in &holders {
                if holds(&recovery.receipts, holder.node, stretch) {
                    continue;
                }
                let held = (*holder, *stretch);
                // An answer may still come, and a refusal is not asked
                // about again at once.
                if recovery.verifying.contains_key(&held)
                    || recovery.verify_again_at.contains_key(&held)
                {
                    continue;
                }
                // A holder that lacks the stretch copies it from one that
                // has verified it, and from another one each time.
                let source = if recovery.lacking.contains(&held) {
                    let mut sources = holders.iter().filter(|other| {
                        other.node != holder.node && holds(&recovery.receipts, other.node, stretch)
                    });
                    let last = recovery.last_source.get(&held).copied();
                    let again = recovery.same_source.remove(&held);
                    let next = again
                        .and_then(|node| sources.clone().find(|other| other.node == node))
                        .or_else(|| {
                            sources
                                .clone()
                                .find(|other| last.is_none_or(|last| other.node > last))
                        })
                        .or_else(|| sources.next());
                    match next {
                        Some(source) if !searched.contains(holder) => {
                            recovery.last_source.insert(held, source.node);
                            Some(*source)
                        }
                        // Until somebody holds it there is nobody to
                        // copy from, and who is only asked what it holds
                        // makes no copy. What is noted of this holder may
                        // be old by then, since somebody else can have had
                        // it make one: after a pause it is asked again.
                        _ => {
                            let due = recovery
                                .look_again_at
                                .entry(held)
                                .or_insert(now + LOOK_AGAIN);
                            if now < *due {
                                waiting.insert(held);
                                continue;
                            }
                            recovery.lacking.remove(&held);
                            None
                        }
                    }
                } else {
                    None
                };
                let allowed = match source {
                    Some(_) => recovery
                        .copy_patience
                        .get(&held)
                        .copied()
                        .unwrap_or(COPY_TIMEOUT),
                    None => recovery
                        .patience
                        .get(&held)
                        .copied()
                        .unwrap_or(VERIFY_TIMEOUT),
                };
                self.calls += 1;
                // The number says what the call is, so that its answer
                // can be read when nothing else is remembered of it: a
                // copy's is odd, a verification's even.
                let call = RangeCall {
                    id: self.calls * 2 + u64::from(source.is_some()),
                    to: *holder,
                    key: epoch.key,
                    required_slot,
                    decision: Some(DecisionRef {
                        decided_at: decision.decided_at,
                        version: decision.version,
                    }),
                    range: *stretch,
                    timeout_ms: u64::try_from(allowed.as_millis()).unwrap_or(u64::MAX),
                };
                recovery.latest.insert(held, call.id);
                let silence = recovery.silent.entry(held).or_insert(Silence {
                    since: now,
                    copy: source.is_some(),
                    held: None,
                });
                silence.goes_on(now);
                recovery.verifying.insert(
                    held,
                    Asked {
                        call,
                        source,
                        at: now,
                        waits: false,
                        allowed,
                        link: None,
                    },
                );
                out.push(Output::Send {
                    to: holder.node,
                    request: match source {
                        Some(source) => Request::Repair(Repair { call, source }),
                        None => Request::Verify(call),
                    },
                });
            }
        }
        let silences = recovery.silent.values();
        let silences = silences.map(|silence| look_at_silence(now, silence.since));
        recovery.stuck_at = silences.min();
        // A look is due only at a holder that waits for one now. A timer left
        // behind by any other would stay due for ever.
        recovery
            .look_again_at
            .retain(|held, _| waiting.contains(held));
        // An attestation holds only while the boot that made it is the
        // node's current one, and the node may take part. The registry
        // refuses it otherwise, so such a one is dropped and asked for
        // again.
        if let Some(StopEvidence::ProcessExited { attested_by }) = recovery.stop {
            let node = self.view.nodes.get(&attested_by.node);
            let refused = node
                .is_some_and(|node| node.boot != Some(attested_by.boot_slot) || is_shut_out(node));
            if refused {
                recovery.stop = None;
            }
        }
        let needs_stop = !decision.losses.is_empty() && !epoch.stopped;
        if needs_stop && recovery.stop.is_none() && stop_due {
            recovery.stop_again_at = Some(now + self.ask_again());
            recovery.stop_behind = None;
            out.push(Output::Send {
                to: epoch.sequencer.node,
                request: Request::Stop(Stop {
                    key: epoch.key,
                    sequencer: epoch.sequencer,
                    required_slot: superseded,
                }),
            });
        }
        if !needs_stop || recovery.stop.is_some() {
            recovery.stop_again_at = None;
            recovery.stop_behind = None;
        }
        let mut commands = Vec::new();
        let told = |receipts| Command::Repaired {
            key: epoch.key,
            receipts,
        };
        let mut untold = self.untold(epoch, decision, recovery);
        let first = recovery.untold.iter().map(|(at, _)| *at + TELL_AFTER).min();
        recovery.tell_at = first.filter(|at| now < *at);
        if first.is_some_and(|at| at <= now) {
            commands.push(told(std::mem::take(&mut untold)));
        }
        if !news.is_empty() {
            commands.push(Command::Fenced {
                key: epoch.key,
                answers: news,
            });
            if lost {
                self.propose(now, recovery, commands, out);
                return;
            }
        }
        // The stop does not wait for the copies: recording it can itself
        // shrink what needs copying.
        let stopped = !needs_stop || recovery.stop.is_some();
        if needs_stop && let Some(evidence) = recovery.stop.clone() {
            commands.push(Command::StopSequencer {
                key: epoch.key,
                sequencer: epoch.sequencer,
                evidence,
            });
        }
        if covered && stopped {
            // Nothing can be told once the epoch is recovered. A copy that
            // does not count for that goes on record before.
            untold.retain(|receipt| !recovery.receipts.contains(receipt));
            if !untold.is_empty() {
                commands.push(told(untold));
            }
            commands.push(Command::Recovered {
                key: epoch.key,
                decided_at: decision.decided_at,
                version: decision.version,
                receipts: recovery.receipts.clone(),
            });
        }
        if !commands.is_empty() {
            self.propose(now, recovery, commands, out);
        }
    }

    // The receipts for copies that are not on record. Those that are, or
    // that the registry would not take, are forgotten: a boot that is over
    // may have left its copy behind, but only the next one can say so.
    fn untold(
        &self,
        epoch: &EpochView,
        decision: &Decision,
        recovery: &mut Recovery,
    ) -> Vec<RepairReceipt> {
        if recovery.untold.is_empty() {
            return Vec::new();
        }
        let copies = epoch.copies();
        let kept = retained(epoch.floor, decision.end, &decision.losses);
        recovery.untold.retain(|(_, receipt)| {
            let holder = receipt.holder;
            let speaks = self.view.nodes.get(&holder.node).is_some_and(|node| {
                node.boot == Some(holder.boot_slot)
                    && !matches!(node.state, NodeState::Blocked | NodeState::Removed)
            });
            let known = copies.iter().filter(|copy| copy.node == holder.node);
            let missing = without(&kept, &union(known.map(|copy| copy.range).collect()));
            let news = |range: &OffsetRange| missing.iter().any(|part| overlaps(part, range));
            speaks && receipt.decided_at == decision.decided_at && receipt.ranges.iter().any(news)
        });
        let untold = recovery.untold.iter();
        untold.map(|(_, receipt)| receipt.clone()).collect()
    }

    // Proposes unless the same command was proposed on the same evidence a
    // moment ago: the registry may simply not have applied it yet, and the
    // view can change for other reasons in between.
    fn propose(
        &self,
        now: MonoTime,
        recovery: &mut Recovery,
        commands: Vec<Command>,
        out: &mut Vec<Output>,
    ) {
        let kind = match commands.last() {
            Some(Command::SealClean { .. }) => "seal-clean",
            Some(Command::Decided { .. }) => "decided",
            Some(Command::Fenced { .. }) => "fenced",
            Some(Command::StopSequencer { .. }) => "stop",
            Some(Command::Repaired { .. }) => "repaired",
            _ => "recovered",
        };
        let evidence = recovery.evidence();
        let repeat = recovery.proposed.is_some_and(|(at, last, on)| {
            let is_recent = now.saturating_since(at) < PROPOSE_AGAIN;
            last == kind && on == evidence && (is_recent || self.is_open(at))
        });
        if !repeat {
            recovery.proposed = Some((now, kind, evidence));
            out.push(Output::Propose(commands));
        }
    }
}

// Whether all that `before` and `now` say of the cluster and its nodes is the
// same. What did not change between two states is shared by them.
fn has_same_nodes(before: &RegistryView, now: &RegistryView) -> bool {
    Arc::ptr_eq(&before.nodes, &now.nodes) && Arc::ptr_eq(&before.cluster, &now.cluster)
}

// When a holder that has said nothing since then is looked at next: once it is
// stuck, and after twice the time each time from then on.
fn look_at_silence(now: MonoTime, since: MonoTime) -> MonoTime {
    let times = now.saturating_since(since).as_secs() / STUCK.as_secs();
    since + STUCK * times.checked_ilog2().map_or(1, |power| 2 << power)
}

// The shards on which `now` says something that `before` does not.
fn changed_shards(before: &RegistryView, now: &RegistryView) -> BTreeSet<ShardId> {
    if std::ptr::eq(before, now) {
        return BTreeSet::new();
    }
    let is_same = |at: usize, shard| {
        before
            .shards
            .get(at)
            .is_some_and(|it| Arc::ptr_eq(it, shard))
    };
    let shards = now.shards.iter().enumerate();
    let changed = shards.filter(|(at, shard)| !is_same(*at, shard));
    changed.map(|(_, shard)| shard.shard).collect()
}

// Takes back what `held`'s holder was counted for on that stretch and on
// any that shares an offset with it: the stretch asked about may have
// changed since the call that found the damage. No call to the holder
// counts for those until it is asked anew, which is after call `made`, the
// last one so far.
fn distrust(recovery: &mut Recovery, held: Held, made: u64) {
    let stands = |known: &RepairReceipt| {
        known.holder != held.0 || !known.ranges.iter().any(|range| overlaps(range, &held.1))
    };
    recovery.receipts.retain(stands);
    recovery.untold.retain(|(_, known)| stands(known));
    recovery
        .latest
        .retain(|(holder, stretch), _| *holder != held.0 || !overlaps(stretch, &held.1));
    recovery.denied.insert(held.0, made);
}

// Gives the next verification of `held`, or the next copy, at least
// `longer`.
fn give(recovery: &mut Recovery, held: Held, copy: bool, longer: Duration) {
    let (patience, first) = match copy {
        true => (&mut recovery.copy_patience, COPY_TIMEOUT),
        false => (&mut recovery.patience, VERIFY_TIMEOUT),
    };
    let patience = patience.entry(held).or_insert(first);
    *patience = (*patience).max(longer).min(ALLOWANCE_MAX);
}

// A copy of `stretch` by `target` has ended, or is given up on and may
// have run. Two things it may have seen reach nobody through its
// answer, if there is one.
//
// It read the target's store. If it ended well, its receipt says that
// the stretch is held now, and nothing of what it found damaged outside
// it: whatever else the target was counted for is looked at again. If
// it did not, or nobody knows how it ended, it may have found the
// stretch itself gone after the target last said that it holds it:
// everything the target was counted for is taken back.
//
// Unless it ended well, its `source` may also have told it of damage in
// an answer that came too late to be passed on, or that was dropped
// with the copy. What the source found may reach beyond the stretch
// that was asked of it, since a block that cannot be read takes all it
// holds along: the source is asked anew about everything before it
// counts. A copy that ended well read what it copied, and says nothing
// against its source.
fn copy_over(
    recovery: &mut Recovery,
    target: Incarnation,
    stretch: OffsetRange,
    source: Option<Incarnation>,
) {
    let Some(source) = source else {
        recovery
            .receipts
            .retain(|known| known.holder != target || known.ranges == [stretch]);
        recovery
            .latest
            .retain(|(holder, other), _| *holder != target || *other == stretch);
        return;
    };
    doubt_all(recovery, target);
    doubt_all(recovery, source);
}

// Takes back everything `holder` was counted for. No call to it counts
// until it is asked anew.
//
// What is still to go on record stays. A doubt is no word that the copy is
// gone, and a node that is not listed is not asked before its record is
// given up.
fn doubt_all(recovery: &mut Recovery, holder: Incarnation) {
    recovery.receipts.retain(|known| known.holder != holder);
    recovery.latest.retain(|(other, _), _| *other != holder);
}

// Remembers a call that is given up on, by its number.
fn retire(recovery: &mut Recovery, asked: Asked) {
    let Asked {
        call, source, at, ..
    } = asked;
    recovery.retired.insert(call.id, Retired { source, at });
    while recovery.retired.len() > recovery.room.max(RETIRED) {
        recovery.retired.pop_first();
    }
}

// `whole`, cut at each of `cuts`: the first offset of a piece.
fn pieces(whole: &[OffsetRange], cuts: &BTreeSet<u64>) -> Vec<OffsetRange> {
    let mut pieces = Vec::with_capacity(whole.len() + cuts.len());
    for stretch in whole {
        let mut first = stretch.first();
        let inside = (Excluded(first.get()), Included(stretch.last().get()));
        for at in cuts.range(inside) {
            let before = Offset::new(at - 1).and_then(|last| OffsetRange::new(first, last));
            pieces.extend(before);
            first = Offset::new(*at).unwrap_or(first);
        }
        pieces.extend(OffsetRange::new(first, stretch.last()));
    }
    pieces
}

// Whether the registry takes no word from `node`, whatever it runs as.
fn is_shut_out(node: &NodeView) -> bool {
    matches!(node.state, NodeState::Blocked | NodeState::Removed)
}

// Whether two stretches share an offset.
fn overlaps(a: &OffsetRange, b: &OffsetRange) -> bool {
    a.first() <= b.last() && b.first() <= a.last()
}

// Whether the receipts of `node` cover all of `stretch` between them. A
// holder may have verified a stretch in pieces, under an earlier version
// of the decision or after a copy filled a hole.
fn holds(receipts: &[RepairReceipt], node: NodeId, stretch: &OffsetRange) -> bool {
    let mut ranges: Vec<OffsetRange> = receipts
        .iter()
        .filter(|receipt| receipt.holder.node == node)
        .flat_map(|receipt| receipt.ranges.iter().copied())
        .collect();
    ranges.sort_unstable();
    // Sweep the pieces in order: each must start no later than one past
    // what is covered so far.
    let mut next = stretch.first().get();
    for range in ranges {
        if range.first().get() > next {
            break;
        }
        next = next.max(range.last().get().saturating_add(1));
        if next > stretch.last().get() {
            return true;
        }
    }
    false
}

/// What a node answers when asked to stop a sequencer that an earlier boot
/// of the same node ran. The process that ran it has exited: this boot
/// holds the lock on the node's original store, which that process held
/// until it died. Returns `None` when `stop` names any other sequencer.
///
/// An earlier boot can be one of an earlier generation. The slots go on from
/// one to the next.
pub fn exited(me: Incarnation, stop: &Stop) -> Option<Reply> {
    let earlier_boot = stop.sequencer.node == me.node && stop.sequencer.boot_slot < me.boot_slot;
    earlier_boot.then_some(Reply::Exited {
        key: stop.key,
        sequencer: stop.sequencer,
        attested_by: me,
    })
}

/// What a node answers when asked to stop a sequencer that it does not have,
/// where `view` is what it knows and `me` its boot.
///
/// That can be one of an earlier boot, see [`exited`], or one of this boot that
/// never began. A node sees several changes of the registry at once if it was
/// behind, and an epoch that began with one of them and was superseded with the
/// next gets no sequencer. Nothing was committed there. A caller has to keep
/// every sequencer that did begin until its epoch is recovered.
pub fn absent(me: Incarnation, view: &RegistryView, stop: &Stop) -> Option<Reply> {
    if stop.sequencer != me {
        return exited(me, stop);
    }
    let (key, sequencer) = (stop.key, me);
    if view.applied < stop.required_slot {
        let applied = view.applied;
        return Some(Reply::StopBehind {
            key,
            sequencer,
            applied,
        });
    }
    let epoch = view.epoch(key).filter(|epoch| epoch.sequencer == me)?;
    let is_over = epoch.superseded.is_some() && epoch.recovered.is_none();
    is_over.then_some(Reply::Stopped {
        key,
        sequencer,
        committed: Offset::ZERO,
    })
}

#[cfg(test)]
mod tests {
    use autobus_core::id::{GenerationId, Offset};
    use autobus_core::range::LossRange;
    use autobus_core::registry::{Decision, EpochEvidence, Location, MemberEvidence, Settings};

    use super::*;
    use crate::model::{epoch_view, incarnation, key, offset, view};

    fn at(ms: u64) -> MonoTime {
        MonoTime::from_millis(ms)
    }

    // The node under test: node 1, booted at slot 20, sequencer of epoch 2.
    fn me() -> Incarnation {
        incarnation(1, 20)
    }

    fn old_sequencer() -> Incarnation {
        incarnation(1, 5)
    }

    fn old_replicas(r: u64) -> Vec<Incarnation> {
        (1..=r).map(|node| incarnation(node, 4 + node)).collect()
    }

    // Epoch 1 superseded at slot 9 with `r` members, epoch 2 current.
    fn handoff(
        r: u64,
        phase: Phase,
        applied: u64,
        edit: impl FnOnce(&mut EpochView),
    ) -> Arc<RegistryView> {
        let mut old = epoch_view(1, old_sequencer(), &old_replicas(r), 8, phase);
        edit(&mut old);
        let new = epoch_view(2, me(), &[me()], 21, Phase::Open);
        view(applied, vec![old, new])
    }

    fn answer(node: u64, clean: bool, tail: u64) -> SealAnswer {
        SealAnswer {
            fence: FenceReceipt {
                key: key(0, 1),
                member: incarnation(node, 4 + node),
                answered_by: incarnation(node, 4 + node),
                applied: Slot(22),
            },
            tail: Some(TailReport {
                clean,
                floor: Offset::ZERO,
                tail: offset(tail),
                beyond: Vec::new(),
                unavailable: Vec::new(),
                committed: offset(tail),
                retained_bytes: 100 * tail,
                newest_ms: 0,
            }),
        }
    }

    fn seals(out: &[Output]) -> Vec<(u64, u64)> {
        out.iter()
            .filter_map(|output| match output {
                Output::Send {
                    to,
                    request: Request::Seal(seal),
                } => {
                    assert_eq!(seal.member.key, key(0, 1));
                    assert_eq!(seal.member.sequencer, old_sequencer());
                    assert_eq!(seal.member.replica.node, *to);
                    Some((to.0, seal.required_slot.0))
                }
                _ => None,
            })
            .collect()
    }

    // The verifications asked for, in order.
    fn verifications(out: &[Output]) -> Vec<RangeCall> {
        out.iter()
            .filter_map(|output| match output {
                Output::Send {
                    to,
                    request: Request::Verify(call),
                } => {
                    assert_eq!(call.to.node, *to);
                    Some(*call)
                }
                _ => None,
            })
            .collect()
    }

    // The holder's answer that it holds all of what `call` asked.
    fn verified(call: RangeCall, decided_at: u64) -> Reply {
        Reply::Range(Box::new(RangeReply {
            call,
            result: Ok(RangeDone::Verified(RepairReceipt {
                key: call.key,
                decided_at: Slot(decided_at),
                holder: call.to,
                ranges: vec![call.range],
            })),
        }))
    }

    // The registry knows node 1 by its current boot, which is the node
    // under test.
    fn booted(view: Arc<RegistryView>) -> Arc<RegistryView> {
        with_nodes(view, &[(1, node_view(true, 20))])
    }

    fn proposals(out: &[Output]) -> Vec<Vec<Command>> {
        out.iter()
            .filter_map(|output| match output {
                Output::Propose(commands) => Some(commands.clone()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn clean_answers_from_every_member_complete_the_handoff_in_one_step() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        // Every member is sealed against the slot that superseded the epoch.
        assert_eq!(seals(&out), [(1, 9), (2, 9), (3, 9)]);

        out.clear();
        // The first accepted one more, which was never committed.
        let mut longer = answer(1, true, 101);
        longer.tail.as_mut().expect("a tail").committed = offset(100);
        coordinator.on_reply(at(10), Reply::Sealed(longer), &mut out);
        coordinator.on_reply(at(11), Reply::Sealed(answer(2, true, 100)), &mut out);
        assert!(proposals(&out).is_empty());
        coordinator.on_reply(at(12), Reply::Sealed(answer(3, true, 100)), &mut out);
        let [commands] = &proposals(&out)[..] else {
            panic!("expected one proposal");
        };
        let [
            Command::SealClean {
                key: sealed,
                answers,
                ..
            },
        ] = &commands[..]
        else {
            panic!("expected SealClean, got {commands:?}");
        };
        assert_eq!(*sealed, key(0, 1));
        assert_eq!(answers.len(), 3);
    }

    // `one` with `count` shards that are all like its only one.
    fn wide(one: &RegistryView, count: u32) -> Arc<RegistryView> {
        let mut view = one.clone();
        let shards = (0..count).map(|number| {
            let mut shard = one.shards[0].as_ref().clone();
            shard.shard = ShardId(number);
            shard.current = shard.current.map(|key| in_shard(key, number));
            for epoch in &mut shard.epochs {
                let epoch = Arc::make_mut(epoch);
                epoch.key = in_shard(epoch.key, number);
            }
            Arc::new(shard)
        });
        view.shards = shards.collect();
        Arc::new(view)
    }

    fn in_shard(key: EpochKey, number: u32) -> EpochKey {
        EpochKey {
            shard: ShardId(number),
            ..key
        }
    }

    #[test]
    fn of_many_epochs_only_those_with_something_to_do_are_looked_at() {
        let first = wide(&handoff(3, Phase::Closing, 22, |_| {}), 100);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&first));
        let mut out = Vec::new();
        coordinator.on_view(at(0), Arc::clone(&first), &mut out);
        assert_eq!(out.len(), 300);
        out.clear();
        let steps = |coordinator: &mut Coordinator| std::mem::take(&mut coordinator.steps);
        assert!((100..=100 * STEPS).contains(&steps(&mut coordinator)));
        // Time passes.
        coordinator.on_timeout(at(10), &mut out);
        assert_eq!(steps(&mut coordinator), 0);
        // One hears something.
        let mut said = answer(1, true, 100);
        said.fence.key = in_shard(said.fence.key, 7);
        coordinator.on_reply(at(20), Reply::Sealed(said), &mut out);
        assert!((1..=STEPS).contains(&steps(&mut coordinator)));
        // The registry says something new of another.
        let mut next = first.as_ref().clone();
        next.applied = Slot(23);
        let shard = Arc::make_mut(&mut next.shards[8]);
        Arc::make_mut(&mut shard.epochs[0]).phase = Phase::Fenced;
        coordinator.on_view(at(30), Arc::new(next.clone()), &mut out);
        assert!((1..=STEPS).contains(&steps(&mut coordinator)));
        // And something that is about none of them.
        next.applied = Slot(24);
        coordinator.on_view(at(40), Arc::new(next.clone()), &mut out);
        assert_eq!(steps(&mut coordinator), 0);
        assert_eq!(out, []);
        // All of them ask again.
        coordinator.on_timeout(at(500), &mut out);
        assert!((99..=100 * STEPS).contains(&steps(&mut coordinator)));
        assert_eq!(out.len(), 299);
        out.clear();
        // Who else acts for an epoch is found out without any of that.
        coordinator.on_timeout(at(999), &mut out);
        let at_all = coordinator.driven.as_ref().expect("driven").all_at;
        assert!(steps(&mut coordinator) <= STEPS);
        assert_eq!(at_all, at(1_000));
        // The nodes concern all of them.
        let next = with_nodes(Arc::new(next), &[(1, node_view(true, 20))]);
        coordinator.on_view(at(999), next, &mut out);
        assert!(steps(&mut coordinator) >= 100);
    }

    #[test]
    fn what_was_asked_about_an_epoch_that_is_over_is_not_waited_for() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let requests = |out: &mut Vec<Output>| -> Vec<Request> {
            let sent = std::mem::take(out)
                .into_iter()
                .filter_map(|output| match output {
                    Output::Send { request, .. } => Some(request),
                    Output::Propose(_) => None,
                });
            sent.collect()
        };
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let seals = requests(&mut out);
        assert_eq!(seals.len(), 3);
        assert!(seals.iter().all(|it| coordinator.waits_for(it)));
        // The end is known, and what is left is to check the copies and to stop
        // the one before.
        let lost = LossRange::unknown_tail(offset(101)).expect("a tail");
        let view = handoff(3, Phase::Decided, 23, decided(100, vec![lost], 0));
        coordinator.on_view(at(10), view, &mut out);
        let calls = requests(&mut out);
        let is_stop = |it: &&Request| matches!(it, Request::Stop(_));
        let is_call = |it: &&Request| matches!(it, Request::Verify(_));
        assert_eq!(calls.iter().filter(is_stop).count(), 1);
        assert_eq!(calls.iter().filter(is_call).count(), 3);
        assert!(!seals.iter().any(|it| coordinator.waits_for(it)));
        assert!(calls.iter().all(|it| coordinator.waits_for(it)));
        // A call that was made again is not the one that waited.
        coordinator.on_unsent(at(20), calls.iter().find(is_call).expect("a call"));
        coordinator.on_timeout(at(520), &mut out);
        let mut again = requests(&mut out);
        again.retain(|it| is_call(&it));
        assert_eq!(again.len(), 1);
        assert!(coordinator.waits_for(&again[0]));
        assert_eq!(
            calls.iter().filter(|it| coordinator.waits_for(it)).count(),
            3
        );
        // And when all is done nobody has to answer anything.
        let view = handoff(3, Phase::Recovered, 24, decided(100, Vec::new(), 0));
        coordinator.on_view(at(30), view, &mut out);
        let asked = seals.iter().chain(&calls).chain(&again);
        assert_eq!(asked.filter(|it| coordinator.waits_for(it)).count(), 0);
    }

    #[test]
    fn a_call_that_waits_here_says_nothing_about_its_holder() {
        let view = || among(23, 2, &[], |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        // Asks at `now`, and says whom it asked and how long each is given.
        let mut asks = |coordinator: &mut Coordinator, now| {
            coordinator.on_timeout(at(now), &mut out);
            // Whoever calls again when something is due is not kept busy.
            let due = coordinator.next_deadline();
            assert!(due.is_none_or(|due| due > at(now)), "{due:?} at {now}");
            let calls = verifications(&out);
            assert_eq!(calls.len(), out.len(), "{out:?}");
            out.clear();
            calls
        };
        let given = |calls: &[RangeCall]| -> Vec<(u64, u64)> {
            let given = calls.iter().map(|it| (it.to.node.0, it.timeout_ms));
            given.collect()
        };
        let first = asks(&mut coordinator, 0);
        assert_eq!(given(&first), [(1, 10_000), (2, 10_000), (3, 10_000)]);
        for call in &first {
            coordinator.on_held(at(0), call);
        }
        // However long that takes.
        for now in [10_500, 60_000, 61_000, 200_000] {
            assert_eq!(asks(&mut coordinator, now), []);
        }
        // They leave, and from then on the answers are waited for.
        for call in &first {
            coordinator.on_left(at(200_000), call);
        }
        assert_eq!(asks(&mut coordinator, 210_499), []);
        let second = asks(&mut coordinator, 210_500);
        assert_eq!(given(&second), [(1, 20_000), (2, 20_000), (3, 20_000)]);
        // These wait as well. Their holders were silent before that for 10.5 s,
        // and are for another 20.5 s after it.
        for call in &second {
            coordinator.on_held(at(210_500), call);
        }
        assert_eq!(asks(&mut coordinator, 300_000), []);
        for call in &second {
            coordinator.on_left(at(300_000), call);
        }
        let third = asks(&mut coordinator, 320_500);
        assert_eq!(given(&third), [(1, 40_000), (2, 40_000), (3, 40_000)]);
        // So another 29 s make a minute, which ends before the time that these
        // are given.
        for call in &third {
            coordinator.on_held(at(320_500), call);
        }
        assert_eq!(asks(&mut coordinator, 400_000), []);
        for call in &third {
            coordinator.on_left(at(400_000), call);
        }
        assert_eq!(asks(&mut coordinator, 428_999), []);
        let others = asks(&mut coordinator, 429_000);
        assert_eq!(given(&others), [(4, 10_000)]);
        // What is said of a call that was made again concerns nobody.
        for call in &first {
            coordinator.on_held(at(430_000), call);
            coordinator.on_left(at(430_000), call);
        }
        let last = asks(&mut coordinator, 440_500);
        assert_eq!(
            given(&last),
            [(1, 80_000), (2, 80_000), (3, 80_000), (4, 20_000)]
        );
        // A holder that was silent for too long before one waits is that all the
        // time, and for no longer.
        let (key, held) = (last[0].key, (last[0].to, last[0].range));
        let silent = |coordinator: &Coordinator, now| {
            let known = &coordinator.recoveries[&key];
            known.stuck(at(now), &held.0, &[held.1])
        };
        for call in &last {
            coordinator.on_held(at(440_500), call);
        }
        let so_far = Some(Duration::from_millis(71_500));
        for now in [440_500, 500_000, 600_000] {
            assert_eq!(asks(&mut coordinator, now), []);
            assert_eq!(silent(&coordinator, now), so_far);
        }
        for call in &last {
            coordinator.on_left(at(600_000), call);
        }
        assert_eq!(silent(&coordinator, 600_000), so_far);
        assert_eq!(asks(&mut coordinator, 600_001), []);
        assert_eq!(
            silent(&coordinator, 601_000),
            Some(Duration::from_millis(72_500))
        );
        // If it answers one that was given up on while the next one waits, it has
        // time from when that leaves.
        coordinator.on_held(at(601_000), &last[0]);
        let known = coordinator.recoveries.get_mut(&key).expect("known");
        known.heard(&first[0], true);
        assert_eq!(known.silent[&held].time(at(700_000)), Duration::ZERO);
        coordinator.on_left(at(700_000), &last[0]);
        let known = &coordinator.recoveries[&key];
        assert_eq!(
            known.silent[&held].time(at(700_001)),
            Duration::from_millis(1)
        );
    }

    #[test]
    fn what_did_not_leave_is_asked_again_soon_also_among_many() {
        let count = 4_096;
        let view = wide(&handoff(3, Phase::Closing, 22, |_| {}), count);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), Arc::clone(&view), &mut out);
        let Some(Output::Send { request: seal, .. }) = out.pop() else {
            panic!("no seal in {:?}", out.last());
        };
        let Request::Seal(Seal { member, .. }) = &seal else {
            panic!("{seal:?}");
        };
        let key = member.key;
        assert_eq!(coordinator.recoveries[&key].due, Some(at(2_000)));
        coordinator.on_unsent(at(10), &seal);
        assert_eq!(coordinator.recoveries[&key].due, Some(at(510)));
        // It is never put off by that, and nothing is asked that was not.
        let stop = Request::Stop(Stop {
            key,
            sequencer: me(),
            required_slot: Slot(1),
        });
        for (before, after) in [
            (Some(700), Some(700)),
            (Some(9_000), Some(1_100)),
            (None, None),
        ] {
            let known = coordinator.recoveries.get_mut(&key).expect("known");
            known.stop_again_at = before.map(at);
            coordinator.on_unsent(at(600), &stop);
            assert_eq!(coordinator.recoveries[&key].stop_again_at, after.map(at));
        }
    }

    // Nothing is known to be missing among what is due. If something were, the
    // epoch would not have to wait for ever.
    #[test]
    fn an_epoch_for_which_nothing_is_due_is_looked_at_all_the_same() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        coordinator.on_view(at(1_000), Arc::clone(&view), &mut Vec::new());
        let shard = view.shard(key(0, 1).shard).expect("the shard");
        let epoch = shard.unresolved().next().expect("one that ends");
        let recovery = coordinator.recoveries.get_mut(&epoch.key).expect("known");
        recovery.due = None;
        assert!(coordinator.only_waits(at(60_999), shard, epoch));
        assert!(!coordinator.only_waits(at(61_000), shard, epoch));
    }

    // The more epochs there are the longer it takes until each has its answers,
    // and the less there is to win by asking again.
    #[test]
    fn many_epochs_are_asked_about_again_at_a_slower_pace() {
        let asks_again_by = |count: u32| {
            let view = wide(&handoff(3, Phase::Closing, 22, |_| {}), count);
            let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
            let mut out = Vec::new();
            coordinator.on_view(at(0), view, &mut out);
            assert_eq!(out.len(), 3 * count as usize);
            let last = coordinator.agenda.last().expect("a deadline").0;
            // Whoever hears nothing for that long asks everybody again.
            out.clear();
            coordinator.on_timeout(last, &mut out);
            assert_eq!(out.len(), 3 * count as usize);
            last
        };
        assert_eq!(asks_again_by(1), at(500));
        assert_eq!(asks_again_by(1_024), at(500));
        assert_eq!(asks_again_by(1_025), at(1_000));
        assert_eq!(asks_again_by(4_096), at(2_000));
        // An answer that got lost is missed before long in any case.
        let mut coordinator = Coordinator::new(me(), handoff(3, Phase::Closing, 22, |_| {}));
        let known = |number| (in_shard(key(0, 1), number), Recovery::default());
        coordinator.recoveries = (0..100_000).map(known).collect();
        assert_eq!(coordinator.ask_again(), ASK_AGAIN_MAX);
    }

    #[test]
    fn what_was_proposed_is_not_proposed_again_while_it_waits_for_its_answer() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        for node in 1..=3 {
            let said = Reply::Sealed(answer(node, true, 100));
            coordinator.on_reply(at(10), said, &mut out);
        }
        let first = proposals(&out);
        assert_eq!(first.len(), 1);
        // The voters are slow. What this node said before is not decided yet,
        // so neither is this.
        for (now, since) in [(1_100, 2), (2_500, 10), (60_000, 10)] {
            out.clear();
            coordinator.set_open(Some(at(since)));
            coordinator.on_timeout(at(now), &mut out);
            assert_eq!(proposals(&out), [[]; 0]);
            let due = coordinator.next_deadline();
            assert!(
                due > Some(at(now)) && due <= Some(at(now + 1_000)),
                "{due:?}"
            );
        }
        // It has its answer, and nothing came of it. The next look finds that.
        coordinator.set_open(Some(at(11)));
        coordinator.on_timeout(at(60_500), &mut out);
        assert_eq!(proposals(&out), [[]; 0]);
        coordinator.on_timeout(at(61_000), &mut out);
        assert_eq!(proposals(&out), first);
    }

    #[test]
    fn one_clean_tail_fixes_the_end_after_a_short_wait_for_the_others() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        out.clear();
        coordinator.on_reply(at(10), Reply::Sealed(answer(1, true, 101)), &mut out);
        assert!(
            proposals(&out).is_empty(),
            "the others may still answer clean"
        );
        assert_eq!(coordinator.next_deadline(), Some(at(500)));
        coordinator.on_timeout(at(509), &mut out);
        assert!(proposals(&out).is_empty());
        coordinator.on_timeout(at(510), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Decided { answers, .. }] if answers.len() == 1),
            "{commands:?}"
        );
        // The silent members were asked again meanwhile, the clean one was
        // not.
        assert_eq!(seals(&out), [(2, 9), (3, 9)]);
    }

    #[test]
    fn a_shard_waits_for_clean_answers_no_longer_however_many_epochs_end() {
        // It takes no publish until its end is fixed.
        for count in [1, 1_000, 4_096] {
            let view = wide(&handoff(3, Phase::Closing, 22, |_| {}), count);
            let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
            let mut out = Vec::new();
            coordinator.on_view(at(0), view, &mut out);
            coordinator.on_reply(at(10), Reply::Sealed(answer(1, true, 100)), &mut out);
            out.clear();
            coordinator.on_timeout(at(509), &mut out);
            assert_eq!(proposals(&out), [[]; 0], "{count}");
            coordinator.on_timeout(at(510), &mut out);
            assert!(
                matches!(&proposals(&out)[..], [it] if matches!(it[..], [Command::Decided { .. }])),
                "{count}"
            );
        }
    }

    #[test]
    fn a_member_that_was_down_before_anybody_answered_takes_no_time_from_the_others() {
        let seen = |applied, up| {
            let view = handoff(3, Phase::Closing, applied, |_| {});
            with_nodes(view, &[(3, node_view(up, 7))])
        };
        let mut coordinator = Coordinator::new(me(), seen(22, false));
        let mut out = Vec::new();
        coordinator.on_view(at(0), seen(22, false), &mut out);
        coordinator.on_view(at(5), seen(23, true), &mut out);
        coordinator.on_reply(at(10), Reply::Sealed(answer(1, true, 100)), &mut out);
        coordinator.on_timeout(at(509), &mut out);
        assert_eq!(proposals(&out), [[]; 0]);
        coordinator.on_timeout(at(510), &mut out);
        assert!(
            matches!(&proposals(&out)[..], [it] if matches!(it[..], [Command::Decided { .. }])),
            "{out:?}"
        );
    }

    #[test]
    fn a_member_that_was_down_when_there_was_only_a_fence_is_waited_for() {
        let seen = |applied, up| {
            let view = handoff(3, Phase::Closing, applied, |_| {});
            with_nodes(view, &[(3, node_view(up, 7))])
        };
        let mut coordinator = Coordinator::new(me(), seen(22, false));
        let mut out = Vec::new();
        coordinator.on_view(at(0), seen(22, false), &mut out);
        coordinator.on_reply(at(10), Reply::Fenced(answer(1, true, 100).fence), &mut out);
        coordinator.on_view(at(15), seen(23, true), &mut out);
        out.clear();
        for node in 1..=2 {
            coordinator.on_reply(at(20), Reply::Sealed(answer(node, true, 100)), &mut out);
        }
        assert_eq!(proposals(&out), [[]; 0]);
        coordinator.on_reply(at(30), Reply::Sealed(answer(3, true, 100)), &mut out);
        assert!(
            matches!(&proposals(&out)[..], [it] if matches!(it[..], [Command::SealClean { .. }])),
            "{out:?}"
        );
    }

    #[test]
    fn a_wait_for_clean_answers_that_was_skipped_does_not_begin_again() {
        let seen = |applied, up| {
            let view = handoff(3, Phase::Closing, applied, |_| {});
            let mut view = (*with_nodes(view, &[(3, node_view(up, 7))])).clone();
            let cluster = Arc::make_mut(&mut view.cluster);
            cluster.settings.seal_clean_wait_ms = 20_000;
            Arc::new(view)
        };
        let mut coordinator = Coordinator::new(me(), seen(22, false));
        let mut out = Vec::new();
        coordinator.on_view(at(0), seen(22, false), &mut out);
        coordinator.on_reply(at(10), Reply::Sealed(answer(1, true, 100)), &mut out);
        assert_eq!(proposals(&out).len(), 1);
        // The member is back, and what was proposed has been lost.
        coordinator.on_view(at(20), seen(23, true), &mut out);
        out.clear();
        coordinator.on_timeout(at(1_010), &mut out);
        assert_eq!(proposals(&out).len(), 1);
    }

    // `answer` from a process that the node started after the epoch.
    fn answer_since(node: u64, clean: bool, tail: u64) -> SealAnswer {
        let mut answer = answer(node, clean, tail);
        answer.fence.answered_by = incarnation(node, 20 + node);
        answer
    }

    // What is proposed for the epoch in `view` once these answers are in.
    fn proposed_for(view: Arc<RegistryView>, answers: &[SealAnswer]) -> &'static str {
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        for answer in answers {
            coordinator.on_reply(at(10), Reply::Sealed(answer.clone()), &mut out);
        }
        coordinator.on_timeout(at(510), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        let [command] = &commands[..] else {
            panic!("expected one command, got {commands:?}");
        };
        match command {
            Command::Fenced { .. } => "fenced",
            Command::Decided { .. } => "decided",
            Command::SealClean { .. } => "in one step",
            other => panic!("unexpected {other:?}"),
        }
    }

    #[test]
    fn a_loss_is_not_told_in_one_step() {
        // The only member there is comes back with a copy of its disk, and
        // what it once held is on record.
        let ends = |proven: u64, tail: u64| {
            let view = handoff(1, Phase::Closing, 22, |epoch| {
                epoch.durable = vec![offset(proven)];
            });
            proposed_for(view, &[answer_since(1, true, tail)])
        };
        assert_eq!(ends(100, 50), "decided");
        assert_eq!(ends(100, 100), "in one step");
    }

    #[test]
    fn a_clean_answer_that_comes_late_is_not_held_against_the_record() {
        // The member found damage since, and said so to another coordinator.
        let known = on_record(vec![answer(1, false, 100)]);
        let view = handoff(3, Phase::Fenced, 24, known);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        for node in 1..=3 {
            let late = Reply::Sealed(answer(node, true, 100));
            coordinator.on_reply(at(10), late, &mut out);
        }
        // Apply would refuse the step in one, whoever asks for it.
        let commands: Vec<Command> = proposals(&out).into_iter().flatten().collect();
        assert!(
            !commands
                .iter()
                .any(|command| matches!(command, Command::SealClean { .. })),
            "{commands:?}"
        );
        coordinator.on_timeout(at(510), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Decided { .. }]),
            "{commands:?}"
        );
    }

    #[test]
    fn a_later_boot_can_be_clean_after_one_that_was_dirty() {
        let ends = |later: u64| {
            let mut back = answer_since(1, true, 100);
            back.fence.answered_by = incarnation(1, later);
            let answers = [answer_since(1, false, 40), back, answer_since(2, true, 100)];
            proposed_for(handoff(3, Phase::Closing, 22, |_| {}), &answers)
        };
        // The disk that was there before the copy is back.
        assert_eq!(ends(31), "decided");
        // One boot does not become clean.
        assert_eq!(ends(21), "fenced");
    }

    #[test]
    fn a_clean_tail_of_a_later_process_waits_for_another_one() {
        let ends =
            |answers: &[SealAnswer]| proposed_for(handoff(3, Phase::Closing, 22, |_| {}), answers);
        // It can be a copy of the disk from before the last records.
        assert_eq!(ends(&[answer_since(1, true, 0)]), "fenced");
        let mut two = [answer_since(1, true, 0), answer_since(2, true, 100)];
        // What is committed was held by all, so the first is of a copy. That
        // the second is of none has only its own word.
        assert_eq!(ends(&two), "fenced");
        two[1].tail.as_mut().expect("a tail").committed = Offset::ZERO;
        assert_eq!(ends(&two), "decided");
        let with_own = [answer_since(1, true, 0), answer(2, true, 100)];
        assert_eq!(ends(&with_own), "decided");
        // The one that lacks records has to get them first.
        let mut all = vec![
            answer_since(1, true, 0),
            answer_since(2, true, 100),
            answer_since(3, true, 100),
        ];
        assert_eq!(ends(&all), "decided");
        all[0] = answer_since(1, true, 99);
        assert_eq!(ends(&all), "decided");
        all[0] = answer_since(1, true, 100);
        assert_eq!(ends(&all), "in one step");
        // What one of them has beyond the others was never committed.
        let mut longer = answer_since(1, true, 101);
        longer.tail.as_mut().expect("a tail").committed = offset(100);
        all[0] = longer;
        assert_eq!(ends(&all), "in one step");
    }

    // `view` with a generation after that of all its epochs.
    fn recovered_since(view: &RegistryView) -> Arc<RegistryView> {
        let mut edited = view.clone();
        let cluster = Arc::make_mut(&mut edited.cluster);
        cluster.generations.push(GenerationId([0x05; 16]));
        cluster.begins.push(Slot(21));
        Arc::new(edited)
    }

    #[test]
    fn an_epoch_whose_generation_is_over_ends_with_the_word_of_every_member() {
        let view = recovered_since(&handoff(3, Phase::Closing, 22, |_| {}));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), Arc::clone(&view), &mut out);
        out.clear();
        // A clean tail is no end here: the lost voters may have ended the
        // epoch before it. The fence is worth a proposal all the same.
        coordinator.on_reply(at(10), Reply::Sealed(answer(1, true, 101)), &mut out);
        assert!(proposals(&out).is_empty());
        coordinator.on_timeout(at(510), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Fenced { .. }]),
            "{commands:?}"
        );

        // And with every member clean there is something to be declared lost,
        // so it does not end in one step.
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        out.clear();
        coordinator.on_view(at(0), view, &mut out);
        for node in 1..=3 {
            assert!(proposals(&out).is_empty());
            let clean = Reply::Sealed(answer(node, true, 100));
            coordinator.on_reply(at(10 + node), clean, &mut out);
        }
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Decided { answers, .. }] if answers.len() == 3),
            "{commands:?}"
        );
    }

    #[test]
    fn a_member_that_was_destroyed_is_neither_asked_nor_waited_for() {
        let recovered = |destroyed: &[u64]| {
            let mut view = recovered_since(&handoff(3, Phase::Closing, 22, |_| {}));
            let edited = Arc::make_mut(&mut view);
            let cluster = Arc::make_mut(&mut edited.cluster);
            cluster.destroyed = destroyed.iter().copied().map(NodeId).collect();
            view
        };
        let asked = |out: &[Output]| -> Vec<u64> {
            let sent = out.iter().filter_map(|output| match output {
                Output::Send {
                    to,
                    request: Request::Seal(_),
                } => Some(to.0),
                _ => None,
            });
            sent.collect()
        };
        let mut out = Vec::new();
        let view = recovered(&[2]);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        coordinator.on_view(at(0), view, &mut out);
        assert_eq!(asked(&out), [1, 3]);
        coordinator.on_reply(at(10), Reply::Sealed(answer(1, true, 100)), &mut out);
        assert!(proposals(&out).is_empty());
        coordinator.on_reply(at(11), Reply::Sealed(answer(3, true, 100)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Decided { answers, .. }] if answers.len() == 2),
            "{commands:?}"
        );

        // With nobody left there is nothing to wait for.
        out.clear();
        let view = recovered(&[1, 2, 3]);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        coordinator.on_view(at(0), view, &mut out);
        assert!(asked(&out).is_empty());
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Decided { answers, .. }] if answers.is_empty()),
            "{commands:?}"
        );
    }

    fn node_view(up: bool, boot: u64) -> NodeView {
        NodeView {
            replica: autobus_core::id::ReplicaId(1),
            rebind: None,
            key: autobus_core::id::NodeKey([0; 32]),
            url: String::new(),
            zone: None,
            roles: autobus_core::id::Roles::ALL,
            weight: 1,
            state: NodeState::Active,
            up,
            boot: Some(Slot(boot)),
            binary: None,
            stopped: false,
            compared: false,
            suspected_by: std::collections::BTreeMap::new(),
            banned: Vec::new(),
            changed: Slot(0),
            full: false,
        }
    }

    fn with_nodes(view: Arc<RegistryView>, nodes: &[(u64, NodeView)]) -> Arc<RegistryView> {
        let mut edited = (*view).clone();
        edited.nodes = Arc::new(
            nodes
                .iter()
                .map(|(id, node)| (NodeId(*id), node.clone()))
                .collect(),
        );
        Arc::new(edited)
    }

    #[test]
    fn a_dirty_answer_skips_the_wait_and_so_does_a_silent_member() {
        // A dirty answer: no clean handoff is possible any more. Without a
        // clean tail or all R answers there is no end yet, only a fence.
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        out.clear();
        coordinator.on_reply(at(10), Reply::Sealed(answer(2, false, 50)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Fenced { .. }]),
            "{commands:?}"
        );

        // A member that reported its own shutdown answers while it stops.
        // The short wait is kept for it.
        let stopping = NodeView {
            stopped: true,
            ..node_view(false, 7)
        };
        let view = with_nodes(handoff(3, Phase::Closing, 22, |_| {}), &[(3, stopping)]);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        out.clear();
        coordinator.on_reply(at(10), Reply::Sealed(answer(1, true, 100)), &mut out);
        assert!(proposals(&out).is_empty());
        coordinator.on_reply(at(11), Reply::Sealed(answer(2, true, 100)), &mut out);
        coordinator.on_reply(at(12), Reply::Sealed(answer(3, true, 100)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::SealClean { .. }]),
            "{commands:?}"
        );
    }

    #[test]
    fn a_late_answer_does_not_replace_one_with_less() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        // Member 1 found damage twice and answered dirty. What it said before
        // arrives afterwards.
        coordinator.on_reply(at(10), Reply::Sealed(answer(1, false, 40)), &mut out);
        coordinator.on_reply(at(11), Reply::Sealed(answer(1, true, 100)), &mut out);
        coordinator.on_reply(at(11), Reply::Sealed(answer(1, false, 60)), &mut out);
        out.clear();
        coordinator.on_reply(at(12), Reply::Sealed(answer(2, true, 100)), &mut out);
        coordinator.on_reply(at(13), Reply::Sealed(answer(3, true, 100)), &mut out);
        for commands in proposals(&out) {
            let [Command::Decided { answers, .. }] = &commands[..] else {
                panic!("expected Decided, got {commands:?}");
            };
            let first = answers[0].tail.as_ref().expect("a tail");
            assert_eq!((first.clean, first.tail), (false, offset(40)));
        }
        assert!(!proposals(&out).is_empty());
    }

    #[test]
    fn a_fence_receipt_alone_is_recorded_and_the_tail_is_awaited() {
        let view = handoff(1, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        out.clear();
        let receipt = answer(1, true, 0).fence;
        coordinator.on_reply(at(10), Reply::Fenced(receipt), &mut out);
        assert!(proposals(&out).is_empty());
        // The tail arrives: one member, clean, so the handoff completes.
        coordinator.on_reply(at(20), Reply::Sealed(answer(1, true, 7)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::SealClean { .. }]),
            "{commands:?}"
        );
    }

    fn decided(end: u64, losses: Vec<LossRange>, committed: u64) -> impl FnOnce(&mut EpochView) {
        move |epoch| {
            epoch.committed_prefix = offset(committed);
            epoch.durable = vec![offset(end)];
            epoch.decision = Some(Decision {
                decided_at: Slot(23),
                version: 0,
                end: offset(end),
                losses,
                sources: Vec::new(),
                retained_bytes: Some(0),
            });
        }
    }

    #[test]
    fn all_dirty_ends_at_the_verified_prefix_and_needs_copies_and_a_stop() {
        // One member, dirty at 40 with commit 38 saved.
        let view = handoff(1, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        out.clear();
        let mut said = answer(1, false, 40);
        said.tail.as_mut().expect("a tail").committed = offset(38);
        coordinator.on_reply(at(10), Reply::Sealed(said.clone()), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Decided { .. }]),
            "{commands:?}"
        );

        // The registry fixed the end at 40 with an unknown tail lost.
        let loss = LossRange::unknown_tail(offset(41)).expect("tail");
        let view = booted(handoff(1, Phase::Decided, 23, |epoch| {
            on_record(vec![said])(epoch);
            decided(40, vec![loss], 38)(epoch);
        }));
        out.clear();
        coordinator.on_view(at(20), view, &mut out);
        let stretch = OffsetRange::new(offset(39), offset(40)).expect("range");
        // The member's store is held by a later boot of its node: that
        // boot is asked, against the decision as it stands.
        let call = RangeCall {
            id: 2,
            to: me(),
            key: key(0, 1),
            required_slot: Slot(23),
            decision: Some(DecisionRef {
                decided_at: Slot(23),
                version: 0,
            }),
            range: stretch,
            timeout_ms: 10_000,
        };
        assert_eq!(
            out,
            [
                Output::Send {
                    to: NodeId(1),
                    request: Request::Verify(call),
                },
                Output::Send {
                    to: NodeId(1),
                    request: Request::Stop(Stop {
                        key: key(0, 1),
                        sequencer: old_sequencer(),
                        required_slot: Slot(9)
                    }),
                },
            ]
        );

        // The copy is verified, but loss is not released without the stop.
        out.clear();
        let receipt = RepairReceipt {
            key: key(0, 1),
            decided_at: Slot(23),
            holder: me(),
            ranges: vec![stretch],
        };
        coordinator.on_reply(at(30), verified(call, 23), &mut out);
        assert!(proposals(&out).is_empty());

        // A later boot of the sequencer's node attests the old process
        // exited.
        let stop = Stop {
            key: key(0, 1),
            sequencer: old_sequencer(),
            required_slot: Slot(9),
        };
        let reply = exited(me(), &stop).expect("an earlier boot of this node");
        coordinator.on_reply(at(40), reply, &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert_eq!(
            commands,
            [
                Command::StopSequencer {
                    key: key(0, 1),
                    sequencer: old_sequencer(),
                    evidence: StopEvidence::ProcessExited { attested_by: me() },
                },
                Command::Recovered {
                    key: key(0, 1),
                    decided_at: Slot(23),
                    version: 0,
                    receipts: vec![receipt],
                },
            ]
        );
    }

    #[test]
    fn an_end_with_nothing_uncertain_and_nothing_lost_is_recovered_at_once() {
        // Commit and durable evidence both reach the end.
        let view = handoff(1, Phase::Decided, 23, decided(40, Vec::new(), 40));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        assert_eq!(
            out,
            [Output::Propose(vec![Command::Recovered {
                key: key(0, 1),
                decided_at: Slot(23),
                version: 0,
                receipts: Vec::new(),
            }])]
        );
        // The same proposal is not repeated until it has had time to apply.
        out.clear();
        coordinator.on_timeout(at(999), &mut out);
        assert!(out.is_empty());
        coordinator.on_timeout(at(1_000), &mut out);
        assert_eq!(proposals(&out).len(), 1);
    }

    #[test]
    fn a_stretch_around_a_declared_loss_is_verified_piece_by_piece() {
        let hole = LossRange::bounded(OffsetRange::new(offset(20), offset(29)).expect("range"));
        let view = booted(handoff(1, Phase::Decided, 23, decided(40, vec![hole], 10)));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        coordinator.set_leads(false);
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        let ranges: Vec<String> = calls.iter().map(|call| call.range.to_string()).collect();
        assert_eq!(ranges, ["11:19", "30:40"]);
        // One receipt per piece is not enough for the other piece.
        out.clear();
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        assert!(proposals(&out).is_empty());
        // A receipt against another decision does not count.
        coordinator.on_reply(at(2), verified(calls[1], 22), &mut out);
        assert!(proposals(&out).is_empty());
    }

    #[test]
    fn every_member_verifies_and_only_its_own_word_counts() {
        // Three members, all of them still on the boot they were assigned
        // with. The end is fixed at 40 and offsets 39 and 40 are in doubt.
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        let asked: Vec<Incarnation> = calls.iter().map(|call| call.to).collect();
        assert_eq!(asked, old_replicas(3));
        out.clear();
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[1], 23), &mut out);
        assert!(proposals(&out).is_empty(), "two of three hold it");
        // A receipt for more than was asked is not the third member's
        // word about the stretch in doubt, and is not carried along.
        let mut wider = calls[2];
        wider.range = OffsetRange::new(offset(30), offset(40)).expect("range");
        coordinator.on_reply(at(3), verified(wider, 23), &mut out);
        assert!(proposals(&out).is_empty());
        // Nor is a receipt that names another holder than the boot asked.
        let Reply::Range(mut other) = verified(calls[2], 23) else {
            unreachable!();
        };
        if let Ok(RangeDone::Verified(receipt)) = &mut other.result {
            receipt.holder = incarnation(3, 99);
        }
        coordinator.on_reply(at(4), Reply::Range(other), &mut out);
        assert!(proposals(&out).is_empty());
        // That one was an answer, and a wrong one: the member is asked
        // again after a pause, under a new number.
        out.clear();
        coordinator.on_timeout(at(504), &mut out);
        let again = verifications(&out);
        assert_eq!(again.len(), 1);
        assert_eq!((again[0].to, again[0].range), (calls[2].to, calls[2].range));
        assert_ne!(again[0].id, calls[2].id);
        out.clear();
        coordinator.on_reply(at(505), verified(again[0], 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        let [Command::Recovered { receipts, .. }] = &commands[..] else {
            panic!("expected Recovered, got {commands:?}");
        };
        assert_eq!(receipts.len(), 3);
    }

    #[test]
    fn a_verification_that_outlasts_its_time_is_asked_again_and_given_longer() {
        let view = booted(handoff(1, Phase::Decided, 23, decided(40, Vec::new(), 38)));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let [first] = verifications(&out)[..] else {
            panic!("expected one verification, got {out:?}");
        };
        assert_eq!(first.timeout_ms, 10_000);
        // The scan takes eleven seconds. After ten and a half the holder
        // is asked anew, and given twice as long.
        out.clear();
        coordinator.on_timeout(at(10_500), &mut out);
        let [second] = verifications(&out)[..] else {
            panic!("expected the verification again, got {out:?}");
        };
        assert_eq!(second.timeout_ms, 20_000);
        // The first scan ends. A later call is out, and what it finds
        // is the holder's last word: the answer to the earlier one proves
        // nothing by itself.
        out.clear();
        coordinator.on_reply(at(11_000), verified(first, 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        // The second scan has twenty seconds and takes eleven. Its
        // answer counts.
        coordinator.on_reply(at(21_500), verified(second, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    // Three members hold the stretch. The third answers at once, and
    // every answer of the other two comes `late` milliseconds after its
    // call, each of them a success, whether anybody still waits for it
    // or not. Returns when the three were counted together and how many
    // calls it took.
    fn counted_together_when_answers_take(late: u64) -> (u64, u64) {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let mut coming: Vec<(u64, RangeCall)> = Vec::new();
        let (mut now, mut made) = (0, 0);
        let commands = loop {
            for call in verifications(&out) {
                made += 1;
                let arrives = if call.to.node == NodeId(3) {
                    now
                } else {
                    now + late
                };
                coming.push((arrives, call));
            }
            if let Some(commands) = proposals(&out).pop() {
                break commands;
            }
            out.clear();
            let due = coordinator
                .next_deadline()
                .map(|due| due.as_nanos().div_ceil(1_000_000));
            let arrives = coming.iter().map(|(arrives, _)| *arrives).min();
            let next = match (due, arrives) {
                (Some(due), Some(arrives)) => due.min(arrives),
                (due, arrives) => due.or(arrives).expect("something is due"),
            };
            assert!(next > now || now == 0, "something stays due at {now}");
            now = next;
            assert!(now < 8 * late, "the three were never counted together");
            let (arrived, later) = coming.into_iter().partition(|(arrives, _)| *arrives <= now);
            coming = later;
            for (_, call) in arrived {
                coordinator.on_reply(at(now), verified(call, 23), &mut out);
            }
            coordinator.on_timeout(at(now), &mut out);
        };
        let [Command::Recovered { receipts, .. }] = &commands[..] else {
            panic!("expected Recovered, got {commands:?}");
        };
        assert_eq!(receipts.len(), 3);
        (now, made)
    }

    #[test]
    fn answers_that_take_longer_than_any_fixed_time_earn_it_by_coming() {
        // Twenty minutes for every scan, far longer than a holder is
        // first given or silence ever earns it.
        let (_, made) = counted_together_when_answers_take(1_200_000);
        assert!(made < 40, "{made} calls");
        // Almost six hours, on a link that delivers that late.
        let (_, made) = counted_together_when_answers_take(21_200_000);
        assert!(made < 200, "{made} calls");
    }

    // The answer of a holder that used up the time `call` allowed.
    fn out_of_time(call: RangeCall) -> Reply {
        Reply::Range(Box::new(RangeReply {
            call,
            result: Err(RangeError::OutOfTime),
        }))
    }

    #[test]
    fn a_holder_that_uses_up_its_time_is_given_twice_as_long_whatever_that_comes_to() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[1], 23), &mut out);
        coordinator.on_reply(at(1), verified(calls[2], 23), &mut out);
        // Something the first member has to do before it can verify
        // takes it eleven minutes, every time. Each call it answers when
        // the time is up. Asked again with the same time it would say so
        // for ever.
        let (mut now, mut call) = (1, calls[0]);
        let mut given = Vec::new();
        let mut turns = 0..15;
        while call.timeout_ms < 660_000 {
            assert!(turns.next().is_some(), "it is given no more time");
            now += call.timeout_ms;
            out.clear();
            coordinator.on_reply(at(now), out_of_time(call), &mut out);
            assert!(out.is_empty(), "{out:?}");
            now += 500;
            coordinator.on_timeout(at(now), &mut out);
            let [again] = verifications(&out)[..] else {
                panic!("expected the first member to be asked, got {out:?}");
            };
            call = again;
            given.push(call.timeout_ms / 1_000);
        }
        // This is no silence: the time grows past what silence earns.
        assert_eq!(given, [20, 40, 80, 160, 320, 640, 1_280]);
        out.clear();
        coordinator.on_reply(at(now + 660_000), verified(call, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn a_copy_that_uses_up_its_time_is_given_twice_as_long() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[1], 23), &mut out);
        out.clear();
        coordinator.on_reply(at(3), lacks(calls[2]), &mut out);
        let [first] = repairs(&out)[..] else {
            panic!("expected a copy, got {out:?}");
        };
        assert_eq!(first.call.timeout_ms, 60_000);
        // The third member reads for a minute to find what it lacks and
        // has no time left to fetch it. With a minute again it would
        // get as far and no further. Its source was not heard on the
        // matter and is asked anew; the next copy is made from the
        // other member that holds the stretch.
        out.clear();
        coordinator.on_reply(at(60_003), out_of_time(first.call), &mut out);
        let [source] = verifications(&out)[..] else {
            panic!("expected the source to be asked anew, got {out:?}");
        };
        assert_eq!(source.to, first.source);
        coordinator.on_timeout(at(60_503), &mut out);
        let [second] = repairs(&out)[..] else {
            panic!("expected the copy again, got {out:?}");
        };
        assert_eq!(second.call.timeout_ms, 120_000);
        assert_eq!(second.source, calls[1].to);
    }

    #[test]
    fn time_used_up_after_a_call_was_given_up_on_counts_like_an_answer_that_came_late() {
        let (mut coordinator, first, second) = asked_twice();
        let mut out = Vec::new();
        coordinator.on_reply(at(11_000), verified(second[1], 23), &mut out);
        coordinator.on_reply(at(11_000), verified(second[2], 23), &mut out);
        // The first member's first call was given up on at ten and a
        // half seconds. It says at thirty that its time ran out: it
        // worked that long. The call that is out has twenty seconds and
        // fares no better; the one after is given sixty, twice what the
        // first is known to have taken, and not the forty that twice
        // the second's time would be.
        coordinator.on_reply(at(30_000), out_of_time(first[0]), &mut out);
        out.clear();
        coordinator.on_reply(at(30_100), out_of_time(second[0]), &mut out);
        coordinator.on_timeout(at(30_600), &mut out);
        let [third] = verifications(&out)[..] else {
            panic!("expected the first member to be asked, got {out:?}");
        };
        assert_eq!(third.timeout_ms, 60_000);
    }

    #[test]
    fn damage_that_reaches_into_another_stretch_takes_back_what_was_proved_there() {
        // Offsets 20 to 29 are lost: two stretches are left, and every
        // member is asked about each.
        let hole = LossRange::bounded(OffsetRange::new(offset(20), offset(29)).expect("range"));
        let both = OffsetRange::new(offset(11), offset(40)).expect("range");
        let wide = |call: RangeCall| {
            Reply::Range(Box::new(RangeReply {
                call,
                result: Err(RangeError::Corrupt(both)),
            }))
        };
        // The third member has verified the upper stretch, and its call
        // for the lower one is out. Returns both of its calls.
        let begin = || {
            let view = handoff(3, Phase::Decided, 23, decided(40, vec![hole], 10));
            let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
            let mut out = Vec::new();
            coordinator.on_view(at(0), view, &mut out);
            let calls = verifications(&out);
            assert_eq!(calls.len(), 6, "{out:?}");
            let of_third: Vec<RangeCall> = calls
                .iter()
                .filter(|call| call.to.node == NodeId(3))
                .copied()
                .collect();
            let [lower, upper] = of_third[..] else {
                panic!("expected two calls to the third member, got {of_third:?}");
            };
            assert_eq!(upper.range.to_string(), "30:40");
            coordinator.on_reply(at(1), verified(upper, 23), &mut out);
            (coordinator, lower, upper)
        };
        // Whether the third member is asked about the upper stretch
        // anew, which means that its proof of it was taken back.
        let asked_anew = |out: &[Output], upper: RangeCall| {
            let again = verifications(out);
            again
                .iter()
                .any(|call| call.to == upper.to && call.range == upper.range)
        };
        // The block that holds both ends cannot be read. The member
        // says so in answer to the call about the lower stretch, and
        // names everything the block held.
        let (mut coordinator, lower, upper) = begin();
        let mut out = Vec::new();
        coordinator.on_reply(at(2), wide(lower), &mut out);
        assert!(asked_anew(&out, upper), "{out:?}");
        // The same when that call had been given up on before it
        // answered,
        let (mut coordinator, lower, upper) = begin();
        let mut out = Vec::new();
        coordinator.on_timeout(at(10_500), &mut out);
        out.clear();
        coordinator.on_reply(at(10_600), wide(lower), &mut out);
        assert!(asked_anew(&out, upper), "{out:?}");
        // and when it is a call this node has no note of.
        let (mut coordinator, lower, upper) = begin();
        let mut out = Vec::new();
        let forgotten = RangeCall { id: 900, ..lower };
        coordinator.on_reply(at(2), wide(forgotten), &mut out);
        assert!(asked_anew(&out, upper), "{out:?}");
    }

    #[test]
    fn successes_nobody_remembers_earn_nothing_while_no_call_has_run_out() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[1], 23), &mut out);
        coordinator.on_reply(at(1), verified(calls[2], 23), &mut out);
        // Sixty answers from an earlier turn of this node come in, one
        // between each call that does not leave and the next. None of
        // these calls was given its time and ran out: nothing is earned,
        // however many calls were made.
        let (mut now, mut call) = (1, calls[0]);
        for old in 0..60 {
            coordinator.on_unsent(at(now), &Request::Verify(call));
            let forgotten = RangeCall {
                id: 900 + 2 * old,
                ..calls[0]
            };
            coordinator.on_reply(at(now + 1), verified(forgotten, 23), &mut out);
            now += 500;
            out.clear();
            coordinator.on_timeout(at(now), &mut out);
            let [again] = verifications(&out)[..] else {
                panic!("expected the first member to be asked, got {out:?}");
            };
            call = again;
        }
        assert_eq!(call.timeout_ms, 10_000);
    }

    #[test]
    fn the_time_a_holder_can_earn_has_an_end() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[1], 23), &mut out);
        coordinator.on_reply(at(1), verified(calls[2], 23), &mut out);
        // The first member says of eighty calls in a row that its time
        // ran out, at once each time. Twice as long each time would
        // soon be more than the clock or the wire can hold.
        let (mut now, mut call) = (1, calls[0]);
        for _ in 0..80 {
            out.clear();
            coordinator.on_reply(at(now), out_of_time(call), &mut out);
            now += 500;
            coordinator.on_timeout(at(now), &mut out);
            let [again] = verifications(&out)[..] else {
                panic!("expected the first member to be asked, got {out:?}");
            };
            assert!(again.timeout_ms >= call.timeout_ms, "{again:?}");
            call = again;
        }
        assert_eq!(call.timeout_ms, 7 * 24 * 60 * 60 * 1_000);
    }

    #[test]
    fn after_a_copy_the_holder_is_looked_at_again_where_else_it_was_counted() {
        // Offsets 20 to 29 are lost: two stretches are left, and every
        // member is asked about each. The sequencer of the epoch is
        // known to have stopped, so nothing else is owed.
        let hole = LossRange::bounded(OffsetRange::new(offset(20), offset(29)).expect("range"));
        let view = handoff(3, Phase::Decided, 23, |epoch| {
            decided(40, vec![hole], 10)(epoch);
            epoch.stopped = true;
        });
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        assert_eq!(calls.len(), 6, "{out:?}");
        // All hold both, but for the third member, which lacks the lower
        // stretch and is told to copy it.
        out.clear();
        for call in &calls {
            let lower = call.range.to_string() == "11:19";
            let answer = match (call.to.node.0, lower) {
                (3, true) => lacks(*call),
                _ => verified(*call, 23),
            };
            coordinator.on_reply(at(1), answer, &mut out);
        }
        let [copy] = repairs(&out)[..] else {
            panic!("expected one copy, got {out:?}");
        };
        // The copy ends well. On its way it read the block that holds
        // both ends, and if that was unreadable its receipt for the
        // lower stretch does not say so. The upper one is looked at
        // again before the member counts for it.
        out.clear();
        coordinator.on_reply(at(2), verified(copy.call, 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        let [upper] = verifications(&out)[..] else {
            panic!("expected the third member to be asked again, got {out:?}");
        };
        assert_eq!(
            (upper.to, upper.range.to_string()),
            (copy.call.to, "30:40".to_owned())
        );
        coordinator.on_reply(at(3), verified(upper, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn silence_earns_a_holder_no_more_than_a_fixed_time() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        // Nobody answers for a day: every call is lost on its way.
        let mut now = 0;
        let mut longest = 0;
        let mut turns = 0..400_000;
        while now < 86_400_000 {
            assert!(turns.next().is_some(), "the day does not end");
            now = coordinator
                .next_deadline()
                .expect("calls are out")
                .as_nanos()
                / 1_000_000;
            out.clear();
            coordinator.on_timeout(at(now), &mut out);
            for call in verifications(&out) {
                longest = longest.max(call.timeout_ms);
            }
        }
        // A call that is lost now is made again within that time, not
        // after as long as the silence has lasted.
        assert_eq!(longest, 640_000);
    }

    #[test]
    fn a_call_that_never_left_is_made_again_soon_and_given_no_longer() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[1], 23), &mut out);
        coordinator.on_reply(at(1), verified(calls[2], 23), &mut out);
        // The link to the first member is down for an hour: no call to
        // it leaves this node. Each is made again half a second later,
        // and the member is given what it was given at first.
        let mut now = 1;
        let mut call = calls[0];
        while now < 3_600_000 {
            coordinator.on_unsent(at(now), &Request::Verify(call));
            now += 500;
            out.clear();
            coordinator.on_timeout(at(now - 1), &mut out);
            assert!(out.is_empty(), "{out:?}");
            assert_eq!(coordinator.next_deadline(), Some(at(now)));
            coordinator.on_timeout(at(now), &mut out);
            let [again] = verifications(&out)[..] else {
                panic!("expected the first member to be asked, got {out:?}");
            };
            assert_eq!((again.to, again.timeout_ms), (call.to, 10_000));
            call = again;
        }
        // The link is back, and the member's answer counts.
        out.clear();
        coordinator.on_reply(at(now + 1), verified(call, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn a_copy_that_ends_after_its_holder_was_doubted_is_followed_by_a_look() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[1], 23), &mut out);
        out.clear();
        coordinator.on_reply(at(3), lacks(calls[2]), &mut out);
        let [
            Output::Send {
                request: Request::Repair(copy),
                ..
            },
        ] = &out[..]
        else {
            panic!("expected a copy, got {out:?}");
        };
        let copy = copy.call;
        // While the third member copies, a call nobody remembers reports
        // damage from it: everything said about the stretch is in doubt,
        // what the copy is about to say included.
        let forgotten = RangeCall {
            id: 900,
            ..calls[2]
        };
        coordinator.on_reply(at(4), damaged(forgotten), &mut out);
        // The copy ends well. That counts for nothing by itself, and it
        // is no reason to copy again either: the member is asked what it
        // holds now.
        out.clear();
        coordinator.on_reply(at(5), verified(copy, 23), &mut out);
        assert!(copies(&out).is_empty(), "{out:?}");
        let [look] = verifications(&out)[..] else {
            panic!("expected the third member to be asked, got {out:?}");
        };
        assert_eq!(look.to, calls[2].to);
    }

    #[test]
    fn calls_that_left_on_a_link_that_went_down_are_made_again_soon() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        // The call to the second member left on connection 7, which
        // replaced connection 6. That 6 is gone is said only now, and
        // is nothing to the call.
        coordinator.on_sent(&Request::Verify(calls[1]), 7);
        coordinator.on_link_down(at(2), 6);
        out.clear();
        coordinator.on_timeout(at(502), &mut out);
        assert!(out.is_empty(), "{out:?}");
        // Then 7 goes down with the call out. The answer would have come
        // back on it, so none will: the member is asked again half a
        // second later, and not after the ten seconds it was given.
        coordinator.on_link_down(at(600), 7);
        coordinator.on_timeout(at(1_100), &mut out);
        let [again] = verifications(&out)[..] else {
            panic!("expected the second member to be asked, got {out:?}");
        };
        assert_eq!((again.to, again.timeout_ms), (calls[1].to, 10_000));
        coordinator.on_reply(at(1_101), verified(again, 23), &mut out);
        // The third lacks the stretch and is told to copy it. That link
        // goes down too. The copy may have been made all the same: the
        // member is asked what it holds, not told to copy again.
        out.clear();
        coordinator.on_reply(at(1_102), lacks(calls[2]), &mut out);
        let [
            Output::Send {
                request: copy @ Request::Repair(_),
                ..
            },
        ] = &out[..]
        else {
            panic!("expected a copy, got {out:?}");
        };
        coordinator.on_sent(copy, 9);
        out.clear();
        coordinator.on_link_down(at(1_103), 9);
        coordinator.on_timeout(at(1_603), &mut out);
        assert!(copies(&out).is_empty(), "{out:?}");
        // Its source is asked anew as well: what it told the third
        // member, if anything, went down with the link.
        let asked = asked_of(&out);
        assert_eq!(asked.keys().copied().collect::<Vec<_>>(), [1, 3], "{out:?}");
        coordinator.on_reply(at(1_604), verified(asked[&1], 23), &mut out);
        coordinator.on_reply(at(1_605), verified(asked[&3], 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    // The first two members hold the stretch, the third lacks it and is
    // told to copy it from the first. Returns the first calls and the
    // copy.
    fn the_third_copies_from_the_first() -> (Coordinator, Vec<RangeCall>, Repair) {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[1], 23), &mut out);
        out.clear();
        coordinator.on_reply(at(3), lacks(calls[2]), &mut out);
        let [copy] = repairs(&out)[..] else {
            panic!("expected a copy, got {out:?}");
        };
        assert_eq!(copy.source, calls[0].to);
        (coordinator, calls, copy)
    }

    #[test]
    fn a_copy_given_up_on_because_its_node_booted_again_puts_its_source_in_doubt() {
        let (mut coordinator, _, copy) = the_third_copies_from_the_first();
        let mut out = Vec::new();
        // The third member boots again while its copy is out. The copy
        // is given up on, and the new boot is asked what it holds. What
        // the source told the old boot, if anything, is lost with it:
        // the source is asked anew, though it has not changed.
        let rebooted = with_nodes(
            handoff(3, Phase::Decided, 24, decided(40, Vec::new(), 38)),
            &[(3, node_view(true, 24))],
        );
        coordinator.on_view(at(4), rebooted, &mut out);
        let asked = asked_of(&out);
        assert_eq!(asked.keys().copied().collect::<Vec<_>>(), [1, 3], "{out:?}");
        assert_eq!(asked[&1].to, copy.source);
        // The answer the earlier boot gave to the copy arrives after
        // that: the source did not hold the stretch intact. The call
        // that is out to the source was made before this was known.
        out.clear();
        coordinator.on_reply(at(5), damaged(copy.call), &mut out);
        coordinator.on_reply(at(6), verified(asked[&1], 23), &mut out);
        let [again] = verifications(&out)[..] else {
            panic!("expected the source to be asked once more, got {out:?}");
        };
        assert_eq!(again.to, copy.source);
        // The third now holds the stretch. That does not make three.
        out.clear();
        coordinator.on_reply(at(7), verified(asked[&3], 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        coordinator.on_reply(at(8), verified(again, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn a_copy_refused_as_out_of_date_may_have_asked_its_source_first() {
        let (mut coordinator, _, copy) = the_third_copies_from_the_first();
        let mut out = Vec::new();
        // The third member had asked its source when it learned that
        // the decision had changed, and says the call is out of date.
        // What the source answered it never looked at.
        let refused = Reply::Range(Box::new(RangeReply {
            call: copy.call,
            result: Err(RangeError::Stale),
        }));
        coordinator.on_reply(at(4), refused, &mut out);
        let [source] = verifications(&out)[..] else {
            panic!("expected the source to be asked anew, got {out:?}");
        };
        assert_eq!(source.to, copy.source);
        // A member that has not caught up never began, and its source
        // is left alone.
        let (mut coordinator, _, copy) = the_third_copies_from_the_first();
        let mut out = Vec::new();
        let behind = Reply::Range(Box::new(RangeReply {
            call: copy.call,
            result: Err(RangeError::Behind { applied: Slot(22) }),
        }));
        coordinator.on_reply(at(4), behind, &mut out);
        assert!(verifications(&out).is_empty(), "{out:?}");
    }

    #[test]
    fn a_copy_given_up_on_because_its_stretch_changed_has_its_node_looked_at_again() {
        // Offsets 20 to 29 are lost: two stretches are left. All hold
        // both, but for the third member, which lacks the lower one and
        // is told to copy it.
        let hole = LossRange::bounded(OffsetRange::new(offset(20), offset(29)).expect("range"));
        let with_proven = |applied, proven| {
            handoff(3, Phase::Decided, applied, |epoch| {
                decided(40, vec![hole], proven)(epoch);
                epoch.stopped = true;
            })
        };
        let view = with_proven(23, 10);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        for call in verifications(&out) {
            let lower = call.range.to_string() == "11:19";
            let answer = match (call.to.node.0, lower) {
                (3, true) => lacks(call),
                _ => verified(call, 23),
            };
            coordinator.on_reply(at(1), answer, &mut out);
        }
        assert_eq!(repairs(&out).len(), 1, "{out:?}");
        // More of the epoch is proven, and the lower stretch begins two
        // offsets later. What the second member said covers what is left of
        // it. The others are asked anew. The copy that
        // was out may have run, so the third member is also asked about
        // the upper stretch, which did not change, and so is the source
        // of the copy: what it found when it was asked may reach
        // further than what was asked of it.
        out.clear();
        coordinator.on_view(at(2), with_proven(24, 12), &mut out);
        let asked: Vec<(u64, String)> = verifications(&out)
            .iter()
            .map(|call| (call.to.node.0, call.range.to_string()))
            .collect();
        let lower = "13:19".to_owned();
        let expected = [
            (1, lower.clone()),
            (3, lower),
            (1, "30:40".to_owned()),
            (3, "30:40".to_owned()),
        ];
        assert_eq!(asked, expected, "{out:?}");
    }

    // Two stretches around a loss, with the sequencer known to have
    // stopped. All hold both, but for the third member, which lacks the
    // lower one and is told to copy it from the first. Returns the copy.
    fn the_third_copies_the_lower_of_two_stretches() -> (Coordinator, Repair) {
        let hole = LossRange::bounded(OffsetRange::new(offset(20), offset(29)).expect("range"));
        let view = handoff(3, Phase::Decided, 23, |epoch| {
            decided(40, vec![hole], 10)(epoch);
            epoch.stopped = true;
        });
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        out.clear();
        for call in &calls {
            let lower = call.range.to_string() == "11:19";
            let answer = match (call.to.node.0, lower) {
                (3, true) => lacks(*call),
                _ => verified(*call, 23),
            };
            coordinator.on_reply(at(1), answer, &mut out);
        }
        let [copy] = repairs(&out)[..] else {
            panic!("expected one copy, got {out:?}");
        };
        assert_eq!(copy.source.node.0, 1);
        (coordinator, copy)
    }

    // Who is asked about which stretch in `out`.
    fn asked_about(out: &[Output]) -> Vec<(u64, String)> {
        let mut asked: Vec<(u64, String)> = verifications(out)
            .iter()
            .map(|call| (call.to.node.0, call.range.to_string()))
            .collect();
        asked.sort();
        asked
    }

    #[test]
    fn a_copy_that_reports_its_source_bad_has_its_own_node_looked_at_again_too() {
        let (mut coordinator, copy) = the_third_copies_the_lower_of_two_stretches();
        let mut out = Vec::new();
        // The copy says that one record of its source is bad. It names
        // no more than that, and the block of its own store that holds
        // both ends may have been what it could not read: the member is
        // asked about the upper stretch again, and the source about
        // everything.
        let one = OffsetRange::new(offset(11), offset(11)).expect("range");
        let narrow = Reply::Range(Box::new(RangeReply {
            call: copy.call,
            result: Err(RangeError::Corrupt(one)),
        }));
        coordinator.on_reply(at(2), narrow, &mut out);
        let upper = "30:40".to_owned();
        let expected = [(1, "11:19".to_owned()), (1, upper.clone()), (3, upper)];
        assert_eq!(asked_about(&out), expected, "{out:?}");
    }

    #[test]
    fn a_copy_that_could_not_hear_its_source_has_the_source_asked_about_everything() {
        let (mut coordinator, copy) = the_third_copies_the_lower_of_two_stretches();
        let mut out = Vec::new();
        // The copy ran out of time waiting for its source. What the
        // source found when it was asked may reach further than the
        // stretch that was asked of it.
        let refused = Reply::Range(Box::new(RangeReply {
            call: copy.call,
            result: Err(RangeError::Unfinished),
        }));
        coordinator.on_reply(at(2), refused, &mut out);
        let upper = "30:40".to_owned();
        let expected = [(1, "11:19".to_owned()), (1, upper.clone()), (3, upper)];
        assert_eq!(asked_about(&out), expected, "{out:?}");
    }

    #[test]
    fn a_copy_given_up_on_goes_on_working_and_its_late_refusal_counts() {
        let (mut coordinator, _, copy) = the_third_copies_from_the_first();
        let mut out = Vec::new();
        // The copy is given up on after its minute. Its source is asked
        // anew and holds the stretch.
        coordinator.on_timeout(at(60_503), &mut out);
        let asked = asked_of(&out);
        coordinator.on_reply(at(60_600), verified(asked[&1], 23), &mut out);
        // The node that copied had not given up: its request reaches
        // the source after that answer, the source has suffered damage
        // meanwhile and says so, and the node runs out of time before
        // it hears it. All this node is told is that the copy could not
        // be made. The source is asked once more.
        let refused = Reply::Range(Box::new(RangeReply {
            call: copy.call,
            result: Err(RangeError::Unfinished),
        }));
        out.clear();
        coordinator.on_reply(at(62_050), refused, &mut out);
        let [again] = verifications(&out)[..] else {
            panic!("expected the source to be asked once more, got {out:?}");
        };
        assert_eq!(again.to, copy.source);
        // The third member copies from the second. That does not make
        // three.
        out.clear();
        coordinator.on_reply(at(62_200), lacks(asked[&3]), &mut out);
        let [second] = repairs(&out)[..] else {
            panic!("expected a copy from the second member, got {out:?}");
        };
        assert_eq!(second.source.node.0, 2);
        out.clear();
        coordinator.on_reply(at(62_300), verified(second.call, 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
    }

    #[test]
    fn a_copy_that_fails_late_takes_back_what_its_own_node_said_meanwhile() {
        let refused = |call| {
            Reply::Range(Box::new(RangeReply {
                call,
                result: Err(RangeError::Unfinished),
            }))
        };
        // The copy is given up on after its minute, and the third member
        // and the source are asked what they hold. Somebody else has had
        // the member copy the stretch meanwhile: it holds it.
        let (mut coordinator, _, copy) = the_third_copies_from_the_first();
        let mut out = Vec::new();
        coordinator.on_timeout(at(60_503), &mut out);
        let asked = asked_of(&out);
        coordinator.on_reply(at(60_510), verified(asked[&3], 23), &mut out);
        // The copy that was given up on had only just begun. It reads
        // the member's store after that answer, finds the stretch gone,
        // asks its source, and is refused there. All this node hears is
        // that the copy could not be made. What the member said before
        // is taken back, and it is asked once more.
        out.clear();
        coordinator.on_reply(at(60_520), refused(copy.call), &mut out);
        let [again] = verifications(&out)[..] else {
            panic!("expected the third member to be asked once more, got {out:?}");
        };
        assert_eq!(again.to, asked[&3].to);
        // The source answers the call that was out, which no longer
        // counts, and then a new one. That does not make three.
        out.clear();
        coordinator.on_reply(at(60_530), verified(asked[&1], 23), &mut out);
        let [source] = verifications(&out)[..] else {
            panic!("expected the source to be asked once more, got {out:?}");
        };
        coordinator.on_reply(at(60_540), verified(source, 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        // The same when the member's answer is still on its way as the
        // refusal comes: it was given before the copy ended.
        let (mut coordinator, _, copy) = the_third_copies_from_the_first();
        let mut out = Vec::new();
        coordinator.on_timeout(at(60_503), &mut out);
        let asked = asked_of(&out);
        coordinator.on_reply(at(60_520), refused(copy.call), &mut out);
        out.clear();
        coordinator.on_reply(at(60_530), verified(asked[&3], 23), &mut out);
        let [again] = verifications(&out)[..] else {
            panic!("expected the third member to be asked once more, got {out:?}");
        };
        assert_eq!(again.to, asked[&3].to);
    }

    #[test]
    fn a_node_that_was_busy_did_nothing_and_takes_nothing_back() {
        let busy = |call| {
            Reply::Range(Box::new(RangeReply {
                call,
                result: Err(RangeError::Busy),
            }))
        };
        // The third member has no room for the copy it is told to make.
        // Nothing was asked of its source, which stays counted, and the
        // copy is asked for again of the same source.
        let (mut coordinator, _, copy) = the_third_copies_from_the_first();
        let mut out = Vec::new();
        coordinator.on_reply(at(4), busy(copy.call), &mut out);
        assert!(out.is_empty(), "{out:?}");
        coordinator.on_timeout(at(504), &mut out);
        let [again] = repairs(&out)[..] else {
            panic!("expected the copy again, got {out:?}");
        };
        assert_eq!(again.source, copy.source);
        // The same refusal from a call nobody remembers says as little:
        // whatever it was, nothing was done for it.
        let (mut coordinator, _, fresh) = two_hold_and_the_third_booted_again();
        let mut out = Vec::new();
        let forgotten = RangeCall { id: 903, ..fresh };
        coordinator.on_reply(at(5), busy(forgotten), &mut out);
        assert!(out.is_empty(), "{out:?}");
    }

    #[test]
    fn a_verification_nobody_remembers_that_could_not_be_made_takes_nothing_back() {
        let (mut coordinator, calls, fresh) = two_hold_and_the_third_booted_again();
        let mut out = Vec::new();
        // The number of a call says that it was a verification. One
        // that could not be ended read nothing, whatever else is
        // forgotten of it: nobody is asked anew for it.
        for (id, result) in [
            (900, RangeError::Unfinished),
            (902, RangeError::OutOfTime),
            (904, RangeError::Io),
        ] {
            let forgotten = RangeCall { id, ..fresh };
            let refused = Reply::Range(Box::new(RangeReply {
                call: forgotten,
                result: Err(result),
            }));
            coordinator.on_reply(at(5), refused, &mut out);
        }
        assert!(out.is_empty(), "{out:?}");
        // An earlier boot's verification that found damage says nothing
        // of the present one either.
        let forgotten = RangeCall {
            id: 906,
            ..calls[2]
        };
        coordinator.on_reply(at(6), damaged(forgotten), &mut out);
        assert!(out.is_empty(), "{out:?}");
        // The numbers of this node's own calls say what they are.
        assert!(calls.iter().all(|call| call.id % 2 == 0), "{calls:?}");
        let (_, _, copy) = the_third_copies_from_the_first();
        assert_eq!(copy.call.id % 2, 1);
    }

    #[test]
    fn a_refusal_by_a_call_nobody_remembers_puts_the_other_members_in_doubt() {
        let (mut coordinator, calls, fresh) = two_hold_and_the_third_booted_again();
        let mut out = Vec::new();
        // A call of an earlier turn of this node ends without success.
        // It may have been a copy by the third member from either of
        // the others, which could not pass on what its source said.
        let forgotten = RangeCall { id: 901, ..fresh };
        let refused = Reply::Range(Box::new(RangeReply {
            call: forgotten,
            result: Err(RangeError::Unfinished),
        }));
        coordinator.on_reply(at(5), refused, &mut out);
        let asked: Vec<u64> = verifications(&out)
            .iter()
            .map(|call| call.to.node.0)
            .collect();
        assert_eq!(asked, [1, 2], "{out:?}");
        // One that was never begun says nothing of anybody.
        let (mut coordinator, _, fresh) = two_hold_and_the_third_booted_again();
        let mut out = Vec::new();
        let forgotten = RangeCall { id: 902, ..fresh };
        let busy = Reply::Range(Box::new(RangeReply {
            call: forgotten,
            result: Err(RangeError::RepairBusy),
        }));
        coordinator.on_reply(at(5), busy, &mut out);
        assert!(out.is_empty(), "{out:?}");
        let _ = calls;
    }

    #[test]
    fn a_copy_that_ends_well_after_it_was_given_up_on_still_has_its_node_looked_at_again() {
        // Offsets 20 to 29 are lost: two stretches are left. All hold
        // both, but for the third member, which lacks the lower one and
        // is told to copy it.
        let hole = LossRange::bounded(OffsetRange::new(offset(20), offset(29)).expect("range"));
        let view = handoff(3, Phase::Decided, 23, |epoch| {
            decided(40, vec![hole], 10)(epoch);
            epoch.stopped = true;
        });
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        out.clear();
        for call in &calls {
            let lower = call.range.to_string() == "11:19";
            let answer = match (call.to.node.0, lower) {
                (3, true) => lacks(*call),
                _ => verified(*call, 23),
            };
            coordinator.on_reply(at(1), answer, &mut out);
        }
        let [copy] = repairs(&out)[..] else {
            panic!("expected one copy, got {out:?}");
        };
        // The copy is given up on after its minute. It may have run:
        // the third member is asked about both stretches, and so is its
        // source.
        out.clear();
        coordinator.on_timeout(at(60_501), &mut out);
        let asked = verifications(&out);
        let of = |node: u64, range: &str| {
            asked
                .iter()
                .find(|call| call.to.node.0 == node && call.range.to_string() == range)
                .copied()
                .unwrap_or_else(|| panic!("node {node} is not asked about {range}: {asked:?}"))
        };
        let (source, lower, upper) = (of(1, "11:19"), of(3, "11:19"), of(3, "30:40"));
        let source_upper = of(1, "30:40");
        assert_eq!(asked.len(), 4, "{asked:?}");
        // Then the copy ends well after all. It read the block that
        // holds both ends on its way, after the call about the upper
        // stretch was made: what that call answers proves nothing, and
        // the member is asked about it once more.
        out.clear();
        coordinator.on_reply(at(60_600), verified(copy.call, 23), &mut out);
        coordinator.on_reply(at(60_700), verified(source, 23), &mut out);
        coordinator.on_reply(at(60_700), verified(source_upper, 23), &mut out);
        coordinator.on_reply(at(60_700), verified(lower, 23), &mut out);
        coordinator.on_reply(at(60_700), verified(upper, 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        let [again] = verifications(&out)[..] else {
            panic!("expected the third member to be asked again, got {out:?}");
        };
        assert_eq!((again.to, again.range), (upper.to, upper.range));
        coordinator.on_reply(at(60_800), verified(again, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn a_look_that_is_over_leaves_no_timer_behind() {
        let (mut coordinator, first, second) = asked_twice();
        let mut out = Vec::new();
        // The first member lacks the stretch, and nobody is known to
        // hold it: it is to be looked at again five seconds later.
        coordinator.on_reply(at(11_000), lacks(second[0]), &mut out);
        assert_eq!(coordinator.next_deadline(), Some(at(16_000)));
        // Its earlier scan ends well after all: something has changed
        // there. It is asked at once and holds the stretch.
        out.clear();
        coordinator.on_reply(at(12_000), verified(first[0], 23), &mut out);
        let [third] = verifications(&out)[..] else {
            panic!("expected the first member to be asked, got {out:?}");
        };
        coordinator.on_reply(at(13_000), verified(third, 23), &mut out);
        // The other two are still out. When the time of the look comes
        // there is nothing to do, and nothing stays due in the past.
        out.clear();
        coordinator.on_timeout(at(16_000), &mut out);
        assert!(out.is_empty(), "{out:?}");
        assert_eq!(coordinator.next_deadline(), Some(at(31_000)));
    }

    #[test]
    fn a_success_from_a_call_nobody_remembers_earns_time_once_for_each_call_that_ran_out() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[1], 23), &mut out);
        coordinator.on_reply(at(1), verified(calls[2], 23), &mut out);
        // The first member is silent until it is given as long as
        // silence earns.
        let next = |coordinator: &mut Coordinator| {
            let mut turns = 0..15;
            loop {
                assert!(
                    turns.next().is_some(),
                    "the first member is not asked again"
                );
                let due = coordinator.next_deadline().expect("a call is out");
                let mut out = Vec::new();
                coordinator.on_timeout(due, &mut out);
                match verifications(&out)[..] {
                    [] => {}
                    [call] => return (due.as_nanos().div_ceil(1_000_000), call),
                    _ => panic!("expected the first member to be asked, got {out:?}"),
                }
            }
        };
        let (mut now, mut call) = next(&mut coordinator);
        let mut turns = 0..10;
        while call.timeout_ms < 640_000 {
            assert!(turns.next().is_some(), "it is given no more time");
            (now, call) = next(&mut coordinator);
        }
        // Then answers come in from calls made so long ago that nothing
        // is remembered of them. They prove nothing, and they show that
        // the member answers: the next call is given twice as long,
        // however many of them come while this one is out.
        let forgotten = |id| RangeCall { id, ..calls[0] };
        for id in [900, 902, 904] {
            coordinator.on_reply(at(now + 1), verified(forgotten(id), 23), &mut out);
        }
        assert!(proposals(&out).is_empty(), "{out:?}");
        (now, call) = next(&mut coordinator);
        assert_eq!(call.timeout_ms, 1_280_000);
        coordinator.on_reply(at(now + 1), verified(forgotten(906), 23), &mut out);
        (_, call) = next(&mut coordinator);
        assert_eq!(call.timeout_ms, 2_560_000);
    }

    #[test]
    fn a_copy_that_never_left_names_the_same_source_again() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[1], 23), &mut out);
        out.clear();
        coordinator.on_reply(at(3), lacks(calls[2]), &mut out);
        let [request @ Output::Send { .. }] = &out[..] else {
            panic!("expected a copy, got {out:?}");
        };
        let Output::Send {
            request: request @ Request::Repair(copy),
            ..
        } = request
        else {
            panic!("expected a copy, got {out:?}");
        };
        let source = copy.source;
        // It does not leave this node. Half a second later it is made
        // again, of the same source: nobody has tried that one, and the
        // next in turn is not due.
        coordinator.on_unsent(at(4), request);
        assert_eq!(coordinator.next_deadline(), Some(at(504)));
        let mut again = Vec::new();
        coordinator.on_timeout(at(504), &mut again);
        let [
            Output::Send {
                request: Request::Repair(again),
                ..
            },
        ] = &again[..]
        else {
            panic!("expected the copy again, got {again:?}");
        };
        assert_eq!(again.source, source);
        assert_ne!(again.call.id, copy.call.id);
    }

    // Three members hold the stretch to verify. Each is asked, and asked
    // again when ten and a half seconds have passed without an answer.
    // Returns the coordinator with both rounds of calls, by member.
    fn asked_twice() -> (Coordinator, Vec<RangeCall>, Vec<RangeCall>) {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let first = verifications(&out);
        out.clear();
        coordinator.on_timeout(at(10_500), &mut out);
        let second = verifications(&out);
        assert_eq!((first.len(), second.len()), (3, 3), "{out:?}");
        (coordinator, first, second)
    }

    fn damaged(call: RangeCall) -> Reply {
        Reply::Range(Box::new(RangeReply {
            call,
            result: Err(RangeError::Corrupt(call.range)),
        }))
    }

    // The copies asked for, as they were sent.
    fn repairs(out: &[Output]) -> Vec<Repair> {
        out.iter()
            .filter_map(|output| match output {
                Output::Send {
                    request: Request::Repair(repair),
                    ..
                } => Some(*repair),
                _ => None,
            })
            .collect()
    }

    // The copies asked for: who is to copy, and from whom.
    fn copies(out: &[Output]) -> Vec<(u64, u64)> {
        out.iter()
            .filter_map(|output| match output {
                Output::Send {
                    to,
                    request: Request::Repair(repair),
                } => Some((to.0, repair.source.node.0)),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_stretch_found_damaged_after_it_was_verified_no_longer_counts() {
        let (mut coordinator, first, second) = asked_twice();
        let mut out = Vec::new();
        // The first member's first scan ends well, while its second is
        // still out. Then the second scan finds the stretch damaged: the
        // bytes went bad between the two reads.
        coordinator.on_reply(at(11_000), verified(first[0], 23), &mut out);
        coordinator.on_reply(at(11_500), damaged(second[0]), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        // The other two hold it. The first is not counted among the
        // holders: it is told to copy the stretch from one of them.
        out.clear();
        coordinator.on_reply(at(11_600), verified(second[1], 23), &mut out);
        coordinator.on_reply(at(11_700), verified(second[2], 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        let asked = copies(&out);
        assert!(
            asked.iter().all(|(to, from)| *to == 1 && *from != 1) && !asked.is_empty(),
            "{out:?}"
        );
    }

    #[test]
    fn an_answer_read_before_the_damage_does_not_bring_the_stretch_back() {
        let (mut coordinator, first, second) = asked_twice();
        let mut out = Vec::new();
        // The second scan of the first member finds the damage. The
        // answer of its first scan, read before that, arrives after.
        coordinator.on_reply(at(11_000), damaged(second[0]), &mut out);
        out.clear();
        coordinator.on_reply(at(11_500), verified(first[0], 23), &mut out);
        // It proves nothing. It is a reason to look once more, by a call
        // made after the damage was seen.
        let [fresh] = verifications(&out)[..] else {
            panic!("expected one fresh verification, got {out:?}");
        };
        assert_eq!(fresh.to, first[0].to);
        assert!(fresh.id > second[0].id);
        // The fresh look finds the damage as well.
        coordinator.on_reply(at(11_550), damaged(fresh), &mut out);
        coordinator.on_reply(at(11_600), verified(second[1], 23), &mut out);
        coordinator.on_reply(at(11_700), verified(second[2], 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        let asked = copies(&out);
        assert!(
            !asked.is_empty() && asked.iter().all(|(to, _)| *to == 1),
            "{out:?}"
        );
        // A late answer of a member nobody found anything wrong with
        // still counts: once the first has copied the stretch and says
        // so in answer to a call made after the damage, three hold it.
        let Some(Output::Send {
            request: Request::Repair(repair),
            ..
        }) = out.iter().rev().find(|output| {
            matches!(
                output,
                Output::Send {
                    request: Request::Repair(_),
                    ..
                }
            )
        })
        else {
            panic!("expected a copy, got {out:?}");
        };
        let copy = repair.call;
        out.clear();
        coordinator.on_reply(at(12_000), verified(copy, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        let [Command::Recovered { receipts, .. }] = &commands[..] else {
            panic!("expected Recovered, got {commands:?}");
        };
        assert_eq!(receipts.len(), 3);
    }

    #[test]
    fn a_check_given_up_on_takes_an_older_proof_with_it() {
        let (mut coordinator, first, second) = asked_twice();
        let mut out = Vec::new();
        // The first member's first scan ends well while its second is
        // out. The second is given twenty seconds and gets no answer in
        // that time: it is given up on, and it may have been about to
        // find the stretch damaged.
        coordinator.on_reply(at(11_000), verified(first[0], 23), &mut out);
        out.clear();
        coordinator.on_timeout(at(31_000), &mut out);
        let third = verifications(&out);
        assert_eq!(third.len(), 3, "{out:?}");
        // Its answer comes after that, and says so. Nobody waits for it
        // any more. The call that is out to the first member was made
        // before this was known, and its scan may have read the stretch
        // before the damage: what it answers proves nothing.
        coordinator.on_reply(at(31_100), damaged(second[0]), &mut out);
        out.clear();
        coordinator.on_reply(at(31_200), verified(third[1], 23), &mut out);
        coordinator.on_reply(at(31_300), verified(third[2], 23), &mut out);
        coordinator.on_reply(at(31_400), verified(third[0], 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        // The first member counts again when a call made after the
        // report says it holds the stretch.
        let [fourth] = verifications(&out)[..] else {
            panic!("expected the first member to be asked anew, got {out:?}");
        };
        coordinator.on_reply(at(31_500), verified(fourth, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn damage_found_by_an_earlier_scan_takes_back_what_a_later_call_proved() {
        let (mut coordinator, first, second) = asked_twice();
        let mut out = Vec::new();
        // The first member's second scan answers first, and well.
        coordinator.on_reply(at(11_000), verified(second[0], 23), &mut out);
        // Its first scan was slow to start. It read the stretch after
        // the second had, and found it damaged. Which of the two saw the
        // store last cannot be told from their numbers.
        out.clear();
        coordinator.on_reply(at(11_500), damaged(first[0]), &mut out);
        let [again] = verifications(&out)[..] else {
            panic!("expected the first member to be asked anew, got {out:?}");
        };
        assert_eq!(again.to, first[0].to);
        out.clear();
        coordinator.on_reply(at(11_600), verified(second[1], 23), &mut out);
        coordinator.on_reply(at(11_700), verified(second[2], 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        // The call made after the report finds the damage too, and the
        // first member is told to copy the stretch.
        coordinator.on_reply(at(11_800), damaged(again), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        let asked = copies(&out);
        assert!(
            !asked.is_empty() && asked.iter().all(|(to, from)| *to == 1 && *from != 1),
            "{out:?}"
        );
    }

    // Two members hold the stretch, the third has booted again and is
    // asked as it is now. Returns the first calls and the one that is out.
    fn two_hold_and_the_third_booted_again() -> (Coordinator, Vec<RangeCall>, RangeCall) {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[1], 23), &mut out);
        let rebooted = with_nodes(
            handoff(3, Phase::Decided, 24, decided(40, Vec::new(), 38)),
            &[(3, node_view(true, 24))],
        );
        out.clear();
        coordinator.on_view(at(3), rebooted, &mut out);
        let [fresh] = verifications(&out)[..] else {
            panic!("expected one verification, got {out:?}");
        };
        (coordinator, calls, fresh)
    }

    #[test]
    fn a_report_of_damage_by_a_call_nobody_remembers_puts_every_holder_in_doubt() {
        let (mut coordinator, _, fresh) = two_hold_and_the_third_booted_again();
        let mut out = Vec::new();
        // A call of an earlier turn of this node, which it has no note
        // of, reports damage from the third member. It may have been a
        // verification of that member or a copy it made from either of
        // the others: all three are in doubt.
        let forgotten = RangeCall { id: 901, ..fresh };
        coordinator.on_reply(at(5), damaged(forgotten), &mut out);
        let doubted = verifications(&out);
        let asked: Vec<u64> = doubted.iter().map(|call| call.to.node.0).collect();
        assert_eq!(asked, [1, 2], "{out:?}");
        // The call that was out to the third member was made before the
        // report. It is answered, and the member asked once more.
        out.clear();
        coordinator.on_reply(at(6), verified(fresh, 23), &mut out);
        let [third] = verifications(&out)[..] else {
            panic!("expected the third member to be asked anew, got {out:?}");
        };
        coordinator.on_reply(at(7), verified(doubted[0], 23), &mut out);
        coordinator.on_reply(at(8), verified(doubted[1], 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        coordinator.on_reply(at(9), verified(third, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn a_report_by_an_earlier_boot_is_about_the_other_members_only() {
        let (mut coordinator, calls, fresh) = two_hold_and_the_third_booted_again();
        let mut out = Vec::new();
        // A copy of the boot of the third member that is gone reports
        // damage. It is about one of the others, and they have not
        // changed: those two are in doubt. The third is not: the store
        // of the boot that is gone says nothing of the present one.
        let forgotten = RangeCall {
            id: 901,
            ..calls[2]
        };
        coordinator.on_reply(at(5), damaged(forgotten), &mut out);
        let doubted = verifications(&out);
        let asked: Vec<u64> = doubted.iter().map(|call| call.to.node.0).collect();
        assert_eq!(asked, [1, 2], "{out:?}");
        out.clear();
        coordinator.on_reply(at(6), verified(fresh, 23), &mut out);
        assert!(verifications(&out).is_empty(), "{out:?}");
        coordinator.on_reply(at(7), verified(doubted[0], 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        coordinator.on_reply(at(8), verified(doubted[1], 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn a_change_of_holders_leaves_the_calls_to_the_others_out() {
        let (mut coordinator, first, second) = asked_twice();
        let mut out = Vec::new();
        // The third member boots again, before anybody has answered.
        // Only the call to its old boot is given up on: the other two
        // still ask the right thing of the right store.
        let rebooted = with_nodes(
            handoff(3, Phase::Decided, 24, decided(40, Vec::new(), 38)),
            &[(3, node_view(true, 24))],
        );
        coordinator.on_view(at(10_600), rebooted, &mut out);
        let [fresh] = verifications(&out)[..] else {
            panic!("expected one verification, of the new boot, got {out:?}");
        };
        assert_eq!(fresh.to, incarnation(3, 24));
        // The first member's first scan ends well. Its second is still
        // out and is the one that counts, and it reports damage.
        out.clear();
        coordinator.on_reply(at(11_000), verified(first[0], 23), &mut out);
        coordinator.on_reply(at(11_500), damaged(second[0]), &mut out);
        coordinator.on_reply(at(11_600), verified(second[1], 23), &mut out);
        coordinator.on_reply(at(11_700), verified(fresh, 23), &mut out);
        // Two hold the stretch, and the first member is told to copy it.
        assert!(proposals(&out).is_empty(), "{out:?}");
        let asked = copies(&out);
        assert!(
            !asked.is_empty() && asked.iter().all(|(to, _)| *to == 1),
            "{out:?}"
        );
    }

    // The members asked in `out`, by node.
    fn asked_of(out: &[Output]) -> BTreeMap<u64, RangeCall> {
        verifications(out)
            .into_iter()
            .map(|call| (call.to.node.0, call))
            .collect()
    }

    #[test]
    fn a_copy_given_up_on_puts_its_source_in_doubt_and_can_still_say_it_was_bad() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        // The first two hold the stretch, the third lacks it and is told
        // to copy it from the first.
        out.clear();
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[1], 23), &mut out);
        coordinator.on_reply(at(3), lacks(calls[2]), &mut out);
        let Some(Output::Send {
            request: Request::Repair(copy),
            ..
        }) = out.last()
        else {
            panic!("expected a copy, got {out:?}");
        };
        let copy = *copy;
        assert_eq!(copy.source, calls[0].to);
        // The copy is given a minute and is not answered in it. The
        // third member is asked what it holds. Its source may have told
        // it of damage in an answer that came too late to pass on: the
        // source is asked anew as well.
        out.clear();
        coordinator.on_timeout(at(60_503), &mut out);
        let asked = asked_of(&out);
        assert_eq!(asked.keys().copied().collect::<Vec<_>>(), [1, 3], "{out:?}");
        // Only now the answer to the copy arrives: its source did not
        // have the stretch intact. The call that is out to the source
        // was made before this was known, and proves nothing.
        out.clear();
        coordinator.on_reply(at(60_600), damaged(copy.call), &mut out);
        coordinator.on_reply(at(60_700), verified(asked[&1], 23), &mut out);
        let after = asked_of(&out);
        assert!(
            after.contains_key(&1),
            "the source is not asked again: {out:?}"
        );
        // The third member copies from the second and holds the stretch.
        // That does not make three: the first has to answer the call
        // made after the report.
        out.clear();
        coordinator.on_reply(at(60_800), lacks(asked[&3]), &mut out);
        let Some(Output::Send {
            request: Request::Repair(second_copy),
            ..
        }) = out.iter().find(|output| {
            matches!(
                output,
                Output::Send {
                    request: Request::Repair(_),
                    ..
                }
            )
        })
        else {
            panic!("expected a copy from the second member, got {out:?}");
        };
        assert_eq!(second_copy.source, calls[1].to);
        let second_copy = second_copy.call;
        out.clear();
        coordinator.on_reply(at(60_900), verified(second_copy, 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        coordinator.on_reply(at(61_000), verified(after[&1], 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn answers_from_before_a_node_stood_back_prove_nothing_when_it_acts_again() {
        let (mut coordinator, first, _) = asked_twice();
        let mut out = Vec::new();
        // Another node runs the current epoch for a while, so this one
        // stands back and keeps nothing of what it had gathered.
        let mut old = epoch_view(1, old_sequencer(), &old_replicas(3), 8, Phase::Decided);
        decided(40, Vec::new(), 38)(&mut old);
        let other = epoch_view(
            2,
            incarnation(2, 30),
            &[incarnation(2, 30)],
            21,
            Phase::Open,
        );
        coordinator.on_view(at(12_000), view(24, vec![old, other]), &mut out);
        assert!(out.is_empty(), "{out:?}");
        // It acts again, and asks everybody afresh.
        let back = handoff(3, Phase::Decided, 25, decided(40, Vec::new(), 38));
        coordinator.on_view(at(13_000), back, &mut out);
        let fresh = verifications(&out);
        assert_eq!(fresh.len(), 3, "{out:?}");
        // An answer to a call of its earlier turn arrives. Whatever was
        // learned since that call was made is forgotten, so it is not
        // taken for proof.
        out.clear();
        coordinator.on_reply(at(13_100), verified(first[0], 23), &mut out);
        coordinator.on_reply(at(13_200), verified(fresh[1], 23), &mut out);
        coordinator.on_reply(at(13_300), verified(fresh[2], 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        coordinator.on_reply(at(13_400), verified(fresh[0], 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn a_holder_is_asked_to_have_applied_one_slot_however_often_it_is_asked() {
        let view = booted(handoff(1, Phase::Decided, 23, decided(40, Vec::new(), 38)));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let [first] = verifications(&out)[..] else {
            panic!("expected one verification, got {out:?}");
        };
        assert_eq!(first.required_slot, Slot(23));
        // The holder is behind. Meanwhile the registry moves on with
        // things that have nothing to do with this epoch.
        let behind = Reply::Range(Box::new(RangeReply {
            call: first,
            result: Err(RangeError::Behind { applied: Slot(20) }),
        }));
        coordinator.on_reply(at(1), behind, &mut out);
        let later = booted(handoff(1, Phase::Decided, 31, decided(40, Vec::new(), 38)));
        out.clear();
        coordinator.on_view(at(2), later, &mut out);
        coordinator.on_timeout(at(50), &mut out);
        assert!(verifications(&out).is_empty(), "{out:?}");
        // It hears of the decision soon, and is not left alone for longer.
        assert_eq!(coordinator.next_deadline(), Some(at(51)));
        coordinator.on_timeout(at(51), &mut out);
        let [again] = verifications(&out)[..] else {
            panic!("expected the verification again, got {out:?}");
        };
        // It is not asked to chase the slot the coordinator is at now.
        assert_eq!(again.required_slot, Slot(23));
    }

    #[test]
    fn a_copy_tries_another_holder_and_nothing_stays_due_without_one() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        let copies = |out: &[Output]| -> Vec<Repair> {
            out.iter()
                .filter_map(|output| match output {
                    Output::Send {
                        request: Request::Repair(repair),
                        ..
                    } => Some(*repair),
                    _ => None,
                })
                .collect()
        };
        let fails = |call: RangeCall, reason| {
            Reply::Range(Box::new(RangeReply {
                call,
                result: Err(reason),
            }))
        };
        // The first two hold the stretch, the third lacks it.
        out.clear();
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[1], 23), &mut out);
        coordinator.on_reply(
            at(3),
            fails(calls[2], RangeError::Unavailable(calls[2].range)),
            &mut out,
        );
        let [first] = copies(&out)[..] else {
            panic!("expected one copy, got {out:?}");
        };
        assert_eq!(first.source, calls[0].to);
        // It cannot reach that holder, which is asked anew for what it
        // might have said. The next attempt names the other.
        out.clear();
        coordinator.on_reply(at(4), fails(first.call, RangeError::Unfinished), &mut out);
        let [first_again] = verifications(&out)[..] else {
            panic!("expected the first source to be asked anew, got {out:?}");
        };
        coordinator.on_reply(at(5), verified(first_again, 23), &mut out);
        coordinator.on_timeout(at(504), &mut out);
        let [second] = copies(&out)[..] else {
            panic!("expected the copy again, got {out:?}");
        };
        assert_eq!(second.source, calls[1].to);
        // The member was making another copy and did not start this one:
        // the source was never tried, and is named again.
        out.clear();
        coordinator.on_reply(
            at(505),
            fails(second.call, RangeError::RepairBusy),
            &mut out,
        );
        coordinator.on_timeout(at(1_005), &mut out);
        let [again] = copies(&out)[..] else {
            panic!("expected the copy again, got {out:?}");
        };
        assert_eq!(again.source, calls[1].to);
        assert_ne!(again.call.id, second.call.id);
        let second = again;
        // That one turns out not to hold what it said. Its word no longer
        // counts until it has verified again, which it is asked to do.
        out.clear();
        coordinator.on_reply(
            at(1_006),
            fails(second.call, RangeError::Corrupt(second.call.range)),
            &mut out,
        );
        let again = verifications(&out);
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].to, calls[1].to);
        // The copy goes back to the holder that is left, after its pause.
        out.clear();
        coordinator.on_timeout(at(1_506), &mut out);
        let [third] = copies(&out)[..] else {
            panic!("expected the copy again, got {out:?}");
        };
        assert_eq!(third.source, calls[0].to);
    }

    #[test]
    fn a_pause_that_ran_out_with_no_source_left_is_not_due_for_ever() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        out.clear();
        // The first holds the stretch, the second lacks it and is told to
        // copy from the first, which turns out not to have it after all.
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        let lacks = Reply::Range(Box::new(RangeReply {
            call: calls[1],
            result: Err(RangeError::Unavailable(calls[1].range)),
        }));
        coordinator.on_reply(at(2), lacks, &mut out);
        let copy = out
            .iter()
            .find_map(|output| match output {
                Output::Send {
                    request: Request::Repair(repair),
                    ..
                } => Some(*repair),
                _ => None,
            })
            .expect("a copy");
        let failed = Reply::Range(Box::new(RangeReply {
            call: copy.call,
            result: Err(RangeError::Corrupt(copy.call.range)),
        }));
        coordinator.on_reply(at(4), failed, &mut out);
        // The pause of the copy runs out while nobody is known to hold
        // the stretch. Nothing can be done for it, and nothing may stay
        // due in the past: a host would be called back without a pause.
        out.clear();
        coordinator.on_timeout(at(504), &mut out);
        assert!(
            coordinator.next_deadline().is_none_or(|due| due > at(504)),
            "{:?}",
            coordinator.next_deadline()
        );
    }

    // The answer of a holder that lacks all of what `call` asked.
    fn lacks(call: RangeCall) -> Reply {
        Reply::Range(Box::new(RangeReply {
            call,
            result: Err(RangeError::Unavailable(call.range)),
        }))
    }

    #[test]
    fn holders_that_lacked_a_stretch_nobody_holds_are_asked_again_after_a_pause() {
        let view = handoff(3, Phase::Decided, 23, |epoch| {
            on_record((1..=3).map(|node| answer(node, false, 38)).collect())(epoch);
            decided(40, Vec::new(), 38)(epoch);
            epoch.durable = vec![offset(40); 3];
        });
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        // All three lack the stretch. There is nobody to copy from and
        // no loss is inferred. Nothing is due at once or in the past.
        for call in verifications(&out) {
            coordinator.on_reply(at(1), lacks(call), &mut out);
        }
        // What each holds is on record already, and it says the same again.
        assert_eq!(seals(&out).len(), 3);
        for node in 1..=3 {
            let again = Reply::Sealed(answer(node, false, 38));
            coordinator.on_reply(at(1), again, &mut out);
        }
        assert!(proposals(&out).is_empty(), "{out:?}");
        out.clear();
        coordinator.on_timeout(at(2), &mut out);
        assert!(out.is_empty(), "{out:?}");
        assert_eq!(coordinator.next_deadline(), Some(at(5_001)));
        // After a pause each is asked what it holds now, and as long as
        // they lack it the same follows, a pause later.
        coordinator.on_timeout(at(5_001), &mut out);
        let again = verifications(&out);
        assert_eq!(again.len(), 3, "{out:?}");
        for call in &again {
            coordinator.on_reply(at(5_002), lacks(*call), &mut out);
        }
        assert_eq!(coordinator.next_deadline(), Some(at(10_002)));
        // Another node coordinates too, and has had all three copy the
        // stretch from a member that is gone since. Nothing tells this
        // one, which is why it asks: now they hold it.
        out.clear();
        coordinator.on_timeout(at(10_002), &mut out);
        let later = verifications(&out);
        assert_eq!(later.len(), 3, "{out:?}");
        out.clear();
        for call in &later {
            coordinator.on_reply(at(10_003), verified(*call, 23), &mut out);
        }
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
        assert_eq!(
            coordinator.next_deadline().map(|due| due > at(10_003)),
            Some(true)
        );
    }

    // Three members are asked about the stretch after offset 38. The
    // first holds it and the third is told to copy it from there. The
    // second has yet to answer.
    // Then more of the epoch is proven, and what is left to verify is
    // the stretch after offset 39: every call is made anew for it.
    fn narrowed_with_a_copy_out() -> (Coordinator, RangeCall, Vec<RangeCall>) {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        out.clear();
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(3), lacks(calls[2]), &mut out);
        let Some(Output::Send {
            request: Request::Repair(copy),
            ..
        }) = out.last()
        else {
            panic!("expected a copy, got {out:?}");
        };
        let copy = *copy;
        assert_eq!(copy.source, calls[0].to);
        let narrowed = handoff(3, Phase::Decided, 24, decided(40, Vec::new(), 39));
        out.clear();
        coordinator.on_view(at(10), narrowed, &mut out);
        let fresh = verifications(&out);
        assert_eq!(fresh.len(), 3, "{out:?}");
        assert!(fresh.iter().all(|call| call.range != calls[0].range));
        (coordinator, copy.call, fresh)
    }

    #[test]
    fn a_copy_for_a_stretch_that_changed_can_still_say_its_source_was_bad() {
        let (mut coordinator, copy, fresh) = narrowed_with_a_copy_out();
        let mut out = Vec::new();
        // The first two verify what is left of the stretch.
        coordinator.on_reply(at(11), verified(fresh[0], 23), &mut out);
        coordinator.on_reply(at(12), verified(fresh[1], 23), &mut out);
        // The copy answers only now: its source, the first member, did
        // not hold intact what it had said. That is about offsets the
        // first member has just been counted for, and it is asked anew.
        out.clear();
        coordinator.on_reply(at(13), damaged(copy), &mut out);
        let [again] = verifications(&out)[..] else {
            panic!("expected the first member to be asked anew, got {out:?}");
        };
        assert_eq!(again.to, fresh[0].to);
        // The damage may as well have been in the store of the member
        // that copied. Its call was made before the report: when it says
        // that it holds what is left, that does not count, and it is
        // asked once more.
        out.clear();
        coordinator.on_reply(at(14), verified(fresh[2], 23), &mut out);
        let [third] = verifications(&out)[..] else {
            panic!("expected the third member to be asked anew, got {out:?}");
        };
        assert_eq!(third.to, fresh[2].to);
        coordinator.on_reply(at(15), verified(third, 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        coordinator.on_reply(at(16), verified(again, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn a_call_that_is_out_when_its_holder_is_doubted_does_not_count() {
        let (mut coordinator, copy, fresh) = narrowed_with_a_copy_out();
        let mut out = Vec::new();
        // The copy reports its source bad while the source's new call is
        // still out. Whether that call looked before or after the damage
        // nobody can tell: its answer proves nothing, and the first
        // member is asked once more as soon as it has answered.
        coordinator.on_reply(at(11), damaged(copy), &mut out);
        assert!(verifications(&out).is_empty(), "{out:?}");
        coordinator.on_reply(at(12), verified(fresh[0], 23), &mut out);
        let [again] = verifications(&out)[..] else {
            panic!("expected the first member to be asked anew, got {out:?}");
        };
        assert_eq!(again.to, fresh[0].to);
        out.clear();
        coordinator.on_reply(at(13), verified(fresh[1], 23), &mut out);
        coordinator.on_reply(at(14), verified(fresh[2], 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        // The same holds for the member that copied.
        let [third] = verifications(&out)[..] else {
            panic!("expected the third member to be asked anew, got {out:?}");
        };
        coordinator.on_reply(at(15), verified(again, 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        coordinator.on_reply(at(16), verified(third, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(matches!(&commands[..], [Command::Recovered { .. }]));
    }

    #[test]
    fn calls_given_up_on_together_are_not_forgotten_together() {
        // Every second offset is lost: two hundred and one stretches of
        // one record each, and a call to each of three members for each.
        let losses: Vec<LossRange> = (1..=200)
            .map(|n| {
                let lost = OffsetRange::new(offset(2 * n), offset(2 * n)).expect("range");
                LossRange::bounded(lost)
            })
            .collect();
        let view = handoff(3, Phase::Decided, 23, |epoch| {
            decided(401, losses, 0)(epoch);
            epoch.stopped = true;
        });
        let key = view.shards[0].epochs[0].key;
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        assert_eq!(verifications(&out).len(), 603, "{}", out.len());
        // None is answered in time. All are given up on at once, and
        // every one of them is still known when its answer comes.
        coordinator.on_timeout(at(10_500), &mut out);
        assert_eq!(coordinator.recoveries[&key].retired.len(), 603);
    }

    #[test]
    fn calls_given_up_on_are_remembered_up_to_a_bound() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let key = view.shards[0].epochs[0].key;
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[1], 23), &mut out);
        // The third member lacks the stretch and never answers a copy.
        // Each time one is given up on it says again that it lacks it,
        // and the source of that copy, asked anew, that it holds it.
        let mut now = 3;
        let mut asked = calls[2];
        let mut given_up = Vec::new();
        for _ in 0..RETIRED + 6 {
            out.clear();
            coordinator.on_reply(at(now), lacks(asked), &mut out);
            let [copy] = repairs(&out)[..] else {
                panic!("expected a copy, got {out:?}");
            };
            given_up.push(copy);
            // The source is asked at once, and the third member after a
            // while, once this goes on for long.
            asked = loop {
                let due = coordinator.next_deadline().expect("the copy");
                now = due.as_nanos().div_ceil(1_000_000);
                out.clear();
                coordinator.on_timeout(at(now), &mut out);
                let again = asked_of(&out);
                if let Some(source) = again.get(&copy.source.node.0) {
                    coordinator.on_reply(at(now), verified(*source, 23), &mut out);
                }
                if let Some(third) = again.get(&3) {
                    break *third;
                }
            };
        }
        assert_eq!(coordinator.recoveries[&key].retired.len(), RETIRED);
        // The oldest is forgotten. When it reports a bad source, nobody
        // knows any more which it had named: both that hold the stretch
        // are asked anew.
        out.clear();
        coordinator.on_reply(at(now + 1), damaged(given_up[0].call), &mut out);
        let doubted = verifications(&out);
        let asked_of: Vec<u64> = doubted.iter().map(|call| call.to.node.0).collect();
        assert_eq!(asked_of, [1, 2], "{out:?}");
        for call in &doubted {
            coordinator.on_reply(at(now + 2), verified(*call, 23), &mut out);
        }
        // The last one is remembered, and only its source is doubted.
        let last = given_up.last().expect("copies");
        out.clear();
        coordinator.on_reply(at(now + 3), damaged(last.call), &mut out);
        let [doubted] = verifications(&out)[..] else {
            panic!("expected one member to be asked anew, got {out:?}");
        };
        assert_eq!(doubted.to, last.source);
        // An answer uses up what was remembered of its call.
        assert_eq!(coordinator.recoveries[&key].retired.len(), RETIRED - 1);
    }

    #[test]
    fn a_later_boot_of_a_holder_is_asked_what_it_holds_not_told_to_copy() {
        let decided_view = |boot| {
            with_nodes(
                handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38)),
                &[
                    (1, node_view(true, 5)),
                    (2, node_view(true, 6)),
                    (3, node_view(true, boot)),
                ],
            )
        };
        let view = decided_view(7);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        out.clear();
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        let lacks = Reply::Range(Box::new(RangeReply {
            call: calls[2],
            result: Err(RangeError::Unavailable(calls[2].range)),
        }));
        coordinator.on_reply(at(2), lacks, &mut out);
        // The copy is on its way when the third member's node restarts.
        // What was known of its earlier boot says nothing of the new one,
        // which may well hold the copy: it is asked, not told to copy.
        out.clear();
        coordinator.on_view(at(3), decided_view(50), &mut out);
        let to_third: Vec<&Output> = out
            .iter()
            .filter(|output| matches!(output, Output::Send { to, .. } if *to == NodeId(3)))
            .collect();
        let [
            Output::Send {
                request: Request::Verify(asked),
                ..
            },
        ] = to_third[..]
        else {
            panic!("expected one verification of the third member, got {out:?}");
        };
        assert_eq!(asked.to, incarnation(3, 50));
    }

    #[test]
    fn a_member_that_lacks_a_stretch_copies_it_from_one_that_holds_it() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        let lacks = |call: RangeCall| {
            Reply::Range(Box::new(RangeReply {
                call,
                result: Err(RangeError::Unavailable(call.range)),
            }))
        };
        // The third member lost the stretch. Nobody is known to hold it
        // yet, so there is nobody to copy from.
        out.clear();
        coordinator.on_reply(at(1), lacks(calls[2]), &mut out);
        assert!(out.is_empty(), "{out:?}");
        // The first member holds it: the third is told to copy it from
        // there, under the same decision.
        coordinator.on_reply(at(2), verified(calls[0], 23), &mut out);
        let [
            Output::Send {
                to,
                request: Request::Repair(repair),
            },
        ] = &out[..]
        else {
            panic!("expected one copy, got {out:?}");
        };
        assert_eq!(*to, NodeId(3));
        assert_eq!(repair.source, calls[0].to);
        assert_eq!(
            (repair.call.to, repair.call.range, repair.call.decision),
            (calls[2].to, calls[2].range, calls[2].decision)
        );
        assert_eq!(repair.call.timeout_ms, 60_000);
        // With the copy made and the second member's word, three hold it.
        let copy = repair.call;
        out.clear();
        coordinator.on_reply(at(3), verified(calls[1], 23), &mut out);
        assert!(proposals(&out).is_empty());
        coordinator.on_reply(at(4), verified(copy, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        let [Command::Recovered { receipts, .. }] = &commands[..] else {
            panic!("expected Recovered, got {commands:?}");
        };
        assert_eq!(receipts.len(), 3);
    }

    #[test]
    fn a_copy_that_fails_is_asked_for_again_once_its_source_has_answered() {
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        out.clear();
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(2), lacks(calls[2]), &mut out);
        let [first] = repairs(&out)[..] else {
            panic!("expected one copy, got {out:?}");
        };
        // The third member could not get an answer from its source in
        // time. What the source would have said nobody knows: it is
        // asked anew, and no copy is asked of anybody meanwhile.
        let failed = Reply::Range(Box::new(RangeReply {
            call: first.call,
            result: Err(RangeError::Unfinished),
        }));
        out.clear();
        coordinator.on_reply(at(3), failed, &mut out);
        let [source] = verifications(&out)[..] else {
            panic!("expected the source to be asked anew, got {out:?}");
        };
        assert_eq!(source.to, first.source);
        out.clear();
        coordinator.on_timeout(at(503), &mut out);
        assert!(repairs(&out).is_empty(), "{out:?}");
        // The source holds the stretch, and the copy is asked for again.
        coordinator.on_reply(at(504), verified(source, 23), &mut out);
        let [again] = repairs(&out)[..] else {
            panic!("expected the copy again, got {out:?}");
        };
        assert_ne!(again.call.id, first.call.id);
        assert_eq!(
            (again.call.range, again.source),
            (first.call.range, first.source)
        );
    }

    #[test]
    fn a_stretch_is_cut_only_inside_of_it() {
        let range = |a, b| OffsetRange::new(offset(a), offset(b)).expect("a range");
        let cuts = BTreeSet::from([1, 3, 6, 9]);
        // A loss can leave a record between two others alone.
        assert_eq!(pieces(&[range(3, 3)], &cuts), [range(3, 3)]);
        assert_eq!(pieces(&[range(4, 4)], &cuts), [range(4, 4)]);
        assert_eq!(
            pieces(&[range(1, 4), range(6, 6), range(8, 9)], &cuts),
            [
                range(1, 2),
                range(3, 4),
                range(6, 6),
                range(8, 8),
                range(9, 9)
            ]
        );
        assert_eq!(pieces(&[range(1, 9)], &BTreeSet::new()), [range(1, 9)]);
    }

    #[test]
    fn a_holder_that_verified_in_pieces_holds_the_whole() {
        let piece = |node, first, last| RepairReceipt {
            key: key(0, 1),
            decided_at: Slot(23),
            holder: incarnation(node, 4 + node),
            ranges: vec![OffsetRange::new(offset(first), offset(last)).expect("range")],
        };
        let stretch = OffsetRange::new(offset(11), offset(40)).expect("range");
        let receipts = [
            piece(1, 21, 40),
            piece(1, 11, 20),
            piece(2, 11, 19),
            piece(2, 21, 40),
        ];
        assert!(holds(&receipts, NodeId(1), &stretch));
        // Offset 20 is missing from the second holder's pieces.
        assert!(!holds(&receipts, NodeId(2), &stretch));
        assert!(!holds(&receipts, NodeId(3), &stretch));
    }

    #[test]
    fn only_the_node_that_acts_for_the_shard_coordinates() {
        // Another node runs the current epoch.
        let mut old = epoch_view(1, old_sequencer(), &old_replicas(1), 8, Phase::Closing);
        old.superseded = Some(Slot(9));
        let new = epoch_view(
            2,
            incarnation(2, 30),
            &[incarnation(2, 30)],
            21,
            Phase::Open,
        );
        let other = view(22, vec![old.clone(), new]);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&other));
        let mut out = Vec::new();
        coordinator.on_view(at(0), other, &mut out);
        assert!(out.is_empty());

        // No current epoch: the leading voter acts.
        let orphan = view(22, vec![old]);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&orphan));
        coordinator.on_view(at(0), Arc::clone(&orphan), &mut out);
        assert!(out.is_empty());
        coordinator.set_leads(true);
        coordinator.on_timeout(at(1), &mut out);
        assert_eq!(seals(&out), [(1, 9)]);
    }

    // Epoch 1 with three members, superseded and not moving since the
    // registry time 1,000. Node 2 runs the current epoch, with itself as
    // its only member. All three nodes are up, at registry time `time`.
    fn stuck(time: u64, edit: impl FnOnce(&mut RegistryView)) -> Arc<RegistryView> {
        let mut old = epoch_view(1, old_sequencer(), &old_replicas(3), 8, Phase::Closing);
        old.superseded = Some(Slot(9));
        old.last_transition_ms = 1_000;
        let new = epoch_view(
            2,
            incarnation(2, 30),
            &[incarnation(2, 30)],
            31,
            Phase::Open,
        );
        // The node table holds the boots the epochs name: node 2 has
        // booted again since it was a member of the first, at slot 30,
        // and this node at slot 20.
        let mut made = (*view(32, vec![old, new])).clone();
        for (node, boot) in [(1, 20), (2, 30), (3, 7)] {
            made = (*crate::model::with_node(&made, node, boot)).clone();
        }
        made.time_ms = time;
        edit(&mut made);
        Arc::new(made)
    }

    // The place of node 1 among those that may step in for epoch 1 of
    // `stuck`, counted from one. Node 2 runs the current epoch and acts
    // already, so nodes 1 and 3 have their turns by their rank.
    fn my_turn() -> u64 {
        let rank = |node| takeover_rank(key(0, 1), NodeId(node));
        if rank(1) > rank(3) { 1 } else { 2 }
    }

    #[test]
    fn another_node_steps_in_when_an_epoch_does_not_move() {
        let step = Settings::default().recovery_takeover_timeout_ms;
        let due = 1_000 + my_turn() * step;
        // Node 1 does not act for the shard: node 2 sequences it. Until
        // its turn has come it does nothing.
        let early = stuck(due - 1, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&early));
        let mut out = Vec::new();
        coordinator.on_view(at(0), early, &mut out);
        assert!(out.is_empty(), "{out:?}");
        // Registry time reaches its turn and the epoch has not moved: it
        // has the members fenced, as the node that acts would.
        coordinator.on_view(at(1), stuck(due, |_| {}), &mut out);
        assert_eq!(seals(&out), [(1, 9), (2, 9), (3, 9)]);
        // The epoch moves, by whoever got there. The wait starts again
        // from that transition, and this node stands back.
        out.clear();
        let moved = stuck(due + 5, |view| {
            let mut shard = (*view.shards[0]).clone();
            let mut old = (*shard.epochs[0]).clone();
            old.phase = Phase::Fenced;
            old.last_transition_ms = due + 5;
            shard.epochs[0] = Arc::new(old);
            view.shards = vec![Arc::new(shard)];
        });
        coordinator.on_view(at(20_000), moved, &mut out);
        assert!(out.is_empty(), "{out:?}");
        assert_eq!(coordinator.next_deadline(), None);
    }

    #[test]
    fn a_node_that_stepped_in_goes_on_after_its_own_steps() {
        let step = Settings::default().recovery_takeover_timeout_ms;
        let due = 1_000 + my_turn() * step;
        let stands = |phase, moved: u64, edit: fn(&mut EpochView)| {
            stuck(moved, |view| {
                let mut shard = (*view.shards[0]).clone();
                let mut old = (*shard.epochs[0]).clone();
                old.phase = phase;
                old.last_transition_ms = moved;
                edit(&mut old);
                shard.epochs[0] = Arc::new(old);
                view.shards = vec![Arc::new(shard)];
            })
        };
        let mut coordinator = Coordinator::new(me(), stuck(due - 1, |_| {}));
        let mut out = Vec::new();
        coordinator.on_view(at(0), stuck(due, |_| {}), &mut out);
        assert_eq!(seals(&out).len(), 3);
        // A dirty answer: it has the fence put on record, and that is the
        // epoch's last transition for now. It was this node's doing, and
        // it does not wait for its turn to come round once more.
        out.clear();
        coordinator.on_reply(at(1), Reply::Sealed(answer(1, false, 50)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Fenced { .. }]),
            "{commands:?}"
        );
        let fenced = |epoch: &mut EpochView| on_record(vec![answer(1, false, 50)])(epoch);
        coordinator.on_view(at(2), stands(Phase::Fenced, due + 5, fenced), &mut out);
        out.clear();
        coordinator.on_reply(at(3), Reply::Sealed(answer(3, true, 50)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Decided { .. }]),
            "{commands:?}"
        );
        // The end is fixed, and it goes on to have it verified.
        out.clear();
        let ended = |epoch: &mut EpochView| decided(50, Vec::new(), 40)(epoch);
        coordinator.on_view(at(4), stands(Phase::Decided, due + 9, ended), &mut out);
        assert!(!verifications(&out).is_empty(), "{out:?}");
        // Somebody else moves the epoch on: then it stands back.
        out.clear();
        coordinator.on_view(at(5), stands(Phase::Decided, due + 20, ended), &mut out);
        coordinator.on_timeout(at(60_000), &mut out);
        assert!(out.is_empty(), "{out:?}");
        assert_eq!(coordinator.next_deadline(), None);
    }

    #[test]
    fn a_node_that_is_known_to_be_away_has_no_turn() {
        let step = Settings::default().recovery_takeover_timeout_ms;
        // Node 3 is down. Whatever its rank, node 1 does not wait for it:
        // the first turn is its own.
        let due = 1_000 + step;
        let down = |view: &mut RegistryView| {
            let mut nodes = (*view.nodes).clone();
            nodes.get_mut(&NodeId(3)).expect("node 3").up = false;
            view.nodes = Arc::new(nodes);
        };
        let mut out = Vec::new();
        let early = stuck(due - 1, down);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&early));
        coordinator.on_view(at(0), early, &mut out);
        assert!(out.is_empty(), "{out:?}");
        coordinator.on_view(at(1), stuck(due, down), &mut out);
        assert_eq!(seals(&out).len(), 3);
    }

    #[test]
    fn a_shard_without_a_sequencer_recovers_though_nobody_leads() {
        // Epoch 1 is superseded with no epoch after it, and this node's
        // voter does not lead, nor does any other.
        let mut old = epoch_view(1, old_sequencer(), &old_replicas(1), 8, Phase::Closing);
        old.superseded = Some(Slot(9));
        old.last_transition_ms = 1_000;
        let step = Settings::default().recovery_takeover_timeout_ms;
        let orphan = |time: u64| {
            let mut made = (*crate::model::with_node(&view(22, vec![old.clone()]), 1, 20)).clone();
            made.time_ms = time;
            Arc::new(made)
        };
        let mut out = Vec::new();
        let mut coordinator = Coordinator::new(me(), orphan(1_000));
        coordinator.on_view(at(0), orphan(1_000 + step - 1), &mut out);
        assert!(out.is_empty(), "{out:?}");
        // It is the epoch's only member and the only voter, so its turn
        // is the first.
        coordinator.on_view(at(1), orphan(1_000 + step), &mut out);
        assert_eq!(seals(&out), [(1, 9)]);
    }

    #[test]
    fn a_stop_is_attested_only_for_an_earlier_boot_of_the_same_node() {
        let stop = |sequencer| Stop {
            key: key(0, 1),
            sequencer,
            required_slot: Slot(9),
        };
        assert!(exited(me(), &stop(incarnation(1, 5))).is_some());
        let before = |slot| Incarnation {
            generation: GenerationId([9; 16]),
            ..incarnation(1, slot)
        };
        assert!(exited(me(), &stop(before(5))).is_some(), "a generation ago");
        assert!(exited(me(), &stop(before(21))).is_none());
        assert!(
            exited(me(), &stop(me())).is_none(),
            "the running boot must answer itself"
        );
        assert!(exited(me(), &stop(incarnation(1, 21))).is_none());
        assert!(exited(me(), &stop(incarnation(2, 5))).is_none());
    }

    #[test]
    fn a_sequencer_that_never_began_has_committed_nothing() {
        let stop = |sequencer| Stop {
            key: key(0, 1),
            sequencer,
            required_slot: Slot(9),
        };
        let known = |applied, superseded: Option<u64>, recovered: Option<u64>| {
            let mut epoch = epoch_view(1, me(), &old_replicas(3), 8, Phase::Open);
            epoch.superseded = superseded.map(Slot);
            epoch.recovered = recovered.map(Slot);
            view(applied, vec![epoch])
        };
        let answer = |view: &RegistryView| absent(me(), view, &stop(me()));
        let (key, sequencer) = (key(0, 1), me());
        // The node may yet learn that it has the epoch.
        let behind = Reply::StopBehind {
            key,
            sequencer,
            applied: Slot(8),
        };
        assert_eq!(answer(&known(8, None, None)), Some(behind));
        assert_eq!(answer(&known(9, None, None)), None);
        let committed = Offset::ZERO;
        let stopped = Reply::Stopped {
            key,
            sequencer,
            committed,
        };
        assert_eq!(answer(&known(9, Some(9), None)), Some(stopped));
        // One that did begin is gone with its epoch.
        assert_eq!(answer(&known(12, Some(9), Some(11))), None);
        assert_eq!(answer(&view(12, Vec::new())), None);
        // For an earlier boot it says what it always did, and for others
        // nothing.
        let over = known(9, Some(9), None);
        let earlier = stop(incarnation(1, 5));
        assert_eq!(absent(me(), &over, &earlier), exited(me(), &earlier));
        assert_eq!(absent(me(), &over, &stop(incarnation(2, 5))), None);
    }

    #[test]
    fn the_stop_is_recorded_without_waiting_for_the_copies() {
        let loss = LossRange::unknown_tail(offset(41)).expect("tail");
        let view = handoff(1, Phase::Decided, 23, decided(40, vec![loss], 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        out.clear();
        let stop = Stop {
            key: key(0, 1),
            sequencer: old_sequencer(),
            required_slot: Slot(9),
        };
        coordinator.on_reply(at(1), exited(me(), &stop).expect("earlier boot"), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::StopSequencer { .. }]),
            "{commands:?}"
        );
    }

    #[test]
    fn an_attestation_by_a_boot_that_was_superseded_is_dropped_and_asked_for_again() {
        let loss = LossRange::unknown_tail(offset(41)).expect("tail");
        // The node of the old sequencer is on boot 30 by now.
        let build = |applied| {
            with_nodes(
                handoff(1, Phase::Decided, applied, decided(40, vec![loss], 40)),
                &[(1, node_view(true, 30))],
            )
        };
        let mut coordinator = Coordinator::new(me(), build(23));
        let mut out = Vec::new();
        coordinator.on_view(at(0), build(23), &mut out);
        out.clear();
        // Boot 20 attests, but it is no longer the node's current boot.
        let stale = Reply::Exited {
            key: key(0, 1),
            sequencer: old_sequencer(),
            attested_by: incarnation(1, 20),
        };
        coordinator.on_reply(at(600), stale, &mut out);
        assert!(proposals(&out).is_empty());
        let stops = out
            .iter()
            .filter(|o| {
                matches!(
                    o,
                    Output::Send {
                        request: Request::Stop(_),
                        ..
                    }
                )
            })
            .count();
        assert_eq!(stops, 1, "the stop is asked for again: {out:?}");
        // The current boot attests: that one is used.
        out.clear();
        let fresh = Reply::Exited {
            key: key(0, 1),
            sequencer: old_sequencer(),
            attested_by: incarnation(1, 30),
        };
        coordinator.on_reply(at(601), fresh, &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        let [
            Command::StopSequencer { evidence, .. },
            Command::Recovered { .. },
        ] = &commands[..]
        else {
            panic!("expected StopSequencer and Recovered, got {commands:?}");
        };
        assert_eq!(
            *evidence,
            StopEvidence::ProcessExited {
                attested_by: incarnation(1, 30)
            }
        );
    }

    #[test]
    fn a_failed_verification_is_asked_again_after_a_pause() {
        let view = booted(handoff(1, Phase::Decided, 23, decided(40, Vec::new(), 38)));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let [call] = verifications(&out)[..] else {
            panic!("expected one verification, got {out:?}");
        };
        // The store was busy.
        let busy = Reply::Range(Box::new(RangeReply {
            call,
            result: Err(RangeError::Busy),
        }));
        coordinator.on_reply(at(5), busy, &mut out);
        assert_eq!(coordinator.next_deadline(), Some(at(505)));
        out.clear();
        coordinator.on_timeout(at(504), &mut out);
        assert!(out.is_empty());
        coordinator.on_timeout(at(505), &mut out);
        let [again] = verifications(&out)[..] else {
            panic!("expected one verification, got {out:?}");
        };
        assert_eq!((again.to, again.range), (call.to, call.range));
        // An answer that never comes is given up on after the time the
        // holder was allowed, and asked for anew.
        assert_eq!(coordinator.next_deadline(), Some(at(505 + 10_000 + 500)));
        out.clear();
        coordinator.on_timeout(at(11_004), &mut out);
        assert!(out.is_empty());
        coordinator.on_timeout(at(11_005), &mut out);
        assert_eq!(verifications(&out).len(), 1);
    }

    #[test]
    fn a_fenced_epoch_with_silent_members_leaves_only_the_next_ask_due() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        coordinator.on_reply(at(10), Reply::Sealed(answer(2, false, 50)), &mut out);
        // The fence is recorded; the other two members stay silent.
        let fenced = handoff(3, Phase::Fenced, 23, on_record(vec![answer(2, false, 50)]));
        coordinator.on_view(at(20), fenced, &mut out);
        out.clear();
        coordinator.on_timeout(at(10_000), &mut out);
        assert!(proposals(&out).is_empty());
        assert_eq!(seals(&out), [(1, 9), (3, 9)]);
        // Nothing but the next round of asking is due.
        assert_eq!(coordinator.next_deadline(), Some(at(10_500)));
    }

    // What the registry has on record of the members that gave `answers`,
    // as the view of their epoch shows it: merged as apply merges them,
    // with the commit and the durable offsets that they carried.
    fn on_record(answers: Vec<SealAnswer>) -> impl FnOnce(&mut EpochView) {
        move |epoch| {
            let mut members = vec![MemberEvidence::default(); epoch.replicas.len()];
            for answer in answers {
                let at = epoch
                    .replicas
                    .iter()
                    .position(|member| *member == answer.fence.member)
                    .expect("a member");
                members[at] = members[at]
                    .merged(epoch.floor, epoch.durable[at], &answer)
                    .expect("no contradiction");
                if let Some(tail) = &answer.tail {
                    epoch.durable[at] = epoch.durable[at].max(tail.tail);
                    epoch.committed_prefix = epoch.committed_prefix.max(tail.committed);
                }
            }
            epoch.evidence = Arc::new(EpochEvidence {
                members,
                ..EpochEvidence::default()
            });
        }
    }

    // The same from the next boot of the member.
    fn booted_again(mut answer: SealAnswer) -> SealAnswer {
        answer.fence.answered_by.boot_slot.0 += 1;
        answer
    }

    #[test]
    fn an_answer_that_comes_while_the_epoch_is_fenced_is_put_on_record() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        coordinator.on_reply(at(10), Reply::Sealed(answer(2, false, 50)), &mut out);
        let fenced = handoff(3, Phase::Fenced, 23, on_record(vec![answer(2, false, 50)]));
        coordinator.on_view(at(20), fenced, &mut out);
        out.clear();
        // A second member answers, dirty too. With the third silent there
        // is no end yet, but the registry is told what the second holds:
        // an operator who ends the epoch by force goes by that record.
        coordinator.on_reply(at(30), Reply::Sealed(answer(3, false, 40)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        let [Command::Fenced { answers, .. }] = &commands[..] else {
            panic!("expected Fenced, got {commands:?}");
        };
        let nodes: Vec<u64> = answers
            .iter()
            .map(|answer| answer.fence.member.node.0)
            .collect();
        assert_eq!(nodes, [2, 3]);
        // Once that is on record there is nothing more to say.
        let both = vec![answer(2, false, 50), answer(3, false, 40)];
        let fenced = handoff(3, Phase::Fenced, 24, on_record(both));
        out.clear();
        coordinator.on_view(at(40), fenced, &mut out);
        coordinator.on_timeout(at(10_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
    }

    #[test]
    fn a_tail_on_record_counts_towards_an_end_whoever_put_it_there() {
        // Two members answered a coordinator that is gone, dirty at 4 and
        // at 3, and the registry has both. They say nothing more.
        let recorded = vec![answer(1, false, 4), answer(2, false, 3)];
        let view = handoff(3, Phase::Fenced, 23, on_record(recorded));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        // The third answers this node. Every member has answered
        // somebody, so the end can be fixed, and is.
        out.clear();
        coordinator.on_reply(at(10), Reply::Sealed(answer(3, false, 2)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        let [Command::Decided { answers, .. }] = &commands[..] else {
            panic!("expected Decided, got {commands:?}");
        };
        assert_eq!(answers.len(), 1);

        // A node that takes over when all three are on record holds no
        // answer at all, and proposes the end on the record alone.
        let recorded = vec![
            answer(1, false, 4),
            answer(2, false, 3),
            answer(3, false, 2),
        ];
        let view = handoff(3, Phase::Fenced, 24, on_record(recorded));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Decided { answers, .. }] if answers.is_empty()),
            "{commands:?}"
        );
    }

    #[test]
    fn a_tail_that_is_shorter_than_the_one_on_record_is_put_there() {
        // The first member is on record with a dirty tail at 8. Its next
        // boot finds more damage and reports 4, while the others are
        // silent. The record would have an operator keep what is gone.
        let recorded = on_record(vec![answer(1, false, 8)]);
        let view = handoff(3, Phase::Fenced, 23, recorded);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        out.clear();
        let mut shorter = answer(1, false, 4);
        shorter.fence.answered_by = me();
        coordinator.on_reply(at(10), Reply::Sealed(shorter.clone()), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Fenced { answers, .. }] if *answers == [shorter.clone()]),
            "{commands:?}"
        );
        // The registry merges it: the first fence stays, and what was
        // taken back is on record as gone. That is all there is to say.
        let both = on_record(vec![answer(1, false, 8), shorter]);
        coordinator.on_view(at(20), handoff(3, Phase::Fenced, 24, both), &mut out);
        out.clear();
        for ms in [1_000, 2_000, 3_000] {
            coordinator.on_timeout(at(ms), &mut out);
        }
        assert!(proposals(&out).is_empty(), "{out:?}");
    }

    #[test]
    fn a_clean_answer_is_not_proposed_against_dirt_on_record() {
        // A later boot of the first member reported its tail dirty at 4,
        // and the registry has it. An answer of its earlier boot, clean
        // at 8, arrives late and is not taken.
        let dirty = || on_record(vec![booted_again(answer(1, false, 4))]);
        let view = handoff(3, Phase::Fenced, 23, dirty());
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        out.clear();
        coordinator.on_reply(at(10), Reply::Sealed(answer(1, true, 8)), &mut out);
        coordinator.on_timeout(at(1_000), &mut out);
        coordinator.on_timeout(at(2_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");

        // The other way round: the clean answer is held when the dirt
        // comes on record through somebody else. It is dropped then.
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        coordinator.on_reply(at(10), Reply::Sealed(answer(1, true, 8)), &mut out);
        coordinator.on_view(at(20), handoff(3, Phase::Fenced, 23, dirty()), &mut out);
        out.clear();
        coordinator.on_timeout(at(1_000), &mut out);
        coordinator.on_timeout(at(2_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
    }

    #[test]
    fn an_overruled_answer_does_not_keep_its_member_from_being_asked() {
        // The end is fixed, and nobody has the last two records. That the
        // first member lost its tail is on record.
        let known = |applied, answers: Vec<SealAnswer>| {
            handoff(3, Phase::Decided, applied, |epoch| {
                on_record(answers)(epoch);
                decided(40, Vec::new(), 38)(epoch);
                epoch.durable = vec![offset(40); 3];
            })
        };
        let record = || vec![answer(1, true, 40), booted_again(answer(1, false, 39))];
        let mut coordinator = Coordinator::new(me(), known(23, record()));
        let mut out = Vec::new();
        coordinator.on_view(at(0), known(23, record()), &mut out);
        for call in verifications(&out) {
            coordinator.on_reply(at(1), lacks(call), &mut out);
        }
        // What it said before that comes late.
        coordinator.on_reply(at(2), Reply::Sealed(answer(1, true, 40)), &mut out);
        out.clear();
        coordinator.on_timeout(at(600), &mut out);
        assert!(seals(&out).iter().any(|(node, _)| *node == 1), "{out:?}");
        // By now it has started once more, and lost another.
        let last = booted_again(booted_again(answer(1, false, 38)));
        coordinator.on_reply(at(601), Reply::Sealed(last.clone()), &mut out);
        let told = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&told[..], [Command::Fenced { answers, .. }] if *answers == [last.clone()]),
            "{told:?}"
        );
    }

    // Node 2 as the registry shows it once the boot it was assigned with
    // is banned: at that boot still and counted down, or at `boot`.
    fn second_banned(boot: Option<u64>) -> NodeView {
        NodeView {
            banned: vec![incarnation(2, 6)],
            ..node_view(boot.is_some(), boot.unwrap_or(6))
        }
    }

    #[test]
    fn a_member_that_is_behind_is_asked_again_as_soon_as_it_can_have_caught_up() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        coordinator.on_reply(at(5), Reply::Sealed(answer(1, true, 100)), &mut out);
        coordinator.on_reply(at(6), Reply::Sealed(answer(2, true, 100)), &mut out);
        // The third has yet to hear that the epoch is over.
        let behind = |node: u64| Reply::SealBehind {
            member: Member {
                key: key(0, 1),
                sequencer: old_sequencer(),
                replica: incarnation(node, 4 + node),
            },
            applied: Slot(8),
        };
        coordinator.on_reply(at(7), behind(3), &mut out);
        assert_eq!(coordinator.next_deadline(), Some(at(57)));
        out.clear();
        coordinator.on_timeout(at(56), &mut out);
        assert!(out.is_empty(), "{out:?}");
        coordinator.on_timeout(at(57), &mut out);
        assert_eq!(seals(&out), [(3, 9)], "it alone is asked");
        // It answers in time, and the epoch ends in one step.
        out.clear();
        coordinator.on_reply(at(58), Reply::Sealed(answer(3, true, 100)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::SealClean { .. }]),
            "{commands:?}"
        );
        // A node that is no member says nothing by it.
        out.clear();
        coordinator.on_reply(at(59), behind(7), &mut out);
        coordinator.on_timeout(at(120), &mut out);
        assert!(seals(&out).is_empty(), "{out:?}");
    }

    #[test]
    fn nobody_waits_for_a_member_that_was_taken_down_for_its_silence() {
        let view = with_nodes(
            handoff(3, Phase::Closing, 22, |_| {}),
            &[(3, node_view(false, 7))],
        );
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        out.clear();
        // The first fence is enough to put on record, before any tail.
        let fence = answer(1, true, 100).fence;
        coordinator.on_reply(at(10), Reply::Fenced(fence), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Fenced { .. }]),
            "{commands:?}"
        );
        // And the first clean tail is the end.
        out.clear();
        coordinator.on_reply(at(11), Reply::Sealed(answer(1, true, 100)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Decided { .. }]),
            "{commands:?}"
        );
    }

    // The members of epoch 1 at their boots, node 3 up or not, and nodes 4
    // to 6 beside them.
    fn with_others(applied: u64, third_up: bool) -> Arc<RegistryView> {
        let nodes: Vec<(u64, NodeView)> = (1..=6)
            .map(|node| (node, node_view(node != 3 || third_up, 4 + node)))
            .collect();
        with_nodes(
            handoff(3, Phase::Decided, applied, decided(40, Vec::new(), 38)),
            &nodes,
        )
    }

    fn asked_nodes(out: &[Output]) -> Vec<u64> {
        verifications(out)
            .iter()
            .map(|call| call.to.node.0)
            .collect()
    }

    #[test]
    fn a_spare_makes_the_copy_of_a_member_that_is_away() {
        let mut coordinator = Coordinator::new(me(), with_others(23, true));
        let mut out = Vec::new();
        coordinator.on_view(at(0), with_others(23, true), &mut out);
        assert_eq!(asked_nodes(&out), [1, 2, 3], "nobody is away");
        // The voters take node 3 down. It is still asked, for it may be
        // back, and one other node is asked beside it.
        out.clear();
        coordinator.on_view(at(1), with_others(24, false), &mut out);
        let calls = verifications(&out);
        assert_eq!(asked_nodes(&out), [4]);
        let spare = calls[0];
        // It has nothing yet, and copies from a member that was checked.
        let mut fresh = Coordinator::new(me(), with_others(24, false));
        out.clear();
        fresh.on_view(at(1), with_others(24, false), &mut out);
        let calls = verifications(&out);
        assert_eq!(
            asked_nodes(&out),
            [1, 2, 3, 4],
            "another node picks the same"
        );
        assert_eq!(calls[3].to, spare.to);
        fresh.on_reply(at(2), verified(calls[0], 23), &mut out);
        fresh.on_reply(at(3), verified(calls[1], 23), &mut out);
        out.clear();
        fresh.on_reply(at(4), lacks(calls[3]), &mut out);
        let [copy] = repairs(&out)[..] else {
            panic!("expected one copy, got {out:?}");
        };
        assert_eq!(copy.call.to, spare.to);
        assert!([1, 2].contains(&copy.source.node.0));
        // With three copies on three stores the epoch is recovered, and
        // the member that is away is not waited for.
        out.clear();
        fresh.on_reply(at(5), verified(copy.call, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        let [Command::Recovered { receipts, .. }] = &commands[..] else {
            panic!("expected Recovered, got {commands:?}");
        };
        let mut holders: Vec<u64> = receipts.iter().map(|r| r.holder.node.0).collect();
        holders.sort_unstable();
        assert_eq!(holders, [1, 2, 4]);
    }

    #[test]
    fn a_copy_that_a_spare_made_counts_also_when_the_member_is_back() {
        let mut coordinator = Coordinator::new(me(), with_others(23, false));
        let mut out = Vec::new();
        coordinator.on_view(at(0), with_others(23, false), &mut out);
        let calls = verifications(&out);
        assert_eq!(asked_nodes(&out), [1, 2, 3, 4]);
        coordinator.on_reply(at(1), verified(calls[3], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[0], 23), &mut out);
        out.clear();
        coordinator.on_view(at(3), with_others(24, true), &mut out);
        coordinator.on_reply(at(4), verified(calls[1], 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Recovered { .. }]),
            "{commands:?}"
        );
    }

    // `with_others`, with node 3 away and what `edit` makes of the nodes.
    fn others_with(
        applied: u64,
        edit: impl FnOnce(&mut BTreeMap<NodeId, NodeView>),
    ) -> Arc<RegistryView> {
        let mut view = (*with_others(applied, false)).clone();
        edit(Arc::make_mut(&mut view.nodes));
        Arc::new(view)
    }

    // Whose copies the last proposal puts on record, and what follows in it.
    fn told(out: &[Output]) -> Option<(Vec<u64>, Vec<Command>)> {
        let mut commands = proposals(out).pop()?.into_iter();
        let Some(Command::Repaired { key: of, receipts }) = commands.next() else {
            return None;
        };
        assert_eq!(of, key(0, 1));
        let holders = receipts.iter().map(|receipt| receipt.holder.node.0);
        Some((holders.collect(), commands.collect()))
    }

    // Node 4 has a copy at 1, made for node 3. Of the members one is
    // verified, and the other says nothing.
    fn copied() -> (Coordinator, Vec<RangeCall>) {
        let mut coordinator = Coordinator::new(me(), with_others(23, false));
        let mut out = Vec::new();
        coordinator.on_view(at(0), with_others(23, false), &mut out);
        let calls = verifications(&out);
        assert_eq!(asked_nodes(&out), [1, 2, 3, 4]);
        out.clear();
        coordinator.on_reply(at(1), verified(calls[3], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[0], 23), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        (coordinator, calls)
    }

    #[test]
    fn a_copy_goes_on_record_when_the_epoch_is_not_recovered_soon() {
        let (mut coordinator, _) = copied();
        let mut out = Vec::new();
        coordinator.on_timeout(at(1_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        assert_eq!(coordinator.next_deadline(), Some(at(1_001)));
        coordinator.on_timeout(at(1_001), &mut out);
        // That the member has it is on record already.
        assert_eq!(told(&out), Some((vec![4], Vec::new())));
        // It is said again for as long as it does not show, at a pace.
        out.clear();
        coordinator.on_timeout(at(1_500), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        assert_eq!(coordinator.next_deadline(), Some(at(2_001)));
        coordinator.on_timeout(at(2_001), &mut out);
        assert_eq!(told(&out), Some((vec![4], Vec::new())));
        out.clear();
        let mut shown = (*with_others(24, false)).clone();
        let mut shard = (*shown.shards[0]).clone();
        let mut old = (*shard.epochs[0]).clone();
        old.locations = vec![autobus_core::registry::Location {
            node: NodeId(4),
            range: OffsetRange::new(offset(1), offset(40)).expect("a range"),
        }];
        shard.epochs[0] = Arc::new(old);
        shown.shards = vec![Arc::new(shard)];
        coordinator.on_view(at(2_100), Arc::new(shown), &mut out);
        coordinator.on_timeout(at(9_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
    }

    #[test]
    fn a_copy_on_a_node_that_went_down_since_goes_on_record_too() {
        let down = |applied| {
            others_with(applied, |nodes| {
                nodes.get_mut(&NodeId(4)).expect("it is there").up = false;
            })
        };
        let (mut coordinator, calls) = copied();
        let mut out = Vec::new();
        coordinator.on_view(at(100), down(24), &mut out);
        assert_eq!(asked_nodes(&out), [5], "another one makes it now");
        let fifth = verifications(&out)[0];
        out.clear();
        coordinator.on_timeout(at(1_001), &mut out);
        assert_eq!(told(&out), Some((vec![4], Vec::new())));

        // The others can be done before that. The copy counts for nothing
        // then, and goes on record while it still can.
        let (mut coordinator, _) = copied();
        coordinator.on_view(at(100), down(24), &mut Vec::new());
        coordinator.on_reply(at(101), verified(calls[1], 23), &mut Vec::new());
        out.clear();
        coordinator.on_reply(at(102), verified(fifth, 23), &mut out);
        let (holders, rest) = told(&out).expect("it is told");
        assert_eq!(holders, [4]);
        let [Command::Recovered { receipts, .. }] = &rest[..] else {
            panic!("expected Recovered, got {rest:?}");
        };
        let mut holders: Vec<u64> = receipts.iter().map(|r| r.holder.node.0).collect();
        holders.sort_unstable();
        assert_eq!(holders, [1, 2, 5]);
    }

    #[test]
    fn a_copy_that_the_registry_would_not_take_is_not_told() {
        // Its node has booted again, or is blocked.
        let again: fn(&mut NodeView) = |node| node.boot = Some(Slot(30));
        let blocked: fn(&mut NodeView) = |node| node.state = NodeState::Blocked;
        for change in [again, blocked] {
            let (mut coordinator, _) = copied();
            let view = others_with(24, |nodes| {
                change(nodes.get_mut(&NodeId(4)).expect("it is there"));
            });
            let mut out = Vec::new();
            coordinator.on_view(at(100), view, &mut out);
            coordinator.on_timeout(at(1_001), &mut out);
            assert!(proposals(&out).is_empty(), "{out:?}");
        }
        // The node says that the copy is gone.
        let (mut coordinator, calls) = copied();
        let mut out = Vec::new();
        coordinator.on_reply(at(100), lacks(calls[3]), &mut out);
        coordinator.on_timeout(at(1_001), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
    }

    #[test]
    fn a_stretch_that_every_member_lost_is_looked_for_at_the_other_nodes() {
        // All members are up, so nobody makes a copy in their place.
        let view = || with_others(23, true);
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let calls = verifications(&out);
        assert_eq!(asked_nodes(&out), [1, 2, 3]);
        // Two have lost the stretch. The third may still have it.
        coordinator.on_reply(at(1), lacks(calls[0]), &mut out);
        out.clear();
        coordinator.on_reply(at(2), lacks(calls[1]), &mut out);
        assert!(verifications(&out).is_empty(), "{out:?}");
        // It has not. Before anybody gives the stretch up every other
        // node is asked: one of them made a copy, for a coordinator that
        // is gone.
        coordinator.on_reply(at(3), lacks(calls[2]), &mut out);
        assert_eq!(asked_nodes(&out), [4, 5, 6]);
        let calls = verifications(&out);
        coordinator.on_reply(at(4), lacks(calls[0]), &mut out);
        out.clear();
        coordinator.on_reply(at(5), verified(calls[1], 23), &mut out);
        // The members copy it from there.
        let copies = copies(&out);
        assert_eq!(copies, [(1, 5), (2, 5), (3, 5)], "nobody else makes one");
        for copy in repairs(&out).into_iter().take(2) {
            coordinator.on_reply(at(6), verified(copy.call, 23), &mut out);
        }
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Recovered { .. }]),
            "{commands:?}"
        );
    }

    #[test]
    fn a_member_that_lost_a_record_after_the_end_was_fixed_says_so_on_record() {
        // The end is that of a clean member. It booted since, and nobody
        // has the last two records any more.
        let known = |answers: Vec<SealAnswer>| {
            handoff(3, Phase::Decided, 23, |epoch| {
                on_record(answers)(epoch);
                decided(40, Vec::new(), 38)(epoch);
                epoch.durable = vec![offset(40); 3];
            })
        };
        let first = vec![answer(1, true, 40)];
        let view = known(first.clone());
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        assert!(seals(&out).is_empty(), "nothing is missing yet");
        for call in verifications(&out) {
            coordinator.on_reply(at(1), lacks(call), &mut out);
        }
        // Now all of them are asked, and what is new goes on record.
        let asked: Vec<u64> = seals(&out).iter().map(|(node, _)| *node).collect();
        assert_eq!(asked, [1, 2, 3]);
        out.clear();
        let shorter = booted_again(answer(1, false, 38));
        coordinator.on_reply(at(2), Reply::Sealed(shorter.clone()), &mut out);
        let told = |out: &[Output]| {
            let mut proposed = proposals(out).into_iter();
            match (proposed.next().as_deref(), proposed.next()) {
                (Some([Command::Fenced { answers, .. }]), None) => answers.clone(),
                other => panic!("{other:?}"),
            }
        };
        assert_eq!(told(&out), std::slice::from_ref(&shorter));
        // It is said once, and not again when it shows.
        out.clear();
        let mut record = first;
        record.push(shorter);
        coordinator.on_view(at(3), known(record), &mut out);
        coordinator.on_timeout(at(2_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        // The one that answered is not asked again, the others are.
        let asked: BTreeSet<u64> = seals(&out).iter().map(|(node, _)| *node).collect();
        assert_eq!(asked, BTreeSet::from([2, 3]));
    }

    #[test]
    fn what_a_member_says_goes_on_record_also_while_nothing_is_missing() {
        let known = |answers: Vec<SealAnswer>| {
            handoff(3, Phase::Decided, 23, |epoch| {
                on_record(answers)(epoch);
                decided(40, Vec::new(), 38)(epoch);
                epoch.durable = vec![offset(40); 3];
            })
        };
        let first = vec![answer(1, true, 40)];
        let view = known(first.clone());
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        assert!(!verifications(&out).is_empty(), "the copies are looked for");
        assert!(proposals(&out).is_empty(), "{out:?}");
        // Another node can be the one that ends this, and it has not heard
        // the member.
        out.clear();
        let shorter = booted_again(answer(2, false, 38));
        coordinator.on_reply(at(1), Reply::Sealed(shorter.clone()), &mut out);
        let told = Command::Fenced {
            key: key(0, 1),
            answers: vec![shorter.clone()],
        };
        assert_eq!(proposals(&out), [vec![told]]);
        out.clear();
        let mut record = first;
        record.push(shorter);
        coordinator.on_view(at(2), known(record), &mut out);
        coordinator.on_timeout(at(1_500), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
    }

    #[test]
    fn a_clean_member_that_reaches_past_the_end_is_told_of_only_once() {
        // The second has more than the end, which is the first one's. What
        // it has past there was never committed.
        let mut long = answer(2, true, 44);
        long.tail.as_mut().expect("a tail").committed = offset(38);
        let view = handoff(3, Phase::Decided, 23, |epoch| {
            on_record(vec![answer(1, true, 40), long.clone()])(epoch);
            decided(40, Vec::new(), 38)(epoch);
            epoch.durable = vec![offset(40), offset(40), offset(23)];
        });
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        for call in verifications(&out) {
            coordinator.on_reply(at(1), lacks(call), &mut out);
        }
        out.clear();
        coordinator.on_reply(at(2), Reply::Sealed(long), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
    }

    // Runs a coordinator for an epoch that ends at 40 with 37 to 40 in
    // doubt, against three stores that each hold what `held` says of those
    // four, by bit. Returns after how many seconds the epoch was
    // recovered, or `None` if it was not within `limit`.
    fn recovers_from(held: [u8; 3], limit: u64) -> Option<u64> {
        let view = || {
            let nodes: Vec<(u64, NodeView)> = (1..=3)
                .map(|node| (node, node_view(true, 4 + node)))
                .collect();
            with_nodes(
                handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 36)),
                &nodes,
            )
        };
        let mut held = held;
        let bits = |range: &OffsetRange| {
            (range.first().get()..=range.last().get()).fold(0u8, |bits, at| bits | 1 << (at - 37))
        };
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        for turn in 1..=2 * limit {
            let said = std::mem::take(&mut out);
            for output in said {
                let (call, source) = match output {
                    Output::Propose(commands) => {
                        // What it tells of copies on the way is true, and it
                        // may not end before three stores hold it all.
                        for command in &commands {
                            let receipts = match command {
                                Command::Repaired { receipts, .. }
                                | Command::Recovered { receipts, .. } => receipts,
                                other => panic!("unexpected {other:?}"),
                            };
                            for receipt in receipts {
                                let on_disk = held[receipt.holder.node.0 as usize - 1];
                                let said = receipt.ranges.iter().map(bits);
                                let said = said.fold(0, |all, bits| all | bits);
                                assert_eq!(on_disk & said, said, "it has less");
                            }
                        }
                        if !matches!(commands.last(), Some(Command::Recovered { .. })) {
                            continue;
                        }
                        assert_eq!(held, [0b1111; 3], "recovered too early");
                        return Some(turn / 2);
                    }
                    Output::Send {
                        request: Request::Verify(call),
                        ..
                    } => (call, None),
                    Output::Send {
                        request: Request::Repair(repair),
                        ..
                    } => (repair.call, Some(repair.source)),
                    // Whoever says nothing of its tail holds nobody up.
                    Output::Send {
                        request: Request::Seal(_),
                        ..
                    } => continue,
                    other => panic!("unexpected {other:?}"),
                };
                let (node, wanted) = (call.to.node.0 as usize - 1, bits(&call.range));
                if let Some(source) = source {
                    let source = source.node.0 as usize - 1;
                    assert_eq!(held[source] & wanted, wanted, "a source that lacks it");
                    held[node] |= wanted;
                }
                let missing = wanted & !held[node];
                let reply = if missing == 0 {
                    verified(call, 23)
                } else {
                    // The store names the first damage it meets.
                    let first = 37 + u64::from(missing.trailing_zeros());
                    let run = u64::from((missing >> missing.trailing_zeros()).trailing_ones());
                    let hole = OffsetRange::new(offset(first), offset(first + run - 1));
                    Reply::Range(Box::new(RangeReply {
                        call,
                        result: Err(RangeError::Corrupt(hole.expect("a range"))),
                    }))
                };
                coordinator.on_reply(at(turn * 500), reply, &mut out);
            }
            coordinator.on_timeout(at(turn * 500 + 250), &mut out);
        }
        None
    }

    #[test]
    fn an_epoch_recovers_exactly_when_every_record_has_a_good_copy_somewhere() {
        // Every way in which three disks can be damaged, for four records.
        for damage in 0..1u16 << 12 {
            let held = [0, 4, 8].map(|shift| (damage >> shift) as u8 & 0b1111);
            let there = held[0] | held[1] | held[2];
            // It takes four seconds at most. Three times that is enough
            // to say that it will not happen.
            let took = recovers_from(held, 12);
            assert_eq!(took.is_some(), there == 0b1111, "{held:?}");
            assert!(
                took.is_none_or(|seconds| seconds <= 5),
                "{held:?}: {took:?}"
            );
        }
    }

    #[test]
    fn a_member_that_boots_again_before_the_end_is_fixed_is_asked_again() {
        let with_boot = |applied, second: u64, record: Vec<SealAnswer>| {
            with_nodes(
                handoff(3, Phase::Fenced, applied, on_record(record)),
                &[
                    (1, node_view(true, 20)),
                    (2, node_view(true, second)),
                    (3, node_view(true, 7)),
                ],
            )
        };
        let view = with_boot(23, 6, Vec::new());
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        coordinator.on_reply(at(1), Reply::Sealed(answer(2, false, 50)), &mut out);
        out.clear();
        coordinator.on_timeout(at(600), &mut out);
        assert_eq!(seals(&out), [(1, 9), (3, 9)], "it has answered");
        // It crashes and comes back: it may hold less than it said.
        let record = vec![answer(2, false, 50)];
        coordinator.on_view(at(700), with_boot(24, 30, record.clone()), &mut out);
        out.clear();
        coordinator.on_timeout(at(1_300), &mut out);
        assert_eq!(seals(&out), [(1, 9), (2, 9), (3, 9)]);
        let mut shorter = answer(2, false, 40);
        shorter.fence.answered_by = incarnation(2, 30);
        out.clear();
        coordinator.on_reply(at(1_301), Reply::Sealed(shorter), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Fenced { .. }]),
            "{commands:?}"
        );
        // And that is that until it boots once more.
        out.clear();
        coordinator.on_timeout(at(2_000), &mut out);
        assert!(!seals(&out).iter().any(|(node, _)| *node == 2), "{out:?}");
    }

    // The members and `others` more, with what `edit` makes of them.
    fn among(
        applied: u64,
        others: u64,
        on_record: &[(u64, u64, u64)],
        edit: impl Fn(u64, &mut NodeView),
    ) -> Arc<RegistryView> {
        let nodes: Vec<(u64, NodeView)> = (1..=3 + others)
            .map(|node| {
                let mut view = node_view(true, 4 + node);
                edit(node, &mut view);
                (node, view)
            })
            .collect();
        let build = handoff(3, Phase::Decided, applied, |epoch| {
            decided(40, Vec::new(), 38)(epoch);
            epoch.locations = on_record
                .iter()
                .map(|(node, first, last)| Location {
                    node: NodeId(*node),
                    range: OffsetRange::new(offset(*first), offset(*last)).expect("range"),
                })
                .collect();
        });
        with_nodes(build, &nodes)
    }

    #[test]
    fn a_lost_stretch_is_looked_for_at_every_node_that_is_up() {
        // Node 4 is on its way out, node 5 is given nothing new, and node 6
        // is to hold no data. None of them makes a copy for anybody.
        let view = || {
            among(23, 3, &[], |node, view| match node {
                4 => view.state = NodeState::Draining,
                5 => view.weight = 0,
                6 => view.roles = Roles::SEQUENCER,
                _ => {}
            })
        };
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        assert_eq!(asked_nodes(&out), [1, 2, 3]);
        for call in verifications(&out) {
            out.clear();
            coordinator.on_reply(at(1), lacks(call), &mut out);
        }
        assert_eq!(asked_nodes(&out), [4, 5, 6]);
        for call in verifications(&out) {
            coordinator.on_reply(at(2), lacks(call), &mut out);
        }
        // Somebody else may have one of them make a copy, and be gone
        // before anybody is told. So they are all asked once more, at the
        // pace of the members.
        out.clear();
        coordinator.on_timeout(at(4_000), &mut out);
        assert!(verifications(&out).is_empty(), "{out:?}");
        coordinator.on_timeout(at(5_002), &mut out);
        assert_eq!(asked_nodes(&out), [1, 2, 3, 4, 5, 6]);
        let calls = verifications(&out);
        out.clear();
        coordinator.on_reply(at(5_003), verified(calls[3], 23), &mut out);
        for call in [calls[0], calls[1], calls[2], calls[4], calls[5]] {
            coordinator.on_reply(at(5_004), lacks(call), &mut out);
        }
        assert_eq!(copies(&out), [(1, 4), (2, 4), (3, 4)]);
    }

    #[test]
    fn a_node_that_is_on_record_is_asked_also_when_it_is_on_its_way_out() {
        // Another coordinator had node 5 make the copy, and it is on its
        // way out by now. It still has it. Node 4 can make another.
        let view = || {
            among(23, 3, &[(5, 39, 40)], |node, view| match node {
                3 => view.up = false,
                5 => view.state = NodeState::Draining,
                _ => {}
            })
        };
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        assert_eq!(asked_nodes(&out), [1, 2, 3, 4, 5]);
    }

    #[test]
    fn with_every_member_away_the_others_are_looked_through() {
        let view = || among(23, 5, &[], |node, view| view.up = node > 3);
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        // Three stand in for the members. The last two are asked when those
        // have nothing: they may have copied it for somebody.
        assert_eq!(asked_nodes(&out), [1, 2, 3, 4, 5, 6]);
        // Between them the last two have it, and nobody has all of it.
        let mut stores: BTreeMap<u64, BTreeSet<u64>> =
            [(7, BTreeSet::from([40])), (8, BTreeSet::from([39]))].into();
        let mut recovered = None;
        for round in 1..20 {
            let asked = std::mem::take(&mut out);
            for output in asked {
                let (call, source) = match output {
                    Output::Send {
                        request: Request::Verify(call),
                        ..
                    } => (call, None),
                    Output::Send {
                        request: Request::Repair(Repair { call, source }),
                        ..
                    } => (call, Some(source.node.0)),
                    Output::Propose(commands) => {
                        if let Some(Command::Recovered { receipts, .. }) = commands.last() {
                            recovered = Some(receipts.clone());
                        }
                        continue;
                    }
                    Output::Send { .. } => continue,
                };
                // The members are down and say nothing.
                let maker = call.to.node.0;
                if maker <= 3 {
                    continue;
                }
                let wanted = call.range.first().get()..=call.range.last().get();
                if let Some(source) = source {
                    let from = stores.get(&source).cloned().unwrap_or_default();
                    let copied = from.into_iter().filter(|at| wanted.contains(at));
                    stores.entry(maker).or_default().extend(copied);
                }
                let has = stores.entry(maker).or_default();
                let answer = match wanted.into_iter().find(|at| !has.contains(at)) {
                    None => verified(call, 23),
                    Some(at) => Reply::Range(Box::new(RangeReply {
                        call,
                        result: Err(RangeError::Unavailable(
                            OffsetRange::new(offset(at), offset(at)).expect("range"),
                        )),
                    })),
                };
                coordinator.on_reply(at(round * 10), answer, &mut out);
            }
        }
        let receipts = recovered.expect("the epoch is recovered");
        let whole = OffsetRange::new(offset(39), offset(40)).expect("range");
        let holders: BTreeSet<u64> = receipts.iter().map(|r| r.holder.node.0).collect();
        let full = holders
            .iter()
            .filter(|node| holds(&receipts, NodeId(**node), &whole));
        assert_eq!(full.count(), 3, "{receipts:?}");
    }

    #[test]
    fn a_clean_answer_of_a_boot_that_is_over_completes_no_handoff() {
        let again: fn(&mut NodeView) = |node| node.boot = Some(Slot(30));
        let blocked: fn(&mut NodeView) = |node| node.state = NodeState::Blocked;
        for change in [again, blocked] {
            let build = |applied, second: NodeView| {
                with_nodes(
                    handoff(3, Phase::Closing, applied, |_| {}),
                    &[
                        (1, node_view(true, 5)),
                        (2, second),
                        (3, node_view(true, 7)),
                    ],
                )
            };
            let view = build(22, node_view(true, 6));
            let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
            let mut out = Vec::new();
            coordinator.on_view(at(0), view, &mut out);
            coordinator.on_reply(at(1), Reply::Sealed(answer(1, true, 40)), &mut out);
            coordinator.on_reply(at(2), Reply::Sealed(answer(2, true, 40)), &mut out);
            let mut second = node_view(true, 6);
            change(&mut second);
            coordinator.on_view(at(3), build(23, second), &mut out);
            coordinator.on_reply(at(4), Reply::Sealed(answer(3, true, 40)), &mut out);
            // The end is known, and what is on the stores is verified.
            let commands = proposals(&out).pop().expect("a proposal");
            assert!(
                matches!(&commands[..], [Command::Decided { .. }]),
                "{commands:?}"
            );
        }
    }

    #[test]
    fn an_answer_that_was_overtaken_by_one_of_a_later_boot_is_dropped() {
        let view = with_nodes(
            handoff(3, Phase::Closing, 22, |_| {}),
            &[
                (1, node_view(true, 5)),
                (2, node_view(true, 30)),
                (3, node_view(false, 7)),
            ],
        );
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let mut shorter = answer(2, false, 40);
        shorter.fence.answered_by = incarnation(2, 30);
        coordinator.on_reply(at(1), Reply::Sealed(shorter.clone()), &mut out);
        coordinator.on_reply(at(2), Reply::Sealed(answer(2, false, 50)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        let [Command::Fenced { answers, .. }] = &commands[..] else {
            panic!("expected Fenced, got {commands:?}");
        };
        assert_eq!(answers[..], [shorter]);
        // An answer of the boot before does not settle it either: the one
        // that has the store now is asked.
        let view = with_nodes(
            handoff(3, Phase::Closing, 22, |_| {}),
            &[(2, node_view(true, 30))],
        );
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        coordinator.on_view(at(0), view, &mut out);
        coordinator.on_reply(at(1), Reply::Sealed(answer(2, false, 50)), &mut out);
        out.clear();
        coordinator.on_timeout(at(600), &mut out);
        assert!(seals(&out).iter().any(|(node, _)| *node == 2), "{out:?}");
    }

    #[test]
    fn an_attestation_by_a_node_that_was_shut_out_is_not_proposed() {
        let loss = LossRange::unknown_tail(offset(41)).expect("tail");
        let build = |applied, state| {
            let mut node = node_view(true, 30);
            node.state = state;
            with_nodes(
                handoff(1, Phase::Decided, applied, decided(40, vec![loss], 40)),
                &[(1, node)],
            )
        };
        for state in [NodeState::Blocked, NodeState::Removed] {
            let view = build(23, NodeState::Active);
            let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
            let mut out = Vec::new();
            coordinator.on_view(at(0), view, &mut out);
            let attested = Reply::Exited {
                key: key(0, 1),
                sequencer: old_sequencer(),
                attested_by: incarnation(1, 30),
            };
            coordinator.on_reply(at(1), attested, &mut out);
            assert_eq!(proposals(&out).len(), 1);
            out.clear();
            coordinator.on_view(at(2), build(24, state), &mut out);
            for second in 1..5 {
                coordinator.on_timeout(at(second * 1_000), &mut out);
            }
            assert!(proposals(&out).is_empty(), "{state:?}: {out:?}");
        }
    }

    #[test]
    fn a_receipt_that_comes_after_its_node_went_down_goes_on_record() {
        let down = |applied| {
            others_with(applied, |nodes| {
                nodes.get_mut(&NodeId(4)).expect("it is there").up = false;
            })
        };
        let mut coordinator = Coordinator::new(me(), with_others(23, false));
        let mut out = Vec::new();
        coordinator.on_view(at(0), with_others(23, false), &mut out);
        let fourth = verifications(&out)[3];
        assert_eq!(fourth.to.node, NodeId(4));
        coordinator.on_view(at(1), down(24), &mut out);
        out.clear();
        coordinator.on_reply(at(2), verified(fourth, 23), &mut out);
        coordinator.on_timeout(at(1_002), &mut out);
        assert_eq!(told(&out), Some((vec![4], Vec::new())));
    }

    #[test]
    fn a_receipt_for_more_than_is_left_to_verify_counts() {
        // The first member verifies everything and goes down. Nobody else
        // can make a copy.
        let build = |applied, first_up, proven| {
            let view = handoff(3, Phase::Decided, applied, decided(40, Vec::new(), proven));
            with_nodes(
                view,
                &[
                    (1, node_view(first_up, 5)),
                    (2, node_view(true, 6)),
                    (3, node_view(true, 7)),
                ],
            )
        };
        let mut coordinator = Coordinator::new(me(), build(23, true, 30));
        let mut out = Vec::new();
        coordinator.on_view(at(0), build(23, true, 30), &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        // Then more of the epoch is proven.
        out.clear();
        coordinator.on_view(at(2), build(24, false, 35), &mut out);
        assert_eq!(asked_nodes(&out), [2, 3]);
        for call in verifications(&out) {
            coordinator.on_reply(at(3), verified(call, 23), &mut out);
        }
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Recovered { receipts, .. }] if receipts.len() == 3),
            "{commands:?}"
        );
    }

    #[test]
    fn a_doubt_does_not_keep_a_copy_off_the_record() {
        let mut recovery = Recovery::default();
        let holder = incarnation(4, 8);
        let range = OffsetRange::new(offset(39), offset(40)).expect("range");
        let receipt = RepairReceipt {
            key: key(0, 1),
            decided_at: Slot(23),
            holder,
            ranges: vec![range],
        };
        recovery.receipts.push(receipt.clone());
        recovery.untold.push((at(1), receipt));
        doubt_all(&mut recovery, holder);
        assert!(recovery.receipts.is_empty(), "it is verified again");
        assert_eq!(recovery.untold.len(), 1);
        // Its word that the copy is gone does.
        distrust(&mut recovery, (holder, range), 1);
        assert!(recovery.untold.is_empty());
    }

    #[test]
    fn a_node_that_proposed_an_end_goes_on_when_its_fence_applies() {
        let recovery = |kind| Recovery {
            phase: Some(Phase::Closing),
            proposed: Some((at(1), kind, 2)),
            ..Recovery::default()
        };
        let fenced = handoff(3, Phase::Fenced, 23, |_| {});
        let fenced = &fenced.shards[0].epochs[0];
        assert!(recovery("fenced").moved(fenced));
        assert!(recovery("decided").moved(fenced));
        assert!(!recovery("stop").moved(fenced));
    }

    #[test]
    fn an_answer_of_an_earlier_boot_is_not_taken_for_that_of_the_present_one() {
        let shown = |applied, second: u64| {
            with_nodes(
                handoff(3, Phase::Closing, applied, |_| {}),
                &[
                    (1, node_view(true, 20)),
                    (2, node_view(true, second)),
                    (3, node_view(true, 7)),
                ],
            )
        };
        let said = |boot: u64, tail: u64| {
            let mut said = answer(2, false, tail);
            said.fence.answered_by = incarnation(2, boot);
            Reply::Sealed(said)
        };
        // The second booted again. What its earlier boot had said was held
        // up, and comes when the view shows the new one.
        let mut coordinator = Coordinator::new(me(), shown(23, 6));
        let mut out = Vec::new();
        coordinator.on_view(at(0), shown(23, 6), &mut out);
        coordinator.on_view(at(100), shown(24, 30), &mut out);
        coordinator.on_reply(at(101), said(6, 50), &mut out);
        out.clear();
        coordinator.on_timeout(at(600), &mut out);
        assert!(seals(&out).contains(&(2, 9)), "{out:?}");
        // The new one holds less. A repeat of the old answer after that
        // does not take its place, and it is not asked any more.
        coordinator.on_reply(at(601), said(30, 40), &mut out);
        coordinator.on_reply(at(602), said(6, 50), &mut out);
        out.clear();
        coordinator.on_timeout(at(1_200), &mut out);
        assert!(!seals(&out).iter().any(|(node, _)| *node == 2), "{out:?}");
        out.clear();
        coordinator.on_reply(at(1_201), Reply::Sealed(answer(1, false, 30)), &mut out);
        coordinator.on_reply(at(1_202), Reply::Sealed(answer(3, false, 30)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        let [Command::Decided { answers, .. }] = &commands[..] else {
            panic!("expected Decided, got {commands:?}");
        };
        let second = answers.iter().find(|a| a.fence.member.node == NodeId(2));
        let tail = second.and_then(|answer| answer.tail.as_ref());
        assert_eq!(tail.map(|tail| tail.tail), Some(offset(40)));
    }

    #[test]
    fn a_node_that_is_given_nothing_new_takes_nobodys_place() {
        // The third member is down. Node 4 made its copy once, and is on
        // its way out. Node 5 can make another.
        let view = |proven| {
            let view = among(23, 2, &[(4, 39, 40)], |node, view| match node {
                3 => view.up = false,
                4 => view.state = NodeState::Draining,
                _ => {}
            });
            let mut view = (*view).clone();
            let shard = Arc::make_mut(&mut view.shards[0]);
            decided(40, Vec::new(), proven)(Arc::make_mut(&mut shard.epochs[0]));
            Arc::new(view)
        };
        let mut coordinator = Coordinator::new(me(), view(38));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(38), &mut out);
        assert_eq!(asked_nodes(&out), [1, 2, 3, 5, 4]);
        let calls = verifications(&out);
        out.clear();
        for call in [calls[0], calls[1]] {
            coordinator.on_reply(at(1), verified(call, 23), &mut out);
        }
        // Node 4 has lost it since. It is not told to make one again.
        coordinator.on_reply(at(2), lacks(calls[4]), &mut out);
        assert!(repairs(&out).is_empty(), "{out:?}");
        coordinator.on_reply(at(3), lacks(calls[3]), &mut out);
        assert_eq!(copies(&out), [(5, 1)]);
        coordinator.on_timeout(at(6_000), &mut out);
        assert!(copies(&out).iter().all(|(node, _)| *node == 5), "{out:?}");
        // A copy of what is proven anyway is no reason to ask it.
        let mut coordinator = Coordinator::new(me(), view(40));
        out.clear();
        coordinator.on_view(at(0), view(40), &mut out);
        assert!(!asked_nodes(&out).contains(&4), "{out:?}");
    }

    // Two stretches around a loss, and three members.
    fn two_stretches(others: u64, edit: impl Fn(u64, &mut NodeView)) -> Arc<RegistryView> {
        let hole = LossRange::bounded(OffsetRange::new(offset(20), offset(29)).expect("range"));
        let nodes: Vec<(u64, NodeView)> = (1..=3 + others)
            .map(|node| {
                let mut view = node_view(true, 4 + node);
                edit(node, &mut view);
                (node, view)
            })
            .collect();
        let view = handoff(3, Phase::Decided, 23, |epoch| {
            decided(40, vec![hole], 10)(epoch);
            epoch.stopped = true;
        });
        with_nodes(view, &nodes)
    }

    // The same, and the members lack both of them.
    fn both_stretches_lost(others: u64) -> (Coordinator, Vec<Output>) {
        let view = two_stretches(others, |_, _| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        out.clear();
        for call in calls {
            coordinator.on_reply(at(1), lacks(call), &mut out);
        }
        (coordinator, out)
    }

    #[test]
    fn nothing_stays_due_for_a_node_that_lacks_what_another_was_found_to_hold() {
        let (mut coordinator, mut out) = both_stretches_lost(2);
        let calls = verifications(&out);
        let of = |node: u64, first: u64| {
            let mut calls = calls.iter();
            let call = calls.find(|c| c.to.node.0 == node && c.range.first().get() == first);
            *call.expect("it is asked")
        };
        // Node 4 lacks the lower stretch before node 5 is found to hold it.
        // The upper one stays lost.
        coordinator.on_reply(at(2), lacks(of(4, 11)), &mut out);
        coordinator.on_reply(at(3), verified(of(5, 11), 23), &mut out);
        coordinator.on_reply(at(4), lacks(of(4, 30)), &mut out);
        coordinator.on_reply(at(5), lacks(of(5, 30)), &mut out);
        out.clear();
        for call in repairs(&out) {
            coordinator.on_reply(at(6), verified(call.call, 23), &mut out);
        }
        for now in [5_002, 5_003, 5_004, 5_005, 5_006] {
            coordinator.on_timeout(at(now), &mut out);
            nothing_stays_due(&coordinator, at(now));
        }
    }

    #[test]
    fn a_receipt_from_before_its_holder_said_that_the_copy_is_gone_is_not_told() {
        let shown = |applied, up, proven| {
            let view = others_with(applied, |nodes| {
                nodes.get_mut(&NodeId(4)).expect("it is there").up = up;
            });
            let mut view = (*view).clone();
            let shard = Arc::make_mut(&mut view.shards[0]);
            decided(40, Vec::new(), proven)(Arc::make_mut(&mut shard.epochs[0]));
            Arc::new(view)
        };
        let fourth = |out: &[Output]| {
            let mut calls = verifications(out).into_iter();
            calls
                .rfind(|call| call.to.node == NodeId(4))
                .expect("asked")
        };
        // The first call to node 4 takes too long, and it is asked again.
        let asked_twice = || {
            let mut coordinator = Coordinator::new(me(), shown(23, true, 30));
            let mut out = Vec::new();
            coordinator.on_view(at(0), shown(23, true, 30), &mut out);
            let first = fourth(&out);
            out.clear();
            coordinator.on_timeout(at(10_500), &mut out);
            (coordinator, first, fourth(&out))
        };
        let told_later = |mut coordinator: Coordinator, first: RangeCall| {
            let mut out = Vec::new();
            coordinator.on_reply(at(12_000), verified(first, 23), &mut out);
            nothing_stays_due(&coordinator, at(12_000));
            coordinator.on_timeout(at(13_000), &mut out);
            told(&out).map(|(holders, _)| holders)
        };
        // It goes down, and what it had said at first comes late.
        let (mut coordinator, first, _) = asked_twice();
        coordinator.on_view(at(11_000), shown(24, false, 30), &mut Vec::new());
        assert_eq!(told_later(coordinator, first), Some(vec![4]));
        // The same, but it had said meanwhile that the copy is gone.
        let (mut coordinator, first, second) = asked_twice();
        coordinator.on_reply(at(10_600), lacks(second), &mut Vec::new());
        coordinator.on_view(at(11_000), shown(24, false, 30), &mut Vec::new());
        assert_eq!(told_later(coordinator, first), None);
        // Or it said so of what was left to verify by then.
        let (mut coordinator, first, _) = asked_twice();
        let mut out = Vec::new();
        coordinator.on_view(at(11_000), shown(24, true, 35), &mut out);
        coordinator.on_reply(at(11_001), lacks(fourth(&out)), &mut Vec::new());
        assert_eq!(told_later(coordinator, first), None);
        // Or in an answer that came when it was down already.
        let (mut coordinator, first, second) = asked_twice();
        coordinator.on_view(at(11_000), shown(24, false, 30), &mut Vec::new());
        coordinator.on_reply(at(11_001), lacks(second), &mut Vec::new());
        assert_eq!(told_later(coordinator, first), None);
        // Or in an answer that came late itself.
        let (mut coordinator, first, second) = asked_twice();
        coordinator.on_timeout(at(21_500), &mut Vec::new());
        coordinator.on_reply(at(11_001), lacks(second), &mut Vec::new());
        assert_eq!(told_later(coordinator, first), None);
    }

    #[test]
    fn a_search_goes_on_while_a_node_still_looks() {
        // All members are up and lack the stretch. Node 4 has a part of it
        // and says so at once. Node 5 has all of it and takes long.
        let view = || among(23, 2, &[], |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let calls = verifications(&out);
        out.clear();
        for call in calls {
            coordinator.on_reply(at(1), lacks(call), &mut out);
        }
        assert_eq!(asked_nodes(&out), [4, 5]);
        let calls = verifications(&out);
        out.clear();
        let part = Reply::Range(Box::new(RangeReply {
            call: calls[0],
            result: Err(RangeError::Unavailable(
                OffsetRange::new(offset(40), offset(40)).expect("range"),
            )),
        }));
        coordinator.on_reply(at(2), part, &mut out);
        assert!(out.is_empty(), "nobody is asked anew: {out:?}");
        // The members are looked at again meanwhile. That is no end of it.
        coordinator.on_timeout(at(5_001), &mut out);
        for call in verifications(&out) {
            assert_ne!(call.to.node, NodeId(5), "it is at it still");
            if call.to.node.0 <= 3 {
                coordinator.on_reply(at(5_002), lacks(call), &mut Vec::new());
            }
        }
        out.clear();
        coordinator.on_reply(at(9_000), verified(calls[1], 23), &mut out);
        assert_eq!(copies(&out), [(1, 5), (2, 5), (3, 5)]);
    }

    #[test]
    fn who_lacks_a_stretch_lacks_the_pieces_of_it() {
        // The same, and node 5 has the other part.
        let view = || among(23, 2, &[], |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        for call in verifications(&out) {
            coordinator.on_reply(at(1), lacks(call), &mut out);
        }
        let calls: Vec<RangeCall> = verifications(&out).split_off(3);
        out.clear();
        for (call, gap) in calls.into_iter().zip([40, 39]) {
            let gap = OffsetRange::new(offset(gap), offset(gap)).expect("range");
            let result = Err(RangeError::Unavailable(gap));
            coordinator.on_reply(
                at(2),
                Reply::Range(Box::new(RangeReply { call, result })),
                &mut out,
            );
        }
        // Each is asked for the piece that it may have, and nobody else.
        let asked: Vec<(u64, u64)> = verifications(&out)
            .iter()
            .map(|call| (call.to.node.0, call.range.first().get()))
            .collect();
        assert_eq!(asked, [(4, 39), (5, 40)]);
    }

    // Runs a coordinator with `others` nodes beside three members until
    // `until`. The members have everything and the others copy it, but a
    // node of `stuck` makes no copy, and says what it lacks at most. Returns
    // when the epoch was recovered, and which others were asked for a copy
    // at what time.
    fn with_stuck(others: u64, stuck: &[u64], until: u64) -> (Option<u64>, Vec<(u64, u64)>) {
        let mut coordinator = Coordinator::new(me(), among(23, others, &[], |_, _| {}));
        let mut out = Vec::new();
        coordinator.on_view(at(0), among(23, others, &[], |_, _| {}), &mut out);
        let (mut now, mut asked) = (0, Vec::new());
        let (mut applied, mut on_record) = (23, Vec::new());
        let mut has: BTreeSet<u64> = (1..=3).collect();
        let mut turns = 0..600;
        loop {
            assert!(turns.next().is_some(), "no time goes by after {now} ms");
            for output in std::mem::take(&mut out) {
                let (call, copies) = match output {
                    Output::Send {
                        request: Request::Verify(call),
                        ..
                    } => (call, false),
                    Output::Send {
                        request: Request::Repair(Repair { call, .. }),
                        ..
                    } => (call, true),
                    Output::Propose(commands) => {
                        for command in commands {
                            match command {
                                Command::Recovered { .. } => return (Some(now), asked),
                                Command::Repaired { receipts, .. } => {
                                    let told = receipts.iter().map(|made| made.holder.node.0);
                                    on_record.extend(told.map(|node| (node, 39, 40)));
                                }
                                _ => {}
                            }
                        }
                        applied += 1;
                        let view = among(applied, others, &on_record, |_, _| {});
                        coordinator.on_view(at(now), view, &mut out);
                        continue;
                    }
                    Output::Send { .. } => continue,
                };
                let node = call.to.node.0;
                if copies && asked.iter().all(|(known, _)| *known != node) {
                    asked.push((node, now));
                }
                if stuck.contains(&node) && (copies || has.contains(&node)) {
                    continue;
                }
                let answer = match copies || has.contains(&node) {
                    true => verified(call, 23),
                    false => lacks(call),
                };
                if copies {
                    has.insert(node);
                }
                coordinator.on_reply(at(now), answer, &mut out);
            }
            if !out.is_empty() {
                continue;
            }
            let due = coordinator.next_deadline().expect("something is due");
            now = due.as_nanos().div_ceil(1_000_000);
            if now > until {
                return (None, asked);
            }
            coordinator.on_timeout(at(now), &mut out);
        }
    }

    #[test]
    fn a_node_whose_disk_is_stuck_is_replaced_after_a_while() {
        // Nobody else is asked while there is reason to wait for the third,
        // and then one is enough.
        let (recovered, asked) = with_stuck(2, &[3], 600_000);
        let at = recovered.expect("it ends");
        assert!((60_000..90_000).contains(&at), "{asked:?}");
        assert_eq!(asked, [(4, at)]);
        // Nor does it end with the first stand-in, or the second. They say
        // at once that they have nothing, and never end their copies.
        let (recovered, asked) = with_stuck(3, &[3, 4, 5], 600_000);
        assert!(recovered.is_some_and(|at| at < 400_000), "{recovered:?}");
        assert_eq!(asked.len(), 3);
        // Not all of many are asked where none of them gets to the end.
        let stuck: Vec<u64> = (3..=20).collect();
        let (recovered, asked) = with_stuck(17, &stuck, 1_000_000);
        assert_eq!(recovered, None);
        assert!((3..=5).contains(&asked.len()), "{asked:?}");
    }

    #[test]
    fn a_search_does_not_wait_for_a_node_whose_disk_is_stuck() {
        // The first two members lack the stretch and the third says nothing.
        // Node 4 has a copy that nobody knows of.
        let view = || among(23, 1, &[], |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let mut now = 0;
        let mut turns = 0..30;
        while !asked_nodes(&out).contains(&4) {
            assert!(turns.next().is_some(), "nobody looks for it");
            for call in verifications(&std::mem::take(&mut out)) {
                if call.to.node.0 < 3 {
                    coordinator.on_reply(at(now), lacks(call), &mut out);
                }
            }
            if out.is_empty() {
                now = coordinator
                    .next_deadline()
                    .expect("due")
                    .as_nanos()
                    .div_ceil(1_000_000);
                assert!(now < 100_000, "nobody looks for it");
                coordinator.on_timeout(at(now), &mut out);
            }
        }
        assert!(now >= 60_000, "at {now}");
    }

    // Answers whatever `coordinator` asks with `answer`, and goes on in time
    // until `until`. Where that returns nothing, no answer comes. Returns
    // what it proposed, of which nothing goes on record.
    fn run(
        coordinator: &mut Coordinator,
        out: Vec<Output>,
        until: u64,
        mut answer: impl FnMut(u64, RangeCall, Option<Incarnation>) -> Option<Reply>,
    ) -> Vec<(u64, Command)> {
        run_late(coordinator, out, until, |now, call, source| {
            answer(now, call, source).map(|reply| (0, reply))
        })
    }

    // The same, and each answer comes with the time that it takes.
    fn run_late(
        coordinator: &mut Coordinator,
        mut out: Vec<Output>,
        until: u64,
        mut answer: impl FnMut(u64, RangeCall, Option<Incarnation>) -> Option<(u64, Reply)>,
    ) -> Vec<(u64, Command)> {
        let (mut now, mut proposed) = (0, Vec::new());
        let (mut mail, mut sent) = (BTreeMap::new(), 0_u64);
        let mut turns = 0..30_000;
        loop {
            assert!(turns.next().is_some(), "no time goes by after {now} ms");
            let copies = repairs(&out).into_iter();
            let copies = copies.map(|copy| (copy.call, Some(copy.source)));
            let checks = verifications(&out).into_iter().map(|call| (call, None));
            for (call, source) in checks.chain(copies) {
                if let Some((takes, reply)) = answer(now, call, source) {
                    sent += 1;
                    mail.insert((now + takes, sent), reply);
                }
            }
            for output in out.drain(..) {
                if let Output::Propose(commands) = output {
                    proposed.extend(commands.into_iter().map(|command| (now, command)));
                }
            }
            let due = coordinator.next_deadline();
            let due = due.map(|due| due.as_nanos().div_ceil(1_000_000));
            let first = mail.first_key_value().map(|((at, _), _)| *at);
            now = due
                .into_iter()
                .chain(first)
                .min()
                .expect("something is due");
            if now > until {
                return proposed;
            }
            match mail.first_entry().filter(|entry| entry.key().0 <= now) {
                Some(entry) => coordinator.on_reply(at(now), entry.remove(), &mut out),
                None => coordinator.on_timeout(at(now), &mut out),
            }
        }
    }

    #[test]
    fn a_node_that_answers_is_not_taken_for_stuck() {
        // Node 3 could not say what it has of the lower stretch, and by the
        // time it is asked again three others have it. One of them, node 4,
        // is given nothing new. Of the upper one it says at once that it
        // lacks it, like everybody, until node 1 can read it again.
        let view = || {
            two_stretches(3, |node, view| {
                if node == 4 {
                    view.weight = 0;
                }
            })
        };
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let mut copied = BTreeSet::new();
        run(&mut coordinator, out, 200_000, |now, call, source| {
            let node = call.to.node.0;
            if source.is_some() || copied.contains(&(node, call.range)) {
                copied.insert((node, call.range));
                return Some(verified(call, 23));
            }
            let lower = call.range.first().get() < 30;
            match node {
                3 if lower => {
                    let result = Err(RangeError::Busy);
                    Some(Reply::Range(Box::new(RangeReply { call, result })))
                }
                1 | 2 | 4 if lower => Some(verified(call, 23)),
                1 if now > 100_000 => Some(verified(call, 23)),
                _ => Some(lacks(call)),
            }
        });
        let upper = copied
            .iter()
            .filter(|(_, range)| range.first() >= offset(30));
        let copied: Vec<u64> = upper.map(|(node, _)| *node).collect();
        assert_eq!(copied, [2, 3], "nobody else makes one");
    }

    #[test]
    fn a_node_that_ended_a_copy_is_not_stuck_in_a_part_of_it() {
        // Two members copy the stretch while their source finds a part of it
        // damaged, so that the stretch is cut.
        let view = || among(23, 2, &[], |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        out.clear();
        coordinator.on_reply(at(2), lacks(calls[1]), &mut out);
        coordinator.on_reply(at(2), lacks(calls[2]), &mut out);
        let copies = repairs(&out);
        assert_eq!(copies.len(), 2, "{out:?}");
        let damaged = |call| {
            let gap = OffsetRange::new(offset(40), offset(40)).expect("range");
            let result = Err(RangeError::Corrupt(gap));
            Reply::Range(Box::new(RangeReply { call, result }))
        };
        out.clear();
        coordinator.on_reply(at(3), damaged(calls[0]), &mut out);
        let [again] = verifications(&out)[..] else {
            panic!("expected the source to be asked again, got {out:?}");
        };
        out.clear();
        coordinator.on_reply(at(3), damaged(again), &mut out);
        assert!(
            verifications(&out)
                .iter()
                .all(|call| call.range != again.range)
        );
        // They hear of the damage as well, and say so.
        for copy in copies {
            coordinator.on_reply(at(4), damaged(copy.call), &mut out);
        }
        let mut copied = BTreeSet::new();
        run(&mut coordinator, out, 200_000, |now, call, source| {
            if source.is_some() || copied.contains(&(call.to.node.0, call.range)) {
                copied.insert((call.to.node.0, call.range));
                return Some(verified(call, 23));
            }
            match call.to.node.0 {
                1 if call.range.last() < offset(40) || now > 100_000 => Some(verified(call, 23)),
                _ => Some(lacks(call)),
            }
        });
        let copied: BTreeSet<u64> = copied.into_iter().map(|(node, _)| node).collect();
        assert_eq!(copied, BTreeSet::from([2, 3]), "nobody else makes one");
    }

    #[test]
    fn who_stands_in_ends_its_copy_also_when_the_other_is_heard_again() {
        let view = || among(23, 1, &[(1, 39, 40), (2, 39, 40)], |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let (mut late, mut copy) = (None, None);
        run(
            &mut coordinator,
            out,
            60_000,
            |_, call, source| match call.to.node.0 {
                1 | 2 => Some(verified(call, 23)),
                4 if source.is_none() => Some(lacks(call)),
                4 => {
                    copy = Some(call);
                    None
                }
                _ => {
                    late = late.or(Some(call));
                    None
                }
            },
        );
        // The third says that it lacks the stretch, and gets no further.
        let mut out = Vec::new();
        coordinator.on_reply(at(61_000), lacks(late.expect("asked")), &mut out);
        coordinator.on_timeout(at(62_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        out.clear();
        let copy = copy.expect("it makes a copy");
        coordinator.on_reply(at(70_000), verified(copy, 23), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(commands.last(), Some(Command::Recovered { .. })),
            "{commands:?}"
        );
    }

    #[test]
    fn a_node_whose_copies_all_fail_is_replaced_after_a_while() {
        // Node 3 is away. What nodes 4 and 5 are given they cannot read
        // back, and say so at once or after they were given up on.
        for late in [false, true] {
            let view = || {
                let held = [(1, 39, 40), (2, 39, 40)];
                among(23, 3, &held, |node, view| view.up = node != 3)
            };
            let mut coordinator = Coordinator::new(me(), view());
            let mut out = Vec::new();
            coordinator.on_view(at(0), view(), &mut out);
            let mut before = BTreeMap::new();
            let mut third = None;
            run(&mut coordinator, out, 600_000, |now, call, source| {
                let fails = |call: RangeCall| {
                    let result = Err(RangeError::Corrupt(call.range));
                    Some(Reply::Range(Box::new(RangeReply { call, result })))
                };
                match call.to.node.0 {
                    1 | 2 => Some(verified(call, 23)),
                    3 => None,
                    6 if source.is_some() => {
                        third = third.or(Some(now));
                        None
                    }
                    node if source.is_some() && late => before.insert(node, call).and_then(fails),
                    _ if source.is_some() => fails(call),
                    _ => Some(lacks(call)),
                }
            });
            let third = third.expect("the third is asked for a copy");
            assert!((60_000..300_000).contains(&third), "{third} {late}");
        }
    }

    #[test]
    fn a_failed_copy_does_not_hide_the_only_source() {
        // Only node 4 has the stretch. It is given nothing new, and no
        // record says that it has it. Two of the members cannot read back
        // what they are given and the third never ends its copy.
        let view = || {
            among(23, 4, &[], |node, view| {
                if node == 4 {
                    view.weight = 0;
                }
            })
        };
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let (mut others, mut failed) = (BTreeMap::new(), 0);
        let proposed = run(&mut coordinator, out, 300_000, |now, call, source| {
            match (call.to.node.0, source) {
                (4, _) => Some(verified(call, 23)),
                (1 | 2, Some(_)) => {
                    failed += 1;
                    assert!(failed < 200, "again and again by {now}");
                    let result = Err(RangeError::Corrupt(call.range));
                    Some(Reply::Range(Box::new(RangeReply { call, result })))
                }
                (3, Some(_)) => None,
                (node, Some(_)) => {
                    others.entry(node).or_insert(now);
                    None
                }
                _ => Some(lacks(call)),
            }
        });
        let first = others.get(&5).expect("the first is asked for a copy");
        assert!((60_000..90_000).contains(first), "{others:?}");
        assert!(others.contains_key(&6), "{others:?}");
        // And there is time between two failures to put it on record.
        let told = proposed.iter().find_map(|(now, command)| match command {
            Command::Repaired { receipts, .. } => Some((*now, receipts[0].holder.node.0)),
            _ => None,
        });
        assert!(
            told.is_some_and(|(now, node)| now < 30_000 && node == 4),
            "{told:?}"
        );
    }

    #[test]
    fn a_node_that_lost_its_copy_is_asked_no_more_once_another_has_one() {
        // Node 4 is given nothing new. It has the only copy, and loses it
        // after the first member has one too.
        let view = || {
            among(23, 1, &[], |node, view| {
                if node == 4 {
                    view.weight = 0;
                }
            })
        };
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let (mut copied, mut gone, mut denied) = (false, false, 0);
        run(&mut coordinator, out, 50_000, |_, call, source| {
            match (call.to.node.0, source) {
                (1, None) if !copied => Some(lacks(call)),
                (1, _) => {
                    copied = true;
                    Some(verified(call, 23))
                }
                (2, Some(from)) if from.node == NodeId(4) => {
                    gone = true;
                    let result = Err(RangeError::Corrupt(call.range));
                    Some(Reply::Range(Box::new(RangeReply { call, result })))
                }
                (_, Some(_)) => None,
                (4, None) if !gone => Some(verified(call, 23)),
                (4, None) => {
                    denied += 1;
                    Some(lacks(call))
                }
                _ => Some(lacks(call)),
            }
        });
        assert!(copied && gone);
        assert_eq!(denied, 1);
    }

    #[test]
    fn a_copy_that_had_to_wait_is_tried_again_at_once_when_it_fails() {
        // The third member is busy for long. Its first source cannot give
        // it the stretch then, and the second can.
        let mut coordinator = Coordinator::new(me(), among(23, 0, &[], |_, _| {}));
        let mut out = Vec::new();
        coordinator.on_view(at(0), among(23, 0, &[], |_, _| {}), &mut out);
        let (mut failed, mut made) = (None, None);
        run(&mut coordinator, out, 600_000, |now, call, source| {
            let fails = |reason| {
                let result = Err(reason);
                Some(Reply::Range(Box::new(RangeReply { call, result })))
            };
            match (call.to.node.0, source) {
                (3, None) if made.is_none() => Some(lacks(call)),
                (3, Some(_)) if now < 480_000 => fails(RangeError::RepairBusy),
                (3, Some(_)) if failed.is_none() => {
                    failed = Some(now);
                    fails(RangeError::Unfinished)
                }
                (3, Some(_)) => {
                    made = made.or(Some(now));
                    Some(verified(call, 23))
                }
                _ => Some(verified(call, 23)),
            }
        });
        let took = made.expect("a copy") - failed.expect("a failure");
        assert!(took <= 1_000, "after {took} ms");
    }

    #[test]
    fn a_holder_that_finds_damage_is_asked_anew_about_everything() {
        // Node 1 has both stretches, until it cannot read a block that has
        // some of each. It names what lies in the one it was asked about.
        let view = || two_stretches(0, |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let calls = verifications(&std::mem::take(&mut out));
        let calls = calls.into_iter().filter(|call| call.to.node == NodeId(1));
        let [lower, upper] = calls.collect::<Vec<_>>()[..] else {
            panic!("one call for each stretch");
        };
        coordinator.on_reply(at(1), verified(lower, 23), &mut out);
        assert!(verifications(&out).is_empty());
        let result = Err(RangeError::Corrupt(upper.range));
        let damage = RangeReply {
            call: upper,
            result,
        };
        coordinator.on_reply(at(2), Reply::Range(Box::new(damage)), &mut out);
        let again = verifications(&out).into_iter();
        let again: Vec<_> = again.map(|call| (call.to, call.range)).collect();
        assert_eq!(again, [(lower.to, lower.range)]);
    }

    #[test]
    fn damage_that_is_known_does_not_hold_up_what_the_same_holder_has() {
        // Each of two members has one stretch and cannot read the other, and
        // the third has neither. To read one through takes longer than it
        // takes until a holder is asked again what it lacks.
        let view = || two_stretches(0, |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let lower = offset(11);
        let mut has = BTreeSet::from([(1, true), (2, false)]);
        let proposed = run_late(&mut coordinator, out, 120_000, |_, call, source| {
            let held = (call.to.node.0, call.range.first() == lower);
            if source.is_some() || has.contains(&held) {
                has.insert(held);
                return Some((6_000, verified(call, 23)));
            }
            let result = Err(RangeError::Corrupt(call.range));
            Some((1, Reply::Range(Box::new(RangeReply { call, result }))))
        });
        let recovered = |command: &Command| matches!(command, Command::Recovered { .. });
        let done = proposed.iter().find(|(_, command)| recovered(command));
        assert!(done.is_some_and(|(at, _)| *at < 60_000), "{proposed:?}");
    }

    #[test]
    fn a_long_check_gets_to_its_end_beside_a_copy_that_never_does() {
        // Node 1 has the lower stretch, and takes more than a minute to read
        // it. The upper one is on node 2, which nobody can copy it from.
        for hangs in [false, true] {
            let view = || two_stretches(0, |_, _| {});
            let mut coordinator = Coordinator::new(me(), view());
            let mut out = Vec::new();
            coordinator.on_view(at(0), view(), &mut out);
            let lower = offset(11);
            let mut copied = None;
            run_late(&mut coordinator, out, 3_600_000, |now, call, source| {
                let is_lower = call.range.first() == lower;
                match (call.to.node.0, source) {
                    (1, None) if is_lower => Some((70_000, verified(call, 23))),
                    (2, None) if !is_lower => Some((1, verified(call, 23))),
                    (_, None) => Some((1, lacks(call))),
                    (_, Some(_)) if is_lower => {
                        copied = copied.or(Some(now));
                        None
                    }
                    (_, Some(_)) if hangs => None,
                    (_, Some(_)) => {
                        let result = Err(RangeError::Unfinished);
                        Some((1, Reply::Range(Box::new(RangeReply { call, result }))))
                    }
                }
            });
            assert!(
                copied.is_some_and(|at| at < 1_800_000),
                "{copied:?} {hangs}"
            );
        }
    }

    #[test]
    fn what_no_copy_can_be_made_of_is_looked_for_elsewhere_and_in_pieces() {
        // Node 1 has all of it, and serves none of it to anybody. Node 2 has
        // the second record, and node 4 the first, which nobody knows of.
        let view = || {
            among(23, 1, &[], |node, view| {
                if node == 4 {
                    view.weight = 0;
                }
            })
        };
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let mut has: BTreeSet<(u64, u64)> = [(1, 39), (1, 40), (2, 40), (4, 39)].into();
        let proposed = run(&mut coordinator, out, 600_000, |_, call, source| {
            let wanted = call.range.first().get()..=call.range.last().get();
            let from = source.map_or(call.to.node.0, |source| source.node.0);
            let fails = |reason| {
                let result = Err(reason);
                Some(Reply::Range(Box::new(RangeReply { call, result })))
            };
            if source.is_some() && from == 1 {
                return fails(RangeError::Unfinished);
            }
            if let Some(gap) = wanted.clone().find(|at| !has.contains(&(from, *at))) {
                let gap = OffsetRange::new(offset(gap), offset(gap)).expect("range");
                return fails(RangeError::Unavailable(gap));
            }
            has.extend(wanted.map(|at| (call.to.node.0, at)));
            Some(verified(call, 23))
        });
        let recovered = |command: &Command| matches!(command, Command::Recovered { .. });
        let done = proposed.iter().find(|(_, command)| recovered(command));
        assert!(
            done.is_some_and(|(at, _)| *at < 200_000),
            "{done:?} {has:?}"
        );
    }

    #[test]
    fn a_source_that_hangs_after_it_was_checked_is_not_waited_for() {
        // Node 1 proves that it has all of it, and then its disk hangs: it
        // answers nothing more, and who copies from it runs out of time.
        // Node 2 has the second record, and node 4 the first, which nobody
        // knows of. There are enough others for the third copy.
        let view = || {
            among(23, 11, &[], |node, view| {
                if node == 4 {
                    view.weight = 0;
                }
            })
        };
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let mut has: BTreeSet<(u64, u64)> = [(2, 40), (4, 39)].into();
        let mut proved = false;
        let proposed = run_late(&mut coordinator, out, 3_600_000, |_, call, source| {
            let wanted = call.range.first().get()..=call.range.last().get();
            let from = source.map_or(call.to.node.0, |source| source.node.0);
            let fails = |reason| {
                let result = Err(reason);
                Reply::Range(Box::new(RangeReply { call, result }))
            };
            if from == 1 {
                return match source {
                    Some(_) => Some((call.timeout_ms, fails(RangeError::OutOfTime))),
                    None if proved => None,
                    None => {
                        proved = true;
                        Some((1, verified(call, 23)))
                    }
                };
            }
            if let Some(gap) = wanted.clone().find(|at| !has.contains(&(from, *at))) {
                let gap = OffsetRange::new(offset(gap), offset(gap)).expect("range");
                return Some((1, fails(RangeError::Unavailable(gap))));
            }
            has.extend(wanted.map(|at| (call.to.node.0, at)));
            Some((1, verified(call, 23)))
        });
        let recovered = |command: &Command| matches!(command, Command::Recovered { .. });
        let done = proposed.iter().find(|(_, command)| recovered(command));
        assert!(
            proved && done.is_some_and(|(at, _)| *at < 400_000),
            "{done:?} {has:?}"
        );
    }

    #[test]
    fn a_copy_that_only_had_to_wait_has_not_failed_meanwhile() {
        // It fails once, waits for others for an hour, and fails once more.
        // The other source could give it the stretch.
        let view = || among(23, 0, &[], |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let (mut failed, mut made) = (Vec::new(), None);
        run(&mut coordinator, out, 4_000_000, |now, call, source| {
            let fails = |reason| {
                let result = Err(reason);
                Some(Reply::Range(Box::new(RangeReply { call, result })))
            };
            match (call.to.node.0, source) {
                (3, None) if made.is_none() => Some(lacks(call)),
                (3, Some(_)) if failed.is_empty() || now >= 3_600_000 && failed.len() < 2 => {
                    failed.push(now);
                    fails(RangeError::Unfinished)
                }
                (3, Some(_)) if now < 3_600_000 => fails(RangeError::RepairBusy),
                (3, Some(_)) => {
                    made = made.or(Some(now));
                    Some(verified(call, 23))
                }
                _ => Some(verified(call, 23)),
            }
        });
        let took = made.expect("a copy") - failed[1];
        assert!(took <= 1_000, "after {took} ms");
    }

    #[test]
    fn a_copy_that_is_only_slow_is_no_reason_to_look_elsewhere() {
        // Node 1 has all of it, and node 2 the second record. A copy takes
        // ten minutes, and says when it was not given enough. Node 4 is
        // given nothing new and is not known to have any of it. There are
        // enough others that can stand in for whoever takes so long.
        let view = || {
            among(23, 11, &[], |node, view| {
                if node == 4 {
                    view.weight = 0;
                }
            })
        };
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let mut done = BTreeSet::from([1]);
        let proposed = run_late(&mut coordinator, out, 3_600_000, |_, call, source| {
            let node = call.to.node.0;
            assert!(node != 4, "node 4 is asked");
            assert_eq!(call.range.first(), offset(39), "it was cut");
            let fails = |reason| {
                let result = Err(reason);
                Reply::Range(Box::new(RangeReply { call, result }))
            };
            if source.is_some() {
                if call.timeout_ms < 600_000 {
                    return Some((call.timeout_ms + 1_000, fails(RangeError::OutOfTime)));
                }
                done.insert(node);
                return Some((600_000, verified(call, 23)));
            }
            let first = OffsetRange::new(offset(39), offset(39)).expect("range");
            Some(match (done.contains(&node), node) {
                (true, _) => (1, verified(call, 23)),
                (false, 2) => (1, fails(RangeError::Unavailable(first))),
                _ => (1, lacks(call)),
            })
        });
        let recovered = |command: &Command| matches!(command, Command::Recovered { .. });
        assert!(proposed.iter().any(|(_, command)| recovered(command)));
    }

    #[test]
    fn a_copy_that_ends_well_after_all_is_looked_at_without_a_pause() {
        // Each copy takes a little longer than it is given. The second ends
        // while the third member is left alone for a while.
        let view = || among(23, 0, &[], |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let proposed = run_late(&mut coordinator, out, 200_000, |now, call, source| {
            match (call.to.node.0, source) {
                (_, Some(_)) => Some((65_000, verified(call, 23))),
                (3, None) if now < 65_000 => Some((0, lacks(call))),
                _ => Some((0, verified(call, 23))),
            }
        });
        let recovered = |command: &Command| matches!(command, Command::Recovered { .. });
        let done = proposed.iter().find(|(_, command)| recovered(command));
        let done = done.map(|(at, _)| *at);
        assert_eq!(done, Some(60_500 + 65_000));
    }

    #[test]
    fn that_a_copy_failed_is_forgotten_once_enough_others_have_the_stretch() {
        // The third member failed to copy it. Then two members and node 4
        // have it, and it is not asked for it any more.
        let view = || two_stretches(1, |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let calls = verifications(&std::mem::take(&mut out)).into_iter();
        let calls: Vec<_> = calls
            .filter(|call| call.range.first() == offset(11))
            .collect();
        let [first, second, third] = calls[..] else {
            panic!("one call for each member");
        };
        let to = Incarnation {
            node: NodeId(4),
            boot_slot: Slot(8),
            ..first.to
        };
        let Reply::Range(made) = verified(RangeCall { to, ..first }, 23) else {
            unreachable!("a range reply");
        };
        let Ok(RangeDone::Verified(receipt)) = made.result else {
            unreachable!("a receipt");
        };
        let recovery = coordinator.recoveries.get_mut(&first.key).expect("one");
        recovery.receipts.push(receipt);
        recovery.failing.insert((third.to, third.range), STUCK);
        coordinator.on_reply(at(1), verified(first, 23), &mut out);
        assert_eq!(coordinator.recoveries[&first.key].failing.len(), 1);
        coordinator.on_reply(at(2), verified(second, 23), &mut out);
        assert!(coordinator.recoveries[&first.key].failing.is_empty());
    }

    #[test]
    fn a_denial_from_an_unknown_source_counts_against_every_copy_not_yet_told() {
        // Node 4 has verified the stretch and is on its way out of the
        // epoch's repair: three others have it too. Then comes the end of a
        // copy that nobody remembers, and says that its source lacks it.
        let mut coordinator = Coordinator::new(me(), among(23, 1, &[], |_, _| {}));
        let mut out = Vec::new();
        coordinator.on_view(at(0), among(23, 1, &[], |_, _| {}), &mut out);
        let call = verifications(&out)[0];
        let to = Incarnation {
            node: NodeId(4),
            boot_slot: Slot(8),
            ..call.to
        };
        let Reply::Range(made) = verified(RangeCall { to, ..call }, 23) else {
            unreachable!("a range reply");
        };
        let Ok(RangeDone::Verified(receipt)) = made.result else {
            unreachable!("a receipt");
        };
        let recovery = coordinator.recoveries.get_mut(&call.key).expect("one");
        recovery.untold.push((at(0), receipt));
        assert!(
            recovery
                .basis
                .iter()
                .all(|(_, known, _)| !known.contains(&to))
        );
        let result = Err(RangeError::Corrupt(call.range));
        let call = RangeCall { id: 9_001, ..call };
        let gone = Reply::Range(Box::new(RangeReply { call, result }));
        coordinator.on_reply(at(1), gone, &mut out);
        let recovery = &coordinator.recoveries[&call.key];
        assert!(recovery.untold.is_empty(), "{:?}", recovery.untold);
    }

    #[test]
    fn a_node_that_was_given_more_time_is_replaced_no_later() {
        // Node 3 uses up its time over and over, and is given more each time.
        // What the others have is on record, so that nothing else is due.
        let view = || among(23, 1, &[(1, 39, 40), (2, 39, 40)], |_, _| {});
        let mut coordinator = Coordinator::new(me(), view());
        let mut out = Vec::new();
        coordinator.on_view(at(0), view(), &mut out);
        let mut replaced = None;
        run(&mut coordinator, out, 200_000, |now, call, _| {
            match call.to.node.0 {
                1 | 2 => Some(verified(call, 23)),
                3 if now < 40_000 => {
                    let result = Err(RangeError::OutOfTime);
                    Some(Reply::Range(Box::new(RangeReply { call, result })))
                }
                3 => None,
                _ => {
                    replaced = replaced.or(Some(now));
                    None
                }
            }
        });
        assert_eq!(replaced, Some(60_000));
    }

    // Random numbers that are the same for the same seed.
    struct Dice(u64);

    impl Dice {
        fn below(&mut self, end: u64) -> u64 {
            self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            (z ^ (z >> 31)) % end
        }
    }

    // One coordinator that repairs offsets 11 to 40 on six simulated stores,
    // while records go bad, nodes come and go and answers come late, twice
    // or never.
    struct Stores {
        dice: Dice,
        now: u64,
        applied: u64,
        // What each node has, whether it is up, and its boot.
        held: BTreeMap<u64, BTreeSet<u64>>,
        up: BTreeMap<u64, bool>,
        boot: BTreeMap<u64, u64>,
        // Nodes that are given nothing new.
        full: BTreeSet<u64>,
        // The one whose disk completes nothing at the time, and those that
        // cannot read back what they are given.
        stuck: Option<u64>,
        spoil: BTreeSet<u64>,
        // Those that take long each time to read a stretch to its end.
        slow: BTreeSet<u64>,
        // The one that says what it has and serves nobody a copy of it.
        serves_none: Option<u64>,
        // Where each copy that was asked for comes from.
        sources: BTreeMap<u64, Incarnation>,
        // Whether something went on record that was not shown yet.
        news: bool,
        on_record: Vec<(u64, u64, u64)>,
        // Answers on their way, with the time at which they come.
        mail: Vec<(u64, Reply)>,
        coordinator: Coordinator,
        // The highest call number so far, that at the time of the last
        // denial that came of each node and offset, and the highest one by
        // which each was said to be held.
        calls: u64,
        denied: BTreeMap<(Incarnation, u64), u64>,
        proven: BTreeMap<(Incarnation, u64), u64>,
        recovered: bool,
    }

    impl Stores {
        fn view(&self) -> Arc<RegistryView> {
            among(self.applied, 3, &self.on_record, |node, view| {
                view.up = self.up[&node];
                view.boot = Some(Slot(self.boot[&node]));
                if self.full.contains(&node) {
                    match node {
                        4 => view.state = NodeState::Draining,
                        5 => view.weight = 0,
                        _ => view.roles = Roles::SEQUENCER,
                    }
                }
            })
        }

        fn new(seed: u64) -> Self {
            let mut dice = Dice(seed);
            let mut held: BTreeMap<u64, BTreeSet<u64>> = BTreeMap::new();
            for node in 1..=6_u64 {
                let some = dice.below(4);
                let has = |at: &u64, dice: &mut Dice| match some {
                    0 => true,
                    1 => false,
                    2 => at.is_multiple_of(2) == node.is_multiple_of(2),
                    _ => dice.below(8) > 0,
                };
                held.insert(node, (39..=40).filter(|at| has(at, &mut dice)).collect());
            }
            // Now and then a record is nowhere.
            if dice.below(10) == 0 {
                let lost = 39 + dice.below(2);
                for held in held.values_mut() {
                    held.remove(&lost);
                }
            }
            let full = (4..=6).filter(|_| dice.below(3) == 0).collect();
            let slow = (1..=6).filter(|_| dice.below(4) == 0).collect();
            let mut stores = Self {
                dice,
                now: 0,
                applied: 23,
                held,
                up: (1..=6).map(|node| (node, true)).collect(),
                boot: (1..=6).map(|node| (node, 4 + node)).collect(),
                full,
                stuck: None,
                spoil: BTreeSet::new(),
                slow,
                serves_none: None,
                sources: BTreeMap::new(),
                news: false,
                on_record: Vec::new(),
                mail: Vec::new(),
                coordinator: Coordinator::new(me(), handoff(3, Phase::Closing, 22, |_| {})),
                calls: 0,
                denied: BTreeMap::new(),
                proven: BTreeMap::new(),
                recovered: false,
            };
            stores.show();
            stores
        }

        fn show(&mut self) {
            self.applied += 1;
            let mut out = Vec::new();
            let view = self.view();
            self.coordinator.on_view(at(self.now), view, &mut out);
            self.take(out);
        }

        // What `call` to a node's store brings, now.
        fn answer(&mut self, call: RangeCall, source: Option<Incarnation>) -> Option<Reply> {
            let node = call.to.node.0;
            let current = self.boot[&node] == call.to.boot_slot.0;
            if !self.up[&node] || !current || self.stuck == Some(node) {
                return None;
            }
            let fails = |reason| {
                let result = Err(reason);
                Some(Reply::Range(Box::new(RangeReply { call, result })))
            };
            match self.dice.below(60) {
                0 => return fails(RangeError::Busy),
                1 => return fails(RangeError::OutOfTime),
                2 => return fails(RangeError::Unfinished),
                3 => return fails(RangeError::Behind { applied: Slot(20) }),
                4 if source.is_some() => return fails(RangeError::RepairBusy),
                _ => {}
            }
            let wanted: BTreeSet<u64> =
                (call.range.first().get()..=call.range.last().get()).collect();
            let from = source.map_or(node, |source| source.node.0);
            if self.stuck == Some(from) {
                return None;
            }
            if source.is_some() && self.serves_none == Some(from) {
                return fails(RangeError::Unfinished);
            }
            let gap = wanted.difference(&self.held[&from]).copied().next();
            if let Some(first) = gap {
                let run = (first..)
                    .take_while(|at| wanted.contains(at) && !self.held[&from].contains(at));
                let gap = OffsetRange::new(offset(first), offset(run.last().expect("one")));
                let gap = gap.expect("range");
                return match self.dice.below(2) {
                    0 => fails(RangeError::Unavailable(gap)),
                    _ => fails(RangeError::Corrupt(gap)),
                };
            }
            // What it has already is compared with that and not written anew.
            let writes = source.is_some() && !wanted.is_subset(&self.held[&node]);
            if writes && self.spoil.contains(&node) {
                return fails(RangeError::Corrupt(call.range));
            }
            self.held.get_mut(&node).expect("a node").extend(wanted);
            Some(verified(call, 23))
        }

        fn take(&mut self, out: Vec<Output>) {
            for output in out {
                let (call, source) = match output {
                    Output::Send {
                        request: Request::Verify(call),
                        ..
                    } => (call, None),
                    Output::Send {
                        request: Request::Repair(Repair { call, source }),
                        ..
                    } => {
                        let node = call.to.node.0;
                        assert!(!self.full.contains(&node), "node {node} is given a copy");
                        (call, Some(source))
                    }
                    Output::Send { .. } => continue,
                    Output::Propose(commands) => {
                        for command in commands {
                            self.propose(command);
                        }
                        continue;
                    }
                };
                self.calls = self.calls.max(call.id);
                if let Some(source) = source {
                    self.sources.insert(call.id, source);
                }
                if let Some(answer) = self.answer(call, source) {
                    let most = [10, 100, 3_000, 12_000][self.dice.below(4) as usize];
                    let read = matches!(&answer, Reply::Range(reply) if reply.result.is_ok());
                    let later = match read && self.slow.contains(&call.to.node.0) {
                        true => 6_000 + self.dice.below(3_000),
                        false => 1 + self.dice.below(most),
                    };
                    self.mail.push((self.now + later, answer));
                }
            }
            let due = self.coordinator.next_deadline();
            assert!(
                due.is_none_or(|due| due > at(self.now)),
                "due since {due:?}"
            );
        }

        // Every holder said so in answer to a later call than the last one
        // to anybody at the time when it, or who copied from it, said that
        // a part of it is gone.
        fn none_is_denied(&self, receipts: &[RepairReceipt]) {
            for receipt in receipts {
                for range in &receipt.ranges {
                    for offset in range.first().get()..=range.last().get() {
                        let held = (receipt.holder, offset);
                        let (proven, denied) = (self.proven.get(&held), self.denied.get(&held));
                        assert!(proven > denied, "{held:?} is gone");
                    }
                }
            }
        }

        fn propose(&mut self, command: Command) {
            match command {
                Command::Repaired { receipts, .. } => {
                    self.none_is_denied(&receipts);
                    for receipt in receipts {
                        let holder = receipt.holder;
                        for range in receipt.ranges {
                            let copy = (holder.node.0, range.first().get(), range.last().get());
                            if !self.on_record.contains(&copy) {
                                self.on_record.push(copy);
                                self.news = true;
                            }
                        }
                    }
                }
                Command::Recovered { receipts, .. } => {
                    self.none_is_denied(&receipts);
                    for offset in 39..=40 {
                        let has = |receipt: &&RepairReceipt| {
                            receipt
                                .ranges
                                .iter()
                                .any(|r| r.contains(self::offset(offset)))
                        };
                        let holders: BTreeSet<Incarnation> =
                            receipts.iter().filter(has).map(|r| r.holder).collect();
                        assert!(holders.len() >= 3, "{offset} is on {holders:?} only");
                    }
                    self.recovered = true;
                }
                _ => {}
            }
        }

        // The next thing that is due: an answer, or the coordinator's timer.
        fn go_on(&mut self) {
            if std::mem::take(&mut self.news) {
                return self.show();
            }
            let due = self.coordinator.next_deadline();
            let due = due.map(|due| due.as_nanos().div_ceil(1_000_000));
            let mail = self.mail.iter().map(|(at, _)| *at).min();
            let Some(next) = due.into_iter().chain(mail).min() else {
                return;
            };
            self.now = self.now.max(next);
            let mut out = Vec::new();
            let Some(place) = self.mail.iter().position(|(at, _)| *at <= self.now) else {
                self.coordinator.on_timeout(at(self.now), &mut out);
                return self.take(out);
            };
            let (_, reply) = self.mail.swap_remove(place);
            if let Reply::Range(reply) = &reply {
                let RangeReply { call, result } = &**reply;
                let through = |range: &OffsetRange| range.first().get()..=range.last().get();
                match result {
                    Ok(_) => {
                        for offset in through(&call.range) {
                            let known = self.proven.entry((call.to, offset)).or_default();
                            *known = call.id.max(*known);
                        }
                    }
                    Err(RangeError::Unavailable(gap) | RangeError::Corrupt(gap)) => {
                        let source = self.sources.get(&call.id);
                        let holder = *source.unwrap_or(&call.to);
                        for offset in through(gap) {
                            self.denied.insert((holder, offset), self.calls);
                        }
                    }
                    Err(_) => {}
                }
            }
            self.coordinator.on_reply(at(self.now), reply, &mut out);
            self.take(out);
        }

        fn disturb(&mut self) {
            let node = 1 + self.dice.below(6);
            match self.dice.below(8) {
                7 => self.serves_none = Some(node).filter(|_| self.dice.below(3) > 0),
                5 => self.stuck = Some(node).filter(|_| self.dice.below(3) > 0),
                6 if !self.spoil.remove(&node) => {
                    self.spoil.insert(node);
                }
                0 => {
                    let lost = 39 + self.dice.below(2);
                    self.held.get_mut(&node).expect("a node").remove(&lost);
                }
                1 => {
                    self.up.insert(node, false);
                }
                2 | 3 if !self.up[&node] => {
                    self.up.insert(node, true);
                    self.boot.insert(node, 100 + self.applied);
                }
                4 if !self.mail.is_empty() => {
                    let any = self.dice.below(self.mail.len() as u64) as usize;
                    let (at, reply) = self.mail[any].clone();
                    match self.dice.below(2) {
                        0 => drop(self.mail.swap_remove(any)),
                        _ => self.mail.push((at + self.dice.below(20_000), reply)),
                    }
                }
                _ => {}
            }
            self.show();
        }
    }

    // Whether it was recovered in the case of `seed`. It has to be where all
    // of it is there, and enough stores work.
    fn repaired(seed: u64) -> bool {
        let mut stores = Stores::new(seed);
        for _ in 0..40 {
            if stores.dice.below(4) == 0 {
                stores.disturb();
            }
            stores.go_on();
        }
        // Everybody is back but for one at times, and nothing breaks any
        // more. A disk that is stuck or spoils its copies stays so, and a
        // node that serves none.
        let gone = stores.dice.below(12);
        for node in 1..=6 {
            if node == gone {
                stores.up.insert(node, false);
            } else if !stores.up[&node] {
                stores.up.insert(node, true);
                stores.boot.insert(node, 200 + stores.applied + node);
            }
        }
        stores.recovered = false;
        stores.show();
        let working: Vec<u64> = (1..=6)
            .filter(|node| stores.stuck != Some(*node) && *node != gone)
            .collect();
        let has = |node: &u64, at: u64| stores.held[node].contains(&at);
        let serves = |node: &u64| stores.serves_none != Some(*node);
        let there = |at: u64| working.iter().any(|node| serves(node) && has(node, at));
        // A node that can be given nothing new counts if it has all of it.
        let whole = |node: &u64| has(node, 39) && has(node, 40);
        let given = |node: &u64| !stores.spoil.contains(node) && !stores.full.contains(node);
        let can = |node: &&u64| given(node) || whole(node);
        let all = there(39) && there(40) && working.iter().filter(can).count() >= 3;
        let until = stores.now + 600_000;
        let mut turns = 0..5_000;
        while stores.now < until && !stores.recovered {
            assert!(turns.next().is_some(), "seed {seed}: nothing is due");
            stores.go_on();
        }
        // It can also have ended with the word of stores that lost it since.
        let recovered = stores.recovered;
        assert!(
            recovered || !all,
            "seed {seed}: {:?}, {:?} is stuck, {:?} spoil their copies, {:?} serves none, {gone} is gone",
            stores.held,
            stores.stuck,
            stores.spoil,
            stores.serves_none
        );
        recovered
    }

    #[test]
    fn a_repair_ends_wherever_the_records_are_and_whatever_happened_before() {
        let (seeds, parts) = (600, 4);
        let recovered: usize = std::thread::scope(|scope| {
            let part = |first| {
                let seeds = (first..seeds).step_by(parts);
                scope.spawn(move || seeds.filter(|seed| repaired(*seed)).count())
            };
            let parts: Vec<_> = (0..parts as u64).map(part).collect();
            let done = parts.into_iter().map(|part| part.join().expect("a part"));
            done.sum()
        });
        let lost = 600 - recovered;
        assert!(recovered > 300 && lost > 10, "{recovered} and {lost}");
    }

    #[test]
    fn only_a_node_that_can_keep_a_copy_is_a_spare() {
        // Node 4 holds no data by its roles, node 5 is on its way out, and
        // node 6 is down. Nobody can stand in for node 3. The first two may
        // have a copy all the same, and are asked.
        let mut nodes = (*with_others(23, false).nodes).clone();
        nodes.get_mut(&NodeId(4)).expect("node 4").roles = Roles::SEQUENCER;
        nodes.get_mut(&NodeId(5)).expect("node 5").state = NodeState::Draining;
        nodes.get_mut(&NodeId(6)).expect("node 6").up = false;
        let mut view = (*with_others(23, false)).clone();
        view.nodes = Arc::new(nodes);
        let view = Arc::new(view);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        assert_eq!(asked_nodes(&out), [1, 2, 3, 4, 5]);
        let calls = verifications(&out);
        out.clear();
        for call in &calls {
            let answer = match call.to.node.0 {
                1 | 2 => verified(*call, 23),
                _ => lacks(*call),
            };
            coordinator.on_reply(at(1), answer, &mut out);
        }
        assert!(copies(&out).iter().all(|(node, _)| *node == 3), "{out:?}");
        // Somebody else had node 5 make one before it was on its way out,
        // and it ends now. It is asked again, and that is enough.
        out.clear();
        coordinator.on_timeout(at(5_001), &mut out);
        let again = verifications(&out);
        assert_eq!(asked_nodes(&out), [4, 5]);
        out.clear();
        coordinator.on_reply(at(5_002), verified(again[1], 23), &mut out);
        // What it had to tell before is out still.
        coordinator.on_timeout(at(6_002), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [.., Command::Recovered { .. }]),
            "{commands:?}"
        );
    }

    #[test]
    fn what_a_banned_boot_answered_is_dropped_and_its_node_is_asked_again() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        coordinator.on_reply(at(10), Reply::Sealed(answer(2, false, 50)), &mut out);
        assert_eq!(proposals(&out).len(), 1);
        // Before the registry has taken that fence, the boot that gave it
        // is banned with another epoch it held. The registry takes its
        // word from nobody now, so nothing is proposed on it any more,
        // and its node is asked with the others: its next boot may answer.
        let view = with_nodes(
            handoff(3, Phase::Closing, 23, |_| {}),
            &[(2, second_banned(None))],
        );
        out.clear();
        coordinator.on_view(at(20), view, &mut out);
        coordinator.on_timeout(at(10_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        assert_eq!(seals(&out), [(1, 9), (2, 9), (3, 9)]);
        // What that boot still says is not taken either.
        out.clear();
        coordinator.on_reply(at(10_010), Reply::Sealed(answer(2, false, 50)), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        // The next boot of the node holds the same store, and its word
        // counts.
        let mut again = answer(2, false, 50);
        again.fence.answered_by = incarnation(2, 30);
        coordinator.on_reply(at(10_020), Reply::Sealed(again), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Fenced { answers, .. }] if answers.len() == 1),
            "{commands:?}"
        );
    }

    #[test]
    fn what_a_blocked_node_answered_is_dropped_until_it_is_let_in_again() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        coordinator.on_reply(at(10), Reply::Sealed(answer(2, false, 50)), &mut out);
        assert_eq!(proposals(&out).len(), 1);
        // One answer of a node that is shut out has the registry refuse the
        // whole command, with what the others said in it.
        let blocked = NodeView {
            state: NodeState::Blocked,
            ..node_view(false, 6)
        };
        let view = with_nodes(handoff(3, Phase::Closing, 23, |_| {}), &[(2, blocked)]);
        out.clear();
        coordinator.on_view(at(20), view, &mut out);
        coordinator.on_reply(at(30), Reply::Sealed(answer(2, false, 50)), &mut out);
        coordinator.on_timeout(at(10_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        // The same boot counts again once the node is let in.
        let view = handoff(3, Phase::Closing, 24, |_| {});
        let view = with_nodes(view, &[(2, node_view(true, 6))]);
        out.clear();
        coordinator.on_view(at(10_010), view, &mut out);
        coordinator.on_timeout(at(20_000), &mut out);
        assert!(seals(&out).contains(&(2, 9)), "{out:?}");
        coordinator.on_reply(at(20_010), Reply::Sealed(answer(2, false, 50)), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Fenced { answers, .. }] if answers.len() == 1),
            "{commands:?}"
        );
    }

    #[test]
    fn the_wait_that_starts_anew_after_a_ban_has_a_deadline_of_its_own() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        // A dirty answer ends the wait for clean ones. Then the boot that
        // gave it is banned, and no answer is left.
        coordinator.on_reply(at(10), Reply::Sealed(answer(2, false, 50)), &mut out);
        let view = with_nodes(
            handoff(3, Phase::Closing, 23, |_| {}),
            &[(2, second_banned(Some(30)))],
        );
        coordinator.on_view(at(20), view, &mut out);
        for ms in [500, 1_000, 1_500] {
            coordinator.on_timeout(at(ms), &mut out);
        }
        // A clean answer of another member starts the wait anew. It ends
        // half a second later, and the coordinator asks to be called
        // then, not at the next round of asking.
        out.clear();
        coordinator.on_reply(at(1_510), Reply::Sealed(answer(3, true, 100)), &mut out);
        coordinator.on_timeout(at(2_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        assert_eq!(coordinator.next_deadline(), Some(at(2_010)));
        coordinator.on_timeout(at(2_010), &mut out);
        let commands = proposals(&out).pop().expect("a proposal");
        assert!(
            matches!(&commands[..], [Command::Decided { .. }]),
            "{commands:?}"
        );
    }

    #[test]
    fn a_banned_boot_is_not_asked_to_verify_and_its_receipt_is_not_carried() {
        // Three members hold a decided epoch. The second verifies its
        // stretch, and then the boot that did is banned.
        let view = handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let calls = verifications(&out);
        coordinator.on_reply(at(1), verified(calls[0], 23), &mut out);
        coordinator.on_reply(at(2), verified(calls[1], 23), &mut out);
        let view = with_nodes(
            handoff(3, Phase::Decided, 24, decided(40, Vec::new(), 38)),
            &[(2, second_banned(None))],
        );
        out.clear();
        coordinator.on_view(at(3), view, &mut out);
        // The third member's word completes nothing: the second's is gone,
        // and the boot that gave it is not asked for another.
        coordinator.on_reply(at(4), verified(calls[2], 23), &mut out);
        coordinator.on_timeout(at(10_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
        let asked = verifications(&out);
        assert!(
            asked.iter().all(|call| call.to.node != NodeId(2)),
            "{out:?}"
        );
        // The node's next boot is asked.
        let view = with_nodes(
            handoff(3, Phase::Decided, 31, decided(40, Vec::new(), 38)),
            &[(2, second_banned(Some(30)))],
        );
        out.clear();
        coordinator.on_view(at(10_100), view, &mut out);
        let asked: Vec<Incarnation> = verifications(&out).iter().map(|call| call.to).collect();
        assert_eq!(asked, [incarnation(2, 30)]);
    }

    #[test]
    fn an_end_with_nothing_uncertain_does_not_wait_for_a_member_nobody_speaks_for() {
        // Commit and durable evidence both reach the end, so no copy has
        // to be verified. The second member's boot is banned and its node
        // may never start again.
        let view = with_nodes(
            handoff(3, Phase::Decided, 23, decided(40, Vec::new(), 40)),
            &[(2, second_banned(None))],
        );
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        assert_eq!(
            out,
            [Output::Propose(vec![Command::Recovered {
                key: key(0, 1),
                decided_at: Slot(23),
                version: 0,
                receipts: Vec::new(),
            }])]
        );
    }

    #[test]
    fn a_stop_receipt_of_a_banned_sequencer_is_dropped() {
        // The end is fixed with a loss, so the old sequencer's stop has to
        // be proven. It answers that it stopped.
        let loss = LossRange::unknown_tail(offset(41)).expect("tail");
        let view = booted(handoff(1, Phase::Decided, 23, decided(40, vec![loss], 38)));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let stopped = Reply::Stopped {
            key: key(0, 1),
            sequencer: old_sequencer(),
            committed: offset(38),
        };
        coordinator.on_reply(at(1), stopped.clone(), &mut out);
        assert!(matches!(
            &proposals(&out)[..],
            [commands] if matches!(&commands[..], [Command::StopSequencer { .. }])
        ));
        // Before the registry has taken the receipt, the boot that gave
        // it is banned. Its word proves nothing any more, held or new.
        let banned = NodeView {
            banned: vec![old_sequencer()],
            ..node_view(true, 20)
        };
        let view = with_nodes(
            handoff(1, Phase::Decided, 24, decided(40, vec![loss], 38)),
            &[(1, banned)],
        );
        out.clear();
        coordinator.on_view(at(2), view, &mut out);
        coordinator.on_timeout(at(10_000), &mut out);
        coordinator.on_reply(at(10_001), stopped, &mut out);
        coordinator.on_timeout(at(20_000), &mut out);
        assert!(proposals(&out).is_empty(), "{out:?}");
    }

    // After a timeout nothing may stay due: a deadline at or before `now`
    // would have the host call straight back.
    fn nothing_stays_due(coordinator: &Coordinator, now: MonoTime) {
        let next = coordinator.next_deadline();
        assert!(next.is_none_or(|due| due > now), "{next:?} at {now:?}");
    }

    #[test]
    fn the_wait_for_clean_answers_ends_when_every_member_answered_clean() {
        let view = handoff(3, Phase::Closing, 22, |_| {});
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        for node in 1..=3 {
            coordinator.on_reply(
                at(9 + node),
                Reply::Sealed(answer(node, true, 100)),
                &mut out,
            );
        }
        assert_eq!(proposals(&out).len(), 1);
        // The registry is slow to apply it. The wait that started with the
        // first answer runs out meanwhile and must not stay due.
        out.clear();
        coordinator.on_timeout(at(510), &mut out);
        assert!(proposals(&out).is_empty());
        nothing_stays_due(&coordinator, at(510));
        // The proposal is repeated after its pause, which is timed anew.
        coordinator.on_timeout(at(1_012), &mut out);
        assert_eq!(proposals(&out).len(), 1);
        assert_eq!(coordinator.next_deadline(), Some(at(2_012)));
    }

    #[test]
    fn a_stop_that_was_applied_leaves_no_deadline_behind() {
        let loss = LossRange::unknown_tail(offset(41)).expect("tail");
        let view = handoff(1, Phase::Decided, 23, decided(40, vec![loss], 38));
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let stop = Stop {
            key: key(0, 1),
            sequencer: old_sequencer(),
            required_slot: Slot(9),
        };
        coordinator.on_reply(at(1), exited(me(), &stop).expect("earlier boot"), &mut out);
        assert!(matches!(
            &proposals(&out)[..],
            [commands] if matches!(&commands[..], [Command::StopSequencer { .. }])
        ));
        // The stop is applied. The epoch stays decided: its copies are
        // still being verified.
        let stopped = handoff(1, Phase::Decided, 24, |epoch| {
            decided(40, vec![loss], 38)(epoch);
            epoch.stopped = true;
        });
        out.clear();
        coordinator.on_view(at(2), stopped, &mut out);
        coordinator.on_timeout(at(1_001), &mut out);
        assert!(proposals(&out).is_empty());
        nothing_stays_due(&coordinator, at(1_001));
        coordinator.on_timeout(at(60_000), &mut out);
        nothing_stays_due(&coordinator, at(60_000));
    }

    // The same for a node that copies in the place of one that is away.
    #[test]
    fn a_spare_for_an_old_epoch_is_a_boot_of_today() {
        let before = GenerationId([9; 16]);
        let mut view = (*with_others(24, false)).clone();
        let mut cluster = (*view.cluster).clone();
        cluster.generations = vec![before, me().generation];
        cluster.begins = vec![Slot(0), Slot(1)];
        view.cluster = Arc::new(cluster);
        let mut shard = (*view.shards[0]).clone();
        let epoch = Arc::make_mut(&mut shard.epochs[0]);
        epoch.key.generation = before;
        epoch.sequencer.generation = before;
        for replica in &mut epoch.replicas {
            replica.generation = before;
        }
        view.shards = vec![Arc::new(shard)];
        let view = Arc::new(view);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        assert_eq!(asked_nodes(&out), [1, 2, 3, 4]);
        for call in verifications(&out) {
            assert_eq!(call.to.generation, me().generation, "{call:?}");
        }
    }

    // An epoch of the generation before, decided, and members that run in the
    // one of today.
    #[test]
    fn the_copies_of_an_old_epoch_are_asked_of_the_boots_of_today() {
        let before = GenerationId([9; 16]);
        let old = |inc: Incarnation| Incarnation {
            generation: before,
            ..inc
        };
        let mut view = (*handoff(3, Phase::Decided, 30, |epoch| {
            epoch.key.generation = before;
            epoch.sequencer = old(epoch.sequencer);
            for replica in &mut epoch.replicas {
                *replica = old(*replica);
            }
            epoch.superseded = Some(Slot(9));
            epoch.decision = Some(Decision {
                decided_at: Slot(25),
                version: 0,
                end: offset(10),
                losses: Vec::new(),
                sources: Vec::new(),
                retained_bytes: Some(0),
            });
        }))
        .clone();
        let mut cluster = (*view.cluster).clone();
        cluster.generations = vec![before, me().generation];
        cluster.begins = vec![Slot(0), Slot(10)];
        view.cluster = Arc::new(cluster);
        let view = with_nodes(
            Arc::new(view),
            &[
                (1, node_view(true, 20)),
                (2, node_view(true, 21)),
                (3, node_view(true, 22)),
            ],
        );
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let asked: Vec<Incarnation> = out
            .iter()
            .filter_map(|output| match output {
                Output::Send {
                    request: Request::Verify(call),
                    ..
                } => Some(call.to),
                _ => None,
            })
            .collect();
        assert_eq!(asked.len(), 3);
        for boot in asked {
            assert_eq!(boot.generation, me().generation, "{boot:?} never ran");
        }
        let calls = verifications(&out);
        out.clear();
        for (n, call) in calls.into_iter().enumerate() {
            coordinator.on_reply(at(10 + n as u64), verified(call, 25), &mut out);
        }
        let commands = proposals(&out);
        assert!(
            commands
                .iter()
                .flatten()
                .any(|c| matches!(c, Command::Recovered { .. })),
            "{commands:?}"
        );
    }

    #[test]
    fn an_old_epoch_is_sealed_by_the_boots_of_today() {
        let before = GenerationId([9; 16]);
        let old = |inc: Incarnation| Incarnation {
            generation: before,
            ..inc
        };
        let mut view = (*handoff(3, Phase::Closing, 30, |epoch| {
            epoch.key.generation = before;
            epoch.sequencer = old(epoch.sequencer);
            for replica in &mut epoch.replicas {
                *replica = old(*replica);
            }
        }))
        .clone();
        let mut cluster = (*view.cluster).clone();
        cluster.generations = vec![before, me().generation];
        cluster.begins = vec![Slot(0), Slot(10)];
        view.cluster = Arc::new(cluster);
        let nodes = [
            (1, node_view(true, 20)),
            (2, node_view(true, 21)),
            (3, node_view(true, 22)),
        ];
        let view = with_nodes(Arc::new(view), &nodes);
        let mut coordinator = Coordinator::new(me(), Arc::clone(&view));
        let mut out = Vec::new();
        coordinator.on_view(at(0), view, &mut out);
        let asked = out
            .iter()
            .filter(|o| {
                matches!(
                    o,
                    Output::Send {
                        request: Request::Seal(_),
                        ..
                    }
                )
            })
            .count();
        assert_eq!(asked, 3);
        out.clear();
        for node in 1..=3 {
            let mut told = answer(node, true, 100);
            told.fence.key.generation = before;
            told.fence.member = old(told.fence.member);
            told.fence.answered_by = incarnation(node, 19 + node);
            coordinator.on_reply(at(10 + node), Reply::Sealed(told), &mut out);
        }
        let commands = proposals(&out);
        assert!(!commands.is_empty());
    }
}
