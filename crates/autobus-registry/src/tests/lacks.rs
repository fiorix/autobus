//! What nodes lack of what is on record for them, and which copies count.

use std::collections::BTreeSet;

use autobus_core::registry::{Concern, Lacks, MAX_LACKS, Phase};

use super::retention::{cursor, force, hand_over, members, short_lived, trim};
use super::rewrite::{plan, recovered as go_on};
use super::shut_out::{block, remove};
use super::*;
use crate::SnapshotError;
use crate::record::Record;
use crate::state::{Node, State};

/// A word on one epoch.
pub(super) type Said<'a> = (EpochKey, &'a [OffsetRange]);

impl Rig {
    /// What `node` says that it lacks by what is on record now, and whether
    /// that is all there is to say.
    pub(super) fn compared(&self, node: u64, said: &[Said<'_>], is_whole: bool) -> Command {
        let words = said.iter().map(|(key, ranges)| Lacks {
            key: *key,
            ranges: ranges.to_vec(),
            seen: self.epoch(*key).lacks_said(NodeId(node)),
        });
        Command::Compared {
            holder: self.incarnation(node),
            epochs: words.collect(),
            whole: is_whole.then_some(self.applied()),
        }
    }

    /// `node` has compared everything, and lacks what it says here.
    pub(super) fn compare(&mut self, node: u64, said: &[Said<'_>]) {
        let command = self.compared(node, said, true);
        assert_eq!(self.by(node, command), Ok(Applied::Compared));
        assert!(self.has_compared(node), "node {node}");
    }

    /// Every node that runs and has not compared yet does, and lacks nothing.
    pub(super) fn compare_all(&mut self) {
        let view = self.view();
        let waits = view.nodes.iter().filter(|(_, n)| n.up && !n.compared);
        for (id, _) in waits {
            self.compare(id.0, &[]);
        }
    }

    pub(super) fn has_compared(&self, node: u64) -> bool {
        self.view().nodes[&NodeId(node)].compared
    }

    fn lacks(&self, key: EpochKey, node: u64) -> (Vec<OffsetRange>, Slot) {
        let (epoch, node) = (self.epoch(key), NodeId(node));
        (epoch.lacks(node).to_vec(), epoch.lacks_said(node))
    }

    /// How many others surely have what `node` would take along, or `None`
    /// if it would be the last one that has some of it.
    fn left_without(&self, node: u64) -> Option<u32> {
        let mut rig = self.clone();
        let command = remove(node, rig.changed(node), false);
        let concerns = match rig.run(command) {
            Err(Rejected::Unsafe { concerns }) => concerns,
            other => panic!("{other:?}"),
        };
        let last = Concern::TakesLastCopy { shards: 1 };
        match concerns[..] {
            [Concern::HasCopies { left, .. }] => Some(left),
            [first, Concern::HasCopies { left: 0, .. }] if first == last => None,
            _ => panic!("{concerns:?}"),
        }
    }
}

/// `registry` as if no node had ever said what it lacks, if one has.
pub(super) fn deaf(registry: &Registry) -> Option<Registry> {
    let state = registry.state()?;
    let mut epochs = state.shards.iter().flat_map(|shard| &shard.epochs);
    let has_heard = epochs.any(|epoch| !epoch.lacking.is_empty())
        || state.nodes.values().any(Node::has_compared);
    has_heard.then(|| {
        let mut deaf = registry.clone();
        deaf.edit(forget_words);
        deaf
    })
}

/// What nodes lack only matters to an operator who takes one of them away.
/// Whatever else happens is the same if nobody ever said it, with the same
/// ends and the same losses.
pub(super) fn compare_deaf(
    (registry, entry): (&Registry, &Entry),
    (deaf, same): (&Registry, &Entry),
) {
    let is_warning = |outcome: &Outcome| matches!(outcome, Err(Rejected::Unsafe { .. }));
    if entry.outcomes.iter().chain(&same.outcomes).any(is_warning) {
        return;
    }
    assert_eq!(entry.outcomes, same.outcomes);
    let (is, would_be) = (without_words(registry), without_words(deaf));
    assert!(is == would_be, "{is:?} would be {would_be:?}");
}

/// The state of `registry` as if no node had ever said what it lacks, or
/// anything else. Where the shards should lie is looked at again whenever
/// anything about a node changes, so how far that is goes as well.
pub(super) fn without_words(registry: &Registry) -> Option<State> {
    let mut state = registry.state()?.clone();
    forget_words(&mut state);
    state.in_place = 0;
    for node in state.nodes.values_mut() {
        node.record = Record::default();
    }
    Some(state)
}

fn forget_words(state: &mut State) {
    for node in state.nodes.values_mut() {
        node.to_compare = None;
    }
    for shard in state.shards.iter_mut() {
        for epoch in &mut shard.epochs {
            Arc::make_mut(epoch).lacking.clear();
        }
    }
}

/// A cluster in which three nodes that drain have ten records of an epoch
/// that is recovered, and none of them has a part in the open one. Nobody has
/// compared yet.
fn three_holders() -> (Rig, EpochKey, [u64; 3]) {
    let mut rig = short_lived(3, 1, 7);
    let key = rig.current();
    let nodes = members(&rig, key);
    let voter = (1..=7).find(|node| !nodes.contains(node)).expect("four");
    rig.hand_votes(&[voter as u32]);
    hand_over(&mut rig, 10);
    rig.limit(1, 0);
    for node in &nodes {
        rig.drain(*node, true).expect("drains");
    }
    for _ in 0..8 {
        rig.tick(1).expect("ticks");
        rig.finish_all();
    }
    assert!(nodes.iter().all(|node| rig.held_by(*node).is_empty()));
    let nodes = nodes.try_into().expect("three members");
    (rig, key, nodes)
}

#[test]
fn a_copy_counts_once_its_node_has_compared() {
    let (mut rig, key, [a, b, c]) = three_holders();
    assert!((1..=7).all(|node| !rig.has_compared(node)));
    assert_eq!(rig.left_without(c), None);
    // Those that hold nothing add nothing.
    let others = (1..=7).filter(|node| ![a, b, c].contains(node));
    others.for_each(|node| rig.compare(node, &[]));
    assert_eq!(rig.left_without(c), None);
    rig.compare(a, &[]);
    assert_eq!(rig.left_without(c), Some(1));
    rig.compare(b, &[]);
    assert_eq!(rig.left_without(c), Some(2));
    // Whether the one that goes has compared is no matter.
    assert!(!rig.has_compared(c));
    assert_eq!(rig.left_without(a), Some(1));

    // The next process begins anew, and what the last one says is late.
    let late = rig.compared(a, &[(key, &[])], true);
    let early = rig.applied();
    rig.boot(a);
    assert!(!rig.has_compared(a));
    assert_eq!(rig.left_without(c), Some(1));
    let stale = Err(Rejected::StaleIncarnation {
        current: Some(rig.applied()),
    });
    assert_eq!(rig.by(a, late.clone()), stale);
    let Command::Compared { holder, .. } = late else {
        unreachable!("made above")
    };
    assert_eq!(rig.apply(Some(holder), late), stale);
    // What was on record before it began is not all.
    let command = Command::Compared {
        holder: rig.incarnation(a),
        epochs: Vec::new(),
        whole: Some(early),
    };
    assert_eq!(rig.by(a, command), Ok(Applied::Compared));
    assert!(!rig.has_compared(a));
    rig.compare(a, &[]);
    assert_eq!(rig.left_without(c), Some(2));

    // One that is down does not count, whatever it said.
    rig.down(a).expect("stops");
    assert!(rig.has_compared(a));
    assert_eq!(rig.left_without(c), Some(1));
}

#[test]
fn what_a_node_lacks_is_no_copy_and_no_reason_to_give_a_record_up() {
    let (mut rig, key, [a, b, c]) = three_holders();
    rig.compare_all();
    let all = BTreeSet::from([a, b, c].map(NodeId));
    let stop = rig.stop(key, 0);
    let voter = rig.speaker().expect("somebody runs");
    rig.apply(Some(voter), stop).expect("it stopped");
    let still_named = |rig: &Rig| {
        assert_eq!(rig.epoch(key).may_hold(range(1, 10)), all);
        let mut command = force(rig, key, range(3, 3));
        if let Command::ForceEnd { gone, .. } = &mut command {
            *gone = vec![rig.incarnation(c)];
        }
        let refused = Err(Rejected::IncompleteEvidence {
            missing: Vec::from_iter(BTreeSet::from([a, b].map(NodeId))),
        });
        assert_eq!(rig.clone().run(command), refused);
    };
    still_named(&rig);
    // Everything is somewhere else, though nobody else has all of it.
    rig.compare(a, &[(key, &[range(1, 2), range(4, 4)])]);
    rig.compare(b, &[(key, &[range(3, 3), range(5, 10)])]);
    assert_eq!(rig.left_without(c), Some(1));
    still_named(&rig);
    // The third record is not.
    rig.compare(a, &[(key, &[range(3, 4)])]);
    assert_eq!(rig.left_without(c), None);
    assert_eq!(rig.left_without(a), Some(1));
    still_named(&rig);
    // Its own word does not make it any less the last one.
    rig.compare(c, &[(key, &[range(1, 10)])]);
    assert_eq!(rig.left_without(c), None);
    let named = rig.changed(c);
    let Err(Rejected::Unsafe { concerns }) = rig.clone().run(remove(c, named, true)) else {
        panic!("nobody else has it");
    };
    assert_eq!(concerns[0], Concern::TakesLastCopy { shards: 1 });
    still_named(&rig);
    // Whoever has it again says so, and stays on the list for the slot.
    rig.compare(a, &[(key, &[])]);
    assert_eq!(rig.lacks(key, a), (vec![], rig.applied()));
    assert_eq!(rig.left_without(c), Some(1));
    rig.compare(b, &[(key, &[])]);
    assert_eq!(rig.left_without(c), Some(2));
    let epoch = rig.epoch(key);
    let listed = epoch.lacking.iter().map(|said| said.node);
    assert_eq!(BTreeSet::from_iter(listed), all);
}

/// A receipt of a copy is not the word of the node on all that it has.
#[test]
fn a_receipt_takes_nothing_back() {
    let (mut rig, key, [a, b, c]) = three_holders();
    rig.compare_all();
    rig.compare(a, &[(key, &[range(3, 4)])]);
    rig.down(b).expect("stops");
    assert_eq!(rig.left_without(c), None);
    let command = rig.repaired(key, &[(a, &[range(1, 10)])]);
    let voter = rig.speaker();
    assert_eq!(rig.apply(voter, command), Ok(Applied::Repaired));
    assert_eq!(rig.left_without(c), None);
    // Nor does it ask the node to look again: it is a word of its own.
    assert!(rig.has_compared(a));
    rig.compare(a, &[(key, &[])]);
    assert_eq!(rig.left_without(c), Some(1));

    // A copy that somebody else made counts like the first ones.
    let spare = (1..=7).find(|node| ![a, b, c].contains(node));
    let spare = spare.expect("four");
    let command = rig.repaired(key, &[(spare, &[range(1, 10)])]);
    assert_eq!(rig.apply(voter, command), Ok(Applied::Repaired));
    assert!(rig.has_compared(spare));
    assert_eq!(rig.left_without(c), Some(2));
    // Even one that is not on record yet can be damaged by then.
    rig.boot(spare);
    rig.compare(spare, &[(key, &[range(10, 10)])]);
    assert_eq!(rig.left_without(c), Some(1));
}

#[test]
fn a_node_that_never_ran_has_not_compared() {
    let rig = Rig::cold(bootstrap(1, 1), vec![plain_node()]);
    assert_eq!([1, 2].map(|node| rig.has_compared(node)), [false; 2]);
}

/// Its process still runs, and the epoch ended without it. It can have all of
/// it, but nobody ever said so.
#[test]
fn a_member_that_nobody_heard_from_has_what_is_on_record() {
    let (mut rig, key, [old, other, last]) = started_again();
    let command = rig.decided(key, &[(other, tail(true, 5, 0))]);
    rig.by(other, command).expect("one is enough");
    let spares = (1..=5).filter(|node| ![old, other, last].contains(node));
    let whole = [range(1, 5)];
    let copies: Vec<(u64, &[OffsetRange])> = spares
        .chain([other])
        .map(|node| (node, &whole[..]))
        .collect();
    let command = rig.recovered(key, &copies);
    rig.by(other, command).expect("three have it");
    assert_eq!(rig.epoch(key).on_record(NodeId(last)), []);
    assert!((1..=5).all(|node| rig.has_compared(node)));
    let state = rig.registry.state().expect("a cluster");
    let epoch = &state.shards[0].epochs[0];
    let sure = |node| epoch.sure_copies(&rig.epoch(key), rig.incarnation(node));
    assert_eq!((sure(other), sure(last)), (whole.to_vec(), vec![]));
}

#[test]
fn a_late_word_changes_nothing() {
    let (mut rig, key, [a, ..]) = three_holders();
    let other = hand_over(&mut rig, 5);
    let start = rig.clone();
    let said = |rig: &Rig, node: u64| [rig.lacks(key, node), rig.lacks(other, node)];
    let first = rig.compared(a, &[(key, &[range(1, 1)])], false);
    let second = rig.compared(a, &[(key, &[range(2, 2)]), (other, &[range(3, 3)])], true);
    // Neither has seen the other. The one that comes first counts, and what
    // is late in the second does not keep back the rest of it.
    assert_eq!(rig.by(a, first.clone()), Ok(Applied::Compared));
    let at = rig.applied();
    assert_eq!(rig.by(a, second.clone()), Ok(Applied::Compared));
    let now = [(vec![range(1, 1)], at), (vec![range(3, 3)], rig.applied())];
    assert_eq!(said(&rig, a), now);
    // But then the node has not said all that there is to say.
    assert!(!rig.has_compared(a));
    let bytes = rig.state_bytes();
    for late in [&first, &second, &second, &first] {
        assert_eq!(rig.by(a, late.clone()), Ok(Applied::Compared));
        assert_eq!(
            (said(&rig, a), rig.state_bytes()),
            (now.clone(), bytes.clone())
        );
    }
    let entry = rig.entry(Some(rig.incarnation(a)), vec![first.clone()]);
    assert_eq!(
        (entry.changed.shards, entry.changed.nodes),
        (vec![], vec![])
    );

    let mut rig = start;
    assert_eq!(rig.by(a, second), Ok(Applied::Compared));
    let at = rig.applied();
    assert!(rig.has_compared(a));
    assert_eq!(rig.by(a, first), Ok(Applied::Compared));
    let now = [(vec![range(2, 2)], at), (vec![range(3, 3)], at)];
    assert_eq!(said(&rig, a), now);
    assert!(rig.has_compared(a));

    // A node has a record again, says so and loses it once more. Then all is
    // as it is on record, until its first word gets there.
    rig.compare(a, &[(key, &[range(7, 7)])]);
    rig.boot(a);
    let nothing = rig.compared(a, &[(key, &[])], false);
    let all_told = rig.compared(a, &[], true);
    assert_eq!(rig.by(a, nothing), Ok(Applied::Compared));
    assert_eq!(rig.lacks(key, a), (vec![], rig.applied()));
    assert_eq!(rig.by(a, all_told), Ok(Applied::Compared));
    assert!(!rig.has_compared(a));
    rig.compare(a, &[(key, &[range(7, 7)])]);

    // Nor has it told all if it takes another word for its last one, even if it
    // has seen all that is on record.
    rig.boot(a);
    let mut wrong = rig.compared(a, &[(key, &[])], true);
    let Command::Compared { epochs, .. } = &mut wrong else {
        unreachable!("made above")
    };
    epochs[0].seen = Slot(0);
    assert_eq!(rig.by(a, wrong), Ok(Applied::Compared));
    assert_eq!(rig.lacks(key, a).0, [range(7, 7)]);
    assert!(!rig.has_compared(a));
    rig.compare(a, &[]);

    // Two in one entry are no different.
    let both = [range(4, 4), range(5, 5)].map(|r| rig.compared(a, &[(key, &[r])], false));
    let entry = rig.entry(Some(rig.incarnation(a)), both.to_vec());
    assert_eq!(entry.outcomes, vec![Ok(Applied::Compared); 2]);
    assert_eq!(entry.changed.shards, [key.shard]);
    assert_eq!(rig.lacks(key, a), (vec![range(4, 4)], rig.applied()));
}

#[test]
fn a_word_that_nobody_can_have_said_is_refused_as_a_whole() {
    let (mut rig, key, [a, b, _]) = three_holders();
    let fine: Said<'_> = (key, &[range(1, 1)]);
    let whole = |rig: &Rig, whole| match rig.compared(a, &[fine], true) {
        Command::Compared { holder, epochs, .. } => Command::Compared {
            holder,
            epochs,
            whole: Some(whole),
        },
        _ => unreachable!("made above"),
    };
    // It is of the slot in which it applies, or of a later one.
    let slot = Slot(rig.applied().0 + 1);
    let from_later = [slot, Slot(slot.0 + 1), Slot(u64::MAX)].map(|slot| whole(&rig, slot));
    let many: Vec<_> = (1..)
        .step_by(2)
        .map(|at| range(at, at))
        .take(MAX_LACKS + 1)
        .collect();
    let unsound: [&[OffsetRange]; 5] = [
        &many,
        &[range(1, 2), range(3, 4)],
        &[range(1, 3), range(3, 4)],
        &[range(5, 5), range(1, 1)],
        &[range(1, 1), range(1, 1)],
    ];
    let unsound = unsound.map(|ranges| rig.compared(a, &[(key, ranges)], false));
    let twice = rig.compared(a, &[fine, (rig.current(), &[]), fine], false);
    for command in from_later.into_iter().chain(unsound).chain([twice]) {
        assert_eq!(
            rig.by(a, command.clone()),
            Err(Rejected::Invalid),
            "{command:?}"
        );
    }
    let most = rig.compared(a, &[(key, &many[1..])], false);
    assert_eq!(rig.clone().by(a, most), Ok(Applied::Compared));

    // Another node does not speak for it.
    let command = rig.compared(a, &[fine], true);
    assert_eq!(rig.by(b, command.clone()), Err(Rejected::NotPermitted));

    // No epoch ever had this number, and no shard that one.
    let next = |key: EpochKey| EpochKey {
        epoch: key.epoch.next().expect("not the last"),
        ..key
    };
    let elsewhere = EpochKey {
        shard: ShardId(1),
        ..key
    };
    let unknown = [next(rig.current()), elsewhere];
    for unknown in unknown {
        let mut command = command.clone();
        if let Command::Compared { epochs, .. } = &mut command {
            epochs.push(Lacks {
                key: unknown,
                ranges: Vec::new(),
                seen: Slot(0),
            });
        }
        assert_eq!(rig.by(a, command), Err(Rejected::UnknownEpoch));
    }
    // Nothing of all that counts.
    assert_eq!(rig.lacks(key, a), (vec![], Slot(0)));
    assert!(!rig.has_compared(a));
    assert_eq!(rig.by(a, whole(&rig, rig.applied())), Ok(Applied::Compared));
    assert!(rig.has_compared(a));
}

#[test]
fn what_is_trimmed_is_lacking_no_more() {
    let mut rig = short_lived(3, 1, 3);
    let gone = hand_over(&mut rig, 5);
    let key = hand_over(&mut rig, 10);
    let open = rig.current();
    let lacks = [range(2, 4), range(6, 7), range(9, 9)];
    let said: [Said<'_>; 3] = [
        (gone, &[range(1, 5)]),
        (key, &lacks),
        (open, &[range(1, 3), range(6, 6)]),
    ];
    rig.compare(2, &said);
    let at = rig.applied();
    // A word that began before the trim comes after it.
    let late = rig.compared(3, &said, true);
    assert_eq!(rig.lacks(key, 2), (lacks.to_vec(), at));

    // Up to the middle of the open epoch everything goes.
    trim(&mut rig, 2);
    assert_eq!(rig.shard().epochs.len(), 1);
    let left = vec![range(3, 3), range(6, 6)];
    assert_eq!(rig.lacks(open, 2), (left.clone(), at));
    assert_eq!(rig.by(3, late), Ok(Applied::Compared));
    assert_eq!(rig.lacks(open, 3), (left, rig.applied()));
    assert!(rig.has_compared(3), "nobody asks for the rest any more");

    // The slot stays when nothing else does.
    trim(&mut rig, 8);
    assert_eq!(rig.lacks(open, 2), (vec![], at));
    assert!(rig.has_compared(2));
}

/// Two records of the epoch that was open when node `old` started again.
/// Nobody has heard of them, and it has compared since.
fn started_again() -> (Rig, EpochKey, [u64; 3]) {
    let mut rig = Rig::new(3, 1, 5);
    let key = rig.current();
    let sequencer = rig.epoch(key).sequencer.node.0;
    let mut nodes = members(&rig, key);
    nodes.sort_by_key(|node| *node == sequencer);
    let [old, other, last] = nodes[..] else {
        panic!("three members")
    };
    rig.hand_votes(&[other as u32]);
    rig.boot(old);
    rig.compare_all();
    (rig, key, [old, other, last])
}

/// The word of the sequencer that `node` synced through `through`.
fn synced(rig: &Rig, key: EpochKey, node: u64, through: u64) -> Command {
    Command::AdvanceProven {
        key,
        commits: Vec::new(),
        durable: vec![rig.durable(key, node, through)],
    }
}

#[test]
fn what_an_older_process_had_synced_is_not_surely_there() {
    let (mut rig, key, [old, other, _]) = started_again();
    let before = rig.compared(old, &[], true);
    // The process of the other member runs, and has what it synced.
    let command = synced(&rig, key, other, 4);
    rig.by(other, command).expect("noted");
    assert!(rig.has_compared(other));

    let command = synced(&rig, key, old, 4);
    let from = rig.incarnation(other);
    let entry = rig.entry(Some(from), vec![command.clone()]);
    assert!(entry.outcomes[0].is_ok());
    assert_eq!(entry.changed.nodes, [NodeId(old)]);
    assert!(!rig.has_compared(old));
    // It has looked at what was on record before that, and not at this.
    assert_eq!(rig.by(old, before), Ok(Applied::Compared));
    assert!(!rig.has_compared(old));
    // More of it comes while the node looks. One word is not enough then.
    let late = rig.compared(old, &[(key, &[range(4, 4)])], true);
    let more = synced(&rig, key, old, 5);
    let entry = rig.entry(Some(from), vec![more]);
    assert_eq!(
        (entry.changed.nodes, entry.changed.shards),
        (vec![], vec![key.shard])
    );
    assert_eq!(rig.by(old, late), Ok(Applied::Compared));
    assert_eq!(rig.lacks(key, old).0, [range(4, 4)]);
    assert!(!rig.has_compared(old));
    rig.compare(old, &[]);
    // Told again, or told of less, it adds nothing.
    for through in [5, 3] {
        let command = synced(&rig, key, old, through);
        rig.by(other, command).expect("noted");
        assert!(rig.has_compared(old));
    }
}

#[test]
fn an_answer_counts_for_the_process_that_gave_it() {
    let (rig, key, [old, other, last]) = started_again();
    let answer = |rig: &Rig, by: Incarnation, end: u64| {
        let mut answer = rig.answer(key, by.node.0, Some(tail(false, end, 0)));
        answer.fence.answered_by = by;
        Command::Fenced {
            key,
            answers: vec![answer],
        }
    };
    let first = rig.epoch(key).replica(NodeId(old)).expect("a member");
    let now = rig.incarnation(old);
    // The running process says what it has, and the one before what it had.
    let mut own = rig.clone();
    let command = answer(&own, now, 6);
    own.by(other, command).expect("noted");
    assert!(own.has_compared(old));
    let mut late = own.clone();
    let command = answer(&late, first, 7);
    late.by(other, command).expect("noted");
    assert_eq!(late.epoch(key).durable, own_durable(&late, key, old, 7));
    assert!(!late.has_compared(old));
    // The next one does not know what this one said.
    let mut next = own.clone();
    next.boot(old);
    next.compare(old, &[]);
    let command = answer(&next, now, 6);
    next.by(other, command).expect("noted before");
    assert!(next.has_compared(old));

    // A stretch behind a hole is on record with the recovery only.
    let mut rig = rig;
    let mut holed = tail(false, 2, 0);
    (holed.beyond, holed.unavailable) = (vec![range(4, 5)], vec![range(3, 3)]);
    let mut command = rig.answer(key, old, Some(holed));
    command.fence.answered_by = first;
    let answers = vec![command];
    rig.by(other, Command::Fenced { key, answers })
        .expect("noted");
    assert!(!rig.has_compared(old));
    rig.compare(old, &[]);
    let tails = [(other, tail(true, 5, 0)), (last, tail(true, 5, 0))];
    let command = rig.decided(key, &tails);
    rig.by(other, command).expect("two are clean");
    assert!(rig.has_compared(old), "nothing is on record yet");
    let whole = [range(1, 5)];
    let spare = (1..=5).find(|node| ![old, other, last].contains(node));
    let spare = spare.expect("two");
    let copies: Vec<(u64, &[OffsetRange])> =
        [other, last, spare].map(|node| (node, &whole[..])).to_vec();
    let command = rig.recovered(key, &copies);
    rig.by(other, command).expect("three have it");
    let has = rig.epoch(key).on_record(NodeId(old));
    assert_eq!(has, [range(1, 2)], "nobody asks it for the rest");
    assert!(rig.has_compared(old));
}

/// The durable offsets of `key` with that of `node` at `through`, and zero for
/// the others.
fn own_durable(rig: &Rig, key: EpochKey, node: u64, through: u64) -> Vec<Offset> {
    let ids = members(rig, key).into_iter();
    ids.map(|member| offset(if member == node { through } else { 0 }))
        .collect()
}

/// What a store finds while its node is blocked is heard by nobody.
#[test]
fn a_node_that_is_let_in_again_has_to_compare_again() {
    let (mut rig, key, [a, b, c]) = three_holders();
    rig.compare_all();
    rig.compare(a, &[(key, &[range(3, 3)])]);
    let said = rig.lacks(key, a);
    let before = rig.compared(a, &[], true);
    rig.block(a, true).expect("blocked");
    assert!(!rig.has_compared(a));
    let command = rig.compared(a, &[], true);
    assert_eq!(rig.by(a, command), Err(Rejected::NotPermitted));
    rig.unblock(a).expect("let in");
    assert_eq!(
        rig.view().nodes[&NodeId(a)].boot,
        Some(rig.incarnation(a).boot_slot)
    );
    assert!(rig.view().nodes[&NodeId(a)].up && !rig.has_compared(a));
    assert_eq!(rig.lacks(key, a), said, "it lacks that still");
    assert_eq!(rig.by(a, before), Ok(Applied::Compared));
    assert!(!rig.has_compared(a), "it said so before the block");
    rig.down(b).expect("stops");
    assert_eq!(rig.left_without(c), None);
    rig.compare(a, &[(key, &[])]);
    assert_eq!(rig.left_without(c), Some(1));

    // A block that is there already changes nothing, and neither does the way
    // of a node that drains and is active again.
    rig.undrain(a).expect("active");
    rig.drain(a, true).expect("drains");
    assert!(rig.has_compared(a));
}

#[test]
fn what_a_node_said_goes_with_the_node() {
    let (mut rig, key, [a, b, _]) = three_holders();
    let later = hand_over(&mut rig, 5);
    rig.compare_all();
    rig.compare(a, &[(key, &[range(1, 1)]), (later, &[range(5, 5)])]);
    rig.compare(b, &[(key, &[range(2, 2)])]);
    let kept = rig.lacks(key, b);
    let command = remove(a, rig.changed(a), true);
    let entry = rig.entry(rig.speaker(), vec![command]);
    assert!(entry.outcomes[0].is_ok(), "{entry:?}");
    assert_eq!(entry.changed.shards, [S0]);
    for (epoch, node) in [(key, a), (later, a)] {
        assert_eq!(rig.lacks(epoch, node), (vec![], Slot(0)));
    }
    assert_eq!(rig.lacks(key, b), kept);
    // It may still have what it had.
    assert!(rig.epoch(key).may_hold(range(1, 10)).contains(&NodeId(a)));
}

/// It has its store still, and only its registry is another one.
#[test]
fn a_node_that_lost_its_registry_still_lacks_what_it_said() {
    let (mut rig, key, [a, ..]) = three_holders();
    rig.compare(a, &[(key, &[range(3, 3)])]);
    let said = rig.lacks(key, a);
    rig.down(a).expect("stops");
    let speaker = rig.speaker().expect("somebody runs");
    let command = Command::Rebind {
        generation: GENERATION,
        node: NodeId(a),
        expect: rig.view().nodes[&NodeId(a)].replica,
        operation: [1; 16],
        last_boot: Some(rig.incarnation(a)),
    };
    rig.apply(Some(speaker), command).expect("rebound");
    rig.boot(a);
    assert_eq!(rig.lacks(key, a), said);
    assert!(!rig.has_compared(a));
    rig.compare(a, &[(key, &[])]);
    assert_eq!(rig.lacks(key, a).0, []);
}

#[test]
fn after_a_recovery_nobody_has_compared_and_all_lack_what_they_said() {
    let (mut rig, key, [a, b, c]) = three_holders();
    rig.compare_all();
    rig.compare(a, &[(key, &[range(3, 3)])]);
    let said = rig.lacks(key, a);
    let last = rig.compared(a, &[], true);
    let voter = rig.speaker().expect("somebody runs").node.0;
    let (mut rig, _) = go_on(&rig, &plan(&[voter], &[b]));
    assert!((1..=7).all(|node| !rig.has_compared(node)));
    assert_eq!(rig.lacks(key, a), said);
    let mut odd = rig.registry.clone();
    odd.edit(|state| state.nodes.get_mut(&NodeId(a)).expect("a node").to_compare = None);
    let restored = Registry::from_snapshot(&odd.snapshot());
    let is_refused = matches!(restored, Err(SnapshotError::Inconsistent(_)));
    assert!(is_refused, "{restored:?}");
    // The last word of a process of the generation before.
    let Command::Compared { holder, .. } = last else {
        unreachable!("made above")
    };
    let stale = Err(Rejected::StaleIncarnation {
        current: Some(holder.boot_slot),
    });
    assert_eq!(rig.apply(Some(holder), last), stale);

    for node in [voter, a, c] {
        rig.boot(node);
    }
    assert_eq!(rig.left_without(c), None);
    rig.compare(a, &[]);
    assert_eq!(rig.left_without(c), None, "it lacks one of them");
    rig.compare(a, &[(key, &[])]);
    assert_eq!(rig.left_without(c), Some(1));
}

/// What a member got in an epoch whose end is not fixed is on record nowhere.
/// As long as the process runs that got it, it is there.
#[test]
fn a_member_that_runs_has_all_that_was_acknowledged() {
    let concerns = |rig: &Rig, node: u64| {
        let command = block(node, rig.changed(node), false);
        match rig.clone().run(command) {
            Err(Rejected::Unsafe { concerns }) => concerns,
            other => panic!("{other:?}"),
        }
    };
    let hides = Concern::HidesLastCopy { shards: 1 };
    let mut rig = Rig::new(3, 1, 3);
    let key = rig.current();
    rig.hand_votes(&[1]);
    // Nobody could take the place of node 3, so there is that in any case.
    assert!(concerns(&rig, 3).contains(&hides), "nobody has compared");
    rig.compare_all();
    assert!(!concerns(&rig, 3).contains(&hides));
    rig.compare(1, &[(key, &[range(2, 2)])]);
    assert!(!concerns(&rig, 3).contains(&hides));
    rig.compare(2, &[(key, &[range(2, 4)])]);
    assert!(concerns(&rig, 3).contains(&hides));
    rig.compare(2, &[(key, &[range(3, 4)])]);
    assert!(!concerns(&rig, 3).contains(&hides));

    // The next process of node 1 has what is on record, as far as anybody
    // knows. That is nothing yet.
    let sequencer = rig.epoch(key).sequencer.node.0;
    rig.boot(1);
    rig.compare(1, &[(key, &[])]);
    assert_eq!(rig.epoch(key).phase, Phase::Closing);
    assert!(
        concerns(&rig, 3).contains(&hides),
        "node 2 lacks two of them"
    );
    let command = synced(&rig, key, 1, 4);
    rig.by(sequencer, command).expect("noted");
    assert!(
        concerns(&rig, 3).contains(&hides),
        "node 1 has not compared"
    );
    rig.compare(1, &[]);
    assert!(!concerns(&rig, 3).contains(&hides), "node 1 has them");
    rig.compare(2, &[(key, &[range(3, 5)])]);
    assert!(concerns(&rig, 3).contains(&hides), "there can be more");
    rig.compare(2, &[(key, &[])]);
    assert!(!concerns(&rig, 3).contains(&hides));
    // And once a member has said what it has, it has no more.
    let answers = rig.answers(key, &[(2, tail(true, 6, 0))]);
    rig.run(Command::Fenced { key, answers }).expect("fenced");
    assert!(concerns(&rig, 3).contains(&hides));
    let answers = rig.answers(key, &[(3, tail(true, 6, 0))]);
    rig.run(Command::Fenced { key, answers }).expect("fenced");
    assert!(!concerns(&rig, 3).contains(&hides));
}

/// The shard that is asked for tells of the word, and so does the node.
#[test]
fn a_word_shows_in_the_view_and_in_what_has_changed() {
    let (mut rig, key, [a, b, _]) = three_holders();
    let lacks: &[OffsetRange] = &[range(3, 3), range(5, 5)];
    let command = rig.compared(b, &[(key, lacks)], true);
    let entry = rig.entry(Some(rig.incarnation(b)), vec![command]);
    let changed = entry.changed;
    assert_eq!((changed.shards, changed.nodes), (vec![S0], vec![NodeId(b)]));
    let command = rig.compared(a, &[(key, &[])], false);
    let entry = rig.entry(Some(rig.incarnation(a)), vec![command]);
    let changed = entry.changed;
    assert_eq!((changed.shards, changed.nodes), (vec![S0], vec![]));
    let mut nodes = vec![(a, vec![]), (b, lacks.to_vec())];
    nodes.sort_unstable_by_key(|(node, _)| *node);
    let listed = rig.epoch(key).lacking;
    let listed = listed.into_iter().map(|said| (said.node.0, said.ranges));
    assert_eq!(listed.collect::<Vec<_>>(), nodes);
    // The same again is no change of the node.
    let command = rig.compared(b, &[], true);
    let entry = rig.entry(Some(rig.incarnation(b)), vec![command]);
    let changed = entry.changed;
    assert_eq!((changed.shards, changed.nodes), (vec![], vec![]));
}

#[test]
fn a_state_with_a_word_that_nobody_can_have_said_is_not_restored() {
    let (mut rig, key, [a, b, c]) = three_holders();
    rig.compare(a, &[(key, &[range(3, 4), range(6, 6)])]);
    rig.compare(c, &[(key, &[range(9, 9)])]);
    rig.compare(c, &[(key, &[])]);
    let later = Slot(rig.applied().0 + 1);
    type Edit<'a> = &'a dyn Fn(&mut State);
    fn first(state: &mut State) -> &mut crate::state::EpochState {
        std::sync::Arc::make_mut(&mut state.shards[0].epochs[0])
    }
    let lacks = |ranges: Vec<OffsetRange>| {
        move |state: &mut State| first(state).lacking[0].ranges.clone_from(&ranges)
    };
    let node = |state: &mut State, node: u64, slot: Option<Slot>| {
        let node = state.nodes.get_mut(&NodeId(node)).expect("a node");
        node.to_compare = slot;
    };
    let many = (1..=MAX_LACKS as u64 + 1).map(|at| range(2 * at, 2 * at));
    let floor = Slot(rig.incarnation(b).boot_slot.0 - 1);
    let edits: [(&str, Edit<'_>); 10] = [
        ("touching", &lacks(vec![range(3, 4), range(5, 5)])),
        ("out of order", &lacks(vec![range(6, 6), range(3, 4)])),
        ("too many", &lacks(many.collect())),
        ("trimmed", &|state| {
            first(state).lacking[0].ranges = vec![range(3, 4)];
            first(state).floor = offset(3);
            state.shards[0].trim = cursor(key, 3);
        }),
        ("twice", &|state| {
            let lacking = &mut first(state).lacking;
            lacking[1].node = lacking[0].node;
        }),
        ("not in order", &|state| first(state).lacking.swap(0, 1)),
        ("later", &|state| first(state).lacking[0].at = later),
        ("of nobody", &|state| {
            first(state).lacking[1].node = NodeId(99)
        }),
        ("asked later", &|state| node(state, b, Some(later))),
        ("asked before it ran", &|state| node(state, b, Some(floor))),
    ];
    let restore = |edit: Edit<'_>| {
        let mut rig = rig.clone();
        rig.registry.edit(edit);
        Registry::from_snapshot(&rig.registry.snapshot()).map(drop)
    };
    assert_eq!(restore(&|_| {}), Ok(()));
    for (what, edit) in edits {
        let restored = restore(edit);
        let is_refused = matches!(restored, Err(SnapshotError::Inconsistent(_)));
        assert!(is_refused, "{what}: {restored:?}");
    }
}
