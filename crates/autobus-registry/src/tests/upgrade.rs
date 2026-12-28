//! A cluster that goes on in a later version, with binaries of which some can
//! follow and some cannot. The later versions here have nothing new in them.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeInclusive;
use std::time::Duration;

use autobus_core::registry::{BinaryVersion, HaltReason, RegistryEvent};

use super::canonical::Random;
use super::cluster::{Cluster, LONG, cluster};
use super::crowd::stores::each_seed;
use super::shut_out::{block, unblock};
use super::*;
use crate::machine::ReplayedSlot;
use crate::{ApplyError, OpenError, SnapshotError};

/// The latest version that anybody here can follow.
const LATEST: u32 = 3;

/// The voters of a cluster of several processes.
const VOTERS: RangeInclusive<u64> = 1..=3;

pub(super) fn upgrade(target: u32) -> Command {
    Command::UpgradeFinalize { by: ADMIN, target }
}

/// The boot of a binary that can follow a cluster up to the version `latest`.
fn boot_of(rig: &Rig, node: u64, latest: u32) -> Command {
    let mut boot = rig.boot_command(node);
    if let Command::Boot {
        max_cluster_version,
        binary_version,
        ..
    } = &mut boot
    {
        *max_cluster_version = latest;
        *binary_version = format!("0.{latest}.0");
    }
    boot
}

/// `nodes` nodes that all can follow up to the version `latest`, in a binary
/// that knows every version there is.
fn rig(nodes: u64, latest: u32) -> Rig {
    let others = (1..nodes).map(|_| plain_node()).collect();
    let mut rig = Rig::cold(bootstrap(1, 2), others).in_binary(LATEST);
    for node in 1..=nodes {
        let boot = boot_of(&rig, node, latest);
        rig.apply(None, boot).expect("a first boot");
    }
    rig
}

fn done(is_new: bool) -> Outcome {
    Ok(Applied::UpgradeFinalize { is_new })
}

fn too_old(nodes: &[(u64, Option<u32>)]) -> Outcome {
    let nodes = nodes.iter().map(|(id, latest)| (NodeId(*id), *latest));
    Err(Rejected::NodesTooOld {
        nodes: nodes.collect(),
    })
}

#[test]
fn a_cluster_goes_on_in_a_later_version_once_every_node_can_follow() {
    let others = (0..5).map(|_| plain_node()).collect();
    let mut rig = Rig::cold(bootstrap(1, 2), others).in_binary(LATEST);
    for (node, latest) in [(1, 2), (2, 1), (3, 3), (4, 1), (5, 1)] {
        let boot = boot_of(&rig, node, latest);
        rig.apply(None, boot).expect("a first boot");
    }
    rig.hand_votes(&[1]);
    let by = ClientKey([0xee; 32]);
    let stranger = Command::UpgradeFinalize { by, target: 1 };
    assert_eq!(rig.run(stranger), Err(Rejected::NotPermitted));

    // It is in this one, which is all that was asked for.
    assert_eq!(rig.run(upgrade(1)), done(false));
    assert_eq!(rig.run(upgrade(0)), Err(Rejected::VersionOver { now: 1 }));
    // Whether a node is up makes no difference, nor whether it ever ran.
    rig.down(4).expect("down");
    let all = [(2, Some(1)), (4, Some(1)), (5, Some(1)), (6, None)];
    assert_eq!(rig.run(upgrade(2)), too_old(&all));
    rig.block(5, true).expect("blocked");
    rig.block(6, true).expect("blocked");
    rig.remove(6, true).expect("removed");
    assert_eq!(rig.run(upgrade(2)), too_old(&all[..2]));
    for node in [2, 4] {
        let boot = boot_of(&rig, node, 2);
        rig.apply(None, boot).expect("a newer binary");
    }
    let next = [(1, Some(2)), (2, Some(2)), (4, Some(2))];
    assert_eq!(rig.run(upgrade(3)), too_old(&next));
    assert_eq!(rig.view().cluster.cluster_version, 1);

    assert_eq!(rig.run(upgrade(2)), done(true));
    assert_eq!(rig.view().cluster.cluster_version, 2);
    assert_eq!(rig.run(upgrade(2)), done(false));
    assert_eq!(rig.run(upgrade(1)), Err(Rejected::VersionOver { now: 2 }));
    let boot = boot_of(&rig, 3, 1);
    let refused = rig.apply(None, boot);
    assert_eq!(refused, Err(Rejected::VersionTooOld { need: 2 }));
    assert_eq!(rig.run(upgrade(3)), too_old(&next));
}

/// A node that was blocked is in the way of no switch, and may be back later
/// with the process that it had. That one stops when it hears of the switch,
/// so nothing is given to it, however few are left.
#[test]
fn a_node_that_missed_the_switch_is_not_up_until_it_can_follow() {
    let mut rig = rig(4, 2);
    rig.hand_votes(&[1]);
    let old = boot_of(&rig, 4, 1);
    rig.apply(None, old).expect("booted");
    assert!(rig.view().nodes[&NodeId(4)].up, "it can follow until then");
    rig.block(4, true).expect("blocked");
    rig.finish_all();
    rig.run(upgrade(2)).expect("switched");
    rig.unblock(4).expect("it cannot boot before that");
    let is_up = |rig: &Rig| rig.view().nodes[&NodeId(4)].up;
    for node in [2, 3] {
        rig.down(node).expect("down");
    }
    rig.finish_all();
    assert!(!is_up(&rig) && rig.held_by(4).is_empty());

    let new = boot_of(&rig, 4, 2);
    rig.apply(None, new).expect("booted");
    assert!(is_up(&rig));
    rig.down(1).expect("down");
    assert_eq!(rig.held_by(4), [ShardId(0), ShardId(1)]);
}

#[test]
fn the_view_shows_the_binary_of_the_last_boot() {
    let others = vec![plain_node()];
    let mut rig = Rig::cold(bootstrap(1, 1), others).in_binary(LATEST);
    let binary = |rig: &Rig, node| rig.view().nodes[&NodeId(node)].binary.clone();
    let of = |name: &str, max_cluster| {
        let name = name.to_owned();
        Some(BinaryVersion { name, max_cluster })
    };
    assert_eq!(binary(&rig, 2), None);
    for (latest, name) in [(1, "0.1.0"), (3, "0.3.0"), (2, "0.2.0")] {
        let boot = boot_of(&rig, 2, latest);
        rig.apply(None, boot).expect("booted");
        assert_eq!(binary(&rig, 2), of(name, latest));
    }
    rig.boot(1);
    rig.down(2).expect("down");
    assert_eq!(binary(&rig, 2), of("0.2.0", 2), "the last one still");
}

/// Applies `commands` in one slot, each as a proposal of its own.
fn in_one_slot(registry: &mut Registry, commands: &[Command]) -> Result<Vec<Outcome>, ApplyError> {
    let slot = registry.next_slot();
    let view = registry.view().expect("a cluster");
    let proposal = |(command, seq): (&Command, u64)| Proposal {
        version: view.cluster.cluster_version,
        id: ProposalId {
            seq: slot.0 * 10 + seq,
            ..ID
        },
        from: view.incarnation(NodeId(1)),
        commands: vec![command.clone()],
    };
    let proposals: Vec<_> = commands.iter().zip(0..).map(proposal).collect();
    let entries = registry.apply_slot(slot, &proposals)?;
    let settled = entries.settled.into_iter().flatten();
    Ok(settled.flat_map(|settled| settled.outcomes).collect())
}

/// One wrong number must not stop every node, and a switch that takes place
/// must stop all that cannot follow.
#[test]
fn a_binary_stops_before_a_switch_that_it_cannot_follow_and_at_no_other() {
    let mut rig = rig(3, 2);
    let old_boot = boot_of(&rig, 3, 1);
    rig.apply(None, old_boot).expect("booted");
    let changed = rig.view().nodes[&NodeId(3)].changed;
    let (out, again) = (block(3, changed, true), block(3, changed, true));
    let (mut new, mut old) = (rig.registry.clone(), rig.registry.clone().in_binary(1));

    // The last one in the way goes in the same slot, but only behind it.
    let early = [upgrade(2), upgrade(9), upgrade(u32::MAX), out];
    let outcomes = in_one_slot(&mut new, &early).expect("next slot");
    assert!(outcomes[..3].iter().all(Result::is_err) && outcomes[3].is_ok());
    assert_eq!(in_one_slot(&mut old, &early), Ok(outcomes));
    assert_eq!(old.snapshot(), new.snapshot());
    assert_eq!(new.view().expect("a cluster").cluster.cluster_version, 1);

    // The same in the slot of the switch, which leaves no trace of the rest.
    let (mut new, mut old) = (rig.registry.clone(), rig.registry.clone().in_binary(1));
    let tick = Command::Tick {
        base_seq: rig.view().tick_seq,
        delta_ms: 5,
    };
    let late = [tick, again, upgrade(2)];
    let before = (old.snapshot(), format!("{:?}", old.view()));
    for _ in 0..2 {
        let stopped = in_one_slot(&mut old, &late);
        assert_eq!(stopped, Err(ApplyError::Unsupported { needed: 2 }));
        assert_eq!((old.snapshot(), format!("{:?}", old.view())), before);
        assert_eq!(old.applied(), Some(rig.applied()));
    }
    let outcomes = in_one_slot(&mut new, &late).expect("next slot");
    assert!(outcomes.iter().all(Result::is_ok), "{outcomes:?}");
    // The newer binary goes on from where the older one has stopped.
    let mut updated = Registry::read(&old.snapshot(), 2).expect("its own");
    assert_eq!(in_one_slot(&mut updated, &late), Ok(outcomes));
    assert_eq!(updated.snapshot(), new.snapshot());
}

/// Two steps in one slot need a binary that knows where both lead.
#[test]
fn the_version_that_a_slot_ends_in_is_the_one_that_is_needed() {
    let rig = rig(1, 3);
    for (latest, needed) in [(1, 3), (2, 3)] {
        let mut old = rig.registry.clone().in_binary(latest);
        let stopped = in_one_slot(&mut old, &[upgrade(2), upgrade(3)]);
        assert_eq!(stopped, Err(ApplyError::Unsupported { needed }));
    }
}

#[test]
fn everything_is_written_in_the_version_of_the_cluster() {
    let mut rig = rig(1, 2);
    let old = |bytes: &[u8]| Registry::read(bytes, FIRST_VERSION).map(|old| old.snapshot());
    let first = rig.registry.snapshot();
    assert_eq!(old(&first), Ok(first.clone()), "the older binary reads it");
    rig.registry
        .ask((0..100).map(Slot).collect::<BTreeSet<_>>());
    rig.tick(5).expect("tick");
    let before = rig.applied();
    rig.run(upgrade(2)).expect("every node can follow");
    let second = rig.registry.snapshot();
    let needed = 2;
    assert_eq!(old(&second), Err(SnapshotError::Unsupported { needed }));

    // A digest from before the switch is still that of the older version, and
    // is compared with what nodes hold that have not come as far.
    let told = rig.registry.digests().map(|digest| {
        let told = rig.registry.to_tell(digest).expect("a cluster");
        (told.through, told.schema)
    });
    let told: Vec<_> = told.collect();
    assert_eq!(told[told.len() - 2..], [(before, 1), (rig.applied(), 2)]);

    // A cluster in one version has no snapshot in another one.
    let mut mixed = second.clone();
    mixed[..4].copy_from_slice(&1_u32.to_le_bytes());
    let mut ahead = first;
    ahead[..4].copy_from_slice(&2_u32.to_le_bytes());
    for bytes in [mixed, ahead] {
        let read = Registry::read(&bytes, LATEST).map(drop);
        assert!(
            matches!(read, Err(SnapshotError::Inconsistent(_))),
            "{read:?}"
        );
    }
}

/// What a schedule knows by itself of a node.
#[derive(Clone, Copy, Debug)]
struct Known {
    /// Neither blocked nor removed.
    takes_part: bool,
    /// The latest version that its last boot can follow.
    latest: Option<u32>,
}

/// Holds the answer to a switch against what was so before it. Returns the
/// version from then on.
fn expected(nodes: &BTreeMap<u64, Known>, now: u32, target: u32) -> (Outcome, u32) {
    if target < now {
        return (Err(Rejected::VersionOver { now }), now);
    }
    let in_way = |known: &Known| known.takes_part && known.latest.unwrap_or(0) < target;
    let in_way = nodes.iter().filter(|(_, known)| in_way(known));
    let in_way: Vec<_> = in_way.map(|(id, known)| (*id, known.latest)).collect();
    match target > now {
        true if in_way.is_empty() => (done(true), target),
        true => (too_old(&in_way), now),
        false => (done(false), now),
    }
}

/// A log that a binary of the latest version writes, and what older ones make
/// of it.
struct Versions {
    rig: Rig,
    /// The older ones that did not stop yet, by what they can follow.
    old: BTreeMap<u32, Registry>,
    log: Vec<ReplayedSlot>,
    nodes: BTreeMap<u64, Known>,
    version: u32,
    seen: BTreeMap<&'static str, u32>,
}

impl Versions {
    fn note(&mut self, what: &'static str) {
        *self.seen.entry(what).or_insert(0) += 1;
    }

    fn entry(&mut self, from: Option<Incarnation>, commands: Vec<Command>) -> Vec<Outcome> {
        let slot = self.rig.registry.next_slot();
        let proposal = Proposal {
            version: self.version,
            id: ProposalId { seq: slot.0, ..ID },
            from,
            commands: commands.clone(),
        };
        let entry = self.rig.entry(from, commands);
        let now = self.rig.view().cluster.cluster_version;
        let mut stopped = Vec::new();
        for (latest, old) in &mut self.old {
            let before = old.snapshot();
            let read = read_proposal(slot, &proposal.to_bytes(), *latest).expect("it can read it");
            let applied = old.apply(slot, &read);
            if now > *latest {
                assert_eq!(applied, Err(ApplyError::Unsupported { needed: now }));
                assert_eq!(old.snapshot(), before, "it stops before the slot");
                stopped.push(*latest);
            } else {
                assert_eq!(applied.as_ref(), Ok(&entry), "by version {latest}");
                assert_eq!(old.snapshot(), self.rig.registry.snapshot());
            }
        }
        for latest in stopped {
            self.old.remove(&latest);
            self.note("an older binary stops");
        }
        self.log.push((slot, None, vec![proposal]));
        entry.outcomes
    }

    /// Asks for `target`, with `node` blocked before or after in the same
    /// slot.
    fn switch(&mut self, from: Incarnation, target: u32, out: Option<(u64, bool)>) {
        let mut commands = vec![upgrade(target)];
        if let Some((node, is_first)) = out {
            let changed = self.rig.view().nodes[&NodeId(node)].changed;
            let at = usize::from(!is_first);
            commands.insert(at, block(node, changed, true));
        }
        let outcomes = self.entry(Some(from), commands.clone());
        for (command, outcome) in commands.iter().zip(outcomes) {
            let Command::UpgradeFinalize { .. } = command else {
                if let (Some((node, _)), Ok(_)) = (out, outcome) {
                    self.known(node).takes_part = false;
                }
                continue;
            };
            let (answer, version) = expected(&self.nodes, self.version, target);
            assert_eq!(outcome, answer, "{:?} to {target}", self.nodes);
            let is_out = self.nodes.values().any(|known| {
                let is_old = known.latest.unwrap_or(0) < target;
                !known.takes_part && is_old
            });
            self.note(match (&answer, version > self.version) {
                (_, true) if is_out => "a switch without one that is shut out",
                (_, true) => "a switch",
                (Err(Rejected::NodesTooOld { .. }), _) if target > LATEST => "nobody knows it",
                (Err(Rejected::NodesTooOld { .. }), _) => "a node is in the way",
                (Err(_), _) => "it is over",
                _ => "it is there",
            });
            self.version = version;
        }
        assert_eq!(self.rig.view().cluster.cluster_version, self.version);
    }

    fn known(&mut self, node: u64) -> &mut Known {
        self.nodes.get_mut(&node).expect("a node")
    }
}

fn one_log(seed: u64) -> BTreeMap<&'static str, u32> {
    const NODES: u64 = 5;
    let mut random = Random::new(seed);
    let others = (1..NODES).map(|_| plain_node()).collect();
    let rig = Rig::cold(bootstrap(1, 2), others).in_binary(LATEST);
    let start = rig.registry.clone();
    let unknown = Known {
        takes_part: true,
        latest: None,
    };
    let mut all = Versions {
        old: (1..LATEST)
            .map(|latest| (latest, start.clone().in_binary(latest)))
            .collect(),
        rig,
        log: Vec::new(),
        nodes: (1..=NODES).map(|node| (node, unknown)).collect(),
        version: 1,
        seen: BTreeMap::new(),
    };
    for _ in 0..60 {
        let node = 1 + random.below(NODES);
        let view = all.rig.view();
        let changed = view.nodes[&NodeId(node)].changed;
        let known = all.nodes[&node];
        let speaker = all.rig.speaker();
        let step = if speaker.is_none() {
            0
        } else {
            random.below(12)
        };
        match (step, speaker) {
            (0..=3, _) | (_, None) => {
                // Most of them are there to be able to go on.
                let node = if speaker.is_none() { 1 } else { node };
                let latest = (1 + random.below(3) as u32).max(1 + random.below(3) as u32);
                let boot = boot_of(&all.rig, node, latest);
                let outcome = all.entry(None, vec![boot]).remove(0);
                let need = all.version;
                if !all.nodes[&node].takes_part {
                    assert_eq!(outcome, Err(Rejected::NotPermitted));
                } else if latest < need {
                    assert_eq!(outcome, Err(Rejected::VersionTooOld { need }));
                    all.note("a boot of an older binary");
                } else {
                    outcome.expect("a boot");
                    all.known(node).latest = Some(latest);
                }
            }
            (4, Some(from)) if view.nodes[&NodeId(node)].up => {
                let incarnation = view.incarnation(NodeId(node)).expect("it is up");
                assert_eq!(from.generation, incarnation.generation);
                all.entry(Some(incarnation), vec![Command::Down { incarnation }]);
            }
            (5, Some(from)) if known.takes_part => {
                if all.entry(Some(from), vec![block(node, changed, true)])[0].is_ok() {
                    all.known(node).takes_part = false;
                }
            }
            (6, Some(from)) if !known.takes_part => {
                all.entry(Some(from), vec![unblock(node, changed)])[0]
                    .clone()
                    .expect("back");
                all.known(node).takes_part = true;
                if known.latest.unwrap_or(all.version) < all.version {
                    all.note("back with an older boot");
                }
            }
            (7, Some(from)) => {
                let tick = Command::Tick {
                    base_seq: view.tick_seq,
                    delta_ms: 1_000,
                };
                all.entry(Some(from), vec![tick]);
            }
            (_, Some(from)) => {
                let target = random.below(u64::from(LATEST) + 2) as u32;
                let out = (random.below(3) == 0 && known.takes_part && NodeId(node) != from.node)
                    .then(|| (node, random.below(2) == 0));
                all.switch(from, target, out);
            }
        }
    }

    // Whoever reads the log later comes to the same, or as far as it can.
    let last = all.rig.registry.snapshot();
    for latest in 1..=LATEST {
        let mut read = start.clone().in_binary(latest);
        let replayed = read.replay(all.log.iter().cloned().map(Ok));
        if latest >= all.version {
            assert_eq!(replayed, Ok(()));
            assert_eq!(read.snapshot(), last, "by version {latest}");
        } else {
            let Err(HaltReason::UnsupportedVersion { needed }) = replayed else {
                panic!("{replayed:?}");
            };
            assert!(needed > latest);
            let version = read.view().map_or(1, |view| view.cluster.cluster_version);
            assert!(version <= latest);
        }
    }
    all.seen
}

#[test]
fn older_binaries_read_a_log_alike_until_the_switch() {
    let all = [
        "a boot of an older binary",
        "a node is in the way",
        "a switch",
        "a switch without one that is shut out",
        "an older binary stops",
        "back with an older boot",
        "it is over",
        "it is there",
        "nobody knows it",
    ];
    each_seed(200, &all, one_log);
}

/// A cluster whose nodes are updated one after the other, and some of them
/// taken back.
struct Update {
    cluster: Cluster,
    random: Random,
    /// By what the schedule has seen acknowledged.
    nodes: BTreeMap<u64, Known>,
    /// The nodes whose process has booted.
    booted: BTreeSet<u64>,
    boots: u64,
    version: u32,
    seen: BTreeMap<&'static str, u32>,
}

impl Update {
    fn note(&mut self, what: &'static str) {
        *self.seen.entry(what).or_insert(0) += 1;
    }

    fn known(&mut self, node: u64) -> &mut Known {
        self.nodes.get_mut(&node).expect("a node")
    }

    fn boot(&mut self, node: u64) {
        self.boots += 1;
        self.cluster.boot(NodeId(node), self.boots);
        self.booted.insert(node);
        self.known(node).latest = Some(self.cluster.binary(NodeId(node)));
    }

    /// Starts `node` in a binary that can follow up to the version `latest`.
    fn replace(&mut self, node: u64, latest: u32) {
        self.restart(node, latest);
        if !self.nodes[&node].takes_part {
            return;
        }
        // If it does not know of the switch yet, it hears of it now.
        if self.cluster.binary(NodeId(node)) < self.version {
            self.expect_stop(node);
            return self.replace(node, LATEST);
        }
        self.boot_perhaps(node);
    }

    /// A process can end before it has booted.
    fn boot_perhaps(&mut self, node: u64) {
        if self.random.below(3) > 0 {
            self.boot(node);
        }
    }

    fn restart(&mut self, node: u64, latest: u32) {
        let id = NodeId(node);
        self.cluster.crash(id);
        self.cluster.set_binary(id, latest);
        self.booted.remove(&node);
        match self.cluster.restart(id) {
            Ok(()) => {}
            Err(OpenError::Unsupported { needed }) => {
                assert!(latest < needed && needed <= self.version);
                self.note("an older binary does not start");
                self.cluster.set_binary(id, LATEST);
                self.cluster.restart(id).expect("a newer one does");
            }
            Err(other) => panic!("{node}: {other}"),
        }
    }

    /// Waits until `node` stops because it cannot follow.
    fn expect_stop(&mut self, node: u64) {
        let id = NodeId(node);
        let stopped = self.cluster.wait(LONG, |cluster| !cluster.is_up(id));
        assert!(stopped, "{node} goes on in a version that it does not know");
        let latest = self.cluster.binary(id);
        let why = self.cluster.events(id).into_iter().find_map(|event| {
            let RegistryEvent::Halted(reason) = event else {
                return None;
            };
            Some(reason)
        });
        let Some(HaltReason::UnsupportedVersion { needed }) = why else {
            panic!("{node}: {why:?}");
        };
        assert!(latest < needed && needed <= self.version);
        self.note("an older binary stops");
    }

    fn switch(&mut self, by: u64, target: u32) {
        let (answer, version) = expected(&self.nodes, self.version, target);
        // One that is about to stop hears no answer.
        if self.cluster.binary(NodeId(by)) < version {
            return;
        }
        let is_new = version > self.version;
        let request = self.cluster.send(NodeId(by), upgrade(target));
        let told = self.cluster.answer(NodeId(by), request);
        self.version = version;
        let is_old = |node: &u64| self.cluster.binary(NodeId(*node)) < version;
        let is_told = match told {
            Some(RegistryEvent::Completed { outcomes, .. }) => {
                assert_eq!(outcomes, std::slice::from_ref(&answer));
                true
            }
            // Whoever cannot follow stops on the switch. If those are most of
            // the voters, nobody may be left who can tell that it was decided.
            Some(RegistryEvent::Unknown { .. }) => {
                assert!(is_new && VOTERS.filter(is_old).count() > 1, "{answer:?}");
                false
            }
            other => panic!("{by}: {other:?}"),
        };
        self.note(match answer {
            Ok(_) if !is_told => "a switch that nobody can tell of",
            Ok(_) if is_new => "a switch",
            Ok(_) => "it is there",
            Err(Rejected::VersionOver { .. }) => "it is over",
            Err(_) => "a node is in the way",
        });
        if !is_new {
            return;
        }
        let mut old: Vec<u64> = self.nodes.keys().copied().collect();
        old.retain(|node| self.nodes[node].takes_part);
        old.retain(|node| self.cluster.binary(NodeId(*node)) < version);
        let mut replaced = Vec::new();
        while !old.is_empty() {
            // The others may hear of the switch only from those that stopped on
            // it, once these are back.
            let has_stopped = |cluster: &Cluster, node: u64| !cluster.is_up(NodeId(node));
            let stops = self.cluster.wait(LONG, |cluster| {
                old.iter().any(|node| has_stopped(cluster, *node))
            });
            assert!(stops, "{old:?} go on in a version that they do not know");
            let stopped = old.extract_if(.., |node| has_stopped(&self.cluster, *node));
            for node in stopped.collect::<Vec<_>>() {
                self.expect_stop(node);
                self.restart(node, LATEST);
                replaced.push(node);
            }
        }
        if !is_told {
            let again = self.cluster.submit(NodeId(by), upgrade(target));
            assert_eq!(again, done(false), "it was decided");
        }
        for node in replaced {
            self.boot_perhaps(node);
        }
    }

    /// Nobody stops without a reason.
    fn check(&mut self) {
        for (node, known) in &self.nodes {
            let id = NodeId(*node);
            if known.takes_part || self.cluster.binary(id) >= self.version {
                assert!(self.cluster.is_up(id), "{node} in {}", self.version);
            }
        }
    }
}

/// Nodes that have booted in a later binary run an older one again, which has
/// not booted yet. Nothing on record is in the way of a switch then.
#[test]
fn a_switch_that_stops_the_voters_is_decided_although_nobody_can_tell() {
    let mut cluster = cluster(3, 2, 2, 1);
    let restart = |cluster: &mut Cluster, nodes: RangeInclusive<u64>, latest| {
        for id in nodes.map(NodeId) {
            cluster.crash(id);
            cluster.set_binary(id, latest);
            cluster.restart(id).expect("it knows the version");
        }
    };
    restart(&mut cluster, 1..=5, LATEST);
    cluster.boot_all();
    restart(&mut cluster, VOTERS, FIRST_VERSION);

    let asks = NodeId(5);
    let request = cluster.send(asks, upgrade(LATEST));
    let told = cluster.answer(asks, request);
    assert!(
        matches!(told, Some(RegistryEvent::Unknown { .. })),
        "{told:?}"
    );
    for voter in VOTERS.map(NodeId) {
        assert!(!cluster.is_up(voter));
        let events = cluster.events(voter);
        let is_why = |event: &RegistryEvent| {
            let RegistryEvent::Halted(reason) = event else {
                return false;
            };
            *reason == HaltReason::UnsupportedVersion { needed: LATEST }
        };
        assert!(events.iter().any(is_why), "{voter}: {events:?}");
    }

    restart(&mut cluster, VOTERS, LATEST);
    assert_eq!(cluster.submit(asks, upgrade(LATEST)), done(false));
    cluster.level();
    assert_eq!(cluster.view(asks).cluster.cluster_version, LATEST);
}

fn one_update(seed: u64) -> BTreeMap<&'static str, u32> {
    let mut random = Random::new(seed);
    let mut cluster = cluster(3, 2, 2, seed);
    if random.below(2) == 0 {
        // Nodes that are behind read a snapshot. If one came after every slot,
        // it would hide what became of any boot.
        cluster.compact_after(3 + random.below(20), 1 + random.below(4));
    }
    let known = Known {
        takes_part: true,
        latest: Some(FIRST_VERSION),
    };
    let nodes: BTreeMap<_, _> = (1..=5).map(|node| (node, known)).collect();
    for id in nodes.keys().copied().map(NodeId) {
        cluster.crash(id);
        cluster.set_binary(id, FIRST_VERSION);
        cluster.restart(id).expect("nothing is written yet");
    }
    let mut update = Update {
        booted: nodes.keys().copied().collect(),
        nodes,
        cluster,
        random,
        boots: 10,
        version: FIRST_VERSION,
        seen: BTreeMap::new(),
    };
    update.cluster.boot_all();
    for _ in 0..80 {
        let node = 1 + update.random.below(5);
        let takes_part = update.nodes[&node].takes_part;
        let mut may_ask = update.booted.iter().copied();
        let by = may_ask.find(|id| update.nodes[id].takes_part);
        match (update.random.below(10), by) {
            (0..=4, _) => {
                let latest = 1 + update.random.below(6).min(u64::from(LATEST) - 1) as u32;
                update.replace(node, latest);
            }
            (5, Some(by)) if node > 3 && takes_part && by != node => {
                let id = NodeId(by);
                update.cluster.catch_up(id);
                let changed = update.cluster.view(id).nodes[&NodeId(node)].changed;
                let out = update.cluster.submit(id, block(node, changed, true));
                update.known(node).takes_part = out.is_err();
            }
            (6 | 7, Some(by)) if !takes_part => {
                let id = NodeId(by);
                update.cluster.catch_up(id);
                let changed = update.cluster.view(id).nodes[&NodeId(node)].changed;
                let back = update.cluster.submit(id, unblock(node, changed));
                back.expect("back");
                update.known(node).takes_part = true;
                if update.cluster.binary(NodeId(node)) < update.version {
                    update.note("back in an older binary");
                    update.expect_stop(node);
                    update.replace(node, LATEST);
                }
            }
            (8, _) => update.cluster.pass(Duration::from_secs(2)),
            (_, Some(by)) => {
                update.cluster.catch_up(NodeId(by));
                let target =
                    update.version + update.random.below(3) as u32 - u32::from(update.version > 1);
                update.switch(by, target);
            }
            (_, None) => update.boot(1),
        }
        update.check();
    }
    // In the end all of them go on together.
    for node in 1..=5 {
        if update.nodes[&node].takes_part {
            update.replace(node, LATEST);
            // A process boots once.
            if !update.booted.contains(&node) {
                update.boot(node);
            }
        } else {
            update.cluster.crash(NodeId(node));
        }
    }
    update.switch(1, LATEST);
    assert_eq!(update.version, LATEST);
    update.cluster.level();
    update.seen
}

/// Every slot leads all of them to one state, also while they run different
/// binaries, and each goes on from the log and the snapshots of the others.
#[test]
fn a_cluster_is_updated_node_by_node() {
    let all = [
        "a node is in the way",
        "a switch",
        "an older binary does not start",
        "an older binary stops",
        "back in an older binary",
        "it is over",
        "it is there",
    ];
    each_seed(24, &all, one_update);
}
