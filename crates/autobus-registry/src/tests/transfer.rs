//! Reading and offering snapshots, and handing proposals over, by
//! themselves.

use std::time::Duration;

use autobus_core::peer::{LinkClass, Origin, PeerId};
use autobus_core::time::MonoTime;
use autobus_core::wire::{RegistryMessage, RelayRefusal};
use bytes::Bytes;
use sha2::{Digest, Sha256};

use super::*;
use crate::consensus::Checkpoint;
use crate::dials::HOST_WAIT;
use crate::relay::{Carried, Errands, Known, Verdict};
use crate::transfer::{Offer, PullError, Snapshot, SnapshotPull, Wanted};

const PART: usize = 512 << 10;

fn at(seconds: u64) -> MonoTime {
    MonoTime::ZERO + Duration::from_secs(seconds)
}

fn snapshot(through: u64, size: usize) -> Snapshot {
    Snapshot {
        through: Slot(through),
        state: (0..size).map(|at| at as u8).collect::<Vec<_>>().into(),
        core: Bytes::from_static(b"core"),
    }
}

fn answer(offer: &mut Offer, now: MonoTime, request: RegistryMessage) -> RegistryMessage {
    let RegistryMessage::SnapshotRead {
        read,
        through,
        at_least,
        offset,
        max_bytes,
    } = request
    else {
        panic!("{request:?}");
    };
    let wanted = Wanted {
        read,
        through,
        at_least,
        offset,
        max_bytes,
    };
    offer.answer(now, &wanted, || Some(snapshot(9, 3 * PART)))
}

fn request(pull: &mut SnapshotPull, now: MonoTime) -> RegistryMessage {
    pull.poll(now).expect("goes on").expect("is due")
}

#[test]
fn a_snapshot_arrives_part_by_part_whatever_is_repeated_or_late() {
    let mut offer = Offer::default();
    let mut pull = SnapshotPull::new(at(0), 5, Slot(7));
    let mut received = Vec::new();
    let whole = loop {
        let part = answer(&mut offer, at(0), request(&mut pull, at(0)));
        assert_eq!(pull.poll(at(0)), Ok(None), "one part at a time");
        // Parts that it has already, and the parts of others.
        for old in received.iter().cloned() {
            assert!(pull.receive(at(0), old).expect("goes on").is_none());
        }
        let mut other = part.clone();
        if let RegistryMessage::SnapshotPart { read, .. } = &mut other {
            *read = 4;
        }
        assert!(pull.receive(at(0), other).expect("goes on").is_none());
        let gone = RegistryMessage::SnapshotGone { read: 4 };
        assert!(pull.receive(at(0), gone).expect("goes on").is_none());
        received.push(part.clone());
        if let Some(whole) = pull.receive(at(0), part).expect("goes on") {
            break whole;
        }
    };
    assert_eq!(received.len(), 4);
    let sent = snapshot(9, 3 * PART);
    assert_eq!(whole.through(), Slot(9));
    assert_eq!((whole.state, whole.core), (sent.state, sent.core));
}

#[test]
fn a_reader_takes_nothing_that_was_not_announced() {
    type Change = fn(&mut RegistryMessage);
    let changes: [(&str, Change); 6] = [
        ("another slot", |part| {
            if let RegistryMessage::SnapshotPart { through, .. } = part {
                *through = Slot(10);
            }
        }),
        ("another size", |part| {
            if let RegistryMessage::SnapshotPart { total, .. } = part {
                *total += 1;
            }
        }),
        ("another hash", |part| {
            if let RegistryMessage::SnapshotPart { sha256, .. } = part {
                sha256[0] ^= 1;
            }
        }),
        ("other content", |part| {
            if let RegistryMessage::SnapshotPart { bytes, .. } = part {
                let mut changed = bytes.to_vec();
                changed[3] ^= 1;
                *bytes = changed.into();
            }
        }),
        ("nothing", |part| {
            if let RegistryMessage::SnapshotPart { bytes, .. } = part {
                *bytes = Bytes::new();
            }
        }),
        ("too much", |part| {
            if let RegistryMessage::SnapshotPart { bytes, .. } = part {
                *bytes = vec![0; PART + 1].into();
            }
        }),
    ];
    for (what, change) in changes {
        let mut offer = Offer::default();
        let mut pull = SnapshotPull::new(at(0), 5, Slot(7));
        let first = answer(&mut offer, at(0), request(&mut pull, at(0)));
        assert!(pull.receive(at(0), first).expect("goes on").is_none());
        let mut second = answer(&mut offer, at(0), request(&mut pull, at(0)));
        change(&mut second);
        let mut result = pull.receive(at(0), second);
        // Content is checked when all of it is there.
        while let Ok(None) = result {
            let part = answer(&mut offer, at(0), request(&mut pull, at(0)));
            result = pull.receive(at(0), part);
        }
        assert_eq!(result.expect_err(what), PullError::Damaged, "{what}");
    }

    // It covers less than what is needed.
    let mut pull = SnapshotPull::new(at(0), 5, Slot(10));
    let read = |at_least| RegistryMessage::SnapshotRead {
        read: 5,
        through: None,
        at_least,
        offset: 0,
        max_bytes: 9,
    };
    let part = answer(&mut Offer::default(), at(0), read(Slot(7)));
    let result = pull.receive(at(0), part);
    assert_eq!(result.expect_err("too old"), PullError::Damaged);
    let refused = answer(&mut Offer::default(), at(0), read(Slot(10)));
    assert_eq!(refused, RegistryMessage::SnapshotGone { read: 5 });
    let result = pull.receive(at(0), refused);
    assert_eq!(result.expect_err("none"), PullError::Gone);
}

#[test]
fn a_snapshot_with_anything_else_in_it_is_damaged() {
    for records in [Vec::new(), vec![Bytes::from_static(b"record")]] {
        let is_damaged = !records.is_empty();
        let whole = Checkpoint {
            state: Bytes::from_static(b"state"),
            core: Bytes::from_static(b"core"),
            records,
        };
        let bytes = Bytes::from(whole.to_bytes());
        let mut pull = SnapshotPull::new(at(0), 5, Slot(7));
        let part = RegistryMessage::SnapshotPart {
            read: 5,
            through: Slot(7),
            total: bytes.len() as u64,
            sha256: Sha256::digest(&bytes).into(),
            offset: 0,
            bytes,
        };
        let result = pull.receive(at(0), part);
        assert_eq!(result.is_err(), is_damaged, "{result:?}");
    }
}

#[test]
fn a_slow_source_is_kept_and_a_silent_one_is_not() {
    let mut offer = Offer::default();
    let mut pull = SnapshotPull::new(at(0), 5, Slot(7));
    // Every answer needs longer than it takes to ask again.
    let mut now = at(0);
    for _ in 0..3 {
        let first = request(&mut pull, now);
        now = now + Duration::from_secs(1);
        request(&mut pull, now);
        assert!(!pull.falters());
        let part = answer(&mut offer, now, first);
        let half = now + Duration::from_millis(500);
        assert!(pull.receive(half, part).expect("goes on").is_none());
        assert!(!pull.falters());
        now = half;
    }
    for _ in 0..2 {
        request(&mut pull, now);
        assert!(!pull.falters());
        now = now + Duration::from_secs(1);
    }
    request(&mut pull, now);
    assert!(pull.falters());
}

#[test]
fn a_reader_asks_again_and_gives_up_in_the_end() {
    let mut pull = SnapshotPull::new(at(0), 5, Slot(7));
    let first = request(&mut pull, at(0));
    for second in 1..10 {
        assert_eq!(pull.deadline(), at(second));
        assert_eq!(request(&mut pull, at(second)), first);
    }
    assert_eq!(pull.poll(at(10)), Err(PullError::Silent));
}

#[test]
fn a_reader_takes_no_crumbs_for_ever() {
    // What comes of `size` bytes, a part of `crumb` after the other.
    let read = |size: usize, crumb: usize, mut pull: SnapshotPull| {
        let bytes = Bytes::from(snapshot(9, size).to_bytes());
        let sha256 = Sha256::digest(&bytes).into();
        for sent in 0.. {
            let ask = match pull.poll(at(0)) {
                Ok(ask) => ask.expect("is due"),
                Err(error) => return (sent, Err(error)),
            };
            let RegistryMessage::SnapshotRead { offset, .. } = ask else {
                panic!("{ask:?}");
            };
            let from = offset as usize;
            let part = RegistryMessage::SnapshotPart {
                read: 5,
                through: Slot(9),
                total: bytes.len() as u64,
                sha256,
                offset,
                bytes: bytes.slice(from..(from + crumb).min(bytes.len())),
            };
            match pull.receive(at(0), part) {
                Ok(None) => {}
                Ok(Some(_)) => return (sent + 1, Ok(())),
                Err(error) => return (sent, Err(error)),
            }
        }
        unreachable!("it ends");
    };
    let pull = || SnapshotPull::new(at(0), 5, Slot(7));
    assert_eq!(read(PART, 1, pull()), (10, Err(PullError::Silent)));
    // A few smaller ones are fine, and a last one of any size.
    assert_eq!(read(11 * PART, PART, pull()), (12, Ok(())));
    assert_eq!(read(2 * PART, PART / 8, pull()), (17, Ok(())));

    let whole = snapshot(9, 3 * PART).to_bytes().len() as u64;
    assert_eq!(read(3 * PART, PART, pull().at_most(whole)), (4, Ok(())));
    let refused = read(3 * PART, PART, pull().at_most(whole - 1));
    assert_eq!(refused, (0, Err(PullError::TooLarge)));
}

#[test]
fn a_snapshot_is_offered_as_long_as_somebody_reads_it() {
    let mut offer = Offer::default();
    let read = |through, at_least, offset, max_bytes| Wanted {
        read: 1,
        through,
        at_least: Slot(at_least),
        offset,
        max_bytes,
    };
    let none = || -> Option<Snapshot> { panic!("the one at hand is enough") };
    let gone = RegistryMessage::SnapshotGone { read: 1 };
    let size = |part: RegistryMessage| match part {
        RegistryMessage::SnapshotPart { bytes, through, .. } => (through, bytes.len()),
        other => panic!("{other:?}"),
    };
    let first = offer.answer(at(0), &read(None, 3, 0, 100), || Some(snapshot(4, 1_000)));
    assert_eq!(size(first), (Slot(4), 100));
    // The room of the reader counts, up to a full part and the end.
    let next = offer.answer(at(1), &read(None, 4, 900, u32::MAX), none);
    assert!(matches!(size(next), (Slot(4), 100..200)));
    for (offset, room) in [(5_000, 10), (u64::MAX, 10), (0, 0)] {
        let part = offer.answer(at(1), &read(Some(Slot(4)), 3, offset, room), none);
        assert_eq!(part, gone, "{offset} {room}");
    }
    assert_eq!(
        offer.answer(at(1), &read(Some(Slot(3)), 3, 0, 9), none),
        gone
    );

    // A reader that needs a later one gets it, and the first one reads on.
    // With another one yet, the snapshot that was read last stays.
    let later = || Some(snapshot(8, 2 * PART));
    let part = offer.answer(at(2), &read(None, 5, 0, u32::MAX), later);
    assert_eq!(size(part), (Slot(8), PART));
    let part = offer.answer(at(3), &read(Some(Slot(4)), 3, 0, 9), none);
    assert_eq!(size(part), (Slot(4), 9));
    let part = offer.answer(at(4), &read(None, 9, 0, 9), || Some(snapshot(9, 10)));
    assert_eq!(size(part), (Slot(9), 9));
    let part = offer.answer(at(4), &read(Some(Slot(4)), 3, 9, 9), none);
    assert_eq!(size(part), (Slot(4), 9));
    let evicted = offer.answer(at(4), &read(Some(Slot(8)), 5, 9, 9), none);
    assert_eq!(evicted, gone);
    // Who does not care gets the later one.
    let part = offer.answer(at(5), &read(None, 3, 0, 9), none);
    assert_eq!(size(part), (Slot(9), 9));
    let too_late = offer.answer(at(5), &read(None, 10, 0, 9), later);
    assert_eq!(too_late, gone);

    // Each of them stays for as long as somebody may come back for it.
    assert_eq!(offer.deadline(), Some(at(34)));
    offer.expire(at(34));
    let old = read(Some(Slot(4)), 3, 0, 9);
    assert_eq!(offer.answer(at(34), &old, none), gone);
    assert_eq!(offer.deadline(), Some(at(35)));
    offer.expire(at(35));
    assert_eq!(offer.deadline(), None);
}

fn name(seq: u64) -> ProposalId {
    ProposalId { seq, ..ID }
}

#[test]
fn an_errand_asks_one_voter_after_the_other() {
    let voters = [1, 2, 3].map(NodeId);
    let mut errands = Errands::default();
    errands.add(at(0), name(1), Bytes::from_static(b"p"));
    let run = |errands: &mut Errands, now, linked: &[u64]| {
        let mut asked = Vec::new();
        errands.run(now, &voters, |to, id, payload| {
            assert_eq!((id, &payload[..]), (name(1), &b"p"[..]));
            asked.push(to.0);
            linked.contains(&to.0)
        });
        asked
    };
    let all = [1, 2, 3];
    assert_eq!(run(&mut errands, at(0), &all), [1]);
    assert_eq!(run(&mut errands, at(0), &all), []);
    // One that is not linked is passed over.
    assert_eq!(run(&mut errands, at(1), &[3]), [2, 3]);
    assert_eq!(run(&mut errands, at(2), &all), [1]);

    // Somebody who refuses is not waited for, except after the last one.
    let refuse = |errands: &mut Errands, now, voter| {
        errands.answered(now, NodeId(voter), &name(1), Err(RelayRefusal::NotVoter))
    };
    assert_eq!(refuse(&mut errands, at(2), 1), None);
    assert_eq!(run(&mut errands, at(2), &all), [2]);
    assert_eq!(refuse(&mut errands, at(2), 2), None);
    assert_eq!(run(&mut errands, at(2), &all), [3]);
    assert_eq!(refuse(&mut errands, at(2), 3), None);
    assert_eq!(run(&mut errands, at(2), &all), []);
    assert_eq!(errands.deadline(), Some(at(3)));

    // The answer of somebody who was not asked means nothing.
    let decided = Ok(Slot(5));
    assert_eq!(errands.answered(at(2), NodeId(9), &name(1), decided), None);
    assert_eq!(run(&mut errands, at(3), &all), [1]);
    let verdict = errands.answered(at(3), NodeId(1), &name(1), decided);
    assert_eq!(verdict, Some(Verdict::Decided));
    assert_eq!(errands.deadline(), None, "the log tells the rest");
    assert!(!errands.complete(&name(1), &Bytes::from_static(b"other")));
    assert!(!errands.complete(&name(2), &Bytes::from_static(b"p")));
    assert!(errands.complete(&name(1), &Bytes::from_static(b"p")));
    assert_eq!(errands.answered(at(3), NodeId(1), &name(1), decided), None);
}

#[test]
fn a_boot_is_refused_by_the_first_who_finds_the_old_process() {
    let voters = [1, 2, 3].map(NodeId);
    let running = Err(RelayRefusal::Running { boot: Slot(7) });
    let asked = |times: u64| {
        let mut errands = Errands::default();
        errands.add(at(0), name(1), Bytes::from_static(b"p"));
        for second in 0..times {
            errands.run(at(second), &voters, |_, _, _| true);
        }
        errands
    };
    let refused = Some(Verdict::Running { boot: Slot(7) });
    // However many were asked by then, and whichever of them says so.
    for (times, voter) in [(1, 1), (2, 1), (2, 2), (4, 1), (4, 3)] {
        let now = at(times - 1);
        let verdict = asked(times).answered(now, NodeId(voter), &name(1), running);
        assert_eq!(verdict, refused, "{voter} of {times}");
    }
    // The word of one that was not asked, or that proposed nothing, does not
    // count.
    let mut errands = asked(1);
    let verdict = errands.answered(at(0), NodeId(2), &name(1), running);
    assert_eq!(verdict, None);
    let busy = Err(RelayRefusal::Busy);
    assert_eq!(errands.answered(at(0), NodeId(1), &name(1), busy), None);
    let verdict = errands.answered(at(0), NodeId(1), &name(1), running);
    assert_eq!(verdict, None);

    // Once it is decided nobody can say that.
    let mut errands = asked(2);
    let decided = Ok(Slot(9));
    let verdict = errands.answered(at(1), NodeId(1), &name(1), decided);
    assert_eq!(verdict, Some(Verdict::Decided));
    let verdict = errands.answered(at(1), NodeId(2), &name(1), running);
    assert_eq!(verdict, None);
}

#[test]
fn a_voter_carries_only_so_many_and_each_for_its_sender() {
    let from = |node, link| Origin {
        peer: PeerId {
            node: NodeId(node),
            boot: None,
        },
        class: LinkClass::Control,
        dialed: false,
        link,
    };
    let origin = |link| from(2, link);
    let own = |seq| (NodeId(2), name(seq));
    let payload = Bytes::from_static(b"p");
    let mut carried = Carried::default();
    for seq in 0..256 {
        let known = carried.look_up(origin(1), &name(seq), &payload);
        assert_eq!(known, Known::No);
        carried.propose(at(0), origin(1), name(seq), &payload);
    }
    let look_up = |carried: &mut Carried, seq| carried.look_up(origin(2), &name(seq), &payload);
    assert_eq!(look_up(&mut carried, 256), Known::Full);
    // The answer goes to whoever asked last.
    assert_eq!(look_up(&mut carried, 0), Known::Pending);
    let other = Bytes::from_static(b"other");
    assert_eq!(carried.settle(&own(0), &other), None);
    assert_eq!(
        carried.look_up(origin(1), &name(0), &other),
        Known::Conflict
    );
    // Somebody else who uses the same name does not get the answer.
    let known = carried.look_up(from(3, 3), &name(0), &payload);
    assert_eq!(known, Known::Full);
    assert_eq!(carried.settle(&(NodeId(3), name(0)), &payload), None);
    assert_eq!(carried.settle(&own(0), &payload), Some(origin(2)));
    assert_eq!(carried.settle(&own(0), &payload), None);
    let known = carried.look_up(from(3, 3), &name(1), &payload);
    assert_eq!(known, Known::No);
    assert_eq!(look_up(&mut carried, 0), Known::No);

    // How long is long enough can change on the way.
    let patience = Duration::from_secs(5);
    assert_eq!(carried.deadline(patience), Some(at(5)));
    carried.expire(at(4), patience);
    assert_eq!(look_up(&mut carried, 1), Known::Pending);
    carried.expire(at(4), Duration::from_secs(4));
    assert_eq!(look_up(&mut carried, 1), Known::No);
    assert_eq!(carried.deadline(patience), None);
}

#[test]
fn a_boot_waits_for_the_host_and_then_for_consensus() {
    let origin = Origin {
        peer: PeerId {
            node: NodeId(2),
            boot: None,
        },
        class: LinkClass::Control,
        dialed: false,
        link: 1,
    };
    let (id, payload) = (name(1), Bytes::from_static(b"p"));
    let own = (NodeId(2), id);
    let patience = Duration::from_secs(5);
    let mut carried = Carried::default();
    carried.hold(at(0), origin, id, payload.clone(), (7, Slot(3)));
    // How long another node may be silent says nothing of the own host.
    let end = at(0) + HOST_WAIT;
    for patience in [1, 5, 600].map(Duration::from_secs) {
        assert_eq!(carried.deadline(patience), Some(end));
        assert_eq!(carried.expire(at(23), patience), []);
    }
    assert_eq!(carried.release(at(23), &own), Some(payload.clone()));
    assert_eq!(carried.release(at(23), &own), None);
    assert_eq!(carried.deadline(patience), Some(at(28)));
    assert_eq!(carried.expire(at(27), patience), []);
    let known = carried.look_up(origin, &id, &payload);
    assert_eq!(known, Known::Pending);
    // Nobody is told of one that may be decided still.
    assert_eq!(carried.expire(at(28), patience), []);
    assert_eq!(carried.look_up(origin, &id, &payload), Known::No);

    // One that was not proposed is given back.
    carried.hold(at(0), origin, id, payload.clone(), (8, Slot(3)));
    assert_eq!(carried.expire(end, patience), [(origin, id)]);
    assert_eq!(carried.held(8), None);
    assert_eq!(carried.release(end, &own), None);
    assert_eq!(carried.deadline(patience), None);
}

#[test]
fn a_refusal_lasts_as_long_as_the_boot_that_it_is_for() {
    let mut carried = Carried::default();
    let (old, new) = (Slot(5), Slot(9));
    let nobody = |_: NodeId| -> Option<Slot> { panic!("there is room") };
    let process = |node, nonce: u16, seq| {
        let mut process = [0; 16];
        process[..2].copy_from_slice(&nonce.to_le_bytes());
        (NodeId(node), ProposalId { process, seq })
    };
    carried.refuse(&process(2, 0, 4), old, nobody);
    carried.refuse(&process(2, 0, 3), old, nobody);
    for seq in 0..=4 {
        assert!(carried.is_refused(&process(2, 0, seq), old), "{seq}");
    }
    assert!(!carried.is_refused(&process(2, 0, 5), old), "asked again");
    assert!(!carried.is_refused(&process(2, 0, 4), new));
    assert!(!carried.is_refused(&process(2, 1, 4), old));
    assert!(!carried.is_refused(&process(3, 0, 4), old));

    // With too many it forgets none of the others for a new one.
    for nonce in 1..256 {
        carried.refuse(&process(2, nonce, 0), old, nobody);
    }
    let runs = |_: NodeId| Some(old);
    carried.refuse(&process(3, 0, 0), old, runs);
    assert!(!carried.is_refused(&process(3, 0, 0), old));
    assert!(carried.is_refused(&process(2, 255, 0), old));
    carried.refuse(&process(2, 0, 6), old, runs);
    assert!(carried.is_refused(&process(2, 0, 6), old));
    // The second node runs as somebody else by now.
    let runs = |node: NodeId| Some(if node == NodeId(2) { new } else { old });
    carried.refuse(&process(3, 0, 0), old, runs);
    assert!(!carried.is_refused(&process(2, 1, 0), old));
    assert!(carried.is_refused(&process(3, 0, 0), old));
}
