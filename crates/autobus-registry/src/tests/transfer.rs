//! Reading and offering snapshots, and handing proposals over, by
//! themselves.

use std::time::Duration;

use autobus_core::peer::{LinkClass, Origin, PeerId};
use autobus_core::time::MonoTime;
use autobus_core::wire::{RegistryMessage, RelayRefusal};
use bytes::Bytes;

use super::*;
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

    // A reader that needs a later one gets it, and the earlier is gone.
    let later = || Some(snapshot(8, 2 * PART));
    let part = offer.answer(at(2), &read(None, 5, 0, u32::MAX), later);
    assert_eq!(size(part), (Slot(8), PART));
    assert_eq!(
        offer.answer(at(2), &read(Some(Slot(4)), 3, 0, 9), none),
        gone
    );
    let too_late = offer.answer(at(2), &read(None, 9, 0, 9), later);
    assert_eq!(too_late, gone);

    assert_eq!(offer.deadline(), Some(at(32)));
    offer.expire(at(31));
    assert!(offer.deadline().is_some());
    offer.expire(at(32));
    assert_eq!(offer.deadline(), None);
    assert_eq!(
        offer.answer(at(32), &read(Some(Slot(8)), 3, 0, 9), none),
        gone
    );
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
fn a_boot_is_called_refused_only_if_nobody_can_have_proposed_it() {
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
    let mut errands = asked(1);
    let verdict = errands.answered(at(0), NodeId(1), &name(1), running);
    assert_eq!(verdict, refused);

    // The first one refused in time, or said nothing.
    let mut errands = asked(1);
    let busy = Err(RelayRefusal::Busy);
    assert_eq!(errands.answered(at(0), NodeId(1), &name(1), busy), None);
    errands.run(at(0), &voters, |_, _, _| true);
    let verdict = errands.answered(at(0), NodeId(2), &name(1), running);
    assert_eq!(verdict, refused);
    let verdict = asked(2).answered(at(1), NodeId(2), &name(1), running);
    assert_eq!(verdict, Some(Verdict::Unclear));
    // Nor is one that was asked twice sure to remember the first time.
    let verdict = asked(4).answered(at(3), NodeId(1), &name(1), running);
    assert_eq!(verdict, Some(Verdict::Unclear));

    let mut errands = asked(2);
    let decided = Ok(Slot(9));
    let verdict = errands.answered(at(1), NodeId(1), &name(1), decided);
    assert_eq!(verdict, Some(Verdict::Decided));
    let verdict = errands.answered(at(1), NodeId(2), &name(1), running);
    assert_eq!(verdict, None);
}

#[test]
fn a_voter_carries_only_so_many_and_forgets_the_oldest_answers() {
    let origin = |link| Origin {
        peer: PeerId {
            node: NodeId(2),
            boot: None,
        },
        class: LinkClass::Control,
        dialed: false,
        link,
    };
    let payload = Bytes::from_static(b"p");
    let mut carried = Carried::default();
    for seq in 0..256 {
        let known = carried.look_up(origin(1), &name(seq), &payload);
        assert_eq!(known, Known::No);
        carried.propose(origin(1), name(seq), &payload, at(5));
    }
    let look_up = |carried: &mut Carried, seq| carried.look_up(origin(2), &name(seq), &payload);
    assert_eq!(look_up(&mut carried, 256), Known::Full);
    // The answer goes to whoever asked last.
    assert_eq!(look_up(&mut carried, 0), Known::Pending);
    let other = Bytes::from_static(b"other");
    assert_eq!(carried.decide(&name(0), &other, Slot(6)), None);
    assert_eq!(
        carried.look_up(origin(1), &name(0), &other),
        Known::Conflict
    );
    assert_eq!(carried.decide(&name(0), &payload, Slot(7)), Some(origin(2)));
    assert_eq!(carried.decide(&name(0), &payload, Slot(8)), None);
    assert_eq!(look_up(&mut carried, 0), Known::Decided(Slot(7)));
    assert_eq!(look_up(&mut carried, 256), Known::No);

    carried.expire(at(4));
    assert_eq!(look_up(&mut carried, 1), Known::Pending);
    carried.expire(at(5));
    assert_eq!(look_up(&mut carried, 1), Known::No);
    assert_eq!(look_up(&mut carried, 0), Known::Decided(Slot(7)));
    assert_eq!(carried.deadline(), None);
    for seq in 1..=256 {
        carried.propose(origin(1), name(seq), &payload, at(9));
        carried.decide(&name(seq), &payload, Slot(seq));
    }
    assert_eq!(look_up(&mut carried, 0), Known::No, "the oldest");
    assert_eq!(look_up(&mut carried, 1), Known::Decided(Slot(1)));
}
