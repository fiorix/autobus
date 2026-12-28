//! A coordinator that asks again for the end of an epoch gets no second answer
//! while the first one is on its way, and always gets one after that, however
//! that went.

use super::*;
use crate::waiting::looks;
use autobus_core::range::OffsetRange;
use autobus_core::registry::{Decision, TailReport};
use autobus_core::store::Startup;
use autobus_core::wire::{DecisionRef, RangeCall, Repair};

/// Answers at once what it has an answer for, and takes the rest.
struct Script {
    startup: Startup,
    ops: Vec<StoreOp>,
    at_once: VecDeque<Result<StoreReply, StoreError>>,
}

impl Script {
    fn new() -> Self {
        Self {
            startup: Host::new().store.startup().clone(),
            ops: Vec::new(),
            at_once: VecDeque::new(),
        }
    }
}

impl LocalStore for Script {
    fn startup(&self) -> &Startup {
        &self.startup
    }
    fn submit(&mut self, op: StoreOp, _: MonoTime) -> Result<Started, StoreError> {
        self.ops.push(op);
        match self.at_once.pop_front() {
            Some(result) => result.map(Started::Ready),
            None => Ok(Started::Pending(Ticket(self.ops.len() as u64))),
        }
    }
    fn poll(&mut self) -> Option<StoreEvent> {
        None
    }
    fn lacks(&self, _: EpochKey, ranges: &[OffsetRange]) -> Vec<OffsetRange> {
        ranges.to_vec()
    }
    fn advance(&mut self, _: MonoTime, _: u64) {}
}

struct Rig {
    replica: Replica,
    store: Script,
    out: Vec<Output>,
}

impl Rig {
    fn new() -> Self {
        let mut closing = epoch();
        closing.phase = Phase::Closing;
        closing.superseded = Some(Slot(9));
        Self {
            replica: Replica::new(member().replica, view(closing, 9)),
            store: Script::new(),
            out: Vec::new(),
        }
    }

    fn send(&mut self, origin: Origin, request: Request) {
        self.replica
            .on_request(&mut self.store, NOW, origin, request, &mut self.out);
    }

    /// Returns whether the store was asked for anything.
    fn ask(&mut self, origin: Origin) -> bool {
        let before = self.store.ops.len();
        self.send(origin, seal());
        self.store.ops.len() > before
    }

    // The store comes back with what it was asked for last.
    fn complete(&mut self, result: Result<StoreReply, StoreError>) {
        let ticket = Ticket(self.store.ops.len() as u64);
        let event = StoreEvent::Complete { ticket, result };
        self.replica
            .on_store_event(&mut self.store, NOW, event, &mut self.out);
    }
}

fn fenced() -> StoreReply {
    StoreReply::Fenced(FenceReceipt {
        key: member().key,
        member: member().replica,
        answered_by: member().replica,
        applied: Slot(9),
    })
}

fn sealed() -> StoreReply {
    StoreReply::Sealed(TailReport {
        clean: true,
        floor: Offset::ZERO,
        tail: offset(1),
        unavailable: Vec::new(),
        committed: Offset::ZERO,
        retained_bytes: 100,
        newest_ms: 10,
        beyond: Vec::new(),
    })
}

// How a fence or a seal can end: whether it waits before that, and with what.
fn ways(good: StoreReply) -> Vec<(bool, Result<StoreReply, StoreError>)> {
    let results = [
        Ok(good),
        // One that belongs to another request.
        Ok(StoreReply::Done),
        Err(StoreError::Io),
        Err(StoreError::Stale),
        Err(StoreError::Trimmed { floor: Offset::MAX }),
    ];
    let waits = [false, true];
    let ways = waits.map(|waits| results.clone().map(|result| (waits, result)));
    ways.into_iter().flatten().collect()
}

#[test]
fn who_asks_again_after_the_end_is_answered_however_that_came() {
    let link = origin(LinkClass::Control, 12);
    let mut seals = 0;
    for (fence_waits, fence) in ways(fenced()) {
        for (seal_waits, end) in ways(sealed()) {
            let way = format!("{fence_waits} {fence:?}, {seal_waits} {end:?}");
            let mut rig = Rig::new();
            let is_fenced = fence == Ok(fenced());
            if !fence_waits {
                rig.store.at_once.push_back(fence.clone());
                if !seal_waits && is_fenced {
                    rig.store.at_once.push_back(end.clone());
                }
            }
            assert!(rig.ask(link), "{way}");
            if fence_waits {
                assert!(!rig.ask(link), "{way}");
                if !seal_waits && is_fenced {
                    rig.store.at_once.push_back(end.clone());
                }
                rig.complete(fence.clone());
            }
            if is_fenced && seal_waits {
                assert!(!rig.ask(link), "{way}");
                rig.complete(end.clone());
            }
            seals += usize::from(is_fenced);
            assert_eq!(rig.store.ops.len(), 1 + usize::from(is_fenced), "{way}");
            let told = usize::from(is_fenced) + usize::from(is_fenced && end == Ok(sealed()));
            assert_eq!(rig.out.len(), told, "{way}");
            assert!(rig.replica.pending.is_empty(), "{way}");

            // Now it all goes well.
            rig.out.clear();
            assert!(rig.ask(link), "{way}");
            rig.complete(Ok(fenced()));
            rig.complete(Ok(sealed()));
            let [
                Output::Reply {
                    reply: Reply::Fenced(_),
                    origin: first,
                },
                Output::Reply {
                    reply: Reply::Sealed(_),
                    origin: second,
                },
            ] = rig.out[..]
            else {
                panic!("{way}: {:?}", rig.out);
            };
            assert_eq!([first, second], [link; 2]);
        }
    }
    assert_eq!(seals, 2 * 10);
}

#[test]
fn an_answer_on_its_way_to_one_holds_up_nobody_else() {
    let mut rig = Rig::new();
    let [one, other] = coordinators();
    // The same node again, after its link was cut.
    let again = Origin { link: 14, ..one };
    for link in [one, other, again] {
        assert!(rig.ask(link) && !rig.ask(link));
    }
    // The answer to the last one is there, and those to the others are not.
    rig.complete(Err(StoreError::Io));
    assert!(!rig.ask(one) && !rig.ask(other) && rig.ask(again));
}

#[test]
fn a_seal_or_a_check_takes_no_longer_the_more_there_is_that_waits() {
    let looks_with = |waiting: u64| {
        let mut rig = Rig::new();
        for link in 0..waiting {
            assert!(rig.ask(origin(LinkClass::Control, 100 + link)));
        }
        assert_eq!(rig.replica.pending.len() as u64, waiting);
        looks();
        // One that is new, one that is not, and what becomes of the new one.
        let link = origin(LinkClass::Control, 1);
        assert!(rig.ask(link) && !rig.ask(link));
        rig.complete(Ok(fenced()));
        rig.complete(Ok(sealed()));
        let seal = looks();

        let mut decided = epoch();
        decided.superseded = Some(Slot(9));
        decided.phase = Phase::Decided;
        decided.decision = Some(Decision {
            decided_at: Slot(10),
            version: 1,
            end: offset(1),
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: Some(0),
        });
        rig.replica.on_view(view(decided, 11));
        let call = |id| RangeCall {
            id,
            to: member().replica,
            key: member().key,
            required_slot: Slot(11),
            decision: Some(DecisionRef {
                decided_at: Slot(10),
                version: 1,
            }),
            range: OffsetRange::new(offset(1), offset(1)).unwrap(),
            timeout_ms: 100,
        };
        rig.send(link, Request::Verify(call(1)));
        rig.send(link, Request::Verify(call(1)));
        let repair = |id| {
            Request::Repair(Repair {
                call: call(id),
                source: boot(3, 7),
            })
        };
        rig.send(link, repair(2));
        rig.send(link, repair(2));
        assert_eq!(rig.replica.pending.ranges().len(), 2);
        (seal, looks())
    };
    let (seal, check) = looks_with(1);
    assert_eq!(seal, 0);
    assert!(check > 0);
    assert_eq!(looks_with(500), (seal, check));
}
