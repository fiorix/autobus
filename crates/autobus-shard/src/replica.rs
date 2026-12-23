//! The storage replica of a node: it answers stores, commits and seals for
//! every epoch the node is a member of.
//!
//! The replica holds no data. It checks each request against the applied
//! registry view and hands the work to the local store, which owns the
//! bytes and the durable markers. A request that names a registry slot the
//! node has not applied yet is answered with how far the node is, so the
//! sender retries instead of mistaking lag for refusal.

use std::collections::BTreeMap;
use std::sync::Arc;

use autobus_core::id::{Incarnation, Member, NodeId, Slot};
use autobus_core::registry::{FenceReceipt, Phase, RegistryView, SealAnswer};
use autobus_core::store::{
    Append, LocalStore, Started, StoreError, StoreEvent, StoreOp, StoreReply, Ticket,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Commit, Lag, Refusal, Reply, Request, Seal, Store, StoreAnswer};

/// What the host must do for the replica.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Output {
    /// Send `reply` to `to`.
    Send {
        /// The peer.
        to: NodeId,
        /// The message.
        reply: Reply,
    },
    /// A request needs the registry applied through `through`. The host
    /// should catch up now instead of waiting for its next poll.
    CatchUp {
        /// The slot the request required.
        through: Slot,
    },
}

// Work handed to the store whose completion produces a reply.
#[derive(Clone, Debug)]
enum Pending {
    Store { member: Member },
    Fence { member: Member, from: NodeId },
    Seal { fence: FenceReceipt, from: NodeId },
}

/// The storage replica of one node incarnation.
#[derive(Debug)]
pub struct Replica {
    boot: Incarnation,
    view: Arc<RegistryView>,
    pending: BTreeMap<Ticket, Pending>,
}

impl Replica {
    /// A replica for the process whose boot the registry applied as `boot`,
    /// starting from the applied state `view`.
    pub fn new(boot: Incarnation, view: Arc<RegistryView>) -> Self {
        Self {
            boot,
            view,
            pending: BTreeMap::new(),
        }
    }

    /// Adopts a newer applied registry state.
    pub fn on_view(&mut self, view: Arc<RegistryView>) {
        if view.applied >= self.view.applied {
            self.view = view;
        }
    }

    /// Handles a request that arrived from `from`. Replies go back to that
    /// peer. A `Stop` is for a sequencer and is ignored here.
    pub fn on_request(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        from: NodeId,
        request: Request,
        out: &mut Vec<Output>,
    ) {
        match request {
            Request::Store(request) => self.on_store(store, now, from, request, out),
            Request::Commit(Commit { member, committed }) => {
                // Only the sequencer of the epoch speaks for its commit. A
                // commit for a member this boot does not hold is stale
                // news, and the store refuses it by itself.
                if from == member.sequencer.node {
                    let _ = store.submit(StoreOp::Commit { member, committed }, now);
                }
            }
            Request::Seal(request) => self.on_seal(store, now, from, request, out),
            Request::Stop(_) => {}
        }
    }

    /// Handles an event the store reported.
    pub fn on_store_event(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        event: StoreEvent,
        out: &mut Vec<Output>,
    ) {
        match event {
            StoreEvent::Complete { ticket, result } => {
                if let Some(pending) = self.pending.remove(&ticket) {
                    self.finish(store, now, pending, result, out);
                }
            }
            StoreEvent::Durable { member, through } => out.push(Output::Send {
                to: member.sequencer.node,
                reply: Reply::Durable { member, through },
            }),
            // Capacity and faults concern the host and the sequencer's
            // next store, which the store itself will refuse.
            // The host acts on these: it pauses admission, or stops.
            StoreEvent::Capacity { .. } | StoreEvent::Fault { .. } | StoreEvent::Halted => {}
        }
    }

    fn on_store(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        from: NodeId,
        request: Store,
        out: &mut Vec<Output>,
    ) {
        let member = request.member;
        let answer = match self.check_store(from, &request) {
            Err(answer) => {
                if matches!(answer, StoreAnswer::Lag(Lag::Behind { .. })) {
                    out.push(Output::CatchUp {
                        through: request.required_slot,
                    });
                }
                answer
            }
            Ok(()) => {
                let op = StoreOp::Append(Append {
                    member,
                    required_slot: request.required_slot,
                    records: request.records,
                    committed: request.committed,
                });
                match store.submit(op, now) {
                    Ok(Started::Ready(StoreReply::Stored { tail })) => StoreAnswer::Stored { tail },
                    Ok(Started::Ready(_)) => StoreAnswer::Refused(Refusal::Invalid),
                    Ok(Started::Pending(ticket)) => {
                        self.pending.insert(ticket, Pending::Store { member });
                        return;
                    }
                    Err(error) => store_answer(error),
                }
            }
        };
        out.push(self.store_reply(from, member, answer));
    }

    // Everything the registry decides about a store. The store checks the
    // rest: its own fence, contiguity, conflicts and capacity.
    fn check_store(&self, from: NodeId, request: &Store) -> Result<(), StoreAnswer> {
        let member = request.member;
        // A store comes from the node that sequences the epoch, over the
        // link that authenticated it.
        if from != member.sequencer.node {
            return Err(StoreAnswer::Refused(Refusal::Stale));
        }
        if self.view.applied < request.required_slot {
            return Err(StoreAnswer::Lag(Lag::Behind {
                applied: self.view.applied,
            }));
        }
        // A restarted process never resumes the assignment of an earlier
        // boot: what that boot held in memory is gone.
        if member.replica != self.boot {
            return Err(StoreAnswer::Refused(Refusal::Stale));
        }
        let stale = StoreAnswer::Refused(Refusal::Stale);
        let shard = self.view.shard(member.key.shard).ok_or(stale)?;
        let epoch = shard.epoch(member.key).ok_or(stale)?;
        if epoch.sequencer != member.sequencer || !epoch.replicas.contains(&member.replica) {
            return Err(stale);
        }
        // Once the end is fixed nothing may be added, fenced here or not.
        if matches!(epoch.phase, Phase::Decided | Phase::Recovered) {
            return Err(StoreAnswer::Refused(Refusal::Fenced));
        }
        // A successor stores only once every earlier end is fixed. A
        // sequencer that asks sooner did not require a late enough slot.
        let open_predecessor = shard
            .epochs
            .iter()
            .take_while(|other| other.key != member.key)
            .any(|other| !matches!(other.phase, Phase::Decided | Phase::Recovered));
        if open_predecessor {
            return Err(StoreAnswer::Refused(Refusal::Invalid));
        }
        // The slot recorded with the open marker is what a restart must
        // apply before it serves. A request that names less than the gate
        // of its own epoch would record too little. The gate is the later
        // of the epoch's creation and every earlier decision, and it holds
        // for an epoch that has since been superseded as well: the shard's
        // own gate speaks only for the current one.
        let decided_before = shard
            .epochs
            .iter()
            .take_while(|other| other.key != member.key)
            .filter_map(|other| other.decision.as_ref())
            .map(|decision| decision.decided_at);
        let current_gate = shard
            .store_gate
            .filter(|_| shard.current == Some(member.key));
        let gate = decided_before
            .chain(current_gate)
            .fold(epoch.created, Slot::max);
        if request.required_slot < gate {
            return Err(StoreAnswer::Refused(Refusal::Invalid));
        }
        Ok(())
    }

    fn on_seal(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        from: NodeId,
        request: Seal,
        out: &mut Vec<Output>,
    ) {
        let member = request.member;
        if self.view.applied < request.required_slot {
            out.push(Output::CatchUp {
                through: request.required_slot,
            });
            out.push(Output::Send {
                to: from,
                reply: Reply::SealBehind {
                    member,
                    applied: self.view.applied,
                },
            });
            return;
        }
        // Only a superseded epoch is sealed, and only by the node the
        // assignment names: this boot or an earlier one of the same node.
        let ours = member.replica.node == self.boot.node
            && member.replica.generation == self.boot.generation
            && member.replica.boot_slot <= self.boot.boot_slot;
        let sealable = self.view.epoch(member.key).is_some_and(|epoch| {
            epoch.superseded.is_some()
                && epoch.sequencer == member.sequencer
                && epoch.replicas.contains(&member.replica)
        });
        if !ours || !sealable {
            return;
        }
        let op = StoreOp::Fence {
            member,
            applied: self.view.applied,
        };
        self.start(store, now, op, Pending::Fence { member, from }, out);
    }

    // Submits `op` and either finishes it at once or remembers it.
    fn start(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        op: StoreOp,
        pending: Pending,
        out: &mut Vec<Output>,
    ) {
        match store.submit(op, now) {
            Ok(Started::Ready(reply)) => self.finish(store, now, pending, Ok(reply), out),
            Ok(Started::Pending(ticket)) => {
                self.pending.insert(ticket, pending);
            }
            Err(error) => self.finish(store, now, pending, Err(error), out),
        }
    }

    fn finish(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        pending: Pending,
        result: Result<StoreReply, StoreError>,
        out: &mut Vec<Output>,
    ) {
        match (pending, result) {
            (Pending::Store { member }, result) => {
                let answer = match result {
                    Ok(StoreReply::Stored { tail }) => StoreAnswer::Stored { tail },
                    Ok(_) => StoreAnswer::Refused(Refusal::Invalid),
                    Err(error) => store_answer(error),
                };
                out.push(self.store_reply(member.sequencer.node, member, answer));
            }
            (Pending::Fence { member, from }, Ok(StoreReply::Fenced(fence))) => {
                // The refusal is durable: say so before the tail is flushed,
                // so the coordinator can record the fence without waiting.
                out.push(Output::Send {
                    to: from,
                    reply: Reply::Fenced(fence),
                });
                let op = StoreOp::Seal { member };
                self.start(store, now, op, Pending::Seal { fence, from }, out);
            }
            (Pending::Seal { fence, from }, Ok(StoreReply::Sealed(tail))) => {
                out.push(Output::Send {
                    to: from,
                    reply: Reply::Sealed(SealAnswer {
                        fence,
                        tail: Some(tail),
                    }),
                });
            }
            // A fence or seal that failed leaves the coordinator without an
            // answer. It asks again, and a repeat returns what the journal
            // holds.
            (Pending::Fence { .. } | Pending::Seal { .. }, _) => {}
        }
    }

    fn store_reply(&self, to: NodeId, member: Member, answer: StoreAnswer) -> Output {
        Output::Send {
            to,
            reply: Reply::Store {
                member,
                responder: self.boot,
                answer,
            },
        }
    }
}

fn store_answer(error: StoreError) -> StoreAnswer {
    match error {
        StoreError::Busy => StoreAnswer::Lag(Lag::Busy),
        StoreError::RecoveryStalled => StoreAnswer::Lag(Lag::RecoveryStalled),
        StoreError::Full => StoreAnswer::Refused(Refusal::Full),
        StoreError::Fenced => StoreAnswer::Refused(Refusal::Fenced),
        StoreError::Stale => StoreAnswer::Refused(Refusal::Stale),
        StoreError::Dirty => StoreAnswer::Refused(Refusal::Dirty),
        StoreError::Hole { expected } => StoreAnswer::Refused(Refusal::Hole { expected }),
        StoreError::Conflict => StoreAnswer::Refused(Refusal::Conflict),
        StoreError::Trimmed { floor } => StoreAnswer::Refused(Refusal::Trimmed { floor }),
        // A failed device leaves the epoch dirty at the store.
        StoreError::Io => StoreAnswer::Refused(Refusal::Dirty),
        StoreError::Invalid
        | StoreError::Corrupt(_)
        | StoreError::Unavailable(_)
        | StoreError::TooLarge { .. } => StoreAnswer::Refused(Refusal::Invalid),
    }
}

#[cfg(test)]
mod tests {
    use autobus_core::id::Offset;
    use autobus_core::registry::{Decision, TailReport};
    use autobus_core::store::Marker;

    use super::*;
    use crate::model::{ModelStore, epoch_view, incarnation, key, offset, record, view};

    const SEQUENCER: u64 = 1;
    const COORDINATOR: NodeId = NodeId(9);

    fn member(epoch: u32, boot_slot: u64) -> Member {
        Member {
            key: key(0, epoch),
            sequencer: incarnation(SEQUENCER, 5),
            replica: incarnation(2, boot_slot),
        }
    }

    // Node 2, booted at slot 6, replica of epoch 1 created at slot 8.
    fn open_epoch(applied: u64) -> Arc<RegistryView> {
        let epoch = epoch_view(
            1,
            incarnation(SEQUENCER, 5),
            &[incarnation(2, 6)],
            8,
            Phase::Open,
        );
        view(applied, vec![epoch])
    }

    fn booted(boot_slot: u64, view: Arc<RegistryView>) -> (Replica, ModelStore) {
        let mut store = ModelStore::new();
        boot(&mut store, boot_slot);
        (Replica::new(incarnation(2, boot_slot), view), store)
    }

    fn boot(store: &mut ModelStore, boot_slot: u64) {
        store
            .submit(
                StoreOp::BeginBoot(incarnation(2, boot_slot)),
                MonoTime::ZERO,
            )
            .expect("boot accepted");
        store.settle();
        while store.poll().is_some() {}
    }

    fn store_request(epoch: u32, required: u64, offsets: std::ops::RangeInclusive<u64>) -> Request {
        Request::Store(Store {
            member: member(epoch, 6),
            required_slot: Slot(required),
            committed: Offset::ZERO,
            records: offsets
                .map(|at| record(key(0, epoch), at, "orders", None))
                .collect(),
        })
    }

    // Feeds completed store events back into the replica.
    fn pump(replica: &mut Replica, store: &mut ModelStore, out: &mut Vec<Output>) {
        loop {
            store.settle();
            let mut any = false;
            while let Some(event) = store.poll() {
                any = true;
                replica.on_store_event(store, MonoTime::ZERO, event, out);
            }
            if !any && store.pending() == 0 {
                return;
            }
        }
    }

    fn answers(out: &[Output]) -> Vec<StoreAnswer> {
        out.iter()
            .filter_map(|output| match output {
                Output::Send {
                    reply: Reply::Store { answer, .. },
                    ..
                } => Some(*answer),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn the_first_store_waits_for_the_open_marker_and_later_ones_do_not() {
        let (mut replica, mut store) = booted(6, open_epoch(8));
        let mut out = Vec::new();
        let from = NodeId(SEQUENCER);

        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            from,
            store_request(1, 8, 1..=2),
            &mut out,
        );
        assert!(out.is_empty(), "no reply before the open marker is synced");
        assert_eq!(store.marker(key(0, 1)), Marker::Empty);
        pump(&mut replica, &mut store, &mut out);
        assert_eq!(answers(&out), [StoreAnswer::Stored { tail: offset(2) }]);
        assert_eq!(store.marker(key(0, 1)), Marker::Open);

        out.clear();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            from,
            store_request(1, 8, 3..=3),
            &mut out,
        );
        assert_eq!(answers(&out), [StoreAnswer::Stored { tail: offset(3) }]);
        assert_eq!(store.pending(), 0, "a steady store touches memory only");
        // Nothing is durable until a flush.
        assert_eq!(store.synced(key(0, 1)), 0);
    }

    #[test]
    fn a_repeat_is_acknowledged_and_a_hole_or_conflict_is_refused() {
        let (mut replica, mut store) = booted(6, open_epoch(8));
        let mut out = Vec::new();
        let from = NodeId(SEQUENCER);
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            from,
            store_request(1, 8, 1..=3),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        out.clear();

        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            from,
            store_request(1, 8, 2..=3),
            &mut out,
        );
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            from,
            store_request(1, 8, 5..=5),
            &mut out,
        );
        // Offset 3 again, but for another queue than the stored record.
        let request = Request::Store(Store {
            member: member(1, 6),
            required_slot: Slot(8),
            committed: Offset::ZERO,
            records: vec![record(key(0, 1), 3, "invoices", None)],
        });
        replica.on_request(&mut store, MonoTime::ZERO, from, request, &mut out);
        assert_eq!(
            answers(&out),
            [
                StoreAnswer::Stored { tail: offset(3) },
                StoreAnswer::Refused(Refusal::Hole {
                    expected: offset(4)
                }),
                StoreAnswer::Refused(Refusal::Conflict),
            ]
        );
    }

    #[test]
    fn a_store_ahead_of_the_applied_registry_is_answered_behind() {
        let (mut replica, mut store) = booted(6, open_epoch(8));
        let mut out = Vec::new();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            NodeId(SEQUENCER),
            store_request(1, 12, 1..=1),
            &mut out,
        );
        assert_eq!(out[0], Output::CatchUp { through: Slot(12) });
        assert_eq!(
            answers(&out),
            [StoreAnswer::Lag(Lag::Behind { applied: Slot(8) })]
        );
        assert_eq!(store.pending(), 0, "nothing reached the store");

        // Once caught up the same request is stored.
        replica.on_view(open_epoch(12));
        out.clear();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            NodeId(SEQUENCER),
            store_request(1, 12, 1..=1),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        assert_eq!(answers(&out), [StoreAnswer::Stored { tail: offset(1) }]);
    }

    #[test]
    fn a_later_boot_never_resumes_the_assignment_of_an_earlier_one() {
        // The view still names boot 6 as the replica; this process is boot 20.
        let (mut replica, mut store) = booted(20, open_epoch(21));
        let mut out = Vec::new();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            NodeId(SEQUENCER),
            store_request(1, 8, 1..=1),
            &mut out,
        );
        assert_eq!(answers(&out), [StoreAnswer::Refused(Refusal::Stale)]);
    }

    #[test]
    fn a_successor_stores_only_once_every_earlier_end_is_fixed() {
        let sequencer = incarnation(SEQUENCER, 5);
        let replicas = [incarnation(2, 6)];
        let with_predecessor = |phase: Phase| {
            let mut old = epoch_view(1, sequencer, &replicas, 8, phase);
            if matches!(phase, Phase::Decided | Phase::Recovered) {
                old.decision = Some(Decision {
                    decided_at: Slot(11),
                    version: 0,
                    end: offset(3),
                    losses: Vec::new(),
                    sources: Vec::new(),
                    retained_bytes: 0,
                });
            }
            view(
                12,
                vec![old, epoch_view(2, sequencer, &replicas, 9, Phase::Open)],
            )
        };
        for (phase, expected) in [
            (Phase::Closing, Some(StoreAnswer::Refused(Refusal::Invalid))),
            (Phase::Fenced, Some(StoreAnswer::Refused(Refusal::Invalid))),
            (Phase::Decided, None),
            (Phase::Recovered, None),
        ] {
            let (mut replica, mut store) = booted(6, with_predecessor(phase));
            let mut out = Vec::new();
            replica.on_request(
                &mut store,
                MonoTime::ZERO,
                NodeId(SEQUENCER),
                store_request(2, 11, 1..=1),
                &mut out,
            );
            pump(&mut replica, &mut store, &mut out);
            let stored = StoreAnswer::Stored { tail: offset(1) };
            assert_eq!(answers(&out), [expected.unwrap_or(stored)], "{phase:?}");

            // The decided predecessor itself takes nothing more.
            if expected.is_none() {
                out.clear();
                replica.on_request(
                    &mut store,
                    MonoTime::ZERO,
                    NodeId(SEQUENCER),
                    store_request(1, 8, 1..=1),
                    &mut out,
                );
                assert_eq!(answers(&out), [StoreAnswer::Refused(Refusal::Fenced)]);
            }
        }
    }

    fn seal(epoch: u32, boot_slot: u64, required: u64) -> Request {
        Request::Seal(Seal {
            member: member(epoch, boot_slot),
            required_slot: Slot(required),
        })
    }

    fn superseded(applied: u64) -> Arc<RegistryView> {
        let sequencer = incarnation(SEQUENCER, 5);
        view(
            applied,
            vec![epoch_view(
                1,
                sequencer,
                &[incarnation(2, 6)],
                8,
                Phase::Closing,
            )],
        )
    }

    fn sealed(out: &[Output]) -> (Vec<FenceReceipt>, Vec<TailReport>) {
        let mut fences = Vec::new();
        let mut tails = Vec::new();
        for output in out {
            match output {
                Output::Send {
                    to,
                    reply: Reply::Fenced(receipt),
                } => {
                    assert_eq!(*to, COORDINATOR);
                    fences.push(*receipt);
                }
                Output::Send {
                    to,
                    reply: Reply::Sealed(answer),
                } => {
                    assert_eq!(*to, COORDINATOR);
                    tails.push(answer.tail.clone().expect("a sealed answer has a tail"));
                }
                _ => {}
            }
        }
        (fences, tails)
    }

    #[test]
    fn a_seal_fences_first_and_then_reports_the_flushed_tail() {
        let (mut replica, mut store) = booted(6, open_epoch(8));
        let mut out = Vec::new();
        let from = NodeId(SEQUENCER);
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            from,
            store_request(1, 8, 1..=3),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        let commit = Request::Commit(Commit {
            member: member(1, 6),
            committed: offset(2),
        });
        replica.on_request(&mut store, MonoTime::ZERO, from, commit, &mut out);
        out.clear();

        // The replica has not applied the superseding slot yet.
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            COORDINATOR,
            seal(1, 6, 9),
            &mut out,
        );
        assert_eq!(
            out,
            [
                Output::CatchUp { through: Slot(9) },
                Output::Send {
                    to: COORDINATOR,
                    reply: Reply::SealBehind {
                        member: member(1, 6),
                        applied: Slot(8)
                    },
                },
            ]
        );

        replica.on_view(superseded(9));
        out.clear();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            COORDINATOR,
            seal(1, 6, 9),
            &mut out,
        );
        // Admission is closed at once, before the fence is synced.
        let mut late = Vec::new();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            from,
            store_request(1, 8, 4..=4),
            &mut late,
        );
        assert_eq!(answers(&late), [StoreAnswer::Refused(Refusal::Fenced)]);

        // One step syncs the fence: the receipt leaves before the tail does.
        store.step();
        let event = store.poll().expect("fence completion");
        replica.on_store_event(&mut store, MonoTime::ZERO, event, &mut out);
        let (fences, tails) = sealed(&out);
        assert_eq!(fences.len(), 1);
        assert!(tails.is_empty());
        assert_eq!(fences[0].member, incarnation(2, 6));
        assert_eq!(fences[0].answered_by, incarnation(2, 6));
        assert_eq!(fences[0].applied, Slot(9));

        pump(&mut replica, &mut store, &mut out);
        let (_, tails) = sealed(&out);
        assert_eq!(tails.len(), 1);
        assert!(tails[0].clean);
        assert_eq!(tails[0].tail, offset(3));
        assert_eq!(tails[0].committed, offset(2));
        assert!(tails[0].retained_bytes > 0);
        assert_eq!(store.marker(key(0, 1)), Marker::Sealed);

        // A repeated seal returns the persisted evidence.
        out.clear();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            COORDINATOR,
            seal(1, 6, 9),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        let (fences_again, tails_again) = sealed(&out);
        assert_eq!(fences_again, fences);
        assert_eq!(tails_again, tails);
    }

    #[test]
    fn an_epoch_that_never_stored_is_fenced_and_clean_at_zero() {
        let (mut replica, mut store) = booted(6, superseded(9));
        let mut out = Vec::new();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            COORDINATOR,
            seal(1, 6, 9),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        let (fences, tails) = sealed(&out);
        assert_eq!(fences.len(), 1);
        assert!(tails[0].clean);
        assert_eq!(tails[0].tail, Offset::ZERO);
    }

    // Stores three records in epoch 1, flushes the first two, then stops
    // the process cleanly or not and boots again at slot 20.
    fn restarted(clean: bool) -> (Replica, ModelStore) {
        let (mut replica, mut store) = booted(6, open_epoch(8));
        let mut out = Vec::new();
        let from = NodeId(SEQUENCER);
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            from,
            store_request(1, 8, 1..=2),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        store
            .submit(StoreOp::Flush, MonoTime::ZERO)
            .expect("flush accepted");
        pump(&mut replica, &mut store, &mut out);
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            from,
            store_request(1, 8, 3..=3),
            &mut out,
        );
        if clean {
            store
                .submit(StoreOp::Shutdown, MonoTime::ZERO)
                .expect("shutdown accepted");
            store.settle();
        } else {
            store.crash();
        }
        boot(&mut store, 20);
        (Replica::new(incarnation(2, 20), superseded(21)), store)
    }

    #[test]
    fn a_later_boot_seals_for_the_old_member_after_a_clean_stop() {
        let (mut replica, mut store) = restarted(true);
        assert!(store.startup().clean_shutdown);
        assert_eq!(store.startup().last_boot, Some(incarnation(2, 6)));
        assert_eq!(store.startup().highest_slot, Slot(8));
        let mut out = Vec::new();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            COORDINATOR,
            seal(1, 6, 9),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        let (fences, tails) = sealed(&out);
        assert_eq!(fences[0].member, incarnation(2, 6));
        assert_eq!(fences[0].answered_by, incarnation(2, 20));
        assert!(tails[0].clean);
        assert_eq!(tails[0].tail, offset(3));
    }

    #[test]
    fn a_later_boot_reports_a_dirty_prefix_after_an_unclean_stop() {
        let (mut replica, mut store) = restarted(false);
        assert!(!store.startup().clean_shutdown);
        let survivor = &store.startup().epochs[0];
        assert!(!survivor.clean);
        assert_eq!(survivor.durable, offset(2));
        let mut out = Vec::new();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            COORDINATOR,
            seal(1, 6, 9),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        let (fences, tails) = sealed(&out);
        assert_eq!(fences[0].answered_by, incarnation(2, 20));
        assert!(!tails[0].clean, "an interrupted open epoch is never clean");
        assert_eq!(tails[0].tail, offset(2));
    }

    #[test]
    fn a_failed_seal_flush_leaves_the_epoch_dirty() {
        let (mut replica, mut store) = booted(6, open_epoch(8));
        let mut out = Vec::new();
        let from = NodeId(SEQUENCER);
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            from,
            store_request(1, 8, 1..=3),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        replica.on_view(superseded(9));
        out.clear();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            COORDINATOR,
            seal(1, 6, 9),
            &mut out,
        );
        store.step();
        store.fail_next_sync = true;
        pump(&mut replica, &mut store, &mut out);
        let (fences, tails) = sealed(&out);
        assert_eq!(fences.len(), 1, "the refusal survives the failed flush");
        assert!(!tails[0].clean);
        assert_eq!(tails[0].tail, Offset::ZERO);
    }

    #[test]
    fn durable_progress_is_reported_to_the_sequencer() {
        let (mut replica, mut store) = booted(6, open_epoch(8));
        let mut out = Vec::new();
        let from = NodeId(SEQUENCER);
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            from,
            store_request(1, 8, 1..=2),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        out.clear();
        store
            .submit(StoreOp::Flush, MonoTime::ZERO)
            .expect("flush accepted");
        pump(&mut replica, &mut store, &mut out);
        assert_eq!(
            out,
            [Output::Send {
                to: NodeId(SEQUENCER),
                reply: Reply::Durable {
                    member: member(1, 6),
                    through: offset(2)
                },
            }]
        );
    }

    #[test]
    fn a_seal_for_another_node_or_an_open_epoch_gets_no_answer() {
        let (mut replica, mut store) = booted(6, open_epoch(8));
        let mut out = Vec::new();
        // The epoch is not superseded.
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            COORDINATOR,
            seal(1, 6, 8),
            &mut out,
        );
        assert!(out.is_empty());
        // The member names another node.
        replica.on_view(superseded(9));
        let mut other = member(1, 6);
        other.replica = incarnation(3, 7);
        let request = Request::Seal(Seal {
            member: other,
            required_slot: Slot(9),
        });
        replica.on_request(&mut store, MonoTime::ZERO, COORDINATOR, request, &mut out);
        assert!(out.is_empty());
        assert_eq!(store.pending(), 0);
    }

    #[test]
    fn a_store_must_come_from_the_sequencer_and_name_at_least_the_gate() {
        let (mut replica, mut store) = booted(6, open_epoch(8));
        let mut out = Vec::new();
        // Another node sends a store that names the right member.
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            NodeId(7),
            store_request(1, 8, 1..=1),
            &mut out,
        );
        assert_eq!(answers(&out), [StoreAnswer::Refused(Refusal::Stale)]);
        // So with a commit: it is not passed on.
        let commit = Request::Commit(Commit {
            member: member(1, 6),
            committed: offset(1),
        });
        replica.on_request(&mut store, MonoTime::ZERO, NodeId(7), commit, &mut out);
        // The sequencer names a slot below the one that created the epoch.
        out.clear();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            NodeId(SEQUENCER),
            store_request(1, 7, 1..=1),
            &mut out,
        );
        assert_eq!(answers(&out), [StoreAnswer::Refused(Refusal::Invalid)]);
        assert_eq!(store.pending(), 0, "nothing reached the store");
        assert_eq!(store.marker(key(0, 1)), Marker::Empty);
    }

    #[test]
    fn a_superseded_epoch_keeps_the_gate_of_the_decisions_before_it() {
        // Epoch 2 was created at slot 9 and became writable when the end
        // of epoch 1 was fixed at slot 12. It was superseded at 14, and
        // this member has not fenced it yet.
        let sequencer = incarnation(SEQUENCER, 5);
        let replicas = [incarnation(2, 6)];
        let mut first = epoch_view(1, sequencer, &replicas, 8, Phase::Decided);
        first.decision = Some(Decision {
            decided_at: Slot(12),
            version: 0,
            end: offset(3),
            losses: Vec::new(),
            sources: Vec::new(),
            retained_bytes: 0,
        });
        let mut second = epoch_view(2, sequencer, &replicas, 9, Phase::Closing);
        second.superseded = Some(Slot(14));
        let third = epoch_view(3, sequencer, &replicas, 14, Phase::Open);
        let (mut replica, mut store) = booted(6, view(14, vec![first, second, third]));
        let mut out = Vec::new();
        // A store that requires only the creation would have the open
        // marker record a slot from before the epoch could be written.
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            NodeId(SEQUENCER),
            store_request(2, 9, 1..=1),
            &mut out,
        );
        assert_eq!(answers(&out), [StoreAnswer::Refused(Refusal::Invalid)]);
        assert_eq!(store.marker(key(0, 2)), Marker::Empty);
        // One that requires the decision is taken.
        out.clear();
        replica.on_request(
            &mut store,
            MonoTime::ZERO,
            NodeId(SEQUENCER),
            store_request(2, 12, 1..=1),
            &mut out,
        );
        pump(&mut replica, &mut store, &mut out);
        assert_eq!(answers(&out), [StoreAnswer::Stored { tail: offset(1) }]);
    }
}
