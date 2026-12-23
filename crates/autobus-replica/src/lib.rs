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
            // Not served here. The asker hears nothing, its wait runs
            // out, and it turns to another holder.
            Request::Verify(_) | Request::Fetch(_) => {}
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
