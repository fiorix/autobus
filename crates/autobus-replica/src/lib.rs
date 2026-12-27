//! The storage replica of a node. It accepts stores and commits, seals
//! members, verifies decided ranges, pulls missing stretches from other
//! holders and serves bounded pages.
//!
//! The replica holds no data. It checks each request against the applied
//! registry view and hands the work to the local store, which owns the
//! bytes and the durable markers. A request that names a registry slot the
//! node has not applied yet is answered with how far the node is, so the
//! sender retries instead of mistaking lag for refusal.

mod range;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use autobus_core::id::{EpochKey, Incarnation, Member, NodeId, Offset, ShardId, Slot};
use autobus_core::peer::Origin;
use autobus_core::registry::{FenceReceipt, Phase, RegistryView, SealAnswer};
use autobus_core::store::{
    Append, LocalStore, Started, StoreError, StoreEvent, StoreOp, StoreReply, Ticket,
};
use autobus_core::time::MonoTime;
use autobus_core::wire::{Commit, Lag, Refusal, Reply, Request, Seal, Store, StoreAnswer};

/// What the host must do for the replica.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Output {
    /// Send a request over a link this node dialed, using its class.
    /// Deliver the answer to [`Replica::on_reply`].
    Ask {
        /// The holder.
        to: NodeId,
        /// A page request for a repair.
        request: Request,
    },
    /// Answer on the exact link that delivered the request. Drop the
    /// answer if that link has gone away.
    Reply {
        /// Where the request arrived.
        origin: Origin,
        /// The answer.
        reply: Reply,
    },
    /// Send a durability report on a data link this node dialed.
    Report {
        /// The sequencer.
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
    Store {
        member: Member,
        origin: Origin,
        committed: Offset,
    },
    Commit(Commit),
    Fence {
        member: Member,
        origin: Origin,
    },
    Seal {
        fence: FenceReceipt,
        origin: Origin,
    },
    Range(range::Work),
}

/// The storage replica of one node incarnation.
#[derive(Debug)]
pub struct Replica {
    boot: Incarnation,
    view: Arc<RegistryView>,
    pending: BTreeMap<Ticket, Pending>,
    commits: BTreeMap<ShardId, (EpochKey, Offset)>,
    stored: BTreeMap<ShardId, (EpochKey, Offset)>,
    // Epochs that the store takes no more of. Damage alone is no reason for
    // that: the store names what is gone, and has the rest.
    faults: BTreeSet<EpochKey>,
    range_count: usize,
    // At most one waiting retry per active verification. It occupies
    // no reader until the first request has finished.
    rechecks: Vec<range::Work>,
    halted: bool,
    pull_seq: u64,
    pulls: BTreeMap<u64, range::Pull>,
    alternates: VecDeque<range::Work>,
}

impl Replica {
    /// A replica for the process whose boot the registry applied as `boot`,
    /// starting from the applied state `view`.
    pub fn new(boot: Incarnation, view: Arc<RegistryView>) -> Self {
        Self {
            boot,
            view,
            pending: BTreeMap::new(),
            commits: BTreeMap::new(),
            stored: BTreeMap::new(),
            faults: BTreeSet::new(),
            range_count: 0,
            rechecks: Vec::new(),
            halted: false,
            pull_seq: 1 << 63,
            pulls: BTreeMap::new(),
            alternates: VecDeque::new(),
        }
    }

    /// Adopts a newer applied registry state.
    pub fn on_view(&mut self, view: Arc<RegistryView>) {
        if view.applied >= self.view.applied {
            self.view = view;
            self.recheck_pulls();
        }
    }

    /// The open epoch's commit learned from its sequencer at this replica.
    /// A reader must still respect unresolved earlier epochs.
    pub fn open_committed(&self, key: EpochKey) -> Offset {
        if self.halted || self.view.shard(key.shard).and_then(|s| s.current) != Some(key) {
            return Offset::ZERO;
        }
        self.commits
            .get(&key.shard)
            .filter(|(epoch, _)| *epoch == key && !self.faults.contains(&key))
            .map_or(Offset::ZERO, |(_, offset)| *offset)
    }

    /// How far this replica has answered its sequencer that it stored the open
    /// epoch, be it in memory alone. Nothing beyond that is acknowledged, as
    /// that takes every member. So if [`open_committed`](Self::open_committed)
    /// is as far, everything that is acknowledged is known here as committed.
    ///
    /// It stays when the store fails, though nothing is committed here then:
    /// there is something to miss. It is zero for an epoch that is not open.
    pub fn open_stored(&self, key: EpochKey) -> Offset {
        if self.view.shard(key.shard).and_then(|s| s.current) != Some(key) {
            return Offset::ZERO;
        }
        let stored = self.stored.get(&key.shard);
        let stored = stored.filter(|(epoch, _)| *epoch == key);
        stored.map_or(Offset::ZERO, |(_, through)| *through)
    }

    fn note_stored(&mut self, key: EpochKey, tail: Offset) {
        // As for a commit, a predecessor can be late.
        if self.view.shard(key.shard).and_then(|s| s.current) == Some(key) {
            let through = self.open_stored(key).max(tail);
            self.stored.insert(key.shard, (key, through));
        }
    }

    fn note_commit(&mut self, key: EpochKey, committed: Offset) {
        // A delayed completion for a predecessor must never displace
        // the current epoch's progress.
        if self
            .view
            .shard(key.shard)
            .is_some_and(|s| s.current == Some(key))
        {
            let through = self.open_committed(key).max(committed);
            self.commits.insert(key.shard, (key, through));
        }
    }

    /// Handles a request on an authenticated incoming link in this
    /// generation. For local calls supply a synthetic incoming origin
    /// with the local boot and the request's class. Stops go to the
    /// sequencer.
    pub fn on_request(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        origin: Origin,
        request: Request,
        out: &mut Vec<Output>,
    ) {
        if self.halted
            || origin.dialed
            || origin.class != request.class()
            || origin.peer.boot.is_none()
        {
            return;
        }
        match request {
            Request::Store(request) => self.on_store(store, now, origin, request, out),
            Request::Commit(commit @ Commit { member, committed }) => {
                if self.is_sequencer(origin, member)
                    && member.replica == self.boot
                    && self.view.epoch(member.key).is_some_and(|epoch| {
                        epoch.sequencer == member.sequencer && epoch.replicas.contains(&self.boot)
                    })
                {
                    let op = StoreOp::Commit { member, committed };
                    self.start(store, now, op, Pending::Commit(commit), out);
                }
            }
            Request::Seal(request) => self.on_seal(store, now, origin, request, out),
            Request::Stop(_) => {}
            Request::Verify(call) => self.on_verify(store, now, origin, call, None, out),
            Request::Repair(repair) => {
                self.on_verify(store, now, origin, repair.call, Some(repair.source), out)
            }
            Request::Fetch(fetch) => self.on_fetch(store, now, origin, fetch, out),
            Request::Count(count) => self.on_count(store, now, origin, count, out),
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
        if self.halted {
            return;
        }
        match event {
            StoreEvent::Complete { ticket, result } => {
                if let Some(pending) = self.pending.remove(&ticket) {
                    if matches!(pending, Pending::Range(_)) {
                        self.range_count -= 1;
                    }
                    self.finish(store, now, pending, result, out);
                }
            }
            StoreEvent::Durable { member, through } => out.push(Output::Report {
                to: member.sequencer.node,
                reply: Reply::Durable { member, through },
            }),
            StoreEvent::Fault { key, .. } => {
                self.faults.insert(key);
            }
            StoreEvent::Halted => {
                self.halted = true;
                self.fail_ranges(out);
            }
            // Whoever is asked for damaged records finds that out from the
            // store, so nothing has to be kept here.
            StoreEvent::Capacity { .. } | StoreEvent::Damage { .. } => {}
        }
    }

    fn on_store(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        origin: Origin,
        request: Store,
        out: &mut Vec<Output>,
    ) {
        let member = request.member;
        if let Err(answer) = self.check_store(origin, &request) {
            if matches!(answer, StoreAnswer::Lag(Lag::Behind { .. })) {
                out.push(Output::CatchUp {
                    through: request.required_slot,
                });
            }
            out.push(self.store_reply(origin, member, answer));
            return;
        }
        let op = StoreOp::Append(Append {
            member,
            required_slot: request.required_slot,
            records: request.records,
            committed: request.committed,
        });
        let pending = Pending::Store {
            member,
            origin,
            committed: request.committed,
        };
        self.start(store, now, op, pending, out);
    }

    fn is_sequencer(&self, origin: Origin, member: Member) -> bool {
        origin.peer.incarnation(self.boot.generation) == Some(member.sequencer)
    }

    // Everything the registry decides about a store. The store checks the
    // rest: its own fence, contiguity, conflicts and capacity.
    fn check_store(&self, origin: Origin, request: &Store) -> Result<(), StoreAnswer> {
        let member = request.member;
        // A store comes from the node that sequences the epoch, over the
        // link that authenticated it.
        if !self.is_sequencer(origin, member) {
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
        origin: Origin,
        request: Seal,
        out: &mut Vec<Output>,
    ) {
        let member = request.member;
        if self.view.applied < request.required_slot {
            out.push(Output::CatchUp {
                through: request.required_slot,
            });
            out.push(Output::Reply {
                origin,
                reply: Reply::SealBehind {
                    member,
                    applied: self.view.applied,
                },
            });
            return;
        }
        // Only a superseded epoch is sealed, and only by the node the
        // assignment names: this boot or an earlier one of the same node.
        // That can be one of an earlier generation. The slots go on from
        // one to the next.
        let ours = member.replica.node == self.boot.node
            && member.replica.boot_slot <= self.boot.boot_slot;
        let sealable = self.view.epoch(member.key).is_some_and(|epoch| {
            epoch.superseded.is_some()
                && epoch.sequencer == member.sequencer
                && epoch.replicas.contains(&member.replica)
        });
        if !ours || !sealable {
            return;
        }
        // A coordinator asks again while the disk is slow. The answer to what
        // it asked first is on its way.
        let repeated = |pending: &Pending| match pending {
            Pending::Fence {
                member: of,
                origin: from,
            } => (of.key, *from) == (member.key, origin),
            Pending::Seal {
                fence,
                origin: from,
            } => (fence.key, *from) == (member.key, origin),
            _ => false,
        };
        if self.pending.values().any(repeated) {
            return;
        }
        let op = StoreOp::Fence {
            member,
            applied: self.view.applied,
        };
        self.start(store, now, op, Pending::Fence { member, origin }, out);
    }

    // Submits `op` and either finishes it at once or remembers it.
    fn start(
        &mut self,
        store: &mut dyn LocalStore,
        now: MonoTime,
        op: StoreOp,
        mut pending: Pending,
        out: &mut Vec<Output>,
    ) {
        match store.submit(op, now) {
            Ok(Started::Ready(reply)) => self.finish(store, now, pending, Ok(reply), out),
            Ok(Started::Pending(ticket)) => {
                if let Pending::Range(work) = &mut pending {
                    work.note_pending();
                    self.range_count += 1;
                }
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
            (Pending::Range(work), result) => self.finish_range(store, now, work, result, out),
            (Pending::Commit(commit), result) => {
                if matches!(result, Ok(StoreReply::Done)) {
                    self.note_commit(commit.member.key, commit.committed);
                }
            }
            (
                Pending::Store {
                    member,
                    origin,
                    committed,
                },
                result,
            ) => {
                let answer = match result {
                    Ok(StoreReply::Stored { tail }) => {
                        self.note_commit(member.key, committed);
                        self.note_stored(member.key, tail);
                        StoreAnswer::Stored { tail }
                    }
                    Ok(_) => StoreAnswer::Refused(Refusal::Invalid),
                    Err(error) => store_answer(error),
                };
                out.push(self.store_reply(origin, member, answer));
            }
            (Pending::Fence { member, origin }, Ok(StoreReply::Fenced(fence))) => {
                // The refusal is durable: say so before the tail is flushed,
                // so the coordinator can record the fence without waiting.
                out.push(Output::Reply {
                    origin,
                    reply: Reply::Fenced(fence),
                });
                let op = StoreOp::Seal { member };
                self.start(store, now, op, Pending::Seal { fence, origin }, out);
            }
            (Pending::Seal { fence, origin }, Ok(StoreReply::Sealed(tail))) => {
                out.push(Output::Reply {
                    origin,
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

    fn store_reply(&self, origin: Origin, member: Member, answer: StoreAnswer) -> Output {
        Output::Reply {
            origin,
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
        StoreError::Stale | StoreError::GenerationOver => StoreAnswer::Refused(Refusal::Stale),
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
mod tests;
