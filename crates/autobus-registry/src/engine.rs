//! Joins consensus, the log and the state machine, on whatever thread may
//! block on a sync.

use std::collections::BTreeMap;

use autobus_core::codec::Encode;
use autobus_core::id::Slot;
use autobus_core::registry::{
    Bootstrap, Command, HaltReason, Proposal, RegistryEvent, RequestId, SubmitError,
};
use autobus_core::time::MonoTime;

use crate::consensus::{Action, Consensus, Entry, SingleVoter};
use crate::files::Files;
use crate::log::{Log, OpenError};
use crate::machine::{Registry, SnapshotError, decode_proposal};

/// What a client asks of the engine.
#[derive(Debug)]
pub(crate) enum Request {
    Submit { id: RequestId, payload: Vec<u8> },
    Barrier { id: RequestId, started: MonoTime },
}

impl Request {
    pub fn id(&self) -> RequestId {
        match self {
            Self::Submit { id, .. } | Self::Barrier { id, .. } => *id,
        }
    }
}

pub(crate) struct Engine<C, F> {
    consensus: C,
    log: Log<F>,
    registry: Registry,
    /// When each open barrier was requested.
    barriers: BTreeMap<RequestId, MonoTime>,
}

impl<F: Files> Engine<SingleVoter, F> {
    /// Creates a registry that has applied `bootstrap` at slot 0.
    pub fn create(files: F, bootstrap: Bootstrap) -> Result<Self, OpenError> {
        let proposal = Proposal {
            version: bootstrap.cluster_version,
            from: None,
            commands: vec![Command::Bootstrap(Box::new(bootstrap))],
        };
        let mut registry = Registry::new();
        let entry = registry
            .apply(Slot(0), &proposal)
            .map_err(|error| refusal(error.halts(Slot(0))))?;
        if let Some(Err(rejected)) = entry.outcomes.into_iter().next() {
            return Err(OpenError::Rejected(rejected));
        }
        let record = SingleVoter::first_record(proposal.to_bytes());
        let mut engine = Self::new(registry, Log::create(files, &record)?);
        // With a snapshot next to it, a log that goes missing later can be
        // told from one that was never finished.
        engine.compact()?;
        Ok(engine)
    }

    /// Opens a registry and applies what its log holds.
    pub fn open(files: F) -> Result<Self, OpenError> {
        let (log, contents) = Log::open(files)?;
        let mut registry = match &contents.snapshot {
            Some(snapshot) => Registry::from_snapshot(snapshot).map_err(|error| match error {
                SnapshotError::Unsupported { needed } => OpenError::Unsupported { needed },
                _ => OpenError::Corrupt("the snapshot does not decode"),
            })?,
            None => Registry::new(),
        };
        let mut consensus =
            SingleVoter::restore(contents.after, registry.next_slot(), &contents.records)
                .ok_or(OpenError::Corrupt("the log does not continue the snapshot"))?;
        let commits = std::iter::from_fn(|| consensus.poll()).filter_map(|action| match action {
            Action::Commit { slot, entries } => {
                let proposals = entries.iter().map(|e| decode_proposal(slot, &e.payload));
                Some(proposals.collect::<Result<_, _>>().map(|p| (slot, p)))
            }
            _ => None,
        });
        registry.replay(commits).map_err(refusal)?;
        if registry.view().is_none() {
            return Err(OpenError::Corrupt("the log has no cluster"));
        }
        let mut engine = Self {
            consensus,
            ..Self::new(registry, log)
        };
        engine.compact()?;
        Ok(engine)
    }

    fn new(registry: Registry, log: Log<F>) -> Self {
        Self {
            consensus: SingleVoter::new(registry.next_slot()),
            log,
            registry,
            barriers: BTreeMap::new(),
        }
    }
}

impl<C: Consensus, F: Files> Engine<C, F> {
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    #[cfg(test)]
    pub fn compact_after(&mut self, records: u64) {
        self.log.max_records = records;
    }

    /// Queues `request`. [`run`](Self::run) carries it out.
    pub fn request(&mut self, request: Request, events: &mut Vec<RegistryEvent>) {
        match request {
            Request::Submit { id, payload } => {
                if let Err(reason) = self.consensus.propose(id, payload) {
                    events.push(RegistryEvent::Refused {
                        request: id,
                        reason,
                    });
                }
            }
            Request::Barrier { id, started } => {
                self.barriers.insert(id, started);
                self.consensus.read_barrier(id);
            }
        }
    }

    /// Carries out everything queued. After an error the engine must not be
    /// used again. `events` then names every request that may have been
    /// decided. All others that got no answer never will be.
    pub fn run(&mut self, events: &mut Vec<RegistryEvent>) -> Result<(), HaltReason> {
        let result = self.advance(events);
        if result.is_err() {
            self.consensus.storage_failed();
            self.give_up(events);
        }
        result
    }

    fn advance(&mut self, events: &mut Vec<RegistryEvent>) -> Result<(), HaltReason> {
        while let Some(action) = self.consensus.poll() {
            match action {
                Action::Persist(record) => {
                    self.log.append(&record).map_err(|_| HaltReason::Storage)?;
                    self.consensus.persisted();
                }
                Action::Commit { slot, entries } => {
                    self.commit(slot, entries, events)?;
                    // Only here does the state cover every record of the
                    // log. A persisted slot that has not applied yet would
                    // be lost with the log.
                    if self.log.is_long() {
                        self.compact().map_err(|_| HaltReason::Storage)?;
                    }
                }
                Action::ReadReady { id, slot } => {
                    if let Some(started) = self.barriers.remove(&id) {
                        events.push(RegistryEvent::Barrier {
                            request: id,
                            started,
                            slot,
                        });
                    }
                }
                Action::Dropped { id, may_commit } => events.push(dropped(id, may_commit)),
            }
        }
        Ok(())
    }

    fn commit(
        &mut self,
        slot: Slot,
        entries: Vec<Entry>,
        events: &mut Vec<RegistryEvent>,
    ) -> Result<(), HaltReason> {
        let (requests, payloads): (Vec<_>, Vec<_>) =
            entries.into_iter().map(|e| (e.id, e.payload)).unzip();
        let applied = payloads
            .iter()
            .map(|payload| decode_proposal(slot, payload))
            .collect::<Result<Vec<_>, _>>()
            .and_then(|proposals| {
                self.registry
                    .apply_slot(slot, &proposals)
                    .map_err(|error| error.halts(slot))
            });
        let applied = match applied {
            Ok(applied) => applied,
            Err(reason) => {
                // The slot is decided, only this binary cannot apply it.
                let open = requests.into_iter().flatten();
                events.extend(open.map(|request| RegistryEvent::Unknown { request }));
                return Err(reason);
            }
        };
        if let Some(view) = self.registry.view() {
            events.push(RegistryEvent::Applied {
                view,
                changed: applied.changed,
            });
        }
        for (request, outcomes) in requests.into_iter().zip(applied.outcomes) {
            if let Some(request) = request {
                events.push(RegistryEvent::Completed {
                    request,
                    slot,
                    outcomes,
                });
            }
        }
        Ok(())
    }

    fn give_up(&mut self, events: &mut Vec<RegistryEvent>) {
        while let Some(action) = self.consensus.poll() {
            match action {
                Action::Dropped { id, may_commit } => events.push(dropped(id, may_commit)),
                Action::Commit { entries, .. } => {
                    let open = entries.into_iter().filter_map(|entry| entry.id);
                    events.extend(open.map(|request| RegistryEvent::Unknown { request }));
                }
                Action::Persist(_) | Action::ReadReady { .. } => {}
            }
        }
    }

    fn compact(&mut self) -> std::io::Result<()> {
        match self.registry.applied() {
            Some(slot) => self.log.compact(slot, &self.registry.snapshot()),
            None => Ok(()),
        }
    }
}

fn dropped(request: RequestId, may_commit: bool) -> RegistryEvent {
    if may_commit {
        RegistryEvent::Unknown { request }
    } else {
        RegistryEvent::Refused {
            request,
            reason: SubmitError::Halted,
        }
    }
}

/// Why a registry that would halt at once does not open.
fn refusal(halt: HaltReason) -> OpenError {
    match halt {
        HaltReason::UnsupportedVersion { needed } => OpenError::Unsupported { needed },
        _ => OpenError::Corrupt("a log entry does not decode"),
    }
}
