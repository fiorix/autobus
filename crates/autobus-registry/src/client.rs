//! The durable registry of a cluster with one voter.

use std::collections::{BTreeSet, VecDeque};
use std::path::Path;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Waker;
use std::thread::{self, JoinHandle};

use autobus_core::codec::Encode;
use autobus_core::id::Incarnation;
use autobus_core::registry::{
    Applied, Bootstrap, Command, HaltReason, Proposal, ProposalId, RegistryClient, RegistryEvent,
    RegistryView, RequestId, SubmitError,
};
use autobus_core::time::MonoTime;

use crate::consensus::{Consensus, MAX_PAYLOAD, TOO_LARGE};
use crate::engine::{Engine, Request};
use crate::files::{Directory, Files};
use crate::log::OpenError;

/// Requests that may be open or answered and not yet polled. Each can hold
/// a payload of up to half a mebibyte while the disk is slow, and each
/// answer can hold a view while the host is.
pub(crate) const MAX_OPEN: usize = 256;

/// A registry kept in a local directory, for a cluster whose only voter is
/// this node.
///
/// A thread owned by the handle writes and syncs the log and applies it.
/// The calls of [`RegistryClient`] never touch a file. The waker is woken
/// whenever there is something new to [`poll`](RegistryClient::poll).
///
/// Submissions carry the incarnation of the boot this handle submitted
/// last, from the moment `poll` returned its completion. Before that only
/// `Boot` is accepted.
///
/// A request counts as open until its answer has been polled. With 256 open
/// requests the next one is refused as busy.
///
/// Dropping the handle finishes what was submitted, then waits for the
/// thread, so that the directory is no longer in use afterwards.
#[derive(Debug)]
pub struct LocalRegistry {
    shared: Arc<Shared>,
    /// Taken on drop, which ends the thread.
    requests: Option<Sender<Request>>,
    worker: Option<JoinHandle<()>>,
    next_request: u64,
    /// The nonce of the last boot submitted, which names this process in
    /// its proposals.
    process: [u8; 16],
    incarnation: Option<Incarnation>,
}

#[derive(Debug)]
struct Shared {
    published: Mutex<Published>,
    waker: Waker,
}

#[derive(Debug)]
struct Published {
    view: Arc<RegistryView>,
    events: VecDeque<RegistryEvent>,
    /// Admitted and not answered.
    pending: BTreeSet<RequestId>,
    /// Admitted, answered and not polled.
    unread: usize,
    halted: bool,
}

impl LocalRegistry {
    /// Creates the registry of a new cluster in `dir` and opens it. `dir`
    /// must exist and be locked by the caller. If this fails or the process
    /// dies, `dir` holds either the whole registry or none.
    ///
    /// Blocks on file operations.
    pub fn create(dir: &Path, bootstrap: Bootstrap, waker: Waker) -> Result<Self, OpenError> {
        Self::start(
            Engine::create(Directory::new(dir.into()), bootstrap)?,
            waker,
        )
    }

    /// Opens the registry in `dir`, which must be locked by the caller, and
    /// applies its log. An interrupted last write is discarded. Damage to
    /// anything written before it is refused.
    ///
    /// Blocks on file operations.
    pub fn open(dir: &Path, waker: Waker) -> Result<Self, OpenError> {
        Self::start(Engine::open(Directory::new(dir.into()))?, waker)
    }

    pub(crate) fn start<C, F>(engine: Engine<C, F>, waker: Waker) -> Result<Self, OpenError>
    where
        C: Consensus + Send + 'static,
        F: Files + Send + 'static,
    {
        let view = engine
            .registry()
            .view()
            .ok_or(OpenError::Corrupt("the log has no cluster"))?;
        let shared = Arc::new(Shared {
            published: Mutex::new(Published {
                view,
                events: VecDeque::new(),
                pending: BTreeSet::new(),
                unread: 0,
                halted: false,
            }),
            waker,
        });
        let (requests, inbox) = mpsc::channel();
        let worker = thread::Builder::new().name("registry".to_owned()).spawn({
            let shared = shared.clone();
            move || serve(engine, &inbox, &shared)
        })?;
        Ok(Self {
            shared,
            requests: Some(requests),
            worker: Some(worker),
            next_request: 0,
            process: [0; 16],
            incarnation: None,
        })
    }

    fn next_id(&mut self) -> RequestId {
        let id = RequestId(self.next_request);
        self.next_request += 1;
        id
    }

    /// Hands `request` to the thread, or says why not.
    fn send(&self, request: Request) -> Result<(), SubmitError> {
        self.shared.admit(request.id())?;
        if let Some(requests) = &self.requests {
            // The thread stops receiving only after it has answered every
            // admitted request, this one included.
            let _ = requests.send(request);
        }
        Ok(())
    }

    /// Encodes `commands` within the limits, so that nothing oversized
    /// waits in memory for its refusal.
    fn encode(&self, id: RequestId, commands: Vec<Command>) -> Result<Vec<u8>, SubmitError> {
        let precedes_boot = |c: &Command| matches!(c, Command::Boot { .. } | Command::Bootstrap(_));
        if self.incarnation.is_none() && !commands.iter().all(precedes_boot) {
            return Err(SubmitError::NotBooted);
        }
        let proposal = Proposal {
            version: self.view().cluster.cluster_version,
            id: ProposalId {
                process: self.process,
                seq: id.0,
            },
            from: self.incarnation,
            commands,
        };
        let payload = proposal.to_bytes();
        if payload.len() > MAX_PAYLOAD {
            return Err(TOO_LARGE);
        }
        Ok(payload)
    }

    fn try_submit(&self, id: RequestId, commands: Vec<Command>) -> Result<(), SubmitError> {
        self.shared.check()?;
        let payload = self.encode(id, commands)?;
        self.send(Request::Submit { id, payload })
    }

    /// Reports a request that was not admitted.
    fn report(&self, request: RequestId, admitted: Result<(), SubmitError>) {
        if let Err(reason) = admitted {
            let refused = RegistryEvent::Refused { request, reason };
            self.shared.lock().events.push_back(refused);
            self.shared.waker.wake_by_ref();
        }
    }
}

impl RegistryClient for LocalRegistry {
    fn view(&self) -> Arc<RegistryView> {
        self.shared.lock().view.clone()
    }

    fn submit(&mut self, commands: Vec<Command>) -> RequestId {
        let id = self.next_id();
        for command in &commands {
            if let Command::Boot { nonce, .. } = command {
                self.process = *nonce;
            }
        }
        self.report(id, self.try_submit(id, commands));
        id
    }

    fn read_barrier(&mut self, now: MonoTime) -> RequestId {
        let id = self.next_id();
        self.report(id, self.send(Request::Barrier { id, started: now }));
        id
    }

    fn poll(&mut self) -> Option<RegistryEvent> {
        let event = {
            let mut published = self.shared.lock();
            let event = published.events.pop_front()?;
            published.unread -= usize::from(is_answer(&event));
            event
        };
        if let RegistryEvent::Completed { outcomes, .. } = &event {
            for outcome in outcomes {
                if let Ok(Applied::Boot { incarnation }) = outcome {
                    self.incarnation = Some(*incarnation);
                }
            }
        }
        Some(event)
    }
}

impl Drop for LocalRegistry {
    fn drop(&mut self) {
        self.requests = None;
        if let Some(worker) = self.worker.take() {
            // A panic there has been reported as a halt already.
            let _ = worker.join();
        }
    }
}

impl Shared {
    /// The data is consistent between any two statements that hold the
    /// lock, so a panic elsewhere does not make it unusable.
    fn lock(&self) -> MutexGuard<'_, Published> {
        self.published
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Refuses everything once the registry has halted.
    fn check(&self) -> Result<(), SubmitError> {
        self.lock().check()
    }

    /// Makes `id` a request that is owed an answer.
    fn admit(&self, id: RequestId) -> Result<(), SubmitError> {
        let mut published = self.lock();
        published.check()?;
        if published.pending.len() + published.unread >= MAX_OPEN {
            return Err(SubmitError::Busy);
        }
        published.pending.insert(id);
        Ok(())
    }

    fn publish(&self, view: Option<Arc<RegistryView>>, events: Vec<RegistryEvent>) {
        if events.is_empty() {
            return;
        }
        let mut published = self.lock();
        published.push(view, events);
        drop(published);
        self.waker.wake_by_ref();
    }

    /// Publishes `events`, answers every other admitted request with `rest`
    /// and announces the halt after them. Nothing is admitted from then on.
    fn halt(
        &self,
        reason: HaltReason,
        view: Option<Arc<RegistryView>>,
        events: Vec<RegistryEvent>,
        rest: impl Fn(RequestId) -> RegistryEvent,
    ) {
        let mut published = self.lock();
        published.push(view, events);
        let open = std::mem::take(&mut published.pending);
        published.push(None, open.into_iter().map(rest).collect());
        published.halted = true;
        published.events.push_back(RegistryEvent::Halted(reason));
        drop(published);
        self.waker.wake_by_ref();
    }
}

impl Published {
    fn check(&self) -> Result<(), SubmitError> {
        if self.halted {
            Err(SubmitError::Halted)
        } else {
            Ok(())
        }
    }

    fn push(&mut self, view: Option<Arc<RegistryView>>, events: Vec<RegistryEvent>) {
        if let Some(view) = view {
            self.view = view;
        }
        for event in events {
            if let RegistryEvent::Completed { request, .. }
            | RegistryEvent::Barrier { request, .. }
            | RegistryEvent::Unknown { request }
            | RegistryEvent::Refused { request, .. } = &event
            {
                self.pending.remove(request);
            }
            self.unread += usize::from(is_answer(&event));
            self.events.push_back(event);
        }
    }
}

/// Whether `event` answers a request that was admitted. A refusal does not
/// count: it holds nothing, and it has to get through when no more requests
/// are admitted.
fn is_answer(event: &RegistryEvent) -> bool {
    matches!(
        event,
        RegistryEvent::Completed { .. }
            | RegistryEvent::Barrier { .. }
            | RegistryEvent::Unknown { .. }
    )
}

fn serve<C: Consensus, F: Files>(
    mut engine: Engine<C, F>,
    inbox: &Receiver<Request>,
    shared: &Shared,
) {
    let _guard = HaltOnPanic(shared);
    while let Ok(request) = inbox.recv() {
        let mut events = Vec::new();
        engine.request(request, &mut events);
        // Everything that arrived during the last sync shares the next one.
        for request in inbox.try_iter() {
            engine.request(request, &mut events);
        }
        let result = engine.run(&mut events);
        let view = engine.registry().view();
        if let Err(reason) = result {
            // The engine named what may have been decided. The others never
            // reached the log.
            shared.halt(reason, view, events, |request| RegistryEvent::Refused {
                request,
                reason: SubmitError::Halted,
            });
            return;
        }
        shared.publish(view, events);
    }
}

/// Without this a bug in the thread would leave its client waiting for
/// answers that never come.
struct HaltOnPanic<'a>(&'a Shared);

impl Drop for HaltOnPanic<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            // Any of the requests may have reached the log.
            self.0
                .halt(HaltReason::Storage, None, Vec::new(), |request| {
                    RegistryEvent::Unknown { request }
                });
        }
    }
}
