//! The durable registry of a cluster with one voter.

use std::collections::VecDeque;
use std::path::Path;
use std::sync::mpsc::{self, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Waker;
use std::thread::{self, JoinHandle};

use autobus_core::codec::Encode;
use autobus_core::id::Incarnation;
use autobus_core::registry::{
    Applied, Bootstrap, Command, HaltReason, Proposal, RegistryClient, RegistryEvent, RegistryView,
    RequestId, SubmitError,
};
use autobus_core::time::MonoTime;

use crate::consensus::Consensus;
use crate::engine::{Engine, Request, refused};
use crate::files::{Directory, Files};
use crate::log::OpenError;

/// Requests that may be open at once. Each can hold a payload of up to half
/// a mebibyte while the disk is slow.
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
/// Dropping the handle finishes what was submitted, then waits for the
/// thread, so that the directory is no longer in use afterwards.
#[derive(Debug)]
pub struct LocalRegistry {
    shared: Arc<Shared>,
    /// Taken on drop, which ends the thread.
    requests: Option<Sender<Request>>,
    worker: Option<JoinHandle<()>>,
    next_request: u64,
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
    open: usize,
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
                open: 0,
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
            incarnation: None,
        })
    }

    fn next_id(&mut self) -> RequestId {
        let id = RequestId(self.next_request);
        self.next_request += 1;
        id
    }

    /// Hands `request` to the thread, unless too many are open.
    fn send(&self, request: Request) {
        let id = request.id();
        if !self.shared.admit() {
            self.refuse(id, SubmitError::Busy);
        } else if let Some(requests) = &self.requests
            && requests.send(request).is_err()
        {
            self.shared.publish(None, vec![refused(id)]);
        }
    }

    fn refuse(&self, request: RequestId, reason: SubmitError) {
        self.shared
            .lock()
            .events
            .push_back(RegistryEvent::Refused { request, reason });
        self.shared.waker.wake_by_ref();
    }
}

impl RegistryClient for LocalRegistry {
    fn view(&self) -> Arc<RegistryView> {
        self.shared.lock().view.clone()
    }

    fn submit(&mut self, commands: Vec<Command>) -> RequestId {
        let id = self.next_id();
        let precedes_boot = |c: &Command| matches!(c, Command::Boot { .. } | Command::Bootstrap(_));
        if self.incarnation.is_none() && !commands.iter().all(precedes_boot) {
            self.refuse(id, SubmitError::NotBooted);
            return id;
        }
        let proposal = Proposal {
            version: self.view().cluster.cluster_version,
            from: self.incarnation,
            commands,
        };
        self.send(Request::Submit {
            id,
            payload: proposal.to_bytes(),
        });
        id
    }

    fn read_barrier(&mut self, now: MonoTime) -> RequestId {
        let id = self.next_id();
        self.send(Request::Barrier { id, started: now });
        id
    }

    fn poll(&mut self) -> Option<RegistryEvent> {
        let event = self.shared.lock().events.pop_front()?;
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

    /// Counts one more open request, if there is room for it.
    fn admit(&self) -> bool {
        let mut published = self.lock();
        let room = published.open < MAX_OPEN;
        published.open += usize::from(room);
        room
    }

    /// Publishes the events of requests that were handed to the thread.
    fn publish(&self, view: Option<Arc<RegistryView>>, events: Vec<RegistryEvent>) {
        if events.is_empty() {
            return;
        }
        let mut published = self.lock();
        if let Some(view) = view {
            published.view = view;
        }
        for event in events {
            match event {
                RegistryEvent::Applied { .. } | RegistryEvent::Halted(_) => {}
                RegistryEvent::Completed { .. }
                | RegistryEvent::Barrier { .. }
                | RegistryEvent::Unknown { .. }
                | RegistryEvent::Refused { .. } => published.open -= 1,
            }
            published.events.push_back(event);
        }
        drop(published);
        self.waker.wake_by_ref();
    }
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
        shared.publish(engine.registry().view(), events);
        if result.is_err() {
            break;
        }
    }
    // Requests can still arrive until the client has seen the halt.
    for request in inbox {
        shared.publish(None, vec![refused(request.id())]);
    }
}

/// Without this a bug in the thread would leave its client waiting for
/// answers that never come.
struct HaltOnPanic<'a>(&'a Shared);

impl Drop for HaltOnPanic<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            let halted = RegistryEvent::Halted(HaltReason::Storage);
            self.0.publish(None, vec![halted]);
        }
    }
}
