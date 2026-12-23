//! The async host of a node: a loop that owns the [`Core`], and the handle
//! through which the client edge reaches it.
//!
//! The loop runs the core whenever the registry or the store wakes it, a
//! request arrives or a timer is due. Everything the core produces leaves
//! through channels, so no lock is held across an await and the core is
//! only ever touched by its own task.

use std::collections::HashMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Wake, Waker};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use autobus_core::id::{ClientKey, Permissions};
use autobus_core::ingress::{
    Backend, NotReady, Publish, PublishAck, PublishError, PublishInfo, ReadBatch, ReadError,
    ReadRequest, ServerInfo,
};
use autobus_core::queue::QueueName;
use autobus_core::registry::{RegistryClient, RegistryView};
use autobus_core::store::LocalStore;
use autobus_core::time::MonoTime;
use tokio::sync::{Notify, mpsc, oneshot};

use crate::core::{Core, Status};

/// The longest the loop sleeps. The store's own timers, such as its flush
/// interval, run on calls from the loop.
const IDLE_TICK: Duration = Duration::from_millis(50);

type PublishReply = oneshot::Sender<Result<PublishAck, PublishError>>;
// Derives the client addresses of the cluster from an applied view.
type ConnectUrls = Box<dyn Fn(&RegistryView) -> Vec<String> + Send>;
type ReadReply = oneshot::Sender<Result<ReadBatch, ReadError>>;

enum Call {
    Publish(Publish, PublishReply),
    Read(ReadRequest, ReadReply),
    PublishInfo(
        QueueName,
        oneshot::Sender<Result<PublishInfo, PublishError>>,
    ),
    Stop,
}

// What the edge reads without asking the loop.
struct Shared {
    ready: AtomicBool,
    view: Mutex<Option<Arc<RegistryView>>>,
    info: Mutex<ServerInfo>,
}

/// Wakes the host loop. The registry handle and the store are built with
/// the [`Waker`] this gives.
#[derive(Clone, Debug, Default)]
pub struct Wakeup(Arc<Notify>);

struct NotifyWake(Arc<Notify>);

impl Wake for NotifyWake {
    fn wake(self: Arc<Self>) {
        self.0.notify_one();
    }
}

impl Wakeup {
    /// A waker that makes the loop run once more.
    pub fn waker(&self) -> Waker {
        Waker::from(Arc::new(NotifyWake(Arc::clone(&self.0))))
    }
}

/// The node as the client edge and the daemon see it.
#[derive(Clone)]
pub struct Handle {
    calls: mpsc::Sender<Call>,
    shared: Arc<Shared>,
}

impl Handle {
    /// Asks the node to stop gracefully. The loop ends once the store is
    /// closed.
    pub async fn stop(&self) {
        // A closed channel means the loop has already ended.
        let _ = self.calls.send(Call::Stop).await;
    }
}

impl Backend for Handle {
    fn server_info(&self) -> ServerInfo {
        self.shared
            .info
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn is_ready(&self) -> bool {
        self.shared.ready.load(Ordering::Acquire)
    }

    fn authorize(
        &self,
        key: ClientKey,
    ) -> impl Future<Output = Result<Permissions, NotReady>> + Send {
        let view = self
            .shared
            .view
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        let ready = self.is_ready();
        async move {
            match view {
                Some(view) if ready => Ok(view.permissions(&key)),
                _ => Err(NotReady),
            }
        }
    }

    fn publish(
        &self,
        publish: Publish,
    ) -> impl Future<Output = Result<PublishAck, PublishError>> + Send {
        let calls = self.calls.clone();
        async move {
            let (reply, outcome) = oneshot::channel();
            // Nothing was handed over: the node is gone.
            if calls.send(Call::Publish(publish, reply)).await.is_err() {
                return Err(PublishError::ShardUnavailable);
            }
            // Handed over and never answered: it may have been appended.
            outcome.await.unwrap_or(Err(PublishError::UnknownOutcome))
        }
    }

    fn publish_info(
        &self,
        queue: QueueName,
    ) -> impl Future<Output = Result<PublishInfo, PublishError>> + Send {
        let calls = self.calls.clone();
        async move {
            let (reply, outcome) = oneshot::channel();
            if calls.send(Call::PublishInfo(queue, reply)).await.is_err() {
                return Err(PublishError::ShardUnavailable);
            }
            outcome.await.unwrap_or(Err(PublishError::ShardUnavailable))
        }
    }

    fn read(
        &self,
        request: ReadRequest,
    ) -> impl Future<Output = Result<ReadBatch, ReadError>> + Send {
        let calls = self.calls.clone();
        async move {
            let (reply, outcome) = oneshot::channel();
            if calls.send(Call::Read(request, reply)).await.is_err() {
                return Err(ReadError::Unavailable);
            }
            outcome.await.unwrap_or(Err(ReadError::Unavailable))
        }
    }
}

/// The local clocks the loop reads on behalf of the core.
#[derive(Clone, Copy, Debug)]
pub struct Clock {
    origin: Instant,
}

impl Clock {
    /// A clock whose monotonic origin is now.
    pub fn start() -> Self {
        Self {
            origin: Instant::now(),
        }
    }

    /// The monotonic reading.
    pub fn now(&self) -> MonoTime {
        let nanos = u64::try_from(self.origin.elapsed().as_nanos()).unwrap_or(u64::MAX);
        MonoTime::from_nanos(nanos)
    }

    /// The wall clock in milliseconds since the Unix epoch.
    pub fn wall_ms(&self) -> u64 {
        let since = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default();
        u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
    }
}

/// The host loop of one node.
pub struct Host<S, R> {
    core: Core<S, R>,
    calls: mpsc::Receiver<Call>,
    shared: Arc<Shared>,
    wakeup: Wakeup,
    clock: Clock,
    info: ServerInfo,
    advertise: ConnectUrls,
}

impl<S: LocalStore, R: RegistryClient> Host<S, R> {
    /// Wraps `core` in a loop. `info` is what clients are told about this
    /// node; `connect_urls` derives the client addresses of the cluster
    /// from each applied view.
    pub fn new(
        core: Core<S, R>,
        wakeup: Wakeup,
        clock: Clock,
        info: ServerInfo,
        connect_urls: impl Fn(&RegistryView) -> Vec<String> + Send + 'static,
    ) -> (Self, Handle) {
        let (sender, calls) = mpsc::channel(1024);
        let shared = Arc::new(Shared {
            ready: AtomicBool::new(false),
            view: Mutex::new(None),
            info: Mutex::new(info.clone()),
        });
        let handle = Handle {
            calls: sender,
            shared: Arc::clone(&shared),
        };
        let host = Self {
            core,
            calls,
            shared,
            wakeup,
            clock,
            info,
            advertise: Box::new(connect_urls),
        };
        (host, handle)
    }

    /// Runs until the node has stopped or halted, and gives the core back
    /// so its owner can close the store and the registry in order.
    pub async fn run(mut self) -> Core<S, R> {
        let mut publishes: HashMap<u64, PublishReply> = HashMap::new();
        let mut reads: HashMap<u64, ReadReply> = HashMap::new();
        let mut next_id = 0_u64;
        loop {
            self.core.poll(self.clock.now(), self.clock.wall_ms());
            for (token, result) in self.core.take_acks() {
                if let Some(reply) = publishes.remove(&token) {
                    // The publisher may have gone away. The record stays.
                    let _ = reply.send(result);
                }
            }
            for (id, result) in self.core.take_reads() {
                if let Some(reply) = reads.remove(&id) {
                    let _ = reply.send(result);
                }
            }
            self.publish_state();
            if matches!(self.core.status(), Status::Stopped | Status::Halted(_)) {
                return self.core;
            }
            let now = self.clock.now();
            let sleep = self
                .core
                .next_deadline()
                .map_or(IDLE_TICK, |at| at.saturating_since(now).min(IDLE_TICK));
            tokio::select! {
                () = self.wakeup.0.notified() => {}
                () = tokio::time::sleep(sleep) => {}
                call = self.calls.recv() => match call {
                    Some(Call::Publish(publish, reply)) => {
                        next_id += 1;
                        publishes.insert(next_id, reply);
                        self.core.publish(next_id, publish);
                    }
                    Some(Call::Read(request, reply)) => {
                        next_id += 1;
                        reads.insert(next_id, reply);
                        self.core.read(next_id, request);
                    }
                    Some(Call::PublishInfo(queue, reply)) => {
                        let _ = reply.send(self.core.publish_info(&queue));
                    }
                    // Every handle is gone, or a stop was asked for.
                    Some(Call::Stop) | None => self.core.stop(),
                },
            }
        }
    }

    // Makes the latest view and readiness visible to the edge.
    fn publish_state(&mut self) {
        let view = Arc::clone(self.core.view());
        self.shared
            .ready
            .store(self.core.is_ready(), Ordering::Release);
        let urls = (self.advertise)(&view);
        if urls != self.info.connect_urls || view.cluster.max_payload != self.info.max_payload {
            self.info.connect_urls = urls;
            self.info.max_payload = view.cluster.max_payload;
            *self
                .shared
                .info
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = self.info.clone();
        }
        *self
            .shared
            .view
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(view);
    }
}
