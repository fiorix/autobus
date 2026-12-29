//! The node commands: `init`, `join` and `run`.

use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{EpochKey, JoinToken, NodeId, Paths};
use autobus_core::ingress::AdminError;
use autobus_core::peer::LinkClass;
use autobus_core::registry::{Reached, Rejected};
use autobus_nats::nkey::encode_user_public_key;
use autobus_nats::parse_roles;
use autobus_node::daemon::{
    self, Admits, Asker, Downtime, InitOptions, JoinOptions, Notice, RunOptions, SeedFault,
};
use autobus_node::{Alert, Lacks};
use clap::Args;
use tokio::signal::unix::{Signal, SignalKind, signal};
use tokio::sync::Notify;
use tokio::task::JoinHandle;

use crate::duration::{parse_byte_size, parse_duration};
use crate::{EXIT_ERR, EXIT_INVALID_ARG, EXIT_OK, GlobalOpts};

/// Arguments of `autobus init`.
#[derive(Args, Debug)]
pub struct InitArgs {
    /// The data directory. It must be empty or absent.
    #[arg(long, value_name = "DIR")]
    data: PathBuf,
    /// A separate directory for metadata, to keep its syncs off the
    /// payload device.
    #[arg(long, value_name = "META_DIR")]
    meta_dir: Option<PathBuf>,
    /// The URL other nodes and clients reach this node at.
    #[arg(long, value_name = "URL")]
    advertise: String,
    /// Where to write the seed of the first admin key.
    #[arg(long, value_name = "PATH")]
    admin_key_out: PathBuf,
    /// The address the node listens on.
    #[arg(long, default_value = "127.0.0.1:7422", value_name = "ADDR")]
    listen: SocketAddr,
    /// Where to show the numbers of the node for Prometheus, as `/metrics`:
    /// a loopback address, such as `127.0.0.1:9100`. Without it, nowhere.
    #[arg(long, value_name = "ADDR", value_parser = metrics_address)]
    metrics_listen: Option<SocketAddr>,
    /// Number of shards, fixed for the life of the cluster.
    #[arg(long, default_value_t = 256)]
    shards: u32,
    /// Replicas per epoch: 1 or 3.
    #[arg(long, default_value_t = 3)]
    replication: u8,
    /// The zone of this node.
    #[arg(long, value_name = "Z")]
    zone: Option<String>,
    /// Comma-separated roles of this node (`storage`, `sequencer`).
    #[arg(
        long,
        default_value = "storage,sequencer",
        value_delimiter = ',',
        value_name = "ROLES"
    )]
    roles: Vec<String>,
    /// The largest deduplication window the cluster can ever be set to
    /// (e.g. `10m`), fixed for its life. Without it, the window the
    /// cluster starts with.
    #[arg(long, value_name = "DUR")]
    max_dedup_window: Option<String>,
    /// Run the node once the cluster is created, as `run` would.
    #[arg(long)]
    run: bool,
    /// Accept a filesystem the store would otherwise refuse. For
    /// development and tests.
    #[arg(long)]
    allow_unsafe_fs: bool,
}

/// Arguments of `autobus join`.
#[derive(Args, Debug)]
pub struct JoinArgs {
    /// The data directory. It must be empty, absent, or left by a join
    /// that did not finish.
    #[arg(long, value_name = "DIR")]
    data: PathBuf,
    /// A separate directory for metadata, to keep its syncs off the
    /// payload device.
    #[arg(long, value_name = "META_DIR")]
    meta_dir: Option<PathBuf>,
    /// The URL of a node of the cluster to join through.
    #[arg(long, value_name = "URL")]
    seed: String,
    /// The URL other nodes and clients reach this node at. The seed dials
    /// it before it admits the node.
    #[arg(long, value_name = "URL")]
    advertise: String,
    /// The join token. Anyone who can list processes sees it here: prefer
    /// `--token-file` or the environment.
    #[arg(
        long,
        env = "AUTOBUS_TOKEN",
        hide_env_values = true,
        value_name = "TOKEN",
        conflicts_with = "token_file"
    )]
    token: Option<String>,
    /// A file that holds the join token.
    #[arg(long, value_name = "PATH")]
    token_file: Option<PathBuf>,
    /// The address the node listens on.
    #[arg(long, default_value = "127.0.0.1:7422", value_name = "ADDR")]
    listen: SocketAddr,
    /// Where to show the numbers of the node for Prometheus, as `/metrics`:
    /// a loopback address, such as `127.0.0.1:9100`. Without it, nowhere.
    #[arg(long, value_name = "ADDR", value_parser = metrics_address)]
    metrics_listen: Option<SocketAddr>,
    /// The zone of this node.
    #[arg(long, value_name = "Z")]
    zone: Option<String>,
    /// Comma-separated roles the node asks for (`storage`, `sequencer`).
    #[arg(
        long,
        default_value = "storage,sequencer",
        value_delimiter = ',',
        value_name = "ROLES"
    )]
    roles: Vec<String>,
    /// Run the node once it has joined, as `run` would.
    #[arg(long)]
    run: bool,
    /// Accept a filesystem the store would otherwise refuse. For
    /// development and tests.
    #[arg(long)]
    allow_unsafe_fs: bool,
}

/// Arguments of `autobus run`.
#[derive(Args, Debug)]
pub struct RunArgs {
    /// The data directory of an initialised node.
    #[arg(long, value_name = "DIR")]
    data: PathBuf,
    /// The metadata directory, if it is not the one the data directory
    /// names.
    #[arg(long, value_name = "META_DIR")]
    meta_dir: Option<PathBuf>,
    /// Overrides the listen address recorded at init.
    #[arg(long, value_name = "ADDR")]
    listen: Option<SocketAddr>,
    /// Overrides where the numbers of the node are shown for Prometheus, as
    /// `/metrics`: a loopback address, such as `127.0.0.1:9100`.
    #[arg(long, value_name = "ADDR", value_parser = metrics_address)]
    metrics_listen: Option<SocketAddr>,
    /// The most disk space held for writes behind an epoch that is not
    /// recovered (e.g. `64GiB`). `0` refuses such writes. Without it, the
    /// free space on the disk sets the limit.
    #[arg(long, value_name = "SIZE", value_parser = parse_byte_size)]
    max_pinned_partition_bytes: Option<u64>,
    /// The size at which a file of records is closed (e.g. `1GiB`), 64 MiB
    /// at least. A file is deleted as a whole, once all in it is trimmed.
    /// Without it, 1/64 of the disk and no more than 8 GiB.
    #[arg(long, value_name = "SIZE", value_parser = partition_size)]
    partition_size: Option<u64>,
    /// The time after which a file of records is closed, whatever its size.
    /// Without it, an hour.
    #[arg(long, value_name = "DUR", value_parser = partition_span)]
    partition_span: Option<Duration>,
    /// How much of its time the disk may spend on reading all records
    /// through, in percent. Damage is found that way while other nodes still
    /// have the record. A file is read a day after something was written to
    /// it and then once a week. `0` turns it off. Without it, 10.
    #[arg(long, value_name = "PERCENT", value_parser = clap::value_parser!(u8).range(..=100))]
    disk_check_percent: Option<u8>,
    /// Accept a filesystem the store would otherwise refuse. For
    /// development and tests.
    #[arg(long)]
    allow_unsafe_fs: bool,
}

// The store allocates and seals its files in pieces of this size.
const MIN_PARTITION_SIZE: u64 = 64 << 20;

fn partition_size(input: &str) -> Result<u64, String> {
    match parse_byte_size(input)? {
        size if size < MIN_PARTITION_SIZE => Err("a file of records has 64 MiB at least".into()),
        size => Ok(size),
    }
}

fn partition_span(input: &str) -> Result<Duration, String> {
    match parse_duration(input)? {
        Duration::ZERO => Err("a file of records needs some time to take any".into()),
        span => Ok(span),
    }
}

// The numbers of a node are for whoever is on its machine. A proxy in front of
// the other address does not see them.
fn metrics_address(input: &str) -> Result<SocketAddr, String> {
    let address: SocketAddr = input
        .parse()
        .map_err(|_| "not an address, such as 127.0.0.1:9100")?;
    if address.ip().is_loopback() {
        return Ok(address);
    }
    Err("the metrics are for this machine only: give a loopback address".into())
}

/// Creates a cluster of one node, and runs the node if asked to.
pub async fn init(global: &GlobalOpts, args: InitArgs) -> u8 {
    let roles = match parse_roles(&args.roles) {
        Ok(roles) => roles,
        Err(error) => {
            eprintln!("autobus: init: {error}");
            return EXIT_INVALID_ARG;
        }
    };
    let max_dedup_window_ms = match args.max_dedup_window.as_deref().map(parse_duration) {
        None => None,
        Some(Ok(window)) => Some(u64::try_from(window.as_millis()).unwrap_or(u64::MAX)),
        Some(Err(error)) => {
            eprintln!("autobus: init: --max-dedup-window: {error}");
            return EXIT_INVALID_ARG;
        }
    };
    let options = InitOptions {
        data: args.data.clone(),
        meta: args.meta_dir.clone(),
        advertise: args.advertise.clone(),
        admin_key_out: args.admin_key_out.clone(),
        listen: args.listen,
        metrics_listen: args.metrics_listen,
        shards: args.shards,
        replication: args.replication,
        zone: args.zone.clone(),
        roles,
        max_dedup_window_ms,
        allow_unsafe_fs: args.allow_unsafe_fs,
    };
    match daemon::init(&options) {
        Ok(()) => {
            eprintln!(
                "autobus: initialised {}; the admin key seed is in {}, shown only here",
                args.data.display(),
                args.admin_key_out.display()
            );
            if !args.run {
                return EXIT_OK;
            }
            let then = RunArgs {
                max_pinned_partition_bytes: None,
                partition_size: None,
                partition_span: None,
                disk_check_percent: None,
                data: args.data,
                meta_dir: args.meta_dir,
                listen: Some(args.listen),
                metrics_listen: args.metrics_listen,
                allow_unsafe_fs: args.allow_unsafe_fs,
            };
            run(global, then).await
        }
        // Nothing was created: the request itself was at fault.
        Err(error) if error.is_usage() => {
            eprintln!("autobus: init: {error}");
            EXIT_INVALID_ARG
        }
        Err(error) => {
            eprintln!("autobus: init failed: {error}");
            EXIT_ERR
        }
    }
}

/// Makes a node of an existing cluster.
pub async fn join(global: &GlobalOpts, args: JoinArgs) -> u8 {
    let text = match (&args.token, &args.token_file) {
        (Some(token), _) => token.clone(),
        (None, Some(path)) => match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) => {
                eprintln!("autobus: join: cannot read {}: {error}", path.display());
                return EXIT_INVALID_ARG;
            }
        },
        (None, None) => {
            eprintln!("autobus: join: a token is needed: --token-file, AUTOBUS_TOKEN or --token");
            return EXIT_INVALID_ARG;
        }
    };
    // The token is never echoed, also not when it does not parse.
    let Ok(token) = text.trim().parse::<JoinToken>() else {
        eprintln!(
            "autobus: join: a join token is <cluster id>.<token id>.<secret> in lowercase hex"
        );
        return EXIT_INVALID_ARG;
    };
    let roles = match parse_roles(&args.roles) {
        Ok(roles) => roles,
        Err(error) => {
            eprintln!("autobus: join: {error}");
            return EXIT_INVALID_ARG;
        }
    };
    let options = JoinOptions {
        data: args.data.clone(),
        meta: args.meta_dir,
        seed: args.seed,
        advertise: args.advertise,
        token,
        listen: args.listen,
        metrics_listen: args.metrics_listen,
        zone: args.zone,
        roles,
        allow_unsafe_fs: args.allow_unsafe_fs,
        ca: global.ca.clone(),
    };
    match daemon::join(&options).await {
        Ok(()) => {
            eprintln!(
                "autobus: joined cluster {} in {}",
                options.token.cluster,
                args.data.display()
            );
            if !args.run {
                return EXIT_OK;
            }
            let then = RunArgs {
                max_pinned_partition_bytes: None,
                partition_size: None,
                partition_span: None,
                disk_check_percent: None,
                data: args.data,
                meta_dir: options.meta,
                listen: Some(options.listen),
                metrics_listen: options.metrics_listen,
                allow_unsafe_fs: args.allow_unsafe_fs,
            };
            run(global, then).await
        }
        Err(error) if error.is_usage() => {
            eprintln!("autobus: join: {error}");
            EXIT_INVALID_ARG
        }
        Err(error) => {
            eprintln!("autobus: join failed: {error}");
            EXIT_ERR
        }
    }
}

// The two signals that ask a node to stop.
struct StopSignals {
    terminate: Signal,
    interrupt: Signal,
}

impl StopSignals {
    // Takes both signals over from their default action, which is to kill
    // the process where it stands.
    fn install() -> io::Result<Self> {
        Ok(Self {
            terminate: signal(SignalKind::terminate())?,
            interrupt: signal(SignalKind::interrupt())?,
        })
    }

    async fn received(&mut self) {
        tokio::select! {
            _ = self.terminate.recv() => {}
            _ = self.interrupt.recv() => {}
        }
    }
}

/// How long a start takes before it is said that it still goes on.
const START_NOTICE: Duration = Duration::from_secs(10);

/// How long a start that is told to stop may take to get to where it can
/// be stopped cleanly.
const START_STOP_WAIT: Duration = Duration::from_secs(5);

// What a log says of a node that goes down.
fn down_line(node: NodeId, is_own: bool, why: &Downtime) -> String {
    let whom = match is_own {
        true => "this node".to_owned(),
        false => format!("node {node}"),
    };
    let (voters, failed) = match why {
        Downtime::Stopped => return format!("{whom} has stopped"),
        Downtime::Blocked => return format!("{whom} was blocked by an operator"),
        Downtime::Suspected { voters, failed } => (voters, *failed),
    };
    let voters: Vec<String> = voters.iter().map(|voter| voter.to_string()).collect();
    let voters: Vec<&str> = voters.iter().map(String::as_str).collect();
    let (nodes, voters) = (
        if voters.len() == 1 { "node" } else { "nodes" },
        listed(&voters),
    );
    if voters.is_empty() {
        format!("{whom} counts as down")
    } else if failed == Paths::FRESH_DIAL {
        format!(
            "{whom} counts as down: new connections to it fail from {nodes} {voters}. Those that \
             are open go on. Look at its certificate, its name and its proxy"
        )
    } else {
        format!("{whom} counts as down: {nodes} {voters} cannot reach it, or hear nothing of it")
    }
}

// What a log says of a store that lacks records. Where they are is on record,
// and the command names all of it.
fn lacking_line(lacks: &Lacks) -> String {
    let EpochKey { shard, epoch, .. } = lacks.one;
    let which = match lacks.epochs {
        1 => format!("records of epoch {epoch} of shard {shard} are damaged or gone on this node"),
        epochs => format!(
            "records of {epochs} epochs are damaged or gone on this node, among them epoch {epoch} \
             of shard {shard}"
        ),
    };
    format!(
        "{which}. It copies them from other nodes that have them, or, as long as an epoch is \
         written to, once that is over. `autobus shard info {shard}` shows more"
    )
}

// What a log says of a voter whose new connections reach so few nodes that
// it holds nobody for down because of them. It goes on for a while after
// they reach enough, and that is no reason for an alert any more.
fn reached_line(reached: Reached) -> String {
    let Reached { nodes, of } = reached;
    if 2 * nodes >= of {
        return format!(
            "new connections of this node reach {nodes} of {of} other nodes. Once that has lasted \
             for a while, a node that they do not reach can count as down again"
        );
    }
    format!(
        "ALERT: new connections of this node reach only {nodes} of {of} other nodes. Links that \
         are up go on, and until half are reached again for a while this node holds nobody for \
         down because of it. Look at the certificates of all nodes, and at the name server and \
         the network of this one"
    )
}

// How much of the URL of a node that joins goes into a log.
const ASKER_URL: usize = 200;

// What a log says of a node that could not come in through this one.
fn nobody_in_line(asker: &Asker, why: &SeedFault) -> String {
    let whom = match asker {
        // Whoever asks can write there what they like.
        Asker::New { url } => {
            let url: String = url.chars().take(ASKER_URL).collect();
            format!("the node at {} asked to join", url.escape_debug())
        }
        Asker::Known(node) => format!("node {node} asked for a new member ID"),
    };
    let why = match why {
        SeedFault::Draining { node } => format!(
            "it is being drained, and a node comes in only through one that stays. Name another \
             node as the seed, or run `autobus node undrain {node}`, let the node in, and drain \
             this one again"
        ),
        SeedFault::Refused(Rejected::NotReady { .. }) => {
            "it counts as down, or did a moment ago".to_owned()
        }
        SeedFault::Refused(why) => format!("the registry refused it: {why:?}"),
        SeedFault::Registry(AdminError::NotReady) => "it cannot reach the registry now".to_owned(),
        SeedFault::Registry(AdminError::UnknownOutcome) => {
            "it did not hear what the registry made of it".to_owned()
        }
        SeedFault::Registry(error) => format!("the registry was not asked: {error}"),
        SeedFault::Slow => "it did not get done in time".to_owned(),
        SeedFault::Busy => "too many ask at once".to_owned(),
        SeedFault::Changed => "what the registry holds of that node changed meanwhile".to_owned(),
    };
    format!("{whom}, and this node could not let it in: {why}")
}

// The words in a row, as one says them.
fn listed(words: &[&str]) -> String {
    match words {
        [first @ .., last] if !first.is_empty() => format!("{} and {last}", first.join(", ")),
        rest => rest.join(""),
    }
}

// Ends when the node is to stop. Until the node has `opened` its store
// nobody listens to that: opening waits for the disk, and a disk that
// hangs would keep a process that says nothing and cannot be stopped.
// Nothing was admitted by then, so the process may end as it stands.
//
// One signal gives the start a moment to get through. A second one does
// not.
async fn asked_to_stop(mut signals: StopSignals, opened: Arc<Notify>, place: String) {
    tokio::select! {
        biased;
        () = opened.notified() => return signals.received().await,
        () = signals.received() => {}
        () = tokio::time::sleep(START_NOTICE) => {
            eprintln!(
                "autobus: still opening the store in {place}: \
                 it is large, or a disk is slow or hangs"
            );
            tokio::select! {
                biased;
                () = opened.notified() => return signals.received().await,
                () = signals.received() => {}
            }
        }
    }
    tokio::select! {
        biased;
        () = opened.notified() => return,
        () = signals.received() => {}
        () = tokio::time::sleep(START_STOP_WAIT) => {}
    }
    eprintln!(
        "autobus: run failed: stopped while its store was still being opened. \
         If a disk hangs, {place} can stay in use until it answers"
    );
    std::process::exit(i32::from(EXIT_ERR));
}

// Aborts a task when it goes out of scope.
struct Aborted<T>(JoinHandle<T>);

impl<T> Drop for Aborted<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Runs a node until SIGINT or SIGTERM, then stops it gracefully.
pub async fn run(global: &GlobalOpts, args: RunArgs) -> u8 {
    // Before anything is opened or announced: a signal that arrived after
    // the listening notice and before the handlers were in place would
    // kill the node uncleanly, as if nobody had asked.
    let signals = match StopSignals::install() {
        Ok(signals) => signals,
        Err(error) => {
            eprintln!("autobus: run failed: cannot take over the stop signals: {error}");
            return EXIT_ERR;
        }
    };
    // On a task of its own: opening keeps this one.
    let opened = Arc::new(Notify::new());
    let place = match &args.meta_dir {
        Some(meta) => format!("{} and {}", args.data.display(), meta.display()),
        None => args.data.display().to_string(),
    };
    let asked = asked_to_stop(signals, Arc::clone(&opened), place);
    let mut asked = Aborted(tokio::spawn(asked));
    let options = RunOptions {
        data: args.data,
        meta: args.meta_dir,
        listen: args.listen,
        metrics_listen: args.metrics_listen,
        allow_unsafe_fs: args.allow_unsafe_fs,
        max_pinned_partition_bytes: args.max_pinned_partition_bytes,
        partition_bytes: args.partition_size,
        partition_span: args.partition_span,
        disk_check_percent: args.disk_check_percent,
        ca: global.ca.clone(),
        verbose: global.verbose,
    };
    let class_of = |class| match class {
        LinkClass::Control => "control",
        LinkClass::Data => "data",
        LinkClass::Bulk => "bulk",
    };
    let notify = |notice| match notice {
        Notice::Listening(addr) => {
            opened.notify_one();
            eprintln!("autobus: listening on {addr}");
        }
        Notice::Metrics(addr) => eprintln!("autobus: metrics on http://{addr}/metrics"),
        Notice::Stopping => eprintln!("autobus: stopping"),
        Notice::StoppingMajority => eprintln!(
            "autobus: without this node the registry has no majority of its voters: \
             nothing can be decided until enough of them run again"
        ),
        Notice::LinkFailed {
            node,
            classes,
            dialed,
            reason,
        } => {
            let classes: Vec<&str> = classes.into_iter().map(class_of).collect();
            let classes = listed(&classes);
            let way = if dialed { "to" } else { "from" };
            eprintln!("autobus: no {classes} link {way} node {node}: {reason}");
        }
        Notice::LinkUp(node) => eprintln!("autobus: linked with node {node} again"),
        Notice::NodeDown {
            node_id,
            is_own,
            why,
        } => {
            eprintln!("autobus: {}", down_line(node_id, is_own, &why));
        }
        Notice::NodeUp { is_own: true, .. } => {
            eprintln!("autobus: this node counts as up again");
        }
        Notice::NodeUp { node_id, .. } => eprintln!("autobus: node {node_id} is up again"),
        Notice::Unreachable { node_id, reason } => {
            eprintln!("autobus: new connections to node {node_id} fail: {reason}");
        }
        Notice::Link {
            node,
            class,
            dialed,
            up,
        } => {
            let (class, way) = (class_of(class), if dialed { "to" } else { "from" });
            let state = if up { "up" } else { "down" };
            eprintln!("autobus: {class} link {way} node {node} is {state}");
        }
        Notice::Alert(Alert::DigestDiffers { node, own, theirs }) => {
            let hex = |bytes: &[u8]| -> String {
                bytes.iter().map(|byte| format!("{byte:02x}")).collect()
            };
            eprintln!(
                "autobus: ALERT: registry states differ at slot {} of generation {}, schema {}: \
                 this node has {}, node {node} reported {}. One of the two is wrong: \
                 compare them before either is trusted",
                own.through.0,
                own.generation,
                own.schema,
                hex(&own.sha256),
                hex(&theirs.sha256)
            );
        }
        Notice::Alert(Alert::OtherHistory { node, own, theirs }) => eprintln!(
            "autobus: ALERT: this node has another history of the cluster than node {node}: its \
             registry is at slot {own}, and the one of node {node}, at slot {theirs}, does not go \
             on from there. One of them was set back to an old copy. This node cannot catch up from \
             node {node}. Leave its directory as it is, and see \"Two histories\" in the guide"
        ),
        Notice::Alert(Alert::DialsFew(Some(reached))) => {
            eprintln!("autobus: {}", reached_line(reached));
        }
        Notice::Alert(Alert::DialsFew(None)) => {
            eprintln!("autobus: new connections of this node reach enough other nodes again");
        }
        Notice::Alert(Alert::DiskFull(true)) => eprintln!(
            "autobus: the disk with the records is full, down to the part that is always left \
             free: this node stores no new records until there is room again"
        ),
        Notice::Alert(Alert::DiskFull(false)) => {
            eprintln!("autobus: there is room on the disk with the records again");
        }
        Notice::Alert(Alert::Lacking(Some(lacks))) => {
            eprintln!("autobus: {}", lacking_line(&lacks));
        }
        Notice::Alert(Alert::Lacking(None)) => {
            eprintln!("autobus: this node lacks no records any more that somebody could ask for");
        }
        Notice::KeyTaken { key, error } => {
            let key = encode_user_public_key(key);
            eprintln!("autobus: the admin key {key} that was left with this node is on record");
            if let Some(error) = error {
                eprintln!("autobus: its file is still there until the next start: {error}");
            }
        }
        Notice::KeyRefused { key, reason, error } => {
            let reason = match reason {
                Rejected::NotVoter => "the node does not vote".to_owned(),
                Rejected::NodeIs { state } => format!("the node is {state:?}").to_lowercase(),
                Rejected::Changed { current } => format!(
                    "what it may do was changed after that, in slot {}, and can have been taken \
                     from it",
                    current.0
                ),
                other => format!("{other:?}"),
            };
            eprintln!(
                "autobus: the admin key {} that was left with this node does not count: {reason}. \
                 If it still is to count, leave it again with a voter that has caught up",
                encode_user_public_key(key)
            );
            if let Some(error) = error {
                eprintln!("autobus: its file is still there, and tried again: {error}");
            }
        }
        Notice::KeyIgnored(error) => eprintln!("autobus: an admin key is left out: {error}"),
        Notice::Admits(Admits::Clients) => eprintln!("autobus: ready: clients are admitted"),
        Notice::Admits(Admits::Admins) => eprintln!(
            "autobus: ready for admins only: the cluster was recovered, and what admins changed \
             last may be undone. Look at the keys and the nodes with `autobus key list` and \
             `autobus node list`, then let clients in with `autobus cluster admit-clients`"
        ),
        Notice::Admits(Admits::Nobody) => {
            eprintln!("autobus: not ready: clients are turned away");
        }
        Notice::LetsNobodyIn { asker, why } => {
            eprintln!("autobus: {}", nobody_in_line(&asker, &why));
        }
    };
    let asked = async {
        let _ = (&mut asked.0).await;
    };
    match daemon::run(options, asked, notify).await {
        Ok(()) => {
            eprintln!("autobus: stopped");
            EXIT_OK
        }
        // Nothing was opened: the request itself was at fault.
        Err(error) if error.is_usage() => {
            eprintln!("autobus: run: {error}");
            EXIT_INVALID_ARG
        }
        Err(error) => {
            eprintln!("autobus: run failed: {error}");
            EXIT_ERR
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_node_that_goes_down_is_told_with_the_reason() {
        let why = |voters: &[u64], failed| Downtime::Suspected {
            voters: voters.iter().copied().map(NodeId).collect(),
            failed,
        };
        let line = |own, why| down_line(NodeId(4), own, &why);
        assert_eq!(line(false, Downtime::Stopped), "node 4 has stopped");
        let blocked = line(true, Downtime::Blocked);
        assert_eq!(blocked, "this node was blocked by an operator");
        let said = line(false, why(&[1, 2, 3], Paths::FRESH_DIAL));
        assert!(
            said.starts_with(
                "node 4 counts as down: new connections to it fail from nodes 1, 2 and 3."
            ),
            "{said}"
        );
        let both = Paths::PROBE.union(Paths::FRESH_DIAL);
        assert_eq!(
            line(true, why(&[1], both)),
            "this node counts as down: node 1 cannot reach it, or hear nothing of it"
        );
        assert_eq!(line(false, why(&[], Paths::NONE)), "node 4 counts as down");
    }

    #[test]
    fn a_node_that_lets_nobody_in_says_whom_and_why() {
        let new = |url: &str| Asker::New {
            url: url.to_owned(),
        };
        let draining = SeedFault::Draining { node: NodeId(3) };
        let said = nobody_in_line(&new("wss://n4.test"), &draining);
        let start = "the node at wss://n4.test asked to join, and this node could not let it in: \
                     it is being drained";
        assert!(said.starts_with(start), "{said}");
        assert!(said.contains("`autobus node undrain 3`"), "{said}");
        let down = SeedFault::Refused(Rejected::NotReady { node: NodeId(3) });
        assert_eq!(
            nobody_in_line(&Asker::Known(NodeId(4)), &down),
            "node 4 asked for a new member ID, and this node could not let it in: it counts as \
             down, or did a moment ago"
        );
        // Whoever asks writes no line of its own, and no long one.
        let said = nobody_in_line(&new(&"x\n\u{1b}[2J".repeat(1_000)), &SeedFault::Busy);
        assert!(!said.contains(char::is_control), "{said}");
        assert!(said.len() < 1_000, "{said}");
    }

    #[test]
    fn a_store_that_lacks_records_says_of_which_shard() {
        let one = EpochKey {
            generation: autobus_core::id::GenerationId([1; 16]),
            shard: autobus_core::id::ShardId(17),
            epoch: autobus_core::id::Epoch::new(2).expect("an epoch"),
        };
        let line = |epochs| lacking_line(&Lacks { epochs, one });
        let single = "records of epoch 2 of shard 17 are damaged or gone on this node. It copies";
        assert!(line(1).starts_with(single), "{}", line(1));
        let some = "records of 3 epochs are damaged or gone on this node, among them epoch 2 of \
                    shard 17. It copies";
        assert!(line(3).starts_with(some), "{}", line(3));
    }

    #[test]
    fn a_voter_that_reaches_half_of_the_nodes_again_is_no_alert() {
        let line = |nodes, of| reached_line(Reached { nodes, of });
        for (nodes, of) in [(0, 1), (0, 3), (1, 3), (1, 4)] {
            let said = line(nodes, of);
            let start = format!(
                "ALERT: new connections of this node reach only {nodes} of {of} other nodes."
            );
            assert!(said.starts_with(&start), "{said}");
        }
        for (nodes, of) in [(2, 3), (3, 3), (2, 4), (0, 0)] {
            let said = line(nodes, of);
            let start = format!("new connections of this node reach {nodes} of {of} other nodes.");
            assert!(said.starts_with(&start), "{said}");
        }
    }

    #[test]
    fn a_file_of_records_is_neither_too_small_nor_closed_at_once() {
        for size in ["0", "1MiB", "67108863"] {
            assert!(partition_size(size).is_err(), "{size}");
        }
        assert_eq!(partition_size("64MiB"), Ok(MIN_PARTITION_SIZE));
        assert!(partition_span("0s").is_err());
        assert_eq!(partition_span("5s"), Ok(Duration::from_secs(5)));
    }

    #[test]
    fn the_disk_is_looked_through_for_all_of_its_time_or_none_of_it() {
        #[derive(clap::Parser)]
        struct Line {
            #[command(flatten)]
            args: RunArgs,
        }
        let percent = |given: &[&str]| {
            let line = ["run", "--data", "d"].iter().chain(given);
            let line = <Line as clap::Parser>::try_parse_from(line).ok()?;
            Some(line.args.disk_check_percent)
        };
        assert_eq!(percent(&[]), Some(None));
        assert_eq!(percent(&["--disk-check-percent", "0"]), Some(Some(0)));
        assert_eq!(percent(&["--disk-check-percent", "100"]), Some(Some(100)));
        for given in ["101", "-1", "ten"] {
            assert_eq!(percent(&["--disk-check-percent", given]), None, "{given}");
        }
    }

    #[test]
    fn the_metrics_are_shown_to_nobody_but_this_machine() {
        for address in ["0.0.0.0:9100", "[::]:9100", "192.0.2.1:9100"] {
            let error = metrics_address(address).expect_err(address);
            assert!(error.contains("loopback"), "{error}");
        }
        for address in ["127.0.0.1:9100", "[::1]:9100"] {
            assert!(metrics_address(address).is_ok(), "{address}");
        }
        assert!(metrics_address("9100").is_err());
    }
}
