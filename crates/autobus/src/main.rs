//! The `autobus` binary: the node (`init`, `run`) and client commands
//! (`pub`, `read`).

mod cmd_admin;
mod cmd_local;
mod cmd_node;
mod cmd_pub;
mod cmd_read;
mod cursor_file;
mod duration;

use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use autobus_nats::{ClientConfig, NKeySeed};
use clap::{Args, Parser, Subcommand};

use crate::duration::parse_duration;

/// Exit code: success.
pub const EXIT_OK: u8 = 0;
/// Exit code: general runtime or protocol error.
pub const EXIT_ERR: u8 = 1;
/// Exit code: invalid CLI arguments, subject or cursor.
pub const EXIT_INVALID_ARG: u8 = 2;
/// Exit code: retryable cluster error.
pub const EXIT_RETRYABLE: u8 = 3;
/// Exit code: authentication or permission denied.
pub const EXIT_AUTH: u8 = 4;
/// Exit code: ambiguous publish outcome.
pub const EXIT_AMBIGUOUS: u8 = 5;
/// Exit code: gap encountered during read with `--fail-on-gap`.
pub const EXIT_GAP: u8 = 6;
/// How long the process waits for calls that still block when it is through. A
/// disk that hangs never returns from one, and whoever watches the process has
/// to see it end.
const LAST_CALLS_WAIT: Duration = Duration::from_secs(1);
/// Default per-request timeout when `--timeout` / `AUTOBUS_TIMEOUT` is omitted.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Parser, Debug)]
#[command(
    name = "autobus",
    version,
    about = "Persistent, replicated, ordered message queue"
)]
struct Cli {
    #[command(flatten)]
    global: GlobalOpts,

    #[command(subcommand)]
    command: Commands,
}

/// Global client options shared by `pub` and `read`.
#[derive(Args, Debug, Clone)]
pub struct GlobalOpts {
    /// Comma-separated WebSocket server URLs (`ws://` or `wss://`).
    #[arg(
        long,
        global = true,
        env = "AUTOBUS_SERVER",
        value_delimiter = ',',
        value_name = "URL[,URL...]"
    )]
    pub server: Vec<String>,

    /// Path to the NATS user NKey seed file (`0600`).
    #[arg(long, global = true, env = "AUTOBUS_KEY", value_name = "FILE")]
    pub key: Option<PathBuf>,

    /// Custom PEM CA bundle for outgoing `wss://` connections.
    #[arg(long, global = true, env = "AUTOBUS_CA", value_name = "FILE")]
    pub ca: Option<PathBuf>,

    /// Per-request timeout (e.g. `10s`; defaults to 10s, 15s for `node block`/`node remove` compare wait, or 60s for `queue list` and range `shard force-end`).
    #[arg(long, global = true, env = "AUTOBUS_TIMEOUT", value_name = "DUR")]
    pub timeout: Option<String>,

    /// Emit machine-readable JSON or streaming JSONL on stdout.
    #[arg(long, global = true)]
    pub json: bool,

    /// Write connection, routing, retry and timing diagnostics to stderr.
    #[arg(short = 'v', long, global = true)]
    pub verbose: bool,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Create a new cluster of one node in an empty data directory.
    Init(cmd_node::InitArgs),
    /// Make a node of an existing cluster in an empty data directory.
    Join(cmd_node::JoinArgs),
    /// Run an initialised node until it is told to stop.
    Run(cmd_node::RunArgs),
    /// Publish one record or stream delimited records to a queue.
    Pub(cmd_pub::PubArgs),
    /// Read records and gaps from a queue using verified batches.
    Read(cmd_read::ReadArgs),
    /// Show cluster overview, settings, voters, and applied registry slot.
    Info(cmd_admin::InfoArgs),
    /// Inspect or change mutable cluster settings.
    Config(cmd_admin::ConfigArgs),
    /// Cluster-wide administrative operations.
    Cluster(cmd_admin::ClusterArgs),
    /// Inspect and manage cluster nodes.
    Node(cmd_admin::NodeArgs),
    /// Inspect cluster shards and epoch recovery state.
    Shard(cmd_admin::ShardArgs),
    /// Inspect queues and record counts.
    Queue(cmd_admin::QueueArgs),
    /// Manage cluster join tokens.
    Token(cmd_admin::TokenArgs),
    /// Manage client NKeys.
    Key(cmd_admin::KeyArgs),
    /// Look into the directories of a node that does not run.
    Local(cmd_local::LocalArgs),
}

/// Resolves `--timeout` / `AUTOBUS_TIMEOUT`, falling back to `default` when
/// omitted.
pub fn resolve_timeout(global: &GlobalOpts, default: Duration) -> Result<Duration, (u8, String)> {
    match global.timeout.as_deref() {
        Some(raw) => {
            parse_duration(raw).map_err(|e| (EXIT_INVALID_ARG, format!("invalid --timeout: {e}")))
        }
        None => Ok(default),
    }
}

/// Builds a [`ClientConfig`] from global CLI flags and environment variables.
pub fn build_client_config(global: &GlobalOpts) -> Result<ClientConfig, (u8, String)> {
    let servers: Vec<String> = global
        .server
        .iter()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty())
        .collect();
    if servers.is_empty() {
        return Err((
            EXIT_INVALID_ARG,
            "missing --server URL (or AUTOBUS_SERVER)".into(),
        ));
    }
    for url in &servers {
        if !url.starts_with("ws://") && !url.starts_with("wss://") {
            return Err((
                EXIT_INVALID_ARG,
                format!("server URL must start with ws:// or wss://: {url}"),
            ));
        }
    }

    let key_path = global.key.as_ref().ok_or_else(|| {
        (
            EXIT_INVALID_ARG,
            "missing --key FILE (or AUTOBUS_KEY)".into(),
        )
    })?;
    let seed = NKeySeed::from_file(key_path).map_err(|e| (EXIT_INVALID_ARG, e.to_string()))?;

    let ca_pem = match &global.ca {
        Some(path) => Some(fs::read(path).map_err(|e| {
            (
                EXIT_INVALID_ARG,
                format!("failed to read CA file {}: {e}", path.display()),
            )
        })?),
        None => None,
    };

    let request_timeout = resolve_timeout(global, DEFAULT_REQUEST_TIMEOUT)?;

    Ok(ClientConfig {
        servers,
        seed,
        ca_pem,
        request_timeout,
        verbose: global.verbose,
    })
}

fn main() -> ExitCode {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(err) => {
            let code = if err.use_stderr() {
                EXIT_INVALID_ARG
            } else {
                EXIT_OK
            };
            let _ = err.print();
            return ExitCode::from(code);
        }
    };

    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("autobus: failed to start async runtime: {err}");
            return ExitCode::from(EXIT_ERR);
        }
    };

    let code = rt.block_on(async move {
        match cli.command {
            Commands::Init(args) => cmd_node::init(&cli.global, args).await,
            Commands::Join(args) => cmd_node::join(&cli.global, args).await,
            Commands::Run(args) => cmd_node::run(&cli.global, args).await,
            Commands::Pub(args) => cmd_pub::run(&cli.global, args).await,
            Commands::Read(args) => cmd_read::run(&cli.global, args).await,
            Commands::Info(args) => cmd_admin::run_info(&cli.global, args).await,
            Commands::Config(args) => cmd_admin::run_config(&cli.global, args).await,
            Commands::Cluster(args) => cmd_admin::run_cluster(&cli.global, args).await,
            Commands::Node(args) => cmd_admin::run_node(&cli.global, args).await,
            Commands::Shard(args) => cmd_admin::run_shard(&cli.global, args).await,
            Commands::Queue(args) => cmd_admin::run_queue(&cli.global, args).await,
            Commands::Token(args) => cmd_admin::run_token(&cli.global, args).await,
            Commands::Key(args) => cmd_admin::run_key(&cli.global, args).await,
            Commands::Local(args) => cmd_local::run(&cli.global, args).await,
        }
    });
    rt.shutdown_timeout(LAST_CALLS_WAIT);
    ExitCode::from(code)
}
