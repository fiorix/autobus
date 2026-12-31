//! The `autobus` binary: client and cluster admin commands everywhere, plus
//! node commands (`init`, `join`, `run`, `local`) on Linux.

mod cmd_admin;
#[cfg(target_os = "linux")]
mod cmd_local;
#[cfg(target_os = "linux")]
mod cmd_node;
mod cmd_pub;
mod cmd_read;
mod cursor_file;
mod duration;
mod wireguard;

use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use autobus_nats::{ClientConfig, NKeySeed, StreamDialer};
use clap::{Args, Parser, Subcommand};

use crate::duration::parse_duration;
use crate::wireguard::WireguardDialer;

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
#[cfg_attr(
    not(target_os = "linux"),
    command(
        after_help = "This build provides the client and cluster admin CLI. Running a node (`init`, `join`, `run`, `local`) requires Linux."
    )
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

    /// Path to a WireGuard wg-quick configuration file (`0600`) for in-process tunneling.
    #[arg(long, global = true, env = "AUTOBUS_WIREGUARD", value_name = "FILE")]
    pub wireguard: Option<PathBuf>,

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

#[cfg(not(target_os = "linux"))]
#[derive(Args, Debug)]
struct LinuxOnlyArgs {
    #[arg(trailing_var_arg = true, allow_hyphen_values = true, hide = true)]
    _args: Vec<std::ffi::OsString>,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Create a new cluster of one node in an empty data directory.
    #[cfg(target_os = "linux")]
    Init(cmd_node::InitArgs),
    #[cfg(not(target_os = "linux"))]
    #[command(hide = true, disable_help_flag = true)]
    Init(LinuxOnlyArgs),
    /// Make a node of an existing cluster in an empty data directory.
    #[cfg(target_os = "linux")]
    Join(cmd_node::JoinArgs),
    #[cfg(not(target_os = "linux"))]
    #[command(hide = true, disable_help_flag = true)]
    Join(LinuxOnlyArgs),
    /// Run an initialised node until it is told to stop.
    #[cfg(target_os = "linux")]
    Run(cmd_node::RunArgs),
    #[cfg(not(target_os = "linux"))]
    #[command(hide = true, disable_help_flag = true)]
    Run(LinuxOnlyArgs),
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
    #[cfg(target_os = "linux")]
    Local(cmd_local::LocalArgs),
    #[cfg(not(target_os = "linux"))]
    #[command(hide = true, disable_help_flag = true)]
    Local(LinuxOnlyArgs),
}

#[cfg(not(target_os = "linux"))]
fn linux_only(cmd: &str) -> u8 {
    eprintln!(
        "autobus: `{cmd}` is only supported on Linux; this binary provides the client and admin CLI"
    );
    EXIT_INVALID_ARG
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

    let dialer: Option<Arc<dyn StreamDialer>> = match &global.wireguard {
        Some(path) => Some(Arc::new(
            WireguardDialer::from_file(path).map_err(|e| (EXIT_INVALID_ARG, e))?,
        )),
        None => None,
    };

    Ok(ClientConfig {
        servers,
        seed,
        ca_pem,
        request_timeout,
        verbose: global.verbose,
        dialer,
    })
}

fn run_cli(cli: Cli) -> ExitCode {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_all();
    #[cfg(windows)]
    builder.thread_stack_size(8 * 1024 * 1024);

    let rt = match builder.build() {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("autobus: failed to start async runtime: {err}");
            return ExitCode::from(EXIT_ERR);
        }
    };

    let code = rt.block_on(async move {
        match cli.command {
            #[cfg(target_os = "linux")]
            Commands::Init(args) => Box::pin(cmd_node::init(&cli.global, args)).await,
            #[cfg(not(target_os = "linux"))]
            Commands::Init(_) => linux_only("init"),
            #[cfg(target_os = "linux")]
            Commands::Join(args) => Box::pin(cmd_node::join(&cli.global, args)).await,
            #[cfg(not(target_os = "linux"))]
            Commands::Join(_) => linux_only("join"),
            #[cfg(target_os = "linux")]
            Commands::Run(args) => Box::pin(cmd_node::run(&cli.global, args)).await,
            #[cfg(not(target_os = "linux"))]
            Commands::Run(_) => linux_only("run"),
            Commands::Pub(args) => Box::pin(cmd_pub::run(&cli.global, args)).await,
            Commands::Read(args) => Box::pin(cmd_read::run(&cli.global, args)).await,
            Commands::Info(args) => Box::pin(cmd_admin::run_info(&cli.global, args)).await,
            Commands::Config(args) => Box::pin(cmd_admin::run_config(&cli.global, args)).await,
            Commands::Cluster(args) => Box::pin(cmd_admin::run_cluster(&cli.global, args)).await,
            Commands::Node(args) => Box::pin(cmd_admin::run_node(&cli.global, args)).await,
            Commands::Shard(args) => Box::pin(cmd_admin::run_shard(&cli.global, args)).await,
            Commands::Queue(args) => Box::pin(cmd_admin::run_queue(&cli.global, args)).await,
            Commands::Token(args) => Box::pin(cmd_admin::run_token(&cli.global, args)).await,
            Commands::Key(args) => Box::pin(cmd_admin::run_key(&cli.global, args)).await,
            #[cfg(target_os = "linux")]
            Commands::Local(args) => Box::pin(cmd_local::run(&cli.global, args)).await,
            #[cfg(not(target_os = "linux"))]
            Commands::Local(_) => linux_only("local"),
        }
    });
    rt.shutdown_timeout(LAST_CALLS_WAIT);
    ExitCode::from(code)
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

    // Windows defaults the main thread stack to 1 MiB (vs 8 MiB on Linux),
    // which large unoptimized async CLI futures can exceed.
    #[cfg(windows)]
    {
        match std::thread::Builder::new()
            .name("autobus-main".into())
            .stack_size(8 * 1024 * 1024)
            .spawn(move || run_cli(cli))
        {
            Ok(handle) => match handle.join() {
                Ok(code) => code,
                Err(_) => {
                    eprintln!("autobus: command thread panicked");
                    ExitCode::from(EXIT_ERR)
                }
            },
            Err(err) => {
                eprintln!("autobus: failed to start command thread: {err}");
                ExitCode::from(EXIT_ERR)
            }
        }
    }

    #[cfg(not(windows))]
    {
        run_cli(cli)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_parses_global_wireguard_flag_before_and_after_subcommand() {
        let cli_before =
            Cli::try_parse_from(["autobus", "--wireguard", "/etc/autobus/wg0.conf", "info"])
                .expect("parse --wireguard before subcommand");
        assert_eq!(
            cli_before.global.wireguard,
            Some(PathBuf::from("/etc/autobus/wg0.conf"))
        );

        let cli_after = Cli::try_parse_from([
            "autobus",
            "pub",
            "orders",
            "hello",
            "--wireguard",
            "/etc/autobus/wg1.conf",
        ])
        .expect("parse --wireguard after subcommand");
        assert_eq!(
            cli_after.global.wireguard,
            Some(PathBuf::from("/etc/autobus/wg1.conf"))
        );
    }

    #[test]
    fn build_client_config_rejects_missing_and_invalid_wireguard_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let seed = NKeySeed::generate_user();
        let key_path = dir.path().join("client.nk");
        fs::write(&key_path, format!("{}\n", seed.seed_string())).expect("write seed");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&key_path, fs::Permissions::from_mode(0o600)).expect("chmod 600");
        }

        let missing_opts = GlobalOpts {
            server: vec!["ws://10.7.0.2:7422".into()],
            key: Some(key_path.clone()),
            ca: None,
            wireguard: Some(dir.path().join("does-not-exist.conf")),
            timeout: None,
            json: false,
            verbose: false,
        };
        let err = build_client_config(&missing_opts).expect_err("missing wg file must fail");
        assert_eq!(err.0, EXIT_INVALID_ARG);

        let invalid_wg = dir.path().join("bad-wg.conf");
        fs::write(&invalid_wg, "[Interface]\nBogusKey = secret-token\n").expect("write bad wg");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&invalid_wg, fs::Permissions::from_mode(0o600)).expect("chmod 600");
        }
        let invalid_opts = GlobalOpts {
            wireguard: Some(invalid_wg),
            ..missing_opts
        };
        let err = build_client_config(&invalid_opts).expect_err("invalid wg file must fail");
        assert_eq!(err.0, EXIT_INVALID_ARG);
        assert!(
            !err.1.contains("secret-token"),
            "error must not leak config values: {}",
            err.1
        );
    }
}
