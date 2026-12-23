//! The node commands: `init` and `run`.

use std::net::SocketAddr;
use std::path::PathBuf;

use autobus_node::daemon::{self, InitOptions, RunOptions};
use clap::Args;

use crate::{EXIT_ERR, EXIT_OK};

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
    /// Number of shards, fixed for the life of the cluster.
    #[arg(long, default_value_t = 256)]
    shards: u32,
    /// Replicas per epoch: 1 or 3.
    #[arg(long, default_value_t = 3)]
    replication: u8,
    /// The zone of this node.
    #[arg(long, value_name = "Z")]
    zone: Option<String>,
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
    /// Accept a filesystem the store would otherwise refuse. For
    /// development and tests.
    #[arg(long)]
    allow_unsafe_fs: bool,
}

/// Creates a cluster of one node.
pub fn init(args: &InitArgs) -> u8 {
    let options = InitOptions {
        data: args.data.clone(),
        meta: args.meta_dir.clone(),
        advertise: args.advertise.clone(),
        admin_key_out: args.admin_key_out.clone(),
        listen: args.listen,
        shards: args.shards,
        replication: args.replication,
        zone: args.zone.clone(),
        allow_unsafe_fs: args.allow_unsafe_fs,
    };
    match daemon::init(&options) {
        Ok(()) => {
            eprintln!(
                "autobus: initialised {}; the admin key seed is in {}, shown only here",
                args.data.display(),
                args.admin_key_out.display()
            );
            EXIT_OK
        }
        Err(error) => {
            eprintln!("autobus: init failed: {error}");
            EXIT_ERR
        }
    }
}

// Completes on SIGINT or SIGTERM.
async fn stop_signal() {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = match signal(SignalKind::terminate()) {
        Ok(terminate) => terminate,
        Err(error) => {
            eprintln!("autobus: cannot wait for SIGTERM: {error}");
            let _ = tokio::signal::ctrl_c().await;
            return;
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}

/// Runs a node until SIGINT or SIGTERM, then stops it gracefully.
pub async fn run(args: RunArgs) -> u8 {
    let options = RunOptions {
        data: args.data,
        meta: args.meta_dir,
        listen: args.listen,
        allow_unsafe_fs: args.allow_unsafe_fs,
        storage: None,
    };
    let listening = |addr: SocketAddr| eprintln!("autobus: listening on {addr}");
    match daemon::run(options, stop_signal(), listening).await {
        Ok(()) => EXIT_OK,
        Err(error) => {
            eprintln!("autobus: run failed: {error}");
            EXIT_ERR
        }
    }
}
