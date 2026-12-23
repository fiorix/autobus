//! Admin CLI subcommands (`token create`, plus cluster/node/shard inspection).

use std::io::{self, Write};
use std::time::{Duration, Instant};

use autobus_core::id::{ClusterId, JoinToken, TokenId};
use autobus_nats::{
    Client, ClientError, TokenCreateRequest, parse_lower_hex, parse_roles, roles_to_strings,
};
use clap::{Args, Subcommand};
use serde::Serialize;

use crate::duration::parse_duration;
use crate::{
    EXIT_AUTH, EXIT_ERR, EXIT_INVALID_ARG, EXIT_OK, EXIT_RETRYABLE, GlobalOpts, build_client_config,
};

/// Arguments for `autobus token`.
#[derive(Args, Debug)]
pub struct TokenArgs {
    #[command(subcommand)]
    command: TokenCommand,
}

#[derive(Subcommand, Debug)]
enum TokenCommand {
    /// Generate a join token locally and register its secret hash in the cluster.
    Create(TokenCreateArgs),
}

/// Arguments for `autobus token create`.
#[derive(Args, Debug)]
pub struct TokenCreateArgs {
    /// Validity duration of the token in registry time (e.g. `1h`).
    #[arg(long, default_value = "1h", value_name = "DUR")]
    pub ttl: String,

    /// Number of nodes this token may admit.
    #[arg(long, default_value_t = 1, value_name = "N")]
    pub uses: u32,

    /// Comma-separated allowed roles (`storage`, `sequencer`).
    #[arg(
        long,
        default_value = "storage,sequencer",
        value_delimiter = ',',
        value_name = "ROLES"
    )]
    pub roles: Vec<String>,
}

#[derive(Serialize)]
struct TokenCreateJsonOutput {
    token: String,
    token_id: String,
    ttl_ms: u64,
    uses: u32,
    roles: Vec<String>,
}

/// Runs `autobus token ...` and returns the process exit code.
pub async fn run_token(global: &GlobalOpts, args: TokenArgs) -> u8 {
    match args.command {
        TokenCommand::Create(create) => run_token_create(global, create).await,
    }
}

async fn run_token_create(global: &GlobalOpts, args: TokenCreateArgs) -> u8 {
    let ttl = match parse_duration(&args.ttl) {
        Ok(d) if !d.is_zero() => d,
        Ok(_) => {
            eprintln!("autobus token create: --ttl must be greater than zero");
            return EXIT_INVALID_ARG;
        }
        Err(err) => {
            eprintln!("autobus token create: invalid --ttl: {err}");
            return EXIT_INVALID_ARG;
        }
    };
    let ttl_ms = u64::try_from(ttl.as_millis()).unwrap_or(u64::MAX);

    if args.uses == 0 {
        eprintln!("autobus token create: --uses must be at least 1");
        return EXIT_INVALID_ARG;
    }

    let roles = match parse_roles(&args.roles) {
        Ok(r) => r,
        Err(msg) => {
            eprintln!("autobus token create: {msg}");
            return EXIT_INVALID_ARG;
        }
    };

    let client_config = match build_client_config(global) {
        Ok(cfg) => cfg,
        Err((code, msg)) => {
            eprintln!("autobus token create: {msg}");
            return code;
        }
    };
    let op_timeout = client_config.request_timeout;

    let mut client = match Client::connect(client_config).await {
        Ok(c) => c,
        Err(err) => return report_client_error("token create", err),
    };

    let Some(cluster_str) = client.cluster_id() else {
        eprintln!("autobus token create: server INFO omitted cluster_id");
        client.close().await;
        return EXIT_ERR;
    };
    let Some(cluster_bytes) = parse_lower_hex::<16>(cluster_str) else {
        eprintln!("autobus token create: invalid server cluster_id {cluster_str:?}");
        client.close().await;
        return EXIT_ERR;
    };
    let cluster = ClusterId(cluster_bytes);

    let mut token_bytes = [0u8; 16];
    let mut secret_bytes = [0u8; 32];
    if let Err(err) =
        getrandom::fill(&mut token_bytes).and_then(|()| getrandom::fill(&mut secret_bytes))
    {
        eprintln!("autobus token create: failed to generate random token: {err}");
        client.close().await;
        return EXIT_ERR;
    }
    let join_token = JoinToken {
        cluster,
        token: TokenId(token_bytes),
        secret: secret_bytes,
    };

    // Only the canonical SHA-256 digest crosses the wire; the plaintext secret
    // stays local and is printed once on stdout.
    let req = TokenCreateRequest::from_join_token(&join_token, ttl_ms, args.uses, roles);

    let start = Instant::now();
    let mut attempt: u32 = 0;
    let resp = loop {
        match client.create_token(&req).await {
            Ok(resp) => break resp,
            Err(ClientError::Server(env))
                if env.error.retryable && start.elapsed() < op_timeout =>
            {
                attempt = attempt.saturating_add(1);
                if global.verbose {
                    eprintln!(
                        "autobus token create: retrying after {} ({})",
                        env.error.code, env.error.description
                    );
                }
                if attempt >= 2 {
                    let _ = client.reconnect().await;
                }
                tokio::time::sleep(Duration::from_millis((50u64 << attempt.min(5)).min(1_000)))
                    .await;
            }
            Err(ClientError::Disconnected(_) | ClientError::Timeout)
                if start.elapsed() < op_timeout =>
            {
                attempt = attempt.saturating_add(1);
                let _ = client.reconnect().await;
                tokio::time::sleep(Duration::from_millis((50u64 << attempt.min(5)).min(1_000)))
                    .await;
            }
            Err(err) => {
                let code = report_client_error("token create", err);
                client.close().await;
                return code;
            }
        }
    };

    client.close().await;

    let mut stdout = io::stdout().lock();
    let write_res = if global.json {
        let out = TokenCreateJsonOutput {
            token: join_token.to_string(),
            token_id: resp.token_id,
            ttl_ms: resp.ttl_ms,
            uses: resp.uses,
            roles: roles_to_strings(roles),
        };
        serde_json::to_writer(&mut stdout, &out)
            .map_err(io::Error::other)
            .and_then(|()| stdout.write_all(b"\n"))
    } else {
        writeln!(stdout, "{join_token}")
    };
    if let Err(err) = write_res.and_then(|()| stdout.flush()) {
        eprintln!("autobus token create: stdout write failed: {err}");
        return EXIT_ERR;
    }
    EXIT_OK
}

fn report_client_error(cmd: &str, err: ClientError) -> u8 {
    match err {
        ClientError::Auth(msg) => {
            eprintln!("autobus {cmd}: {msg}");
            EXIT_AUTH
        }
        ClientError::Config(msg) => {
            eprintln!("autobus {cmd}: {msg}");
            EXIT_INVALID_ARG
        }
        ClientError::Server(env) => {
            eprintln!("autobus {cmd}: {}", env.error.description);
            if env.error.code == 403 {
                EXIT_AUTH
            } else if env.error.code == 400 {
                EXIT_INVALID_ARG
            } else if env.error.retryable {
                EXIT_RETRYABLE
            } else {
                EXIT_ERR
            }
        }
        ClientError::Timeout | ClientError::Disconnected(_) => {
            eprintln!("autobus {cmd}: {err}");
            EXIT_RETRYABLE
        }
        other => {
            eprintln!("autobus {cmd}: {other}");
            EXIT_ERR
        }
    }
}
