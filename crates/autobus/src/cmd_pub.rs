//! Implementation of `autobus pub`.

use std::fs;
use std::io::{self, IsTerminal, Read, Write};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use autobus_core::id::GenerationId;
use autobus_core::ingress::MAX_MSG_ID_BYTES;
use autobus_core::queue::QueueName;
use autobus_nats::{
    AttemptOutcome, Client, ClientConfig, ClientError, ClientPublish, PublishInfoResponse,
    PublishReply, PublishRetryState, RetryAction, RetryPolicy, generate_token,
    validate_user_header,
};
use bytes::Bytes;
use clap::Args;
use serde::Serialize;
use tokio::sync::RwLock;
use tokio::task::JoinSet;

use crate::duration::parse_duration;
use crate::{
    EXIT_AMBIGUOUS, EXIT_AUTH, EXIT_ERR, EXIT_INVALID_ARG, EXIT_OK, EXIT_RETRYABLE, GlobalOpts,
    build_client_config,
};

/// Arguments for `autobus pub`.
#[derive(Args, Debug)]
pub struct PubArgs {
    /// Target queue name.
    pub queue: String,

    /// Single-record payload string.
    #[arg(conflicts_with_all = ["file", "stdin", "lines"])]
    pub data: Option<String>,

    /// Publish the full contents of a file as one record.
    #[arg(long, value_name = "PATH", conflicts_with_all = ["data", "stdin", "lines"])]
    pub file: Option<PathBuf>,

    /// Publish raw stdin up to EOF as one record.
    #[arg(long, conflicts_with_all = ["data", "file", "lines"])]
    pub stdin: bool,

    /// Stream records from stdin delimited by `--delimiter`.
    #[arg(long, conflicts_with_all = ["data", "file", "stdin"])]
    pub lines: bool,

    /// Record delimiter for streaming line mode.
    #[arg(
        long,
        default_value = "\n",
        value_name = "SEP",
        allow_hyphen_values = true
    )]
    pub delimiter: String,

    /// Explicit `Nats-Msg-Id` for single-record mode (rejected in line mode).
    #[arg(long, value_name = "ID")]
    pub id: Option<String>,

    /// Repeatable user header in `K=V` format.
    #[arg(long = "header", value_name = "K=V")]
    pub headers: Vec<String>,

    /// Send `PUB`/`HPUB` without a reply subject and emit no cursor.
    #[arg(long)]
    pub no_ack: bool,

    /// Maximum concurrent in-flight publishes in streaming line mode.
    #[arg(long, default_value_t = 1, value_name = "N")]
    pub concurrency: usize,

    /// Retry deadline for transient refusals and safe ID-bearing retries.
    #[arg(long, default_value = "30s", value_name = "DUR")]
    pub retry_timeout: String,
}

#[derive(Serialize)]
struct PubJsonOutput<'a> {
    stream: &'a str,
    seq: u64,
    cursor: &'a str,
    duplicate: bool,
}

#[derive(Clone)]
struct SharedConditions {
    generation: GenerationId,
    dedup_window_ms: u64,
}

struct SharedClient {
    config: ClientConfig,
    inner: RwLock<Arc<Client>>,
}

impl SharedClient {
    async fn connect(config: ClientConfig) -> Result<Self, ClientError> {
        let client = Client::connect(config.clone()).await?;
        Ok(Self {
            config,
            inner: RwLock::new(Arc::new(client)),
        })
    }

    async fn get(&self) -> Arc<Client> {
        Arc::clone(&*self.inner.read().await)
    }

    async fn reconnect_if_same(&self, failed: &Arc<Client>) -> Result<Arc<Client>, ClientError> {
        let mut guard = self.inner.write().await;
        if !Arc::ptr_eq(&*guard, failed) {
            return Ok(Arc::clone(&*guard));
        }
        let mut cfg = self.config.clone();
        let mut discovered = failed.known_servers();
        if discovered.len() > 1 {
            discovered.rotate_left(1);
        }
        if !discovered.is_empty() {
            cfg.servers = discovered;
        }
        let fresh = Client::connect(cfg).await?;
        let arc = Arc::new(fresh);
        *guard = Arc::clone(&arc);
        Ok(arc)
    }
}

/// Runs `autobus pub` and returns the process exit code.
pub async fn run(global: &GlobalOpts, args: PubArgs) -> u8 {
    let queue = match QueueName::new(&args.queue) {
        Ok(q) => q,
        Err(err) => {
            eprintln!("autobus pub: invalid queue {:?}: {err}", args.queue);
            return EXIT_INVALID_ARG;
        }
    };

    if args.concurrency == 0 {
        eprintln!("autobus pub: --concurrency must be at least 1");
        return EXIT_INVALID_ARG;
    }

    if args.delimiter.is_empty() {
        eprintln!("autobus pub: --delimiter cannot be empty");
        return EXIT_INVALID_ARG;
    }

    let retry_timeout = match parse_duration(&args.retry_timeout) {
        Ok(d) => d,
        Err(err) => {
            eprintln!("autobus pub: invalid --retry-timeout: {err}");
            return EXIT_INVALID_ARG;
        }
    };

    let mut user_headers = Vec::with_capacity(args.headers.len());
    for raw in &args.headers {
        let Some((k, v)) = raw.split_once('=') else {
            eprintln!("autobus pub: invalid --header {raw:?}: expected K=V");
            return EXIT_INVALID_ARG;
        };
        if let Err(err) = validate_user_header(k, v) {
            eprintln!("autobus pub: invalid header {k:?}: {err:?}");
            return EXIT_INVALID_ARG;
        }
        user_headers.push((k.to_owned(), v.to_owned()));
    }

    let stdin_is_tty = io::stdin().is_terminal();
    let streaming =
        args.lines || (args.data.is_none() && args.file.is_none() && !args.stdin && !stdin_is_tty);

    if !streaming && args.data.is_none() && args.file.is_none() && !args.stdin {
        eprintln!("autobus pub: provide DATA, --file, --stdin or --lines");
        return EXIT_INVALID_ARG;
    }

    if streaming && args.id.is_some() {
        eprintln!("autobus pub: --id is not allowed in streaming line mode");
        return EXIT_INVALID_ARG;
    }

    if let Some(ref id) = args.id
        && (id.is_empty() || id.len() > MAX_MSG_ID_BYTES)
    {
        eprintln!("autobus pub: --id must be 1..={MAX_MSG_ID_BYTES} bytes");
        return EXIT_INVALID_ARG;
    }

    let client_config = match build_client_config(global) {
        Ok(cfg) => cfg,
        Err((code, msg)) => {
            eprintln!("autobus pub: {msg}");
            return code;
        }
    };

    let shared_client = match SharedClient::connect(client_config).await {
        Ok(c) => Arc::new(c),
        Err(err) => return report_connect_error("pub", err),
    };

    if streaming {
        run_streaming(
            shared_client,
            queue,
            user_headers,
            args.delimiter.into_bytes(),
            args.no_ack,
            args.concurrency,
            retry_timeout,
            global.json,
        )
        .await
    } else {
        let payload = if let Some(data) = args.data {
            Bytes::from(data.into_bytes())
        } else if let Some(path) = args.file {
            match fs::read(&path) {
                Ok(bytes) => Bytes::from(bytes),
                Err(err) => {
                    eprintln!("autobus pub: failed to read {}: {err}", path.display());
                    return EXIT_ERR;
                }
            }
        } else {
            let mut buf = Vec::new();
            if let Err(err) = io::stdin().read_to_end(&mut buf) {
                eprintln!("autobus pub: failed to read stdin: {err}");
                return EXIT_ERR;
            }
            Bytes::from(buf)
        };

        run_single(
            shared_client,
            queue,
            payload,
            args.id,
            user_headers,
            args.no_ack,
            retry_timeout,
            global.json,
        )
        .await
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_single(
    shared_client: Arc<SharedClient>,
    queue: QueueName,
    payload: Bytes,
    msg_id: Option<String>,
    user_headers: Vec<(String, String)>,
    no_ack: bool,
    retry_timeout: Duration,
    json_out: bool,
) -> u8 {
    if no_ack {
        let client = shared_client.get().await;
        let req = ClientPublish {
            queue,
            msg_id,
            expected_generation: None,
            min_dedup_ms: None,
            headers: user_headers,
            payload,
        };
        if let Err(err) = client.publish_no_ack(&req).await {
            eprintln!("autobus pub: {err}");
            return EXIT_ERR;
        }
        if let Err(err) = client.flush().await {
            eprintln!("autobus pub: {err}");
            return EXIT_ERR;
        }
        return EXIT_OK;
    }

    let conditions = if msg_id.is_some() {
        match fetch_pub_info_with_retry(&shared_client, &queue, retry_timeout).await {
            Ok(cond) => Some(Arc::new(RwLock::new(cond))),
            Err(code) => return code,
        }
    } else {
        None
    };

    match publish_one_with_retry(
        &shared_client,
        &queue,
        payload,
        msg_id,
        &user_headers,
        conditions.as_ref(),
        retry_timeout,
        false,
    )
    .await
    {
        Ok(reply) => {
            if let Err(err) = emit_publish_reply(&reply, json_out) {
                eprintln!("autobus pub: stdout write failed: {err}");
                return EXIT_ERR;
            }
            EXIT_OK
        }
        Err(code) => code,
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_streaming(
    shared_client: Arc<SharedClient>,
    queue: QueueName,
    user_headers: Vec<(String, String)>,
    delimiter: Vec<u8>,
    no_ack: bool,
    concurrency: usize,
    retry_timeout: Duration,
    json_out: bool,
) -> u8 {
    let mut raw_input = Vec::new();
    if let Err(err) = io::stdin().read_to_end(&mut raw_input) {
        eprintln!("autobus pub: failed to read stdin: {err}");
        return EXIT_ERR;
    }
    let records = split_records(&raw_input, &delimiter);
    if records.is_empty() {
        return EXIT_OK;
    }

    if no_ack {
        let client = shared_client.get().await;
        for rec in records {
            let req = ClientPublish {
                queue: queue.clone(),
                msg_id: None,
                expected_generation: None,
                min_dedup_ms: None,
                headers: user_headers.clone(),
                payload: Bytes::from(rec),
            };
            if let Err(err) = client.publish_no_ack(&req).await {
                eprintln!("autobus pub: {err}");
                return EXIT_ERR;
            }
        }
        if let Err(err) = client.flush().await {
            eprintln!("autobus pub: {err}");
            return EXIT_ERR;
        }
        return EXIT_OK;
    }

    let initial_cond = match fetch_pub_info_with_retry(&shared_client, &queue, retry_timeout).await
    {
        Ok(cond) => Arc::new(RwLock::new(cond)),
        Err(code) => return code,
    };

    if concurrency == 1 {
        for rec in records {
            let msg_id = match generate_token() {
                Ok(id) => id,
                Err(err) => {
                    eprintln!("autobus pub: {err}");
                    return EXIT_ERR;
                }
            };
            match publish_one_with_retry(
                &shared_client,
                &queue,
                Bytes::from(rec),
                Some(msg_id),
                &user_headers,
                Some(&initial_cond),
                retry_timeout,
                true,
            )
            .await
            {
                Ok(reply) => {
                    if let Err(err) = emit_publish_reply(&reply, json_out) {
                        eprintln!("autobus pub: stdout write failed: {err}");
                        return EXIT_ERR;
                    }
                }
                Err(code) => return code,
            }
        }
        return EXIT_OK;
    }

    let mut inflight: JoinSet<Result<PublishReply, u8>> = JoinSet::new();
    let mut iter = records.into_iter();
    let mut exit_code = EXIT_OK;

    loop {
        while inflight.len() < concurrency {
            let Some(rec) = iter.next() else {
                break;
            };
            let msg_id = match generate_token() {
                Ok(id) => id,
                Err(err) => {
                    eprintln!("autobus pub: {err}");
                    exit_code = EXIT_ERR;
                    break;
                }
            };
            let sc = Arc::clone(&shared_client);
            let q = queue.clone();
            let hdrs = user_headers.clone();
            let cond = Arc::clone(&initial_cond);
            inflight.spawn(async move {
                publish_one_with_retry(
                    &sc,
                    &q,
                    Bytes::from(rec),
                    Some(msg_id),
                    &hdrs,
                    Some(&cond),
                    retry_timeout,
                    true,
                )
                .await
            });
        }

        if exit_code != EXIT_OK {
            inflight.abort_all();
            while inflight.join_next().await.is_some() {}
            return exit_code;
        }

        let Some(joined) = inflight.join_next().await else {
            break;
        };
        match joined {
            Ok(Ok(reply)) => {
                if let Err(err) = emit_publish_reply(&reply, json_out) {
                    eprintln!("autobus pub: stdout write failed: {err}");
                    inflight.abort_all();
                    while inflight.join_next().await.is_some() {}
                    return EXIT_ERR;
                }
            }
            Ok(Err(code)) => {
                inflight.abort_all();
                while inflight.join_next().await.is_some() {}
                return code;
            }
            Err(err) => {
                eprintln!("autobus pub: worker panicked: {err}");
                inflight.abort_all();
                while inflight.join_next().await.is_some() {}
                return EXIT_ERR;
            }
        }
    }

    EXIT_OK
}

async fn fetch_pub_info_with_retry(
    shared_client: &Arc<SharedClient>,
    queue: &QueueName,
    retry_timeout: Duration,
) -> Result<SharedConditions, u8> {
    let start = Instant::now();
    let mut attempt: u32 = 0;

    loop {
        let client = shared_client.get().await;
        match client.publish_info(queue).await {
            Ok(info) => return parse_pub_info(info),
            Err(ClientError::Auth(msg)) => {
                eprintln!("autobus pub: {msg}");
                return Err(EXIT_AUTH);
            }
            Err(ClientError::Server(env)) => {
                if env.error.code == 403 {
                    eprintln!("autobus pub: {}", env.error.description);
                    return Err(EXIT_AUTH);
                }
                if env.error.code == 400 {
                    eprintln!("autobus pub: {}", env.error.description);
                    return Err(EXIT_INVALID_ARG);
                }
                if !env.error.retryable {
                    eprintln!("autobus pub: {}", env.error.description);
                    return Err(EXIT_ERR);
                }
                if start.elapsed() >= retry_timeout {
                    eprintln!(
                        "autobus pub: timed out fetching pub info: {}",
                        env.error.description
                    );
                    return Err(EXIT_RETRYABLE);
                }
            }
            Err(ClientError::Disconnected(msg)) => {
                if start.elapsed() >= retry_timeout {
                    eprintln!("autobus pub: disconnected fetching pub info: {msg}");
                    return Err(EXIT_RETRYABLE);
                }
                if let Err(err) = shared_client.reconnect_if_same(&client).await {
                    if matches!(err, ClientError::Auth(_)) {
                        eprintln!("autobus pub: {err}");
                        return Err(EXIT_AUTH);
                    }
                    if start.elapsed() >= retry_timeout {
                        eprintln!("autobus pub: reconnect failed: {err}");
                        return Err(EXIT_RETRYABLE);
                    }
                }
            }
            Err(ClientError::Timeout) => {
                if start.elapsed() >= retry_timeout {
                    eprintln!("autobus pub: timed out fetching pub info");
                    return Err(EXIT_RETRYABLE);
                }
            }
            Err(err) => {
                eprintln!("autobus pub: {err}");
                return Err(EXIT_ERR);
            }
        }
        attempt = attempt.saturating_add(1);
        let delay = backoff_ms(attempt);
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
}

fn parse_pub_info(info: PublishInfoResponse) -> Result<SharedConditions, u8> {
    let generation: GenerationId = info.generation.parse().map_err(|_| {
        eprintln!(
            "autobus pub: server returned invalid generation {:?}",
            info.generation
        );
        EXIT_ERR
    })?;
    Ok(SharedConditions {
        generation,
        dedup_window_ms: info.dedup_window_ms,
    })
}

#[allow(clippy::too_many_arguments)]
async fn publish_one_with_retry(
    shared_client: &Arc<SharedClient>,
    queue: &QueueName,
    payload: Bytes,
    msg_id: Option<String>,
    user_headers: &[(String, String)],
    shared_conditions: Option<&Arc<RwLock<SharedConditions>>>,
    retry_timeout: Duration,
    allow_dedup_refresh: bool,
) -> Result<PublishReply, u8> {
    let mut cond = match shared_conditions {
        Some(lock) => Some(lock.read().await.clone()),
        None => None,
    };

    let policy = RetryPolicy::new(
        u64::try_from(retry_timeout.as_millis()).unwrap_or(u64::MAX),
        cond.as_ref().map(|c| c.dedup_window_ms),
        msg_id.is_some(),
        allow_dedup_refresh,
    );
    let mut retry_state = PublishRetryState::new(policy);
    let start = Instant::now();

    loop {
        let client = shared_client.get().await;
        let req = ClientPublish {
            queue: queue.clone(),
            msg_id: msg_id.clone(),
            expected_generation: cond.as_ref().map(|c| c.generation),
            min_dedup_ms: cond.as_ref().map(|c| c.dedup_window_ms),
            headers: user_headers.to_vec(),
            payload: payload.clone(),
        };

        let (outcome, need_reconnect, err_desc) = match client.publish(&req).await {
            Ok(reply) => return Ok(reply),
            Err(ClientError::Server(env)) => {
                let desc = format!(
                    "{} ({}): {}",
                    env.error.code, env.error.reason, env.error.description
                );
                (AttemptOutcome::ServerError(env), false, desc)
            }
            Err(ClientError::Disconnected(msg)) => (AttemptOutcome::TransportUncertain, true, msg),
            Err(ClientError::Timeout) => (
                AttemptOutcome::TransportUncertain,
                false,
                "request timed out".into(),
            ),
            Err(ClientError::Auth(msg)) => {
                eprintln!("autobus pub: {msg}");
                return Err(EXIT_AUTH);
            }
            Err(err) => {
                eprintln!("autobus pub: {err}");
                return Err(EXIT_ERR);
            }
        };

        let elapsed_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        let action = retry_state.on_failure(&outcome, elapsed_ms, random_permille());

        match action {
            RetryAction::RetryAfterMs(delay_ms) => {
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                if need_reconnect
                    && let Err(err) = shared_client.reconnect_if_same(&client).await
                    && matches!(err, ClientError::Auth(_))
                {
                    eprintln!("autobus pub: {err}");
                    return Err(EXIT_AUTH);
                }
            }
            RetryAction::RefreshPubInfoAndRetry => {
                let remaining = retry_timeout.saturating_sub(start.elapsed());
                let refreshed = fetch_pub_info_with_retry(shared_client, queue, remaining).await?;
                if let Some(lock) = shared_conditions {
                    *lock.write().await = refreshed.clone();
                }
                retry_state.update_min_dedup_ms(refreshed.dedup_window_ms);
                cond = Some(refreshed);
            }
            RetryAction::Ambiguous => {
                match &msg_id {
                    Some(id) => {
                        eprintln!("autobus pub: ambiguous outcome for Nats-Msg-Id={id}: {err_desc}")
                    }
                    None => eprintln!("autobus pub: ambiguous outcome: {err_desc}"),
                }
                return Err(EXIT_AMBIGUOUS);
            }
            RetryAction::ExhaustedTransient => {
                eprintln!("autobus pub: retryable error exhausted retry timeout: {err_desc}");
                return Err(EXIT_RETRYABLE);
            }
            RetryAction::PermissionDenied => {
                eprintln!("autobus pub: permission denied: {err_desc}");
                return Err(EXIT_AUTH);
            }
            RetryAction::InvalidRequest => {
                eprintln!("autobus pub: invalid request: {err_desc}");
                return Err(EXIT_INVALID_ARG);
            }
            RetryAction::Terminal => {
                eprintln!("autobus pub: {err_desc}");
                return Err(EXIT_ERR);
            }
        }
    }
}

fn emit_publish_reply(reply: &PublishReply, json_out: bool) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    if json_out {
        let out = PubJsonOutput {
            stream: &reply.stream,
            seq: reply.seq,
            cursor: &reply.cursor,
            duplicate: reply.duplicate,
        };
        serde_json::to_writer(&mut stdout, &out)?;
        stdout.write_all(b"\n")?;
    } else {
        writeln!(stdout, "{}", reply.cursor)?;
    }
    stdout.flush()
}

fn split_records(input: &[u8], delimiter: &[u8]) -> Vec<Vec<u8>> {
    if input.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut start = 0usize;
    let dlen = delimiter.len();

    while start <= input.len() {
        if let Some(rel) = input[start..].windows(dlen).position(|w| w == delimiter) {
            out.push(input[start..start + rel].to_vec());
            start += rel + dlen;
            if start == input.len() {
                break;
            }
        } else {
            out.push(input[start..].to_vec());
            break;
        }
    }
    out
}

fn backoff_ms(attempt: u32) -> u64 {
    let shift = attempt.saturating_sub(1).min(8);
    (50u64.saturating_mul(1u64 << shift)).min(1_000)
}

fn random_permille() -> u64 {
    let mut bytes = [0u8; 2];
    if getrandom::fill(&mut bytes).is_err() {
        return 500;
    }
    u64::from(u16::from_le_bytes(bytes)) % 1001
}

fn report_connect_error(cmd: &str, err: ClientError) -> u8 {
    eprintln!("autobus {cmd}: {err}");
    match err {
        ClientError::Auth(_) => EXIT_AUTH,
        ClientError::Config(_) => EXIT_INVALID_ARG,
        ClientError::Timeout | ClientError::Disconnected(_) => EXIT_RETRYABLE,
        _ => EXIT_ERR,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn splits_streaming_records_by_single_and_multi_byte_delimiters() {
        assert_eq!(
            split_records(b"a\nb\nc\n", b"\n"),
            vec![b"a".to_vec(), b"b".to_vec(), b"c".to_vec()]
        );
        assert_eq!(
            split_records(b"a\nb", b"\n"),
            vec![b"a".to_vec(), b"b".to_vec()]
        );
        assert_eq!(
            split_records(b"one--two--", b"--"),
            vec![b"one".to_vec(), b"two".to_vec()]
        );
        assert!(split_records(b"", b"\n").is_empty());
    }
}
