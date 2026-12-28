//! Implementation of `autobus pub`.

use std::fs;
use std::io::{self, IsTerminal, Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use autobus_core::id::GenerationId;
use autobus_core::ingress::MAX_MSG_ID_BYTES;
use autobus_core::queue::QueueName;
use autobus_nats::{
    AttemptOutcome, Client, ClientConfig, ClientError, ClientPublish, PublishInfoResponse,
    PublishReply, PublishRetryState, RetryAction, RetryPolicy, encode_publish_headers,
    generate_token, validate_user_header,
};
use bytes::Bytes;
use clap::Args;
use serde::Serialize;
use tokio::sync::{Mutex as AsyncMutex, RwLock, mpsc};
use tokio::task::JoinSet;
use tokio::time::Instant as TokioInstant;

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
    max_payload: u32,
}

struct SharedClient {
    config: ClientConfig,
    current: StdMutex<Arc<Client>>,
    reconnect_lock: AsyncMutex<()>,
}

impl SharedClient {
    async fn connect_with_503_retry(
        config: ClientConfig,
        retry_timeout: Duration,
        verbose: bool,
    ) -> Result<(Self, Duration), ClientError> {
        let mut retry_start: Option<Instant> = None;
        let mut deadline: Option<TokioInstant> = None;
        let mut attempt: u32 = 0;
        let mut last_503: Option<String> = None;

        loop {
            match Client::connect_with_deadline(config.clone(), deadline).await {
                Ok(client) => {
                    let retry_spent = retry_start.map_or(Duration::ZERO, |t| t.elapsed());
                    return Ok((
                        Self {
                            config,
                            current: StdMutex::new(Arc::new(client)),
                            reconnect_lock: AsyncMutex::new(()),
                        },
                        retry_spent,
                    ));
                }
                Err(ClientError::ServiceUnavailable(msg)) => {
                    last_503 = Some(msg.clone());
                    let start = *retry_start.get_or_insert_with(Instant::now);
                    if deadline.is_none() && !retry_timeout.is_zero() {
                        deadline = Some(TokioInstant::now() + retry_timeout);
                    }
                    let rem = retry_timeout.saturating_sub(start.elapsed());
                    if rem.is_zero() {
                        return Err(ClientError::ServiceUnavailable(msg));
                    }
                    attempt = attempt.saturating_add(1);
                    let base = backoff_ms(attempt, start.elapsed());
                    let jittered = (base.saturating_mul(500 + random_permille() / 2) / 1000).max(1);
                    let sleep_dur = Duration::from_millis(jittered).min(rem);
                    if verbose {
                        eprintln!(
                            "autobus pub: server not ready ({msg}), retrying connect in {}ms",
                            sleep_dur.as_millis()
                        );
                    }
                    tokio::time::sleep(sleep_dur).await;
                    if start.elapsed() >= retry_timeout {
                        return Err(ClientError::ServiceUnavailable(msg));
                    }
                }
                Err(ClientError::Timeout) => {
                    if let Some(msg) = last_503 {
                        return Err(ClientError::ServiceUnavailable(msg));
                    }
                    return Err(ClientError::Timeout);
                }
                Err(err) => return Err(err),
            }
        }
    }

    fn get(&self) -> Arc<Client> {
        Arc::clone(&self.current.lock().expect("client lock poisoned"))
    }

    fn request_timeout(&self) -> Duration {
        self.config.request_timeout
    }

    async fn reconnect_if_same(
        &self,
        failed: &Arc<Client>,
        deadline: Option<TokioInstant>,
    ) -> Result<Arc<Client>, ClientError> {
        // Bound waiting on another task's reconnect by our own remaining budget.
        let _gate = if let Some(dl) = deadline {
            let rem = dl.saturating_duration_since(TokioInstant::now());
            if rem.is_zero() {
                return Err(ClientError::Timeout);
            }
            tokio::time::timeout(rem, self.reconnect_lock.lock())
                .await
                .map_err(|_| ClientError::Timeout)?
        } else {
            self.reconnect_lock.lock().await
        };

        {
            let cur = self.current.lock().expect("client lock poisoned");
            if !Arc::ptr_eq(&*cur, failed) {
                return Ok(Arc::clone(&*cur));
            }
        }

        let mut cfg = self.config.clone();
        let mut discovered = failed.known_servers();
        if discovered.len() > 1 {
            discovered.rotate_left(1);
        }
        if !discovered.is_empty() {
            cfg.servers = discovered;
        }
        let fresh = Client::connect_with_deadline(cfg, deadline).await?;
        let arc = Arc::new(fresh);
        *self.current.lock().expect("client lock poisoned") = Arc::clone(&arc);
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

    let (shared_client, connect_retry_spent) =
        match SharedClient::connect_with_503_retry(client_config, retry_timeout, global.verbose)
            .await
        {
            Ok((c, spent)) => (Arc::new(c), spent),
            Err(err) => return report_connect_error("pub", err),
        };
    let remaining_single_timeout = retry_timeout.saturating_sub(connect_retry_spent);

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
            global.verbose,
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
            remaining_single_timeout,
            global.json,
            global.verbose,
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
    verbose: bool,
) -> u8 {
    if no_ack {
        let client = shared_client.get();
        if let Err(code) = check_payload_size(
            msg_id.as_deref(),
            None,
            None,
            &user_headers,
            payload.len(),
            client.max_payload(),
        ) {
            return code;
        }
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
        match fetch_pub_info_with_retry(&shared_client, &queue, retry_timeout, verbose).await {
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
        verbose,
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
    verbose: bool,
) -> u8 {
    let channel_cap = (concurrency * 2).max(4);
    let mut records_rx = spawn_stdin_record_reader(delimiter, channel_cap);

    if no_ack {
        let client = shared_client.get();
        let max_payload = client.max_payload();
        while let Some(item) = records_rx.recv().await {
            let rec = match item {
                Ok(bytes) => bytes,
                Err(err) => {
                    eprintln!("autobus pub: failed to read stdin: {err}");
                    return EXIT_ERR;
                }
            };
            if let Err(code) =
                check_payload_size(None, None, None, &user_headers, rec.len(), max_payload)
            {
                return code;
            }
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

    let initial_cond =
        match fetch_pub_info_with_retry(&shared_client, &queue, retry_timeout, verbose).await {
            Ok(cond) => Arc::new(RwLock::new(cond)),
            Err(code) => return code,
        };

    if concurrency == 1 {
        while let Some(item) = records_rx.recv().await {
            let rec = match item {
                Ok(bytes) => bytes,
                Err(err) => {
                    eprintln!("autobus pub: failed to read stdin: {err}");
                    return EXIT_ERR;
                }
            };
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
                verbose,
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
    let mut stop_feeding = false;
    let mut worst_exit = EXIT_OK;

    loop {
        while !stop_feeding && inflight.len() < concurrency {
            let next_item = if inflight.is_empty() {
                records_rx.recv().await
            } else {
                tokio::select! {
                    biased;
                    Some(joined) = inflight.join_next() => {
                        handle_stream_completion(joined, json_out, &mut stop_feeding, &mut worst_exit);
                        continue;
                    }
                    item = records_rx.recv() => item,
                }
            };
            let Some(item) = next_item else {
                stop_feeding = true;
                break;
            };
            let rec = match item {
                Ok(bytes) => bytes,
                Err(err) => {
                    eprintln!("autobus pub: failed to read stdin: {err}");
                    stop_feeding = true;
                    worst_exit = merge_exit_severity(worst_exit, EXIT_ERR);
                    break;
                }
            };
            let msg_id = match generate_token() {
                Ok(id) => id,
                Err(err) => {
                    eprintln!("autobus pub: {err}");
                    stop_feeding = true;
                    worst_exit = merge_exit_severity(worst_exit, EXIT_ERR);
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
                    verbose,
                )
                .await
            });
        }

        // Wait for one in-flight task to finish (or drain all remaining tasks
        // once we stopped feeding so no completed ack or ambiguous ID is lost).
        let Some(joined) = inflight.join_next().await else {
            break;
        };
        handle_stream_completion(joined, json_out, &mut stop_feeding, &mut worst_exit);
    }

    worst_exit
}

fn handle_stream_completion(
    joined: Result<Result<PublishReply, u8>, tokio::task::JoinError>,
    json_out: bool,
    stop_feeding: &mut bool,
    worst_exit: &mut u8,
) {
    match joined {
        Ok(Ok(reply)) => {
            if let Err(err) = emit_publish_reply(&reply, json_out) {
                eprintln!("autobus pub: stdout write failed: {err}");
                *stop_feeding = true;
                *worst_exit = merge_exit_severity(*worst_exit, EXIT_ERR);
            }
        }
        Ok(Err(code)) => {
            *stop_feeding = true;
            *worst_exit = merge_exit_severity(*worst_exit, code);
        }
        Err(err) => {
            eprintln!("autobus pub: worker panicked: {err}");
            *stop_feeding = true;
            *worst_exit = merge_exit_severity(*worst_exit, EXIT_ERR);
        }
    }
}

fn merge_exit_severity(a: u8, b: u8) -> u8 {
    let rank = |code: u8| match code {
        EXIT_OK => 0,
        EXIT_ERR => 1,
        EXIT_INVALID_ARG => 2,
        EXIT_RETRYABLE => 3,
        EXIT_AUTH => 4,
        EXIT_AMBIGUOUS => 5,
        _ => 1,
    };
    if rank(b) > rank(a) { b } else { a }
}

/// Spawns a blocking thread that reads stdin incrementally and emits each
/// record immediately upon seeing `delimiter`, without waiting for EOF.
fn spawn_stdin_record_reader(
    delimiter: Vec<u8>,
    capacity: usize,
) -> mpsc::Receiver<io::Result<Vec<u8>>> {
    let (tx, rx) = mpsc::channel(capacity);
    std::thread::spawn(move || {
        let mut stdin = io::stdin().lock();
        let mut pending = Vec::new();
        let mut chunk = [0u8; 8192];
        let dlen = delimiter.len();
        let mut search_from = 0usize;

        loop {
            match stdin.read(&mut chunk) {
                Ok(0) => {
                    if !pending.is_empty() {
                        let _ = tx.blocking_send(Ok(std::mem::take(&mut pending)));
                    }
                    break;
                }
                Ok(n) => {
                    pending.extend_from_slice(&chunk[..n]);
                    while pending.len().saturating_sub(search_from) >= dlen {
                        if let Some(rel) = pending[search_from..]
                            .windows(dlen)
                            .position(|w| w == delimiter.as_slice())
                        {
                            let split_at = search_from + rel;
                            let rec = pending[..split_at].to_vec();
                            pending.drain(..split_at + dlen);
                            search_from = 0;
                            if tx.blocking_send(Ok(rec)).is_err() {
                                return;
                            }
                        } else {
                            search_from = pending.len().saturating_sub(dlen.saturating_sub(1));
                            break;
                        }
                    }
                }
                Err(err) => {
                    let _ = tx.blocking_send(Err(err));
                    break;
                }
            }
        }
    });
    rx
}

async fn fetch_pub_info_with_retry(
    shared_client: &Arc<SharedClient>,
    queue: &QueueName,
    retry_timeout: Duration,
    verbose: bool,
) -> Result<SharedConditions, u8> {
    let start = Instant::now();
    let deadline = TokioInstant::now() + retry_timeout;
    let mut attempt: u32 = 0;
    let mut consecutive_503: u32 = 0;
    let mut last_server_desc: Option<String> = None;

    loop {
        let client = shared_client.get();
        let mut need_reconnect = false;
        let mut shard_warming = false;
        let failure_msg = match client.publish_info(queue).await {
            Ok(info) => {
                if verbose {
                    eprintln!(
                        "autobus pub: PUB.INFO shard={} gen={} dedup_ms={} max_payload={} ({}ms)",
                        info.shard,
                        info.generation,
                        info.dedup_window_ms,
                        info.max_payload,
                        start.elapsed().as_millis()
                    );
                }
                return parse_pub_info(info);
            }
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
                if autobus_nats::is_shard_warming_reason(&env.error.reason) {
                    consecutive_503 = 0;
                    shard_warming = true;
                } else {
                    consecutive_503 += 1;
                    if consecutive_503 >= 2 {
                        need_reconnect = true;
                    }
                }
                let desc = format!(
                    "{} ({}): {}",
                    env.error.code, env.error.reason, env.error.description
                );
                let desc = last_server_desc.insert(desc);
                format!("timed out fetching pub info: {desc}")
            }
            Err(ClientError::Disconnected(msg)) => {
                need_reconnect = true;
                if let Some(ref last) = last_server_desc {
                    format!("disconnected fetching pub info ({msg}); last response: {last}")
                } else {
                    format!("disconnected fetching pub info: {msg}")
                }
            }
            Err(ClientError::Timeout) => {
                need_reconnect = true;
                if let Some(ref last) = last_server_desc {
                    format!("timed out fetching pub info; last response: {last}")
                } else {
                    "timed out fetching pub info".to_owned()
                }
            }
            Err(err) => {
                eprintln!("autobus pub: {err}");
                return Err(EXIT_ERR);
            }
        };

        if start.elapsed() >= retry_timeout {
            eprintln!("autobus pub: {failure_msg}");
            return Err(EXIT_RETRYABLE);
        }

        attempt = attempt.saturating_add(1);
        let elapsed = start.elapsed();
        let exp = if shard_warming {
            backoff_ms(attempt, elapsed).min(autobus_nats::FAST_READY_MAX_BACKOFF_MS)
        } else {
            backoff_ms(attempt, elapsed)
        };
        let half = exp / 2;
        let remaining =
            u64::try_from(retry_timeout.saturating_sub(elapsed).as_millis()).unwrap_or(u64::MAX);
        let delay = (half + ((exp - half) * random_permille()) / 1000).min(remaining);
        if verbose {
            eprintln!(
                "autobus pub: retrying PUB.INFO in {delay}ms (elapsed={}ms reconnect={need_reconnect})",
                start.elapsed().as_millis()
            );
        }
        tokio::time::sleep(Duration::from_millis(delay)).await;
        if need_reconnect && start.elapsed() >= retry_timeout {
            eprintln!("autobus pub: {failure_msg}");
            return Err(EXIT_RETRYABLE);
        }
        if need_reconnect {
            consecutive_503 = 0;
            if let Err(err) = shared_client
                .reconnect_if_same(&client, Some(deadline))
                .await
            {
                if matches!(err, ClientError::Auth(_)) {
                    eprintln!("autobus pub: {err}");
                    return Err(EXIT_AUTH);
                }
                if start.elapsed() >= retry_timeout {
                    if let Some(ref last) = last_server_desc {
                        eprintln!("autobus pub: reconnect failed ({err}); last response: {last}");
                    } else {
                        eprintln!("autobus pub: reconnect failed: {err}");
                    }
                    return Err(EXIT_RETRYABLE);
                }
            }
        }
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
        max_payload: info.max_payload,
    })
}

fn check_payload_size(
    msg_id: Option<&str>,
    expected_generation: Option<GenerationId>,
    min_dedup_ms: Option<u64>,
    user_headers: &[(String, String)],
    payload_len: usize,
    max_payload: u32,
) -> Result<(), u8> {
    let hdr_len =
        encode_publish_headers(msg_id, expected_generation, min_dedup_ms, user_headers).len();
    let total = hdr_len.saturating_add(payload_len);
    if total > max_payload as usize {
        eprintln!(
            "autobus pub: message size ({total} bytes including headers) exceeds server max_payload ({max_payload} bytes)"
        );
        return Err(EXIT_INVALID_ARG);
    }
    Ok(())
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
    verbose: bool,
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
    let mut consecutive_503: u32 = 0;
    let mut last_err_desc: Option<String> = None;

    loop {
        // Re-check safe window right before every resend (after sleep, lock
        // wait and reconnect) so a slow reconnect can never send a duplicate
        // past the deduplication window.
        let elapsed_before_send = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        if let Err(stop_action) = retry_state.check_before_resend(elapsed_before_send) {
            let desc = last_err_desc
                .as_deref()
                .unwrap_or("retry window elapsed during reconnect/backoff");
            return Err(report_stop_action(stop_action, msg_id.as_deref(), desc));
        }

        let client = shared_client.get();
        let effective_max = cond.as_ref().map_or(client.max_payload(), |c| {
            client.max_payload().min(c.max_payload)
        });
        check_payload_size(
            msg_id.as_deref(),
            cond.as_ref().map(|c| c.generation),
            cond.as_ref().map(|c| c.dedup_window_ms),
            user_headers,
            payload.len(),
            effective_max,
        )?;

        let req = ClientPublish {
            queue: queue.clone(),
            msg_id: msg_id.clone(),
            expected_generation: cond.as_ref().map(|c| c.generation),
            min_dedup_ms: cond.as_ref().map(|c| c.dedup_window_ms),
            headers: user_headers.to_vec(),
            payload: payload.clone(),
        };

        let call_timeout = if retry_state.is_uncertain() {
            let rem_ms = retry_state.remaining_budget_ms(elapsed_before_send);
            if rem_ms == 0 {
                let desc = last_err_desc
                    .as_deref()
                    .unwrap_or("deduplication safe window exhausted before resend");
                return Err(report_stop_action(
                    RetryAction::Ambiguous,
                    msg_id.as_deref(),
                    desc,
                ));
            }
            shared_client
                .request_timeout()
                .min(Duration::from_millis(rem_ms))
        } else {
            shared_client.request_timeout()
        };

        let (outcome, need_reconnect, err_desc) =
            match client.publish_with_timeout(&req, call_timeout).await {
                Ok(reply) => {
                    if verbose {
                        eprintln!(
                            "autobus pub: ack cursor={} dup={} ({}ms)",
                            reply.cursor,
                            reply.duplicate,
                            start.elapsed().as_millis()
                        );
                    }
                    return Ok(reply);
                }
                Err(ClientError::Server(env)) => {
                    let desc = format!(
                        "{} ({}): {}",
                        env.error.code, env.error.reason, env.error.description
                    );
                    let rotate = if env.error.retryable {
                        if autobus_nats::is_shard_warming_reason(&env.error.reason) {
                            consecutive_503 = 0;
                            false
                        } else {
                            consecutive_503 += 1;
                            consecutive_503 >= 2
                        }
                    } else {
                        consecutive_503 = 0;
                        false
                    };
                    (AttemptOutcome::ServerError(env), rotate, desc)
                }
                Err(ClientError::ServerErr(msg)) => {
                    if retry_state.is_uncertain() {
                        return Err(report_stop_action(
                            RetryAction::Ambiguous,
                            msg_id.as_deref(),
                            &msg,
                        ));
                    }
                    eprintln!("autobus pub: server rejected request: {msg}");
                    if msg.contains("Maximum Payload") || msg.contains("Invalid Subject") {
                        return Err(EXIT_INVALID_ARG);
                    }
                    return Err(EXIT_ERR);
                }
                Err(ClientError::Disconnected(msg)) => {
                    consecutive_503 = 0;
                    (AttemptOutcome::TransportUncertain, true, msg)
                }
                Err(ClientError::Timeout) => {
                    consecutive_503 = 0;
                    (
                        AttemptOutcome::TransportUncertain,
                        true,
                        "request timed out".into(),
                    )
                }
                Err(ClientError::Protocol(msg)) => {
                    // An unparseable reply after sending leaves acceptance unknown.
                    consecutive_503 = 0;
                    (AttemptOutcome::TransportUncertain, true, msg)
                }
                Err(ClientError::Auth(msg)) => {
                    eprintln!("autobus pub: {msg}");
                    return Err(EXIT_AUTH);
                }
                Err(err) => {
                    eprintln!("autobus pub: {err}");
                    return Err(EXIT_ERR);
                }
            };

        let err_desc = last_err_desc.insert(err_desc);
        let elapsed_ms = u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
        let action = retry_state.on_failure(&outcome, elapsed_ms, random_permille());

        match action {
            RetryAction::RetryAfterMs(delay_ms) => {
                if verbose {
                    eprintln!(
                        "autobus pub: retry in {delay_ms}ms after {err_desc} (elapsed={elapsed_ms}ms uncertain={} reconnect={need_reconnect})",
                        retry_state.is_uncertain()
                    );
                }
                if delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(delay_ms)).await;
                }
                if need_reconnect {
                    consecutive_503 = 0;
                    let after_sleep_ms =
                        u64::try_from(start.elapsed().as_millis()).unwrap_or(u64::MAX);
                    let rem_ms = retry_state.remaining_budget_ms(after_sleep_ms);
                    if rem_ms == 0 {
                        let stop = if retry_state.is_uncertain() {
                            RetryAction::Ambiguous
                        } else {
                            RetryAction::ExhaustedTransient
                        };
                        return Err(report_stop_action(stop, msg_id.as_deref(), err_desc));
                    }
                    let reconnect_deadline = TokioInstant::now() + Duration::from_millis(rem_ms);
                    if let Err(err) = shared_client
                        .reconnect_if_same(&client, Some(reconnect_deadline))
                        .await
                    {
                        if matches!(err, ClientError::Auth(_)) {
                            eprintln!("autobus pub: {err}");
                            return Err(EXIT_AUTH);
                        }
                        if verbose {
                            eprintln!("autobus pub: reconnect failed: {err}");
                        }
                    }
                }
            }
            RetryAction::RefreshPubInfoAndRetry => {
                if verbose {
                    eprintln!("autobus pub: refreshing PUB.INFO after {err_desc}");
                }
                let remaining = retry_timeout.saturating_sub(start.elapsed());
                let refreshed =
                    fetch_pub_info_with_retry(shared_client, queue, remaining, verbose).await?;
                if let Some(lock) = shared_conditions {
                    *lock.write().await = refreshed.clone();
                }
                retry_state.update_min_dedup_ms(refreshed.dedup_window_ms);
                cond = Some(refreshed);
            }
            stop => {
                return Err(report_stop_action(stop, msg_id.as_deref(), err_desc));
            }
        }
    }
}

fn report_stop_action(action: RetryAction, msg_id: Option<&str>, err_desc: &str) -> u8 {
    match action {
        RetryAction::Ambiguous => {
            match msg_id {
                Some(id) => {
                    eprintln!("autobus pub: ambiguous outcome for Nats-Msg-Id={id}: {err_desc}");
                }
                None => eprintln!("autobus pub: ambiguous outcome: {err_desc}"),
            }
            EXIT_AMBIGUOUS
        }
        RetryAction::ExhaustedTransient => {
            eprintln!("autobus pub: retryable error exhausted retry timeout: {err_desc}");
            EXIT_RETRYABLE
        }
        RetryAction::PermissionDenied => {
            eprintln!("autobus pub: permission denied: {err_desc}");
            EXIT_AUTH
        }
        RetryAction::InvalidRequest => {
            eprintln!("autobus pub: invalid request: {err_desc}");
            EXIT_INVALID_ARG
        }
        _ => {
            eprintln!("autobus pub: {err_desc}");
            EXIT_ERR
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

fn backoff_ms(attempt: u32, elapsed: Duration) -> u64 {
    let cap = if elapsed < Duration::from_millis(autobus_nats::EARLY_RETRY_WINDOW_MS) {
        autobus_nats::EARLY_MAX_BACKOFF_MS
    } else {
        autobus_nats::DEFAULT_MAX_BACKOFF_MS
    };
    let shift = attempt.saturating_sub(1).min(8);
    (50u64.saturating_mul(1u64 << shift)).min(cap)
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
        ClientError::Timeout
        | ClientError::Disconnected(_)
        | ClientError::ServiceUnavailable(_) => EXIT_RETRYABLE,
        _ => EXIT_ERR,
    }
}

#[cfg(test)]
mod json_names;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exit_severity_prefers_ambiguous_over_auth_and_retryable() {
        assert_eq!(merge_exit_severity(EXIT_OK, EXIT_RETRYABLE), EXIT_RETRYABLE);
        assert_eq!(
            merge_exit_severity(EXIT_RETRYABLE, EXIT_AMBIGUOUS),
            EXIT_AMBIGUOUS
        );
        assert_eq!(
            merge_exit_severity(EXIT_AMBIGUOUS, EXIT_ERR),
            EXIT_AMBIGUOUS
        );
        assert_eq!(merge_exit_severity(EXIT_ERR, EXIT_AUTH), EXIT_AUTH);
    }

    #[test]
    fn backoff_row_caps_at_250ms_during_first_5s_and_1000ms_after() {
        let early: Vec<u64> = (1..=7).map(|a| backoff_ms(a, Duration::ZERO)).collect();
        assert_eq!(early, vec![50, 100, 200, 250, 250, 250, 250]);

        let just_before: Vec<u64> = (1..=7)
            .map(|a| backoff_ms(a, Duration::from_millis(4_999)))
            .collect();
        assert_eq!(just_before, vec![50, 100, 200, 250, 250, 250, 250]);

        let after: Vec<u64> = (1..=7)
            .map(|a| backoff_ms(a, Duration::from_secs(5)))
            .collect();
        assert_eq!(after, vec![50, 100, 200, 400, 800, 1_000, 1_000]);
    }
}
