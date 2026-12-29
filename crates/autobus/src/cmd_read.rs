//! Implementation of `autobus read`.

use std::io::{self, Write};
use std::path::PathBuf;
use std::time::{Duration, Instant, SystemTime};

use autobus_core::hash::shard_of;
use autobus_core::id::ShardId;
use autobus_core::ingress::GapKind;
use autobus_core::position::Cursor;
use autobus_core::queue::QueueName;
use autobus_nats::envelope::{ERR_CODE_INVALID_CURSOR, ERR_CODE_INVALID_REQUEST};
use autobus_nats::{
    Client, ClientConfig, ClientError, EdgeLimits, ReadRequestPayload, ShardListRequest,
    VerifiedBatch, VerifiedGap, VerifiedItem, VerifiedRecord,
};
use base64::Engine;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use clap::{Args, ValueEnum};
use serde::Serialize;

use crate::cmd_admin::{RetryPolicy, fetch_cluster_info, retry_admin};
use crate::cursor_file::{CursorFileError, load_cursor_file, save_cursor_file};
use crate::duration::{parse_byte_size, parse_duration, resolve_since};
use crate::{
    EXIT_AUTH, EXIT_ERR, EXIT_GAP, EXIT_INVALID_ARG, EXIT_OK, EXIT_RETRYABLE, GlobalOpts,
    build_client_config,
};

/// Output format for `autobus read`.
#[derive(Clone, Copy, Debug, Eq, PartialEq, ValueEnum)]
pub enum OutputFormat {
    /// Raw payload bytes on stdout, gap notices on stderr.
    Raw,
    /// Streaming JSON lines with exact string cursors and inline gap objects.
    Jsonl,
    /// Human-readable cursors, timestamps, headers and payloads.
    Pretty,
}

/// Arguments for `autobus read`.
#[derive(Args, Debug)]
pub struct ReadArgs {
    /// Target queue name.
    pub queue: String,

    /// Resume strictly after this exact cursor.
    #[arg(long, value_name = "CURSOR", conflicts_with_all = ["since", "tail"])]
    pub after: Option<String>,

    /// Start at the first released record at or after an RFC 3339 timestamp or
    /// relative duration (e.g. `5m`).
    #[arg(long, value_name = "RFC3339_OR_REL", conflicts_with_all = ["after", "tail"])]
    pub since: Option<String>,

    /// Start at the current released tip.
    #[arg(long, conflicts_with_all = ["after", "since"])]
    pub tail: bool,

    /// Maximum items requested per batch.
    #[arg(long, default_value_t = 100, value_name = "N")]
    pub batch: u32,

    /// Maximum bytes requested per batch (headers and gaps included).
    /// Omit to use the server default, which always fits any accepted record.
    #[arg(long, value_name = "SIZE")]
    pub max_bytes: Option<String>,

    /// Wait up to this duration for records when none are ready (e.g. `1s`).
    /// Defaults to `1s` with `--follow` and `0` without.
    #[arg(long, value_name = "DUR")]
    pub wait: Option<String>,

    /// Keep polling for new records from the last completed watermark.
    #[arg(short = 'f', long)]
    pub follow: bool,

    /// Stop after emitting this many records.
    #[arg(long, value_name = "N")]
    pub limit: Option<u64>,

    /// Path to the crash-safe JSON cursor checkpoint file.
    #[arg(long, value_name = "PATH")]
    pub cursor_file: Option<PathBuf>,

    /// Output format (`raw`, `jsonl`, or `pretty`).
    #[arg(long, value_enum)]
    pub format: Option<OutputFormat>,

    /// Omit the trailing newline delimiter in `raw` mode.
    #[arg(long)]
    pub no_newline: bool,

    /// Display user headers alongside payloads.
    #[arg(long)]
    pub show_headers: bool,

    /// Emit only pre-gap records, checkpoint pre-gap progress and exit 6 on a
    /// gap.
    #[arg(long)]
    pub fail_on_gap: bool,

    /// Advance past a gap (when combined with `--fail-on-gap`, crosses only
    /// leading gap(s) at resume and still exits 6 on any later gap).
    #[arg(long)]
    pub skip_gap: bool,
}

#[derive(Serialize)]
struct JsonlRecord<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    subject: &'a str,
    cursor: String,
    seq: u64,
    timestamp: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    msg_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    headers: Vec<(&'a str, &'a str)>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    data_base64: Option<String>,
}

#[derive(Serialize)]
struct JsonlGap<'a> {
    #[serde(rename = "type")]
    kind: &'static str,
    gap: &'static str,
    next_after: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'a str>,
}

/// Persistent signal listeners installed once before entering the follow loop
/// so signals arriving between reads are buffered rather than lost.
struct ShutdownSignals {
    #[cfg(unix)]
    sigint: Option<tokio::signal::unix::Signal>,
    #[cfg(unix)]
    sigterm: Option<tokio::signal::unix::Signal>,
    #[cfg(windows)]
    ctrl_c: Option<tokio::signal::windows::CtrlC>,
    #[cfg(windows)]
    ctrl_break: Option<tokio::signal::windows::CtrlBreak>,
}

impl ShutdownSignals {
    fn install() -> Self {
        #[cfg(unix)]
        {
            use tokio::signal::unix::{SignalKind, signal};
            Self {
                sigint: signal(SignalKind::interrupt()).ok(),
                sigterm: signal(SignalKind::terminate()).ok(),
            }
        }
        #[cfg(windows)]
        {
            Self {
                ctrl_c: tokio::signal::windows::ctrl_c().ok(),
                ctrl_break: tokio::signal::windows::ctrl_break().ok(),
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            Self {}
        }
    }

    async fn wait(&mut self) {
        #[cfg(unix)]
        {
            let int_fut = async {
                if let Some(ref mut s) = self.sigint {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            let term_fut = async {
                if let Some(ref mut s) = self.sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                _ = int_fut => {}
                _ = term_fut => {}
            }
        }
        #[cfg(windows)]
        {
            let c_fut = async {
                if let Some(ref mut s) = self.ctrl_c {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            let break_fut = async {
                if let Some(ref mut s) = self.ctrl_break {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            };
            tokio::select! {
                _ = c_fut => {}
                _ = break_fut => {}
            }
        }
        #[cfg(not(any(unix, windows)))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
    }
}

/// Runs `autobus read` and returns the process exit code.
pub async fn run(global: &GlobalOpts, args: ReadArgs) -> u8 {
    let queue = match QueueName::new(&args.queue) {
        Ok(q) => q,
        Err(err) => {
            eprintln!("autobus read: invalid queue {:?}: {err}", args.queue);
            return EXIT_INVALID_ARG;
        }
    };

    let format = match (global.json, args.format) {
        (true, Some(OutputFormat::Raw | OutputFormat::Pretty)) => {
            eprintln!("autobus read: --json conflicts with --format raw/pretty");
            return EXIT_INVALID_ARG;
        }
        (true, _) => OutputFormat::Jsonl,
        (false, Some(f)) => f,
        (false, None) => OutputFormat::Raw,
    };

    if args.batch == 0 {
        eprintln!("autobus read: --batch must be at least 1");
        return EXIT_INVALID_ARG;
    }

    let explicit_max_bytes = match args.max_bytes.as_deref() {
        Some(raw) => match parse_byte_size(raw) {
            Ok(n) if n > 0 => Some(n),
            Ok(_) => {
                eprintln!("autobus read: --max-bytes must be greater than 0");
                return EXIT_INVALID_ARG;
            }
            Err(err) => {
                eprintln!("autobus read: invalid --max-bytes: {err}");
                return EXIT_INVALID_ARG;
            }
        },
        None => None,
    };

    let wait_duration = match &args.wait {
        Some(raw) => match parse_duration(raw) {
            Ok(d) => d,
            Err(err) => {
                eprintln!("autobus read: invalid --wait: {err}");
                return EXIT_INVALID_ARG;
            }
        },
        None => {
            if args.follow {
                Duration::from_secs(1)
            } else {
                Duration::ZERO
            }
        }
    };

    let explicit_after = match &args.after {
        Some(raw) => match raw.parse::<Cursor>() {
            Ok(c) => Some(c),
            Err(_) => {
                eprintln!("autobus read: invalid --after cursor {raw:?}");
                return EXIT_INVALID_ARG;
            }
        },
        None => None,
    };

    let mut pending_since = match &args.since {
        Some(raw) => match resolve_since(raw, SystemTime::now()) {
            Ok(ts) => Some(ts),
            Err(err) => {
                eprintln!("autobus read: {err}");
                return EXIT_INVALID_ARG;
            }
        },
        None => None,
    };

    if args.limit == Some(0) {
        return EXIT_OK;
    }

    let client_config = match build_client_config(global) {
        Ok(cfg) => cfg,
        Err((code, msg)) => {
            eprintln!("autobus read: {msg}");
            return code;
        }
    };
    let op_timeout = client_config.request_timeout;

    let mut signals = if args.follow {
        Some(ShutdownSignals::install())
    } else {
        None
    };

    let mut client = match connect_read_with_503_retry(
        client_config,
        op_timeout,
        args.follow,
        global.verbose,
        signals.as_mut(),
    )
    .await
    {
        Ok(Some(c)) => c,
        Ok(None) => return EXIT_OK,
        Err(code) => return code,
    };

    let cluster_id = client.cluster_id().map(str::to_owned);

    // Always validate an existing cursor file's queue and cluster scope before
    // any write, even when an explicit start selector (--after/--since/--tail)
    // was supplied.
    let saved_cursor = if let Some(ref path) = args.cursor_file {
        let Some(ref cid) = cluster_id else {
            eprintln!(
                "autobus read: server INFO omitted cluster_id; refusing to use --cursor-file"
            );
            client.close().await;
            return EXIT_ERR;
        };
        match load_cursor_file(path, cid, &queue) {
            Ok(saved) => {
                if global.verbose
                    && let Some(c) = saved
                {
                    eprintln!("autobus read: loaded cursor {c} from {}", path.display());
                }
                saved
            }
            Err(CursorFileError::Invalid(msg)) => {
                eprintln!("autobus read: {msg}");
                client.close().await;
                return EXIT_INVALID_ARG;
            }
            Err(CursorFileError::Io(err)) => {
                eprintln!("autobus read: failed to load cursor file: {err}");
                client.close().await;
                return EXIT_ERR;
            }
        }
    } else {
        None
    };

    let mut pending_tail = args.tail;
    let mut current_after: Option<Cursor> = if let Some(cursor) = explicit_after {
        Some(cursor)
    } else if pending_tail || pending_since.is_some() {
        None
    } else {
        saved_cursor
    };

    let mut emitted_records: u64 = 0;
    let mut wait_deadline: Option<Instant> = None;
    let mut skip_leading_gaps = args.skip_gap;
    let raw_single_no_newline = args.no_newline || args.limit == Some(1);
    let mut shard: Option<ShardId> = None;
    // The newest epochs of the shard before the last read, if nothing was held
    // back then and the node that said so gave the read as well.
    let mut before: Option<Newest> = None;
    // Since when that is all that keeps the command from its end.
    let mut settling_since: Option<Instant> = None;

    loop {
        if let Some(limit) = args.limit
            && emitted_records >= limit
        {
            break;
        }

        let remaining_limit = args
            .limit
            .map(|limit| limit.saturating_sub(emitted_records));
        let req_batch = remaining_limit.map_or(args.batch, |rem| {
            args.batch
                .min(u32::try_from(rem).unwrap_or(u32::MAX).max(1))
        });
        let req_wait_ms = if pending_tail {
            0
        } else if args.follow {
            u64::try_from(wait_duration.as_millis()).unwrap_or(u64::MAX)
        } else if emitted_records > 0 || wait_duration.is_zero() {
            0
        } else {
            let deadline = *wait_deadline.get_or_insert_with(|| Instant::now() + wait_duration);
            let rem = deadline.saturating_duration_since(Instant::now());
            if rem.is_zero() {
                0
            } else {
                u64::try_from(rem.as_millis()).unwrap_or(u64::MAX).max(1)
            }
        };

        let was_tail = pending_tail;
        let prev_after = current_after;
        let verifier_max_bytes = explicit_max_bytes.unwrap_or_else(|| {
            EdgeLimits::default().effective_max_read_bytes(client.max_payload())
        });
        let request = if let Some(cursor) = current_after {
            ReadRequestPayload {
                after: Some(cursor.to_string()),
                batch: Some(req_batch),
                max_bytes: explicit_max_bytes,
                wait_ms: Some(req_wait_ms),
                ..Default::default()
            }
        } else if pending_tail {
            ReadRequestPayload {
                tail: Some(true),
                batch: Some(req_batch),
                max_bytes: explicit_max_bytes,
                wait_ms: Some(0),
                ..Default::default()
            }
        } else if let Some(ref since_ts) = pending_since {
            ReadRequestPayload {
                start_time: Some(since_ts.clone()),
                batch: Some(req_batch),
                max_bytes: explicit_max_bytes,
                wait_ms: Some(req_wait_ms),
                ..Default::default()
            }
        } else {
            ReadRequestPayload {
                batch: Some(req_batch),
                max_bytes: explicit_max_bytes,
                wait_ms: Some(req_wait_ms),
                ..Default::default()
            }
        };

        let batch_start = Instant::now();
        let (batch, has_reconnected) = if let Some(ref mut sigs) = signals {
            tokio::select! {
                res = read_batch_with_retry(
                    &mut client,
                    &queue,
                    &request,
                    current_after,
                    req_batch,
                    verifier_max_bytes,
                    op_timeout,
                    args.follow,
                    global.verbose,
                ) => match res {
                    Ok(b) => b,
                    Err(code) => {
                        client.close().await;
                        return code;
                    }
                },
                _ = sigs.wait() => {
                    break;
                }
            }
        } else {
            match read_batch_with_retry(
                &mut client,
                &queue,
                &request,
                current_after,
                req_batch,
                verifier_max_bytes,
                op_timeout,
                args.follow,
                global.verbose,
            )
            .await
            {
                Ok(b) => b,
                Err(code) => {
                    client.close().await;
                    return code;
                }
            }
        };

        if global.verbose {
            eprintln!(
                "autobus read: batch items={} next_after={} ({}ms)",
                batch.items.len(),
                batch.next_after,
                batch_start.elapsed().as_millis()
            );
        }

        // Determine if --fail-on-gap stops inside this verified batch.
        let mut fail_gap_at: Option<(usize, VerifiedGap)> = None;
        if args.fail_on_gap {
            if batch.items.is_empty() {
                // Disarm --skip-gap once we observe a verified gap-free batch
                // so a later gap in follow mode is not silently crossed.
                skip_leading_gaps = false;
            } else {
                for (idx, item) in batch.items.iter().enumerate() {
                    match item {
                        VerifiedItem::Record(_) => {
                            skip_leading_gaps = false;
                        }
                        VerifiedItem::Gap(gap) => {
                            if skip_leading_gaps {
                                continue;
                            }
                            fail_gap_at = Some((idx, gap.clone()));
                            break;
                        }
                    }
                }
            }
        }

        if let Some((gap_idx, gap)) = fail_gap_at {
            let mut last_emitted_cursor: Option<Cursor> = None;
            {
                let mut stdout = io::stdout().lock();
                for item in &batch.items[..gap_idx] {
                    if let Err(err) = emit_item(
                        &mut stdout,
                        item,
                        format,
                        raw_single_no_newline,
                        args.show_headers,
                    ) {
                        eprintln!("autobus read: stdout write failed: {err}");
                        client.close().await;
                        return EXIT_ERR;
                    }
                    match item {
                        VerifiedItem::Record(rec) => {
                            last_emitted_cursor = Some(rec.position.cursor());
                        }
                        VerifiedItem::Gap(g) => {
                            last_emitted_cursor = Some(g.next_after);
                        }
                    }
                }
                if let Err(err) = stdout.flush() {
                    eprintln!("autobus read: stdout flush failed: {err}");
                    client.close().await;
                    return EXIT_ERR;
                }
            }

            if let (Some(path), Some(cursor), Some(cid)) =
                (&args.cursor_file, last_emitted_cursor, &cluster_id)
                && let Err(err) = save_cursor_file(path, cid, &queue, cursor)
            {
                eprintln!("autobus read: failed to write cursor file: {err}");
                client.close().await;
                return EXIT_ERR;
            }

            report_gap_stderr(&gap);
            client.close().await;
            return EXIT_GAP;
        }

        let item_count = batch.items.len();
        if item_count > 0 {
            let mut stdout = io::stdout().lock();
            for item in &batch.items {
                if let Err(err) = emit_item(
                    &mut stdout,
                    item,
                    format,
                    raw_single_no_newline,
                    args.show_headers,
                ) {
                    eprintln!("autobus read: stdout write failed: {err}");
                    client.close().await;
                    return EXIT_ERR;
                }
                if matches!(item, VerifiedItem::Record(_)) {
                    emitted_records += 1;
                }
            }
            if let Err(err) = stdout.flush() {
                eprintln!("autobus read: stdout flush failed: {err}");
                client.close().await;
                return EXIT_ERR;
            }
        }

        // Another node can lag behind what was seen before.
        if has_reconnected {
            before = None;
        }
        if item_count > 0 {
            settling_since = None;
        }
        pending_since = None;
        pending_tail = false;
        current_after = Some(batch.next_after);
        if let (Some(path), Some(cid)) = (&args.cursor_file, &cluster_id)
            && let Err(err) = save_cursor_file(path, cid, &queue, batch.next_after)
        {
            eprintln!("autobus read: failed to write cursor file: {err}");
            client.close().await;
            return EXIT_ERR;
        }

        if let Some(limit) = args.limit
            && emitted_records >= limit
        {
            break;
        }
        // Without --follow, stop once the batch is empty and no wait remains:
        // either a --tail check returned empty with no --wait, or the watermark
        // did not advance past our input cursor. An empty batch that advanced
        // the watermark scanned past other queues in the shard and must
        // continue.
        if !args.follow && item_count == 0 {
            let wait_remaining =
                emitted_records == 0 && wait_deadline.is_some_and(|d| Instant::now() < d);
            let tail_needs_wait = was_tail && !wait_duration.is_zero();
            if !wait_remaining
                && !tail_needs_wait
                && (was_tail || prev_after == Some(batch.next_after))
            {
                // Nothing was to be printed, and whoever goes on from here gets
                // whatever is held back.
                if was_tail {
                    break;
                }
                let look = look_behind(&mut client, global, &queue, &mut shard, op_timeout).await;
                let since = *settling_since.get_or_insert_with(Instant::now);
                let code = match look {
                    // An epoch that held something back at the time of the last
                    // read had ended by then. It was open at the look before, or
                    // it came after that, and either shows.
                    Ok((_, Behind::Nothing(newest))) if before.as_ref() == Some(&newest) => break,
                    Ok((_, Behind::Nothing(newest))) if since.elapsed() <= op_timeout => {
                        before = Some(newest);
                        continue;
                    }
                    Ok((shard, Behind::HeldBack)) => {
                        eprintln!(
                            "autobus read: there can be more: shard {shard} has an epoch that \
                             ended and is not recovered yet, and holds back what comes after it. \
                             Read on later with --after {}",
                            batch.next_after
                        );
                        client.close().await;
                        return EXIT_RETRYABLE;
                    }
                    Ok((shard, Behind::Nothing(_))) => {
                        eprintln!(
                            "autobus read: shard {shard}, or the node that answers, changes again \
                             and again"
                        );
                        EXIT_RETRYABLE
                    }
                    Err(code) => code,
                };
                eprintln!(
                    "autobus read: cannot tell whether anything is held back. Read on later with \
                     --after {}",
                    batch.next_after
                );
                client.close().await;
                return code;
            }
        }
    }

    client.close().await;
    EXIT_OK
}

/// The newest epochs of a shard. None ends and none begins without a change here.
#[derive(Eq, PartialEq)]
struct Newest {
    generation: Option<String>,
    open: Option<u32>,
    highest: Option<u32>,
}

/// What is behind the end of a read, as one look at the registry finds it.
enum Behind {
    /// Some epoch has ended and is not recovered, and no read gets past it.
    HeldBack,
    /// All that have ended are recovered.
    Nothing(Newest),
}

/// Looks at the shard of `queue`, which it also notes in `shard`. If there is no
/// answer it says why, and returns the exit code.
async fn look_behind(
    client: &mut Client,
    global: &GlobalOpts,
    queue: &QueueName,
    shard: &mut Option<ShardId>,
    op_timeout: Duration,
) -> Result<(ShardId, Behind), u8> {
    let id = match *shard {
        Some(id) => id,
        None => {
            let info = fetch_cluster_info(client, global, "read", op_timeout).await?;
            if info.shard_count == 0 {
                eprintln!("autobus read: server INFO reported 0 shards");
                return Err(EXIT_ERR);
            }
            *shard.insert(shard_of(queue, info.shard_count))
        }
    };
    // The list has the same few bytes for a shard whatever its history is. What
    // `shard info` says can be too large to be sent.
    let only = ShardListRequest {
        after: id.0.checked_sub(1).map(|before| before.to_string()),
        limit: Some(1),
        stalled: false,
    };
    let list = retry_admin(
        client,
        global,
        "read",
        op_timeout,
        RetryPolicy::Standard,
        async |client| client.shard_list(&only).await,
    )
    .await?;
    let Some(found) = list.shards.into_iter().find(|found| found.shard == id.0) else {
        eprintln!("autobus read: the server says nothing of shard {id}");
        return Err(EXIT_ERR);
    };
    let behind = match found.unresolved_count {
        0 => Behind::Nothing(Newest {
            generation: found.current_generation,
            open: found.current_epoch,
            highest: found.highest_epoch,
        }),
        _ => Behind::HeldBack,
    };
    Ok((id, behind))
}

async fn connect_read_with_503_retry(
    config: ClientConfig,
    op_timeout: Duration,
    follow: bool,
    verbose: bool,
    mut signals: Option<&mut ShutdownSignals>,
) -> Result<Option<Client>, u8> {
    let start = Instant::now();
    let deadline = if follow || op_timeout.is_zero() {
        None
    } else {
        Some(tokio::time::Instant::now() + op_timeout)
    };
    let mut attempt: u32 = 0;
    let mut last_503: Option<String> = None;

    loop {
        let connect_res = if let Some(sigs) = signals.as_deref_mut() {
            tokio::select! {
                res = Client::connect_with_deadline(config.clone(), deadline) => res,
                _ = sigs.wait() => return Ok(None),
            }
        } else {
            Client::connect_with_deadline(config.clone(), deadline).await
        };

        match connect_res {
            Ok(client) => return Ok(Some(client)),
            Err(ClientError::ServiceUnavailable(msg)) => {
                last_503 = Some(msg.clone());
                if !follow && start.elapsed() >= op_timeout {
                    eprintln!("autobus read: server not ready: {msg}");
                    return Err(EXIT_RETRYABLE);
                }
                attempt = attempt.saturating_add(1);
                let shift = attempt.saturating_sub(1).min(8);
                let delay = Duration::from_millis((50u64.saturating_mul(1u64 << shift)).min(1_000));
                let sleep_dur = if follow {
                    delay
                } else {
                    let rem = op_timeout.saturating_sub(start.elapsed());
                    if rem.is_zero() {
                        eprintln!("autobus read: server not ready: {msg}");
                        return Err(EXIT_RETRYABLE);
                    }
                    delay.min(rem)
                };
                if verbose {
                    eprintln!(
                        "autobus read: server not ready ({msg}), retrying connect in {}ms",
                        sleep_dur.as_millis()
                    );
                }
                if let Some(sigs) = signals.as_deref_mut() {
                    tokio::select! {
                        _ = tokio::time::sleep(sleep_dur) => {}
                        _ = sigs.wait() => return Ok(None),
                    }
                } else {
                    tokio::time::sleep(sleep_dur).await;
                }
                if !follow && start.elapsed() >= op_timeout {
                    eprintln!("autobus read: server not ready: {msg}");
                    return Err(EXIT_RETRYABLE);
                }
            }
            Err(ClientError::Timeout) => {
                if let Some(msg) = last_503 {
                    eprintln!("autobus read: server not ready: {msg}");
                } else {
                    eprintln!("autobus read: {}", ClientError::Timeout);
                }
                return Err(EXIT_RETRYABLE);
            }
            Err(err) => {
                eprintln!("autobus read: {err}");
                return Err(match err {
                    ClientError::Auth(_) => EXIT_AUTH,
                    ClientError::Config(_) => EXIT_INVALID_ARG,
                    ClientError::Disconnected(_) => EXIT_RETRYABLE,
                    _ => EXIT_ERR,
                });
            }
        }
    }
}

/// Also returns whether it had to connect again.
#[allow(clippy::too_many_arguments)]
async fn read_batch_with_retry(
    client: &mut Client,
    queue: &QueueName,
    request: &ReadRequestPayload,
    input_cursor: Option<Cursor>,
    max_items: u32,
    max_bytes: u64,
    op_timeout: Duration,
    follow: bool,
    verbose: bool,
) -> Result<(VerifiedBatch, bool), u8> {
    let start = Instant::now();
    let mut has_reconnected = false;
    let mut attempt: u32 = 0;
    let mut consecutive_503: u32 = 0;
    let mut last_server_desc: Option<String> = None;

    loop {
        let mut need_reconnect = false;
        let reason_text: String;
        match client
            .read_batch(queue, request, input_cursor, max_items, max_bytes)
            .await
        {
            Ok(batch) => return Ok((batch, has_reconnected)),
            Err(ClientError::Auth(msg)) => {
                eprintln!("autobus read: {msg}");
                return Err(EXIT_AUTH);
            }
            Err(ClientError::Server(env)) => {
                let err = &env.error;
                if err.code == 403 {
                    eprintln!("autobus read: {}", err.description);
                    return Err(EXIT_AUTH);
                }
                if err.err_code == ERR_CODE_INVALID_CURSOR
                    || err.err_code == ERR_CODE_INVALID_REQUEST
                    || err.code == 400
                {
                    eprintln!("autobus read: {}", err.description);
                    return Err(EXIT_INVALID_ARG);
                }
                if !err.retryable {
                    if let Some(req_bytes) = err.required_bytes {
                        eprintln!(
                            "autobus read: {} (required_bytes={req_bytes})",
                            err.description
                        );
                    } else {
                        eprintln!("autobus read: {}", err.description);
                    }
                    return Err(EXIT_ERR);
                }
                consecutive_503 += 1;
                if consecutive_503 >= 2 {
                    need_reconnect = true;
                }
                last_server_desc = Some(err.description.clone());
                reason_text = format!("{} ({})", err.code, err.description);
                if !follow && start.elapsed() >= op_timeout {
                    eprintln!("autobus read: retryable error: {}", err.description);
                    return Err(EXIT_RETRYABLE);
                }
            }
            Err(ClientError::BatchVerify(err)) => {
                consecutive_503 = 0;
                need_reconnect = true;
                reason_text = err.to_string();
                if !follow && start.elapsed() >= op_timeout {
                    eprintln!("autobus read: batch verification failed: {err}");
                    return Err(EXIT_RETRYABLE);
                }
            }
            Err(ClientError::Disconnected(msg)) => {
                consecutive_503 = 0;
                need_reconnect = true;
                reason_text = msg.clone();
                if !follow && start.elapsed() >= op_timeout {
                    if let Some(ref last) = last_server_desc {
                        eprintln!("autobus read: disconnected ({msg}); last response: {last}");
                    } else {
                        eprintln!("autobus read: disconnected: {msg}");
                    }
                    return Err(EXIT_RETRYABLE);
                }
            }
            Err(ClientError::Timeout) => {
                consecutive_503 = 0;
                need_reconnect = true;
                reason_text = "timed out".into();
                if !follow && start.elapsed() >= op_timeout {
                    if let Some(ref last) = last_server_desc {
                        eprintln!("autobus read: timed out; last response: {last}");
                    } else {
                        eprintln!("autobus read: timed out");
                    }
                    return Err(EXIT_RETRYABLE);
                }
            }
            Err(err) => {
                eprintln!("autobus read: {err}");
                return Err(EXIT_ERR);
            }
        }

        attempt = attempt.saturating_add(1);
        let shift = attempt.saturating_sub(1).min(8);
        let delay = (50u64.saturating_mul(1u64 << shift)).min(2_000);
        if verbose {
            eprintln!(
                "autobus read: retrying in {delay}ms after {reason_text} (elapsed={}ms reconnect={need_reconnect})",
                start.elapsed().as_millis()
            );
        }
        if need_reconnect {
            consecutive_503 = 0;
            has_reconnected = true;
            if let Err(rec_err) = client.reconnect().await
                && matches!(rec_err, ClientError::Auth(_))
            {
                eprintln!("autobus read: {rec_err}");
                return Err(EXIT_AUTH);
            }
        }
        tokio::time::sleep(Duration::from_millis(delay)).await;
    }
}

fn emit_item(
    stdout: &mut impl Write,
    item: &VerifiedItem,
    format: OutputFormat,
    raw_no_newline: bool,
    show_headers: bool,
) -> io::Result<()> {
    match item {
        VerifiedItem::Record(rec) => emit_record(stdout, rec, format, raw_no_newline, show_headers),
        VerifiedItem::Gap(gap) => emit_gap(stdout, gap, format),
    }
}

fn emit_record(
    stdout: &mut impl Write,
    rec: &VerifiedRecord,
    format: OutputFormat,
    raw_no_newline: bool,
    show_headers: bool,
) -> io::Result<()> {
    match format {
        OutputFormat::Raw => {
            if show_headers {
                for (k, v) in &rec.headers {
                    writeln!(stdout, "{k}: {v}")?;
                }
            }
            stdout.write_all(&rec.payload)?;
            if !raw_no_newline {
                stdout.write_all(b"\n")?;
            }
            Ok(())
        }
        OutputFormat::Jsonl => {
            let (data, data_base64) = match std::str::from_utf8(&rec.payload) {
                Ok(text) => (Some(text), None),
                Err(_) => (None, Some(BASE64_STD.encode(&rec.payload))),
            };
            let headers = rec
                .headers
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            let obj = JsonlRecord {
                kind: "record",
                subject: rec.queue.as_str(),
                cursor: rec.position.cursor().to_string(),
                seq: rec.position.seq(),
                timestamp: &rec.timestamp,
                msg_id: rec.msg_id.as_deref(),
                headers,
                data,
                data_base64,
            };
            serde_json::to_writer(&mut *stdout, &obj)?;
            stdout.write_all(b"\n")
        }
        OutputFormat::Pretty => {
            writeln!(
                stdout,
                "[{}] {} seq={}",
                rec.position.cursor(),
                rec.timestamp,
                rec.position.seq()
            )?;
            if let Some(ref id) = rec.msg_id {
                writeln!(stdout, "  Nats-Msg-Id: {id}")?;
            }
            for (k, v) in &rec.headers {
                writeln!(stdout, "  {k}: {v}")?;
            }
            match std::str::from_utf8(&rec.payload) {
                Ok(text) => writeln!(stdout, "{text}"),
                Err(_) => writeln!(stdout, "<binary {} bytes>", rec.payload.len()),
            }
        }
    }
}

fn emit_gap(stdout: &mut impl Write, gap: &VerifiedGap, format: OutputFormat) -> io::Result<()> {
    let kind_str = match gap.kind {
        GapKind::Loss => "loss",
        GapKind::Trimmed => "trimmed",
    };
    let reason_str = gap.reason.as_deref();

    match format {
        OutputFormat::Raw => {
            report_gap_stderr(gap);
            Ok(())
        }
        OutputFormat::Jsonl => {
            let obj = JsonlGap {
                kind: "gap",
                gap: kind_str,
                next_after: gap.next_after.to_string(),
                reason: reason_str,
            };
            serde_json::to_writer(&mut *stdout, &obj)?;
            stdout.write_all(b"\n")
        }
        OutputFormat::Pretty => {
            if let Some(reason) = reason_str {
                writeln!(
                    stdout,
                    "[GAP {kind_str} reason={reason}] next_after={}",
                    gap.next_after
                )
            } else {
                writeln!(stdout, "[GAP {kind_str}] next_after={}", gap.next_after)
            }
        }
    }
}

fn report_gap_stderr(gap: &VerifiedGap) {
    let kind_str = match gap.kind {
        GapKind::Loss => "loss",
        GapKind::Trimmed => "trimmed",
    };
    match gap.reason.as_deref() {
        Some(reason) => {
            eprintln!(
                "autobus read: gap ({kind_str}, reason={reason}) next_after={}",
                gap.next_after
            );
        }
        None => {
            eprintln!(
                "autobus read: gap ({kind_str}) next_after={}",
                gap.next_after
            );
        }
    }
}

#[cfg(test)]
mod json_names;

#[cfg(test)]
mod tests {
    use autobus_core::id::{Epoch, GenerationId, Offset};

    use super::*;

    #[test]
    fn emit_gap_preserves_unknown_reason_in_jsonl_and_pretty() {
        let gap = VerifiedGap {
            kind: GapKind::Loss,
            next_after: Cursor::At {
                generation: GenerationId([0xaa; 16]),
                epoch: Epoch::FIRST,
                offset: Offset::new(7).expect("offset"),
            },
            reason: Some("future_reason_v2".to_owned()),
        };

        let mut jsonl = Vec::new();
        emit_gap(&mut jsonl, &gap, OutputFormat::Jsonl).expect("jsonl");
        let parsed: serde_json::Value = serde_json::from_slice(&jsonl).expect("valid json");
        assert_eq!(parsed["type"], "gap");
        assert_eq!(parsed["gap"], "loss");
        assert_eq!(parsed["reason"], "future_reason_v2");

        let mut pretty = Vec::new();
        emit_gap(&mut pretty, &gap, OutputFormat::Pretty).expect("pretty");
        let pretty_str = String::from_utf8(pretty).expect("utf8");
        assert!(
            pretty_str.contains("[GAP loss reason=future_reason_v2]"),
            "pretty={pretty_str}"
        );
    }
}
