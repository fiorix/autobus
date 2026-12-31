//! Open-loop cluster load generator and reader integrity verifier.
//!
//! Drives fixed-rate publish traffic over `autobus_nats::Client` without
//! waiting for prior acknowledgements, measuring latency from each record's
//! scheduled due time. Optionally runs per-queue followers and continuous
//! from-start replay readers in the same run, verifying that every record is
//! delivered once and in order (exiting with code 3 on any integrity failure,
//! or code 4 if the catchup deadline expires before all queues finish reading).
//!
//! Run with `--help` for usage.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use autobus_core::id::{ClientKey, ClusterId, Epoch, GenerationId, Offset, Permissions, ShardId};
use autobus_core::ingress::{
    Backend, GapKind, NotReady, Publish, PublishAck, PublishError, PublishInfo, ReadBatch,
    ReadError, ReadItem, ReadRequest, ReadStart, ServerInfo,
};
use autobus_core::position::{Cursor, Position};
use autobus_core::queue::QueueName;
use autobus_core::record::{Record, RecordFields};
use autobus_nats::{
    Client, ClientConfig, ClientError, ClientPublish, NKeySeed, ReadRequestPayload, Server,
    ServerConfig, VerifiedItem,
};
use bytes::{BufMut, Bytes, BytesMut};
use serde::Serialize;
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::sync::{Notify, RwLock, Semaphore, watch};
use tokio::task::JoinSet;

const EXIT_OK: u8 = 0;
const EXIT_ERR: u8 = 1;
const EXIT_INVALID_ARG: u8 = 2;
const EXIT_INTEGRITY: u8 = 3;
const EXIT_UNFINISHED: u8 = 4;

const PAYLOAD_MAGIC: [u8; 4] = *b"ABLD";
const PAYLOAD_HEADER_LEN: usize = 32;
const PAYLOAD_FILL_BYTE: u8 = 0x5a;
const MAX_INTEGRITY_ERROR_SAMPLES: usize = 20;
const MAX_FOLLOWER_CLIENTS: usize = 64;
const MAX_READS_PER_SHARED_CLIENT: usize = 32;
const DEFAULT_MAX_INFLIGHT_BYTES: usize = 16 * 1024 * 1024;
const DEFAULT_MAX_INFLIGHT_MSGS: usize = 256;

/// Log-linear histogram in microseconds with at most 3.125% bucket width
/// (strictly under 5% across the entire range).
const SUB_BITS: u32 = 5;
const SUB_COUNT: usize = 1 << SUB_BITS; // 32 sub-buckets per power-of-two group
const GROUPS: usize = 33; // covers 0 us through ~38 hours
const TOTAL_BUCKETS: usize = GROUPS * SUB_COUNT + 1;

#[derive(Clone, Debug)]
struct Histogram {
    buckets: Vec<u64>,
    count: u64,
    max_us: u64,
}

impl Default for Histogram {
    fn default() -> Self {
        Self::new()
    }
}

impl Histogram {
    fn new() -> Self {
        Self {
            buckets: vec![0; TOTAL_BUCKETS],
            count: 0,
            max_us: 0,
        }
    }

    fn record_us(&mut self, us: u64) {
        let idx = Self::bucket_index(us);
        self.buckets[idx] += 1;
        self.count += 1;
        if us > self.max_us {
            self.max_us = us;
        }
    }

    fn merge(&mut self, other: &Self) {
        for (a, b) in self.buckets.iter_mut().zip(&other.buckets) {
            *a += *b;
        }
        self.count += other.count;
        if other.max_us > self.max_us {
            self.max_us = other.max_us;
        }
    }

    fn bucket_index(us: u64) -> usize {
        if us < SUB_COUNT as u64 {
            return us as usize;
        }
        let msb = 63 - us.leading_zeros();
        let shift = msb - SUB_BITS;
        let group = (shift + 1) as usize;
        if group >= GROUPS {
            return TOTAL_BUCKETS - 1;
        }
        let sub = ((us >> shift) as usize) & (SUB_COUNT - 1);
        group * SUB_COUNT + sub
    }

    /// Inclusive `(low, high)` bounds in microseconds for bucket `idx`.
    fn bucket_bounds(idx: usize) -> (u64, u64) {
        if idx < SUB_COUNT {
            return (idx as u64, idx as u64);
        }
        let group = idx / SUB_COUNT;
        if group >= GROUPS {
            let low = (SUB_COUNT as u64) << (GROUPS - 1);
            return (low, u64::MAX);
        }
        let sub = (idx % SUB_COUNT) as u64;
        let shift = (group - 1) as u32;
        let width = 1u64 << shift;
        let low = ((SUB_COUNT as u64) + sub) << shift;
        let high = low.saturating_add(width - 1);
        (low, high)
    }

    /// Returns the upper bound of the bucket containing quantile `q` in
    /// `(0.0, 1.0]`, clamped to exact `max_us`.
    fn quantile_us(&self, q: f64) -> Option<u64> {
        if self.count == 0 {
            return None;
        }
        let target = ((self.count as f64) * q).ceil().max(1.0) as u64;
        let mut seen = 0u64;
        for (idx, &n) in self.buckets.iter().enumerate() {
            if n == 0 {
                continue;
            }
            seen += n;
            if seen >= target {
                let (_, high) = Self::bucket_bounds(idx);
                return Some(high.min(self.max_us));
            }
        }
        Some(self.max_us)
    }

    fn summary(&self) -> LatencySummary {
        let to_ms = |us: Option<u64>| us.map(|v| (v as f64) / 1000.0);
        LatencySummary {
            count: self.count,
            p50: to_ms(self.quantile_us(0.50)),
            p99: to_ms(self.quantile_us(0.99)),
            p999: to_ms(self.quantile_us(0.999)),
            max: (self.count > 0).then_some((self.max_us as f64) / 1000.0),
            max_bucket_width_pct: 100.0 / (SUB_COUNT as f64),
        }
    }
}

/// Compact sliding bitset for dense non-negative sequence numbers (`0, 1, 2, ...`).
/// Uses 1 bit per sequence above the contiguous prefix watermark `base`.
#[derive(Clone, Debug, Default)]
struct SeqSet {
    base: u64,
    words: VecDeque<u64>,
}

impl SeqSet {
    /// Marks `seq` as present. Returns `true` if it was newly added, or `false`
    /// if `seq` was already present.
    fn insert(&mut self, seq: u64) -> bool {
        if seq < self.base {
            return false;
        }
        let rel = (seq - self.base) as usize;
        let word_idx = rel / 64;
        let bit = 1u64 << (rel % 64);
        if self.words.len() <= word_idx {
            self.words.resize(word_idx + 1, 0);
        }
        if (self.words[word_idx] & bit) != 0 {
            return false;
        }
        self.words[word_idx] |= bit;
        while self.words.front() == Some(&u64::MAX) {
            self.words.pop_front();
            self.base += 64;
        }
        true
    }

    fn word_at(&self, word_offset_from_zero: u64) -> u64 {
        let base_word = self.base / 64;
        if word_offset_from_zero < base_word {
            return u64::MAX;
        }
        let idx = (word_offset_from_zero - base_word) as usize;
        self.words.get(idx).copied().unwrap_or(0)
    }

    fn word_len(&self) -> u64 {
        (self.base / 64) + (self.words.len() as u64)
    }

    /// Counts sequences present in `self`.
    fn len(&self) -> u64 {
        let tail: u64 = self.words.iter().map(|w| u64::from(w.count_ones())).sum();
        self.base.saturating_add(tail)
    }

    /// Counts sequences set in `expected` that are NOT set in `self`.
    fn count_missing_from(&self, expected: &Self) -> u64 {
        let total_words = expected.word_len();
        let mut missing = 0u64;
        for w in 0..total_words {
            let exp = expected.word_at(w);
            if exp == 0 {
                continue;
            }
            let got = self.word_at(w);
            missing += u64::from((exp & !got).count_ones());
        }
        missing
    }
}

#[derive(Clone, Debug)]
struct Config {
    servers: Vec<String>,
    seed: Option<NKeySeed>,
    ca_pem: Option<Vec<u8>>,
    connections: usize,
    queues: usize,
    queue_prefix: String,
    size_bytes: usize,
    rate_per_sec: f64,
    warmup_s: f64,
    duration_s: f64,
    with_ids: bool,
    follow: bool,
    replay: usize,
    max_inflight_per_conn: usize,
    timeout_s: f64,
    catchup_s: f64,
    stub: bool,
}

#[derive(Debug, Serialize)]
struct Report {
    settings: SettingsReport,
    records: RecordsReport,
    ack_latency_ms: LatencySummary,
    #[serde(skip_serializing_if = "Option::is_none")]
    follow: Option<FollowReport>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replay: Option<ReplayReport>,
    cpu: CpuReport,
    integrity_ok: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    integrity_errors: Vec<String>,
}

impl Report {
    fn has_unfinished(&self) -> bool {
        self.follow.as_ref().is_some_and(|f| f.unfinished.is_some())
            || self.replay.as_ref().is_some_and(|r| r.unfinished.is_some())
    }

    fn exit_code(&self) -> u8 {
        if !self.integrity_ok {
            EXIT_INTEGRITY
        } else if self.has_unfinished() {
            EXIT_UNFINISHED
        } else {
            EXIT_OK
        }
    }
}

#[derive(Debug, Serialize)]
struct SettingsReport {
    servers: Vec<String>,
    connections: usize,
    queues: usize,
    queue_prefix: String,
    size_bytes: usize,
    rate_per_sec: f64,
    warmup_s: f64,
    duration_s: f64,
    with_ids: bool,
    follow: bool,
    replay: usize,
    max_inflight_per_conn: usize,
    timeout_s: f64,
    catchup_s: f64,
    stub: bool,
}

#[derive(Debug, Serialize)]
struct RecordsReport {
    due: u64,
    sent: u64,
    acknowledged: u64,
    refused_total: u64,
    refused: BTreeMap<String, u64>,
    unanswered: u64,
    achieved_ack_per_sec: f64,
}

#[derive(Clone, Debug, Serialize)]
struct LatencySummary {
    count: u64,
    p50: Option<f64>,
    p99: Option<f64>,
    p999: Option<f64>,
    max: Option<f64>,
    max_bucket_width_pct: f64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
struct UnfinishedReport {
    queues: usize,
    last_queue: String,
    last_read: u64,
    last_expected: u64,
}

#[derive(Debug, Serialize)]
struct FollowReport {
    records: u64,
    missing: u64,
    duplicates: u64,
    order_errors: u64,
    gaps: u64,
    trimmed_gaps: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    unfinished: Option<UnfinishedReport>,
    latency_ms: LatencySummary,
}

#[derive(Debug, Serialize)]
struct ReplayReport {
    readers: usize,
    passes: u64,
    records: u64,
    bytes: u64,
    bytes_per_sec: f64,
    missing: u64,
    duplicates: u64,
    order_errors: u64,
    gaps: u64,
    trimmed_gaps: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    unfinished: Option<UnfinishedReport>,
}

#[derive(Debug, Serialize)]
struct CpuReport {
    user_s: f64,
    sys_s: f64,
    total_s: f64,
    cores: f64,
}

#[derive(Clone, Copy, Debug, Default)]
struct CpuSample {
    user_ticks: u64,
    sys_ticks: u64,
}

fn clk_tck() -> u64 {
    if let Ok(bytes) = fs::read("/proc/self/auxv") {
        let step = std::mem::size_of::<usize>();
        for pair in bytes.chunks_exact(step * 2) {
            let key = usize::from_ne_bytes(pair[..step].try_into().expect("auxv key"));
            let val = usize::from_ne_bytes(pair[step..].try_into().expect("auxv val"));
            if key == 17 && val > 0 {
                return val as u64;
            }
            if key == 0 {
                break;
            }
        }
    }
    100
}

fn read_process_cpu() -> Option<CpuSample> {
    let text = fs::read_to_string("/proc/self/stat").ok()?;
    let after_comm = text.rfind(')')?.checked_add(1)?;
    let rest = text.get(after_comm..)?.trim();
    let mut fields = rest.split_ascii_whitespace();
    // Fields after `(comm)` start at field 3 (`state`, index 0).
    // Field 14 (`utime`) is index 11; field 15 (`stime`) is index 12.
    let utime: u64 = fields.nth(11)?.parse().ok()?;
    let stime: u64 = fields.next()?.parse().ok()?;
    Some(CpuSample {
        user_ticks: utime,
        sys_ticks: stime,
    })
}

fn round3(v: f64) -> f64 {
    (v * 1000.0).round() / 1000.0
}

fn compute_cpu_report(
    start: Option<CpuSample>,
    end: Option<CpuSample>,
    elapsed_s: f64,
) -> CpuReport {
    let tck = clk_tck() as f64;
    let (user_s, sys_s) = match (start, end) {
        (Some(a), Some(b)) => (
            b.user_ticks.saturating_sub(a.user_ticks) as f64 / tck,
            b.sys_ticks.saturating_sub(a.sys_ticks) as f64 / tck,
        ),
        _ => (0.0, 0.0),
    };
    let total_s = user_s + sys_s;
    let cores = if elapsed_s > 0.0 {
        total_s / elapsed_s
    } else {
        0.0
    };
    CpuReport {
        user_s: round3(user_s),
        sys_s: round3(sys_s),
        total_s: round3(total_s),
        cores: round3(cores),
    }
}

fn usage() {
    eprintln!(
        "\
Usage: load [OPTIONS]

Open-loop cluster load generator and reader verifier over autobus-nats Client.
Prints one line of JSON to stdout.

Options:
  --server URL[,URL...]   WebSocket server URL(s), repeatable (env: AUTOBUS_SERVER)
  --servers URL[,URL...]  Alias for --server
  --key FILE              NKey user seed file (env: AUTOBUS_KEY)
  --seed SEED             NKey user seed string (alternative to --key)
  --ca FILE               Custom PEM CA bundle for wss:// (env: AUTOBUS_CA)
  --connections N         Writer connections (default: 1; e.g. 1, 16, 256)
  --queues N              Number of queues (default: 1)
  --queue-prefix PREFIX   Queue name prefix (default: bench -> bench.0, ...)
  --size BYTES            Record payload size, e.g. 100, 8192, 8K (default: 100)
  --rate REC_PER_SEC      Target records per second across cluster (default: 1000)
  --warmup SECS           Seconds that do not count (default: 10)
  --duration SECS         Seconds that do count (default: 60)
  --ids                   Attach a unique Nats-Msg-Id to every record
  --no-ids                Publish without Nats-Msg-Id (default)
  --follow                Follow every queue and verify delivery and latency
  --replay N              Run N replay readers reading from start again and again (default: 0)
  --max-inflight N        Max concurrent in-flight publishes per connection (default: auto <= 256)
  --timeout SECS          Per-publish timeout in seconds (default: 10)
  --catchup SECS          Catchup deadline in seconds for followers and replay final pass (default: 15)
  --stub                  Run against an in-process stub server to measure client ceiling
  -h, --help              Show this help text

Exit codes:
  0  Success (no integrity errors)
  1  Runtime or connection error
  2  Invalid arguments
  3  Reader integrity error (missing, duplicate, out-of-order, or corrupt record)
  4  Catchup deadline reached before all queues finished reading"
    );
}

fn parse_size_bytes(raw: &str) -> Result<usize, String> {
    let s = raw.trim();
    if s.is_empty() {
        return Err("empty size".into());
    }
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let num: u64 = s[..split]
        .parse()
        .map_err(|_| format!("invalid size: {raw:?}"))?;
    let unit = s[split..].trim().to_ascii_uppercase();
    let mult: u64 = match unit.as_str() {
        "" | "B" => 1,
        "K" | "KB" | "KIB" => 1024,
        "M" | "MB" | "MIB" => 1024 * 1024,
        _ => return Err(format!("unknown size suffix in {raw:?}")),
    };
    let bytes = num
        .checked_mul(mult)
        .and_then(|v| usize::try_from(v).ok())
        .ok_or_else(|| format!("size overflow: {raw:?}"))?;
    Ok(bytes)
}

fn parse_args<I: IntoIterator<Item = String>>(args: I) -> Result<Option<Config>, String> {
    let mut servers: Vec<String> = Vec::new();
    let mut key_file: Option<PathBuf> = None;
    let mut seed_raw: Option<String> = None;
    let mut ca_file: Option<PathBuf> = None;
    let mut connections: usize = 1;
    let mut queues: usize = 1;
    let mut queue_prefix = "bench".to_owned();
    let mut size_bytes: usize = 100;
    let mut rate_per_sec: f64 = 1000.0;
    let mut warmup_s: f64 = 10.0;
    let mut duration_s: f64 = 60.0;
    let mut with_ids = false;
    let mut follow = false;
    let mut replay: usize = 0;
    let mut max_inflight_override: Option<usize> = None;
    let mut timeout_s: f64 = 10.0;
    let mut catchup_s: f64 = 15.0;
    let mut stub = false;

    let mut iter = args.into_iter();
    let _bin = iter.next();
    while let Some(arg) = iter.next() {
        match arg.as_str() {
            "-h" | "--help" => return Ok(None),
            "--server" | "--servers" => {
                let v = iter
                    .next()
                    .ok_or_else(|| format!("missing value for {arg}"))?;
                for part in v.split(',') {
                    let trimmed = part.trim();
                    if !trimmed.is_empty() {
                        servers.push(trimmed.to_owned());
                    }
                }
            }
            "--key" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --key".to_owned())?;
                key_file = Some(PathBuf::from(v));
            }
            "--seed" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --seed".to_owned())?;
                seed_raw = Some(v);
            }
            "--ca" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --ca".to_owned())?;
                ca_file = Some(PathBuf::from(v));
            }
            "--connections" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --connections".to_owned())?;
                connections = v
                    .parse()
                    .map_err(|_| format!("invalid --connections: {v:?}"))?;
            }
            "--queues" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --queues".to_owned())?;
                queues = v.parse().map_err(|_| format!("invalid --queues: {v:?}"))?;
            }
            "--queue-prefix" => {
                queue_prefix = iter
                    .next()
                    .ok_or_else(|| "missing value for --queue-prefix".to_owned())?;
            }
            "--size" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --size".to_owned())?;
                size_bytes = parse_size_bytes(&v)?;
            }
            "--rate" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --rate".to_owned())?;
                rate_per_sec = v.parse().map_err(|_| format!("invalid --rate: {v:?}"))?;
            }
            "--warmup" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --warmup".to_owned())?;
                warmup_s = v.parse().map_err(|_| format!("invalid --warmup: {v:?}"))?;
            }
            "--duration" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --duration".to_owned())?;
                duration_s = v
                    .parse()
                    .map_err(|_| format!("invalid --duration: {v:?}"))?;
            }
            "--ids" => with_ids = true,
            "--no-ids" => with_ids = false,
            "--follow" => follow = true,
            "--replay" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --replay".to_owned())?;
                replay = v.parse().map_err(|_| format!("invalid --replay: {v:?}"))?;
            }
            "--max-inflight" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --max-inflight".to_owned())?;
                max_inflight_override = Some(
                    v.parse()
                        .map_err(|_| format!("invalid --max-inflight: {v:?}"))?,
                );
            }
            "--timeout" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --timeout".to_owned())?;
                timeout_s = v.parse().map_err(|_| format!("invalid --timeout: {v:?}"))?;
            }
            "--catchup" => {
                let v = iter
                    .next()
                    .ok_or_else(|| "missing value for --catchup".to_owned())?;
                catchup_s = v.parse().map_err(|_| format!("invalid --catchup: {v:?}"))?;
            }
            "--stub" => stub = true,
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    if !stub
        && servers.is_empty()
        && let Ok(env_servers) = env::var("AUTOBUS_SERVER")
    {
        for part in env_servers.split(',') {
            let trimmed = part.trim();
            if !trimmed.is_empty() {
                servers.push(trimmed.to_owned());
            }
        }
    }
    if key_file.is_none()
        && seed_raw.is_none()
        && let Ok(env_key) = env::var("AUTOBUS_KEY")
        && !env_key.trim().is_empty()
    {
        key_file = Some(PathBuf::from(env_key));
    }
    if ca_file.is_none()
        && let Ok(env_ca) = env::var("AUTOBUS_CA")
        && !env_ca.trim().is_empty()
    {
        ca_file = Some(PathBuf::from(env_ca));
    }

    if !stub && servers.is_empty() {
        return Err("at least one --server URL is required (or pass --stub)".into());
    }
    if connections == 0 {
        return Err("--connections must be at least 1".into());
    }
    if queues == 0 {
        return Err("--queues must be at least 1".into());
    }
    if !rate_per_sec.is_finite() || rate_per_sec <= 0.0 {
        return Err("--rate must be a positive finite number".into());
    }
    if !warmup_s.is_finite() || warmup_s < 0.0 {
        return Err("--warmup must be >= 0".into());
    }
    if !duration_s.is_finite() || duration_s <= 0.0 {
        return Err("--duration must be > 0".into());
    }
    if !timeout_s.is_finite() || timeout_s <= 0.0 {
        return Err("--timeout must be > 0".into());
    }
    if !catchup_s.is_finite() || catchup_s <= 0.0 {
        return Err("--catchup must be > 0".into());
    }
    if (follow || replay > 0) && size_bytes < PAYLOAD_HEADER_LEN {
        return Err(format!(
            "--size must be at least {PAYLOAD_HEADER_LEN} bytes when --follow or --replay is enabled"
        ));
    }

    // Validate generated queue names up front.
    for q in 0..queues {
        let name = format!("{queue_prefix}.{q}");
        QueueName::new(&name).map_err(|e| format!("invalid queue name {name:?}: {e}"))?;
    }

    let seed = if stub {
        None
    } else if let Some(raw) = seed_raw {
        Some(NKeySeed::parse(raw.trim()).map_err(|e| format!("invalid --seed: {e}"))?)
    } else if let Some(path) = key_file {
        Some(
            NKeySeed::from_file(&path)
                .map_err(|e| format!("failed to load --key {}: {e}", path.display()))?,
        )
    } else {
        return Err("--key FILE or --seed SEED is required (unless --stub is set)".into());
    };

    let ca_pem = match ca_file {
        Some(path) => Some(
            fs::read(&path).map_err(|e| format!("failed to read --ca {}: {e}", path.display()))?,
        ),
        None => None,
    };

    let byte_cap_msgs = (DEFAULT_MAX_INFLIGHT_BYTES / size_bytes.max(1)).max(1);
    let default_inflight = DEFAULT_MAX_INFLIGHT_MSGS.min(byte_cap_msgs);
    let max_inflight_per_conn = match max_inflight_override {
        Some(0) => return Err("--max-inflight must be at least 1".into()),
        Some(n) => n,
        None => default_inflight,
    };

    Ok(Some(Config {
        servers,
        seed,
        ca_pem,
        connections,
        queues,
        queue_prefix,
        size_bytes,
        rate_per_sec,
        warmup_s,
        duration_s,
        with_ids,
        follow,
        replay,
        max_inflight_per_conn,
        timeout_s,
        catchup_s,
        stub,
    }))
}

/// Computes the scheduled due offset in nanoseconds from `run_start` for
/// record `k` (`0, 1, ...`) owned by connection `conn_idx` (`0..connections`).
#[inline]
fn due_ns_for(conn_idx: usize, k: u64, connections: usize, rate_per_sec: f64) -> u64 {
    let global_idx = (conn_idx as u128) + (k as u128) * (connections as u128);
    ((global_idx as f64) * 1_000_000_000.0 / rate_per_sec).trunc() as u64
}

/// Returns `(first_measured_k, end_k)` for connection `conn_idx`:
/// - `k < first_measured_k` are warmup records (`due_ns < warmup_ns`),
/// - `first_measured_k <= k < end_k` are measured records (`warmup_ns <= due_ns < end_ns`),
/// - `k >= end_k` are past the run end (`due_ns >= end_ns`).
fn conn_schedule_bounds(
    conn_idx: usize,
    connections: usize,
    rate_per_sec: f64,
    warmup_ns: u64,
    end_ns: u64,
) -> (u64, u64) {
    let first_k_at_or_above = |target_ns: u64| -> u64 {
        let est_global = ((target_ns as f64) * rate_per_sec / 1_000_000_000.0).floor() as u128;
        let mut k = (est_global.saturating_sub(conn_idx as u128) / (connections as u128)) as u64;
        while k > 0 && due_ns_for(conn_idx, k - 1, connections, rate_per_sec) >= target_ns {
            k -= 1;
        }
        while due_ns_for(conn_idx, k, connections, rate_per_sec) < target_ns {
            k += 1;
        }
        k
    };
    let first_measured_k = first_k_at_or_above(warmup_ns);
    let end_k = first_k_at_or_above(end_ns);
    (first_measured_k, end_k.max(first_measured_k))
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct RecordHeader {
    run_id: u64,
    conn_id: u32,
    q_seq: u64,
    due_ns: u64,
}

fn build_payload(template: &[u8], header: RecordHeader) -> Bytes {
    let len = template.len();
    let mut buf = BytesMut::with_capacity(len);
    if len >= PAYLOAD_HEADER_LEN {
        buf.put_slice(&PAYLOAD_MAGIC);
        buf.put_u64_le(header.run_id);
        buf.put_u32_le(header.conn_id);
        buf.put_u64_le(header.q_seq);
        buf.put_u64_le(header.due_ns);
        buf.put_slice(&template[PAYLOAD_HEADER_LEN..]);
    } else {
        buf.put_slice(template);
    }
    buf.freeze()
}

fn parse_header(payload: &[u8]) -> Option<RecordHeader> {
    if payload.len() < PAYLOAD_HEADER_LEN || payload[..4] != PAYLOAD_MAGIC {
        return None;
    }
    Some(RecordHeader {
        run_id: u64::from_le_bytes(payload[4..12].try_into().expect("run_id")),
        conn_id: u32::from_le_bytes(payload[12..16].try_into().expect("conn_id")),
        q_seq: u64::from_le_bytes(payload[16..24].try_into().expect("q_seq")),
        due_ns: u64::from_le_bytes(payload[24..32].try_into().expect("due_ns")),
    })
}

fn rotated_servers(servers: &[String], start_idx: usize) -> Vec<String> {
    let n = servers.len();
    (0..n)
        .map(|i| servers[(start_idx + i) % n].clone())
        .collect()
}

fn push_capped_error(errors: &mut Vec<String>, msg: String) {
    if errors.len() < MAX_INTEGRITY_ERROR_SAMPLES {
        errors.push(msg);
    }
}

fn is_position_strictly_after(prev: Position, next: Position) -> bool {
    if prev.generation() != next.generation() {
        return true;
    }
    (next.epoch(), next.offset()) > (prev.epoch(), prev.offset())
}

fn cursor_at_or_past(cur: Cursor, target: Cursor) -> bool {
    if cur.generation() != target.generation() {
        return false;
    }
    let rank = |c: Cursor| match c {
        Cursor::GenerationStart(_) => (0u32, 0u8, 0u64),
        Cursor::At { epoch, offset, .. } => (epoch.get(), 0, offset.get()),
        Cursor::EpochEnd { epoch, .. } => (epoch.get(), 1, 0),
    };
    rank(cur) >= rank(target)
}

struct PubOutcome {
    conn_gen: u64,
    measured: bool,
    queue_idx: usize,
    q_seq: u64,
    due_at: Instant,
    finished_at: Instant,
    result: Result<bool, ClientError>,
}

fn record_writer_outcome<T>(
    outcome: PubOutcome,
    track_acked_bits: bool,
    stats: &mut WriterStats,
    client: &mut Option<(u64, T)>,
) {
    match outcome.result {
        Ok(duplicate) => {
            if track_acked_bits {
                stats.acked_bits[outcome.queue_idx].insert(outcome.q_seq);
            }
            if duplicate {
                stats.unexpected_duplicates += 1;
            }
            if outcome.measured {
                stats.acknowledged += 1;
                let lat_us = outcome
                    .finished_at
                    .saturating_duration_since(outcome.due_at)
                    .as_micros() as u64;
                stats.latency.record_us(lat_us);
            }
        }
        Err(ClientError::Server(env)) => {
            if outcome.measured {
                let reason = if env.error.reason.is_empty() {
                    format!("http_{}", env.error.code)
                } else {
                    env.error.reason.clone()
                };
                *stats.refused.entry(reason).or_insert(0) += 1;
            }
        }
        Err(ClientError::ServerErr(_)) => {
            if outcome.measured {
                *stats.refused.entry("server_err".to_owned()).or_insert(0) += 1;
            }
        }
        Err(ClientError::Disconnected(_) | ClientError::ServiceUnavailable(_)) => {
            if outcome.measured {
                stats.unanswered += 1;
            }
            if client
                .as_ref()
                .is_some_and(|(conn_gen, _)| *conn_gen == outcome.conn_gen)
            {
                *client = None;
            }
        }
        Err(_) => {
            if outcome.measured {
                stats.unanswered += 1;
            }
        }
    }
}

struct WriterStats {
    due: u64,
    sent: u64,
    acknowledged: u64,
    refused: BTreeMap<String, u64>,
    unanswered: u64,
    unexpected_duplicates: u64,
    latency: Histogram,
    /// `acked_bits[q]` tracks every acknowledged `q_seq` (warmup + measured)
    /// sent by this connection to queue `q`.
    acked_bits: Vec<SeqSet>,
}

#[derive(Clone)]
struct WriterShared {
    servers: Vec<String>,
    seed: NKeySeed,
    ca_pem: Option<Vec<u8>>,
    queues: Arc<Vec<QueueName>>,
    template: Arc<Vec<u8>>,
    run_id: u64,
    connections: usize,
    rate_per_sec: f64,
    with_ids: bool,
    max_inflight: usize,
    timeout: Duration,
    run_start: Instant,
    measure_start: Instant,
    warmup_ns: u64,
    end_ns: u64,
    measure_end: Instant,
    track_acked_bits: bool,
}

async fn run_writer(conn_idx: usize, initial_client: Client, shared: WriterShared) -> WriterStats {
    let q_count = shared.queues.len();
    let (first_measured_k, end_k) = conn_schedule_bounds(
        conn_idx,
        shared.connections,
        shared.rate_per_sec,
        shared.warmup_ns,
        shared.end_ns,
    );
    let mut stats = WriterStats {
        due: end_k - first_measured_k,
        sent: 0,
        acknowledged: 0,
        refused: BTreeMap::new(),
        unanswered: 0,
        unexpected_duplicates: 0,
        latency: Histogram::new(),
        acked_bits: if shared.track_acked_bits {
            vec![SeqSet::default(); q_count]
        } else {
            Vec::new()
        },
    };

    let mut next_conn_gen: u64 = 1;
    let mut client: Option<(u64, Arc<Client>)> = Some((next_conn_gen, Arc::new(initial_client)));
    let mut inflight: JoinSet<PubOutcome> = JoinSet::new();
    let mut next_k: u64 = 0;
    let mut conn_q_seq: Vec<u64> = vec![0; q_count];
    let mut reconnect_attempts: usize = 0;

    loop {
        if next_k >= end_k || Instant::now() >= shared.measure_end {
            break;
        }

        // Drain any already-completed in-flight tasks without blocking.
        while let Some(joined) = inflight.try_join_next() {
            match joined {
                Ok(outcome) => {
                    record_writer_outcome(outcome, shared.track_acked_bits, &mut stats, &mut client)
                }
                Err(_) => stats.unanswered += 1,
            }
        }

        if client.is_none() {
            // Reconnect before sending more, while draining any still-finishing
            // replies and respecting `measure_end`.
            let backoff = Duration::from_millis((50u64 << reconnect_attempts.min(4)).min(500));
            if reconnect_attempts > 0 {
                let wake = (Instant::now() + backoff).min(shared.measure_end);
                tokio::select! {
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(wake)) => {}
                    Some(joined) = inflight.join_next(), if !inflight.is_empty() => {
                        if let Ok(outcome) = joined {
                            record_writer_outcome(
                                outcome,
                                shared.track_acked_bits,
                                &mut stats,
                                &mut client,
                            );
                        }
                    }
                }
            }
            if Instant::now() >= shared.measure_end {
                break;
            }
            reconnect_attempts = reconnect_attempts.saturating_add(1);
            let cfg = ClientConfig {
                servers: rotated_servers(&shared.servers, conn_idx + reconnect_attempts),
                seed: shared.seed.clone(),
                ca_pem: shared.ca_pem.clone(),
                request_timeout: shared.timeout,
                verbose: false,
                dialer: None,
            };
            let dial_deadline = (Instant::now() + shared.timeout).min(shared.measure_end);
            match Client::connect_with_deadline(cfg, Some(dial_deadline.into())).await {
                Ok(c) => {
                    next_conn_gen = next_conn_gen.wrapping_add(1);
                    client = Some((next_conn_gen, Arc::new(c)));
                    reconnect_attempts = 0;
                }
                Err(_) => continue,
            }
        }

        let now = Instant::now();
        if now >= shared.measure_end {
            break;
        }
        // Unsent warmup records never spill into and starve the measured window.
        if next_k < first_measured_k && now >= shared.measure_start {
            next_k = first_measured_k;
            if next_k >= end_k {
                break;
            }
        }
        let due_ns = due_ns_for(conn_idx, next_k, shared.connections, shared.rate_per_sec);
        let due_at = shared.run_start + Duration::from_nanos(due_ns);

        if inflight.len() >= shared.max_inflight {
            tokio::select! {
                Some(joined) = inflight.join_next() => {
                    match joined {
                        Ok(outcome) => record_writer_outcome(
                            outcome,
                            shared.track_acked_bits,
                            &mut stats,
                            &mut client,
                        ),
                        Err(_) => stats.unanswered += 1,
                    }
                }
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(shared.measure_end)) => {
                    break;
                }
            }
            continue;
        }

        if now < due_at {
            let sleep_to = due_at.min(shared.measure_end);
            tokio::select! {
                _ = tokio::time::sleep_until(tokio::time::Instant::from_std(sleep_to)) => {}
                Some(joined) = inflight.join_next(), if !inflight.is_empty() => {
                    match joined {
                        Ok(outcome) => record_writer_outcome(
                            outcome,
                            shared.track_acked_bits,
                            &mut stats,
                            &mut client,
                        ),
                        Err(_) => stats.unanswered += 1,
                    }
                }
            }
            continue;
        }

        // Fire all records due right now while capacity remains.
        let Some((active_conn_gen, active_client)) = client
            .as_ref()
            .map(|(gen_num, c)| (*gen_num, Arc::clone(c)))
        else {
            continue;
        };
        while next_k < end_k && inflight.len() < shared.max_inflight {
            let now = Instant::now();
            if now >= shared.measure_end {
                break;
            }
            if next_k < first_measured_k && now >= shared.measure_start {
                next_k = first_measured_k;
                if next_k >= end_k {
                    break;
                }
            }
            let cur_due_ns = due_ns_for(conn_idx, next_k, shared.connections, shared.rate_per_sec);
            let cur_due_at = shared.run_start + Duration::from_nanos(cur_due_ns);
            if now < cur_due_at {
                break;
            }
            let measured = next_k >= first_measured_k;
            let queue_idx = (conn_idx + (next_k as usize)) % q_count;
            let q_seq = conn_q_seq[queue_idx];
            conn_q_seq[queue_idx] += 1;

            let payload = build_payload(
                &shared.template,
                RecordHeader {
                    run_id: shared.run_id,
                    conn_id: conn_idx as u32,
                    q_seq,
                    due_ns: cur_due_ns,
                },
            );
            let msg_id = shared.with_ids.then(|| {
                format!(
                    "{:016x}-{}-{}-{}",
                    shared.run_id, conn_idx, queue_idx, q_seq
                )
            });
            let req = ClientPublish {
                queue: shared.queues[queue_idx].clone(),
                payload,
                msg_id,
                expected_generation: None,
                min_dedup_ms: None,
                headers: Vec::new(),
            };
            if measured {
                stats.sent += 1;
            }
            let c = Arc::clone(&active_client);
            let timeout = shared.timeout;
            inflight.spawn(async move {
                let res = c
                    .publish_with_timeout(&req, timeout)
                    .await
                    .map(|r| r.duplicate);
                PubOutcome {
                    conn_gen: active_conn_gen,
                    measured,
                    queue_idx,
                    q_seq,
                    due_at: cur_due_at,
                    finished_at: Instant::now(),
                    result: res,
                }
            });
            next_k += 1;
        }
    }

    // Drain all sent in-flight requests up to the request timeout plus small slack.
    let drain_deadline = Instant::now() + shared.timeout + Duration::from_secs(1);
    while !inflight.is_empty() {
        let now = Instant::now();
        if now >= drain_deadline {
            inflight.abort_all();
            while let Some(joined) = inflight.join_next().await {
                if let Ok(outcome) = joined {
                    record_writer_outcome(
                        outcome,
                        shared.track_acked_bits,
                        &mut stats,
                        &mut client,
                    );
                } else {
                    stats.unanswered += 1;
                }
            }
            break;
        }
        tokio::select! {
            Some(joined) = inflight.join_next() => {
                match joined {
                    Ok(outcome) => record_writer_outcome(
                        outcome,
                        shared.track_acked_bits,
                        &mut stats,
                        &mut client,
                    ),
                    Err(_) => stats.unanswered += 1,
                }
            }
            _ = tokio::time::sleep_until(tokio::time::Instant::from_std(drain_deadline)) => {
                inflight.abort_all();
            }
        }
    }

    if let Some((_, c)) = client.take()
        && let Ok(owned) = Arc::try_unwrap(c)
    {
        owned.close().await;
    }

    stats
}

#[derive(Clone)]
struct SharedReaderClient {
    inner: Arc<RwLock<Client>>,
    permits: Arc<Semaphore>,
    servers: Vec<String>,
    seed: NKeySeed,
    ca_pem: Option<Vec<u8>>,
    timeout: Duration,
}

impl SharedReaderClient {
    fn new(
        client: Client,
        servers: Vec<String>,
        seed: NKeySeed,
        ca_pem: Option<Vec<u8>>,
        timeout: Duration,
    ) -> Self {
        Self {
            inner: Arc::new(RwLock::new(client)),
            permits: Arc::new(Semaphore::new(MAX_READS_PER_SHARED_CLIENT)),
            servers,
            seed,
            ca_pem,
            timeout,
        }
    }

    async fn read_batch(
        &self,
        queue: &QueueName,
        request: &ReadRequestPayload,
        input_cursor: Option<Cursor>,
        max_items: u32,
        max_bytes: u64,
    ) -> Result<autobus_nats::VerifiedBatch, ClientError> {
        let _permit = self.permits.acquire().await.expect("reader semaphore");
        let guard = self.inner.read().await;
        guard
            .read_batch(queue, request, input_cursor, max_items, max_bytes)
            .await
    }

    async fn reconnect(&self, attempt: usize) {
        let mut guard = self.inner.write().await;
        let cfg = ClientConfig {
            servers: rotated_servers(&self.servers, attempt),
            seed: self.seed.clone(),
            ca_pem: self.ca_pem.clone(),
            request_timeout: self.timeout,
            verbose: false,
            dialer: None,
        };
        if let Ok(fresh) = Client::connect(cfg).await {
            let old = std::mem::replace(&mut *guard, fresh);
            old.close().await;
        }
    }
}

/// Pure per-queue reader verification state (shared by followers, replay passes,
/// and unit tests).
#[derive(Debug)]
struct QueueVerifier {
    queue_name: String,
    run_id: u64,
    expected_size: usize,
    seen_bits: Vec<SeqSet>,
    last_pos: Option<Position>,
    records_total: u64,
    hasher: Sha256,
    duplicates: u64,
    order_errors: u64,
    gaps: u64,
    trimmed_gaps: u64,
    errors: Vec<String>,
}

impl QueueVerifier {
    fn new(queue_name: String, run_id: u64, expected_size: usize, connections: usize) -> Self {
        Self {
            queue_name,
            run_id,
            expected_size,
            seen_bits: vec![SeqSet::default(); connections],
            last_pos: None,
            records_total: 0,
            hasher: Sha256::new(),
            duplicates: 0,
            order_errors: 0,
            gaps: 0,
            trimmed_gaps: 0,
            errors: Vec::new(),
        }
    }

    fn observe_gap(&mut self, kind: GapKind, detail: &str) {
        if kind == GapKind::Trimmed {
            self.trimmed_gaps += 1;
        } else {
            self.gaps += 1;
            push_capped_error(
                &mut self.errors,
                format!("queue {} unexpected gap: {detail}", self.queue_name),
            );
        }
    }

    /// Verifies one record and returns its decoded `RecordHeader` if it belongs
    /// to this run (`run_id` matches).
    fn observe_record(&mut self, pos: Position, payload: &[u8]) -> Option<RecordHeader> {
        if let Some(prev) = self.last_pos
            && !is_position_strictly_after(prev, pos)
        {
            self.order_errors += 1;
            push_capped_error(
                &mut self.errors,
                format!(
                    "queue {} out-of-order position: prev={:?} next={:?}",
                    self.queue_name, prev, pos
                ),
            );
        }
        self.last_pos = Some(pos);
        self.records_total += 1;

        self.hasher.update(pos.generation().0);
        self.hasher.update(pos.epoch().get().to_le_bytes());
        self.hasher.update(pos.offset().get().to_le_bytes());
        self.hasher.update((payload.len() as u64).to_le_bytes());
        let prefix_len = payload.len().min(PAYLOAD_HEADER_LEN);
        self.hasher.update(&payload[..prefix_len]);

        let hdr = parse_header(payload)?;
        if hdr.run_id != self.run_id {
            return None;
        }
        if payload.len() != self.expected_size {
            self.order_errors += 1;
            push_capped_error(
                &mut self.errors,
                format!(
                    "queue {} corrupt payload size for conn={} seq={}: expected {} got {}",
                    self.queue_name,
                    hdr.conn_id,
                    hdr.q_seq,
                    self.expected_size,
                    payload.len()
                ),
            );
            return None;
        }
        let conn = hdr.conn_id as usize;
        if conn >= self.seen_bits.len() {
            self.order_errors += 1;
            push_capped_error(
                &mut self.errors,
                format!(
                    "queue {} invalid conn_id {} in header",
                    self.queue_name, hdr.conn_id
                ),
            );
            return None;
        }
        if !self.seen_bits[conn].insert(hdr.q_seq) {
            self.duplicates += 1;
            push_capped_error(
                &mut self.errors,
                format!(
                    "queue {} duplicate record conn={} seq={} at {:?}",
                    self.queue_name, hdr.conn_id, hdr.q_seq, pos
                ),
            );
        }
        Some(hdr)
    }

    fn current_hash(&self) -> [u8; 32] {
        self.hasher.clone().finalize().into()
    }

    fn missing_against(&self, expected_per_conn: &[SeqSet]) -> u64 {
        if self.trimmed_gaps > 0 {
            return 0;
        }
        self.seen_bits
            .iter()
            .zip(expected_per_conn)
            .map(|(seen, exp)| seen.count_missing_from(exp))
            .sum()
    }

    fn acked_seen_against(&self, expected_per_conn: &[SeqSet]) -> u64 {
        self.seen_bits
            .iter()
            .zip(expected_per_conn)
            .map(|(seen, exp)| exp.len().saturating_sub(seen.count_missing_from(exp)))
            .sum()
    }
}

fn total_expected(expected_per_conn: &[SeqSet]) -> u64 {
    expected_per_conn.iter().map(SeqSet::len).sum()
}

#[derive(Clone, Debug)]
struct PassCheckpoint {
    count: u64,
    last_pos: Position,
    hash: [u8; 32],
}

/// Writers hand this to readers once all publishers have finished and drained.
#[derive(Clone)]
struct WritersDone {
    finished_at: Instant,
    /// `acked_by_queue[q][c]` holds every acknowledged `q_seq` sent by conn `c`
    /// to queue `q`.
    acked_by_queue: Arc<Vec<Vec<SeqSet>>>,
}

#[derive(Clone, Debug)]
struct UnfinishedQueue {
    queue_idx: usize,
    queue_name: String,
    read: u64,
    expected: u64,
}

struct FollowerOutcome {
    measured_records: u64,
    missing: u64,
    duplicates: u64,
    order_errors: u64,
    gaps: u64,
    trimmed_gaps: u64,
    unfinished: Option<UnfinishedQueue>,
    latency: Histogram,
    errors: Vec<String>,
}

async fn wait_catchup_deadline(
    writers_done_rx: &mut watch::Receiver<Option<WritersDone>>,
    catchup_timeout: Duration,
) {
    let finished_at = loop {
        if let Some(done) = writers_done_rx.borrow().as_ref() {
            break done.finished_at;
        }
        if writers_done_rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    let deadline = finished_at + catchup_timeout;
    tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)).await;
}

async fn sleep_until_or_deadline(dur: Duration, stop_at: Option<Instant>) -> bool {
    if let Some(deadline) = stop_at {
        let now = Instant::now();
        if now >= deadline {
            return false;
        }
        let wake = (now + dur).min(deadline);
        tokio::time::sleep_until(tokio::time::Instant::from_std(wake)).await;
        Instant::now() < deadline
    } else {
        tokio::time::sleep(dur).await;
        true
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_follower(
    queue_idx: usize,
    queue: QueueName,
    initial_cursor: Cursor,
    client: SharedReaderClient,
    run_id: u64,
    expected_size: usize,
    connections: usize,
    run_start: Instant,
    warmup_ns: u64,
    end_ns: u64,
    max_read_bytes: u64,
    catchup_timeout: Duration,
    writers_done_rx: watch::Receiver<Option<WritersDone>>,
) -> FollowerOutcome {
    let mut cursor = initial_cursor;
    let mut verifier = QueueVerifier::new(queue.to_string(), run_id, expected_size, connections);
    let mut latency = Histogram::new();
    let mut measured_records = 0u64;
    let mut reconnect_attempt = 0usize;
    let mut saw_empty_after_done = false;
    let mut aborted_on_error = false;

    let mut deadline_rx = writers_done_rx.clone();
    let deadline_fut = wait_catchup_deadline(&mut deadline_rx, catchup_timeout);
    tokio::pin!(deadline_fut);

    loop {
        let done_snapshot = writers_done_rx.borrow().clone();
        let wait_ms = if let Some(ref done) = done_snapshot {
            let deadline = done.finished_at + catchup_timeout;
            let missing_now = verifier.missing_against(&done.acked_by_queue[queue_idx]);
            if missing_now == 0 && saw_empty_after_done {
                break;
            }
            if Instant::now() >= deadline {
                break;
            }
            if missing_now == 0 {
                0
            } else {
                let rem_ms = deadline
                    .saturating_duration_since(Instant::now())
                    .as_millis() as u64;
                rem_ms.saturating_sub(20).min(50)
            }
        } else {
            ((catchup_timeout.as_millis() as u64) / 4).clamp(10, 500)
        };

        let req = ReadRequestPayload {
            after: Some(cursor.to_string()),
            start_time: None,
            tail: None,
            batch: Some(1_000),
            max_bytes: None,
            wait_ms: Some(wait_ms),
        };
        let batch_res = tokio::select! {
            biased;
            () = &mut deadline_fut => break,
            res = client.read_batch(&queue, &req, Some(cursor), 1_000, max_read_bytes) => res,
        };
        match batch_res {
            Ok(batch) => {
                let recv_now = Instant::now();
                reconnect_attempt = 0;
                cursor = batch.next_after;
                if batch.items.is_empty() {
                    if let Some(ref done) = done_snapshot {
                        saw_empty_after_done = true;
                        let missing_now = verifier.missing_against(&done.acked_by_queue[queue_idx]);
                        if missing_now == 0 {
                            break;
                        }
                        if wait_ms == 0 {
                            tokio::select! {
                                biased;
                                () = &mut deadline_fut => break,
                                () = tokio::time::sleep(Duration::from_millis(25)) => {}
                            }
                        }
                    }
                    continue;
                }
                saw_empty_after_done = false;
                for item in batch.items {
                    match item {
                        VerifiedItem::Gap(gap) => {
                            verifier.observe_gap(gap.kind, &format!("{gap:?}"));
                        }
                        VerifiedItem::Record(rec) => {
                            if let Some(hdr) = verifier.observe_record(rec.position, &rec.payload)
                                && hdr.due_ns >= warmup_ns
                                && hdr.due_ns < end_ns
                            {
                                let due_at = run_start + Duration::from_nanos(hdr.due_ns);
                                let lat_us =
                                    recv_now.saturating_duration_since(due_at).as_micros() as u64;
                                latency.record_us(lat_us);
                                measured_records += 1;
                            }
                        }
                    }
                }
            }
            Err(ClientError::BatchVerify(err)) => {
                if matches!(err, autobus_nats::BatchVerifyError::MissingEob) {
                    reconnect_attempt += 1;
                    tokio::select! {
                        biased;
                        () = &mut deadline_fut => break,
                        () = async {
                            client.reconnect(reconnect_attempt).await;
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        } => {}
                    }
                } else {
                    verifier.order_errors += 1;
                    push_capped_error(
                        &mut verifier.errors,
                        format!("follower {queue} batch verify error: {err}"),
                    );
                }
            }
            Err(ClientError::Server(env)) if env.error.retryable => {
                tokio::select! {
                    biased;
                    () = &mut deadline_fut => break,
                    () = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
            }
            Err(ClientError::Server(env)) => {
                verifier.order_errors += 1;
                push_capped_error(
                    &mut verifier.errors,
                    format!(
                        "follower {queue} server error {} ({}): {}",
                        env.error.code, env.error.reason, env.error.description
                    ),
                );
                aborted_on_error = true;
                break;
            }
            Err(_) => {
                reconnect_attempt += 1;
                tokio::select! {
                    biased;
                    () = &mut deadline_fut => break,
                    () = async {
                        client.reconnect(reconnect_attempt).await;
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    } => {}
                }
            }
        }
    }

    let mut missing = 0u64;
    let mut unfinished = None;
    if !aborted_on_error && let Some(done) = writers_done_rx.borrow().as_ref() {
        let expected_sets = &done.acked_by_queue[queue_idx];
        let missing_now = verifier.missing_against(expected_sets);
        if saw_empty_after_done {
            if missing_now > 0 {
                missing = missing_now;
                push_capped_error(
                    &mut verifier.errors,
                    format!("follower {queue} missing {missing} acknowledged record(s)"),
                );
            }
        } else {
            unfinished = Some(UnfinishedQueue {
                queue_idx,
                queue_name: queue.to_string(),
                read: verifier.acked_seen_against(expected_sets),
                expected: total_expected(expected_sets),
            });
        }
    }

    FollowerOutcome {
        measured_records,
        missing,
        duplicates: verifier.duplicates,
        order_errors: verifier.order_errors,
        gaps: verifier.gaps,
        trimmed_gaps: verifier.trimmed_gaps,
        unfinished,
        latency,
        errors: verifier.errors,
    }
}

struct ReplayOutcome {
    passes: u64,
    measured_records: u64,
    measured_bytes: u64,
    missing: u64,
    duplicates: u64,
    order_errors: u64,
    gaps: u64,
    trimmed_gaps: u64,
    unfinished: Vec<UnfinishedQueue>,
    errors: Vec<String>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PassExit {
    Completed,
    ReachedEndIncomplete,
    DeadlineExpired,
    AbortedOnError,
}

struct ReplayPassCtx<'a> {
    reader_idx: usize,
    queues: &'a [QueueName],
    client: &'a SharedReaderClient,
    run_id: u64,
    expected_size: usize,
    connections: usize,
    measure_start: Instant,
    measure_end: Instant,
    max_read_bytes: u64,
}

enum ReplayPassMode<'a> {
    /// Active pass while writers are appending: snapshot the current tail so
    /// the pass ends instead of chasing live writers.
    Active,
    /// Final verification pass after writers drained: read until empty and
    /// wait up to deadline for every acknowledged record to be released.
    Final(&'a [SeqSet]),
}

async fn run_one_replay_pass(
    ctx: &ReplayPassCtx<'_>,
    queue_idx: usize,
    checkpoints: &mut [Vec<PassCheckpoint>],
    outcome: &mut ReplayOutcome,
    reconnect_attempt: &mut usize,
    stop_at: Option<Instant>,
    mode: ReplayPassMode<'_>,
) -> (PassExit, QueueVerifier) {
    let queue = &ctx.queues[queue_idx];
    let prev_cps = &checkpoints[queue_idx];
    let mut cursor: Option<Cursor> = None;
    let mut verifier = QueueVerifier::new(
        queue.to_string(),
        ctx.run_id,
        ctx.expected_size,
        ctx.connections,
    );
    let mut cp_idx = 0usize;
    let mut saw_empty = false;

    let mut pass_end: Option<Cursor> = None;
    let expected_acked = match mode {
        ReplayPassMode::Active => None,
        ReplayPassMode::Final(acked) => Some(acked),
    };
    if matches!(mode, ReplayPassMode::Active) {
        if let Some(deadline) = stop_at
            && Instant::now() >= deadline
        {
            return (PassExit::DeadlineExpired, verifier);
        }
        let tail_req = ReadRequestPayload {
            after: None,
            start_time: None,
            tail: Some(true),
            batch: Some(1),
            max_bytes: None,
            wait_ms: Some(0),
        };
        let tail_fut = ctx
            .client
            .read_batch(queue, &tail_req, None, 1, ctx.max_read_bytes);
        let tail_res = match stop_at {
            Some(deadline) => {
                match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), tail_fut)
                    .await
                {
                    Ok(res) => res,
                    Err(_) => return (PassExit::DeadlineExpired, verifier),
                }
            }
            None => tail_fut.await,
        };
        match tail_res {
            Ok(batch) => {
                *reconnect_attempt = 0;
                // A freshly rebooted node or an unrecovered superseded epoch can
                // temporarily report a tip at GenerationStart or behind an
                // earlier pass's watermark until commit/recovery catches up.
                if matches!(batch.next_after, Cursor::GenerationStart(_)) {
                    let wait = if prev_cps.is_empty() { 5 } else { 50 };
                    let _ = sleep_until_or_deadline(Duration::from_millis(wait), stop_at).await;
                    return (PassExit::DeadlineExpired, verifier);
                }
                if prev_cps
                    .last()
                    .is_some_and(|cp| !cursor_at_or_past(batch.next_after, cursor_at(cp.last_pos)))
                {
                    let _ = sleep_until_or_deadline(Duration::from_millis(50), stop_at).await;
                    return (PassExit::DeadlineExpired, verifier);
                }
                pass_end = Some(batch.next_after);
            }
            Err(ClientError::Server(env)) if env.error.retryable => {
                let _ = sleep_until_or_deadline(Duration::from_millis(50), stop_at).await;
                return (PassExit::DeadlineExpired, verifier);
            }
            Err(_) => {
                *reconnect_attempt += 1;
                if let Some(deadline) = stop_at {
                    let _ = tokio::time::timeout_at(
                        tokio::time::Instant::from_std(deadline),
                        ctx.client.reconnect(*reconnect_attempt),
                    )
                    .await;
                } else {
                    ctx.client.reconnect(*reconnect_attempt).await;
                }
                let _ = sleep_until_or_deadline(Duration::from_millis(50), stop_at).await;
                return (PassExit::DeadlineExpired, verifier);
            }
        }
    }

    let deadline_exit = |at_end: bool| {
        if at_end {
            PassExit::ReachedEndIncomplete
        } else {
            PassExit::DeadlineExpired
        }
    };

    let exit = loop {
        if let Some(deadline) = stop_at
            && Instant::now() >= deadline
        {
            break deadline_exit(saw_empty);
        }
        let req = ReadRequestPayload {
            after: cursor.map(|c| c.to_string()),
            start_time: None,
            tail: None,
            batch: Some(1_000),
            max_bytes: Some(ctx.max_read_bytes),
            wait_ms: None,
        };
        let read_fut = ctx
            .client
            .read_batch(queue, &req, cursor, 1_000, ctx.max_read_bytes);
        let read_res = match stop_at {
            Some(deadline) => {
                match tokio::time::timeout_at(tokio::time::Instant::from_std(deadline), read_fut)
                    .await
                {
                    Ok(res) => res,
                    Err(_) => break deadline_exit(saw_empty),
                }
            }
            None => read_fut.await,
        };
        match read_res {
            Ok(batch) => {
                *reconnect_attempt = 0;
                let now = Instant::now();
                let next_after = batch.next_after;
                cursor = Some(next_after);
                if batch.items.is_empty() {
                    saw_empty = true;
                    let behind_target =
                        pass_end.is_some_and(|end| !cursor_at_or_past(next_after, end));
                    let behind_prev = verifier.trimmed_gaps == 0
                        && prev_cps.last().is_some_and(|cp| {
                            !cursor_at_or_past(next_after, cursor_at(cp.last_pos))
                        });
                    let waiting_for_acked =
                        expected_acked.is_some_and(|exp| verifier.missing_against(exp) > 0);
                    if behind_target || behind_prev || waiting_for_acked {
                        if !sleep_until_or_deadline(Duration::from_millis(50), stop_at).await {
                            break PassExit::ReachedEndIncomplete;
                        }
                        continue;
                    }
                    break PassExit::Completed;
                }
                saw_empty = false;
                for item in batch.items {
                    match item {
                        VerifiedItem::Gap(gap) => {
                            verifier.observe_gap(gap.kind, &format!("{gap:?}"));
                        }
                        VerifiedItem::Record(rec) => {
                            verifier.observe_record(rec.position, &rec.payload);
                            if now >= ctx.measure_start && now < ctx.measure_end {
                                outcome.measured_records += 1;
                                outcome.measured_bytes += rec.payload.len() as u64;
                            }
                            if verifier.trimmed_gaps == 0 {
                                while cp_idx < prev_cps.len()
                                    && verifier.records_total == prev_cps[cp_idx].count
                                {
                                    let cp = &prev_cps[cp_idx];
                                    if rec.position != cp.last_pos
                                        || verifier.current_hash() != cp.hash
                                    {
                                        verifier.order_errors += 1;
                                        push_capped_error(
                                            &mut verifier.errors,
                                            format!(
                                                "replay reader {} queue {queue} prefix mismatch at record {} (pos {:?} vs {:?})",
                                                ctx.reader_idx, cp.count, rec.position, cp.last_pos
                                            ),
                                        );
                                    }
                                    cp_idx += 1;
                                }
                            }
                        }
                    }
                }
                if pass_end.is_some_and(|end| cursor_at_or_past(next_after, end)) {
                    break PassExit::Completed;
                }
            }
            Err(ClientError::BatchVerify(err)) => {
                if matches!(err, autobus_nats::BatchVerifyError::MissingEob) {
                    *reconnect_attempt += 1;
                    if let Some(deadline) = stop_at {
                        if tokio::time::timeout_at(
                            tokio::time::Instant::from_std(deadline),
                            ctx.client.reconnect(*reconnect_attempt),
                        )
                        .await
                        .is_err()
                        {
                            break deadline_exit(saw_empty);
                        }
                    } else {
                        ctx.client.reconnect(*reconnect_attempt).await;
                    }
                    if !sleep_until_or_deadline(Duration::from_millis(50), stop_at).await {
                        break deadline_exit(saw_empty);
                    }
                } else {
                    verifier.order_errors += 1;
                    push_capped_error(
                        &mut verifier.errors,
                        format!(
                            "replay reader {} {queue} verify error: {err}",
                            ctx.reader_idx
                        ),
                    );
                    break PassExit::AbortedOnError;
                }
            }
            Err(ClientError::Server(env)) if env.error.retryable => {
                if !sleep_until_or_deadline(Duration::from_millis(50), stop_at).await {
                    break deadline_exit(saw_empty);
                }
            }
            Err(ClientError::Server(env)) => {
                verifier.order_errors += 1;
                push_capped_error(
                    &mut verifier.errors,
                    format!(
                        "replay reader {} {queue} server error {} ({}): {}",
                        ctx.reader_idx, env.error.code, env.error.reason, env.error.description
                    ),
                );
                break PassExit::AbortedOnError;
            }
            Err(_) => {
                *reconnect_attempt += 1;
                if let Some(deadline) = stop_at {
                    if tokio::time::timeout_at(
                        tokio::time::Instant::from_std(deadline),
                        ctx.client.reconnect(*reconnect_attempt),
                    )
                    .await
                    .is_err()
                    {
                        break deadline_exit(saw_empty);
                    }
                } else {
                    ctx.client.reconnect(*reconnect_attempt).await;
                }
                if !sleep_until_or_deadline(Duration::from_millis(50), stop_at).await {
                    break deadline_exit(saw_empty);
                }
            }
        }
    };

    if exit == PassExit::Completed {
        if verifier.trimmed_gaps == 0
            && let Some(last_cp) = prev_cps.last()
            && verifier.records_total < last_cp.count
        {
            let delta = last_cp.count - verifier.records_total;
            outcome.missing += delta;
            push_capped_error(
                &mut outcome.errors,
                format!(
                    "replay reader {} queue {queue} shrank from {} to {} records",
                    ctx.reader_idx, last_cp.count, verifier.records_total
                ),
            );
        }
        let should_push = verifier.trimmed_gaps == 0
            && verifier.last_pos.is_some()
            && prev_cps
                .last()
                .is_none_or(|last_cp| verifier.records_total > last_cp.count);
        if should_push && let Some(last_pos) = verifier.last_pos {
            checkpoints[queue_idx].push(PassCheckpoint {
                count: verifier.records_total,
                last_pos,
                hash: verifier.current_hash(),
            });
        }
    }

    outcome.duplicates += verifier.duplicates;
    outcome.order_errors += verifier.order_errors;
    outcome.gaps += verifier.gaps;
    outcome.trimmed_gaps += verifier.trimmed_gaps;
    for err in std::mem::take(&mut verifier.errors) {
        push_capped_error(&mut outcome.errors, err);
    }
    (exit, verifier)
}

#[allow(clippy::too_many_arguments)]
async fn run_replay_reader(
    reader_idx: usize,
    total_readers: usize,
    queues: Arc<Vec<QueueName>>,
    client: SharedReaderClient,
    run_id: u64,
    expected_size: usize,
    connections: usize,
    measure_start: Instant,
    measure_end: Instant,
    max_read_bytes: u64,
    catchup_timeout: Duration,
    writers_done_rx: watch::Receiver<Option<WritersDone>>,
) -> ReplayOutcome {
    let q_count = queues.len();
    let mut checkpoints: Vec<Vec<PassCheckpoint>> = vec![Vec::new(); q_count];
    let mut outcome = ReplayOutcome {
        passes: 0,
        measured_records: 0,
        measured_bytes: 0,
        missing: 0,
        duplicates: 0,
        order_errors: 0,
        gaps: 0,
        trimmed_gaps: 0,
        unfinished: Vec::new(),
        errors: Vec::new(),
    };
    let mut reconnect_attempt = 0usize;
    let mut step = 0usize;
    let ctx = ReplayPassCtx {
        reader_idx,
        queues: &queues,
        client: &client,
        run_id,
        expected_size,
        connections,
        measure_start,
        measure_end,
        max_read_bytes,
    };

    // Continuous from-start replay passes while the run is active.
    while Instant::now() < measure_end {
        let q = (reader_idx + step) % q_count;
        step += 1;
        let (exit, _verifier) = run_one_replay_pass(
            &ctx,
            q,
            &mut checkpoints,
            &mut outcome,
            &mut reconnect_attempt,
            Some(measure_end),
            ReplayPassMode::Active,
        )
        .await;
        if exit == PassExit::Completed {
            outcome.passes += 1;
        }
    }

    // Wait for writers to finish draining so we can run a final completeness
    // verification pass over every queue owned by this replay reader.
    let mut rx = writers_done_rx;
    while rx.borrow().is_none() {
        if rx.changed().await.is_err() {
            return outcome;
        }
    }
    let Some(done) = rx.borrow().clone() else {
        return outcome;
    };

    let final_deadline = done.finished_at + catchup_timeout;
    for q in 0..q_count {
        if reader_idx != q % total_readers {
            continue;
        }
        let expected_sets = &done.acked_by_queue[q];
        let expected = total_expected(expected_sets);
        if Instant::now() >= final_deadline {
            outcome.unfinished.push(UnfinishedQueue {
                queue_idx: q,
                queue_name: queues[q].to_string(),
                read: 0,
                expected,
            });
            continue;
        }
        let (exit, verifier) = run_one_replay_pass(
            &ctx,
            q,
            &mut checkpoints,
            &mut outcome,
            &mut reconnect_attempt,
            Some(final_deadline),
            ReplayPassMode::Final(expected_sets),
        )
        .await;
        match exit {
            PassExit::Completed => {
                let missing = verifier.missing_against(expected_sets);
                if missing > 0 {
                    outcome.missing += missing;
                    push_capped_error(
                        &mut outcome.errors,
                        format!(
                            "replay reader {reader_idx} queue {} final pass missing {missing} acknowledged record(s)",
                            queues[q]
                        ),
                    );
                }
            }
            PassExit::ReachedEndIncomplete => {
                let missing = verifier.missing_against(expected_sets);
                if missing > 0 {
                    outcome.missing += missing;
                    push_capped_error(
                        &mut outcome.errors,
                        format!(
                            "replay reader {reader_idx} queue {} final pass missing {missing} acknowledged record(s)",
                            queues[q]
                        ),
                    );
                } else if verifier.trimmed_gaps == 0
                    && let Some(last_cp) = checkpoints[q].last()
                    && verifier.records_total < last_cp.count
                {
                    let delta = last_cp.count - verifier.records_total;
                    outcome.missing += delta;
                    push_capped_error(
                        &mut outcome.errors,
                        format!(
                            "replay reader {reader_idx} queue {} final pass shrank from {} to {} records",
                            queues[q], last_cp.count, verifier.records_total
                        ),
                    );
                }
            }
            PassExit::DeadlineExpired => {
                outcome.unfinished.push(UnfinishedQueue {
                    queue_idx: q,
                    queue_name: queues[q].to_string(),
                    read: verifier.acked_seen_against(expected_sets),
                    expected,
                });
            }
            PassExit::AbortedOnError => {}
        }
    }

    outcome
}

/// Fast in-process stub backend used with `--stub` to measure the load
/// generator's own ceiling over `autobus_nats::Server` + `Client`.
struct BenchStubBackend {
    cluster_id: ClusterId,
    generation: GenerationId,
    client_key: ClientKey,
    next_offset: AtomicU64,
    store: Option<Mutex<HashMap<QueueName, Vec<StoredRecord>>>>,
    notify: Notify,
}

struct StoredRecord {
    position: Position,
    timestamp_ms: u64,
    msg_id: Option<Bytes>,
    headers: Bytes,
    payload: Bytes,
}

fn cursor_at(pos: Position) -> Cursor {
    Cursor::At {
        generation: pos.generation(),
        epoch: pos.epoch(),
        offset: pos.offset(),
    }
}

impl BenchStubBackend {
    fn new(client_key: ClientKey, store_records: bool) -> Self {
        Self {
            cluster_id: ClusterId([0xab; 16]),
            generation: GenerationId([0xcd; 16]),
            client_key,
            next_offset: AtomicU64::new(1),
            store: store_records.then(|| Mutex::new(HashMap::new())),
            notify: Notify::new(),
        }
    }

    fn now_ms() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64)
    }

    fn slice_queue(&self, req: &ReadRequest) -> ReadBatch {
        let Some(ref store) = self.store else {
            return ReadBatch {
                items: Vec::new(),
                next_after: Cursor::GenerationStart(self.generation),
            };
        };
        let guard = store.lock().expect("stub store lock");
        let Some(list) = guard.get(&req.queue) else {
            return ReadBatch {
                items: Vec::new(),
                next_after: Cursor::GenerationStart(self.generation),
            };
        };
        let start_idx = match req.start {
            ReadStart::Oldest => 0,
            ReadStart::Tail => list.len(),
            ReadStart::After(cursor) => match cursor {
                Cursor::GenerationStart(_) => 0,
                Cursor::At { offset, .. } => {
                    list.partition_point(|r| r.position.offset() <= offset)
                }
                Cursor::EpochEnd { .. } => list.len(),
            },
            ReadStart::Time(ts) => list.partition_point(|r| r.timestamp_ms < ts),
        };
        let mut items = Vec::new();
        let mut used_bytes = 0u64;
        let mut last_cursor = match req.start {
            ReadStart::Tail => list
                .last()
                .map_or(Cursor::GenerationStart(self.generation), |r| {
                    cursor_at(r.position)
                }),
            ReadStart::After(c) => c,
            ReadStart::Oldest | ReadStart::Time(_) => Cursor::GenerationStart(self.generation),
        };

        for rec in &list[start_idx..] {
            if items.len() >= req.max_items as usize {
                break;
            }
            let record = Record::new(RecordFields {
                position: rec.position,
                queue: req.queue.clone(),
                timestamp_ms: rec.timestamp_ms,
                msg_id: rec.msg_id.clone(),
                headers: rec.headers.clone(),
                payload: rec.payload.clone(),
            });
            let enc_len = record.encoded_len() as u64;
            if !items.is_empty() && used_bytes.saturating_add(enc_len) > req.max_bytes {
                break;
            }
            used_bytes = used_bytes.saturating_add(enc_len);
            last_cursor = cursor_at(rec.position);
            items.push(ReadItem::Record(record));
        }
        ReadBatch {
            items,
            next_after: last_cursor,
        }
    }
}

impl Backend for BenchStubBackend {
    fn server_info(&self) -> ServerInfo {
        ServerInfo {
            server_id: "stub-load".into(),
            server_name: "stub-load".into(),
            version: env!("CARGO_PKG_VERSION").into(),
            cluster_id: self.cluster_id,
            max_payload: 1024 * 1024,
            connect_urls: Vec::new(),
        }
    }

    fn is_ready(&self) -> bool {
        true
    }

    async fn authorize(&self, key: ClientKey) -> Result<Permissions, NotReady> {
        if key == self.client_key {
            Ok(Permissions::ALL)
        } else {
            Ok(Permissions::NONE)
        }
    }

    async fn publish(&self, publish: Publish) -> Result<PublishAck, PublishError> {
        let off = self.next_offset.fetch_add(1, Ordering::Relaxed);
        let offset = Offset::new(off).ok_or(PublishError::CapacityExhausted)?;
        let position = Position::new(self.generation, Epoch::FIRST, offset)
            .ok_or(PublishError::CapacityExhausted)?;
        if let Some(ref store) = self.store {
            let mut guard = store.lock().expect("stub store lock");
            guard.entry(publish.queue).or_default().push(StoredRecord {
                position,
                timestamp_ms: Self::now_ms(),
                msg_id: publish.msg_id,
                headers: publish.headers,
                payload: publish.payload,
            });
            drop(guard);
            self.notify.notify_waiters();
        }
        Ok(PublishAck {
            shard: ShardId(0),
            position,
            duplicate: false,
        })
    }

    async fn publish_info(&self, _queue: QueueName) -> Result<PublishInfo, PublishError> {
        Ok(PublishInfo {
            generation: self.generation,
            shard: ShardId(0),
            epoch: Some(Epoch::FIRST),
            dedup_window_ms: 120_000,
            ready: true,
            id_ready: true,
            max_payload: 1024 * 1024,
            admission_budget_ms: 5_000,
        })
    }

    async fn read(&self, request: ReadRequest) -> Result<ReadBatch, ReadError> {
        let deadline = Instant::now() + Duration::from_millis(request.wait_ms);
        loop {
            let notified = self.notify.notified();
            let batch = self.slice_queue(&request);
            if !batch.items.is_empty() || request.wait_ms == 0 {
                return Ok(batch);
            }
            let now = Instant::now();
            if now >= deadline {
                return Ok(batch);
            }
            let _ = tokio::time::timeout(deadline - now, notified).await;
        }
    }
}

async fn run_load(mut cfg: Config) -> Result<Report, String> {
    let mut stub_handle = None;
    let mut stub_task = None;

    let seed = if cfg.stub {
        let ephemeral = NKeySeed::generate_user();
        let backend = Arc::new(BenchStubBackend::new(
            ephemeral.client_key(),
            cfg.follow || cfg.replay > 0,
        ));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .map_err(|e| format!("failed to bind stub listener: {e}"))?;
        let (server, handle) = Server::from_listener(listener, backend, ServerConfig::default())
            .map_err(|e| format!("failed to create stub server: {e}"))?;
        let addr = handle.local_addr();
        cfg.servers = vec![format!("ws://{addr}")];
        stub_handle = Some(handle);
        stub_task = Some(tokio::spawn(async move {
            let _ = server.run().await;
        }));
        ephemeral
    } else {
        cfg.seed.clone().expect("validated seed")
    };

    let timeout = Duration::from_secs_f64(cfg.timeout_s);
    let queues: Arc<Vec<QueueName>> = Arc::new(
        (0..cfg.queues)
            .map(|q| QueueName::new(&format!("{}.{q}", cfg.queue_prefix)).expect("validated queue"))
            .collect(),
    );

    let mut run_id_bytes = [0u8; 8];
    getrandom::fill(&mut run_id_bytes).map_err(|e| format!("random run_id failed: {e}"))?;
    let run_id = u64::from_le_bytes(run_id_bytes);

    // Connect all writer clients concurrently (bounded to 64 parallel dials).
    let dial_sem = Arc::new(Semaphore::new(64));
    let mut dial_set = JoinSet::new();
    for conn_idx in 0..cfg.connections {
        let sem = Arc::clone(&dial_sem);
        let client_cfg = ClientConfig {
            servers: rotated_servers(&cfg.servers, conn_idx),
            seed: seed.clone(),
            ca_pem: cfg.ca_pem.clone(),
            request_timeout: timeout,
            verbose: false,
            dialer: None,
        };
        dial_set.spawn(async move {
            let _permit = sem.acquire().await.expect("dial semaphore");
            let c = Client::connect(client_cfg).await?;
            Ok::<(usize, Client), ClientError>((conn_idx, c))
        });
    }
    let mut writer_clients: Vec<Option<Client>> = (0..cfg.connections).map(|_| None).collect();
    while let Some(res) = dial_set.join_next().await {
        let (idx, client) = res
            .map_err(|e| format!("writer dial task panicked: {e}"))?
            .map_err(|e| format!("writer connect failed: {e}"))?;
        writer_clients[idx] = Some(client);
    }

    let max_payload = writer_clients[0]
        .as_ref()
        .map_or(1024 * 1024, Client::max_payload);
    let max_read_bytes = autobus_nats::EdgeLimits::default().effective_max_read_bytes(max_payload);

    // Connect follower clients and position every follower at the current tail
    // BEFORE writers start publishing so all records of this run are captured.
    let mut follower_clients: Vec<SharedReaderClient> = Vec::new();
    let mut follower_cursors: Vec<Cursor> = Vec::new();
    if cfg.follow {
        let num_clients = cfg.queues.min(MAX_FOLLOWER_CLIENTS);
        for idx in 0..num_clients {
            let servers = rotated_servers(&cfg.servers, idx);
            let c = Client::connect(ClientConfig {
                servers: servers.clone(),
                seed: seed.clone(),
                ca_pem: cfg.ca_pem.clone(),
                request_timeout: timeout,
                verbose: false,
                dialer: None,
            })
            .await
            .map_err(|e| format!("follower connect failed: {e}"))?;
            follower_clients.push(SharedReaderClient::new(
                c,
                servers,
                seed.clone(),
                cfg.ca_pem.clone(),
                timeout,
            ));
        }
        let mut pos_set = JoinSet::new();
        for (q_idx, q) in queues.iter().enumerate() {
            let rc = follower_clients[q_idx % follower_clients.len()].clone();
            let q = q.clone();
            pos_set.spawn(async move {
                let req = ReadRequestPayload {
                    after: None,
                    start_time: None,
                    tail: Some(true),
                    batch: Some(1),
                    max_bytes: None,
                    wait_ms: Some(0),
                };
                let batch = rc.read_batch(&q, &req, None, 1, max_read_bytes).await?;
                Ok::<(usize, Cursor), ClientError>((q_idx, batch.next_after))
            });
        }
        let mut positioned: Vec<Option<Cursor>> = vec![None; cfg.queues];
        while let Some(res) = pos_set.join_next().await {
            let (q_idx, cur) = res
                .map_err(|e| format!("follower tail task panicked: {e}"))?
                .map_err(|e| format!("follower initial tail read failed: {e}"))?;
            positioned[q_idx] = Some(cur);
        }
        follower_cursors = positioned.into_iter().map(|c| c.expect("cursor")).collect();
    }

    // Connect replay clients.
    let mut replay_clients: Vec<SharedReaderClient> = Vec::new();
    for idx in 0..cfg.replay {
        let servers = rotated_servers(&cfg.servers, idx);
        let c = Client::connect(ClientConfig {
            servers: servers.clone(),
            seed: seed.clone(),
            ca_pem: cfg.ca_pem.clone(),
            request_timeout: timeout,
            verbose: false,
            dialer: None,
        })
        .await
        .map_err(|e| format!("replay connect failed: {e}"))?;
        replay_clients.push(SharedReaderClient::new(
            c,
            servers,
            seed.clone(),
            cfg.ca_pem.clone(),
            timeout,
        ));
    }

    let run_start = Instant::now();
    let warmup_ns = (cfg.warmup_s * 1_000_000_000.0).round() as u64;
    let duration_ns = (cfg.duration_s * 1_000_000_000.0).round() as u64;
    let end_ns = warmup_ns.saturating_add(duration_ns);
    let measure_start = run_start + Duration::from_nanos(warmup_ns);
    let measure_end = run_start + Duration::from_nanos(end_ns);

    let (writers_done_tx, writers_done_rx) = watch::channel::<Option<WritersDone>>(None);

    // Snapshot process CPU right at the boundaries of the measured window.
    let cpu_task = tokio::spawn(async move {
        let now = Instant::now();
        if now < measure_start {
            tokio::time::sleep_until(tokio::time::Instant::from_std(measure_start)).await;
        }
        let start_cpu = read_process_cpu();
        let now = Instant::now();
        if now < measure_end {
            tokio::time::sleep_until(tokio::time::Instant::from_std(measure_end)).await;
        }
        let end_cpu = read_process_cpu();
        (start_cpu, end_cpu)
    });

    // Spawn followers.
    let mut follower_tasks = JoinSet::new();
    let catchup_timeout = Duration::from_secs_f64(cfg.catchup_s);
    if cfg.follow {
        for q_idx in 0..cfg.queues {
            let q = queues[q_idx].clone();
            let cur = follower_cursors[q_idx];
            let rc = follower_clients[q_idx % follower_clients.len()].clone();
            let rx = writers_done_rx.clone();
            follower_tasks.spawn(run_follower(
                q_idx,
                q,
                cur,
                rc,
                run_id,
                cfg.size_bytes,
                cfg.connections,
                run_start,
                warmup_ns,
                end_ns,
                max_read_bytes,
                catchup_timeout,
                rx,
            ));
        }
    }

    // Spawn replay readers.
    let mut replay_tasks = JoinSet::new();
    for (r_idx, rc) in replay_clients.into_iter().enumerate() {
        let rx = writers_done_rx.clone();
        replay_tasks.spawn(run_replay_reader(
            r_idx,
            cfg.replay,
            Arc::clone(&queues),
            rc,
            run_id,
            cfg.size_bytes,
            cfg.connections,
            measure_start,
            measure_end,
            max_read_bytes,
            catchup_timeout,
            rx,
        ));
    }

    // Spawn writers.
    let shared = WriterShared {
        servers: cfg.servers.clone(),
        seed: seed.clone(),
        ca_pem: cfg.ca_pem.clone(),
        queues: Arc::clone(&queues),
        template: Arc::new(vec![PAYLOAD_FILL_BYTE; cfg.size_bytes]),
        run_id,
        connections: cfg.connections,
        rate_per_sec: cfg.rate_per_sec,
        with_ids: cfg.with_ids,
        max_inflight: cfg.max_inflight_per_conn,
        timeout,
        run_start,
        measure_start,
        warmup_ns,
        end_ns,
        measure_end,
        track_acked_bits: cfg.follow || cfg.replay > 0,
    };
    let mut writer_tasks = JoinSet::new();
    for (conn_idx, client_opt) in writer_clients.into_iter().enumerate() {
        let client = client_opt.expect("connected writer");
        let s = shared.clone();
        writer_tasks.spawn(async move { (conn_idx, run_writer(conn_idx, client, s).await) });
    }

    let mut total_due = 0u64;
    let mut total_sent = 0u64;
    let mut total_acked = 0u64;
    let mut total_unanswered = 0u64;
    let mut total_unexpected_dups = 0u64;
    let mut total_refused: BTreeMap<String, u64> = BTreeMap::new();
    let mut ack_hist = Histogram::new();
    let mut acked_by_queue: Vec<Vec<SeqSet>> = if shared.track_acked_bits {
        vec![vec![SeqSet::default(); cfg.connections]; cfg.queues]
    } else {
        Vec::new()
    };

    while let Some(res) = writer_tasks.join_next().await {
        let (conn_idx, ws) = res.map_err(|e| format!("writer task panicked: {e}"))?;
        total_due += ws.due;
        total_sent += ws.sent;
        total_acked += ws.acknowledged;
        total_unanswered += ws.unanswered;
        total_unexpected_dups += ws.unexpected_duplicates;
        for (reason, count) in ws.refused {
            *total_refused.entry(reason).or_insert(0) += count;
        }
        ack_hist.merge(&ws.latency);
        if shared.track_acked_bits {
            for (q_idx, set) in ws.acked_bits.into_iter().enumerate() {
                acked_by_queue[q_idx][conn_idx] = set;
            }
        }
    }

    let _ = writers_done_tx.send(Some(WritersDone {
        finished_at: Instant::now(),
        acked_by_queue: Arc::new(acked_by_queue),
    }));

    let mut integrity_errors: Vec<String> = Vec::new();
    if total_unexpected_dups > 0 {
        push_capped_error(
            &mut integrity_errors,
            format!("server reported duplicate=true on {total_unexpected_dups} unique publish(es)"),
        );
    }

    let follow_report = if cfg.follow {
        let mut records = 0u64;
        let mut missing = 0u64;
        let mut duplicates = 0u64;
        let mut order_errors = 0u64;
        let mut gaps = 0u64;
        let mut trimmed_gaps = 0u64;
        let mut unfinished_queues: Vec<UnfinishedQueue> = Vec::new();
        let mut hist = Histogram::new();
        while let Some(res) = follower_tasks.join_next().await {
            let fo = res.map_err(|e| format!("follower task panicked: {e}"))?;
            records += fo.measured_records;
            missing += fo.missing;
            duplicates += fo.duplicates;
            order_errors += fo.order_errors;
            gaps += fo.gaps;
            trimmed_gaps += fo.trimmed_gaps;
            if let Some(u) = fo.unfinished {
                unfinished_queues.push(u);
            }
            hist.merge(&fo.latency);
            for err in fo.errors {
                push_capped_error(&mut integrity_errors, err);
            }
        }
        let unfinished = unfinished_queues
            .iter()
            .max_by(|a, b| {
                a.expected
                    .saturating_sub(a.read)
                    .cmp(&b.expected.saturating_sub(b.read))
                    .then_with(|| b.read.cmp(&a.read))
                    .then_with(|| b.queue_idx.cmp(&a.queue_idx))
            })
            .map(|last| UnfinishedReport {
                queues: unfinished_queues.len(),
                last_queue: last.queue_name.clone(),
                last_read: last.read,
                last_expected: last.expected,
            });
        Some(FollowReport {
            records,
            missing,
            duplicates,
            order_errors,
            gaps,
            trimmed_gaps,
            unfinished,
            latency_ms: hist.summary(),
        })
    } else {
        None
    };

    let replay_report = if cfg.replay > 0 {
        let mut passes = 0u64;
        let mut records = 0u64;
        let mut bytes = 0u64;
        let mut missing = 0u64;
        let mut duplicates = 0u64;
        let mut order_errors = 0u64;
        let mut gaps = 0u64;
        let mut trimmed_gaps = 0u64;
        let mut unfinished_queues: Vec<UnfinishedQueue> = Vec::new();
        while let Some(res) = replay_tasks.join_next().await {
            let ro = res.map_err(|e| format!("replay task panicked: {e}"))?;
            passes += ro.passes;
            records += ro.measured_records;
            bytes += ro.measured_bytes;
            missing += ro.missing;
            duplicates += ro.duplicates;
            order_errors += ro.order_errors;
            gaps += ro.gaps;
            trimmed_gaps += ro.trimmed_gaps;
            unfinished_queues.extend(ro.unfinished);
            for err in ro.errors {
                push_capped_error(&mut integrity_errors, err);
            }
        }
        let unfinished = unfinished_queues
            .iter()
            .min_by_key(|u| u.queue_idx)
            .map(|last| UnfinishedReport {
                queues: unfinished_queues.len(),
                last_queue: last.queue_name.clone(),
                last_read: last.read,
                last_expected: last.expected,
            });
        Some(ReplayReport {
            readers: cfg.replay,
            passes,
            records,
            bytes,
            bytes_per_sec: round3((bytes as f64) / cfg.duration_s),
            missing,
            duplicates,
            order_errors,
            gaps,
            trimmed_gaps,
            unfinished,
        })
    } else {
        None
    };

    let (cpu_start, cpu_end) = cpu_task
        .await
        .map_err(|e| format!("cpu sampler task panicked: {e}"))?;
    let cpu = compute_cpu_report(cpu_start, cpu_end, cfg.duration_s);

    if let Some(handle) = stub_handle {
        handle.shutdown();
    }
    if let Some(task) = stub_task {
        let _ = tokio::time::timeout(Duration::from_secs(2), task).await;
    }

    let refused_total: u64 = total_refused.values().sum();
    let integrity_ok = integrity_errors.is_empty()
        && follow_report.as_ref().is_none_or(|f| {
            f.missing == 0 && f.duplicates == 0 && f.order_errors == 0 && f.gaps == 0
        })
        && replay_report.as_ref().is_none_or(|r| {
            r.missing == 0 && r.duplicates == 0 && r.order_errors == 0 && r.gaps == 0
        });

    Ok(Report {
        settings: SettingsReport {
            servers: cfg.servers,
            connections: cfg.connections,
            queues: cfg.queues,
            queue_prefix: cfg.queue_prefix,
            size_bytes: cfg.size_bytes,
            rate_per_sec: cfg.rate_per_sec,
            warmup_s: cfg.warmup_s,
            duration_s: cfg.duration_s,
            with_ids: cfg.with_ids,
            follow: cfg.follow,
            replay: cfg.replay,
            max_inflight_per_conn: cfg.max_inflight_per_conn,
            timeout_s: cfg.timeout_s,
            catchup_s: cfg.catchup_s,
            stub: cfg.stub,
        },
        records: RecordsReport {
            due: total_due,
            sent: total_sent,
            acknowledged: total_acked,
            refused_total,
            refused: total_refused,
            unanswered: total_unanswered,
            achieved_ack_per_sec: round3((total_acked as f64) / cfg.duration_s),
        },
        ack_latency_ms: ack_hist.summary(),
        follow: follow_report,
        replay: replay_report,
        cpu,
        integrity_ok,
        integrity_errors,
    })
}

#[tokio::main]
async fn main() -> ExitCode {
    let cfg = match parse_args(env::args()) {
        Ok(Some(cfg)) => cfg,
        Ok(None) => {
            usage();
            return ExitCode::from(EXIT_OK);
        }
        Err(msg) => {
            eprintln!("error: {msg}");
            eprintln!("run with --help for usage");
            return ExitCode::from(EXIT_INVALID_ARG);
        }
    };

    match run_load(cfg).await {
        Ok(report) => {
            let line = serde_json::to_string(&report).expect("Report JSON serialization");
            println!("{line}");
            let code = report.exit_code();
            if code == EXIT_INTEGRITY {
                for err in &report.integrity_errors {
                    eprintln!("integrity error: {err}");
                }
            } else if code == EXIT_UNFINISHED {
                if let Some(ref f) = report.follow
                    && let Some(ref u) = f.unfinished
                {
                    eprintln!(
                        "follower unfinished before catchup deadline: {} queue(s), last {} ({}/{})",
                        u.queues, u.last_queue, u.last_read, u.last_expected
                    );
                }
                if let Some(ref r) = report.replay
                    && let Some(ref u) = r.unfinished
                {
                    eprintln!(
                        "replay unfinished before catchup deadline: {} queue(s), last {} ({}/{})",
                        u.queues, u.last_queue, u.last_read, u.last_expected
                    );
                }
            }
            ExitCode::from(code)
        }
        Err(msg) => {
            eprintln!("error: {msg}");
            ExitCode::from(EXIT_ERR)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn histogram_bucket_width_at_most_five_percent_and_quantiles_accurate() {
        // Every non-overflow bucket has quantization span <= 3.125% (< 5%);
        // buckets below 64 us are exact 1-us singletons (high == low).
        for idx in 0..(TOTAL_BUCKETS - 1) {
            let (low, high) = Histogram::bucket_bounds(idx);
            assert!(low <= high, "idx={idx} low={low} high={high}");
            if high > low {
                let width = (high - low + 1) as f64;
                let rel = width / (low as f64);
                assert!(
                    rel <= 0.05,
                    "idx={idx} [{low}, {high}] rel width {:.4} > 5%",
                    rel
                );
            }
            assert_eq!(Histogram::bucket_index(low), idx);
            assert_eq!(Histogram::bucket_index(high), idx);
        }

        // Uniform 1..=10_000 us split across two histograms merged together.
        let mut h1 = Histogram::new();
        let mut h2 = Histogram::new();
        for v in 1u64..=10_000 {
            if v % 2 == 0 {
                h1.record_us(v);
            } else {
                h2.record_us(v);
            }
        }
        h1.merge(&h2);
        assert_eq!(h1.count, 10_000);
        assert_eq!(h1.max_us, 10_000);

        let p50 = h1.quantile_us(0.50).expect("p50");
        let p99 = h1.quantile_us(0.99).expect("p99");
        let p999 = h1.quantile_us(0.999).expect("p999");
        assert!((5_000..=5_200).contains(&p50), "p50={p50}");
        assert!((9_900..=10_000).contains(&p99), "p99={p99}");
        assert!((9_990..=10_000).contains(&p999), "p999={p999}");
    }

    #[test]
    fn seq_set_tracks_duplicates_missing_and_compacts_prefix() {
        let mut expected = SeqSet::default();
        let mut seen = SeqSet::default();
        for i in 0u64..1_000 {
            assert!(expected.insert(i));
            assert!(!expected.insert(i), "duplicate must return false");
        }
        assert!(expected.base >= 960, "contiguous prefix should compact");
        assert!(expected.words.len() <= 2);

        for i in 0u64..1_000 {
            if i == 7 || i == 513 || i == 999 {
                continue;
            }
            assert!(seen.insert(i));
        }
        assert_eq!(seen.count_missing_from(&expected), 3);
        assert!(!seen.insert(42), "already seen must return false");
        assert!(seen.insert(7));
        assert!(seen.insert(513));
        assert!(seen.insert(999));
        assert_eq!(seen.count_missing_from(&expected), 0);
    }

    #[test]
    fn schedule_due_counts_exact_across_connection_counts() {
        let warmup_ns = 10_000_000_000u64;
        let end_ns = 70_000_000_000u64;
        for &conns in &[1usize, 16, 256] {
            let mut total_due = 0u64;
            for c in 0..conns {
                let (first, end) = conn_schedule_bounds(c, conns, 1_000.0, warmup_ns, end_ns);
                total_due += end - first;
                if first > 0 {
                    assert!(due_ns_for(c, first - 1, conns, 1_000.0) < warmup_ns);
                }
                assert!(due_ns_for(c, first, conns, 1_000.0) >= warmup_ns);
                assert!(due_ns_for(c, end - 1, conns, 1_000.0) < end_ns);
                assert!(due_ns_for(c, end, conns, 1_000.0) >= end_ns);
            }
            assert_eq!(total_due, 60_000, "conns={conns}");
        }
    }

    #[test]
    fn queue_verifier_catches_missing_duplicate_and_out_of_order() {
        let gen_id = GenerationId([0x11; 16]);
        let pos = |off: u64| {
            Position::new(gen_id, Epoch::FIRST, Offset::new(off).expect("off")).expect("pos")
        };
        let template = vec![PAYLOAD_FILL_BYTE; 64];
        let mut expected = vec![SeqSet::default(); 2];
        expected[0].insert(0);
        expected[0].insert(1);
        expected[1].insert(0);

        let mut v = QueueVerifier::new("bench.0".into(), 99, 64, 2);
        let p0 = build_payload(
            &template,
            RecordHeader {
                run_id: 99,
                conn_id: 0,
                q_seq: 0,
                due_ns: 100,
            },
        );
        let p1 = build_payload(
            &template,
            RecordHeader {
                run_id: 99,
                conn_id: 1,
                q_seq: 0,
                due_ns: 200,
            },
        );
        v.observe_record(pos(1), &p0);
        // Duplicate of (0, 0) at higher position.
        v.observe_record(pos(2), &p0);
        // Out-of-order position regression (pos 1 after pos 2).
        v.observe_record(pos(1), &p1);
        assert_eq!(v.duplicates, 1);
        assert_eq!(v.order_errors, 1);
        // Record (0, 1) was acknowledged but never observed.
        assert_eq!(v.missing_against(&expected), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stub_run_with_follow_and_replay_verifies_every_record() {
        let cfg = Config {
            servers: Vec::new(),
            seed: None,
            ca_pem: None,
            connections: 4,
            queues: 2,
            queue_prefix: "test".into(),
            size_bytes: 100,
            rate_per_sec: 400.0,
            warmup_s: 0.2,
            duration_s: 0.5,
            with_ids: true,
            follow: true,
            replay: 1,
            max_inflight_per_conn: 64,
            timeout_s: 5.0,
            catchup_s: 5.0,
            stub: true,
        };
        let report = run_load(cfg).await.expect("stub run");
        assert_eq!(report.exit_code(), EXIT_OK);
        assert!(report.integrity_ok, "errors={:?}", report.integrity_errors);
        assert_eq!(report.records.due, 200);
        assert!(
            report.records.sent >= 195,
            "sent too few: {:?}",
            report.records
        );
        assert_eq!(report.records.acknowledged, report.records.sent);
        assert_eq!(report.records.refused_total, 0);
        assert_eq!(report.records.unanswered, 0);
        let f = report.follow.expect("follow");
        assert_eq!(f.records, report.records.acknowledged);
        assert_eq!(f.missing, 0);
        assert_eq!(f.duplicates, 0);
        assert_eq!(f.order_errors, 0);
        assert!(f.unfinished.is_none());
        let r = report.replay.expect("replay");
        assert!(r.passes >= 1);
        assert_eq!(r.missing, 0);
        assert_eq!(r.duplicates, 0);
        assert_eq!(r.order_errors, 0);
        assert!(r.unfinished.is_none());
        assert!(r.bytes_per_sec > 0.0);
    }

    /// Fault-injecting stub backend: drops record offset 3 and duplicates
    /// record offset 5's payload at offset 6 so readers must detect both a
    /// missing acknowledged record and a duplicate record over the real wire.
    struct FaultyStubBackend {
        inner: BenchStubBackend,
    }

    impl Backend for FaultyStubBackend {
        fn server_info(&self) -> ServerInfo {
            self.inner.server_info()
        }
        fn is_ready(&self) -> bool {
            self.inner.is_ready()
        }
        async fn authorize(&self, key: ClientKey) -> Result<Permissions, NotReady> {
            self.inner.authorize(key).await
        }
        async fn publish(&self, publish: Publish) -> Result<PublishAck, PublishError> {
            let ack = self.inner.publish(publish.clone()).await?;
            let off = ack.position.offset().get();
            if let Some(ref store) = self.inner.store {
                let mut guard = store.lock().expect("lock");
                if let Some(list) = guard.get_mut(&publish.queue) {
                    if off == 3 {
                        // Drop the acknowledged record from storage.
                        list.pop();
                    } else if off == 5 {
                        // Duplicate record 5's payload at a higher valid offset.
                        let dup_off = self.inner.next_offset.fetch_add(1, Ordering::Relaxed);
                        let dup_pos = Position::new(
                            self.inner.generation,
                            Epoch::FIRST,
                            Offset::new(dup_off).expect("dup off"),
                        )
                        .expect("dup pos");
                        if let Some(orig) = list.last() {
                            let dup = StoredRecord {
                                position: dup_pos,
                                timestamp_ms: orig.timestamp_ms,
                                msg_id: orig.msg_id.clone(),
                                headers: orig.headers.clone(),
                                payload: orig.payload.clone(),
                            };
                            list.push(dup);
                        }
                    }
                }
            }
            Ok(ack)
        }
        async fn publish_info(&self, queue: QueueName) -> Result<PublishInfo, PublishError> {
            self.inner.publish_info(queue).await
        }
        async fn read(&self, request: ReadRequest) -> Result<ReadBatch, ReadError> {
            self.inner.read(request).await
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn readers_flag_missing_and_duplicate_records_with_integrity_failure() {
        let seed = NKeySeed::generate_user();
        let backend = Arc::new(FaultyStubBackend {
            inner: BenchStubBackend::new(seed.client_key(), true),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let (server, handle) =
            Server::from_listener(listener, backend, ServerConfig::default()).expect("server");
        let addr = handle.local_addr();
        let server_task = tokio::spawn(async move {
            let _ = server.run().await;
        });

        let cfg = Config {
            servers: vec![format!("ws://{addr}")],
            seed: Some(seed),
            ca_pem: None,
            connections: 1,
            queues: 1,
            queue_prefix: "fault".into(),
            size_bytes: 100,
            rate_per_sec: 100.0,
            warmup_s: 0.0,
            duration_s: 0.15,
            with_ids: false,
            follow: true,
            replay: 1,
            max_inflight_per_conn: 16,
            timeout_s: 2.0,
            catchup_s: 0.4,
            stub: false,
        };
        let report = run_load(cfg).await.expect("run");
        assert_eq!(report.exit_code(), EXIT_INTEGRITY);
        assert!(!report.integrity_ok, "must fail integrity");
        assert!(!report.integrity_errors.is_empty());
        let f = report.follow.expect("follow");
        assert!(f.missing >= 1, "follower must detect missing: {f:?}");
        assert!(f.duplicates >= 1, "follower must detect duplicate: {f:?}");
        assert!(f.unfinished.is_none());
        let r = report.replay.expect("replay");
        assert!(r.missing >= 1, "replay must detect missing: {r:?}");
        assert!(r.duplicates >= 1, "replay must detect duplicate: {r:?}");
        assert!(r.unfinished.is_none());

        handle.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn warmup_backlog_does_not_starve_measured_window() {
        // Ask for a rate far above what 1 connection can absorb during warmup;
        // once measure_start arrives, unsent warmup records are skipped so the
        // measured window still sends and records late-delivery latency.
        let cfg = Config {
            servers: Vec::new(),
            seed: None,
            ca_pem: None,
            connections: 1,
            queues: 1,
            queue_prefix: "sat".into(),
            size_bytes: 100,
            rate_per_sec: 1_000_000.0,
            warmup_s: 0.1,
            duration_s: 0.2,
            with_ids: false,
            follow: false,
            replay: 0,
            max_inflight_per_conn: 32,
            timeout_s: 5.0,
            catchup_s: 1.0,
            stub: true,
        };
        let report = run_load(cfg).await.expect("saturated stub run");
        assert!(report.integrity_ok);
        assert_eq!(report.records.due, 200_000);
        assert!(
            report.records.sent > 0 && report.records.acknowledged > 0,
            "measured window must not be starved by warmup backlog: {:?}",
            report.records
        );
        assert!(report.records.sent < report.records.due);
        assert!(report.ack_latency_ms.p50.is_some());
    }

    #[test]
    fn stale_disconnect_does_not_drop_newer_connection() {
        let now = Instant::now();
        let mut stats = WriterStats {
            due: 4,
            sent: 4,
            acknowledged: 0,
            refused: BTreeMap::new(),
            unanswered: 0,
            unexpected_duplicates: 0,
            latency: Histogram::new(),
            acked_bits: Vec::new(),
        };
        let mut client = Some((2u64, ()));

        // Late replies from connection 1 must NOT drop connection 2.
        record_writer_outcome(
            PubOutcome {
                conn_gen: 1,
                measured: true,
                queue_idx: 0,
                q_seq: 0,
                due_at: now,
                finished_at: now,
                result: Err(ClientError::Disconnected("old socket closed".into())),
            },
            false,
            &mut stats,
            &mut client,
        );
        assert_eq!(client, Some((2, ())));
        assert_eq!(stats.unanswered, 1);

        record_writer_outcome(
            PubOutcome {
                conn_gen: 1,
                measured: true,
                queue_idx: 0,
                q_seq: 1,
                due_at: now,
                finished_at: now,
                result: Err(ClientError::ServiceUnavailable("old socket gone".into())),
            },
            false,
            &mut stats,
            &mut client,
        );
        assert_eq!(client, Some((2, ())));
        assert_eq!(stats.unanswered, 2);

        // A disconnect from connection 2 itself drops connection 2.
        record_writer_outcome(
            PubOutcome {
                conn_gen: 2,
                measured: true,
                queue_idx: 0,
                q_seq: 2,
                due_at: now,
                finished_at: now,
                result: Err(ClientError::Disconnected("current socket closed".into())),
            },
            false,
            &mut stats,
            &mut client,
        );
        assert_eq!(client, None);
        assert_eq!(stats.unanswered, 3);

        // ServiceUnavailable from connection 3 itself also drops connection 3.
        client = Some((3, ()));
        record_writer_outcome(
            PubOutcome {
                conn_gen: 3,
                measured: false,
                queue_idx: 0,
                q_seq: 3,
                due_at: now,
                finished_at: now,
                result: Err(ClientError::ServiceUnavailable(
                    "current unavailable".into(),
                )),
            },
            false,
            &mut stats,
            &mut client,
        );
        assert_eq!(client, None);
        assert_eq!(stats.unanswered, 3);
    }

    #[test]
    fn parse_args_parses_and_validates_catchup() {
        let def = parse_args(["load".into(), "--stub".into()])
            .expect("default args")
            .expect("config");
        assert_eq!(def.catchup_s, 15.0);

        let custom = parse_args([
            "load".into(),
            "--stub".into(),
            "--catchup".into(),
            "2.5".into(),
        ])
        .expect("custom catchup")
        .expect("config");
        assert_eq!(custom.catchup_s, 2.5);

        for bad in ["0", "-1", "NaN", "inf", "abc"] {
            assert!(
                parse_args([
                    "load".into(),
                    "--stub".into(),
                    "--catchup".into(),
                    bad.into(),
                ])
                .is_err(),
                "--catchup {bad} must be rejected"
            );
        }
        assert!(parse_args(["load".into(), "--stub".into(), "--catchup".into()]).is_err());
    }

    /// Stub backend that slows down non-tail reads and caps each batch size so
    /// followers and replay readers hit `--catchup` before reaching queue end.
    struct SlowStubBackend {
        inner: BenchStubBackend,
        read_delay: Duration,
        max_items_per_read: u32,
        duplicate_offset: Option<u64>,
    }

    impl Backend for SlowStubBackend {
        fn server_info(&self) -> ServerInfo {
            self.inner.server_info()
        }
        fn is_ready(&self) -> bool {
            self.inner.is_ready()
        }
        async fn authorize(&self, key: ClientKey) -> Result<Permissions, NotReady> {
            self.inner.authorize(key).await
        }
        async fn publish(&self, publish: Publish) -> Result<PublishAck, PublishError> {
            let ack = self.inner.publish(publish.clone()).await?;
            if self.duplicate_offset == Some(ack.position.offset().get())
                && let Some(ref store) = self.inner.store
            {
                let mut guard = store.lock().expect("lock");
                if let Some(list) = guard.get_mut(&publish.queue)
                    && let Some(orig) = list.last()
                {
                    let dup_off = self.inner.next_offset.fetch_add(1, Ordering::Relaxed);
                    let dup_pos = Position::new(
                        self.inner.generation,
                        Epoch::FIRST,
                        Offset::new(dup_off).expect("dup off"),
                    )
                    .expect("dup pos");
                    let dup = StoredRecord {
                        position: dup_pos,
                        timestamp_ms: orig.timestamp_ms,
                        msg_id: orig.msg_id.clone(),
                        headers: orig.headers.clone(),
                        payload: orig.payload.clone(),
                    };
                    list.push(dup);
                }
            }
            Ok(ack)
        }
        async fn publish_info(&self, queue: QueueName) -> Result<PublishInfo, PublishError> {
            self.inner.publish_info(queue).await
        }
        async fn read(&self, mut request: ReadRequest) -> Result<ReadBatch, ReadError> {
            if !matches!(request.start, ReadStart::Tail) {
                tokio::time::sleep(self.read_delay).await;
                request.max_items = request.max_items.min(self.max_items_per_read);
            }
            self.inner.read(request).await
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_stub_returns_unfinished_exit_4_with_zero_missing() {
        let seed = NKeySeed::generate_user();
        let backend = Arc::new(SlowStubBackend {
            inner: BenchStubBackend::new(seed.client_key(), true),
            read_delay: Duration::from_millis(80),
            max_items_per_read: 2,
            duplicate_offset: None,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let (server, handle) =
            Server::from_listener(listener, backend, ServerConfig::default()).expect("server");
        let addr = handle.local_addr();
        let server_task = tokio::spawn(async move {
            let _ = server.run().await;
        });

        let cfg = Config {
            servers: vec![format!("ws://{addr}")],
            seed: Some(seed),
            ca_pem: None,
            connections: 1,
            queues: 2,
            queue_prefix: "slow".into(),
            size_bytes: 100,
            rate_per_sec: 400.0,
            warmup_s: 0.0,
            duration_s: 0.25,
            with_ids: false,
            follow: true,
            replay: 1,
            max_inflight_per_conn: 32,
            timeout_s: 2.0,
            catchup_s: 0.25,
            stub: false,
        };
        let report = run_load(cfg).await.expect("slow run");
        assert_eq!(report.exit_code(), EXIT_UNFINISHED);
        assert!(report.integrity_ok, "errors={:?}", report.integrity_errors);
        assert!(report.integrity_errors.is_empty());
        assert_eq!(report.settings.catchup_s, 0.25);

        let f = report.follow.as_ref().expect("follow");
        assert_eq!(f.missing, 0);
        assert_eq!(f.duplicates, 0);
        assert_eq!(f.order_errors, 0);
        let fu = f.unfinished.as_ref().expect("follow unfinished");
        assert!((1..=2).contains(&fu.queues), "follow unfinished={fu:?}");
        assert!(fu.last_read < fu.last_expected, "follow unfinished={fu:?}");

        let r = report.replay.as_ref().expect("replay");
        assert_eq!(r.missing, 0);
        assert_eq!(r.duplicates, 0);
        assert_eq!(r.order_errors, 0);
        let ru = r.unfinished.as_ref().expect("replay unfinished");
        assert!((1..=2).contains(&ru.queues), "replay unfinished={ru:?}");
        assert_eq!(ru.last_queue, "slow.0");
        assert!(ru.last_read < ru.last_expected, "replay unfinished={ru:?}");

        let json = serde_json::to_string(&report).expect("json");
        assert!(json.contains("\"unfinished\""));
        assert!(json.contains("\"catchup_s\":0.25"));

        handle.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn slow_stub_still_checks_records_read_before_deadline_and_returns_exit_3() {
        let seed = NKeySeed::generate_user();
        let backend = Arc::new(SlowStubBackend {
            inner: BenchStubBackend::new(seed.client_key(), true),
            read_delay: Duration::from_millis(80),
            max_items_per_read: 4,
            duplicate_offset: Some(1),
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let (server, handle) =
            Server::from_listener(listener, backend, ServerConfig::default()).expect("server");
        let addr = handle.local_addr();
        let server_task = tokio::spawn(async move {
            let _ = server.run().await;
        });

        let cfg = Config {
            servers: vec![format!("ws://{addr}")],
            seed: Some(seed),
            ca_pem: None,
            connections: 1,
            queues: 2,
            queue_prefix: "slowdup".into(),
            size_bytes: 100,
            rate_per_sec: 400.0,
            warmup_s: 0.0,
            duration_s: 0.25,
            with_ids: false,
            follow: false,
            replay: 1,
            max_inflight_per_conn: 32,
            timeout_s: 2.0,
            catchup_s: 0.35,
            stub: false,
        };
        let report = run_load(cfg).await.expect("slow dup run");
        assert_eq!(report.exit_code(), EXIT_INTEGRITY);
        assert!(!report.integrity_ok);
        let r = report.replay.expect("replay");
        assert!(
            r.duplicates >= 1,
            "must catch duplicate before deadline: {r:?}"
        );
        assert_eq!(r.missing, 0);
        assert!(
            r.unfinished.is_some(),
            "must also report unfinished queues: {r:?}"
        );

        handle.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
    }

    /// Stub backend that drops a single acknowledged record without introducing
    /// any duplicate or corruption, verifying exit code 3 for missing records.
    struct DropOneStubBackend {
        inner: BenchStubBackend,
        drop_offset: u64,
    }

    impl Backend for DropOneStubBackend {
        fn server_info(&self) -> ServerInfo {
            self.inner.server_info()
        }
        fn is_ready(&self) -> bool {
            self.inner.is_ready()
        }
        async fn authorize(&self, key: ClientKey) -> Result<Permissions, NotReady> {
            self.inner.authorize(key).await
        }
        async fn publish(&self, publish: Publish) -> Result<PublishAck, PublishError> {
            let ack = self.inner.publish(publish.clone()).await?;
            if ack.position.offset().get() == self.drop_offset
                && let Some(ref store) = self.inner.store
            {
                let mut guard = store.lock().expect("lock");
                if let Some(list) = guard.get_mut(&publish.queue) {
                    list.pop();
                }
            }
            Ok(ack)
        }
        async fn publish_info(&self, queue: QueueName) -> Result<PublishInfo, PublishError> {
            self.inner.publish_info(queue).await
        }
        async fn read(&self, request: ReadRequest) -> Result<ReadBatch, ReadError> {
            self.inner.read(request).await
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn omitted_record_stub_returns_exit_3_and_counts_missing() {
        let seed = NKeySeed::generate_user();
        let backend = Arc::new(DropOneStubBackend {
            inner: BenchStubBackend::new(seed.client_key(), true),
            drop_offset: 3,
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let (server, handle) =
            Server::from_listener(listener, backend, ServerConfig::default()).expect("server");
        let addr = handle.local_addr();
        let server_task = tokio::spawn(async move {
            let _ = server.run().await;
        });

        let cfg = Config {
            servers: vec![format!("ws://{addr}")],
            seed: Some(seed),
            ca_pem: None,
            connections: 1,
            queues: 1,
            queue_prefix: "omit".into(),
            size_bytes: 100,
            rate_per_sec: 100.0,
            warmup_s: 0.0,
            duration_s: 0.15,
            with_ids: false,
            follow: true,
            replay: 1,
            max_inflight_per_conn: 16,
            timeout_s: 2.0,
            catchup_s: 0.35,
            stub: false,
        };
        let report = run_load(cfg).await.expect("omit run");
        assert_eq!(report.exit_code(), EXIT_INTEGRITY);
        assert!(!report.integrity_ok);
        let f = report.follow.expect("follow");
        assert_eq!(f.missing, 1);
        assert_eq!(f.duplicates, 0);
        assert_eq!(f.order_errors, 0);
        assert!(f.unfinished.is_none());
        let r = report.replay.expect("replay");
        assert_eq!(r.missing, 1);
        assert_eq!(r.duplicates, 0);
        assert_eq!(r.order_errors, 0);
        assert!(r.unfinished.is_none());

        handle.shutdown();
        let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
    }
}
