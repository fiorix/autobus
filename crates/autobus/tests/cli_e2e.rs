//! End-to-end tests running the compiled `autobus` binary against a
//! stub-backed `autobus-nats` server.

#[path = "../../autobus-nats/tests/common/stub.rs"]
mod stub;

use std::fs;
use std::io::Write;
use std::net::SocketAddr;
use std::path::Path;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{ClusterId, Epoch, GenerationId, Offset, Permissions};
use autobus_core::ingress::{Gap, GapKind, PublishError, ReadError};
use autobus_core::position::{Cursor, Position};
use autobus_core::queue::QueueName;
use autobus_nats::{IngressHandle, NKeySeed, Server, ServerConfig};
use bytes::Bytes;
use stub::StubBackend;
use tempfile::tempdir;

const BIN: &str = env!("CARGO_BIN_EXE_autobus");

async fn spawn_server(
    backend: Arc<StubBackend>,
) -> (SocketAddr, IngressHandle, tokio::task::JoinHandle<()>) {
    let addr: SocketAddr = "127.0.0.1:0".parse().expect("addr");
    let (server, handle) = Server::bind(addr, backend, ServerConfig::default())
        .await
        .expect("bind");
    let bound = handle.local_addr();
    let task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    (bound, handle, task)
}

fn write_seed_file(dir: &Path, name: &str, seed: &NKeySeed) -> std::path::PathBuf {
    let path = dir.join(name);
    fs::write(&path, format!("{}\n", seed.seed_string())).expect("write seed");
    path
}

async fn run_cli(args: &[&str], stdin_data: Option<&[u8]>) -> Output {
    let owned_args: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
    let owned_stdin = stdin_data.map(|b| b.to_vec());
    tokio::task::spawn_blocking(move || {
        let mut cmd = Command::new(BIN);
        cmd.args(&owned_args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if owned_stdin.is_some() {
            cmd.stdin(Stdio::piped());
        } else {
            cmd.stdin(Stdio::null());
        }
        let mut child = cmd.spawn().expect("spawn autobus");
        if let Some(bytes) = owned_stdin {
            let mut stdin = child.stdin.take().expect("stdin");
            stdin.write_all(&bytes).expect("write stdin");
            drop(stdin);
        }
        child.wait_with_output().expect("wait autobus")
    })
    .await
    .expect("spawn_blocking join")
}

#[tokio::test]
async fn pub_and_read_single_json_headers_no_ack_and_formats() {
    let dir = tempdir().expect("tempdir");
    let gen_id: GenerationId = "7d91aa3f8e6d4920b65a741ac5500cef".parse().expect("gen");
    let backend = StubBackend::new(ClusterId([0x11; 16]), gen_id);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let key_path = write_seed_file(dir.path(), "admin.nk", &seed);
    let key_str = key_path.to_str().expect("utf8");

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. Single publish from positional DATA with --id and --header.
    let out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key_str,
            "pub",
            "orders",
            "hello-1",
            "--id",
            "m1",
            "--header",
            "X-Env=prod",
        ],
        None,
    )
    .await;
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    let cursor1 = String::from_utf8(out.stdout)
        .expect("utf8")
        .trim()
        .to_owned();
    assert_eq!(cursor1, format!("{gen_id}:1:1"));

    // 2. Duplicate --id returns same cursor with duplicate: true in --json.
    let out_dup = run_cli(
        &[
            "--server", &url, "--key", key_str, "--json", "pub", "orders", "hello-1", "--id", "m1",
        ],
        None,
    )
    .await;
    assert_eq!(out_dup.status.code(), Some(0));
    let dup_json: serde_json::Value = serde_json::from_slice(&out_dup.stdout).expect("json");
    assert_eq!(dup_json["cursor"], cursor1);
    assert_eq!(dup_json["duplicate"], true);

    // 3. Publish from --file and --stdin and --no-ack.
    let payload_file = dir.path().join("msg.txt");
    fs::write(&payload_file, "from-file").expect("write");
    let out_file = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key_str,
            "pub",
            "orders",
            "--file",
            payload_file.to_str().expect("utf8"),
        ],
        None,
    )
    .await;
    assert_eq!(out_file.status.code(), Some(0));

    let out_stdin = run_cli(
        &[
            "--server", &url, "--key", key_str, "pub", "orders", "--stdin",
        ],
        Some(b"from-stdin"),
    )
    .await;
    assert_eq!(out_stdin.status.code(), Some(0));

    let out_no_ack = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key_str,
            "pub",
            "orders",
            "fire-forget",
            "--no-ack",
        ],
        None,
    )
    .await;
    assert_eq!(out_no_ack.status.code(), Some(0));
    assert!(out_no_ack.stdout.is_empty());

    // 4. Read raw, jsonl, pretty, --show-headers, --no-newline, --limit 1.
    let read_raw = run_cli(
        &["--server", &url, "--key", key_str, "read", "orders"],
        None,
    )
    .await;
    assert_eq!(read_raw.status.code(), Some(0));
    let raw_lines: Vec<&str> = std::str::from_utf8(&read_raw.stdout)
        .expect("utf8")
        .lines()
        .collect();
    assert_eq!(
        raw_lines,
        vec!["hello-1", "from-file", "from-stdin", "fire-forget"]
    );

    let read_one = run_cli(
        &[
            "--server", &url, "--key", key_str, "read", "orders", "--limit", "1",
        ],
        None,
    )
    .await;
    assert_eq!(read_one.status.code(), Some(0));
    // Single-record raw mode omits trailing newline.
    assert_eq!(read_one.stdout, b"hello-1");

    let read_jsonl = run_cli(
        &[
            "--server", &url, "--key", key_str, "--json", "read", "orders", "--limit", "1",
        ],
        None,
    )
    .await;
    assert_eq!(read_jsonl.status.code(), Some(0));
    let j: serde_json::Value = serde_json::from_slice(&read_jsonl.stdout).expect("jsonl");
    assert_eq!(j["type"], "record");
    assert_eq!(j["cursor"], cursor1);
    assert_eq!(j["msg_id"], "m1");
    assert_eq!(j["data"], "hello-1");

    let read_pretty = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key_str,
            "read",
            "orders",
            "--format",
            "pretty",
            "--show-headers",
            "--limit",
            "1",
        ],
        None,
    )
    .await;
    assert_eq!(read_pretty.status.code(), Some(0));
    let pretty_text = String::from_utf8(read_pretty.stdout).expect("utf8");
    assert!(pretty_text.contains(&cursor1));
    assert!(pretty_text.contains("X-Env: prod"));
    assert!(pretty_text.contains("hello-1"));

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn pub_streaming_concurrency_dedup_refresh_and_exit_codes() {
    let dir = tempdir().expect("tempdir");
    let gen_id: GenerationId = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".parse().expect("gen");
    let backend = StubBackend::new(ClusterId([0x22; 16]), gen_id);
    let seed_rw = NKeySeed::generate_user();
    let seed_ro = NKeySeed::generate_user();
    backend.grant_key(seed_rw.client_key(), Permissions::ALL);
    backend.grant_key(seed_ro.client_key(), Permissions::READ);

    let rw_path = write_seed_file(dir.path(), "rw.nk", &seed_rw);
    let ro_path = write_seed_file(dir.path(), "ro.nk", &seed_ro);
    let rw = rw_path.to_str().expect("utf8");
    let ro = ro_path.to_str().expect("utf8");

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // Exit 2: --id rejected in line mode, invalid subject rejected.
    let bad_id = run_cli(
        &[
            "--server", &url, "--key", rw, "pub", "orders", "--lines", "--id", "nope",
        ],
        Some(b"a\n"),
    )
    .await;
    assert_eq!(bad_id.status.code(), Some(2));

    let bad_subj = run_cli(
        &["--server", &url, "--key", rw, "pub", "orders.*", "x"],
        None,
    )
    .await;
    assert_eq!(bad_subj.status.code(), Some(2));

    // Exit 4: permission denied on publish.
    let denied = run_cli(&["--server", &url, "--key", ro, "pub", "orders", "x"], None).await;
    assert_eq!(denied.status.code(), Some(4));

    // Exit 3: retryable error exhausts --retry-timeout.
    for _ in 0..8 {
        backend.script_publish(Err(PublishError::RecoveryInProgress));
    }
    let retry_fail = run_cli(
        &[
            "--server",
            &url,
            "--key",
            rw,
            "pub",
            "orders",
            "x",
            "--retry-timeout",
            "120ms",
        ],
        None,
    )
    .await;
    assert_eq!(retry_fail.status.code(), Some(3));
    backend.clear_scripts();

    // Exit 5: ambiguous outcome on uncertain publish prints Nats-Msg-Id on stderr.
    backend.script_publish(Err(PublishError::UnknownOutcome));
    backend.script_publish(Err(PublishError::UnknownOutcome));
    backend.script_publish(Err(PublishError::UnknownOutcome));
    let ambig = run_cli(
        &[
            "--server",
            &url,
            "--key",
            rw,
            "pub",
            "orders",
            "x",
            "--id",
            "ambig-42",
            "--retry-timeout",
            "80ms",
        ],
        None,
    )
    .await;
    assert_eq!(ambig.status.code(), Some(5));
    let ambig_err = String::from_utf8_lossy(&ambig.stderr);
    assert!(ambig_err.contains("ambig-42"), "stderr={ambig_err}");
    backend.clear_scripts();

    // Streaming line mode with --concurrency 4 and lowered dedup window refresh
    // on a fresh unsent line.
    backend.set_dedup_window_ms(60_000);
    // First line sees DedupWindowTooShort (simulating a cluster config lowering
    // before send), refreshes PUB.INFO, then succeeds.
    backend.script_publish(Err(PublishError::DedupWindowTooShort {
        effective_ms: 30_000,
    }));
    backend.set_dedup_window_ms(30_000);
    // Actually script PUB.INFO first at 60_000, then second call uses live 30_000.
    let q = QueueName::new("stream").expect("valid");
    backend.script_publish_info(Ok(autobus_core::ingress::PublishInfo {
        generation: gen_id,
        shard: autobus_core::hash::shard_of(&q, 256),
        epoch: Some(Epoch::FIRST),
        dedup_window_ms: 60_000,
        ready: true,
        id_ready: true,
        max_payload: 1024 * 1024,
        admission_budget_ms: 100,
    }));

    let stream_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            rw,
            "pub",
            "stream",
            "--lines",
            "--concurrency",
            "4",
        ],
        Some(b"l1\nl2\nl3\nl4\nl5\n"),
    )
    .await;
    assert_eq!(
        stream_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&stream_out.stderr)
    );
    let cursors: Vec<&str> = std::str::from_utf8(&stream_out.stdout)
        .expect("utf8")
        .lines()
        .collect();
    assert_eq!(cursors.len(), 5);
    assert_eq!(backend.record_count("stream"), 5);

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn read_cursor_file_fail_on_gap_skip_gap_and_resume() {
    let dir = tempdir().expect("tempdir");
    let gen1: GenerationId = "11111111111111111111111111111111".parse().expect("g1");
    let gen2: GenerationId = "22222222222222222222222222222222".parse().expect("g2");
    let backend = StubBackend::new(ClusterId([0x33; 16]), gen1);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let key_path = write_seed_file(dir.path(), "k.nk", &seed);
    let key = key_path.to_str().expect("utf8");
    let cursor_path = dir.path().join("events.cursor");
    let cursor_str = cursor_path.to_str().expect("utf8");

    let q = QueueName::new("events").expect("valid");
    backend.push_record_explicit(
        q.clone(),
        Position::new(gen1, Epoch::FIRST, Offset::new(1).expect("o")).expect("p"),
        1_700_000_000_001,
        None,
        Bytes::new(),
        Bytes::from_static(b"rec-1"),
    );
    backend.push_record_explicit(
        q.clone(),
        Position::new(gen1, Epoch::FIRST, Offset::new(2).expect("o")).expect("p"),
        1_700_000_000_002,
        None,
        Bytes::new(),
        Bytes::from_static(b"rec-2"),
    );
    backend.push_gap(
        None,
        Gap {
            kind: GapKind::Loss,
            next_after: Cursor::EpochEnd {
                generation: gen1,
                epoch: Epoch::FIRST,
            },
            reason: None,
        },
    );
    backend.set_generation(gen2, true);
    backend.push_record_explicit(
        q.clone(),
        Position::new(gen2, Epoch::FIRST, Offset::new(1).expect("o")).expect("p"),
        1_700_000_000_010,
        None,
        Bytes::new(),
        Bytes::from_static(b"rec-3"),
    );

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. --fail-on-gap emits only pre-gap records (rec-1, rec-2), checkpoints
    //    gen1:1:2 and exits 6.
    let run1 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "events",
            "--cursor-file",
            cursor_str,
            "--fail-on-gap",
        ],
        None,
    )
    .await;
    assert_eq!(run1.status.code(), Some(6));
    assert_eq!(String::from_utf8_lossy(&run1.stdout), "rec-1\nrec-2\n");
    let saved1: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&cursor_path).expect("read cursor"))
            .expect("json");
    assert_eq!(saved1["cursor"], format!("{gen1}:1:2"));

    // 2. Rerunning without --skip-gap stops immediately at the gap with zero
    //    stdout and leaves the cursor file at gen1:1:2 (exit 6).
    let run2 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "events",
            "--cursor-file",
            cursor_str,
            "--fail-on-gap",
        ],
        None,
    )
    .await;
    assert_eq!(run2.status.code(), Some(6));
    assert!(run2.stdout.is_empty());
    let saved2: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&cursor_path).expect("read cursor"))
            .expect("json");
    assert_eq!(saved2["cursor"], format!("{gen1}:1:2"));

    // 3. Rerunning with --skip-gap crosses the leading gap(s) (epoch end +
    //    cluster_recovery), emits rec-3 and advances cursor file to gen2:1:1.
    let run3 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "events",
            "--cursor-file",
            cursor_str,
            "--fail-on-gap",
            "--skip-gap",
            "--json",
        ],
        None,
    )
    .await;
    assert_eq!(
        run3.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&run3.stderr)
    );
    let json_lines: Vec<serde_json::Value> = std::str::from_utf8(&run3.stdout)
        .expect("utf8")
        .lines()
        .map(|l| serde_json::from_str(l).expect("jsonl"))
        .collect();
    assert_eq!(json_lines.len(), 3);
    assert_eq!(json_lines[0]["type"], "gap");
    assert_eq!(json_lines[1]["reason"], "cluster_recovery");
    assert_eq!(json_lines[2]["data"], "rec-3");

    let saved3: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&cursor_path).expect("read cursor"))
            .expect("json");
    assert_eq!(saved3["cursor"], format!("{gen2}:1:1"));

    // 4. Using the same cursor file on a different queue fails with exit 2.
    let mismatch = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "other",
            "--cursor-file",
            cursor_str,
        ],
        None,
    )
    .await;
    assert_eq!(mismatch.status.code(), Some(2));

    // 5. Read with transient unavailable error retries and succeeds.
    backend.script_read(Err(ReadError::Unavailable));
    let tail_out = run_cli(
        &["--server", &url, "--key", key, "read", "events", "--tail"],
        None,
    )
    .await;
    assert_eq!(tail_out.status.code(), Some(0));
    assert!(tail_out.stdout.is_empty());

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn read_follow_fails_over_via_connect_urls_and_stops_at_limit() {
    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x55; 16]);
    let gen_id: GenerationId = "55555555555555555555555555555555".parse().expect("g");
    let seed = NKeySeed::generate_user();
    let key_path = write_seed_file(dir.path(), "f.nk", &seed);
    let key = key_path.to_str().expect("utf8").to_owned();

    let b2 = StubBackend::new(cluster, gen_id);
    b2.grant_key(seed.client_key(), Permissions::ALL);
    let (addr2, handle2, task2) = spawn_server(Arc::clone(&b2)).await;

    let b1 = StubBackend::new(cluster, gen_id);
    b1.grant_key(seed.client_key(), Permissions::ALL);
    b1.set_connect_urls(vec![addr2.to_string()]);
    let (addr1, handle1, task1) = spawn_server(Arc::clone(&b1)).await;
    let url1 = format!("ws://{addr1}");

    let q = QueueName::new("live").expect("valid");
    b1.push_record_explicit(
        q.clone(),
        Position::new(gen_id, Epoch::FIRST, Offset::new(1).expect("o")).expect("p"),
        1_700_000_000_001,
        None,
        Bytes::new(),
        Bytes::from_static(b"msg-1"),
    );
    b2.push_record_explicit(
        q.clone(),
        Position::new(gen_id, Epoch::FIRST, Offset::new(1).expect("o")).expect("p"),
        1_700_000_000_001,
        None,
        Bytes::new(),
        Bytes::from_static(b"msg-1"),
    );

    let reader_task = tokio::spawn(async move {
        run_cli(
            &[
                "--server", &url1, "--key", &key, "read", "live", "--follow", "--wait", "200ms",
                "--limit", "2",
            ],
            None,
        )
        .await
    });

    // Wait briefly for msg-1 to be read from node 1, then kill node 1 and
    // publish msg-2 on node 2 so follow mode fails over transparently.
    tokio::time::sleep(Duration::from_millis(120)).await;
    handle1.shutdown();
    task1.await.expect("node 1 stopped");

    b2.push_record_explicit(
        q,
        Position::new(gen_id, Epoch::FIRST, Offset::new(2).expect("o")).expect("p"),
        1_700_000_000_002,
        None,
        Bytes::new(),
        Bytes::from_static(b"msg-2"),
    );

    let out = tokio::time::timeout(Duration::from_secs(5), reader_task)
        .await
        .expect("timeout")
        .expect("join");
    assert_eq!(
        out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), "msg-1\nmsg-2\n");

    handle2.shutdown();
    task2.await.expect("node 2 stopped");
}

#[tokio::test]
async fn cli_since_delimiter_no_newline_env_and_second_gap_after_skip() {
    let dir = tempdir().expect("tempdir");
    let gen_id: GenerationId = "88888888888888888888888888888888".parse().expect("g");
    let backend = StubBackend::new(ClusterId([0x88; 16]), gen_id);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let key_path = write_seed_file(dir.path(), "env.nk", &seed);
    let key = key_path.to_str().expect("utf8");

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // Streaming publish with custom multi-byte delimiter "--" using env vars.
    let mut cmd = Command::new(BIN);
    cmd.args(["pub", "delim", "--lines", "--delimiter=--"])
        .env("AUTOBUS_SERVER", &url)
        .env("AUTOBUS_KEY", key)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    let out = tokio::task::spawn_blocking(move || {
        let mut child = cmd.spawn().expect("spawn");
        let mut stdin = child.stdin.take().expect("stdin");
        stdin.write_all(b"alpha--beta--").expect("write");
        drop(stdin);
        child.wait_with_output().expect("wait")
    })
    .await
    .expect("join");
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(backend.record_count("delim"), 2);

    // --no-newline concatenates raw payloads without trailing newlines.
    let no_nl = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "delim",
            "--no-newline",
        ],
        None,
    )
    .await;
    assert_eq!(no_nl.status.code(), Some(0));
    assert_eq!(no_nl.stdout, b"alphabeta");

    // --since with RFC 3339 timestamp selects matching records only.
    let q_ts = QueueName::new("timed").expect("q");
    backend.push_record_explicit(
        q_ts.clone(),
        Position::new(gen_id, Epoch::FIRST, Offset::new(10).expect("o")).expect("p"),
        1_700_000_000_000,
        None,
        Bytes::new(),
        Bytes::from_static(b"old"),
    );
    backend.push_record_explicit(
        q_ts.clone(),
        Position::new(gen_id, Epoch::FIRST, Offset::new(11).expect("o")).expect("p"),
        1_700_000_100_000,
        None,
        Bytes::new(),
        Bytes::from_static(b"new"),
    );
    let since_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "timed",
            "--since",
            "2023-11-14T22:14:00Z",
        ],
        None,
    )
    .await;
    assert_eq!(since_out.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&since_out.stdout), "new\n");

    // --fail-on-gap + --skip-gap skips only the leading gap, emits middle
    // record, checkpoints it and exits 6 on the second gap.
    let q_gap = QueueName::new("twogaps").expect("q");
    backend.push_gap(
        Some(q_gap.clone()),
        Gap {
            kind: GapKind::Trimmed,
            next_after: Cursor::At {
                generation: gen_id,
                epoch: Epoch::FIRST,
                offset: Offset::new(20).expect("o"),
            },
            reason: None,
        },
    );
    backend.push_record_explicit(
        q_gap.clone(),
        Position::new(gen_id, Epoch::FIRST, Offset::new(21).expect("o")).expect("p"),
        1_700_000_200_000,
        None,
        Bytes::new(),
        Bytes::from_static(b"middle"),
    );
    backend.push_gap(
        Some(q_gap),
        Gap {
            kind: GapKind::Loss,
            next_after: Cursor::At {
                generation: gen_id,
                epoch: Epoch::FIRST,
                offset: Offset::new(25).expect("o"),
            },
            reason: None,
        },
    );
    let cursor_path = dir.path().join("twogaps.cursor");
    let skip_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "twogaps",
            "--cursor-file",
            cursor_path.to_str().expect("utf8"),
            "--fail-on-gap",
            "--skip-gap",
        ],
        None,
    )
    .await;
    assert_eq!(skip_out.status.code(), Some(6));
    assert_eq!(String::from_utf8_lossy(&skip_out.stdout), "middle\n");
    let saved: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&cursor_path).expect("cursor")).expect("json");
    assert_eq!(saved["cursor"], format!("{gen_id}:1:21"));

    handle.shutdown();
    task.await.expect("stopped");
}
