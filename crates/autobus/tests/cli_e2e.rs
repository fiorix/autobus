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
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).expect("chmod 0600");
    }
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
    backend.set_sticky_publish_error(Some(PublishError::RecoveryInProgress));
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
            "400ms",
        ],
        None,
    )
    .await;
    assert_eq!(
        retry_fail.status.code(),
        Some(3),
        "stderr={}",
        String::from_utf8_lossy(&retry_fail.stderr)
    );
    backend.clear_scripts();

    // Exit 5: ambiguous outcome on uncertain publish prints Nats-Msg-Id on stderr.
    backend.set_sticky_publish_error(Some(PublishError::UnknownOutcome));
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
            "400ms",
        ],
        None,
    )
    .await;
    assert_eq!(
        ambig.status.code(),
        Some(5),
        "stderr={}",
        String::from_utf8_lossy(&ambig.stderr)
    );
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

    // Spawn reader with piped stdout and wait deterministically for "msg-1\n"
    // before shutting down node 1, avoiding fixed sleeps.
    let mut child = Command::new(BIN)
        .args([
            "--server", &url1, "--key", &key, "read", "live", "--follow", "--wait", "200ms",
            "--limit", "2",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn reader");
    let stdout = child.stdout.take().expect("stdout");
    let (first_tx, first_rx) = tokio::sync::oneshot::channel::<String>();
    let reader_task = tokio::task::spawn_blocking(move || {
        use std::io::{BufRead, BufReader};
        let mut reader = BufReader::new(stdout);
        let mut line1 = String::new();
        reader.read_line(&mut line1).expect("read line 1");
        let _ = first_tx.send(line1.clone());
        let mut rest = String::new();
        let _ = std::io::Read::read_to_string(&mut reader, &mut rest);
        let output = child.wait_with_output().expect("wait");
        (
            output.status.code(),
            format!("{line1}{rest}"),
            output.stderr,
        )
    });

    let first_line = tokio::time::timeout(Duration::from_secs(15), first_rx)
        .await
        .expect("timed out waiting for msg-1")
        .expect("first line");
    assert_eq!(first_line, "msg-1\n");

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

    let (code, all_stdout, stderr) = tokio::time::timeout(Duration::from_secs(15), reader_task)
        .await
        .expect("timeout")
        .expect("join");
    assert_eq!(code, Some(0), "stderr={}", String::from_utf8_lossy(&stderr));
    assert_eq!(all_stdout, "msg-1\nmsg-2\n");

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

#[tokio::test]
async fn pub_uncertain_retry_dedup_oversize_streaming_before_eof_and_concurrency_drain() {
    let dir = tempdir().expect("tempdir");
    let gen_id: GenerationId = "99999999999999999999999999999999".parse().expect("g");
    let backend = StubBackend::new(ClusterId([0x99; 16]), gen_id);
    backend.set_max_payload(256);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let key_path = write_seed_file(dir.path(), "k.nk", &seed);
    let key = key_path.to_str().expect("utf8").to_owned();

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. Oversize publish fails locally with exit 2 (not ambiguous exit 5).
    let big = "x".repeat(300);
    let over = run_cli(
        &["--server", &url, "--key", &key, "pub", "orders", &big],
        None,
    )
    .await;
    assert_eq!(over.status.code(), Some(2));
    assert_eq!(backend.record_count("orders"), 0);

    // 2. Publish accepted on server then reply lost (both UnknownOutcome and
    //    client timeout), retried with same --id -> returns duplicate ack and
    //    stores exactly ONE record each.
    backend.script_accept_then_err(PublishError::UnknownOutcome);
    let retried = run_cli(
        &[
            "--server", &url, "--key", &key, "--json", "pub", "orders", "once", "--id", "dedup-1",
        ],
        None,
    )
    .await;
    assert_eq!(retried.status.code(), Some(0));
    let j: serde_json::Value = serde_json::from_slice(&retried.stdout).expect("json");
    assert_eq!(j["duplicate"], true);
    assert_eq!(backend.record_count("orders"), 1);

    backend.script_accept_then_delay(Duration::from_secs(5));
    let retried_timeout = run_cli(
        &[
            "--server",
            &url,
            "--key",
            &key,
            "--timeout",
            "1s",
            "--json",
            "pub",
            "orders",
            "once-timeout",
            "--id",
            "dedup-2",
        ],
        None,
    )
    .await;
    assert_eq!(
        retried_timeout.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&retried_timeout.stderr)
    );
    let j2: serde_json::Value = serde_json::from_slice(&retried_timeout.stdout).expect("json");
    assert_eq!(j2["duplicate"], true);
    assert_eq!(backend.record_count("orders"), 2);

    // 3. No-ID publish timing out exits 5 immediately without retrying.
    backend.script_publish_delayed(Err(PublishError::ShardUnavailable), Duration::from_secs(5));
    let no_id_to = run_cli(
        &[
            "--server",
            &url,
            "--key",
            &key,
            "--timeout",
            "1s",
            "pub",
            "orders",
            "no-id-msg",
        ],
        None,
    )
    .await;
    assert_eq!(
        no_id_to.status.code(),
        Some(5),
        "stderr={}",
        String::from_utf8_lossy(&no_id_to.stderr)
    );
    backend.clear_scripts();

    // 4. Slow reconnect past dedup window refuses resend and deterministically
    //    exits 5 with the message ID on stderr and only 1 record stored.
    let stalled_listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind stalled");
    let stalled_addr = stalled_listener.local_addr().expect("stalled addr");
    let (stop_tx, stop_rx) = std::sync::mpsc::channel::<()>();
    let stalled_thread = std::thread::spawn(move || {
        if let Ok((_sock, _)) = stalled_listener.accept() {
            let _ = stop_rx.recv_timeout(Duration::from_secs(15));
        }
    });
    backend.set_dedup_window_ms(1_600);
    backend.script_accept_then_delay(Duration::from_secs(5));
    let servers_arg = format!("{url},ws://{stalled_addr}");
    let past_window = run_cli(
        &[
            "--server",
            &servers_arg,
            "--key",
            &key,
            "--timeout",
            "1s",
            "pub",
            "winq",
            "once",
            "--id",
            "win-1",
            "--retry-timeout",
            "5s",
        ],
        None,
    )
    .await;
    let _ = stop_tx.send(());
    let _ = stalled_thread.join();
    assert_eq!(
        past_window.status.code(),
        Some(5),
        "slow reconnect past dedup safe window must exit 5; stderr={}",
        String::from_utf8_lossy(&past_window.stderr)
    );
    assert!(
        String::from_utf8_lossy(&past_window.stderr).contains("win-1"),
        "stderr must report ambiguous message id"
    );
    assert_eq!(backend.record_count("winq"), 1);
    backend.set_dedup_window_ms(120_000);
    backend.clear_scripts();

    // 5. Incremental streaming pub publishes line 1 while stdin is still open.
    let mut child = Command::new(BIN)
        .args(["--server", &url, "--key", &key, "pub", "incq", "--lines"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn");
    let mut stdin = child.stdin.take().expect("stdin");
    let stdout = child.stdout.take().expect("stdout");
    let (line_tx, line_rx) = tokio::sync::oneshot::channel::<String>();
    let out_reader = tokio::task::spawn_blocking(move || {
        use std::io::{BufRead, BufReader};
        let mut r = BufReader::new(stdout);
        let mut line = String::new();
        r.read_line(&mut line).expect("line 1");
        let _ = line_tx.send(line);
        let mut rest = String::new();
        let _ = std::io::Read::read_to_string(&mut r, &mut rest);
        rest
    });
    stdin.write_all(b"live-line-1\n").expect("write line 1");
    stdin.flush().expect("flush");
    // Line 1 MUST be acknowledged while stdin is STILL open!
    let ack_line = tokio::time::timeout(Duration::from_secs(15), line_rx)
        .await
        .expect("line 1 must publish before EOF")
        .expect("line");
    assert!(ack_line.contains(&gen_id.to_string()));
    drop(stdin);
    let _ = out_reader.await;
    let status = child.wait().expect("wait");
    assert_eq!(status.code(), Some(0));

    // 6. --concurrency > 1 preserves completed and in-flight sibling acks when
    //    one line fails ambiguously. Script "b" to fail uncertain then observe
    //    GenerationChanged (immediate exit 5 regardless of clock), while "c"
    //    stays in flight until "b" hits its terminal error.
    backend.script_publish_for_payload(b"b", PublishError::UnknownOutcome);
    backend.script_publish_for_payload(
        b"b",
        PublishError::GenerationChanged {
            active: GenerationId([0xee; 16]),
        },
    );
    backend.hold_payload_until_scripts_done(b"c");
    let conc_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            &key,
            "pub",
            "concq",
            "--lines",
            "--concurrency",
            "4",
            "--retry-timeout",
            "15s",
        ],
        Some(b"a\nb\nc\nd\n"),
    )
    .await;
    backend.clear_scripts();
    // Every successful sibling ack (a, c, d) must be printed before returning exit 5.
    assert_eq!(
        conc_out.status.code(),
        Some(5),
        "stderr={}",
        String::from_utf8_lossy(&conc_out.stderr)
    );
    assert!(
        String::from_utf8_lossy(&conc_out.stderr).contains("Nats-Msg-Id="),
        "stderr={}",
        String::from_utf8_lossy(&conc_out.stderr)
    );
    let printed = String::from_utf8_lossy(&conc_out.stdout).lines().count();
    assert_eq!(
        printed, 3,
        "expected all 3 sibling acks printed, got {printed}"
    );
    assert_eq!(backend.record_count("concq"), 3);

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn read_cursor_scope_protected_with_selector_empty_watermark_advance_tail_items_and_follow_gap()
 {
    let dir = tempdir().expect("tempdir");
    let gen_id: GenerationId = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb".parse().expect("g");
    let backend = StubBackend::new(ClusterId([0xbb; 16]), gen_id);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let key_path = write_seed_file(dir.path(), "k.nk", &seed);
    let key = key_path.to_str().expect("utf8").to_owned();

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. Existing cursor file for "orders" must NOT be overwritten when reading
    //    "payments" with --after.
    let cursor_path = dir.path().join("orders.cursor");
    let cursor_str = cursor_path.to_str().expect("utf8");
    let q_orders = QueueName::new("orders").expect("q");
    backend.push_record_explicit(
        q_orders,
        Position::new(gen_id, Epoch::FIRST, Offset::new(1).expect("o")).expect("p"),
        1_700_000_000_001,
        None,
        Bytes::new(),
        Bytes::from_static(b"o1"),
    );
    let r1 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            &key,
            "read",
            "orders",
            "--cursor-file",
            cursor_str,
        ],
        None,
    )
    .await;
    assert_eq!(r1.status.code(), Some(0));
    let before = fs::read_to_string(&cursor_path).expect("cursor");

    let wrong = run_cli(
        &[
            "--server",
            &url,
            "--key",
            &key,
            "read",
            "payments",
            "--after",
            &format!("{gen_id}:0:0"),
            "--cursor-file",
            cursor_str,
        ],
        None,
    )
    .await;
    assert_eq!(wrong.status.code(), Some(2));
    assert_eq!(fs::read_to_string(&cursor_path).expect("unchanged"), before);

    // 2. Non-follow read continues past an empty batch that advanced the
    //    watermark.
    let q_scan = QueueName::new("scanq").expect("q");
    let mid_cursor = Cursor::At {
        generation: gen_id,
        epoch: Epoch::FIRST,
        offset: Offset::new(50).expect("o"),
    };
    backend.script_read(Ok(autobus_core::ingress::ReadBatch {
        items: Vec::new(),
        next_after: mid_cursor,
    }));
    backend.push_record_explicit(
        q_scan,
        Position::new(gen_id, Epoch::FIRST, Offset::new(51).expect("o")).expect("p"),
        1_700_000_000_051,
        None,
        Bytes::new(),
        Bytes::from_static(b"after-scan"),
    );
    let scan_out = run_cli(&["--server", &url, "--key", &key, "read", "scanq"], None).await;
    assert_eq!(scan_out.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&scan_out.stdout), "after-scan\n");

    // 3. --tail emits records if the tail read raced a commit.
    let q_tail = QueueName::new("tailq").expect("q");
    let tail_rec = autobus_core::record::Record::new(autobus_core::record::RecordFields {
        position: Position::new(gen_id, Epoch::FIRST, Offset::new(9).expect("o")).expect("p"),
        queue: q_tail,
        timestamp_ms: 1_700_000_000_009,
        msg_id: None,
        headers: Bytes::new(),
        payload: Bytes::from_static(b"raced-tail"),
    });
    backend.script_read(Ok(autobus_core::ingress::ReadBatch {
        items: vec![autobus_core::ingress::ReadItem::Record(tail_rec.clone())],
        next_after: tail_rec.position().cursor(),
    }));
    let tail_out = run_cli(
        &["--server", &url, "--key", &key, "read", "tailq", "--tail"],
        None,
    )
    .await;
    assert_eq!(tail_out.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&tail_out.stdout), "raced-tail\n");

    // 4. --fail-on-gap --skip-gap --follow disarms after an empty batch and
    //    exits 6 when a later gap arrives.
    let q_fg = QueueName::new("followgap").expect("q");
    let backend_bg = Arc::clone(&backend);
    let q_fg_bg = q_fg.clone();
    let gap_pusher = tokio::spawn(async move {
        // Wait until the 2nd follow read is parked, proving the 1st empty batch
        // already returned to the CLI and disarmed --skip-gap.
        backend_bg.wait_for_read_waits(2).await;
        backend_bg.push_gap(
            Some(q_fg_bg),
            Gap {
                kind: GapKind::Loss,
                next_after: Cursor::At {
                    generation: gen_id,
                    epoch: Epoch::FIRST,
                    offset: Offset::new(100).expect("o"),
                },
                reason: None,
            },
        );
    });
    let fg_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            &key,
            "read",
            "followgap",
            "--follow",
            "--wait",
            "60ms",
            "--fail-on-gap",
            "--skip-gap",
        ],
        None,
    )
    .await;
    gap_pusher.await.expect("pusher");
    assert_eq!(fg_out.status.code(), Some(6));

    // 5. Missing/unreadable and malformed --key files exit 2.
    let bad_key = run_cli(
        &[
            "--server",
            &url,
            "--key",
            "/nonexistent/autobus-test.nk",
            "read",
            "orders",
        ],
        None,
    )
    .await;
    assert_eq!(bad_key.status.code(), Some(2));

    let corrupt_key_path = dir.path().join("corrupt.nk");
    fs::write(&corrupt_key_path, "not-an-nkey-seed\n").expect("write");
    let corrupt_key = run_cli(
        &[
            "--server",
            &url,
            "--key",
            corrupt_key_path.to_str().expect("utf8"),
            "read",
            "orders",
        ],
        None,
    )
    .await;
    assert_eq!(corrupt_key.status.code(), Some(2));

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn pub_and_read_fail_over_on_timeout_persistent_503_verbose_and_sigterm() {
    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x77; 16]);
    let gen_id: GenerationId = "77777777777777777777777777777777".parse().expect("gen");
    let seed = NKeySeed::generate_user();
    let key_path = write_seed_file(dir.path(), "fo.nk", &seed);
    let key = key_path.to_str().expect("utf8").to_owned();

    let b1 = StubBackend::new(cluster, gen_id);
    b1.grant_key(seed.client_key(), Permissions::ALL);
    let (addr1, handle1, task1) = spawn_server(Arc::clone(&b1)).await;

    let b2 = StubBackend::new(cluster, gen_id);
    b2.grant_key(seed.client_key(), Permissions::ALL);
    let (addr2, handle2, task2) = spawn_server(Arc::clone(&b2)).await;

    let servers = format!("ws://{addr1},ws://{addr2}");

    // 1. Publish timeout on node 1 rotates to node 2 and succeeds while -v emits
    //    PUB.INFO and retry diagnostics.
    b1.script_publish_delayed(Err(PublishError::ShardUnavailable), Duration::from_secs(5));
    let fo_timeout = run_cli(
        &[
            "--server",
            &servers,
            "--key",
            &key,
            "--timeout",
            "1s",
            "-v",
            "pub",
            "foq",
            "via-timeout",
            "--id",
            "fo-to-1",
            "--retry-timeout",
            "15s",
        ],
        None,
    )
    .await;
    assert_eq!(
        fo_timeout.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&fo_timeout.stderr)
    );
    assert_eq!(b2.record_count("foq"), 1);
    let fo_err = String::from_utf8_lossy(&fo_timeout.stderr);
    assert!(fo_err.contains("PUB.INFO"), "stderr={fo_err}");
    assert!(fo_err.contains("retry in"), "stderr={fo_err}");

    // 2. Persistent retryable 503 on node 1 rotates to node 2 for both pub
    //    and read.
    b1.clear_scripts();
    b1.set_sticky_publish_error(Some(PublishError::ShardUnavailable));
    let fo_pub_503 = run_cli(
        &[
            "--server",
            &servers,
            "--key",
            &key,
            "pub",
            "foq",
            "via-503",
            "--id",
            "fo-503-1",
            "--retry-timeout",
            "15s",
        ],
        None,
    )
    .await;
    assert_eq!(
        fo_pub_503.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&fo_pub_503.stderr)
    );
    assert_eq!(b2.record_count("foq"), 2);

    b1.set_sticky_read_error(Some(ReadError::Unavailable));
    let fo_read_503 = run_cli(
        &[
            "--server",
            &servers,
            "--key",
            &key,
            "--timeout",
            "15s",
            "-v",
            "read",
            "foq",
        ],
        None,
    )
    .await;
    assert_eq!(
        fo_read_503.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&fo_read_503.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&fo_read_503.stdout),
        "via-timeout\nvia-503\n"
    );
    let read_err = String::from_utf8_lossy(&fo_read_503.stderr);
    assert!(read_err.contains("retrying in"), "stderr={read_err}");
    assert!(read_err.contains("batch items="), "stderr={read_err}");

    // 3. SIGTERM in follow mode exits 0 cleanly via persistent signal stream.
    #[cfg(unix)]
    {
        let mut child = Command::new(BIN)
            .args([
                "--server",
                &format!("ws://{addr2}"),
                "--key",
                &key,
                "read",
                "foq",
                "--follow",
                "--wait",
                "1s",
            ])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn follow");
        let pid = child.id();
        let stdout = child.stdout.take().expect("stdout");
        let (seen_tx, seen_rx) = tokio::sync::oneshot::channel::<()>();
        let waiter = tokio::task::spawn_blocking(move || {
            use std::io::{BufRead, BufReader};
            let mut r = BufReader::new(stdout);
            let mut l1 = String::new();
            r.read_line(&mut l1).expect("line 1");
            let mut l2 = String::new();
            r.read_line(&mut l2).expect("line 2");
            let _ = seen_tx.send(());
            child.wait_with_output().expect("wait")
        });
        tokio::time::timeout(Duration::from_secs(15), seen_rx)
            .await
            .expect("saw initial lines")
            .expect("chan");
        let kill_status = Command::new("kill")
            .args(["-TERM", &pid.to_string()])
            .status()
            .expect("kill");
        assert!(kill_status.success());
        let output = tokio::time::timeout(Duration::from_secs(15), waiter)
            .await
            .expect("sigterm exits cleanly")
            .expect("join");
        assert_eq!(
            output.status.code(),
            Some(0),
            "stderr={}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    handle1.shutdown();
    task1.await.expect("node 1 stopped");
    handle2.shutdown();
    task2.await.expect("node 2 stopped");
}

#[tokio::test]
async fn cli_admin_info_node_list_promote_shard_and_token_create_end_to_end() {
    use std::collections::BTreeMap;

    use autobus_core::id::{
        ClientKey, EpochKey, Incarnation, JoinToken, NodeId, NodeKey, ReplicaId, Roles, ShardId,
        Slot, TokenId,
    };
    use autobus_core::registry::{
        ClusterView, Command as RegCommand, EpochView, NodeState, NodeView, Phase, RegistryView,
        Rejected, Settings, ShardView, TokenView,
    };
    use autobus_nats::{
        ClusterInfoResponse, KeyListResponse, NodeListResponse, NodePromoteResponse,
        ShardInfoResponse, ShardListResponse, TokenListResponse, encode_lower_hex,
        encode_user_public_key, token_hash,
    };

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x5a; 16]);
    let gen_id: GenerationId = "5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a5a".parse().expect("g");
    let backend = StubBackend::new(cluster, gen_id);
    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);
    let key_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let key = key_path.to_str().expect("utf8");
    let read_key_path = write_seed_file(dir.path(), "read.nk", &read_seed);
    let read_key = read_key_path.to_str().expect("utf8");

    let mut nodes = BTreeMap::new();
    for id in 1u64..=4 {
        nodes.insert(
            NodeId(id),
            NodeView {
                replica: ReplicaId(id as u32),
                key: NodeKey([id as u8; 32]),
                url: format!("wss://n{id}.example.com:7422"),
                zone: Some(format!("z{id}")),
                roles: Roles::ALL,
                weight: 10,
                state: NodeState::Active,
                up: true,
                boot: Some(Slot(5 + id)),
                stopped: false,
                suspected_by: BTreeMap::new(),
            },
        );
    }
    let inc = |n: u64, s: u64| Incarnation {
        generation: gen_id,
        node: NodeId(n),
        boot_slot: Slot(s),
    };
    let s0_key = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let shard0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: Some(s0_key),
        epochs: vec![Arc::new(EpochView {
            key: s0_key,
            sequencer: inc(1, 6),
            replicas: vec![inc(1, 6), inc(2, 7), inc(3, 8)],
            dedup_window_ms: 120_000,
            created: Slot(10),
            superseded: None,
            phase: Phase::Open,
            last_transition_ms: 1_000,
            fenced: Vec::new(),
            committed_prefix: Offset::new(12).expect("o"),
            durable: vec![
                Offset::new(12).expect("o"),
                Offset::new(12).expect("o"),
                Offset::new(12).expect("o"),
            ],
            decision: None,
            stopped: false,
            recovered: None,
            locations: Vec::new(),
        })],
        high_water: Some(Epoch::FIRST),
        trim: None,
        store_gate: Some(Slot(10)),
        write_cap: None,
        id_hold: None,
    });
    let shard1 = Arc::new(ShardView {
        shard: ShardId(1),
        current: None,
        epochs: Vec::new(),
        high_water: None,
        trim: None,
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    let mut keys = BTreeMap::new();
    keys.insert(admin_seed.client_key(), Permissions::ALL);
    keys.insert(read_seed.client_key(), Permissions::READ);
    keys.insert(ClientKey([0x77; 32]), Permissions::PUBLISH);

    let mut tokens = BTreeMap::new();
    tokens.insert(
        TokenId([0x12; 16]),
        TokenView {
            secret_sha256: [0xde; 32],
            expires_ms: 900_000,
            uses_left: 2,
            roles: Roles::ALL,
        },
    );
    tokens.insert(
        TokenId([0x34; 16]),
        TokenView {
            secret_sha256: [0xad; 32],
            expires_ms: 950_000,
            uses_left: 1,
            roles: Roles::STORAGE,
        },
    );

    backend.set_registry_view(Some(Arc::new(RegistryView {
        applied: Slot(20),
        time_ms: 50_000,
        tick_seq: 5,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen_id],
            shard_count: 2,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            voters: vec![ReplicaId(1)],
            change: None,
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(keys),
        tokens: Arc::new(tokens),
        shards: vec![shard0, shard1],
    })));
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. autobus info --json
    let info_out = run_cli(&["--server", &url, "--key", key, "--json", "info"], None).await;
    assert_eq!(
        info_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&info_out.stderr)
    );
    let info: ClusterInfoResponse = serde_json::from_slice(&info_out.stdout).expect("info json");
    assert_eq!(info.cluster_id, cluster.to_string());
    assert_eq!(info.voters, vec![1]);
    assert_eq!(info.node_count, 4);

    // 2. autobus node list --json (force multi-page pagination under 800B cap)
    backend.set_max_payload(800);
    let nl_out = run_cli(
        &["--server", &url, "--key", key, "--json", "node", "list"],
        None,
    )
    .await;
    backend.set_max_payload(1 << 20);
    assert_eq!(
        nl_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&nl_out.stderr)
    );
    let nl: NodeListResponse = serde_json::from_slice(&nl_out.stdout).expect("node list json");
    assert_eq!(
        nl.nodes.iter().map(|n| n.node_id).collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert_eq!(nl.next_cursor, None);

    // 3. autobus node promote 3 2 --json (multi-node promote sorted ascending)
    let pr_out = run_cli(
        &[
            "--server", &url, "--key", key, "--json", "node", "promote", "3", "2",
        ],
        None,
    )
    .await;
    assert_eq!(
        pr_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&pr_out.stderr)
    );
    let pr: NodePromoteResponse = serde_json::from_slice(&pr_out.stdout).expect("promote json");
    assert_eq!(pr.voters, vec![1, 2, 3]);

    // Refusal printed on stderr with non-zero exit code.
    backend.script_admin(Ok(Err(Rejected::ChangePending)));
    let pr_fail = run_cli(
        &["--server", &url, "--key", key, "node", "promote", "4"],
        None,
    )
    .await;
    assert_eq!(pr_fail.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&pr_fail.stderr)
            .contains("voter reconfiguration is already pending"),
        "stderr={}",
        String::from_utf8_lossy(&pr_fail.stderr)
    );

    // 4. autobus shard list --stalled --json & autobus shard info 0 --json
    let sl_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "--json",
            "shard",
            "list",
            "--stalled",
        ],
        None,
    )
    .await;
    assert_eq!(
        sl_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&sl_out.stderr)
    );
    let sl: ShardListResponse = serde_json::from_slice(&sl_out.stdout).expect("shard list json");
    assert_eq!(
        sl.shards.iter().map(|s| s.shard).collect::<Vec<_>>(),
        vec![1]
    );

    let si_out = run_cli(
        &[
            "--server", &url, "--key", key, "--json", "shard", "info", "0",
        ],
        None,
    )
    .await;
    assert_eq!(
        si_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&si_out.stderr)
    );
    let si: ShardInfoResponse = serde_json::from_slice(&si_out.stdout).expect("shard info json");
    assert_eq!(si.shard, 0);
    assert_eq!(si.epochs.len(), 1);
    assert_eq!(si.epochs[0].committed_prefix, 12);

    // 5. autobus token create --ttl 2h --uses 3 --roles storage --json
    //    reads registry_time_ms (50_000) once from $AB.API.INFO, adds 2h
    //    (7_200_000 ms), and sends the exact same fixed expires_ms (7_250_000)
    //    even across a transient NotReady retry.
    backend.script_admin(Err(autobus_core::ingress::AdminError::NotReady));
    let tc_out = run_cli(
        &[
            "--server", &url, "--key", key, "--json", "token", "create", "--ttl", "2h", "--uses",
            "3", "--roles", "storage",
        ],
        None,
    )
    .await;
    assert_eq!(
        tc_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&tc_out.stderr)
    );
    let tc_json: serde_json::Value = serde_json::from_slice(&tc_out.stdout).expect("token json");
    let token_str = tc_json["token"].as_str().expect("token string");
    assert_eq!(tc_json["expires_ms"].as_u64(), Some(7_250_000));
    let parsed_token: JoinToken = token_str.parse().expect("valid JoinToken text");
    assert_eq!(parsed_token.cluster, cluster);

    let recorded = backend.recorded_admin_commands();
    let expected_cmd = RegCommand::TokenCreate {
        by: admin_seed.client_key(),
        token: parsed_token.token,
        secret_sha256: token_hash(&parsed_token),
        expires_ms: 7_250_000,
        uses: 3,
        roles: Roles::STORAGE,
    };
    let len = recorded.len();
    assert!(len >= 2);
    // Both the failed first attempt and the successful retry carried the exact
    // same request and expires_ms.
    assert_eq!(recorded[len - 2].1, expected_cmd);
    assert_eq!(recorded[len - 1].1, expected_cmd);

    // 5b. Rejected::TokenRefused on token create means expiry had already
    //     passed: CLI says so on stderr and exits 1 (refusal, not retryable).
    backend.script_admin(Ok(Err(Rejected::TokenRefused)));
    let tc_expired = run_cli(
        &[
            "--server", &url, "--key", key, "token", "create", "--ttl", "1s",
        ],
        None,
    )
    .await;
    assert_eq!(tc_expired.status.code(), Some(1));
    let tc_exp_err = String::from_utf8_lossy(&tc_expired.stderr);
    assert!(
        tc_exp_err.contains("expiry") && tc_exp_err.contains("passed"),
        "stderr={tc_exp_err}"
    );

    // 6. autobus token list [--json] auto-paginates, includes the created token
    //    without exposing secrets or hashes, and requires admin permission.
    backend.set_max_payload(340);
    let tl_out = run_cli(
        &["--server", &url, "--key", key, "--json", "token", "list"],
        None,
    )
    .await;
    backend.set_max_payload(1 << 20);
    assert_eq!(
        tl_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&tl_out.stderr)
    );
    let tl_text = String::from_utf8_lossy(&tl_out.stdout);
    assert!(!tl_text.contains("secret"));
    assert!(!tl_text.contains(&encode_lower_hex(&[0xde; 32])));
    assert!(!tl_text.contains(&encode_lower_hex(&token_hash(&parsed_token))));
    let tl: TokenListResponse = serde_json::from_slice(&tl_out.stdout).expect("token list json");
    assert_eq!(tl.tokens.len(), 3);
    assert_eq!(tl.next_cursor, None);
    let created_entry = tl
        .tokens
        .iter()
        .find(|t| t.token_id == parsed_token.token.to_string())
        .expect("created token listed");
    assert_eq!(created_entry.expires_ms, 7_250_000);
    assert_eq!(created_entry.uses_left, 3);
    assert_eq!(created_entry.roles, vec!["storage"]);

    let tl_denied = run_cli(
        &["--server", &url, "--key", read_key, "token", "list"],
        None,
    )
    .await;
    assert_eq!(tl_denied.status.code(), Some(4));

    let tl_plain = run_cli(&["--server", &url, "--key", key, "token", "list"], None).await;
    assert_eq!(tl_plain.status.code(), Some(0));
    let tl_plain_out = String::from_utf8_lossy(&tl_plain.stdout);
    assert!(tl_plain_out.contains("TOKEN_ID\tUSES_LEFT\tEXPIRES_MS\tROLES"));
    assert!(tl_plain_out.contains(&parsed_token.token.to_string()));
    assert!(!tl_plain_out.contains(&encode_lower_hex(&token_hash(&parsed_token))));

    // 7. autobus key list [--json] auto-paginates canonical U... NKeys and
    //    requires admin permission.
    backend.set_max_payload(340);
    let kl_out = run_cli(
        &["--server", &url, "--key", key, "--json", "key", "list"],
        None,
    )
    .await;
    backend.set_max_payload(1 << 20);
    assert_eq!(
        kl_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&kl_out.stderr)
    );
    let kl: KeyListResponse = serde_json::from_slice(&kl_out.stdout).expect("key list json");
    assert_eq!(kl.keys.len(), 3);
    assert_eq!(kl.next_cursor, None);
    assert!(
        kl.keys.iter().any(|k| k.key == admin_seed.public_key()
            && k.permissions == vec!["publish", "read", "admin"])
    );
    assert!(
        kl.keys
            .iter()
            .any(|k| k.key == read_seed.public_key() && k.permissions == vec!["read"])
    );
    assert!(
        kl.keys
            .iter()
            .any(|k| k.key == encode_user_public_key(ClientKey([0x77; 32]))
                && k.permissions == vec!["publish"])
    );

    let kl_denied = run_cli(&["--server", &url, "--key", read_key, "key", "list"], None).await;
    assert_eq!(kl_denied.status.code(), Some(4));

    let kl_plain = run_cli(&["--server", &url, "--key", key, "key", "list"], None).await;
    assert_eq!(kl_plain.status.code(), Some(0));
    let kl_plain_out = String::from_utf8_lossy(&kl_plain.stdout);
    assert!(kl_plain_out.contains("KEY\tPERMISSIONS"));
    assert!(kl_plain_out.contains(&format!("{}\tpublish,read,admin", admin_seed.public_key())));

    handle.shutdown();
    task.await.expect("server stopped");
}

#[tokio::test]
async fn read_wait_without_follow_waits_for_record_and_no_wait_returns_at_once() {
    let dir = tempdir().expect("tempdir");
    let gen_id: GenerationId = "cccccccccccccccccccccccccccccccc".parse().expect("g");
    let backend = StubBackend::new(ClusterId([0xcc; 16]), gen_id);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let key_path = write_seed_file(dir.path(), "wait.nk", &seed);
    let key = key_path.to_str().expect("utf8").to_owned();

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. Without --wait, reading an empty queue returns at once with nothing.
    let immediate = run_cli(&["--server", &url, "--key", &key, "read", "waitq"], None).await;
    assert_eq!(
        immediate.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&immediate.stderr)
    );
    assert!(immediate.stdout.is_empty());

    // 2. With --wait (no --follow) on an empty queue, read waits until a record
    //    is published a moment later, emits it, and exits promptly without
    //    waiting out the remaining budget.
    let backend_pub = Arc::clone(&backend);
    let url_pub = url.clone();
    let key_pub = key.clone();
    let publisher = tokio::spawn(async move {
        backend_pub.wait_for_read_waits(1).await;
        let pub_out = run_cli(
            &[
                "--server",
                &url_pub,
                "--key",
                &key_pub,
                "pub",
                "waitq",
                "arrived-during-wait",
            ],
            None,
        )
        .await;
        assert_eq!(
            pub_out.status.code(),
            Some(0),
            "stderr={}",
            String::from_utf8_lossy(&pub_out.stderr)
        );
    });

    let wait_start = std::time::Instant::now();
    let waited = run_cli(
        &[
            "--server", &url, "--key", &key, "read", "waitq", "--wait", "10s",
        ],
        None,
    )
    .await;
    let wait_elapsed = wait_start.elapsed();
    publisher.await.expect("publisher");
    assert_eq!(
        waited.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&waited.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&waited.stdout),
        "arrived-during-wait\n"
    );
    assert!(
        wait_elapsed < Duration::from_secs(8),
        "read --wait should exit promptly after receiving a record, took {wait_elapsed:?}"
    );

    // 3. --tail --wait (no --follow) resolves the tip and waits for a new
    //    record without re-emitting the earlier one.
    let backend_tail = Arc::clone(&backend);
    let url_tail = url.clone();
    let key_tail = key.clone();
    let tail_pub = tokio::spawn(async move {
        backend_tail.wait_for_read_waits(2).await;
        let pub_out = run_cli(
            &[
                "--server",
                &url_tail,
                "--key",
                &key_tail,
                "pub",
                "waitq",
                "after-tail-wait",
            ],
            None,
        )
        .await;
        assert_eq!(pub_out.status.code(), Some(0));
    });
    let tail_start = std::time::Instant::now();
    let tail_waited = run_cli(
        &[
            "--server", &url, "--key", &key, "read", "waitq", "--tail", "--wait", "10s",
        ],
        None,
    )
    .await;
    let tail_elapsed = tail_start.elapsed();
    tail_pub.await.expect("tail publisher");
    assert_eq!(
        tail_waited.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&tail_waited.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&tail_waited.stdout),
        "after-tail-wait\n"
    );
    assert!(
        tail_elapsed < Duration::from_secs(8),
        "read --tail --wait should exit promptly after receiving a record, took {tail_elapsed:?}"
    );

    // 4. With --wait on a permanently empty queue, read waits for the duration
    //    and exits 0 with empty stdout once it expires.
    let empty_start = std::time::Instant::now();
    let expired = run_cli(
        &[
            "--server",
            &url,
            "--key",
            &key,
            "read",
            "always_empty",
            "--wait",
            "150ms",
        ],
        None,
    )
    .await;
    let empty_elapsed = empty_start.elapsed();
    assert_eq!(
        expired.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&expired.stderr)
    );
    assert!(expired.stdout.is_empty());
    assert!(
        empty_elapsed >= Duration::from_millis(120),
        "read --wait 150ms returned too quickly: {empty_elapsed:?}"
    );

    handle.shutdown();
    task.await.expect("server stopped");
}

#[tokio::test]
async fn pub_and_read_retry_503_on_connect_and_treat_other_http_refusals_as_final() {
    use std::sync::atomic::{AtomicU16, AtomicUsize, Ordering};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinSet;

    let dir = tempdir().expect("tempdir");
    let gen_id: GenerationId = "99999999999999999999999999999999".parse().expect("g");
    let backend = StubBackend::new(ClusterId([0x99; 16]), gen_id);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let key_path = write_seed_file(dir.path(), "retry503.nk", &seed);
    let key = key_path.to_str().expect("utf8");

    let (real_addr, handle, server_task) = spawn_server(Arc::clone(&backend)).await;

    // Front-end proxy listener that answers a configured HTTP status code for
    // the first `refuse_remaining` connections and forwards subsequent ones to
    // the real server.
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
    let refuse_remaining = Arc::new(AtomicUsize::new(0));
    let refuse_status = Arc::new(AtomicU16::new(503));
    let total_attempts = Arc::new(AtomicUsize::new(0));

    let (proxy_stop_tx, mut proxy_stop_rx) = tokio::sync::oneshot::channel::<()>();
    let rr_bg = Arc::clone(&refuse_remaining);
    let rs_bg = Arc::clone(&refuse_status);
    let ta_bg = Arc::clone(&total_attempts);
    let proxy_task = tokio::spawn(async move {
        let mut conns: JoinSet<()> = JoinSet::new();
        loop {
            let accepted = tokio::select! {
                _ = &mut proxy_stop_rx => break,
                res = proxy_listener.accept() => res,
            };
            let Ok((mut client, _)) = accepted else {
                break;
            };
            ta_bg.fetch_add(1, Ordering::AcqRel);
            let prev = rr_bg.load(Ordering::Acquire);
            if prev > 0
                && rr_bg
                    .compare_exchange(prev, prev - 1, Ordering::AcqRel, Ordering::Relaxed)
                    .is_ok()
            {
                let status = rs_bg.load(Ordering::Acquire);
                let mut req_buf = [0u8; 2048];
                let _ = client.read(&mut req_buf).await;
                let line = match status {
                    503 => {
                        "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 10\r\nConnection: close\r\n\r\nnot ready\n"
                    }
                    404 => {
                        "HTTP/1.1 404 Not Found\r\nContent-Length: 10\r\nConnection: close\r\n\r\nnot found\n"
                    }
                    403 => {
                        "HTTP/1.1 403 Forbidden\r\nContent-Length: 10\r\nConnection: close\r\n\r\nforbidden\n"
                    }
                    _ => {
                        "HTTP/1.1 500 Internal Server Error\r\nContent-Length: 6\r\nConnection: close\r\n\r\nerror\n"
                    }
                };
                let _ = client.write_all(line.as_bytes()).await;
                let _ = client.shutdown().await;
                continue;
            }
            conns.spawn(async move {
                if let Ok(mut upstream) = TcpStream::connect(real_addr).await {
                    let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
                }
            });
        }
        conns.abort_all();
        while conns.join_next().await.is_some() {}
    });

    let proxy_url = format!("ws://{proxy_addr}");

    // 1. `autobus pub` WITHOUT --id retries through 3 HTTP 503 upgrade refusals
    //    and succeeds on the 4th attempt inside --retry-timeout.
    refuse_status.store(503, Ordering::Release);
    refuse_remaining.store(3, Ordering::Release);
    total_attempts.store(0, Ordering::Release);
    let pub_ok = run_cli(
        &[
            "--server",
            &proxy_url,
            "--key",
            key,
            "pub",
            "bootq",
            "hello-after-503",
            "--retry-timeout",
            "15s",
        ],
        None,
    )
    .await;
    assert_eq!(
        pub_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&pub_ok.stderr)
    );
    assert_eq!(total_attempts.load(Ordering::Acquire), 4);
    assert_eq!(backend.record_count("bootq"), 1);

    // 1b. `autobus pub --no-ack` also retries through 503 upgrade refusals.
    refuse_status.store(503, Ordering::Release);
    refuse_remaining.store(2, Ordering::Release);
    total_attempts.store(0, Ordering::Release);
    let pub_no_ack_ok = run_cli(
        &[
            "--server",
            &proxy_url,
            "--key",
            key,
            "pub",
            "bootq",
            "hello-no-ack-503",
            "--no-ack",
            "--retry-timeout",
            "15s",
        ],
        None,
    )
    .await;
    assert_eq!(
        pub_no_ack_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&pub_no_ack_ok.stderr)
    );
    assert_eq!(total_attempts.load(Ordering::Acquire), 3);
    assert_eq!(backend.record_count("bootq"), 2);

    // 2. `autobus read` retries through 3 HTTP 503 upgrade refusals within
    //    --timeout and returns the published records.
    refuse_status.store(503, Ordering::Release);
    refuse_remaining.store(3, Ordering::Release);
    total_attempts.store(0, Ordering::Release);
    let read_ok = run_cli(
        &[
            "--server",
            &proxy_url,
            "--key",
            key,
            "--timeout",
            "15s",
            "read",
            "bootq",
        ],
        None,
    )
    .await;
    assert_eq!(
        read_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&read_ok.stderr)
    );
    assert_eq!(total_attempts.load(Ordering::Acquire), 4);
    assert_eq!(
        String::from_utf8_lossy(&read_ok.stdout),
        "hello-after-503\nhello-no-ack-503\n"
    );

    // 3. Persistent 503 past the timeout exits 3 (retryable) with HTTP 503 text.
    refuse_status.store(503, Ordering::Release);
    refuse_remaining.store(1_000, Ordering::Release);
    let pub_503_timeout = run_cli(
        &[
            "--server",
            &proxy_url,
            "--key",
            key,
            "pub",
            "bootq",
            "stuck",
            "--retry-timeout",
            "500ms",
        ],
        None,
    )
    .await;
    assert_eq!(pub_503_timeout.status.code(), Some(3));
    assert!(
        String::from_utf8_lossy(&pub_503_timeout.stderr).contains("HTTP error: 503"),
        "stderr={}",
        String::from_utf8_lossy(&pub_503_timeout.stderr)
    );

    let read_503_timeout = run_cli(
        &[
            "--server",
            &proxy_url,
            "--key",
            key,
            "--timeout",
            "500ms",
            "read",
            "bootq",
        ],
        None,
    )
    .await;
    assert_eq!(read_503_timeout.status.code(), Some(3));
    assert!(
        String::from_utf8_lossy(&read_503_timeout.stderr).contains("HTTP error: 503"),
        "stderr={}",
        String::from_utf8_lossy(&read_503_timeout.stderr)
    );

    // 4. Non-503 HTTP refusals (404, 403) stay final: zero retries (1 attempt each).
    refuse_status.store(404, Ordering::Release);
    refuse_remaining.store(100, Ordering::Release);
    total_attempts.store(0, Ordering::Release);
    let pub_404 = run_cli(
        &[
            "--server",
            &proxy_url,
            "--key",
            key,
            "pub",
            "bootq",
            "nope",
            "--retry-timeout",
            "15s",
        ],
        None,
    )
    .await;
    assert_eq!(pub_404.status.code(), Some(1));
    assert_eq!(total_attempts.load(Ordering::Acquire), 1);

    total_attempts.store(0, Ordering::Release);
    let read_404 = run_cli(
        &[
            "--server",
            &proxy_url,
            "--key",
            key,
            "--timeout",
            "15s",
            "read",
            "bootq",
        ],
        None,
    )
    .await;
    assert_eq!(read_404.status.code(), Some(1));
    assert_eq!(total_attempts.load(Ordering::Acquire), 1);

    refuse_status.store(403, Ordering::Release);
    refuse_remaining.store(100, Ordering::Release);
    total_attempts.store(0, Ordering::Release);
    let pub_403 = run_cli(
        &[
            "--server",
            &proxy_url,
            "--key",
            key,
            "pub",
            "bootq",
            "nope403",
            "--retry-timeout",
            "15s",
        ],
        None,
    )
    .await;
    assert_eq!(pub_403.status.code(), Some(4));
    assert_eq!(total_attempts.load(Ordering::Acquire), 1);

    total_attempts.store(0, Ordering::Release);
    let read_403 = run_cli(
        &[
            "--server",
            &proxy_url,
            "--key",
            key,
            "--timeout",
            "15s",
            "read",
            "bootq",
        ],
        None,
    )
    .await;
    assert_eq!(read_403.status.code(), Some(4));
    assert_eq!(total_attempts.load(Ordering::Acquire), 1);

    refuse_status.store(500, Ordering::Release);
    refuse_remaining.store(100, Ordering::Release);
    total_attempts.store(0, Ordering::Release);
    let pub_500 = run_cli(
        &[
            "--server",
            &proxy_url,
            "--key",
            key,
            "pub",
            "bootq",
            "nope500",
            "--retry-timeout",
            "15s",
        ],
        None,
    )
    .await;
    assert_eq!(pub_500.status.code(), Some(1));
    assert_eq!(total_attempts.load(Ordering::Acquire), 1);

    let _ = proxy_stop_tx.send(());
    proxy_task.await.expect("proxy stopped");
    handle.shutdown();
    server_task.await.expect("server stopped");
}

#[tokio::test]
async fn cli_shard_confirm_stop_arguments_exit_codes_and_rejections() {
    use std::collections::BTreeMap;

    use autobus_core::id::{
        EpochKey, Incarnation, NodeId, NodeKey, ReplicaId, Roles, ShardId, Slot,
    };
    use autobus_core::ingress::AdminError;
    use autobus_core::registry::{
        ClusterView, Command as RegCommand, EpochView, NodeState, NodeView, Phase, RegistryView,
        Rejected, Settings, ShardView, StopEvidence,
    };
    use autobus_nats::{MAX_OPERATOR_REASON_BYTES, ShardConfirmStopResponse};

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x6b; 16]);
    let gen_id: GenerationId = "6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b6b".parse().expect("g");
    let other_gen = "11111111111111111111111111111111";
    let backend = StubBackend::new(cluster, gen_id);
    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);
    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let read_path = write_seed_file(dir.path(), "read.nk", &read_seed);
    let admin_key = admin_path.to_str().expect("utf8");
    let read_key = read_path.to_str().expect("utf8");

    let inc = |n: u64, s: u64| Incarnation {
        generation: gen_id,
        node: NodeId(n),
        boot_slot: Slot(s),
    };
    let mut nodes = BTreeMap::new();
    for id in 1u64..=3 {
        nodes.insert(
            NodeId(id),
            NodeView {
                replica: ReplicaId(id as u32),
                key: NodeKey([id as u8; 32]),
                url: format!("ws://127.0.0.1:{}", 17_000 + id),
                zone: None,
                roles: Roles::ALL,
                weight: 10,
                state: NodeState::Active,
                up: true,
                boot: Some(Slot(10 + id)),
                stopped: false,
                suspected_by: BTreeMap::new(),
            },
        );
    }
    let ep1_key = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let ep2_key = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::new(2).expect("e2"),
    };
    let shard0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: Some(ep2_key),
        epochs: vec![
            Arc::new(EpochView {
                key: ep1_key,
                sequencer: inc(1, 11),
                replicas: vec![inc(1, 11), inc(2, 12), inc(3, 13)],
                dedup_window_ms: 120_000,
                created: Slot(20),
                superseded: Some(Slot(30)),
                phase: Phase::Decided,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1), NodeId(2)],
                committed_prefix: Offset::new(10).expect("o"),
                durable: vec![
                    Offset::new(10).expect("o"),
                    Offset::new(10).expect("o"),
                    Offset::new(10).expect("o"),
                ],
                decision: None,
                stopped: false,
                recovered: None,
                locations: Vec::new(),
            }),
            Arc::new(EpochView {
                key: ep2_key,
                sequencer: inc(2, 12),
                replicas: vec![inc(1, 11), inc(2, 12), inc(3, 13)],
                dedup_window_ms: 120_000,
                created: Slot(30),
                superseded: None,
                phase: Phase::Open,
                last_transition_ms: 10_000,
                fenced: Vec::new(),
                committed_prefix: Offset::ZERO,
                durable: vec![Offset::ZERO, Offset::ZERO, Offset::ZERO],
                decision: None,
                stopped: false,
                recovered: None,
                locations: Vec::new(),
            }),
        ],
        high_water: Epoch::new(2),
        trim: None,
        store_gate: Some(Slot(30)),
        write_cap: None,
        id_hold: None,
    });
    backend.set_registry_view(Some(Arc::new(RegistryView {
        applied: Slot(35),
        time_ms: 15_000,
        tick_seq: 3,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen_id],
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            voters: vec![ReplicaId(1)],
            change: None,
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(BTreeMap::new()),
        tokens: Arc::new(BTreeMap::new()),
        shards: vec![shard0],
    })));

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");
    let gen_str = gen_id.to_string();
    let seq1 = format!("{gen_str}:1:11");
    let seq2 = format!("{gen_str}:2:12");
    let long_reason = "r".repeat(MAX_OPERATOR_REASON_BYTES + 1);

    // 1. CLI argument validation exits 2 without contacting Backend::admin.
    let bad_invocations: Vec<Vec<&str>> = vec![
        // Missing --confirm-fenced
        vec![
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--reason",
            "host dead",
        ],
        // Missing --reason
        vec![
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
        ],
        // Blank --reason
        vec![
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "   ",
        ],
        // Oversize --reason
        vec![
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            &long_reason,
        ],
        // Epoch 0
        vec![
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "0",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "host dead",
        ],
        // Bad generation
        vec![
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            "not-hex",
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "host dead",
        ],
        // Bad sequencer format
        vec![
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            "bad-incarnation",
            "--confirm-fenced",
            "--reason",
            "host dead",
        ],
        // Sequencer generation != --generation
        vec![
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            other_gen,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "host dead",
        ],
    ];
    for extra in bad_invocations {
        let mut argv = vec!["--server", &url, "--key", admin_key];
        argv.extend(extra);
        let out = run_cli(&argv, None).await;
        assert_eq!(
            out.status.code(),
            Some(2),
            "argv={argv:?} stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    assert!(backend.recorded_admin_commands().is_empty());

    // 2. Authenticated non-admin caller (READ only) exits 4.
    let denied = run_cli(
        &[
            "--server",
            &url,
            "--key",
            read_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "host fenced",
        ],
        None,
    )
    .await;
    assert_eq!(denied.status.code(), Some(4));
    assert!(backend.recorded_admin_commands().is_empty());

    // 3. Accepted confirmation (text mode) exits 0 and binds authenticated key.
    let ok_text = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "host fenced via IPMI",
        ],
        None,
    )
    .await;
    assert_eq!(
        ok_text.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&ok_text.stderr)
    );
    let stdout_text = String::from_utf8_lossy(&ok_text.stdout);
    assert!(stdout_text.contains("sequencer stop recorded"));
    assert!(stdout_text.contains(&seq1));
    assert_eq!(
        backend.recorded_admin_commands(),
        vec![(
            admin_seed.client_key(),
            RegCommand::StopSequencer {
                key: ep1_key,
                sequencer: inc(1, 11),
                evidence: StopEvidence::Operator {
                    key: admin_seed.client_key(),
                    reason: "host fenced via IPMI".into(),
                },
            }
        )]
    );

    // 4. Repeat on already-recorded stop (--json) succeeds idempotently (exit 0).
    let ok_json = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--json",
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "host fenced via IPMI",
        ],
        None,
    )
    .await;
    assert_eq!(
        ok_json.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&ok_json.stderr)
    );
    let parsed: ShardConfirmStopResponse =
        serde_json::from_slice(&ok_json.stdout).expect("confirm-stop json");
    assert_eq!(parsed.shard, 0);
    assert_eq!(parsed.generation, gen_str);
    assert_eq!(parsed.epoch, 1);
    assert_eq!(parsed.sequencer, seq1);
    assert!(parsed.stopped);

    // 5. Rejections map to the expected exit codes and actionable stderr.
    // Open epoch -> WrongState (409) -> exit 1.
    let open_fail = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "2",
            "--sequencer",
            &seq2,
            "--confirm-fenced",
            "--reason",
            "too early",
        ],
        None,
    )
    .await;
    assert_eq!(open_fail.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&open_fail.stderr).contains("open"));

    // Unknown epoch -> 404 -> exit 1.
    let unknown_fail = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "99",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "missing",
        ],
        None,
    )
    .await;
    assert_eq!(unknown_fail.status.code(), Some(1));

    // Non-member node -> NotMember (409) -> exit 1.
    let non_member_seq = format!("{gen_str}:99:11");
    let non_member_fail = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &non_member_seq,
            "--confirm-fenced",
            "--reason",
            "wrong node",
        ],
        None,
    )
    .await;
    assert_eq!(non_member_fail.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&non_member_fail.stderr).contains("99"));

    // Replica (not sequencer) -> Invalid (400) -> exit 2.
    let wrong_seq_fail = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq2,
            "--confirm-fenced",
            "--reason",
            "replica not sequencer",
        ],
        None,
    )
    .await;
    assert_eq!(wrong_seq_fail.status.code(), Some(2));

    // Contradiction -> 409 -> exit 1.
    backend.script_admin(Ok(Err(Rejected::Contradiction { node: NodeId(1) })));
    let contra_fail = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "contradiction",
        ],
        None,
    )
    .await;
    assert_eq!(contra_fail.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&contra_fail.stderr).contains("contradicts"));

    // Backend AdminError::NotAdmin / Rejected::NotPermitted -> 403 -> exit 4.
    backend.script_admin(Err(AdminError::NotAdmin));
    let not_admin_fail = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "not admin",
        ],
        None,
    )
    .await;
    assert_eq!(not_admin_fail.status.code(), Some(4));

    // AdminError::UnknownOutcome -> 504 -> exit 1.
    backend.script_admin(Err(AdminError::UnknownOutcome));
    let unknown_outcome = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "ambiguous",
        ],
        None,
    )
    .await;
    assert_eq!(unknown_outcome.status.code(), Some(1));

    // Transient NotReady retries once and succeeds; persistent NotReady past
    // --timeout exits 3.
    backend.script_admin(Err(AdminError::NotReady));
    let retried_ok = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--timeout",
            "3s",
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "transient retry",
        ],
        None,
    )
    .await;
    assert_eq!(retried_ok.status.code(), Some(0));

    for _ in 0..8 {
        backend.script_admin(Err(AdminError::NotReady));
    }
    let retry_exhausted = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--timeout",
            "150ms",
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "not ready timeout",
        ],
        None,
    )
    .await;
    assert_eq!(retry_exhausted.status.code(), Some(3));

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_shard_confirm_stop_against_real_node() {
    use std::io::{BufRead, BufReader};
    use std::net::TcpListener;

    use autobus_nats::{ShardConfirmStopResponse, ShardInfoResponse};

    struct ChildGuard(Option<std::process::Child>);
    impl ChildGuard {
        fn stop_gracefully(mut self) {
            if let Some(mut child) = self.0.take() {
                let kill_status = Command::new("kill")
                    .args(["-TERM", &child.id().to_string()])
                    .status()
                    .expect("kill -TERM");
                assert!(kill_status.success());
                let exit = child.wait().expect("wait node");
                assert!(exit.success(), "graceful stop failed: {exit:?}");
            }
        }
    }
    impl Drop for ChildGuard {
        fn drop(&mut self) {
            if let Some(mut child) = self.0.take() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }

    let spawn_real_node = |data: &std::path::Path| -> ChildGuard {
        let mut child = Command::new(BIN)
            .args(["run", "--allow-unsafe-fs", "--data"])
            .arg(data)
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn autobus run");
        let stderr = child.stderr.take().expect("stderr");
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if line.contains("listening on") {
                    let _ = tx.send(());
                }
            }
        });
        rx.recv_timeout(Duration::from_secs(15))
            .expect("node started listening");
        ChildGuard(Some(child))
    };

    let dir = tempdir().expect("tempdir");
    let data = dir.path().join("data");
    let admin_key_path = dir.path().join("admin.nk");
    let unpriv_seed = NKeySeed::generate_user();
    let unpriv_key_path = write_seed_file(dir.path(), "unpriv.nk", &unpriv_seed);

    let port = TcpListener::bind("127.0.0.1:0")
        .expect("free port")
        .local_addr()
        .expect("local_addr")
        .port();
    let listen = format!("127.0.0.1:{port}");
    let url = format!("ws://{listen}");

    let init = run_cli(
        &[
            "init",
            "--allow-unsafe-fs",
            "--shards",
            "1",
            "--replication",
            "1",
            "--data",
            data.to_str().expect("utf8"),
            "--advertise",
            &url,
            "--listen",
            &listen,
            "--admin-key-out",
            admin_key_path.to_str().expect("utf8"),
        ],
        None,
    )
    .await;
    assert_eq!(
        init.status.code(),
        Some(0),
        "init stderr={}",
        String::from_utf8_lossy(&init.stderr)
    );

    let admin_key = admin_key_path.to_str().expect("utf8");
    let unpriv_key = unpriv_key_path.to_str().expect("utf8");

    let wait_shard_info = |url: String, key: String| async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        loop {
            let out = run_cli(
                &[
                    "--server", &url, "--key", &key, "--json", "shard", "info", "0",
                ],
                None,
            )
            .await;
            if out.status.code() == Some(0) {
                let info: ShardInfoResponse =
                    serde_json::from_slice(&out.stdout).expect("shard info json");
                if !info.epochs.is_empty() {
                    return info;
                }
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for real node shard info; last stderr={}",
                String::from_utf8_lossy(&out.stderr)
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };

    // Start 1: epoch 1 is Open.
    let node1 = spawn_real_node(&data);
    let info1 = wait_shard_info(url.clone(), admin_key.to_owned()).await;
    let ep1 = &info1.epochs[0];
    assert_eq!(ep1.phase, "open");
    let gen_str = ep1.generation.clone();
    let seq1 = ep1.sequencer.clone();

    // Caller without admin permission in the real node's registry is refused (exit 4).
    let unpriv_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            unpriv_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "unauthorized",
        ],
        None,
    )
    .await;
    assert_eq!(
        unpriv_out.status.code(),
        Some(4),
        "stderr={}",
        String::from_utf8_lossy(&unpriv_out.stderr)
    );

    // Real admin key against Open epoch 1 reaches real apply::stop_sequencer
    // via Core::admin -> WrongState (open) -> exit 1.
    let open_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "still open",
        ],
        None,
    )
    .await;
    assert_eq!(
        open_out.status.code(),
        Some(1),
        "stderr={}",
        String::from_utf8_lossy(&open_out.stderr)
    );
    assert!(String::from_utf8_lossy(&open_out.stderr).contains("open"));

    // Real admin key against non-existent epoch 99 -> UnknownEpoch -> exit 1.
    let missing_ep = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "99",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "no such epoch",
        ],
        None,
    )
    .await;
    assert_eq!(missing_ep.status.code(), Some(1));

    // Graceful stop (SIGTERM) so epoch 1 seals cleanly and becomes superseded.
    node1.stop_gracefully();

    // Start 2: epoch 1 is now Recovered (superseded) with stopped=false.
    let node2 = spawn_real_node(&data);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        let info2 = wait_shard_info(url.clone(), admin_key.to_owned()).await;
        if info2.epochs.len() >= 2 && info2.epochs[0].phase == "recovered" {
            assert!(!info2.epochs[0].stopped);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "epoch 1 did not reach recovered after restart"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Real registry NotMember (node 99) -> exit 1; Invalid (wrong boot slot) -> exit 2.
    let non_member_seq = format!("{gen_str}:99:1");
    let non_member = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &non_member_seq,
            "--confirm-fenced",
            "--reason",
            "not member",
        ],
        None,
    )
    .await;
    assert_eq!(non_member.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&non_member.stderr).contains("99"));

    let wrong_slot_seq = format!("{gen_str}:1:999999");
    let wrong_slot = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &wrong_slot_seq,
            "--confirm-fenced",
            "--reason",
            "wrong boot slot",
        ],
        None,
    )
    .await;
    assert_eq!(wrong_slot.status.code(), Some(2));

    // Real accepted confirmation on recovered epoch 1 -> exit 0, stopped flips true.
    let ok = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--json",
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "external fencing verified",
        ],
        None,
    )
    .await;
    assert_eq!(
        ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let resp: ShardConfirmStopResponse =
        serde_json::from_slice(&ok.stdout).expect("confirm-stop json");
    assert!(resp.stopped);
    assert_eq!(resp.sequencer, seq1);

    let after = wait_shard_info(url.clone(), admin_key.to_owned()).await;
    assert!(after.epochs[0].stopped);

    // Repeating when already recorded succeeds idempotently against real registry.
    let repeat = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "confirm-stop",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-fenced",
            "--reason",
            "external fencing verified",
        ],
        None,
    )
    .await;
    assert_eq!(repeat.status.code(), Some(0));

    node2.stop_gracefully();
}
