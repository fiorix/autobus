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
use autobus_core::ingress::{Gap, GapKind, PublishError, ReadBatch, ReadError};
use autobus_core::position::{Cursor, Position};
use autobus_core::queue::QueueName;
use autobus_nats::{IngressHandle, NKeySeed, Server, ServerConfig};
use bytes::Bytes;
use stub::{StubBackend, plain_epoch, plain_node};
use tempfile::tempdir;

const BIN: &str = env!("CARGO_BIN_EXE_autobus");

// A port that is free and outside the system ephemeral range, so outgoing
// connections do not claim it before or between node binds. Each call and
// process starts in a disjoint slot in 20000..=32767.
#[cfg(target_os = "linux")]
fn free_port() -> u16 {
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicU16, Ordering};

    static CALLS: AtomicU16 = AtomicU16::new(0);
    let slot = CALLS.fetch_add(1, Ordering::Relaxed) % 10;
    let process = (std::process::id() % 1_000) as u16;
    let first = 20_000 + process * 10 + slot;
    (first..32_768)
        .step_by(10)
        .chain((20_000 + slot..first).step_by(10))
        .find(|port| TcpListener::bind(("127.0.0.1", *port)).is_ok())
        .expect("a free port")
}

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

fn grant_in_view(backend: &StubBackend, key: autobus_core::id::ClientKey, perms: Permissions) {
    backend.grant_key(key, perms);
    if let Some(view) = backend.registry_view_snapshot() {
        let mut updated = (*view).clone();
        Arc::make_mut(&mut updated.keys).insert(
            key,
            autobus_core::registry::KeyView {
                permissions: perms,
                name: None,
                by: None,
                changed: autobus_core::id::Slot(1),
            },
        );
        backend.set_registry_view(Some(Arc::new(updated)));
    }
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
            "1s",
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
            "1s",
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
        ClientKey, EpochKey, Incarnation, JoinToken, NodeId, ReplicaId, Roles, ShardId, Slot,
        TokenId,
    };
    use autobus_core::registry::{
        ClusterView, Command as RegCommand, EpochView, KeyAuthor, KeyView, NodeView, Rebind,
        RegistryView, Rejected, Settings, ShardView, TokenView,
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
                url: format!("wss://n{id}.example.com:7422"),
                zone: Some(format!("z{id}")),
                weight: 10,
                boot: Some(Slot(5 + id)),
                ..plain_node(id)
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
            created: Slot(10),
            last_transition_ms: 1_000,
            committed_prefix: Offset::new(12).expect("o"),
            durable: vec![
                Offset::new(12).expect("o"),
                Offset::new(12).expect("o"),
                Offset::new(12).expect("o"),
            ],
            ..plain_epoch(s0_key, inc(1, 6), vec![inc(1, 6), inc(2, 7), inc(3, 8)])
        })],
        high_water: Some(Epoch::FIRST),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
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
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    let mut keys = BTreeMap::new();
    keys.insert(
        admin_seed.client_key(),
        KeyView {
            permissions: Permissions::ALL,
            name: Some("admin".into()),
            by: None,
            changed: Slot(1),
        },
    );
    keys.insert(
        read_seed.client_key(),
        KeyView {
            permissions: Permissions::READ,
            name: Some("reader".into()),
            by: Some(KeyAuthor::Admin(admin_seed.client_key())),
            changed: Slot(5),
        },
    );
    keys.insert(
        ClientKey([0x77; 32]),
        KeyView {
            permissions: Permissions::PUBLISH,
            name: None,
            by: Some(KeyAuthor::Admin(admin_seed.client_key())),
            changed: Slot(6),
        },
    );

    let mut tokens = BTreeMap::new();
    tokens.insert(
        TokenId([0x12; 16]),
        TokenView {
            by: admin_seed.client_key(),
            secret_sha256: [0xde; 32],
            expires_ms: 900_000,
            uses_left: 2,
            roles: Roles::ALL,
        },
    );
    tokens.insert(
        TokenId([0x34; 16]),
        TokenView {
            by: admin_seed.client_key(),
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
            begins: vec![Slot(0)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 2,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(1)],
            elected: Slot(1),
            change: None,
            rebalance: None,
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
    assert_eq!(info.voter_replicas, vec![1]);
    assert_eq!(info.node_count, 4);

    let mut nl_rebound = (*backend.registry_view_snapshot().expect("view")).clone();
    {
        let n4 = Arc::make_mut(&mut nl_rebound.nodes)
            .get_mut(&NodeId(4))
            .expect("node 4");
        n4.replica = ReplicaId(9);
        n4.rebind = Some(Rebind {
            operation: [0x55; 16],
            previous: ReplicaId(4),
        });
        Arc::make_mut(&mut nl_rebound.keys).insert(
            ClientKey([0x88; 32]),
            KeyView {
                permissions: Permissions::ALL,
                name: None,
                by: Some(KeyAuthor::Node {
                    node: NodeId(3),
                    grant: [0x44; 16],
                }),
                changed: Slot(7),
            },
        );
    }
    backend.set_registry_view(Some(Arc::new(nl_rebound)));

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
    assert_eq!(nl.nodes[0].previous_replica, None);
    assert_eq!(nl.nodes[3].replica_id, 9);
    assert_eq!(nl.nodes[3].previous_replica, Some(4));
    assert_eq!(nl.next_cursor, None);
    let nl_json_raw = String::from_utf8_lossy(&nl_out.stdout);
    assert!(
        nl_json_raw.contains("\"previous_replica\":4"),
        "{nl_json_raw}"
    );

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
    assert_eq!(pr.voter_replicas, vec![1, 2, 3]);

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
    backend.set_max_payload(460);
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
    backend.set_max_payload(460);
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
    assert_eq!(kl.keys.len(), 4);
    assert_eq!(kl.next_cursor, None);
    assert!(kl.keys.iter().any(|k| k.key == admin_seed.public_key()
        && k.permissions == vec!["publish", "read", "admin"]
        && k.by.is_none()
        && k.by_node.is_none()));
    assert!(kl.keys.iter().any(|k| k.key == read_seed.public_key()
        && k.permissions == vec!["read"]
        && k.by.as_deref() == Some(admin_seed.public_key().as_str())
        && k.by_node.is_none()));
    assert!(
        kl.keys
            .iter()
            .any(|k| k.key == encode_user_public_key(ClientKey([0x77; 32]))
                && k.permissions == vec!["publish"])
    );
    let disk_pub = encode_user_public_key(ClientKey([0x88; 32]));
    assert!(kl.keys.iter().any(|k| {
        k.key == disk_pub
            && k.permissions == vec!["publish", "read", "admin"]
            && k.by.is_none()
            && k.by_node == Some(3)
    }));
    let kl_json_raw = String::from_utf8_lossy(&kl_out.stdout);
    assert!(kl_json_raw.contains("\"by_node\":3"), "{kl_json_raw}");

    let kl_denied = run_cli(&["--server", &url, "--key", read_key, "key", "list"], None).await;
    assert_eq!(kl_denied.status.code(), Some(4));

    let kl_plain = run_cli(&["--server", &url, "--key", key, "key", "list"], None).await;
    assert_eq!(kl_plain.status.code(), Some(0));
    let kl_plain_out = String::from_utf8_lossy(&kl_plain.stdout);
    assert!(kl_plain_out.contains("KEY\tPERMISSIONS"));
    assert!(kl_plain_out.contains(&format!("{}\tpublish,read,admin", admin_seed.public_key())));
    assert!(
        kl_plain_out.contains(&format!("{disk_pub}\tpublish,read,admin\t-\tnode 3\t7")),
        "out={kl_plain_out}"
    );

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
            "1s",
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
            "1s",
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

    use autobus_core::id::{EpochKey, Incarnation, NodeId, ReplicaId, ShardId, Slot};
    use autobus_core::ingress::AdminError;
    use autobus_core::registry::{
        ClusterView, Command as RegCommand, EpochView, NodeView, Phase, RegistryView, Rejected,
        Settings, ShardView, StopEvidence,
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
                url: format!("ws://127.0.0.1:{}", 17_000 + id),
                weight: 10,
                boot: Some(Slot(10 + id)),
                ..plain_node(id)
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
                ..plain_epoch(
                    ep1_key,
                    inc(1, 11),
                    vec![inc(1, 11), inc(2, 12), inc(3, 13)],
                )
            }),
            Arc::new(EpochView {
                created: Slot(30),
                last_transition_ms: 10_000,
                ..plain_epoch(
                    ep2_key,
                    inc(2, 12),
                    vec![inc(1, 11), inc(2, 12), inc(3, 13)],
                )
            }),
        ],
        high_water: Epoch::new(2),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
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
            begins: vec![Slot(0)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(1)],
            elected: Slot(1),
            change: None,
            rebalance: None,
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

    for _ in 0..16 {
        backend.script_admin(Err(AdminError::NotReady));
    }
    let retry_exhausted = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--timeout",
            "1s",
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
    assert!(
        String::from_utf8_lossy(&retry_exhausted.stderr).contains("not ready"),
        "stderr={}",
        String::from_utf8_lossy(&retry_exhausted.stderr)
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_shard_evidence_inspection_and_abandon_epoch() {
    use autobus_core::id::{
        Epoch, EpochKey, Incarnation, NodeId, Offset, ReplicaId, ShardId, Slot,
    };
    use autobus_core::ingress::AdminError;
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{
        Abandoned, ClusterView, Command as RegistryCommand, EpochEvidence, EpochView, FenceReceipt,
        ForcedLoss, MemberEvidence, NodeView, Phase, RegistryView, RepairReceipt, Settings,
        ShardView, StopEvidence, TailReport,
    };
    use autobus_nats::{
        MAX_OPERATOR_REASON_BYTES, ShardAbandonEpochResponse, ShardInfoResponse, ShardListResponse,
        encode_user_public_key,
    };
    use std::collections::BTreeMap;

    let cluster = ClusterId([0x4c; 16]);
    let gen_id = GenerationId([0x5d; 16]);
    let gen_str = gen_id.to_string();
    let dir = tempdir().expect("tempdir");
    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let admin_key_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let read_key_path = write_seed_file(dir.path(), "read.nk", &read_seed);
    let admin_key = admin_key_path.to_str().expect("utf8");
    let read_key = read_key_path.to_str().expect("utf8");
    let admin_nkey = encode_user_public_key(admin_seed.client_key());

    let backend = StubBackend::new(cluster, gen_id);
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);

    let inc = |n: u64, s: u64| Incarnation {
        generation: gen_id,
        node: NodeId(n),
        boot_slot: Slot(s),
    };
    let off = |v: u64| Offset::new(v).expect("offset");

    let mut nodes = BTreeMap::new();
    for id in 1u64..=5 {
        nodes.insert(
            NodeId(id),
            NodeView {
                url: format!("ws://127.0.0.1:{}", 18_000 + id),
                weight: 10,
                boot: Some(Slot(10 + id)),
                ..plain_node(id)
            },
        );
    }

    let s0_k1 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let s0_k2 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::new(2).expect("e2"),
    };
    let s1_k1 = EpochKey {
        generation: gen_id,
        shard: ShardId(1),
        epoch: Epoch::FIRST,
    };
    let s1_k2 = EpochKey {
        generation: gen_id,
        shard: ShardId(1),
        epoch: Epoch::new(2).expect("e2"),
    };

    let stop_secret = "cli-stop-secret-note";
    let forced_secret = "cli-forced-secret-note";
    let abandon_secret = "cli-abandon-secret-note";

    // Shard 0 epoch 1: rich EpochEvidence for read vs admin CLI inspection.
    let shard0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: Some(s0_k2),
        epochs: vec![
            Arc::new(EpochView {
                created: Slot(20),
                superseded: Some(Slot(30)),
                phase: Phase::Decided,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1)],
                committed_prefix: off(40),
                durable: vec![off(40), off(20), off(20)],
                stopped: true,
                evidence: Arc::new(EpochEvidence {
                    members: vec![
                        MemberEvidence {
                            fence: Some(FenceReceipt {
                                key: s0_k1,
                                member: inc(1, 11),
                                answered_by: inc(1, 11),
                                applied: Slot(31),
                            }),
                            tail: Some(TailReport {
                                clean: true,
                                floor: Offset::ZERO,
                                tail: off(40),
                                beyond: Vec::new(),
                                unavailable: Vec::new(),
                                committed: off(40),
                                retained_bytes: 4_096,
                                newest_ms: 0,
                            }),
                            reported_by: Some(Slot(27)),
                        },
                        MemberEvidence::default(),
                        MemberEvidence::default(),
                    ],
                    reported_bytes: Some(8_000),
                    stop: Some(StopEvidence::Operator {
                        key: admin_seed.client_key(),
                        reason: stop_secret.into(),
                    }),
                    final_commit: Some(off(40)),
                    receipts: vec![RepairReceipt {
                        key: s0_k1,
                        decided_at: Slot(32),
                        holder: inc(4, 14),
                        ranges: vec![OffsetRange::new(off(21), off(40)).expect("r")],
                    }],
                    forced: vec![ForcedLoss {
                        slot: Slot(32),
                        by: admin_seed.client_key(),
                        range: Some(OffsetRange::new(off(41), off(45)).expect("f")),
                        gone: vec![inc(3, 13)],
                        reason: forced_secret.into(),
                    }],
                    abandoned: Some(Abandoned {
                        slot: Slot(34),
                        by: admin_seed.client_key(),
                        banned: vec![inc(1, 11), inc(2, 12), inc(3, 13)],
                        reason: abandon_secret.into(),
                    }),
                }),
                ..plain_epoch(s0_k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            }),
            Arc::new(EpochView {
                created: Slot(30),
                last_transition_ms: 10_000,
                ..plain_epoch(s0_k2, inc(2, 12), vec![inc(1, 11), inc(2, 12), inc(4, 14)])
            }),
        ],
        high_water: Epoch::new(2),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: Some(Slot(30)),
        write_cap: None,
        id_hold: None,
    });

    // Shard 1 epoch 1: unfenced Closing epoch ready for abandon-epoch.
    let shard1 = Arc::new(ShardView {
        shard: ShardId(1),
        current: Some(s1_k2),
        epochs: vec![
            Arc::new(EpochView {
                created: Slot(20),
                superseded: Some(Slot(35)),
                phase: Phase::Closing,
                last_transition_ms: 12_000,
                ..plain_epoch(s1_k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            }),
            Arc::new(EpochView {
                created: Slot(35),
                last_transition_ms: 12_000,
                ..plain_epoch(s1_k2, inc(4, 14), vec![inc(2, 12), inc(3, 13), inc(4, 14)])
            }),
        ],
        high_water: Epoch::new(2),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: Some(Slot(35)),
        write_cap: None,
        id_hold: None,
    });

    backend.set_registry_view(Some(Arc::new(RegistryView {
        applied: Slot(40),
        time_ms: 20_000,
        tick_seq: 4,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen_id],
            begins: vec![Slot(0)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 2,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(1)],
            elected: Slot(1),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(BTreeMap::from([
            (
                admin_seed.client_key(),
                autobus_core::registry::KeyView {
                    permissions: Permissions::ALL,
                    name: None,
                    by: None,
                    changed: Slot(1),
                },
            ),
            (
                read_seed.client_key(),
                autobus_core::registry::KeyView {
                    permissions: Permissions::READ,
                    name: None,
                    by: None,
                    changed: Slot(1),
                },
            ),
        ])),
        tokens: Arc::new(BTreeMap::new()),
        shards: vec![shard0, shard1],
    })));

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. Read-only `shard info` (text & JSON) shows evidence, separates fence
    //    `fenced_by` from tail output, and omits operator keys and reasons.
    let read_text = run_cli(
        &["--server", &url, "--key", read_key, "shard", "info", "0"],
        None,
    )
    .await;
    assert_eq!(read_text.status.code(), Some(0));
    let read_stdout = String::from_utf8_lossy(&read_text.stdout);
    assert!(read_stdout.contains("stop_evidence: kind=operator"));
    assert!(read_stdout.contains("final_commit: 40"));
    assert!(read_stdout.contains("reported_bytes: 8000"));
    assert!(read_stdout.contains("member 1 ("));
    assert!(read_stdout.contains(&format!(
        "    fence: fenced_by={gen_str}:1:11 applied_slot=31"
    )));
    let tail_line = read_stdout
        .lines()
        .find(|line| line.trim_start().starts_with("tail:"))
        .expect("separate tail line");
    assert!(tail_line.contains("clean=true"));
    assert!(
        tail_line.contains("reported_by=27"),
        "tail_line={tail_line}"
    );
    assert!(!tail_line.contains("fenced_by"));
    assert!(!tail_line.contains("answered_by"));
    assert!(read_stdout.contains("receipt: holder="));
    assert!(read_stdout.contains("forced_loss: slot=32"));
    assert!(read_stdout.contains("abandoned: slot=34"));
    assert!(!read_stdout.contains(&admin_nkey));
    assert!(!read_stdout.contains(stop_secret));
    assert!(!read_stdout.contains(forced_secret));
    assert!(!read_stdout.contains(abandon_secret));

    let read_json_out = run_cli(
        &[
            "--server", &url, "--key", read_key, "--json", "shard", "info", "0",
        ],
        None,
    )
    .await;
    assert_eq!(read_json_out.status.code(), Some(0));
    let read_json_str = String::from_utf8_lossy(&read_json_out.stdout);
    assert!(!read_json_str.contains(&admin_nkey));
    assert!(!read_json_str.contains(stop_secret));
    let read_info: ShardInfoResponse =
        serde_json::from_slice(&read_json_out.stdout).expect("read shard info json");
    assert_eq!(read_info.epochs[0].final_commit, Some(40));
    assert_eq!(read_info.epochs[0].member_evidence[0].reported_by, Some(27));
    assert!(
        read_json_str.contains(r#""reported_by":27"#),
        "json={read_json_str}"
    );

    // 2. Admin `shard info` (text & JSON) includes operator keys and reasons.
    let admin_text = run_cli(
        &["--server", &url, "--key", admin_key, "shard", "info", "0"],
        None,
    )
    .await;
    assert_eq!(admin_text.status.code(), Some(0));
    let admin_stdout = String::from_utf8_lossy(&admin_text.stdout);
    assert!(admin_stdout.contains(&admin_nkey));
    assert!(admin_stdout.contains(stop_secret));
    assert!(admin_stdout.contains(forced_secret));
    assert!(admin_stdout.contains(abandon_secret));

    // 3. `shard list` surfaces evidence summary without leaking operator details.
    let list_json_out = run_cli(
        &[
            "--server", &url, "--key", read_key, "--json", "shard", "list",
        ],
        None,
    )
    .await;
    assert_eq!(list_json_out.status.code(), Some(0));
    let list_json_str = String::from_utf8_lossy(&list_json_out.stdout);
    assert!(!list_json_str.contains(&admin_nkey));
    assert!(!list_json_str.contains(stop_secret));
    let list_resp: ShardListResponse =
        serde_json::from_slice(&list_json_out.stdout).expect("shard list json");
    assert_eq!(list_resp.shards[0].forced_loss_count, 1);
    assert_eq!(list_resp.shards[0].abandoned_epochs, 1);
    assert_eq!(
        list_resp.shards[0].oldest_unresolved_stop_kind.as_deref(),
        Some("operator")
    );

    // 4. `shard abandon-epoch` requires both --waive-linearizability and
    //    --accept-loss locally (exit 2, zero server calls).
    let seq1 = format!("{gen_str}:1:11");
    let members1 = format!("{gen_str}:1:11,{gen_str}:2:12,{gen_str}:3:13");
    let missing_waive = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "abandon-epoch",
            "1",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-destroyed-incarnations",
            &members1,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(missing_waive.status.code(), Some(2));
    assert!(backend.recorded_admin_commands().is_empty());

    let missing_accept = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "abandon-epoch",
            "1",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-destroyed-incarnations",
            &members1,
            "--waive-linearizability",
        ],
        None,
    )
    .await;
    assert_eq!(missing_accept.status.code(), Some(2));
    assert!(backend.recorded_admin_commands().is_empty());

    let too_long_reason = "r".repeat(MAX_OPERATOR_REASON_BYTES + 1);
    let long_reason = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "abandon-epoch",
            "1",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-destroyed-incarnations",
            &members1,
            "--waive-linearizability",
            "--accept-loss",
            "--reason",
            &too_long_reason,
        ],
        None,
    )
    .await;
    assert_eq!(long_reason.status.code(), Some(2));
    assert!(backend.recorded_admin_commands().is_empty());

    // 5a. Preflight warning when named incarnations are up, superseded by a
    //     newer boot, or lose voter majority (2 of 3 voters): refuses with exit
    //     2 and proposes nothing until exact --confirm-abandon-risk matches.
    {
        let mut risky = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut risky.cluster).voters = vec![ReplicaId(1), ReplicaId(2), ReplicaId(4)];
        let nm = Arc::make_mut(&mut risky.nodes);
        nm.get_mut(&NodeId(1)).expect("n1").up = true;
        nm.get_mut(&NodeId(2)).expect("n2").up = true;
        nm.get_mut(&NodeId(3)).expect("n3").boot = Some(Slot(25));
        backend.set_registry_view(Some(Arc::new(risky)));
    }
    let warn_majority_loss = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "abandon-epoch",
            "1",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-destroyed-incarnations",
            &members1,
            "--waive-linearizability",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(warn_majority_loss.status.code(), Some(2));
    let warn_stderr = String::from_utf8_lossy(&warn_majority_loss.stderr);
    assert!(warn_stderr.contains("CRITICAL:"), "stderr={warn_stderr}");
    assert!(warn_stderr.contains("currently UP"), "stderr={warn_stderr}");
    assert!(
        warn_stderr.contains("current boot slot 25"),
        "stderr={warn_stderr}"
    );
    assert!(
        warn_stderr.contains("1 of 3 voters"),
        "stderr={warn_stderr}"
    );
    assert!(warn_stderr.contains("NO MAJORITY"), "stderr={warn_stderr}");
    assert!(
        warn_stderr.contains(&format!(
            "--confirm-abandon-risk shard-1/{gen_str}/e1:1:11=up,2:12=up,3:13->25,voters=1/3:no-majority"
        )),
        "stderr={warn_stderr}"
    );
    assert!(backend.recorded_admin_commands().is_empty());

    // Wrong confirmation token (including one from a different generation) is
    // refused with exit 2 and zero proposals.
    let other_gen = GenerationId([0xfe; 16]);
    for bad_tok in [
        format!("shard-1/{gen_str}/e1:wrong"),
        format!("shard-1/{other_gen}/e1:1:11=up,2:12=up,3:13->25,voters=1/3:no-majority"),
    ] {
        let wrong_token = run_cli(
            &[
                "--server",
                &url,
                "--key",
                admin_key,
                "shard",
                "abandon-epoch",
                "1",
                "--generation",
                &gen_str,
                "--epoch",
                "1",
                "--sequencer",
                &seq1,
                "--confirm-destroyed-incarnations",
                &members1,
                "--waive-linearizability",
                "--accept-loss",
                "--confirm-abandon-risk",
                &bad_tok,
            ],
            None,
        )
        .await;
        assert_eq!(wrong_token.status.code(), Some(2));
        assert!(backend.recorded_admin_commands().is_empty());
    }

    // 5b. With named nodes down and 1 of 3 voters named (leaving 2 of 3 voters
    //     up), CLI still warns with the voter count (WARNING, not CRITICAL) and
    //     requires --confirm-abandon-risk shard-1/<gen>/e1:voters=2/3.
    {
        let mut voter_ok = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut voter_ok.cluster).voters =
            vec![ReplicaId(1), ReplicaId(4), ReplicaId(5)];
        let nm = Arc::make_mut(&mut voter_ok.nodes);
        nm.get_mut(&NodeId(1)).expect("n1").up = false;
        nm.get_mut(&NodeId(2)).expect("n2").up = false;
        nm.get_mut(&NodeId(3)).expect("n3").up = false;
        nm.get_mut(&NodeId(3)).expect("n3").boot = Some(Slot(13));
        backend.set_registry_view(Some(Arc::new(voter_ok)));
    }
    let warn_voter_count = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "abandon-epoch",
            "1",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-destroyed-incarnations",
            &members1,
            "--waive-linearizability",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(warn_voter_count.status.code(), Some(2));
    let v_stderr = String::from_utf8_lossy(&warn_voter_count.stderr);
    assert!(v_stderr.contains("WARNING:"), "stderr={v_stderr}");
    assert!(!v_stderr.contains("CRITICAL:"), "stderr={v_stderr}");
    assert!(v_stderr.contains("2 of 3 voters"), "stderr={v_stderr}");
    let voter_token = format!("shard-1/{gen_str}/e1:voters=2/3");
    assert!(
        v_stderr.contains(&format!("--confirm-abandon-risk {voter_token}")),
        "stderr={v_stderr}"
    );
    assert!(backend.recorded_admin_commands().is_empty());

    // 5c. Read-only key passing the confirmation token reaches the endpoint and
    //     gets exit 4 (403).
    let denied = run_cli(
        &[
            "--server",
            &url,
            "--key",
            read_key,
            "shard",
            "abandon-epoch",
            "1",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-destroyed-incarnations",
            &members1,
            "--waive-linearizability",
            "--accept-loss",
            "--confirm-abandon-risk",
            &voter_token,
        ],
        None,
    )
    .await;
    assert_eq!(denied.status.code(), Some(4));
    assert!(backend.recorded_admin_commands().is_empty());

    // 6. Admin passing the exact confirmation token retries with the same
    //    generated request_id and succeeds cleanly even when --reason is omitted.
    backend.script_admin(Err(AdminError::NotReady));
    let abandoned_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--json",
            "shard",
            "abandon-epoch",
            "1",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-destroyed-incarnations",
            &members1,
            "--waive-linearizability",
            "--accept-loss",
            "--confirm-abandon-risk",
            &voter_token,
        ],
        None,
    )
    .await;
    assert_eq!(
        abandoned_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&abandoned_out.stderr)
    );
    let resp: ShardAbandonEpochResponse =
        serde_json::from_slice(&abandoned_out.stdout).expect("abandon json");
    assert_eq!(resp.shard, 1);
    assert_eq!(resp.epoch, 1);
    assert_eq!(resp.banned.len(), 3);

    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 2);
    let id0 = match &cmds[0].1 {
        RegistryCommand::AbandonEpoch {
            request_id, reason, ..
        } => {
            assert!(
                reason.is_empty(),
                "omitted --reason must send empty reason, got {reason:?}"
            );
            *request_id
        }
        other => panic!("expected AbandonEpoch, got {other:?}"),
    };
    let id1 = match &cmds[1].1 {
        RegistryCommand::AbandonEpoch {
            request_id, reason, ..
        } => {
            assert!(
                reason.is_empty(),
                "retried omitted --reason must send empty reason, got {reason:?}"
            );
            *request_id
        }
        other => panic!("expected AbandonEpoch, got {other:?}"),
    };
    assert_eq!(id0, id1, "retries must reuse one request_id per invocation");

    // Admin `shard info 1` prints `by=<admin_nkey>` and prints NO `reason=`
    // when no reason was recorded.
    let s1_admin_text = run_cli(
        &["--server", &url, "--key", admin_key, "shard", "info", "1"],
        None,
    )
    .await;
    assert_eq!(s1_admin_text.status.code(), Some(0));
    let s1_stdout = String::from_utf8_lossy(&s1_admin_text.stdout);
    let ab_line = s1_stdout
        .lines()
        .find(|l| l.trim_start().starts_with("abandoned:"))
        .expect("abandoned line on shard 1");
    assert!(ab_line.contains(&format!("by={admin_nkey}")), "{ab_line}");
    assert!(
        !ab_line.contains("reason="),
        "empty reason must not be printed: {ab_line}"
    );
    let stop_line = s1_stdout
        .lines()
        .find(|l| l.trim_start().starts_with("stop_evidence:"))
        .expect("stop_evidence line on shard 1");
    assert!(
        stop_line.contains(&format!("by={admin_nkey}")),
        "{stop_line}"
    );
    assert!(
        !stop_line.contains("reason="),
        "empty stop reason must not be printed: {stop_line}"
    );

    // 7. When all named nodes are down non-voters, no warning flag is needed;
    //    explicit --reason "" is accepted like omitting --reason, so re-running
    //    on an already-recovered epoch reaches the server and exits 1 (409).
    {
        let mut non_voter = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut non_voter.cluster).voters = vec![ReplicaId(4), ReplicaId(5)];
        backend.set_registry_view(Some(Arc::new(non_voter)));
    }
    let already_done = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "abandon-epoch",
            "1",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--sequencer",
            &seq1,
            "--confirm-destroyed-incarnations",
            &members1,
            "--waive-linearizability",
            "--accept-loss",
            "--reason",
            "",
        ],
        None,
    )
    .await;
    assert_eq!(already_done.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&already_done.stderr).contains("already has an end"),
        "stderr={}",
        String::from_utf8_lossy(&already_done.stderr)
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn cli_shard_confirm_stop_against_real_node() {
    use std::io::{BufRead, BufReader};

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

    let port = free_port();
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

#[tokio::test]
async fn cli_shard_force_end_reviews_confirms_and_handles_rejections_against_stub() {
    use autobus_core::id::{
        Epoch, EpochKey, Incarnation, NodeId, Offset, ReplicaId, ShardId, Slot,
    };
    use autobus_core::ingress::AdminError;
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{
        ClusterView, Command as RegistryCommand, Decision, EpochEvidence, EpochView, FenceReceipt,
        Location, MemberEvidence, NodeView, Phase, RegistryView, Settings, ShardView, TailReport,
    };
    use autobus_nats::ShardForceEndResponse;
    use std::collections::BTreeMap;

    let cluster = ClusterId([0x7a; 16]);
    let gen_id = GenerationId([0x8b; 16]);
    let gen_str = gen_id.to_string();
    let dir = tempdir().expect("tempdir");
    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let admin_key_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let read_key_path = write_seed_file(dir.path(), "read.nk", &read_seed);
    let admin_key = admin_key_path.to_str().expect("utf8");
    let read_key = read_key_path.to_str().expect("utf8");

    let backend = StubBackend::new(cluster, gen_id);
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);

    let inc = |n: u64, s: u64| Incarnation {
        generation: gen_id,
        node: NodeId(n),
        boot_slot: Slot(s),
    };
    let off = |v: u64| Offset::new(v).expect("offset");

    let mut nodes = BTreeMap::new();
    for id in 1u64..=3 {
        nodes.insert(
            NodeId(id),
            NodeView {
                url: format!("ws://127.0.0.1:{}", 19_000 + id),
                weight: 10,
                up: id != 3,
                boot: Some(Slot(10 + id)),
                ..plain_node(id)
            },
        );
    }

    // Shard 0 epoch 1: Fenced with clean member 1 (tail 100), dirty member 2
    // (tail 80), silent member 3.
    let s0_k1 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let shard0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(20),
            superseded: Some(Slot(30)),
            phase: Phase::Fenced,
            last_transition_ms: 10_000,
            fenced: vec![NodeId(1), NodeId(2)],
            committed_prefix: off(80),
            durable: vec![off(100), off(80), off(50)],
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s0_k1,
                            member: inc(1, 11),
                            answered_by: inc(1, 11),
                            applied: Slot(31),
                        }),
                        tail: Some(TailReport {
                            clean: true,
                            floor: Offset::ZERO,
                            tail: off(100),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(100),
                            retained_bytes: 4_096,
                            newest_ms: 0,
                        }),
                        reported_by: Some(Slot(11)),
                    },
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s0_k1,
                            member: inc(2, 12),
                            answered_by: inc(2, 12),
                            applied: Slot(31),
                        }),
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(80),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(80),
                            retained_bytes: 2_048,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence::default(),
                ],
                ..EpochEvidence::default()
            }),
            ..plain_epoch(s0_k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
        })],
        high_water: Some(Epoch::FIRST),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    // Shard 1 epoch 1: Decided (version 1, end 60), source on node 2 (1..=60).
    let s1_k1 = EpochKey {
        generation: gen_id,
        shard: ShardId(1),
        epoch: Epoch::FIRST,
    };
    let shard1 = Arc::new(ShardView {
        shard: ShardId(1),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(20),
            superseded: Some(Slot(30)),
            phase: Phase::Decided,
            last_transition_ms: 10_000,
            fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
            committed_prefix: off(5),
            durable: vec![off(5), off(60), off(5)],
            decision: Some(Decision {
                decided_at: Slot(31),
                version: 1,
                end: off(60),
                losses: Vec::new(),
                sources: vec![Location {
                    node: NodeId(2),
                    range: OffsetRange::new(off(1), off(60)).expect("r"),
                }],
                retained_bytes: Some(2_048),
            }),
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: None,
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(5),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(5),
                            retained_bytes: 256,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: None,
                        tail: Some(TailReport {
                            clean: true,
                            floor: Offset::ZERO,
                            tail: off(60),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(60),
                            retained_bytes: 2_048,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: None,
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(5),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(5),
                            retained_bytes: 256,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                ],
                ..EpochEvidence::default()
            }),
            ..plain_epoch(s1_k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
        })],
        high_water: Some(Epoch::FIRST),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    backend.set_registry_view(Some(Arc::new(RegistryView {
        applied: Slot(35),
        time_ms: 20_000,
        tick_seq: 4,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen_id],
            begins: vec![Slot(0)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 2,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(1)],
            elected: Slot(1),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(BTreeMap::from([
            (
                admin_seed.client_key(),
                autobus_core::registry::KeyView {
                    permissions: Permissions::ALL,
                    name: None,
                    by: None,
                    changed: Slot(1),
                },
            ),
            (
                read_seed.client_key(),
                autobus_core::registry::KeyView {
                    permissions: Permissions::READ,
                    name: None,
                    by: None,
                    changed: Slot(1),
                },
            ),
        ])),
        tokens: Arc::new(BTreeMap::new()),
        shards: vec![shard0, shard1],
    })));

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");
    let g1 = format!("{gen_str}:1:11");
    let g2 = format!("{gen_str}:2:12");
    let g3 = format!("{gen_str}:3:13");
    let g1_g3 = format!("{g1},{g3}");

    // 1. Missing --accept-loss fails locally with exit 2.
    let no_accept = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--gone",
            &g3,
        ],
        None,
    )
    .await;
    assert_eq!(no_accept.status.code(), Some(2));
    assert!(backend.recorded_admin_commands().is_empty());

    // 2. Read-only key gets exit 4 on review.
    let denied = run_cli(
        &[
            "--server",
            &url,
            "--key",
            read_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--gone",
            &g3,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(denied.status.code(), Some(4));

    // 3. Omitting silent down node 3 from --gone refuses with exit 2 naming node 3 as down
    //    with its boot; when node 3 is UP, refuses saying up / may still answer WITHOUT offering g3.
    let missing_gone = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(missing_gone.status.code(), Some(2));
    let mg_err = String::from_utf8_lossy(&missing_gone.stderr);
    assert!(mg_err.contains("node 3 is down"), "stderr={mg_err}");
    assert!(mg_err.contains(&g3), "stderr={mg_err}");
    assert!(backend.recorded_admin_commands().is_empty());

    {
        let mut live3 = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut live3.nodes)
            .get_mut(&NodeId(3))
            .expect("node 3")
            .up = true;
        backend.set_registry_view(Some(Arc::new(live3)));
    }
    let missing_live3 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(missing_live3.status.code(), Some(2));
    let ml3_err = String::from_utf8_lossy(&missing_live3.stderr);
    assert!(ml3_err.contains("node 3 is up"), "stderr={ml3_err}");
    assert!(ml3_err.contains("may still answer"), "stderr={ml3_err}");
    assert!(
        !ml3_err.contains(&g3),
        "live missing node boot must not be offered: {ml3_err}"
    );
    {
        let mut down3 = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut down3.nodes)
            .get_mut(&NodeId(3))
            .expect("node 3")
            .up = false;
        backend.set_registry_view(Some(Arc::new(down3)));
    }

    // 4. Fenced review with clean member 1 surviving and node 3 down prints
    //    "nothing would be lost" and a generation-bound token without `=up`.
    let clean_token = format!("shard-0/{gen_str}/e1:fenced:end=100:losses=none:gone=3:13");
    let clean_review = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--gone",
            &g3,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(clean_review.status.code(), Some(2));
    let cr_err = String::from_utf8_lossy(&clean_review.stderr);
    assert!(cr_err.contains("end: 100"), "stderr={cr_err}");
    assert!(cr_err.contains("nothing would be lost"), "stderr={cr_err}");
    assert!(!cr_err.contains("WARNING:"), "stderr={cr_err}");
    assert!(
        cr_err.contains(&format!("--confirm-force-end {clean_token}")),
        "stderr={cr_err}"
    );
    assert!(backend.recorded_admin_commands().is_empty());

    // 4a. Token from a different generation does not fit and proposes nothing.
    let other_gen = GenerationId([0xfe; 16]);
    let wrong_gen_tok = format!("shard-0/{other_gen}/e1:fenced:end=100:losses=none:gone=3:13");
    let wrong_gen_apply = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--gone",
            &g3,
            "--accept-loss",
            "--confirm-force-end",
            &wrong_gen_tok,
        ],
        None,
    )
    .await;
    assert_eq!(wrong_gen_apply.status.code(), Some(2));
    assert!(backend.recorded_admin_commands().is_empty());

    // 4b. Node 3 was down at review, then comes UP before confirmation:
    //     CLI re-checks node list, refuses with exit 2, and proposes nothing.
    {
        let mut live3 = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut live3.nodes)
            .get_mut(&NodeId(3))
            .expect("node 3")
            .up = true;
        backend.set_registry_view(Some(Arc::new(live3)));
    }
    let flipped_up_apply = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--gone",
            &g3,
            "--accept-loss",
            "--confirm-force-end",
            &clean_token,
        ],
        None,
    )
    .await;
    assert_eq!(flipped_up_apply.status.code(), Some(2));
    let fu_err = String::from_utf8_lossy(&flipped_up_apply.stderr);
    assert!(fu_err.contains("now UP"), "stderr={fu_err}");
    assert!(backend.recorded_admin_commands().is_empty());
    {
        let mut down3 = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut down3.nodes)
            .get_mut(&NodeId(3))
            .expect("node 3")
            .up = false;
        backend.set_registry_view(Some(Arc::new(down3)));
    }

    // 5. Fenced dirty review (giving up LIVE member 1 + down silent member 3) prints
    //    end 80, loss 81:end, a live-node WARNING, and token carrying `1:11=up,3:13`.
    let dirty_token_80 =
        format!("shard-0/{gen_str}/e1:fenced:end=80:losses=81:end:gone=1:11=up,3:13");
    let dirty_token_50 =
        format!("shard-0/{gen_str}/e1:fenced:end=50:losses=51:end:gone=1:11=up,3:13");
    let dirty_review = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--gone",
            &g1_g3,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(dirty_review.status.code(), Some(2));
    let dr_err = String::from_utf8_lossy(&dirty_review.stderr);
    assert!(dr_err.contains("end: 80"), "stderr={dr_err}");
    assert!(dr_err.contains("losses: 81:end"), "stderr={dr_err}");
    assert!(dr_err.contains("WARNING: node 1"), "stderr={dr_err}");
    assert!(dr_err.contains("currently UP"), "stderr={dr_err}");
    assert!(
        dr_err.contains(&format!("--confirm-force-end {dirty_token_80}")),
        "stderr={dr_err}"
    );

    // 6. Evidence changes before apply (member 2's tail shrinks from 80 to 50):
    //    applying the old token returns ReviewChanged (exit 1) and sends ONLY
    //    ONE proposal (never retries with new values!).
    {
        let mut changed = (*backend.registry_view_snapshot().expect("view")).clone();
        let s0 = Arc::make_mut(&mut changed.shards[0]);
        let ep = Arc::make_mut(&mut s0.epochs[0]);
        let ev = Arc::make_mut(&mut ep.evidence);
        ev.members[1].tail.as_mut().expect("tail 2").tail = off(50);
        backend.set_registry_view(Some(Arc::new(changed)));
    }
    let stale_apply = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--gone",
            &g1_g3,
            "--accept-loss",
            "--confirm-force-end",
            &dirty_token_80,
        ],
        None,
    )
    .await;
    assert_eq!(stale_apply.status.code(), Some(1));
    let sa_err = String::from_utf8_lossy(&stale_apply.stderr);
    assert!(sa_err.contains("end=50"), "stderr={sa_err}");
    assert!(sa_err.contains("51:end"), "stderr={sa_err}");
    assert!(sa_err.contains("review"), "stderr={sa_err}");
    assert_eq!(
        backend.recorded_admin_commands().len(),
        1,
        "ReviewChanged must never retry with fresh values"
    );

    // 7. Re-review sees end=50, then apply with transient NotReady retries the
    //    exact same request_id + reviewed end=50 and succeeds with empty reason "".
    backend.script_admin(Err(AdminError::NotReady));
    let applied_fenced = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--json",
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--gone",
            &g1_g3,
            "--accept-loss",
            "--confirm-force-end",
            &dirty_token_50,
        ],
        None,
    )
    .await;
    assert_eq!(
        applied_fenced.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&applied_fenced.stderr)
    );
    let fe_resp: ShardForceEndResponse =
        serde_json::from_slice(&applied_fenced.stdout).expect("force-end json");
    assert_eq!(fe_resp.phase, "decided");
    assert_eq!(fe_resp.decision_version, Some(0));
    assert_eq!(fe_resp.end, Some(50));

    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 3);
    let (id1, id2) = match (&cmds[1].1, &cmds[2].1) {
        (
            RegistryCommand::ForceEnd {
                request_id: r1,
                reason: reas1,
                ..
            },
            RegistryCommand::ForceEnd {
                request_id: r2,
                reason: reas2,
                ..
            },
        ) => {
            assert!(reas1.is_empty());
            assert!(reas2.is_empty());
            (*r1, *r2)
        }
        other => panic!("expected two ForceEnd commands, got {other:?}"),
    };
    assert_eq!(id1, id2, "retry must reuse exact same request_id");

    // 8. Decided form on shard 1 epoch 1 (version 1, range 10:20, live node 2):
    //    preview without --gone asks who_has, shows holders, names g2 to pass in
    //    --gone, and prints the token with `2:12=up`; apply with --gone and token
    //    asks who_has again and succeeds with exit 0, version 2.
    let dec_token = format!("shard-1/{gen_str}/e1:decided:v1:range=10:20:gone=2:12=up");
    let dec_preview_no_gone = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "1",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "decided",
            "--decision-version",
            "1",
            "--loss-range",
            "10:20",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(dec_preview_no_gone.status.code(), Some(2));
    let dpng_err = String::from_utf8_lossy(&dec_preview_no_gone.stderr);
    assert!(
        dpng_err.contains("asking nodes on record to read"),
        "stderr={dpng_err}"
    );
    assert!(
        dpng_err.contains(&format!("node 2 ({g2}, up): has nothing")),
        "stderr={dpng_err}"
    );
    assert!(
        dpng_err.contains(&format!("--gone {g2} --confirm-force-end {dec_token}")),
        "stderr={dpng_err}"
    );

    let dec_review = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "1",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "decided",
            "--decision-version",
            "1",
            "--loss-range",
            "10:20",
            "--gone",
            &g2,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(dec_review.status.code(), Some(2));
    let dec_rev_err = String::from_utf8_lossy(&dec_review.stderr);
    assert!(
        dec_rev_err.contains(&format!("node 2 ({g2}, up): has nothing")),
        "stderr={dec_rev_err}"
    );
    assert!(
        dec_rev_err.contains(&format!("--confirm-force-end {dec_token}")),
        "stderr={dec_rev_err}"
    );

    let dec_apply = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--json",
            "shard",
            "force-end",
            "1",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "decided",
            "--decision-version",
            "1",
            "--loss-range",
            "10:20",
            "--gone",
            &g2,
            "--accept-loss",
            "--confirm-force-end",
            &dec_token,
        ],
        None,
    )
    .await;
    assert_eq!(
        dec_apply.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&dec_apply.stderr)
    );
    let dec_resp: ShardForceEndResponse =
        serde_json::from_slice(&dec_apply.stdout).expect("decided force-end json");
    assert_eq!(dec_resp.phase, "decided");
    assert_eq!(dec_resp.decision_version, Some(2));

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_shard_force_end_range_with_no_holder_on_record_and_all_nodes_up_against_stub() {
    use autobus_core::id::{
        Epoch, EpochKey, Incarnation, NodeId, Offset, ReplicaId, Roles, ShardId, Slot,
    };
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{
        ClusterView, Command as RegistryCommand, Decision, EpochEvidence, EpochView, Location,
        MemberEvidence, NodeState, NodeView, Phase, RegistryView, Settings, ShardView, TailReport,
    };
    use autobus_nats::ShardForceEndResponse;
    use std::collections::BTreeMap;

    let cluster = ClusterId([0x6d; 16]);
    let gen_id = GenerationId([0x7e; 16]);
    let gen_str = gen_id.to_string();
    let dir = tempdir().expect("tempdir");
    let admin_seed = NKeySeed::generate_user();
    let admin_key_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin_key = admin_key_path.to_str().expect("utf8");

    let backend = StubBackend::new(cluster, gen_id);
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);

    let inc = |n: u64, s: u64| Incarnation {
        generation: gen_id,
        node: NodeId(n),
        boot_slot: Slot(s),
    };
    let off = |v: u64| Offset::new(v).expect("offset");
    let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");

    // Original members 1..=3 plus non-member storage nodes 4 (Active) and 5 (Draining),
    // and non-storage sequencer-only node 6 (Active). Initially every node is UP.
    let mut nodes = BTreeMap::new();
    for id in 1u64..=3 {
        nodes.insert(
            NodeId(id),
            NodeView {
                url: format!("ws://127.0.0.1:{}", 19_600 + id),
                weight: 10,
                boot: Some(Slot(10 + id)),
                ..plain_node(id)
            },
        );
    }
    nodes.insert(
        NodeId(4),
        NodeView {
            url: "ws://127.0.0.1:19604".into(),
            roles: Roles::STORAGE,
            weight: 10,
            boot: Some(Slot(14)),
            ..plain_node(4)
        },
    );
    nodes.insert(
        NodeId(5),
        NodeView {
            url: "ws://127.0.0.1:19605".into(),
            roles: Roles::STORAGE,
            weight: 0,
            state: NodeState::Draining,
            boot: Some(Slot(15)),
            ..plain_node(5)
        },
    );
    nodes.insert(
        NodeId(6),
        NodeView {
            url: "ws://127.0.0.1:19606".into(),
            roles: Roles::SEQUENCER,
            weight: 0,
            boot: Some(Slot(16)),
            ..plain_node(6)
        },
    );

    let k1 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let k2 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::new(2).expect("epoch 2"),
    };
    let ep1 = Arc::new(EpochView {
        created: Slot(10),
        superseded: Some(Slot(15)),
        phase: Phase::Recovered,
        last_transition_ms: 5_000,
        fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
        committed_prefix: off(10),
        durable: vec![off(10), off(10), off(10)],
        decision: Some(Decision {
            decided_at: Slot(16),
            version: 0,
            end: off(10),
            losses: Vec::new(),
            sources: vec![Location {
                node: NodeId(1),
                range: range(1, 10),
            }],
            retained_bytes: Some(4_000),
        }),
        stopped: true,
        recovered: Some(Slot(17)),
        locations: vec![Location {
            node: NodeId(1),
            range: range(1, 10),
        }],
        ..plain_epoch(k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
    });
    // Epoch 2 is Decided (end=7, retained_bytes=None) with source node 1 (1..=7),
    // but node 1 withdrew 5:5 in its latest tail report (tail=4, beyond=[6:7],
    // unavailable=[5:5]), leaving nobody on record for 5:5 while every node is UP.
    let ep2 = Arc::new(EpochView {
        created: Slot(20),
        superseded: Some(Slot(25)),
        phase: Phase::Decided,
        last_transition_ms: 10_000,
        fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
        durable: vec![off(4), off(4), off(4)],
        decision: Some(Decision {
            decided_at: Slot(26),
            version: 0,
            end: off(7),
            losses: Vec::new(),
            sources: vec![Location {
                node: NodeId(1),
                range: range(1, 7),
            }],
            retained_bytes: None,
        }),
        stopped: true,
        evidence: Arc::new(EpochEvidence {
            members: vec![
                MemberEvidence {
                    fence: None,
                    tail: Some(TailReport {
                        clean: false,
                        floor: Offset::ZERO,
                        tail: off(4),
                        beyond: vec![range(6, 7)],
                        unavailable: vec![range(5, 5)],
                        committed: off(4),
                        retained_bytes: 400,
                        newest_ms: 0,
                    }),
                    ..MemberEvidence::default()
                },
                MemberEvidence {
                    fence: None,
                    tail: Some(TailReport {
                        clean: false,
                        floor: Offset::ZERO,
                        tail: off(4),
                        beyond: Vec::new(),
                        unavailable: Vec::new(),
                        committed: off(4),
                        retained_bytes: 400,
                        newest_ms: 0,
                    }),
                    ..MemberEvidence::default()
                },
                MemberEvidence {
                    fence: None,
                    tail: Some(TailReport {
                        clean: false,
                        floor: Offset::ZERO,
                        tail: off(4),
                        beyond: Vec::new(),
                        unavailable: Vec::new(),
                        committed: off(4),
                        retained_bytes: 400,
                        newest_ms: 0,
                    }),
                    ..MemberEvidence::default()
                },
            ],
            ..EpochEvidence::default()
        }),
        ..plain_epoch(k2, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
    });

    backend.set_registry_view(Some(Arc::new(RegistryView {
        applied: Slot(30),
        time_ms: 20_000,
        tick_seq: 10,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen_id],
            begins: vec![Slot(0)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
            elected: Slot(1),
            change: None,
            rebalance: None,
            settings: Settings::default(),
            configured: Slot(1),
        }),
        nodes: Arc::new(nodes),
        shards: vec![Arc::new(ShardView {
            shard: ShardId(0),
            current: None,
            epochs: vec![ep1, ep2],
            high_water: Epoch::new(2),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        })],
        tokens: Arc::default(),
        keys: Arc::new(BTreeMap::from([(
            admin_seed.client_key(),
            autobus_core::registry::KeyView {
                permissions: Permissions::ALL,
                name: None,
                by: None,
                changed: Slot(1),
            },
        )])),
    })));

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1a. Before recovery_takeover_timeout_ms elapses (time_ms = 20_000, elapsed 10 s < 15 s),
    //     `shard info` shows retained_bytes=unknown and says recovery is still looking (5 s left),
    //     without printing the force-end command yet.
    let early_info_out = run_cli(
        &["--server", &url, "--key", admin_key, "shard", "info", "0"],
        None,
    )
    .await;
    assert_eq!(early_info_out.status.code(), Some(0));
    let early_info_text = String::from_utf8_lossy(&early_info_out.stdout);
    assert!(
        early_info_text.contains("retained_bytes=unknown"),
        "out={early_info_text}"
    );
    assert!(
        early_info_text.contains(
            "no_holder_on_record: 5:5 (recovery is still looking for a copy, try again after 5 s)"
        ),
        "out={early_info_text}"
    );
    assert!(
        !early_info_text.contains("autobus shard force-end"),
        "out={early_info_text}"
    );

    // 1b. After the wait (time_ms = 25_000) with member 3, non-member active storage 4,
    //     non-member draining storage 5, and sequencer-only node 6 down:
    //     - `shard info` shows the force-end command and ONE line naming nodes 3, 4, 5 (not 6).
    //     - single-form `shard force-end` review with empty --gone warns with the same ONE line
    //       right before the `--confirm-force-end` token.
    {
        let mut ready_down = (*backend.registry_view_snapshot().expect("view")).clone();
        ready_down.time_ms = 25_000;
        let nm = Arc::make_mut(&mut ready_down.nodes);
        for id in [3u64, 4, 5, 6] {
            nm.get_mut(&NodeId(id)).expect("node").up = false;
        }
        backend.set_registry_view(Some(Arc::new(ready_down)));
    }
    let down_info_out = run_cli(
        &["--server", &url, "--key", admin_key, "shard", "info", "0"],
        None,
    )
    .await;
    assert_eq!(down_info_out.status.code(), Some(0));
    let down_info_text = String::from_utf8_lossy(&down_info_out.stdout);
    assert!(
        down_info_text.contains(&format!(
            "autobus shard force-end 0 --generation {gen_str} --epoch 2 --expected-state decided --decision-version 0 --loss-range 5:5 --accept-loss"
        )),
        "out={down_info_text}"
    );
    assert!(
        down_info_text.contains("    nodes 3, 4, 5 are down and may still have it\n"),
        "out={down_info_text}"
    );
    assert_eq!(
        down_info_text
            .lines()
            .filter(|l| l.contains("down and may still have it"))
            .count(),
        1,
        "out={down_info_text}"
    );
    assert!(!down_info_text.contains("node 6"), "out={down_info_text}");

    let token = format!("shard-0/{gen_str}/e2:decided:v0:range=5:5:gone=none");
    let review_many_down = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "2",
            "--expected-state",
            "decided",
            "--decision-version",
            "0",
            "--loss-range",
            "5:5",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(review_many_down.status.code(), Some(2));
    let rev_many_err = String::from_utf8_lossy(&review_many_down.stderr);
    let warn_pos = rev_many_err
        .find("  WARNING: nodes 3, 4, 5 are down and may still have it\n")
        .expect("plural warning in empty-gone review");
    let tok_pos = rev_many_err
        .find(&format!("--confirm-force-end {token}"))
        .expect("confirm token in review");
    assert!(warn_pos < tok_pos, "stderr={rev_many_err}");
    assert!(!rev_many_err.contains("node 6"), "stderr={rev_many_err}");
    assert!(backend.recorded_admin_commands().is_empty());

    // 1c. Bring nodes 3 and 5 back UP so only non-member storage node 4 (+ sequencer-only node 6) is down:
    //     both `shard info` and single-form review print singular `node 4 is down and may still have it`.
    {
        let mut ready_down4 = (*backend.registry_view_snapshot().expect("view")).clone();
        let nm = Arc::make_mut(&mut ready_down4.nodes);
        nm.get_mut(&NodeId(3)).expect("node 3").up = true;
        nm.get_mut(&NodeId(5)).expect("node 5").up = true;
        backend.set_registry_view(Some(Arc::new(ready_down4)));
    }
    let down4_info_out = run_cli(
        &["--server", &url, "--key", admin_key, "shard", "info", "0"],
        None,
    )
    .await;
    assert_eq!(down4_info_out.status.code(), Some(0));
    let down4_info_text = String::from_utf8_lossy(&down4_info_out.stdout);
    assert!(
        down4_info_text.contains("    node 4 is down and may still have it\n"),
        "out={down4_info_text}"
    );
    let review_down4 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "2",
            "--expected-state",
            "decided",
            "--decision-version",
            "0",
            "--loss-range",
            "5:5",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(review_down4.status.code(), Some(2));
    let rev_down4_err = String::from_utf8_lossy(&review_down4.stderr);
    let warn4_pos = rev_down4_err
        .find("  WARNING: node 4 is down and may still have it\n")
        .expect("singular warning in empty-gone review");
    let tok4_pos = rev_down4_err
        .find(&format!("--confirm-force-end {token}"))
        .expect("confirm token in review");
    assert!(warn4_pos < tok4_pos, "stderr={rev_down4_err}");

    // 1d. Bring node 4 back UP (all members & storage nodes UP; sequencer-only node 6 still down):
    //     `shard info` names the force-end command without any down-node line.
    {
        let mut ready_up = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut ready_up.nodes)
            .get_mut(&NodeId(4))
            .expect("node 4")
            .up = true;
        backend.set_registry_view(Some(Arc::new(ready_up)));
    }
    let info_out = run_cli(
        &["--server", &url, "--key", admin_key, "shard", "info", "0"],
        None,
    )
    .await;
    assert_eq!(info_out.status.code(), Some(0));
    let info_text = String::from_utf8_lossy(&info_out.stdout);
    assert!(
        info_text.contains("retained_bytes=unknown"),
        "out={info_text}"
    );
    assert!(
        info_text.contains("no_holder_on_record: 5:5"),
        "out={info_text}"
    );
    assert!(
        info_text.contains(&format!(
            "autobus shard force-end 0 --generation {gen_str} --epoch 2 --expected-state decided --decision-version 0 --loss-range 5:5 --accept-loss"
        )),
        "out={info_text}"
    );
    assert!(
        !info_text.contains("down and may still have it"),
        "out={info_text}"
    );

    // 2. `shard list` reports lower bound for retained_bytes (4000 known + 1 unknown).
    let list_out = run_cli(
        &["--server", &url, "--key", admin_key, "shard", "list"],
        None,
    )
    .await;
    assert_eq!(list_out.status.code(), Some(0));
    let list_text = String::from_utf8_lossy(&list_out.stdout);
    assert!(
        list_text.contains("retained_bytes>=4000(lower_bound)"),
        "out={list_text}"
    );

    // 3. Review `shard force-end` for 5:5 WITHOUT --gone while all storage/member nodes are UP
    //    (sequencer-only node 6 still down): exits 2, says no node is on record for 5:5,
    //    prints no warning, and offers a `:gone=none` token while proposing nothing.
    let review = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "2",
            "--expected-state",
            "decided",
            "--decision-version",
            "0",
            "--loss-range",
            "5:5",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(review.status.code(), Some(2));
    let rev_err = String::from_utf8_lossy(&review.stderr);
    assert!(
        rev_err.contains("no node is on record for range 5:5"),
        "stderr={rev_err}"
    );
    assert!(!rev_err.contains("WARNING:"), "stderr={rev_err}");
    assert!(
        rev_err.contains(&format!("--confirm-force-end {token}")),
        "stderr={rev_err}"
    );
    assert!(backend.recorded_admin_commands().is_empty());

    // 4. Confirm and apply without --gone while every node is UP: succeeds and
    //    records Command::ForceEnd with gone == [] and range == 5:5.
    let apply = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--json",
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "2",
            "--expected-state",
            "decided",
            "--decision-version",
            "0",
            "--loss-range",
            "5:5",
            "--accept-loss",
            "--confirm-force-end",
            &token,
        ],
        None,
    )
    .await;
    assert_eq!(
        apply.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&apply.stderr)
    );
    let resp: ShardForceEndResponse =
        serde_json::from_slice(&apply.stdout).expect("apply response json");
    assert_eq!(resp.phase, "decided");
    assert_eq!(resp.decision_version, Some(1));
    assert!(resp.gone.is_empty());

    let recorded = backend.recorded_admin_commands();
    assert_eq!(recorded.len(), 1);
    assert!(matches!(
        &recorded[0].1,
        RegistryCommand::ForceEnd {
            range: Some(r),
            gone,
            ..
        } if *r == range(5, 5) && gone.is_empty()
    ));

    // 5. After declaring 5:5 lost, `shard info` no longer reports no_holder_on_record.
    let info_after = run_cli(
        &["--server", &url, "--key", admin_key, "shard", "info", "0"],
        None,
    )
    .await;
    assert_eq!(info_after.status.code(), Some(0));
    let info_after_text = String::from_utf8_lossy(&info_after.stdout);
    assert!(
        info_after_text.contains("losses=[5:5]"),
        "out={info_after_text}"
    );
    assert!(
        !info_after_text.contains("no_holder_on_record"),
        "out={info_after_text}"
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_shard_force_end_plan_races_completed_repair_rejects_bad_plans_and_replays_idempotently()
 {
    use autobus_core::id::{
        Epoch, EpochKey, Incarnation, NodeId, Offset, ReplicaId, ShardId, Slot,
    };
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{
        ClusterView, Command as RegistryCommand, Decision, EpochEvidence, EpochView, FenceReceipt,
        Location, MemberEvidence, NodeView, Phase, RegistryView, Settings, ShardView, TailReport,
    };
    use std::collections::BTreeMap;

    let cluster = ClusterId([0x91; 16]);
    let gen_id = GenerationId([0xa2; 16]);
    let dir = tempdir().expect("tempdir");
    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let admin_key_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let read_key_path = write_seed_file(dir.path(), "read.nk", &read_seed);
    let admin_key = admin_key_path.to_str().expect("utf8");
    let read_key = read_key_path.to_str().expect("utf8");

    let backend = StubBackend::new(cluster, gen_id);
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);

    let inc = |n: u64, s: u64| Incarnation {
        generation: gen_id,
        node: NodeId(n),
        boot_slot: Slot(s),
    };
    let off = |v: u64| Offset::new(v).expect("offset");
    let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
    let mk_tail = |clean: bool, tail: u64| TailReport {
        clean,
        floor: Offset::ZERO,
        tail: off(tail),
        beyond: Vec::new(),
        unavailable: Vec::new(),
        committed: off(tail),
        retained_bytes: tail * 100,
        newest_ms: 0,
    };
    let mk_fence = |key: EpochKey, member: Incarnation| FenceReceipt {
        key,
        member,
        answered_by: member,
        applied: Slot(21),
    };
    let mk_key = |shard: u32| EpochKey {
        generation: gen_id,
        shard: ShardId(shard),
        epoch: Epoch::FIRST,
    };

    // Nodes 1, 2, 4 are UP; node 3 is DOWN (destroyed).
    let mut nodes = BTreeMap::new();
    for id in 1u64..=4 {
        nodes.insert(
            NodeId(id),
            NodeView {
                url: format!("ws://127.0.0.1:{}", 19_500 + id),
                weight: 10,
                up: id != 3,
                boot: Some(Slot(10 + id)),
                ..plain_node(id)
            },
        );
    }
    let reps = vec![inc(1, 11), inc(2, 12), inc(3, 13)];

    // Shard 0: Closing (unfenced) -> MUST stay excluded (`no_fence`) and never become a ForceEnd.
    let s0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(15),
            superseded: Some(Slot(20)),
            phase: Phase::Closing,
            last_transition_ms: 10_000,
            committed_prefix: off(30),
            durable: vec![off(30), off(30), off(30)],
            ..plain_epoch(mk_key(0), inc(1, 11), reps.clone())
        })],
        high_water: Epoch::new(1),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    // Shard 1: Fenced with members 1 & 2 dirty and node 3 silent -> INCLUDED (`end=80, 81:end`).
    let k1 = mk_key(1);
    let s1 = Arc::new(ShardView {
        shard: ShardId(1),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(15),
            superseded: Some(Slot(20)),
            phase: Phase::Fenced,
            last_transition_ms: 10_000,
            fenced: vec![NodeId(1), NodeId(2)],
            committed_prefix: off(60),
            durable: vec![off(80), off(60), off(50)],
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(mk_fence(k1, inc(1, 11))),
                        tail: Some(mk_tail(false, 80)),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(mk_fence(k1, inc(2, 12))),
                        tail: Some(mk_tail(false, 60)),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence::default(),
                ],
                ..EpochEvidence::default()
            }),
            ..plain_epoch(k1, inc(1, 11), reps.clone())
        })],
        high_water: Epoch::new(1),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    // Shard 2: Decided where surviving members 1 & 2 already hold 1..=100 (spare node 4 can copy)
    //          -> EXCLUDED (`has_ordinary_path`).
    let k2 = mk_key(2);
    let s2 = Arc::new(ShardView {
        shard: ShardId(2),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(15),
            superseded: Some(Slot(20)),
            phase: Phase::Decided,
            last_transition_ms: 10_000,
            fenced: vec![NodeId(1), NodeId(2)],
            committed_prefix: off(50),
            durable: vec![off(100), off(100), off(50)],
            decision: Some(Decision {
                decided_at: Slot(22),
                version: 0,
                end: off(100),
                losses: Vec::new(),
                sources: vec![
                    Location {
                        node: NodeId(1),
                        range: range(1, 100),
                    },
                    Location {
                        node: NodeId(2),
                        range: range(1, 100),
                    },
                    Location {
                        node: NodeId(3),
                        range: range(1, 100),
                    },
                ],
                retained_bytes: Some(10_000),
            }),
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(mk_fence(k2, inc(1, 11))),
                        tail: Some(mk_tail(true, 100)),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(mk_fence(k2, inc(2, 12))),
                        tail: Some(mk_tail(true, 100)),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(mk_fence(k2, inc(3, 13))),
                        tail: Some(mk_tail(false, 100)),
                        ..MemberEvidence::default()
                    },
                ],
                ..EpochEvidence::default()
            }),
            ..plain_epoch(k2, inc(1, 11), reps.clone())
        })],
        high_water: Epoch::new(1),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    // Shard 3: Decided with node 3 sole holder of 71..=100 -> INCLUDED, then races completed repair!
    let k3 = mk_key(3);
    let s3 = Arc::new(ShardView {
        shard: ShardId(3),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(15),
            superseded: Some(Slot(20)),
            phase: Phase::Decided,
            last_transition_ms: 10_000,
            fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
            committed_prefix: off(70),
            durable: vec![off(70), off(70), off(100)],
            decision: Some(Decision {
                decided_at: Slot(22),
                version: 0,
                end: off(100),
                losses: Vec::new(),
                sources: vec![
                    Location {
                        node: NodeId(1),
                        range: range(1, 70),
                    },
                    Location {
                        node: NodeId(2),
                        range: range(1, 70),
                    },
                    Location {
                        node: NodeId(3),
                        range: range(1, 100),
                    },
                ],
                retained_bytes: Some(10_000),
            }),
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(mk_fence(k3, inc(1, 11))),
                        tail: Some(mk_tail(false, 70)),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(mk_fence(k3, inc(2, 12))),
                        tail: Some(mk_tail(false, 70)),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(mk_fence(k3, inc(3, 13))),
                        tail: Some(mk_tail(false, 100)),
                        ..MemberEvidence::default()
                    },
                ],
                ..EpochEvidence::default()
            }),
            ..plain_epoch(k3, inc(1, 11), reps.clone())
        })],
        high_water: Epoch::new(1),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    // Shard 4: Decided with node 3 sole holder of 41..=60 -> INCLUDED and applies cleanly.
    let k4 = mk_key(4);
    let s4 = Arc::new(ShardView {
        shard: ShardId(4),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(15),
            superseded: Some(Slot(20)),
            phase: Phase::Decided,
            last_transition_ms: 10_000,
            fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
            committed_prefix: off(40),
            durable: vec![off(40), off(40), off(60)],
            decision: Some(Decision {
                decided_at: Slot(22),
                version: 0,
                end: off(60),
                losses: Vec::new(),
                sources: vec![
                    Location {
                        node: NodeId(1),
                        range: range(1, 40),
                    },
                    Location {
                        node: NodeId(2),
                        range: range(1, 40),
                    },
                    Location {
                        node: NodeId(3),
                        range: range(1, 60),
                    },
                ],
                retained_bytes: Some(6_000),
            }),
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(mk_fence(k4, inc(1, 11))),
                        tail: Some(mk_tail(false, 40)),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(mk_fence(k4, inc(2, 12))),
                        tail: Some(mk_tail(false, 40)),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(mk_fence(k4, inc(3, 13))),
                        tail: Some(mk_tail(false, 60)),
                        ..MemberEvidence::default()
                    },
                ],
                ..EpochEvidence::default()
            }),
            ..plain_epoch(k4, inc(1, 11), reps)
        })],
        high_water: Epoch::new(1),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    backend.set_registry_view(Some(Arc::new(RegistryView {
        applied: Slot(30),
        time_ms: 20_000,
        tick_seq: 10,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen_id],
            begins: vec![Slot(0)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 5,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
            elected: Slot(1),
            change: None,
            rebalance: None,
            settings: Settings::default(),
            configured: Slot(1),
        }),
        nodes: Arc::new(nodes),
        shards: vec![s0, s1, s2, s3, s4],
        tokens: Arc::default(),
        keys: Arc::new(BTreeMap::from([
            (
                admin_seed.client_key(),
                autobus_core::registry::KeyView {
                    permissions: Permissions::ALL,
                    name: None,
                    by: None,
                    changed: Slot(1),
                },
            ),
            (
                read_seed.client_key(),
                autobus_core::registry::KeyView {
                    permissions: Permissions::READ,
                    name: None,
                    by: None,
                    changed: Slot(1),
                },
            ),
        ])),
    })));

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");
    let g1 = inc(1, 11).to_string();
    let g3 = inc(3, 13).to_string();
    let plan_path = dir.path().join("node3-plan.json");
    let plan_str = plan_path.to_str().expect("utf8");

    // 1. Plan-generation refusals: missing --dry-run, read-only key, live node 1.
    let no_dry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "--destroyed-node",
            &g3,
            "--plan-out",
            plan_str,
        ],
        None,
    )
    .await;
    assert_eq!(no_dry.status.code(), Some(2));
    assert!(!plan_path.exists());

    let denied_gen = run_cli(
        &[
            "--server",
            &url,
            "--key",
            read_key,
            "shard",
            "force-end",
            "--destroyed-node",
            &g3,
            "--dry-run",
            "--plan-out",
            plan_str,
        ],
        None,
    )
    .await;
    assert_eq!(denied_gen.status.code(), Some(4));
    assert!(!plan_path.exists());

    let live_gen = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "--destroyed-node",
            &g1,
            "--dry-run",
            "--plan-out",
            plan_str,
        ],
        None,
    )
    .await;
    assert_eq!(live_gen.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&live_gen.stderr).contains("currently up"));
    assert!(!plan_path.exists());

    // 2a. Before recovery_takeover_timeout_ms elapses (time_ms = 20_000, elapsed 10 s < 15 s),
    //     decided shards 3 and 4 stay out with `recovery_searching` and remaining seconds (5 s);
    //     only fenced shard 1 enters the early plan.
    let early_plan_path = dir.path().join("node3-early-plan.json");
    let early_plan_str = early_plan_path.to_str().expect("utf8");
    let early_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "--destroyed-node",
            &g3,
            "--dry-run",
            "--plan-out",
            early_plan_str,
        ],
        None,
    )
    .await;
    assert_eq!(
        early_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&early_out.stderr)
    );
    let early_stdout = String::from_utf8_lossy(&early_out.stdout);
    assert!(
        early_stdout.contains("entries: 1 (excluded: 4)"),
        "out={early_stdout}"
    );
    assert!(
        early_stdout.contains("excluded shard 3")
            && early_stdout.contains("excluded shard 4")
            && early_stdout.contains("recovery_searching")
            && early_stdout.contains("recovery is still looking for a copy, try again after 5 s"),
        "out={early_stdout}"
    );
    assert!(backend.recorded_admin_commands().is_empty());

    // Advance registry time past recovery_takeover_timeout_ms (20 s >= 15 s).
    {
        let mut ready_view = (*backend.registry_view_snapshot().expect("view")).clone();
        ready_view.time_ms = 30_000;
        backend.set_registry_view(Some(Arc::new(ready_view)));
    }

    // 2b. Generate the plan for down node 3 after the wait: proposes nothing, writes
    //     human-readable JSON, lists shards 1, 3, 4 and explicitly explains shards 0
    //     (no_fence) and 2 (has_ordinary_path).
    let gen_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "--destroyed-node",
            &g3,
            "--dry-run",
            "--plan-out",
            plan_str,
        ],
        None,
    )
    .await;
    assert_eq!(
        gen_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&gen_out.stderr)
    );
    let gen_stdout = String::from_utf8_lossy(&gen_out.stdout);
    assert!(
        gen_stdout.contains("entries: 3 (excluded: 2)"),
        "out={gen_stdout}"
    );
    assert!(gen_stdout.contains("excluded shard 0"), "out={gen_stdout}");
    assert!(gen_stdout.contains("no_fence"), "out={gen_stdout}");
    assert!(gen_stdout.contains("excluded shard 2"), "out={gen_stdout}");
    assert!(gen_stdout.contains("has_ordinary_path"), "out={gen_stdout}");
    assert!(backend.recorded_admin_commands().is_empty());

    let plan_raw = std::fs::read_to_string(&plan_path).expect("read plan");
    let plan_json: serde_json::Value = serde_json::from_str(&plan_raw).expect("parse plan json");
    assert_eq!(plan_json["entries"].as_array().expect("entries").len(), 3);
    assert_eq!(plan_json["excluded"].as_array().expect("excluded").len(), 2);

    // 3. Plan-apply refusals (every one exits 2 and sends ZERO proposals):
    //    missing --accept-loss, inconsistent edit, unfenced closing entry, wrong cluster, live node.
    let no_accept = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "--plan",
            plan_str,
        ],
        None,
    )
    .await;
    assert_eq!(no_accept.status.code(), Some(2));

    let bad_edit_path = dir.path().join("bad-edit.json");
    let mut edited = plan_json.clone();
    edited["entries"][0]["reviewed"]["end"] = serde_json::json!(99);
    std::fs::write(
        &bad_edit_path,
        serde_json::to_vec_pretty(&edited).expect("ser"),
    )
    .expect("write");
    let bad_edit = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "--plan",
            bad_edit_path.to_str().expect("utf8"),
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(bad_edit.status.code(), Some(2));

    let unfenced_path = dir.path().join("unfenced-edit.json");
    let mut unfenced = plan_json.clone();
    unfenced["entries"][0]["expected_state"] = serde_json::json!("closing");
    std::fs::write(
        &unfenced_path,
        serde_json::to_vec_pretty(&unfenced).expect("ser"),
    )
    .expect("write");
    let bad_unfenced = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "--plan",
            unfenced_path.to_str().expect("utf8"),
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(bad_unfenced.status.code(), Some(2));

    let other_cluster_path = dir.path().join("other-cluster.json");
    let mut other_cluster = plan_json.clone();
    other_cluster["cluster_id"] = serde_json::json!("ff".repeat(16));
    std::fs::write(
        &other_cluster_path,
        serde_json::to_vec_pretty(&other_cluster).expect("ser"),
    )
    .expect("write");
    let bad_cluster = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "--plan",
            other_cluster_path.to_str().expect("utf8"),
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(bad_cluster.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&bad_cluster.stderr).contains("belongs to cluster"),
        "stderr={}",
        String::from_utf8_lossy(&bad_cluster.stderr)
    );

    // Flip node 3 to UP before applying: refused with exit 2 and zero proposals.
    {
        let mut live3 = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut live3.nodes)
            .get_mut(&NodeId(3))
            .expect("node 3")
            .up = true;
        backend.set_registry_view(Some(Arc::new(live3)));
    }
    let up_refused = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "--plan",
            plan_str,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(up_refused.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&up_refused.stderr).contains("currently UP"),
        "stderr={}",
        String::from_utf8_lossy(&up_refused.stderr)
    );
    assert!(backend.recorded_admin_commands().is_empty());

    // Flip node 3 back down AND race a completed repair on shard 3 epoch 1
    // (shard 3 transitions to Recovered before the plan applies).
    {
        let mut raced = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut raced.nodes)
            .get_mut(&NodeId(3))
            .expect("node 3")
            .up = false;
        let s3_mut = Arc::make_mut(&mut raced.shards[3]);
        let ep3 = Arc::make_mut(&mut s3_mut.epochs[0]);
        ep3.phase = Phase::Recovered;
        ep3.recovered = Some(Slot(35));
        backend.set_registry_view(Some(Arc::new(raced)));
    }

    // 4. Apply the plan: shard 1 applies, shard 3 is skipped (completed repair),
    //    shard 4 applies, shard 0 (unfenced) is untouched, exit code is 1 (not all applied).
    let apply1 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--json",
            "shard",
            "force-end",
            "--plan",
            plan_str,
            "--accept-loss",
            "--reason",
            "node 3 disk destroyed",
        ],
        None,
    )
    .await;
    assert_eq!(
        apply1.status.code(),
        Some(1),
        "partial apply with a skipped entry must exit 1; stdout={} stderr={}",
        String::from_utf8_lossy(&apply1.stdout),
        String::from_utf8_lossy(&apply1.stderr)
    );
    let rep1: serde_json::Value = serde_json::from_slice(&apply1.stdout).expect("apply1 json");
    assert_eq!(rep1["total"], 3);
    assert_eq!(rep1["applied"], 2);
    assert_eq!(rep1["skipped"], 1);
    assert_eq!(rep1["failed"], 0);
    assert_eq!(rep1["outcomes"][0]["shard"], 1);
    assert_eq!(rep1["outcomes"][0]["status"], "applied");
    assert_eq!(rep1["outcomes"][1]["shard"], 3);
    assert_eq!(rep1["outcomes"][1]["status"], "skipped");
    assert_eq!(rep1["outcomes"][2]["shard"], 4);
    assert_eq!(rep1["outcomes"][2]["status"], "applied");

    // Verify no AbandonEpoch was ever proposed and shard 0 stayed Closing, shard 3 stayed Recovered.
    let cmds1 = backend.recorded_admin_commands();
    assert_eq!(cmds1.len(), 3);
    assert!(
        cmds1
            .iter()
            .all(|(_, c)| matches!(c, RegistryCommand::ForceEnd { .. })),
        "plan must never propose AbandonEpoch or expand beyond ForceEnd"
    );
    let snap1 = backend.registry_view_snapshot().expect("snap1");
    assert_eq!(snap1.shards[0].epochs[0].phase, Phase::Closing);
    assert_eq!(snap1.shards[1].epochs[0].phase, Phase::Decided);
    assert_eq!(snap1.shards[1].epochs[0].evidence.forced.len(), 1);
    assert_eq!(snap1.shards[3].epochs[0].phase, Phase::Recovered);
    assert!(snap1.shards[3].epochs[0].evidence.forced.is_empty());
    assert_eq!(
        snap1.shards[4].epochs[0]
            .decision
            .as_ref()
            .expect("d")
            .version,
        1
    );
    assert_eq!(snap1.shards[4].epochs[0].evidence.forced.len(), 1);

    // 5. Second run of the exact same plan: request_ids from the file replay idempotently
    //    without applying anything twice (forced count and decision versions do not move).
    let apply2 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--json",
            "shard",
            "force-end",
            "--plan",
            plan_str,
            "--accept-loss",
            "--reason",
            "node 3 disk destroyed",
        ],
        None,
    )
    .await;
    assert_eq!(apply2.status.code(), Some(1));
    let rep2: serde_json::Value = serde_json::from_slice(&apply2.stdout).expect("apply2 json");
    assert_eq!(rep2["applied"], 2);
    assert_eq!(rep2["skipped"], 1);
    assert_eq!(rep2["failed"], 0);
    let snap2 = backend.registry_view_snapshot().expect("snap2");
    assert_eq!(snap2.shards[1].epochs[0].evidence.forced.len(), 1);
    assert_eq!(snap2.shards[4].epochs[0].evidence.forced.len(), 1);
    assert_eq!(
        snap2.shards[4].epochs[0]
            .decision
            .as_ref()
            .expect("d")
            .version,
        1
    );

    // 6. All-applied plan (dropping the skipped shard 3 entry): exits 0 on replay because
    //    every entry in the file is applied idempotently, and exits 1 with NonceConflict if
    //    re-run with a different --reason.
    let subset_path = dir.path().join("applied-only.json");
    let mut subset = plan_json.clone();
    subset["entries"] = serde_json::json!([plan_json["entries"][0], plan_json["entries"][2]]);
    std::fs::write(
        &subset_path,
        serde_json::to_vec_pretty(&subset).expect("ser"),
    )
    .expect("write");

    let all_ok = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--json",
            "shard",
            "force-end",
            "--plan",
            subset_path.to_str().expect("utf8"),
            "--accept-loss",
            "--reason",
            "node 3 disk destroyed",
        ],
        None,
    )
    .await;
    assert_eq!(
        all_ok.status.code(),
        Some(0),
        "all-applied plan must exit 0; stdout={}",
        String::from_utf8_lossy(&all_ok.stdout)
    );
    let rep_ok: serde_json::Value = serde_json::from_slice(&all_ok.stdout).expect("rep_ok");
    assert_eq!(rep_ok["applied"], 2);
    assert_eq!(rep_ok["skipped"], 0);
    assert_eq!(rep_ok["failed"], 0);

    let diff_reason = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--json",
            "shard",
            "force-end",
            "--plan",
            subset_path.to_str().expect("utf8"),
            "--accept-loss",
            "--reason",
            "different reason causes nonce conflict",
        ],
        None,
    )
    .await;
    assert_eq!(diff_reason.status.code(), Some(1));
    let rep_conf: serde_json::Value =
        serde_json::from_slice(&diff_reason.stdout).expect("rep_conf");
    assert_eq!(rep_conf["failed"], 2);

    handle.shutdown();
    task.await.expect("stopped");
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn cli_shard_force_end_against_real_node() {
    use std::io::{BufRead, BufReader};

    use autobus_nats::{NodeListResponse, ShardForceEndResponse, ShardInfoResponse};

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

    let port = free_port();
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

    // Start 1: publish 5 records into shard 0 epoch 1 across 3 blocks
    // (msg-1 alone, msg-2 and msg-3 together, msg-4 and msg-5 together),
    // then stop cleanly.
    let node1 = spawn_real_node(&data);
    let info1 = wait_shard_info(url.clone(), admin_key.to_owned()).await;
    let gen_str = info1.epochs[0].generation.clone();
    let seq1 = info1.epochs[0].sequencer.clone();
    for i in 1..=5 {
        if i == 2 || i == 4 {
            tokio::time::sleep(Duration::from_millis(1_300)).await;
        }
        let pub_out = run_cli(
            &[
                "--server",
                &url,
                "--key",
                admin_key,
                "pub",
                "orders",
                &format!("msg-{i}"),
            ],
            None,
        )
        .await;
        assert_eq!(
            pub_out.status.code(),
            Some(0),
            "pub {i} stderr={}",
            String::from_utf8_lossy(&pub_out.stderr)
        );
    }
    node1.stop_gracefully();

    // Start 2: epoch 1 seals cleanly to Recovered (version 0, end 5, stopped=false).
    let node2 = spawn_real_node(&data);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    let info2 = loop {
        let info = wait_shard_info(url.clone(), admin_key.to_owned()).await;
        if info.epochs.len() >= 2 && info.epochs[0].phase == "recovered" {
            break info;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "epoch 1 did not reach recovered after restart"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(info2.epochs[0].decision.as_ref().expect("decision").end, 5);
    assert_eq!(
        info2.epochs[0].decision.as_ref().expect("decision").version,
        0
    );

    let nl_out = run_cli(
        &[
            "--server", &url, "--key", admin_key, "--json", "node", "list",
        ],
        None,
    )
    .await;
    assert_eq!(nl_out.status.code(), Some(0));
    let nl: NodeListResponse = serde_json::from_slice(&nl_out.stdout).expect("node list json");
    let boot2 = nl.nodes[0].boot_slot.expect("boot 2");
    let gone_boot2 = format!("{gen_str}:1:{boot2}");

    // 1. Fenced form against a recovered epoch is refused (WrongState -> exit 1).
    let fenced_wrong = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--gone",
            &gone_boot2,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(fenced_wrong.status.code(), Some(1));

    // 2. While node 1 still holds 2:3 intact on disk (even before confirm-stop),
    //    who_has runs on preview and refuses giving up 2:3 as still_held.
    let intact_refused = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "2:3",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(intact_refused.status.code(), Some(1));
    let ir_real = String::from_utf8_lossy(&intact_refused.stderr);
    assert!(
        ir_real.contains("node 1 still has all of 2:3"),
        "stderr={ir_real}"
    );
    assert!(
        ir_real.contains(&format!("node 1 ({gone_boot2}, up): has all")),
        "stderr={ir_real}"
    );

    // 3. Using stale epoch boot seq1 instead of current last boot gone_boot2 -> StaleIncarnation.
    let stale_boot = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "2:3",
            "--gone",
            &seq1,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(stale_boot.status.code(), Some(1));

    // 4. Damage records 2 and 3 in node 1's partition data file while the old
    //    sequencer stop is NOT yet on record:
    //    - range 1:3 is refused as still_held naming 1:1 held and 2:3 unheld;
    //    - preview without --gone for 2:3 still succeeds with exit 2, shows
    //      end 5, gone, holders, AND the confirm-stop note/command before
    //      ending with --gone + --confirm-force-end;
    //    - applying 2:3 before confirm-stop is refused (exit 1) naming why,
    //      what to make sure of, and the exact confirm-stop command (not "has loss").
    let corrupt_needle = |needle: &[u8]| {
        use std::io::{Read, Seek, SeekFrom};
        let mut hits = 0usize;
        for entry in fs::read_dir(data.join("log")).expect("read log dir") {
            let path = entry.expect("dir entry").path();
            if path.extension().and_then(|e| e.to_str()) != Some("data") {
                continue;
            }
            let mut file = fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&path)
                .expect("open data file");
            let mut buf = Vec::new();
            file.read_to_end(&mut buf).expect("read data file");
            let mut pos = 0usize;
            while let Some(rel) = buf[pos..].windows(needle.len()).position(|w| w == needle) {
                let at = pos + rel;
                file.seek(SeekFrom::Start(at as u64)).expect("seek");
                file.write_all(b"#").expect("corrupt byte");
                hits += 1;
                pos = at + needle.len();
            }
            if hits > 0 {
                file.sync_all().expect("sync data file");
            }
        }
        assert!(hits > 0, "did not find {needle:?} in log data files");
    };
    corrupt_needle(b"msg-2");
    corrupt_needle(b"msg-3");

    let partial_refused = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "1:3",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(partial_refused.status.code(), Some(1));
    let pr_err = String::from_utf8_lossy(&partial_refused.stderr);
    assert!(pr_err.contains("node 1 still has 1:1"), "stderr={pr_err}");
    assert!(pr_err.contains("2:3"), "stderr={pr_err}");

    let expected_token = format!("shard-0/{gen_str}/e1:recovered:v0:range=2:3:gone=1:{boot2}=up");
    let expected_stop_cmd = format!(
        "autobus shard confirm-stop 0 --generation {gen_str} --epoch 1 --sequencer {seq1} --confirm-fenced --reason \"...\""
    );
    let preview_no_gone = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "2:3",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(preview_no_gone.status.code(), Some(2));
    let png_err = String::from_utf8_lossy(&preview_no_gone.stderr);
    assert!(png_err.contains("end: 5"), "stderr={png_err}");
    assert!(
        png_err.contains(&format!("gone: [{gone_boot2}]")),
        "stderr={png_err}"
    );
    assert!(
        png_err.contains(&format!("node 1 ({gone_boot2}, up): has nothing")),
        "stderr={png_err}"
    );
    assert!(
        !png_err.contains("has loss")
            && png_err.contains("could still acknowledge records")
            && png_err.contains("no longer runs"),
        "stderr={png_err}"
    );
    let stop_pos = png_err
        .find(&expected_stop_cmd)
        .expect("confirm-stop command in unstopped preview");
    let tok_pos = png_err
        .find(&format!(
            "--gone {gone_boot2} --confirm-force-end {expected_token}"
        ))
        .expect("--gone and --confirm-force-end in preview");
    assert!(stop_pos < tok_pos, "stderr={png_err}");

    let apply_unstopped = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "2:3",
            "--gone",
            &gone_boot2,
            "--accept-loss",
            "--confirm-force-end",
            &expected_token,
        ],
        None,
    )
    .await;
    assert_eq!(apply_unstopped.status.code(), Some(1));
    let au_err = String::from_utf8_lossy(&apply_unstopped.stderr);
    assert!(
        !au_err.contains("has loss")
            && au_err.contains("could still acknowledge records")
            && au_err.contains("no longer runs")
            && au_err.contains(&expected_stop_cmd),
        "stderr={au_err}"
    );

    // 5. Record sequencer stop on the real node; preview with --gone now omits
    //    the confirm-stop note and prints end 5 and exact token.
    let stop_ok = run_cli(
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
            "old process stopped",
        ],
        None,
    )
    .await;
    assert_eq!(stop_ok.status.code(), Some(0));

    let review = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "2:3",
            "--gone",
            &gone_boot2,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(review.status.code(), Some(2));
    let rev_err = String::from_utf8_lossy(&review.stderr);
    assert!(rev_err.contains("end: 5"), "stderr={rev_err}");
    assert!(
        rev_err.contains(&format!("node 1 ({gone_boot2}, up): has nothing")),
        "stderr={rev_err}"
    );
    assert!(!rev_err.contains("confirm-stop"), "stderr={rev_err}");
    assert!(rev_err.contains(&expected_token), "stderr={rev_err}");

    // 6. Apply with exact confirmation token and omitted --reason against real registry.
    let apply = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "--json",
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "2:3",
            "--gone",
            &gone_boot2,
            "--accept-loss",
            "--confirm-force-end",
            &expected_token,
        ],
        None,
    )
    .await;
    assert_eq!(
        apply.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&apply.stderr)
    );
    let resp: ShardForceEndResponse =
        serde_json::from_slice(&apply.stdout).expect("real force-end json");
    assert_eq!(resp.phase, "recovered");
    assert_eq!(resp.decision_version, Some(1));
    assert_eq!(resp.losses.len(), 1);
    assert_eq!((resp.losses[0].first, resp.losses[0].last), (2, Some(3)));

    // 7. Verify SHARD.INFO reflects version 1, loss 2:3, ForcedLoss with empty reason omitted.
    let after = wait_shard_info(url.clone(), admin_key.to_owned()).await;
    let dec = after.epochs[0].decision.as_ref().expect("decision");
    assert_eq!(dec.version, 1);
    assert_eq!(dec.losses.len(), 1);
    assert_eq!((dec.losses[0].first, dec.losses[0].last), (2, Some(3)));
    assert_eq!(after.epochs[0].forced_losses.len(), 1);
    assert_eq!(
        after.epochs[0].forced_losses[0].gone,
        vec![gone_boot2.clone()]
    );
    assert_eq!(after.epochs[0].forced_losses[0].reason, None);
    assert!(after.epochs[0].forced_losses[0].operator_key.is_some());

    // 8. Stale decision version 0 -> WrongState (exit 1); overlapping range 3:4 -> exit 2 (400).
    let stale_v = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "4:4",
            "--gone",
            &gone_boot2,
            "--accept-loss",
            "--confirm-force-end",
            &format!("shard-0/{gen_str}/e1:recovered:v0:range=4:4:gone=1:{boot2}=up"),
        ],
        None,
    )
    .await;
    assert_eq!(stale_v.status.code(), Some(1));

    let overlap = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin_key,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "1",
            "--loss-range",
            "3:4",
            "--gone",
            &gone_boot2,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(overlap.status.code(), Some(2));

    node2.stop_gracefully();
}

#[tokio::test]
async fn read_discards_failed_batches_keeps_cursor_file_untouched_and_replays_from_saved_input() {
    use std::sync::Mutex;

    use autobus_core::ingress::ReadStart;
    use autobus_nats::headers::{encode_eob_headers, parse_wire_headers};
    use autobus_nats::proto::{
        ServerOp, ServerParser, encode_err, encode_hmsg, encode_info, encode_msg, encode_ok,
        encode_ping, encode_pong,
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    #[derive(Clone, Copy, Debug)]
    enum BatchFault {
        DropRecordOffset(u64),
        DropGap,
        DropEobAndClose,
        BadEobCount(usize),
    }

    async fn read_ws_frame(
        stream: &mut tokio::net::tcp::OwnedReadHalf,
        buf: &mut Vec<u8>,
    ) -> Option<(u8, Vec<u8>)> {
        loop {
            if buf.len() >= 2 {
                let b0 = buf[0];
                let b1 = buf[1];
                let masked = (b1 & 0x80) != 0;
                let len7 = (b1 & 0x7f) as usize;
                let (header_len, payload_len) = if len7 < 126 {
                    (2, len7)
                } else if len7 == 126 {
                    if buf.len() < 4 {
                        let mut tmp = [0u8; 4096];
                        let n = stream.read(&mut tmp).await.ok()?;
                        if n == 0 {
                            return None;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        continue;
                    }
                    (4, u16::from_be_bytes([buf[2], buf[3]]) as usize)
                } else {
                    if buf.len() < 10 {
                        let mut tmp = [0u8; 4096];
                        let n = stream.read(&mut tmp).await.ok()?;
                        if n == 0 {
                            return None;
                        }
                        buf.extend_from_slice(&tmp[..n]);
                        continue;
                    }
                    let raw = u64::from_be_bytes(buf[2..10].try_into().expect("8 bytes"));
                    (10, usize::try_from(raw).ok()?)
                };
                let mask_len = if masked { 4 } else { 0 };
                let total = header_len + mask_len + payload_len;
                if buf.len() >= total {
                    let mut payload = buf[header_len + mask_len..total].to_vec();
                    if masked {
                        let mask = &buf[header_len..header_len + 4];
                        for (i, byte) in payload.iter_mut().enumerate() {
                            *byte ^= mask[i % 4];
                        }
                    }
                    buf.drain(..total);
                    return Some((b0, payload));
                }
            }
            let mut tmp = [0u8; 4096];
            let n = stream.read(&mut tmp).await.ok()?;
            if n == 0 {
                return None;
            }
            buf.extend_from_slice(&tmp[..n]);
        }
    }

    async fn write_unmasked_ws_frame(
        stream: &mut tokio::net::tcp::OwnedWriteHalf,
        b0: u8,
        payload: &[u8],
    ) -> std::io::Result<()> {
        let mut header = Vec::with_capacity(10);
        header.push(b0);
        if payload.len() < 126 {
            header.push(payload.len() as u8);
        } else if payload.len() <= u16::MAX as usize {
            header.push(126);
            header.extend_from_slice(&(payload.len() as u16).to_be_bytes());
        } else {
            header.push(127);
            header.extend_from_slice(&(payload.len() as u64).to_be_bytes());
        }
        stream.write_all(&header).await?;
        stream.write_all(payload).await?;
        stream.flush().await
    }

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x50; 16]);
    let gen_id: GenerationId = "50505050505050505050505050505050".parse().expect("g");
    let backend = StubBackend::new(cluster, gen_id);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let key_path = write_seed_file(dir.path(), "k.nk", &seed);
    let key = key_path.to_str().expect("utf8");

    let q_records = QueueName::new("orders").expect("q");
    let q_with_gap = QueueName::new("gappy").expect("q");
    for off in [10u64, 11, 25, 49] {
        backend.push_record_explicit(
            q_records.clone(),
            Position::new(gen_id, Epoch::FIRST, Offset::new(off).expect("o")).expect("p"),
            1_700_000_000_000 + off,
            None,
            Bytes::new(),
            Bytes::from(format!("rec-{off}")),
        );
    }
    backend.push_record_explicit(
        q_with_gap.clone(),
        Position::new(gen_id, Epoch::FIRST, Offset::new(10).expect("o")).expect("p"),
        1_700_000_001_010,
        None,
        Bytes::new(),
        Bytes::from_static(b"gap-seed"),
    );
    backend.push_record_explicit(
        q_with_gap.clone(),
        Position::new(gen_id, Epoch::FIRST, Offset::new(11).expect("o")).expect("p"),
        1_700_000_001_011,
        None,
        Bytes::new(),
        Bytes::from_static(b"before-gap"),
    );
    backend.push_gap(
        Some(q_with_gap.clone()),
        Gap {
            kind: GapKind::Loss,
            next_after: Cursor::At {
                generation: gen_id,
                epoch: Epoch::FIRST,
                offset: Offset::new(30).expect("o"),
            },
            reason: None,
        },
    );
    backend.push_record_explicit(
        q_with_gap,
        Position::new(gen_id, Epoch::FIRST, Offset::new(49).expect("o")).expect("p"),
        1_700_000_001_049,
        None,
        Bytes::new(),
        Bytes::from_static(b"after-gap"),
    );

    #[derive(Clone, Copy, Debug)]
    enum FaultMode {
        None,
        Always(BatchFault),
        Once(BatchFault),
    }

    let (backend_addr, handle, server_task) = spawn_server(Arc::clone(&backend)).await;
    let proxy_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let proxy_addr = proxy_listener.local_addr().expect("proxy addr");
    let fault_mode: Arc<Mutex<FaultMode>> = Arc::new(Mutex::new(FaultMode::None));
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let gen_str = gen_id.to_string();

    let proxy_faults = Arc::clone(&fault_mode);
    let proxy_gen = gen_str.clone();
    let proxy_task = tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                _ = &mut stop_rx => break,
                res = proxy_listener.accept() => match res {
                    Ok(pair) => pair,
                    Err(_) => break,
                },
            };
            let (client_sock, _) = accepted;
            let faults_conn = Arc::clone(&proxy_faults);
            let gen_conn = proxy_gen.clone();
            tokio::spawn(async move {
                let Ok(server_sock) = TcpStream::connect(backend_addr).await else {
                    return;
                };
                let (mut client_rx, mut client_tx) = client_sock.into_split();
                let (mut server_rx, mut server_tx) = server_sock.into_split();

                let c2s = tokio::spawn(async move {
                    let _ = tokio::io::copy(&mut client_rx, &mut server_tx).await;
                });

                // Forward HTTP 101 response header untouched.
                let mut buf = Vec::new();
                let header_end = loop {
                    if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break pos + 4;
                    }
                    let mut tmp = [0u8; 1024];
                    let Ok(n) = server_rx.read(&mut tmp).await else {
                        c2s.abort();
                        return;
                    };
                    if n == 0 {
                        c2s.abort();
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                };
                if client_tx.write_all(&buf[..header_end]).await.is_err() {
                    c2s.abort();
                    return;
                }
                let is_101 = buf[..header_end].starts_with(b"HTTP/1.1 101");
                buf.drain(..header_end);
                if !is_101 {
                    let _ = client_tx.write_all(&buf).await;
                    let _ = tokio::io::copy(&mut server_rx, &mut client_tx).await;
                    c2s.abort();
                    return;
                }

                let mut active_fault: Option<BatchFault> = None;
                let mut parser = ServerParser::new(64 * 1024, 1 << 20);
                'frames: while let Some((b0, payload)) =
                    read_ws_frame(&mut server_rx, &mut buf).await
                {
                    let opcode = b0 & 0x0f;
                    if opcode != 0x2 {
                        if write_unmasked_ws_frame(&mut client_tx, b0, &payload)
                            .await
                            .is_err()
                        {
                            break;
                        }
                        continue;
                    }

                    parser.feed(&payload);
                    let mut out = Vec::new();
                    let mut close_after_flush = false;
                    while let Ok(Some(op)) = parser.next_op() {
                        match op {
                            ServerOp::Info(info) => out.extend_from_slice(&encode_info(&info)),
                            ServerOp::Ping => out.extend_from_slice(&encode_ping()),
                            ServerOp::Pong => out.extend_from_slice(&encode_pong()),
                            ServerOp::Ok => out.extend_from_slice(&encode_ok()),
                            ServerOp::Err(msg) => out.extend_from_slice(&encode_err(&msg)),
                            ServerOp::Msg {
                                subject,
                                sid,
                                reply,
                                payload,
                            } => out.extend_from_slice(&encode_msg(
                                &subject,
                                &sid,
                                reply.as_deref(),
                                &payload,
                            )),
                            ServerOp::Hmsg {
                                subject,
                                sid,
                                reply,
                                headers,
                                payload,
                            } => {
                                if active_fault.is_none() {
                                    let mut mode = faults_conn.lock().expect("faults lock");
                                    active_fault = match *mode {
                                        FaultMode::None => None,
                                        FaultMode::Always(f) => Some(f),
                                        FaultMode::Once(f) => {
                                            *mode = FaultMode::None;
                                            Some(f)
                                        }
                                    };
                                }
                                let is_eob = headers
                                    .windows(b"NATS/1.0 204 EOB".len())
                                    .any(|w| w == b"NATS/1.0 204 EOB");
                                match active_fault {
                                    Some(BatchFault::DropRecordOffset(off)) => {
                                        let needle =
                                            format!("Autobus-Cursor: {gen_conn}:1:{off}\r\n");
                                        if headers
                                            .windows(needle.len())
                                            .any(|w| w == needle.as_bytes())
                                        {
                                            continue;
                                        }
                                    }
                                    Some(BatchFault::DropGap)
                                        if headers
                                            .windows(b"Autobus-Gap:".len())
                                            .any(|w| w == b"Autobus-Gap:") =>
                                    {
                                        continue;
                                    }
                                    Some(BatchFault::DropEobAndClose) if is_eob => {
                                        close_after_flush = true;
                                        active_fault = None;
                                        break;
                                    }
                                    Some(BatchFault::BadEobCount(wrong_count)) if is_eob => {
                                        let parsed =
                                            parse_wire_headers(&headers).expect("eob hdrs");
                                        let next_after: Cursor = parsed
                                            .get("Autobus-Next-After")
                                            .expect("next_after")
                                            .parse()
                                            .expect("cursor");
                                        let bad_hdrs = encode_eob_headers(next_after, wrong_count);
                                        out.extend_from_slice(&encode_hmsg(
                                            &subject,
                                            &sid,
                                            reply.as_deref(),
                                            &bad_hdrs,
                                            b"",
                                        ));
                                        active_fault = None;
                                        continue;
                                    }
                                    _ => {}
                                }
                                out.extend_from_slice(&encode_hmsg(
                                    &subject,
                                    &sid,
                                    reply.as_deref(),
                                    &headers,
                                    &payload,
                                ));
                                if is_eob {
                                    active_fault = None;
                                }
                            }
                        }
                    }
                    if !out.is_empty()
                        && write_unmasked_ws_frame(&mut client_tx, 0x82, &out)
                            .await
                            .is_err()
                    {
                        break 'frames;
                    }
                    if close_after_flush {
                        let _ = client_tx.shutdown().await;
                        break 'frames;
                    }
                }
                c2s.abort();
            });
        }
    });

    let proxy_url = format!("ws://{proxy_addr}");
    let seed_cursor = Cursor::At {
        generation: gen_id,
        epoch: Epoch::FIRST,
        offset: Offset::new(10).expect("10"),
    };
    let write_seed_cursor = |path: &Path, queue: &str| {
        let json = format!(
            "{{\"version\":1,\"cluster_id\":\"{cluster}\",\"queue\":\"{queue}\",\"cursor\":\"{seed_cursor}\"}}\n"
        );
        fs::write(path, json.as_bytes()).expect("write seed cursor");
        json
    };

    let cases: [(&str, BatchFault, &[&str], &str); 4] = [
        (
            "orders",
            BatchFault::DropRecordOffset(25),
            &["rec-11", "rec-25", "rec-49"],
            "49",
        ),
        (
            "gappy",
            BatchFault::DropGap,
            &["before-gap", "gap:loss", "after-gap"],
            "49",
        ),
        (
            "orders",
            BatchFault::DropEobAndClose,
            &["rec-11", "rec-25", "rec-49"],
            "49",
        ),
        (
            "orders",
            BatchFault::BadEobCount(9),
            &["rec-11", "rec-25", "rec-49"],
            "49",
        ),
    ];

    for (idx, (queue_name, fault, expected_items, final_off)) in cases.iter().enumerate() {
        let cursor_path = dir.path().join(format!("failed-batch-{idx}.cursor"));
        let cursor_str = cursor_path.to_str().expect("utf8");

        // Part A: persistent failure produces zero stdout, leaves cursor file
        // byte-for-byte untouched, exits 3, and never advances the read input.
        // Give connect + proxy hop + auth generous headroom (1500ms) so heavy
        // concurrent host load cannot expire before the first read attempt.
        let initial_file = write_seed_cursor(&cursor_path, queue_name);
        backend.clear_read_log();
        *fault_mode.lock().expect("faults lock") = FaultMode::Always(*fault);
        let failed = run_cli(
            &[
                "--server",
                &proxy_url,
                "--key",
                key,
                "--timeout",
                "1500ms",
                "read",
                queue_name,
                "--cursor-file",
                cursor_str,
                "--format",
                "jsonl",
            ],
            None,
        )
        .await;
        let failed_stderr = String::from_utf8_lossy(&failed.stderr);
        assert_eq!(
            failed.status.code(),
            Some(3),
            "case {fault:?} persistent failure must exit 3; stderr={failed_stderr}"
        );
        assert!(
            failed_stderr.contains("batch verification failed"),
            "case {fault:?} expected batch verification failure in stderr, got {failed_stderr:?}"
        );
        assert!(
            failed.stdout.is_empty(),
            "case {fault:?} must emit nothing on stdout, got {:?}",
            String::from_utf8_lossy(&failed.stdout)
        );
        assert_eq!(
            fs::read_to_string(&cursor_path).expect("read cursor"),
            initial_file,
            "case {fault:?} must leave cursor file untouched"
        );
        let failed_reads = backend.recorded_reads();
        assert!(
            !failed_reads.is_empty(),
            "case {fault:?} expected at least one read attempt; stderr={failed_stderr}"
        );
        for r in &failed_reads {
            assert_eq!(
                r.start,
                ReadStart::After(seed_cursor),
                "case {fault:?} must never advance input cursor on failed batch"
            );
        }

        // Part B: single failure on attempt 1 retries cleanly from the saved
        // input cursor and delivers every item once.
        backend.clear_read_log();
        *fault_mode.lock().expect("faults lock") = FaultMode::Once(*fault);
        let recovered = run_cli(
            &[
                "--server",
                &proxy_url,
                "--key",
                key,
                "--timeout",
                "5s",
                "read",
                queue_name,
                "--cursor-file",
                cursor_str,
                "--format",
                "jsonl",
            ],
            None,
        )
        .await;
        assert_eq!(
            recovered.status.code(),
            Some(0),
            "case {fault:?} retry must succeed; stderr={}",
            String::from_utf8_lossy(&recovered.stderr)
        );
        let reads = backend.recorded_reads();
        assert!(
            reads.len() >= 2,
            "case {fault:?} expected failed attempt + replay, got {} reads",
            reads.len()
        );
        assert_eq!(reads[0].start, ReadStart::After(seed_cursor));
        assert_eq!(
            reads[1].start,
            ReadStart::After(seed_cursor),
            "case {fault:?} replay must start from saved input cursor"
        );

        let lines: Vec<serde_json::Value> = std::str::from_utf8(&recovered.stdout)
            .expect("utf8")
            .lines()
            .map(|l| serde_json::from_str(l).expect("jsonl"))
            .collect();
        let actual: Vec<String> = lines
            .iter()
            .map(|v| match v["type"].as_str() {
                Some("record") => v["data"].as_str().expect("data").to_owned(),
                Some("gap") => format!("gap:{}", v["gap"].as_str().expect("gap")),
                other => panic!("unexpected jsonl item {other:?}"),
            })
            .collect();
        let expected: Vec<String> = expected_items.iter().map(|s| (*s).to_owned()).collect();
        assert_eq!(
            actual, expected,
            "case {fault:?} must deliver full batch in order"
        );

        let saved: serde_json::Value =
            serde_json::from_str(&fs::read_to_string(&cursor_path).expect("saved cursor"))
                .expect("json");
        assert_eq!(saved["cursor"], format!("{gen_str}:1:{final_off}"));
    }

    let _ = stop_tx.send(());
    proxy_task.await.expect("proxy stopped");
    handle.shutdown();
    server_task.await.expect("server stopped");
}

#[tokio::test]
async fn read_lossy_last_epoch_without_successor_replays_gap_cursor_then_delivers_successor() {
    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x48; 16]);
    let gen_id: GenerationId = "48484848484848484848484848484848".parse().expect("g");
    let backend = StubBackend::new(cluster, gen_id);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let key_path = write_seed_file(dir.path(), "k.nk", &seed);
    let key = key_path.to_str().expect("utf8");
    let cursor_path = dir.path().join("lossy.cursor");
    let cursor_str = cursor_path.to_str().expect("utf8");

    let q = QueueName::new("orders").expect("q");
    // Epoch 1 has one surviving record followed by a lost tail, and NO epoch 2 yet.
    backend.push_record_explicit(
        q.clone(),
        Position::new(gen_id, Epoch::FIRST, Offset::new(1).expect("1")).expect("p"),
        1_700_000_000_001,
        None,
        Bytes::new(),
        Bytes::from_static(b"ep1-rec1"),
    );
    let epoch_end = Cursor::EpochEnd {
        generation: gen_id,
        epoch: Epoch::FIRST,
    };
    backend.push_gap(
        None,
        Gap {
            kind: GapKind::Loss,
            next_after: epoch_end,
            reason: None,
        },
    );

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");
    let after_rec1 = format!("{gen_id}:1:1");
    let epoch_end_str = epoch_end.to_string();

    // 1. Reading after the last surviving record yields a gap at the end of an
    //    otherwise empty batch, advancing the cursor file to <gen>:1:end.
    let gap_only = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "orders",
            "--after",
            &after_rec1,
            "--cursor-file",
            cursor_str,
            "--format",
            "jsonl",
        ],
        None,
    )
    .await;
    assert_eq!(
        gap_only.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&gap_only.stderr)
    );
    let gap_lines: Vec<serde_json::Value> = std::str::from_utf8(&gap_only.stdout)
        .expect("utf8")
        .lines()
        .map(|l| serde_json::from_str(l).expect("jsonl"))
        .collect();
    assert_eq!(gap_lines.len(), 1);
    assert_eq!(gap_lines[0]["type"], "gap");
    assert_eq!(gap_lines[0]["gap"], "loss");
    assert_eq!(gap_lines[0]["next_after"], epoch_end_str);
    let saved1: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&cursor_path).expect("cursor")).expect("json");
    assert_eq!(saved1["cursor"], epoch_end_str);

    // 2. Reusing that gap cursor while still no successor exists remains valid,
    //    emits nothing (no duplicate gap), and keeps the cursor at <gen>:1:end.
    let replay_explicit = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "orders",
            "--after",
            &epoch_end_str,
            "--fail-on-gap",
            "--format",
            "jsonl",
        ],
        None,
    )
    .await;
    assert_eq!(
        replay_explicit.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&replay_explicit.stderr)
    );
    assert!(replay_explicit.stdout.is_empty());

    let replay_file = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "orders",
            "--cursor-file",
            cursor_str,
            "--fail-on-gap",
            "--format",
            "jsonl",
        ],
        None,
    )
    .await;
    assert_eq!(replay_file.status.code(), Some(0));
    assert!(replay_file.stdout.is_empty());
    let saved2: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&cursor_path).expect("cursor")).expect("json");
    assert_eq!(saved2["cursor"], epoch_end_str);

    // 3. A successor epoch appears and appends its first record; resuming from
    //    the saved <gen>:1:end cursor delivers that first following record.
    backend.push_record_explicit(
        q,
        Position::new(
            gen_id,
            Epoch::new(2).expect("e2"),
            Offset::new(1).expect("1"),
        )
        .expect("p"),
        1_700_000_000_100,
        None,
        Bytes::new(),
        Bytes::from_static(b"ep2-first"),
    );

    let after_successor = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "orders",
            "--cursor-file",
            cursor_str,
            "--fail-on-gap",
            "--format",
            "jsonl",
        ],
        None,
    )
    .await;
    assert_eq!(
        after_successor.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&after_successor.stderr)
    );
    let rec_lines: Vec<serde_json::Value> = std::str::from_utf8(&after_successor.stdout)
        .expect("utf8")
        .lines()
        .map(|l| serde_json::from_str(l).expect("jsonl"))
        .collect();
    assert_eq!(rec_lines.len(), 1);
    assert_eq!(rec_lines[0]["type"], "record");
    assert_eq!(rec_lines[0]["cursor"], format!("{gen_id}:2:1"));
    assert_eq!(rec_lines[0]["data"], "ep2-first");

    let saved3: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&cursor_path).expect("cursor")).expect("json");
    assert_eq!(saved3["cursor"], format!("{gen_id}:2:1"));

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn read_time_seek_past_tip_quiet_follow_no_spin_and_unresolved_boundary_cap() {
    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x49; 16]);
    let gen_id: GenerationId = "49494949494949494949494949494949".parse().expect("g");
    let backend = StubBackend::new(cluster, gen_id);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let key_path = write_seed_file(dir.path(), "k.nk", &seed);
    let key = key_path.to_str().expect("utf8");

    let q_target = QueueName::new("quiet").expect("q");
    let q_other = QueueName::new("noisy").expect("q");
    let boundary = Cursor::At {
        generation: gen_id,
        epoch: Epoch::FIRST,
        offset: Offset::new(2).expect("2"),
    };
    backend.push_record_explicit(
        q_target.clone(),
        Position::new(gen_id, Epoch::FIRST, Offset::new(1).expect("1")).expect("p"),
        1_700_000_000_000,
        None,
        Bytes::new(),
        Bytes::from_static(b"r1"),
    );
    backend.push_record_explicit(
        q_target.clone(),
        Position::new(gen_id, Epoch::FIRST, Offset::new(2).expect("2")).expect("p"),
        1_700_000_010_000,
        None,
        Bytes::new(),
        Bytes::from_static(b"r2"),
    );
    // Record in epoch 2 sits past the unresolved boundary of epoch 1.
    backend.push_record_explicit(
        q_target.clone(),
        Position::new(
            gen_id,
            Epoch::new(2).expect("e2"),
            Offset::new(1).expect("1"),
        )
        .expect("p"),
        1_700_000_020_000,
        None,
        Bytes::new(),
        Bytes::from_static(b"unreleased-ep2"),
    );
    backend.set_release_cap(Some(boundary));

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. --since past the released tip returns zero records and saves the
    //    resolved tip watermark (never crossing the unresolved boundary).
    let past_tip_cursor = dir.path().join("past-tip.cursor");
    let past_tip_str = past_tip_cursor.to_str().expect("utf8");
    backend.clear_read_log();
    let past_tip = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "quiet",
            "--since",
            "2099-01-01T00:00:00Z",
            "--cursor-file",
            past_tip_str,
        ],
        None,
    )
    .await;
    assert_held_back(&past_tip, boundary);
    assert!(past_tip.stdout.is_empty());
    let saved_tip: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&past_tip_cursor).expect("cursor")).expect("json");
    assert_eq!(saved_tip["cursor"], boundary.to_string());
    assert!(
        backend.recorded_reads().len() <= 2,
        "past-tip non-follow read must not spin (made {} reads)",
        backend.recorded_reads().len()
    );

    // 2. --since targeting the timestamp of the unreleased epoch-2 record still
    //    releases nothing beyond the unresolved boundary.
    let blocked_cursor = dir.path().join("blocked.cursor");
    let blocked_str = blocked_cursor.to_str().expect("utf8");
    let blocked_since = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "quiet",
            "--since",
            "2023-11-14T22:13:35Z",
            "--cursor-file",
            blocked_str,
        ],
        None,
    )
    .await;
    assert_held_back(&blocked_since, boundary);
    assert!(blocked_since.stdout.is_empty());
    let saved_blocked: serde_json::Value =
        serde_json::from_str(&fs::read_to_string(&blocked_cursor).expect("cursor")).expect("json");
    assert_eq!(saved_blocked["cursor"], boundary.to_string());

    // 3. Reading from oldest stops at the unresolved boundary, never releasing
    //    unreleased-ep2 until the boundary clears.
    let bounded_out = run_cli(&["--server", &url, "--key", key, "read", "quiet"], None).await;
    assert_held_back(&bounded_out, boundary);
    assert_eq!(String::from_utf8_lossy(&bounded_out.stdout), "r1\nr2\n");

    // 4. --follow on a quiet queue over a fixed 700ms window with --wait 200ms
    //    does not spin even while another queue gets traffic; once the
    //    unresolved boundary clears, the follow delivers the newly released
    //    record and stops cleanly at --limit 1.
    backend.clear_read_log();
    let backend_bg = Arc::clone(&backend);
    let quiet_window_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let quiet_window_reads_bg = Arc::clone(&quiet_window_reads);
    let releaser = tokio::spawn(async move {
        // Wait for the first follow poll to park, then keep the queue quiet for
        // 700ms (with unrelated traffic on another queue) before lifting the
        // unresolved boundary.
        backend_bg.wait_for_read_waiting().await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        backend_bg.push_record_explicit(
            q_other,
            Position::new(gen_id, Epoch::FIRST, Offset::new(3).expect("3")).expect("p"),
            1_700_000_015_000,
            None,
            Bytes::new(),
            Bytes::from_static(b"other-queue-noise"),
        );
        tokio::time::sleep(Duration::from_millis(450)).await;
        quiet_window_reads_bg.store(
            backend_bg.recorded_reads().len(),
            std::sync::atomic::Ordering::Release,
        );
        backend_bg.set_release_cap(None);
    });

    let follow_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            "quiet",
            "--after",
            &boundary.to_string(),
            "--follow",
            "--wait",
            "200ms",
            "--limit",
            "1",
        ],
        None,
    )
    .await;
    releaser.await.expect("releaser");
    assert_eq!(
        follow_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&follow_out.stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&follow_out.stdout),
        "unreleased-ep2"
    );
    let quiet_count = quiet_window_reads.load(std::sync::atomic::Ordering::Acquire);
    assert!(
        (1..=6).contains(&quiet_count),
        "quiet --follow with --wait 200ms over 700ms must not spin (made {quiet_count} reads)"
    );

    handle.shutdown();
    task.await.expect("stopped");
}

// A read that ended at `end`, and not because there is no more.
fn assert_held_back(out: &Output, end: Cursor) {
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(3), "stderr={stderr}");
    let is_told = stderr.contains("there can be more") && stderr.contains(&end.to_string());
    assert!(is_told, "stderr={stderr}");
}

#[tokio::test]
async fn read_ends_with_0_only_if_nothing_was_held_back() {
    let dir = tempdir().expect("tempdir");
    let gen_id = GenerationId([0x4a; 16]);
    let seed = NKeySeed::generate_user();
    let key_path = write_seed_file(dir.path(), "k.nk", &seed);
    let key = key_path.to_str().expect("utf8");
    let at = |epoch: u32, offset: u64| {
        let (epoch, offset) = (Epoch::new(epoch), Offset::new(offset));
        Position::new(gen_id, epoch.expect("epoch"), offset.expect("offset")).expect("position")
    };
    // Two records, and one more behind the end of the first epoch.
    let start = async || {
        let backend = StubBackend::new(ClusterId([0x4a; 16]), gen_id);
        // Whoever may read may also ask whether there is more.
        backend.grant_key(seed.client_key(), Permissions::READ);
        for (position, body) in [(at(1, 1), "r1"), (at(1, 2), "r2"), (at(2, 1), "r3")] {
            backend.push_record_explicit(
                QueueName::new("jobs").expect("a name"),
                position,
                1_700_000_000_000,
                None,
                Bytes::new(),
                Bytes::from_static(body.as_bytes()),
            );
        }
        let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
        (backend, format!("ws://{addr}"), handle, task)
    };
    let read = async |urls: &[&str], args: &[&str]| {
        let servers = urls.iter().flat_map(|url| ["--server", *url]);
        let line: Vec<&str> = servers
            .chain(["--key", key, "--timeout", "1s", "read", "jobs"])
            .chain(args.iter().copied())
            .collect();
        run_cli(&line, None).await
    };
    let (backend, url, handle, task) = start().await;
    let end = at(1, 2).cursor();

    // Nothing is held back.
    let out = read(&[&url], &[]).await;
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&out.stdout), "r1\nr2\nr3\n");
    assert!(out.stderr.is_empty());

    // The third one is, and stdout has the same as without a word about it.
    backend.set_release_cap(Some(end));
    let out = read(&[&url], &["--json"]).await;
    assert_held_back(&out, end);
    let lines = String::from_utf8_lossy(&out.stdout).lines().count();
    assert_eq!(lines, 2);
    let after = end.to_string();
    assert_held_back(&read(&[&url], &["--after", &after]).await, end);
    assert_held_back(&read(&[&url], &["--tail", "--wait", "10ms"]).await, end);
    // Whoever has all that was asked for need not know.
    for args in [&["--limit", "2"][..], &["--tail"]] {
        let out = read(&[&url], args).await;
        assert_eq!(out.status.code(), Some(0), "{args:?}");
        assert!(out.stderr.is_empty(), "{args:?}");
    }

    // It comes just after the read has ended in front of it.
    backend.clear_read_log();
    backend.begin_epochs_by_answer(1);
    let out = read(&[&url], &[]).await;
    assert_eq!(out.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&out.stdout), "r1\nr2\nr3\n");
    assert_eq!(backend.recorded_reads().len(), 4);

    // An epoch can also come and go between two looks and leave none open.
    // The first look asks for the cluster and then for the shard.
    let after = at(2, 1).cursor().to_string();
    for (answers, reads) in [(0, 2), (3, 3)] {
        backend.set_epoch(None, 2);
        backend.clear_read_log();
        backend.begin_epochs_by_answer(answers);
        let out = read(&[&url], &["--after", &after]).await;
        assert_eq!(out.status.code(), Some(0));
        assert_eq!(backend.recorded_reads().len(), reads);
    }

    // The command ends also if they never stop coming.
    backend.begin_epochs_by_answer(u32::MAX);
    let out = read(&[&url], &["--after", &after]).await;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(3), "stderr={stderr}");
    assert!(stderr.contains("again and again"), "stderr={stderr}");
    backend.begin_epochs_by_answer(0);
    backend.set_epoch(Epoch::new(2), 2);

    // Nobody says whether there is more.
    let batch = ReadBatch {
        items: Vec::new(),
        next_after: at(2, 1).cursor(),
    };
    backend.script_read(Ok(batch.clone()));
    backend.refuse_looks(true);
    let out = read(&[&url], &["--after", &at(2, 1).cursor().to_string()]).await;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(3), "stderr={stderr}");
    assert!(stderr.contains("cannot tell whether"), "stderr={stderr}");
    backend.refuse_looks(false);

    // The node goes away between the two looks, and the next one can lag
    // behind it. So what that one has counts only once it was looked at.
    let (other, other_url, other_handle, other_task) = start().await;
    other.set_epoch(Epoch::new(2), 2);
    backend.clear_read_log();
    backend.script_read(Ok(batch));
    for _ in 0..2 {
        backend.script_read(Err(ReadError::Unavailable));
    }
    let after = at(2, 1).cursor().to_string();
    let out = read(&[&url, &other_url], &["--after", &after]).await;
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(0), "stderr={stderr}");
    assert_eq!(backend.recorded_reads().len(), 3);
    assert_eq!(other.recorded_reads().len(), 2);

    for (handle, task) in [(handle, task), (other_handle, other_task)] {
        handle.shutdown();
        task.await.expect("stopped");
    }
}

#[tokio::test]
async fn publish_only_key_uses_scoped_pub_info_rejects_stale_conditions_and_exits_5_on_uncertain_retry()
 {
    use autobus_nats::envelope::{ERR_CODE_DEDUP_WINDOW_TOO_SHORT, ERR_CODE_GENERATION_CHANGED};
    use autobus_nats::{Client, ClientConfig, ClientError, ClientPublish};

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x43; 16]);
    let gen1: GenerationId = "43434343434343434343434343434343".parse().expect("g1");
    let gen2: GenerationId = "94949494949494949494949494949494".parse().expect("g2");
    let backend = StubBackend::new(cluster, gen1);
    backend.set_dedup_window_ms(60_000);

    // Grant ONLY Permissions::PUBLISH (no READ, no ADMIN).
    let pub_only_seed = NKeySeed::generate_user();
    backend.grant_key(pub_only_seed.client_key(), Permissions::PUBLISH);
    let pub_key_path = write_seed_file(dir.path(), "pub-only.nk", &pub_only_seed);
    let pub_key = pub_key_path.to_str().expect("utf8");

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");
    let q = QueueName::new("orders").expect("q");

    // 1. Scoped $AB.API.PUB.INFO.<queue> succeeds with PUBLISH-only key and
    //    exposes only the 8 queue-scoped metadata fields; read/admin commands
    //    are refused with exit 4.
    let client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: pub_only_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("pub-only connect");
    let pub_info = client.publish_info(&q).await.expect("scoped pub info");
    assert_eq!(pub_info.generation, gen1.to_string());
    assert_eq!(pub_info.dedup_window_ms, 60_000);
    assert!(pub_info.ready && pub_info.id_ready);
    let info_json = serde_json::to_value(&pub_info).expect("json");
    let obj = info_json.as_object().expect("object");
    assert_eq!(obj.len(), 8, "PUB.INFO must expose only scoped fields");
    for forbidden in ["nodes", "voters", "keys", "tokens", "settings", "shards"] {
        assert!(!obj.contains_key(forbidden), "leaked {forbidden}");
    }

    for denied_args in [
        vec!["info"],
        vec!["read", "orders"],
        vec!["node", "list"],
        vec!["shard", "list"],
        vec!["shard", "info", "0"],
    ] {
        let mut argv = vec!["--server", &url, "--key", pub_key];
        argv.extend(denied_args);
        let out = run_cli(&argv, None).await;
        assert_eq!(
            out.status.code(),
            Some(4),
            "PUBLISH-only key must be denied for {argv:?}"
        );
    }

    // 2. Wire condition checks with PUBLISH-only key: stale generation -> 409
    //    (40001, generation_changed, non-retryable); dedup window too short ->
    //    409 (40002, dedup_window_too_short, non-retryable).
    let stale_gen_err = client
        .publish(&ClientPublish {
            queue: q.clone(),
            msg_id: Some("stale-gen".into()),
            expected_generation: Some(gen2),
            min_dedup_ms: Some(60_000),
            headers: Vec::new(),
            payload: Bytes::from_static(b"nope"),
        })
        .await
        .expect_err("stale generation must fail");
    assert!(matches!(
        stale_gen_err,
        ClientError::Server(ref env)
            if env.error.code == 409
                && env.error.err_code == ERR_CODE_GENERATION_CHANGED
                && env.error.reason == "generation_changed"
                && !env.error.retryable
    ));

    let short_dedup_err = client
        .publish(&ClientPublish {
            queue: q.clone(),
            msg_id: Some("short-dedup".into()),
            expected_generation: Some(gen1),
            min_dedup_ms: Some(120_000),
            headers: Vec::new(),
            payload: Bytes::from_static(b"nope"),
        })
        .await
        .expect_err("short dedup window must fail");
    assert!(matches!(
        short_dedup_err,
        ClientError::Server(ref env)
            if env.error.code == 409
                && env.error.err_code == ERR_CODE_DEDUP_WINDOW_TOO_SHORT
                && env.error.reason == "dedup_window_too_short"
                && !env.error.retryable
    ));
    client.close().await;
    assert_eq!(backend.record_count("orders"), 0);

    // 3. CLI with PUBLISH-only key: normal publish succeeds using PUB.INFO.
    let pub_ok = run_cli(
        &[
            "--server",
            &url,
            "--key",
            pub_key,
            "pub",
            "orders",
            "allowed-1",
            "--id",
            "po-1",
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
    assert_eq!(backend.record_count("orders"), 1);

    // 4. Fresh single-record publish whose generation changed between PUB.INFO
    //    and HPUB fails terminally with exit 1 (not ambiguous exit 5).
    backend.script_publish_info(Ok(autobus_core::ingress::PublishInfo {
        generation: gen1,
        shard: autobus_core::hash::shard_of(&q, 256),
        epoch: Some(Epoch::FIRST),
        dedup_window_ms: 60_000,
        ready: true,
        id_ready: true,
        max_payload: 1024 * 1024,
        admission_budget_ms: 100,
    }));
    backend.set_generation(gen2, false);
    let fresh_gen_fail = run_cli(
        &[
            "--server",
            &url,
            "--key",
            pub_key,
            "pub",
            "orders",
            "stale-gen-cli",
            "--id",
            "po-gen-fresh",
        ],
        None,
    )
    .await;
    assert_eq!(
        fresh_gen_fail.status.code(),
        Some(1),
        "fresh stale generation must exit 1; stderr={}",
        String::from_utf8_lossy(&fresh_gen_fail.stderr)
    );
    assert_eq!(backend.record_count("orders"), 1);

    // 5. Fresh single-record publish whose dedup window shrank between PUB.INFO
    //    and HPUB fails terminally with exit 1; streaming --lines refreshes
    //    PUB.INFO and succeeds with exit 0.
    backend.set_dedup_window_ms(30_000);
    backend.script_publish_info(Ok(autobus_core::ingress::PublishInfo {
        generation: gen2,
        shard: autobus_core::hash::shard_of(&q, 256),
        epoch: Some(Epoch::FIRST),
        dedup_window_ms: 60_000,
        ready: true,
        id_ready: true,
        max_payload: 1024 * 1024,
        admission_budget_ms: 100,
    }));
    let fresh_dedup_fail = run_cli(
        &[
            "--server",
            &url,
            "--key",
            pub_key,
            "pub",
            "orders",
            "short-dedup-cli",
            "--id",
            "po-dedup-fresh",
        ],
        None,
    )
    .await;
    assert_eq!(
        fresh_dedup_fail.status.code(),
        Some(1),
        "fresh short dedup window must exit 1; stderr={}",
        String::from_utf8_lossy(&fresh_dedup_fail.stderr)
    );
    assert_eq!(backend.record_count("orders"), 1);

    backend.script_publish_info(Ok(autobus_core::ingress::PublishInfo {
        generation: gen2,
        shard: autobus_core::hash::shard_of(&q, 256),
        epoch: Some(Epoch::FIRST),
        dedup_window_ms: 60_000,
        ready: true,
        id_ready: true,
        max_payload: 1024 * 1024,
        admission_budget_ms: 100,
    }));
    let stream_refresh = run_cli(
        &[
            "--server", &url, "--key", pub_key, "pub", "orders", "--lines",
        ],
        Some(b"refreshed-line\n"),
    )
    .await;
    assert_eq!(
        stream_refresh.status.code(),
        Some(0),
        "streaming --lines with PUBLISH-only key must refresh PUB.INFO; stderr={}",
        String::from_utf8_lossy(&stream_refresh.stderr)
    );
    assert_eq!(backend.record_count("orders"), 2);

    // 6. Uncertain retries with PUBLISH-only key: generation change or dedup
    //    window shrink after an uncertain send MUST exit 5 and report the ID.
    backend.script_publish(Err(PublishError::UnknownOutcome));
    backend.script_publish(Err(PublishError::GenerationChanged { active: gen1 }));
    let unc_gen = run_cli(
        &[
            "--server",
            &url,
            "--key",
            pub_key,
            "pub",
            "orders",
            "uncertain-gen",
            "--id",
            "po-unc-gen",
        ],
        None,
    )
    .await;
    assert_eq!(
        unc_gen.status.code(),
        Some(5),
        "stderr={}",
        String::from_utf8_lossy(&unc_gen.stderr)
    );
    assert!(String::from_utf8_lossy(&unc_gen.stderr).contains("po-unc-gen"));

    backend.script_publish(Err(PublishError::UnknownOutcome));
    backend.script_publish(Err(PublishError::DedupWindowTooShort {
        effective_ms: 10_000,
    }));
    let unc_dedup = run_cli(
        &[
            "--server",
            &url,
            "--key",
            pub_key,
            "pub",
            "orders",
            "uncertain-dedup",
            "--id",
            "po-unc-dedup",
        ],
        None,
    )
    .await;
    assert_eq!(
        unc_dedup.status.code(),
        Some(5),
        "stderr={}",
        String::from_utf8_lossy(&unc_dedup.stderr)
    );
    assert!(String::from_utf8_lossy(&unc_dedup.stderr).contains("po-unc-dedup"));

    handle.shutdown();
    task.await.expect("stopped");
}

fn build_cli_ops_view(
    cluster: ClusterId,
    gen_id: GenerationId,
) -> autobus_core::registry::RegistryView {
    use std::collections::BTreeMap;

    use autobus_core::id::{EpochKey, Incarnation, NodeId, ReplicaId, ShardId, Slot};
    use autobus_core::registry::{
        ClusterView, EpochView, NodeView, RegistryView, Settings, ShardView,
    };

    let inc = |node: u64, slot: u64| Incarnation {
        generation: gen_id,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };
    let off = |v: u64| Offset::new(v).expect("offset");

    let mut nodes = BTreeMap::new();
    // Nodes 1, 2, 3 are active voters (ALL roles); node 4 is active non-voter (ALL roles, full).
    for id in 1u64..=4 {
        nodes.insert(
            NodeId(id),
            NodeView {
                url: format!("wss://node-{id}.example:7422"),
                zone: Some(format!("az-{id}")),
                weight: 10,
                changed: Slot(10 + id),
                full: id == 4,
                boot: Some(Slot(5 + id)),
                ..plain_node(id)
            },
        );
    }

    let k0 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let s0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: Some(k0),
        epochs: vec![Arc::new(EpochView {
            created: Slot(20),
            last_transition_ms: 10_000,
            committed_prefix: off(10),
            durable: vec![off(10); 3],
            ..plain_epoch(k0, inc(1, 6), vec![inc(1, 6), inc(2, 7), inc(3, 8)])
        })],
        high_water: Some(Epoch::FIRST),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: Some(Slot(20)),
        write_cap: None,
        id_hold: None,
    });

    let k1 = EpochKey {
        generation: gen_id,
        shard: ShardId(1),
        epoch: Epoch::FIRST,
    };
    let s1 = Arc::new(ShardView {
        shard: ShardId(1),
        current: Some(k1),
        epochs: vec![Arc::new(EpochView {
            created: Slot(21),
            last_transition_ms: 10_000,
            committed_prefix: off(5),
            durable: vec![off(5); 3],
            ..plain_epoch(k1, inc(3, 8), vec![inc(1, 6), inc(2, 7), inc(3, 8)])
        })],
        high_water: Some(Epoch::FIRST),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: Some(Slot(21)),
        write_cap: None,
        id_hold: None,
    });

    RegistryView {
        applied: Slot(50),
        time_ms: 100_000,
        tick_seq: 10,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen_id],
            begins: vec![Slot(0)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 2,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(40),
            voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
            elected: Slot(30),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(BTreeMap::new()),
        tokens: Arc::new(BTreeMap::new()),
        shards: vec![s0, s1],
    }
}

#[tokio::test]
async fn ops_cli_commands_text_json_dry_run_concerns_force_listings_and_exit_codes() {
    use autobus_core::id::{NodeId, Roles, Slot};
    use autobus_core::ingress::AdminError;
    use autobus_core::registry::{Concern, Rejected};
    use autobus_nats::{
        ClusterCancelVotersResponse, ConfigSetResponse, NodeDemoteResponse, NodePromoteResponse,
        NodeUndrainResponse,
    };

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x71; 16]);
    let gen_id: GenerationId = "71717171717171717171717171717171".parse().expect("gen");
    let backend = StubBackend::new(cluster, gen_id);
    backend.set_registry_view(Some(Arc::new(build_cli_ops_view(cluster, gen_id))));

    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let pub_seed = NKeySeed::generate_user();
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    grant_in_view(&backend, read_seed.client_key(), Permissions::READ);
    grant_in_view(&backend, pub_seed.client_key(), Permissions::PUBLISH);

    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let read_path = write_seed_file(dir.path(), "read.nk", &read_seed);
    let pub_path = write_seed_file(dir.path(), "pub.nk", &pub_seed);
    let admin = admin_path.to_str().expect("utf8");
    let reader = read_path.to_str().expect("utf8");
    let publisher = pub_path.to_str().expect("utf8");

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. config get (text & --json) and permission checks (READ ok, PUBLISH exit 4).
    let cg_text = run_cli(&["--server", &url, "--key", reader, "config", "get"], None).await;
    assert_eq!(
        cg_text.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&cg_text.stderr)
    );
    let cg_stdout = String::from_utf8(cg_text.stdout).expect("utf8");
    assert!(
        cg_stdout.contains("configured_slot: 40\n"),
        "out={cg_stdout}"
    );
    assert!(cg_stdout.contains("retention: 3d\n"), "out={cg_stdout}");
    assert!(cg_stdout.contains("dedup-window: 2m\n"), "out={cg_stdout}");
    assert!(
        cg_stdout.contains("follow-interval: 200ms\n"),
        "out={cg_stdout}"
    );
    assert!(
        cg_stdout.contains("unrecovered-write-cap-bytes: 64MiB\n"),
        "out={cg_stdout}"
    );
    assert!(
        cg_stdout.contains("unrecovered-write-cap-age: 10m\n"),
        "out={cg_stdout}"
    );

    let cg_json = run_cli(
        &["--server", &url, "--key", reader, "--json", "config", "get"],
        None,
    )
    .await;
    assert_eq!(cg_json.status.code(), Some(0));
    let cg_val: serde_json::Value = serde_json::from_slice(&cg_json.stdout).expect("json");
    assert_eq!(cg_val["configured_slot"], 40);
    assert_eq!(cg_val["settings"]["replication"], 3);
    assert_eq!(cg_val["settings"]["follow_interval_ms"], 200);
    assert_eq!(cg_val["settings"].as_object().expect("obj").len(), 20);

    let cg_pub = run_cli(
        &["--server", &url, "--key", publisher, "config", "get"],
        None,
    )
    .await;
    assert_eq!(cg_pub.status.code(), Some(4));

    // 2. Exit 4 (permission denied) for READ and PUBLISH on mutating commands.
    //    (`cluster cancel-voters` with no pending change stops locally after INFO for
    //    READ keys; READ permission denial on cancel-voters is checked once a change
    //    is pending below.)
    for key in [reader, publisher] {
        for sub in [
            &["config", "set", "--trickle-rebalance-rate", "2"][..],
            &["node", "drain", "3"][..],
            &["node", "undrain", "3"][..],
            &["node", "block", "3"][..],
            &["node", "unblock", "3"][..],
            &["node", "remove", "4"][..],
            &["node", "promote", "4"][..],
            &["node", "demote", "3"][..],
        ] {
            let mut argv = vec!["--server", &url, "--key", key];
            argv.extend_from_slice(sub);
            let out = run_cli(&argv, None).await;
            assert_eq!(
                out.status.code(),
                Some(4),
                "cmd={sub:?} stderr={}",
                String::from_utf8_lossy(&out.stderr)
            );
        }
    }
    let pub_cancel = run_cli(
        &[
            "--server",
            &url,
            "--key",
            publisher,
            "cluster",
            "cancel-voters",
        ],
        None,
    )
    .await;
    assert_eq!(pub_cancel.status.code(), Some(4));

    // `cluster cancel-voters` with no pending voter change says so directly without
    // proposing anything to the registry.
    let no_change = run_cli(
        &["--server", &url, "--key", admin, "cluster", "cancel-voters"],
        None,
    )
    .await;
    assert_eq!(no_change.status.code(), Some(1));
    let nc_err = String::from_utf8_lossy(&no_change.stderr);
    assert!(
        nc_err.contains("no voter change is pending"),
        "stderr={nc_err}"
    );
    assert!(
        !nc_err.contains("changed by someone else"),
        "stderr={nc_err}"
    );
    assert!(backend.recorded_admin_commands().is_empty());

    // 3. Exit 2 (invalid CLI args, empty config set, bad dur/size, bad value at registry,
    //    duplicate promote, unknown --force on demote, unknown flags on unblock).
    for bad in [
        &["config", "set"][..],
        &["config", "set", "--retention", "not-a-dur"][..],
        &["config", "set", "--unrecovered-write-cap-bytes", "bogus"][..],
        &["config", "set", "--replication", "2"][..],
        &["node", "promote", "4", "4"][..],
        &["node", "demote", "3", "--force"][..],
        &["node", "unblock", "3", "--dry-run"][..],
        &["node", "unblock", "3", "--force"][..],
    ] {
        let mut argv = vec!["--server", &url, "--key", admin];
        argv.extend_from_slice(bad);
        let out = run_cli(&argv, None).await;
        assert_eq!(
            out.status.code(),
            Some(2),
            "cmd={bad:?} stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
    backend.clear_admin_commands();

    // 4. Single concern + multi-concern refusal on `node drain`, dry-run, force, listings,
    //    and `node undrain`.
    //    Node 4 is full, so draining node 3 leaves 2 < 3 storage nodes (TooFewStores).
    let drain_refused = run_cli(
        &["--server", &url, "--key", admin, "node", "drain", "3"],
        None,
    )
    .await;
    assert_eq!(drain_refused.status.code(), Some(1));
    let dr_err = String::from_utf8_lossy(&drain_refused.stderr);
    assert!(dr_err.contains("refused as unsafe"), "stderr={dr_err}");
    assert!(
        dr_err.contains("2") && dr_err.contains("3"),
        "stderr={dr_err}"
    );
    assert!(
        dr_err.contains("--force passes over this"),
        "stderr={dr_err}"
    );
    assert!(dr_err.contains("re-run with --force"), "stderr={dr_err}");

    // Multi-concern: take sequencer off nodes 1 & 2 -> TooFewStores + NoSequencer.
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        let nm = Arc::make_mut(&mut v.nodes);
        nm.get_mut(&NodeId(1)).expect("n1").roles = Roles::STORAGE;
        nm.get_mut(&NodeId(2)).expect("n2").roles = Roles::STORAGE;
        backend.set_registry_view(Some(Arc::new(v)));
    }
    let drain_multi = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "node",
            "drain",
            "3",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(drain_multi.status.code(), Some(1));
    let dm_err = String::from_utf8_lossy(&drain_multi.stderr);
    let concern_lines: Vec<&str> = dm_err.lines().filter(|l| l.starts_with("  - ")).collect();
    assert_eq!(concern_lines.len(), 2, "stderr={dm_err}");
    assert!(concern_lines[0].contains("--force passes over this"));
    assert!(concern_lines[1].contains("sequencer"));
    assert!(concern_lines[1].contains("--force passes over this"));
    assert!(dm_err.contains("re-run with --force"));
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        let nm = Arc::make_mut(&mut v.nodes);
        nm.get_mut(&NodeId(1)).expect("n1").roles = Roles::ALL;
        nm.get_mut(&NodeId(2)).expect("n2").roles = Roles::ALL;
        backend.set_registry_view(Some(Arc::new(v)));
    }
    backend.clear_admin_commands();
    backend.clear_rehearse_commands();

    // Mixed forceable + non-forceable refusal (scripted): marks each line accurately
    // and does NOT suggest re-running with --force.
    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![
            Concern::NoSequencer,
            Concern::NoMajority { left: 1, need: 2 },
        ],
    })));
    let mixed = run_cli(
        &["--server", &url, "--key", admin, "node", "drain", "3"],
        None,
    )
    .await;
    assert_eq!(mixed.status.code(), Some(1));
    let mixed_err = String::from_utf8_lossy(&mixed.stderr);
    assert!(
        mixed_err.contains("(--force passes over this)"),
        "stderr={mixed_err}"
    );
    assert!(
        mixed_err.contains("(cannot be overridden)"),
        "stderr={mixed_err}"
    );
    assert!(
        !mixed_err.contains("re-run with --force"),
        "stderr={mixed_err}"
    );
    backend.clear_admin_commands();

    // node drain --dry-run --force (text & --json): first line says nothing was changed,
    // proposes nothing.
    let drain_dry_text = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "node",
            "drain",
            "3",
            "--dry-run",
            "--force",
        ],
        None,
    )
    .await;
    assert_eq!(
        drain_dry_text.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&drain_dry_text.stderr)
    );
    let ddt = String::from_utf8(drain_dry_text.stdout).expect("utf8");
    assert_eq!(ddt.lines().next(), Some("dry run: nothing was changed"));
    assert!(backend.recorded_admin_commands().is_empty());

    let drain_dry_json = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "node",
            "drain",
            "3",
            "--dry-run",
            "--force",
        ],
        None,
    )
    .await;
    assert_eq!(drain_dry_json.status.code(), Some(0));
    let ddj: serde_json::Value = serde_json::from_slice(&drain_dry_json.stdout).expect("json");
    assert_eq!(ddj["dry_run"], true);
    assert_eq!(ddj["expect"], 13);
    assert!(ddj.get("changed_slot").is_none());
    assert!(backend.recorded_admin_commands().is_empty());

    // Real `node drain 3 --force` (text): prints 2 shards to leave and `autobus node list`.
    let drain_real = run_cli(
        &[
            "--server", &url, "--key", admin, "node", "drain", "3", "--force",
        ],
        None,
    )
    .await;
    assert_eq!(
        drain_real.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&drain_real.stderr)
    );
    let dr_out = String::from_utf8(drain_real.stdout).expect("utf8");
    assert!(
        dr_out.contains("2 shards still have to leave"),
        "out={dr_out}"
    );
    assert!(dr_out.contains("autobus node list"), "out={dr_out}");

    // Listings after drain: node list, info (no place), shard info (waiting for node vs slot).
    let nl_text = run_cli(&["--server", &url, "--key", reader, "node", "list"], None).await;
    assert_eq!(nl_text.status.code(), Some(0));
    let nl_out = String::from_utf8(nl_text.stdout).expect("utf8");
    assert!(
        nl_out.contains("URL\tFULL\tTO_LEAVE\tBINARY\tMAX_VERSION"),
        "out={nl_out}"
    );
    assert!(
        nl_out.contains("3\t3\tdraining\tyes\tyes")
            && nl_out.contains("node-3.example:7422\tno\t2\t-\t-\n"),
        "out={nl_out}"
    );
    assert!(
        nl_out.contains("4\t4\tactive\tyes\tno")
            && nl_out.contains("node-4.example:7422\tyes\t0\t-\t-\n"),
        "out={nl_out}"
    );

    let info_no_place = run_cli(&["--server", &url, "--key", reader, "info"], None).await;
    assert_eq!(info_no_place.status.code(), Some(0));
    let inp_out = String::from_utf8(info_no_place.stdout).expect("utf8");
    assert!(
        inp_out.contains("moves: waiting=2 running=0 stalled=0 (no place for new epochs)"),
        "out={inp_out}"
    );

    let si_node = run_cli(
        &["--server", &url, "--key", reader, "shard", "info", "0"],
        None,
    )
    .await;
    assert_eq!(si_node.status.code(), Some(0));
    let sin_out = String::from_utf8(si_node.stdout).expect("utf8");
    assert!(
        sin_out.contains("has_to_move: true (waiting for an eligible node)"),
        "out={sin_out}"
    );

    // Clear full flag on node 4 -> shard info flips to waiting for a free slot.
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut v.nodes)
            .get_mut(&NodeId(4))
            .expect("n4")
            .full = false;
        backend.set_registry_view(Some(Arc::new(v)));
    }
    let si_slot = run_cli(
        &["--server", &url, "--key", reader, "shard", "info", "0"],
        None,
    )
    .await;
    assert_eq!(si_slot.status.code(), Some(0));
    let sis_out = String::from_utf8(si_slot.stdout).expect("utf8");
    assert!(
        sis_out.contains("has_to_move: true (waiting for a free slot)"),
        "out={sis_out}"
    );

    // Idempotent `node drain 3 --json` on already-draining node returns JSON with shards_to_give_up.
    let drain_json = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "node", "drain", "3",
        ],
        None,
    )
    .await;
    assert_eq!(drain_json.status.code(), Some(0));
    let dj: serde_json::Value = serde_json::from_slice(&drain_json.stdout).expect("json");
    assert_eq!(dj["dry_run"], false);
    assert_eq!(dj["node"], 3);
    assert_eq!(dj["shards_to_give_up"], 2);

    // `node undrain 3` (--dry-run text, real --json, real text on active idempotent).
    backend.clear_admin_commands();
    let undrain_dry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "node",
            "undrain",
            "3",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(undrain_dry.status.code(), Some(0));
    assert_eq!(
        String::from_utf8(undrain_dry.stdout)
            .expect("utf8")
            .lines()
            .next(),
        Some("dry run: nothing was changed")
    );
    assert!(backend.recorded_admin_commands().is_empty());

    let undrain_json = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "node", "undrain", "3",
        ],
        None,
    )
    .await;
    assert_eq!(undrain_json.status.code(), Some(0));
    let uj: NodeUndrainResponse = serde_json::from_slice(&undrain_json.stdout).expect("json");
    assert!(!uj.dry_run);
    assert_eq!(uj.node, 3);
    assert!(uj.changed_slot.is_some());

    let undrain_text = run_cli(
        &["--server", &url, "--key", admin, "node", "undrain", "3"],
        None,
    )
    .await;
    assert_eq!(undrain_text.status.code(), Some(0));
    assert!(
        String::from_utf8(undrain_text.stdout)
            .expect("utf8")
            .contains("node 3 active")
    );

    // 5. Voters: `node promote --dry-run` (text & json), real promote, `cluster cancel-voters`
    //    (--dry-run text, real text & json, `info` shows cancelled=true), `node demote`
    //    (NoMajority refusal without `--force`, --dry-run, real text & json).
    backend.clear_admin_commands();
    let prom_dry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "node",
            "promote",
            "4",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(prom_dry.status.code(), Some(0));
    assert_eq!(
        String::from_utf8(prom_dry.stdout)
            .expect("utf8")
            .lines()
            .next(),
        Some("dry run: nothing was changed")
    );
    assert!(backend.recorded_admin_commands().is_empty());

    let prom_real = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "node", "promote", "4",
        ],
        None,
    )
    .await;
    assert_eq!(prom_real.status.code(), Some(0));
    let pr: NodePromoteResponse = serde_json::from_slice(&prom_real.stdout).expect("json");
    assert!(!pr.dry_run);
    assert_eq!(pr.expect, 30);
    assert_eq!(pr.voter_replicas, vec![1, 2, 3, 4]);

    // While a voter change is pending, a READ-only key gets exit 4 on cancel-voters.
    let reader_cancel = run_cli(
        &[
            "--server",
            &url,
            "--key",
            reader,
            "cluster",
            "cancel-voters",
        ],
        None,
    )
    .await;
    assert_eq!(reader_cancel.status.code(), Some(4));

    let cancel_dry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "cluster",
            "cancel-voters",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(cancel_dry.status.code(), Some(0));
    assert_eq!(
        String::from_utf8(cancel_dry.stdout)
            .expect("utf8")
            .lines()
            .next(),
        Some("dry run: nothing was changed")
    );

    let cancel_real = run_cli(
        &["--server", &url, "--key", admin, "cluster", "cancel-voters"],
        None,
    )
    .await;
    assert_eq!(cancel_real.status.code(), Some(0));
    assert!(
        String::from_utf8(cancel_real.stdout)
            .expect("utf8")
            .contains("cancelled")
    );

    let cancel_json = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "cluster",
            "cancel-voters",
        ],
        None,
    )
    .await;
    assert_eq!(cancel_json.status.code(), Some(0));
    let cj: ClusterCancelVotersResponse =
        serde_json::from_slice(&cancel_json.stdout).expect("json");
    assert!(!cj.dry_run);

    let info_cancelled = run_cli(&["--server", &url, "--key", reader, "info"], None).await;
    assert_eq!(info_cancelled.status.code(), Some(0));
    assert!(
        String::from_utf8(info_cancelled.stdout)
            .expect("utf8")
            .contains("cancelled=true")
    );

    // Clear pending change and mark voter 3 down -> demote 2 fails with NoMajority
    // and MUST NOT suggest `--force`.
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut v.cluster).change = None;
        Arc::make_mut(&mut v.nodes)
            .get_mut(&NodeId(3))
            .expect("n3")
            .up = false;
        backend.set_registry_view(Some(Arc::new(v)));
    }
    let demote_unsafe = run_cli(
        &["--server", &url, "--key", admin, "node", "demote", "2"],
        None,
    )
    .await;
    assert_eq!(demote_unsafe.status.code(), Some(1));
    let du_err = String::from_utf8_lossy(&demote_unsafe.stderr);
    assert!(
        du_err.contains("1") && du_err.contains("2"),
        "stderr={du_err}"
    );
    assert!(du_err.contains("cannot be overridden"), "stderr={du_err}");
    assert!(
        !du_err.contains("--force"),
        "non-forceable refusal must not suggest --force: {du_err}"
    );

    // Demote down voter 3 (--dry-run text, real --json, real text).
    backend.clear_admin_commands();
    let demote_dry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "node",
            "demote",
            "3",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(demote_dry.status.code(), Some(0));
    assert_eq!(
        String::from_utf8(demote_dry.stdout)
            .expect("utf8")
            .lines()
            .next(),
        Some("dry run: nothing was changed")
    );
    assert!(backend.recorded_admin_commands().is_empty());

    let demote_json = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "node", "demote", "3",
        ],
        None,
    )
    .await;
    assert_eq!(demote_json.status.code(), Some(0));
    let demj: NodeDemoteResponse = serde_json::from_slice(&demote_json.stdout).expect("json");
    assert!(!demj.dry_run);
    assert_eq!(demj.node, 3);
    assert_eq!(demj.expect, 30);
    assert_eq!(demj.voter_replicas, vec![1, 2]);

    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut v.cluster).change = None;
        backend.set_registry_view(Some(Arc::new(v)));
    }
    let demote_text = run_cli(
        &["--server", &url, "--key", admin, "node", "demote", "3"],
        None,
    )
    .await;
    assert_eq!(demote_text.status.code(), Some(0));
    assert!(
        String::from_utf8(demote_text.stdout)
            .expect("utf8")
            .contains("voter_replicas: 1,2")
    );

    // 6. `config set`: all 20 flags -> multi-concern refusal (Replication + ShorterRetention),
    //    --dry-run --force (first line nothing changed + follow_interval restart note),
    //    real --force (text + --json) verified via `config get`, and partial update without
    //    --follow-interval omitting restart note.
    let all_20_flags = [
        "--replication",
        "1",
        "--retention",
        "1h",
        "--dedup-window",
        "1m",
        "--liveness-interval",
        "1500ms",
        "--tick-interval",
        "1200ms",
        "--node-timeout",
        "8s",
        "--store-timeout",
        "4s",
        "--reseat-cooldown",
        "45s",
        "--follow-interval",
        "250ms",
        "--max-tick-delta",
        "30s",
        "--placement-holddown",
        "20s",
        "--trickle-rebalance-rate",
        "4",
        "--recovery-takeover-timeout",
        "25s",
        "--fresh-dial-interval",
        "90s",
        "--lag-reply-budget",
        "12s",
        "--seal-clean-wait",
        "750ms",
        "--max-planned-moves",
        "12",
        "--max-stalled-moves",
        "6",
        "--unrecovered-write-cap-bytes",
        "32MiB",
        "--unrecovered-write-cap-age",
        "5m",
    ];
    let mut cfg_unsafe_args = vec!["--server", &url, "--key", admin, "config", "set"];
    cfg_unsafe_args.extend_from_slice(&all_20_flags);
    let cfg_unsafe = run_cli(&cfg_unsafe_args, None).await;
    assert_eq!(cfg_unsafe.status.code(), Some(1));
    let cu_err = String::from_utf8_lossy(&cfg_unsafe.stderr);
    let cu_lines: Vec<&str> = cu_err.lines().filter(|l| l.starts_with("  - ")).collect();
    assert_eq!(cu_lines.len(), 2, "stderr={cu_err}");
    assert!(cu_err.contains("re-run with --force"), "stderr={cu_err}");

    backend.clear_admin_commands();
    let mut cfg_dry_args = vec![
        "--server",
        &url,
        "--key",
        admin,
        "config",
        "set",
        "--dry-run",
        "--force",
    ];
    cfg_dry_args.extend_from_slice(&all_20_flags);
    let cfg_dry = run_cli(&cfg_dry_args, None).await;
    assert_eq!(cfg_dry.status.code(), Some(0));
    let cd_out = String::from_utf8(cfg_dry.stdout).expect("utf8");
    assert_eq!(cd_out.lines().next(), Some("dry run: nothing was changed"));
    assert!(cd_out.contains("next start"), "out={cd_out}");
    assert!(backend.recorded_admin_commands().is_empty());

    let mut cfg_real_args = vec!["--server", &url, "--key", admin, "config", "set", "--force"];
    cfg_real_args.extend_from_slice(&all_20_flags);
    let cfg_real = run_cli(&cfg_real_args, None).await;
    assert_eq!(
        cfg_real.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&cfg_real.stderr)
    );
    let cr_out = String::from_utf8(cfg_real.stdout).expect("utf8");
    assert!(cr_out.contains("config updated"), "out={cr_out}");
    assert!(cr_out.contains("next start"), "out={cr_out}");

    let cg_after = run_cli(
        &["--server", &url, "--key", reader, "--json", "config", "get"],
        None,
    )
    .await;
    assert_eq!(cg_after.status.code(), Some(0));
    let ca: serde_json::Value = serde_json::from_slice(&cg_after.stdout).expect("json");
    assert_eq!(ca["settings"]["replication"], 1);
    assert_eq!(ca["settings"]["retention_ms"], 3_600_000);
    assert_eq!(ca["settings"]["dedup_window_ms"], 60_000);
    assert_eq!(ca["settings"]["liveness_interval_ms"], 1_500);
    assert_eq!(ca["settings"]["tick_interval_ms"], 1_200);
    assert_eq!(ca["settings"]["node_timeout_ms"], 8_000);
    assert_eq!(ca["settings"]["store_timeout_ms"], 4_000);
    assert_eq!(ca["settings"]["reseat_cooldown_ms"], 45_000);
    assert_eq!(ca["settings"]["follow_interval_ms"], 250);
    assert_eq!(ca["settings"]["max_tick_delta_ms"], 30_000);
    assert_eq!(ca["settings"]["placement_holddown_ms"], 20_000);
    assert_eq!(ca["settings"]["trickle_rebalance_rate"], 4);
    assert_eq!(ca["settings"]["recovery_takeover_timeout_ms"], 25_000);
    assert_eq!(ca["settings"]["fresh_dial_interval_ms"], 90_000);
    assert_eq!(ca["settings"]["lag_reply_budget_ms"], 12_000);
    assert_eq!(ca["settings"]["seal_clean_wait_ms"], 750);
    assert_eq!(ca["settings"]["max_planned_moves"], 12);
    assert_eq!(ca["settings"]["max_stalled_moves"], 6);
    assert_eq!(ca["settings"]["unrecovered_write_cap_bytes"], 32 << 20);
    assert_eq!(ca["settings"]["unrecovered_write_cap_age_ms"], 300_000);

    // Partial update (--json) without --follow-interval omits restart notice.
    let cfg_partial = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "config",
            "set",
            "--trickle-rebalance-rate",
            "9",
        ],
        None,
    )
    .await;
    assert_eq!(cfg_partial.status.code(), Some(0));
    let cp: ConfigSetResponse = serde_json::from_slice(&cfg_partial.stdout).expect("json");
    assert!(!cp.dry_run);
    assert!(!cp.restart_required);
    assert_eq!(cp.note, None);

    // 7. `409 changed` message says somebody else changed it in the meantime and to look again.
    backend.script_admin(Ok(Err(Rejected::Changed { current: Slot(99) })));
    let changed_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "config",
            "set",
            "--trickle-rebalance-rate",
            "5",
        ],
        None,
    )
    .await;
    assert_eq!(changed_out.status.code(), Some(1));
    let ch_err = String::from_utf8_lossy(&changed_out.stderr);
    assert!(
        ch_err.contains("changed by someone else"),
        "stderr={ch_err}"
    );
    assert!(ch_err.contains("99"), "stderr={ch_err}");
    assert!(ch_err.contains("inspect"), "stderr={ch_err}");

    // 8. Exit 3 (retryable cluster error) when NotReady persists past --timeout.
    for _ in 0..16 {
        backend.script_admin(Err(AdminError::NotReady));
    }
    let retry_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "1s",
            "node",
            "drain",
            "3",
        ],
        None,
    )
    .await;
    assert_eq!(retry_out.status.code(), Some(3));
    assert!(
        String::from_utf8_lossy(&retry_out.stderr).contains("not ready"),
        "stderr={}",
        String::from_utf8_lossy(&retry_out.stderr)
    );
    backend.clear_scripts();

    // Exit 1 on UnknownNode (404).
    let unknown_node = run_cli(
        &["--server", &url, "--key", admin, "node", "drain", "999"],
        None,
    )
    .await;
    assert_eq!(unknown_node.status.code(), Some(1));

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn ops_cli_lost_answer_retries_with_same_pinned_slot_for_every_command() {
    use autobus_core::id::{NodeId, Slot};
    use autobus_core::ingress::AdminError;
    use autobus_core::registry::Command as RegCommand;

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x72; 16]);
    let gen_id: GenerationId = "72727272727272727272727272727272".parse().expect("gen");
    let backend = StubBackend::new(cluster, gen_id);
    backend.set_registry_view(Some(Arc::new(build_cli_ops_view(cluster, gen_id))));

    let admin_seed = NKeySeed::generate_user();
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin = admin_path.to_str().expect("utf8");

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1a. `config set`: first answer lost via UnknownOutcome after apply -> retry names same
    //     initial configured_slot (40) even though slot moved to 51.
    backend.clear_admin_commands();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let cfg_retry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "config",
            "set",
            "--trickle-rebalance-rate",
            "7",
        ],
        None,
    )
    .await;
    assert_eq!(
        cfg_retry.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&cfg_retry.stderr)
    );
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 2, "cmds={cmds:?}");
    assert_eq!(cmds[0], cmds[1]);
    assert!(matches!(
        cmds[0].1,
        RegCommand::SetConfig {
            expect: Slot(40),
            ..
        }
    ));

    // 1b. `config set`: first answer lost via real WebSocket disconnect after apply -> client
    //     reconnects and retries with the exact same pinned slot (51).
    backend.clear_admin_commands();
    backend.script_admin_apply_then_close(handle.clone());
    let cfg_disc = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "4s",
            "config",
            "set",
            "--trickle-rebalance-rate",
            "8",
        ],
        None,
    )
    .await;
    assert_eq!(
        cfg_disc.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&cfg_disc.stderr)
    );
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 2, "cmds={cmds:?}");
    assert_eq!(cmds[0], cmds[1]);
    assert!(matches!(
        cmds[0].1,
        RegCommand::SetConfig {
            expect: Slot(51),
            ..
        }
    ));

    // 2. `node drain`: first answer lost after apply -> retry names same node.changed (13).
    backend.clear_admin_commands();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let drain_retry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "node",
            "drain",
            "3",
            "--force",
        ],
        None,
    )
    .await;
    assert_eq!(
        drain_retry.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&drain_retry.stderr)
    );
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 2, "cmds={cmds:?}");
    assert_eq!(cmds[0], cmds[1]);
    assert!(matches!(
        cmds[0].1,
        RegCommand::Drain {
            node: NodeId(3),
            expect: Slot(13),
            force: true,
            ..
        }
    ));

    // 3. `node undrain`: first answer lost after apply -> retry names same node.changed (53).
    let drained_slot = backend
        .registry_view_snapshot()
        .expect("view")
        .nodes
        .get(&NodeId(3))
        .expect("n3")
        .changed;
    backend.clear_admin_commands();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let undrain_retry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "node",
            "undrain",
            "3",
        ],
        None,
    )
    .await;
    assert_eq!(
        undrain_retry.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&undrain_retry.stderr)
    );
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 2, "cmds={cmds:?}");
    assert_eq!(cmds[0], cmds[1]);
    assert!(matches!(
        cmds[0].1,
        RegCommand::Undrain {
            node: NodeId(3),
            expect,
            ..
        } if expect == drained_slot
    ));

    // 4. `node promote`: first answer lost after apply -> retry names same
    //    elected_slot (30). Because the real registry rejects a duplicate
    //    promote while the voter change is pending with `ChangePending`, the
    //    CLI exits 1 and warns that an earlier try of this command may have
    //    started the pending voter change.
    backend.clear_admin_commands();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let promote_retry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "node",
            "promote",
            "4",
        ],
        None,
    )
    .await;
    assert_eq!(
        promote_retry.status.code(),
        Some(1),
        "stderr={}",
        String::from_utf8_lossy(&promote_retry.stderr)
    );
    let promote_stderr = String::from_utf8_lossy(&promote_retry.stderr);
    assert!(
        promote_stderr.contains("earlier try of this command")
            && promote_stderr.contains("may have started this voter change"),
        "stderr={promote_stderr}"
    );
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 2, "cmds={cmds:?}");
    assert_eq!(cmds[0], cmds[1]);
    assert!(matches!(
        &cmds[0].1,
        RegCommand::Promote {
            expect: Slot(30),
            nodes,
            ..
        } if nodes == &[NodeId(4)]
    ));

    // 5. `cluster cancel-voters`: first answer lost after apply -> retry names same requested slot.
    let pending_slot = backend
        .registry_view_snapshot()
        .expect("view")
        .cluster
        .change
        .as_ref()
        .expect("pending change")
        .requested;
    backend.clear_admin_commands();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let cancel_retry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "cluster",
            "cancel-voters",
        ],
        None,
    )
    .await;
    assert_eq!(
        cancel_retry.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&cancel_retry.stderr)
    );
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 2, "cmds={cmds:?}");
    assert_eq!(cmds[0], cmds[1]);
    assert!(matches!(
        cmds[0].1,
        RegCommand::CancelVoters { requested, .. } if requested == pending_slot
    ));

    // 6. `node demote`: clear pending change, then first answer lost after
    //    apply -> retry names same elected_slot (30) and hits ChangePending,
    //    warning that an earlier try of this command may have started it.
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut v.cluster).change = None;
        backend.set_registry_view(Some(Arc::new(v)));
    }
    backend.clear_admin_commands();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let demote_retry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "node",
            "demote",
            "3",
        ],
        None,
    )
    .await;
    assert_eq!(
        demote_retry.status.code(),
        Some(1),
        "stderr={}",
        String::from_utf8_lossy(&demote_retry.stderr)
    );
    let demote_stderr = String::from_utf8_lossy(&demote_retry.stderr);
    assert!(
        demote_stderr.contains("earlier try of this command")
            && demote_stderr.contains("may have started this voter change"),
        "stderr={demote_stderr}"
    );
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 2, "cmds={cmds:?}");
    assert_eq!(cmds[0], cmds[1]);
    assert!(matches!(
        cmds[0].1,
        RegCommand::Demote {
            expect: Slot(30),
            node: NodeId(3),
            ..
        }
    ));

    // 7. `node block`: first answer lost after apply -> retry names same node.changed (14).
    let n4_initial = backend
        .registry_view_snapshot()
        .expect("view")
        .nodes
        .get(&NodeId(4))
        .expect("n4")
        .changed;
    backend.clear_admin_commands();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let block_retry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "node",
            "block",
            "4",
        ],
        None,
    )
    .await;
    assert_eq!(
        block_retry.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&block_retry.stderr)
    );
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 2, "cmds={cmds:?}");
    assert_eq!(cmds[0], cmds[1]);
    assert!(matches!(
        cmds[0].1,
        RegCommand::Block {
            node: NodeId(4),
            expect,
            force: false,
            ..
        } if expect == n4_initial
    ));

    // 8. `node unblock`: first answer lost after apply -> retry names same blocked slot.
    let n4_blocked = backend
        .registry_view_snapshot()
        .expect("view")
        .nodes
        .get(&NodeId(4))
        .expect("n4")
        .changed;
    backend.clear_admin_commands();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let unblock_retry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "node",
            "unblock",
            "4",
        ],
        None,
    )
    .await;
    assert_eq!(
        unblock_retry.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&unblock_retry.stderr)
    );
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 2, "cmds={cmds:?}");
    assert_eq!(cmds[0], cmds[1]);
    assert!(matches!(
        cmds[0].1,
        RegCommand::Unblock {
            node: NodeId(4),
            expect,
            ..
        } if expect == n4_blocked
    ));

    // 9. `node remove`: block node 4 first, then first answer lost after apply -> retry names
    //    same blocked slot.
    let reblock = run_cli(
        &["--server", &url, "--key", admin, "node", "block", "4"],
        None,
    )
    .await;
    assert_eq!(reblock.status.code(), Some(0));
    let n4_reblocked = backend
        .registry_view_snapshot()
        .expect("view")
        .nodes
        .get(&NodeId(4))
        .expect("n4")
        .changed;
    backend.clear_admin_commands();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let remove_retry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "node",
            "remove",
            "4",
            "--force",
        ],
        None,
    )
    .await;
    assert_eq!(
        remove_retry.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&remove_retry.stderr)
    );
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 2, "cmds={cmds:?}");
    assert_eq!(cmds[0], cmds[1]);
    assert!(matches!(
        cmds[0].1,
        RegCommand::Remove {
            node: NodeId(4),
            expect,
            force: true,
            ..
        } if expect == n4_reblocked
    ));

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn ops_cli_block_unblock_remove_concerns_errors_and_retries() {
    use autobus_core::id::NodeId;
    use autobus_core::ingress::AdminError;
    use autobus_core::registry::{Concern, NodeState, Rejected};
    use autobus_nats::{NodeRemoveResponse, NodeUnblockResponse};

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x73; 16]);
    let gen_id: GenerationId = "73737373737373737373737373737373".parse().expect("gen");
    let backend = StubBackend::new(cluster, gen_id);
    backend.set_registry_view(Some(Arc::new(build_cli_ops_view(cluster, gen_id))));

    let admin_seed = NKeySeed::generate_user();
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin = admin_path.to_str().expect("utf8");

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. `node block` on a voter prints the demote-next reminder in dry-run, real text, and JSON.
    backend.clear_admin_commands();
    let block_voter_dry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "node",
            "block",
            "3",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(
        block_voter_dry.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&block_voter_dry.stderr)
    );
    let bvd_out = String::from_utf8(block_voter_dry.stdout).expect("utf8");
    assert_eq!(bvd_out.lines().next(), Some("dry run: nothing was changed"));
    assert!(bvd_out.contains("autobus node demote 3"), "out={bvd_out}");
    assert!(backend.recorded_admin_commands().is_empty());

    let block_voter_real = run_cli(
        &["--server", &url, "--key", admin, "node", "block", "3"],
        None,
    )
    .await;
    assert_eq!(block_voter_real.status.code(), Some(0));
    let bvr_out = String::from_utf8(block_voter_real.stdout).expect("utf8");
    assert!(bvr_out.contains("node 3 blocked"), "out={bvr_out}");
    assert!(bvr_out.contains("autobus node demote 3"), "out={bvr_out}");

    let block_voter_json = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "node", "block", "3",
        ],
        None,
    )
    .await;
    assert_eq!(block_voter_json.status.code(), Some(0));
    let bvj: serde_json::Value = serde_json::from_slice(&block_voter_json.stdout).expect("json");
    assert_eq!(bvj["node"], 3);
    assert_eq!(bvj["voter"], true);
    assert!(
        bvj["note"]
            .as_str()
            .expect("note")
            .contains("autobus node demote 3")
    );

    // Unblock voter 3 back to active.
    let unblock3 = run_cli(
        &["--server", &url, "--key", admin, "node", "unblock", "3"],
        None,
    )
    .await;
    assert_eq!(unblock3.status.code(), Some(0));
    assert!(
        String::from_utf8(unblock3.stdout)
            .expect("utf8")
            .contains("node 3 active")
    );

    // 2. `node block` on non-voter (node 4) omits voter reminder in text and JSON.
    let block_nonvoter = run_cli(
        &["--server", &url, "--key", admin, "node", "block", "4"],
        None,
    )
    .await;
    assert_eq!(block_nonvoter.status.code(), Some(0));
    let bnv_out = String::from_utf8(block_nonvoter.stdout).expect("utf8");
    assert!(bnv_out.contains("node 4 blocked"), "out={bnv_out}");
    assert!(!bnv_out.contains("demote"), "out={bnv_out}");

    let block_nonvoter_json = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "node", "block", "4",
        ],
        None,
    )
    .await;
    assert_eq!(block_nonvoter_json.status.code(), Some(0));
    let bnvj: serde_json::Value =
        serde_json::from_slice(&block_nonvoter_json.stdout).expect("json");
    assert!(bnvj.get("voter").is_none(), "json={bnvj}");
    assert!(bnvj.get("note").is_none(), "json={bnvj}");

    // Unblock node 4 (--json).
    let unblock4_json = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "node", "unblock", "4",
        ],
        None,
    )
    .await;
    assert_eq!(unblock4_json.status.code(), Some(0));
    let u4: NodeUnblockResponse = serde_json::from_slice(&unblock4_json.stdout).expect("json");
    assert_eq!(u4.node, 4);
    assert!(!u4.dry_run);

    // 3. `node block` refusals: ChangePending points to `cluster cancel-voters`;
    //    forceable Unfinished+HidesLastCopy suggests `--force`.
    backend.script_admin(Ok(Err(Rejected::ChangePending)));
    let block_pending = run_cli(
        &["--server", &url, "--key", admin, "node", "block", "4"],
        None,
    )
    .await;
    assert_eq!(block_pending.status.code(), Some(1));
    let bp_err = String::from_utf8_lossy(&block_pending.stderr);
    assert!(
        bp_err.contains("autobus cluster cancel-voters"),
        "stderr={bp_err}"
    );

    for _ in 0..2 {
        backend.script_admin(Ok(Err(Rejected::Unsafe {
            concerns: vec![
                Concern::Unfinished { shards: 2 },
                Concern::HidesLastCopy { shards: 1 },
            ],
        })));
    }
    let block_unsafe = run_cli(
        &["--server", &url, "--key", admin, "node", "block", "4"],
        None,
    )
    .await;
    assert_eq!(block_unsafe.status.code(), Some(1));
    let bu_err = String::from_utf8_lossy(&block_unsafe.stderr);
    assert!(bu_err.contains("unfinished recovery"), "stderr={bu_err}");
    assert!(bu_err.contains("only copy"), "stderr={bu_err}");
    assert!(bu_err.contains("re-run with --force"), "stderr={bu_err}");

    // 4. `node remove` refusals: Active (`NodeIs`), `StillVotes`, `StillAssigned`,
    //    `TakesLastCopy` + `HasCopies` (no `--force` hint), `HasCopies(for_ms: None)`.
    let rem_active = run_cli(
        &["--server", &url, "--key", admin, "node", "remove", "4"],
        None,
    )
    .await;
    assert_eq!(rem_active.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&rem_active.stderr).contains("active"),
        "stderr={}",
        String::from_utf8_lossy(&rem_active.stderr)
    );

    backend.script_admin(Ok(Err(Rejected::StillVotes)));
    let rem_voter = run_cli(
        &["--server", &url, "--key", admin, "node", "remove", "3"],
        None,
    )
    .await;
    assert_eq!(rem_voter.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&rem_voter.stderr).contains("demote"),
        "stderr={}",
        String::from_utf8_lossy(&rem_voter.stderr)
    );

    backend.script_admin(Ok(Err(Rejected::StillAssigned { shards: 2 })));
    let rem_assigned = run_cli(
        &["--server", &url, "--key", admin, "node", "remove", "4"],
        None,
    )
    .await;
    assert_eq!(rem_assigned.status.code(), Some(1));
    let ra_err = String::from_utf8_lossy(&rem_assigned.stderr);
    assert!(
        ra_err.contains("drain") && ra_err.contains("block"),
        "stderr={ra_err}"
    );

    for _ in 0..2 {
        backend.script_admin(Ok(Err(Rejected::Unsafe {
            concerns: vec![
                Concern::TakesLastCopy { shards: 1 },
                Concern::HasCopies {
                    shards: 3,
                    left: 0,
                    for_ms: Some(122_000),
                },
            ],
        })));
    }
    let rem_last = run_cli(
        &["--server", &url, "--key", admin, "node", "remove", "4"],
        None,
    )
    .await;
    assert_eq!(rem_last.status.code(), Some(1));
    let rl_err = String::from_utf8_lossy(&rem_last.stderr);
    assert!(rl_err.contains("cannot be overridden"), "stderr={rl_err}");
    assert!(rl_err.contains("0 copies would stay"), "stderr={rl_err}");
    assert!(rl_err.contains("no copy left"), "stderr={rl_err}");
    assert!(rl_err.contains("trimmed in about 2m2s"), "stderr={rl_err}");
    assert!(
        rl_err.contains("autobus shard force-end"),
        "stderr={rl_err}"
    );
    assert!(!rl_err.contains("re-run with --force"), "stderr={rl_err}");

    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![Concern::HasCopies {
            shards: 2,
            left: 1,
            for_ms: None,
        }],
    })));
    let rem_none = run_cli(
        &["--server", &url, "--key", admin, "node", "remove", "4"],
        None,
    )
    .await;
    assert_eq!(rem_none.status.code(), Some(1));
    let rn_err = String::from_utf8_lossy(&rem_none.stderr);
    assert!(rn_err.contains("only 1 copy would stay"), "stderr={rn_err}");
    assert!(
        rn_err.contains("one more failure loses it"),
        "stderr={rn_err}"
    );
    assert!(rn_err.contains("no open epoch"), "stderr={rn_err}");
    assert!(rn_err.contains("re-run with --force"), "stderr={rn_err}");

    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![Concern::HasCopies {
            shards: 2,
            left: 2,
            for_ms: Some(600_000),
        }],
    })));
    let rem_two = run_cli(
        &["--server", &url, "--key", admin, "node", "remove", "4"],
        None,
    )
    .await;
    assert_eq!(rem_two.status.code(), Some(1));
    let r2_err = String::from_utf8_lossy(&rem_two.stderr);
    assert!(
        r2_err.contains("at least 2 copies would stay on other up nodes"),
        "stderr={r2_err}"
    );
    assert!(r2_err.contains("trimmed in about 10m"), "stderr={r2_err}");
    assert!(r2_err.contains("re-run with --force"), "stderr={r2_err}");

    // 5. Block node 4, test `node remove --dry-run`, transient & persistent `NotReached`
    //    and `NotReady`, then real removal and `NodeIs { Removed }` on unblock.
    let block4 = run_cli(
        &["--server", &url, "--key", admin, "node", "block", "4"],
        None,
    )
    .await;
    assert_eq!(block4.status.code(), Some(0));

    backend.clear_admin_commands();
    let rem_dry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "node",
            "remove",
            "4",
            "--dry-run",
            "--force",
        ],
        None,
    )
    .await;
    assert_eq!(rem_dry.status.code(), Some(0));
    let rd_out = String::from_utf8(rem_dry.stdout).expect("utf8");
    assert_eq!(rd_out.lines().next(), Some("dry run: nothing was changed"));
    assert!(backend.recorded_admin_commands().is_empty());

    // Persistent `NotReached { node: 3 }` exits 3 and names node 3.
    for _ in 0..16 {
        backend.script_admin(Err(AdminError::NotReached { node: NodeId(3) }));
    }
    let nr_fail = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "1s",
            "node",
            "remove",
            "4",
            "--force",
        ],
        None,
    )
    .await;
    assert_eq!(nr_fail.status.code(), Some(3));
    let nr_err = String::from_utf8_lossy(&nr_fail.stderr);
    assert!(nr_err.contains("node 3"), "stderr={nr_err}");
    assert!(nr_err.contains("nothing was proposed"), "stderr={nr_err}");
    backend.clear_scripts();

    // Persistent `NotReady` on `node remove` exits 3 and explains voters holding prior slots.
    for _ in 0..16 {
        backend.script_admin(Err(AdminError::NotReady));
    }
    let nready_fail = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "1s",
            "node",
            "remove",
            "4",
        ],
        None,
    )
    .await;
    assert_eq!(nready_fail.status.code(), Some(3));
    let nready_err = String::from_utf8_lossy(&nready_fail.stderr);
    assert!(nready_err.contains("voters"), "stderr={nready_err}");
    assert!(
        nready_err.contains("nothing was proposed"),
        "stderr={nready_err}"
    );
    backend.clear_scripts();

    // Transient `NotReady` then `NotReached` before succeeding within `--timeout`.
    backend.script_admin(Err(AdminError::NotReady));
    backend.script_admin(Err(AdminError::NotReached { node: NodeId(2) }));
    let rem_ok = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "--json",
            "node",
            "remove",
            "4",
            "--force",
        ],
        None,
    )
    .await;
    assert_eq!(
        rem_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&rem_ok.stderr)
    );
    let rresp: NodeRemoveResponse = serde_json::from_slice(&rem_ok.stdout).expect("json");
    assert_eq!(rresp.node, 4);
    assert!(!rresp.dry_run);
    assert!(rresp.changed_slot.is_some());
    assert_eq!(
        backend
            .registry_view_snapshot()
            .expect("view")
            .nodes
            .get(&NodeId(4))
            .expect("n4")
            .state,
        NodeState::Removed
    );

    // Unblocking a removed node fails with exit 1 (`NodeIs { Removed }`).
    let unblock_removed = run_cli(
        &["--server", &url, "--key", admin, "node", "unblock", "4"],
        None,
    )
    .await;
    assert_eq!(unblock_removed.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&unblock_removed.stderr).contains("removed"),
        "stderr={}",
        String::from_utf8_lossy(&unblock_removed.stderr)
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_node_update_roles_keys_tokens_rebalance_and_multipage_lists() {
    use autobus_core::id::{NodeId, Roles, Slot, TokenId};
    use autobus_core::ingress::AdminError;
    use autobus_core::registry::{KeyAuthor, KeyView, NodeState, NodeView, Rebalance, TokenView};
    use autobus_nats::{
        ClusterInfoResponse, KeyAddResponse, KeyListResponse, KeyRevokeResponse, NodeListResponse,
        NodeRolesResponse, NodeUpdateResponse, ShardListResponse, ShardRebalanceResponse,
        TokenListResponse, TokenRevokeResponse,
    };

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x88; 16]);
    let gen_id: GenerationId = "88888888888888888888888888888888".parse().expect("g");
    let backend = StubBackend::new(cluster, gen_id);

    // 1. `autobus key gen --out PATH [--json]` runs offline (no --server / --key),
    //    writes mode 0600, never prints the seed, and refuses to overwrite an existing file.
    let gen_path = dir.path().join("generated-worker.key");
    let gen_path_str = gen_path.to_str().expect("path");
    let gen_json_out = run_cli(&["--json", "key", "gen", "--out", gen_path_str], None).await;
    assert_eq!(
        gen_json_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&gen_json_out.stderr)
    );
    let gen_stdout = String::from_utf8_lossy(&gen_json_out.stdout);
    let gen_stderr = String::from_utf8_lossy(&gen_json_out.stderr);
    let gen_val: serde_json::Value = serde_json::from_slice(&gen_json_out.stdout).expect("json");
    let gen_pub = gen_val["public_key"].as_str().expect("public_key");
    let loaded_worker = NKeySeed::from_file(&gen_path).expect("load generated key");
    assert_eq!(loaded_worker.public_key(), gen_pub);
    assert!(
        !gen_stdout.contains(&loaded_worker.seed_string()),
        "seed leaked to stdout"
    );
    assert!(
        !gen_stderr.contains(&loaded_worker.seed_string()),
        "seed leaked to stderr"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = fs::metadata(&gen_path).expect("meta").permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "generated key must be mode 0600");
    }
    // Overwriting an existing key file is refused with exit 2.
    let gen_dup = run_cli(&["key", "gen", "--out", gen_path_str], None).await;
    assert_eq!(gen_dup.status.code(), Some(2));
    // Text form on a fresh path also succeeds offline.
    let gen_text_path = dir.path().join("generated-second-admin.key");
    let gen_text_out = run_cli(
        &["key", "gen", "--out", gen_text_path.to_str().expect("p")],
        None,
    )
    .await;
    assert_eq!(gen_text_out.status.code(), Some(0));
    let second_admin_seed = NKeySeed::from_file(&gen_text_path).expect("load second admin");
    let gen_text_str = String::from_utf8_lossy(&gen_text_out.stdout);
    assert!(gen_text_str.contains(&second_admin_seed.public_key()));
    assert!(!gen_text_str.contains(&second_admin_seed.seed_string()));

    // 2. `autobus node update --help` explicitly documents `--zone ""` removes the zone.
    let help_out = run_cli(&["node", "update", "--help"], None).await;
    assert_eq!(help_out.status.code(), Some(0));
    let help_str = String::from_utf8_lossy(&help_out.stdout);
    assert!(
        help_str.contains(r#"--zone """#),
        "node update --help must document --zone \"\": {help_str}"
    );

    // Prepare cluster view with 5 nodes across z1/z2/z3 (node 5 removed), 2 shards,
    // 1 bootstrap admin key, and 3 join tokens.
    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let admin_path = write_seed_file(dir.path(), "admin.key", &admin_seed);
    let read_path = write_seed_file(dir.path(), "read.key", &read_seed);
    let admin = admin_path.to_str().expect("admin");
    let second_admin = gen_text_path.to_str().expect("second admin");
    let reader = read_path.to_str().expect("reader");

    let mut view = build_cli_ops_view(cluster, gen_id);
    {
        let nodes = Arc::make_mut(&mut view.nodes);
        nodes.get_mut(&NodeId(1)).expect("n1").zone = Some("z1".into());
        nodes.get_mut(&NodeId(2)).expect("n2").zone = Some("z2".into());
        nodes.get_mut(&NodeId(3)).expect("n3").zone = Some("z3".into());
        let n4 = nodes.get_mut(&NodeId(4)).expect("n4");
        n4.zone = Some("z3".into());
        n4.full = false;
        n4.roles = Roles::STORAGE;
        nodes.insert(
            NodeId(5),
            NodeView {
                url: "ws://127.0.0.1:7425".into(),
                zone: Some("z3".into()),
                roles: Roles::STORAGE,
                weight: 10,
                state: NodeState::Removed,
                changed: Slot(15),
                up: false,
                boot: None,
                ..plain_node(5)
            },
        );
        let keys = Arc::make_mut(&mut view.keys);
        keys.insert(
            admin_seed.client_key(),
            KeyView {
                permissions: Permissions::ALL,
                name: Some("root-admin".into()),
                by: None,
                changed: Slot(1),
            },
        );
        keys.insert(
            read_seed.client_key(),
            KeyView {
                permissions: Permissions::READ,
                name: Some("readonly".into()),
                by: Some(KeyAuthor::Admin(admin_seed.client_key())),
                changed: Slot(2),
            },
        );
        let tokens = Arc::make_mut(&mut view.tokens);
        for (idx, uses_left) in [(0x11u8, 2), (0x22, 3), (0x33, 1)] {
            tokens.insert(
                TokenId([idx; 16]),
                TokenView {
                    by: admin_seed.client_key(),
                    secret_sha256: [idx; 32],
                    expires_ms: 900_000,
                    uses_left,
                    roles: Roles::ALL,
                },
            );
        }
    }
    backend.set_registry_view(Some(Arc::new(view)));
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 3. `autobus node update`: empty flags -> exit 2, FewerZones -> exit 1 with --force hint,
    //    `--weight` leaves zone untouched, lost-answer retry succeeds (pinned expect!),
    //    `--zone ""` removes zone, URL `NotReached` prints distinct new-URL text.
    let empty_upd = run_cli(
        &["--server", &url, "--key", admin, "node", "update", "1"],
        None,
    )
    .await;
    assert_eq!(empty_upd.status.code(), Some(2));

    let fz_refusal = run_cli(
        &[
            "--server", &url, "--key", admin, "node", "update", "1", "--zone", "z2",
        ],
        None,
    )
    .await;
    assert_eq!(fz_refusal.status.code(), Some(1));
    let fz_err = String::from_utf8_lossy(&fz_refusal.stderr);
    assert!(fz_err.contains("placement"), "stderr={fz_err}");
    assert!(fz_err.contains("--force"), "stderr={fz_err}");

    // Update weight only with lost-answer UnknownOutcome on first try -> retry succeeds via pinned slot!
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let upd_w = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "--json",
            "node",
            "update",
            "1",
            "--weight",
            "20",
        ],
        None,
    )
    .await;
    assert_eq!(
        upd_w.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&upd_w.stderr)
    );
    let upd_w_resp: NodeUpdateResponse = serde_json::from_slice(&upd_w.stdout).expect("json");
    assert_eq!(upd_w_resp.node, 1);
    assert_eq!(upd_w_resp.expect, 11);
    assert!(upd_w_resp.changed_slot.is_some());
    let n1_after_w = backend
        .registry_view_snapshot()
        .expect("v")
        .nodes
        .get(&NodeId(1))
        .expect("n1")
        .clone();
    assert_eq!(n1_after_w.weight, 20);
    assert_eq!(
        n1_after_w.zone.as_deref(),
        Some("z1"),
        "omitting --zone must leave zone unchanged"
    );

    // `--zone ""` removes the zone.
    let clear_zone = run_cli(
        &[
            "--server", &url, "--key", admin, "node", "update", "1", "--zone", "",
        ],
        None,
    )
    .await;
    assert_eq!(
        clear_zone.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&clear_zone.stderr)
    );
    assert_eq!(
        backend
            .registry_view_snapshot()
            .expect("v")
            .nodes
            .get(&NodeId(1))
            .expect("n1")
            .zone,
        None
    );

    // Restore z1, then verify URL NotReached prints the new-URL text (distinct from remove NotReached).
    let restore_zone = run_cli(
        &[
            "--server", &url, "--key", admin, "node", "update", "1", "--zone", "z1",
        ],
        None,
    )
    .await;
    assert_eq!(restore_zone.status.code(), Some(0));

    for _ in 0..16 {
        backend.script_admin(Err(AdminError::NotReached { node: NodeId(1) }));
    }
    let url_nr = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "1s",
            "node",
            "update",
            "1",
            "--advertise",
            "ws://127.0.0.1:9999",
        ],
        None,
    )
    .await;
    assert_eq!(url_nr.status.code(), Some(3));
    let url_nr_err = String::from_utf8_lossy(&url_nr.stderr);
    assert!(url_nr_err.contains("new URL"), "stderr={url_nr_err}");
    assert!(url_nr_err.contains("key of node 1"), "stderr={url_nr_err}");
    backend.clear_scripts();

    // 4. `autobus node roles`: dry-run, real update with lost-answer retry, and FewerZones + --force.
    let roles_dry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "node",
            "roles",
            "4",
            "--roles",
            "storage,sequencer",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(roles_dry.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&roles_dry.stdout).contains("dry run: nothing was changed"));

    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let roles_real = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "--json",
            "node",
            "roles",
            "4",
            "--roles",
            "storage,sequencer",
        ],
        None,
    )
    .await;
    assert_eq!(
        roles_real.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&roles_real.stderr)
    );
    let roles_resp: NodeRolesResponse = serde_json::from_slice(&roles_real.stdout).expect("json");
    assert_eq!(roles_resp.roles, vec!["storage", "sequencer"]);

    // 5. `autobus key add`, `key list`, `key list --all`, `key revoke` (including self-revoke warning & LastAdmin),
    //    and re-adding a revoked key without hitting `Changed`.
    // LastAdmin refusal when revoking the sole admin key.
    let last_admin_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "key",
            "revoke",
            &admin_seed.public_key(),
        ],
        None,
    )
    .await;
    assert_eq!(last_admin_out.status.code(), Some(1));
    let la_err = String::from_utf8_lossy(&last_admin_out.stderr);
    assert!(
        la_err.contains("WARNING:"),
        "self-revoke must warn before proposing: {la_err}"
    );
    assert!(la_err.contains("last active admin"), "stderr={la_err}");

    // Add worker key with publish,read + name, then revoke it, verify default `key list` hides it
    // while `key list --all` shows it, then RE-ADD it and verify CLI pins its revoked changed_slot!
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let add_w = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "--json",
            "key",
            "add",
            &loaded_worker.public_key(),
            "--perms",
            "publish,read",
            "--name",
            "worker-a",
        ],
        None,
    )
    .await;
    assert_eq!(
        add_w.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&add_w.stderr)
    );
    let add_w_resp: KeyAddResponse = serde_json::from_slice(&add_w.stdout).expect("json");
    assert_eq!(add_w_resp.permissions, vec!["publish", "read"]);
    assert_eq!(add_w_resp.name.as_deref(), Some("worker-a"));

    let rev_w = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "key",
            "revoke",
            &loaded_worker.public_key(),
        ],
        None,
    )
    .await;
    assert_eq!(rev_w.status.code(), Some(0));
    let rev_w_resp: KeyRevokeResponse = serde_json::from_slice(&rev_w.stdout).expect("json");
    let rev_w_slot = rev_w_resp.changed_slot.expect("rev slot");

    let kl_active = run_cli(
        &["--server", &url, "--key", admin, "--json", "key", "list"],
        None,
    )
    .await;
    assert_eq!(kl_active.status.code(), Some(0));
    let kl_active_resp: KeyListResponse = serde_json::from_slice(&kl_active.stdout).expect("json");
    assert!(
        !kl_active_resp
            .keys
            .iter()
            .any(|k| k.key == loaded_worker.public_key())
    );

    let kl_all = run_cli(
        &["--server", &url, "--key", admin, "key", "list", "--all"],
        None,
    )
    .await;
    assert_eq!(kl_all.status.code(), Some(0));
    let kl_all_str = String::from_utf8_lossy(&kl_all.stdout);
    assert!(kl_all_str.contains("KEY\tPERMISSIONS\tNAME\tBY\tCHANGED"));
    assert!(kl_all_str.contains(&format!(
        "{}\trevoked\tworker-a",
        loaded_worker.public_key()
    )));

    // Re-adding the revoked worker key via CLI must pin `expect = rev_w_slot` and succeed (NOT Changed!).
    let readd_w = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "key",
            "add",
            &loaded_worker.public_key(),
            "--perms",
            "read",
        ],
        None,
    )
    .await;
    assert_eq!(
        readd_w.status.code(),
        Some(0),
        "re-adding revoked key must not hit Changed; stderr={}",
        String::from_utf8_lossy(&readd_w.stderr)
    );
    let readd_resp: KeyAddResponse = serde_json::from_slice(&readd_w.stdout).expect("json");
    assert_eq!(readd_resp.expect, rev_w_slot);
    assert_eq!(readd_resp.permissions, vec!["read"]);

    // Add second_admin_seed as admin, then have second_admin_seed revoke ITSELF while
    // the server immediately enforces `handle.revoke_key(caller)` on apply (closing the
    // socket before the reply flushes): must print WARNING on stderr before executing
    // AND succeed with exit 0!
    let add_admin2 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "key",
            "add",
            &second_admin_seed.public_key(),
            "--perms",
            "admin,read",
            "--name",
            "temp-admin",
        ],
        None,
    )
    .await;
    assert_eq!(add_admin2.status.code(), Some(0));

    backend.script_admin_apply_then_revoke(handle.clone());
    let self_rev = run_cli(
        &[
            "--server",
            &url,
            "--key",
            second_admin,
            "key",
            "revoke",
            &second_admin_seed.public_key(),
        ],
        None,
    )
    .await;
    assert_eq!(
        self_rev.status.code(),
        Some(0),
        "self-revoke must succeed even when node revokes session on apply; stderr={}",
        String::from_utf8_lossy(&self_rev.stderr)
    );
    let self_rev_err = String::from_utf8_lossy(&self_rev.stderr);
    assert!(
        self_rev_err.contains("WARNING:") && self_rev_err.contains("runs under"),
        "expected self-revoke warning, got: {self_rev_err}"
    );
    assert!(
        String::from_utf8_lossy(&self_rev.stdout)
            .contains(&format!("key {} revoked", second_admin_seed.public_key()))
    );

    // 6. `autobus token create` refuses --ttl > 365d locally (exit 2 before connecting)
    //    and documents the limit in `--help`; `autobus token list` shows BY, and
    //    `autobus token revoke` handles lost-answer retry and unknown token.
    let tc_help = run_cli(&["token", "create", "--help"], None).await;
    assert_eq!(tc_help.status.code(), Some(0));
    let tc_help_out = String::from_utf8_lossy(&tc_help.stdout);
    assert!(
        tc_help_out.contains("365d"),
        "token create --help must name 365d limit: {tc_help_out}"
    );

    backend.clear_admin_commands();
    let tc_too_long = run_cli(
        &[
            "--server",
            "ws://127.0.0.1:1",
            "--key",
            admin,
            "token",
            "create",
            "--ttl",
            "366d",
        ],
        None,
    )
    .await;
    assert_eq!(tc_too_long.status.code(), Some(2));
    let tc_long_err = String::from_utf8_lossy(&tc_too_long.stderr);
    assert!(
        tc_long_err.contains("365d")
            && tc_long_err.contains(&autobus_core::registry::MAX_TOKEN_LIFE_MS.to_string()),
        "stderr={tc_long_err}"
    );
    assert!(backend.recorded_admin_commands().is_empty());

    let tc_max_ok = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "token", "create", "--ttl", "365d",
        ],
        None,
    )
    .await;
    assert_eq!(
        tc_max_ok.status.code(),
        Some(0),
        "365d boundary must succeed; stderr={}",
        String::from_utf8_lossy(&tc_max_ok.stderr)
    );

    let tl_text_out = run_cli(&["--server", &url, "--key", admin, "token", "list"], None).await;
    assert_eq!(tl_text_out.status.code(), Some(0));
    let tl_text = String::from_utf8_lossy(&tl_text_out.stdout);
    assert!(tl_text.contains("TOKEN_ID\tUSES_LEFT\tEXPIRES_MS\tROLES\tBY"));
    assert!(tl_text.contains(&admin_seed.public_key()));

    let tok11 = TokenId([0x11; 16]).to_string();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let tr_ok = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "--json",
            "token",
            "revoke",
            &tok11,
        ],
        None,
    )
    .await;
    assert_eq!(
        tr_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&tr_ok.stderr)
    );
    let tr_resp: TokenRevokeResponse = serde_json::from_slice(&tr_ok.stdout).expect("json");
    assert_eq!(tr_resp.token_id, tok11);

    let tr_missing = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "token",
            "revoke",
            &"ee".repeat(16),
        ],
        None,
    )
    .await;
    assert_eq!(tr_missing.status.code(), Some(1));
    assert!(
        String::from_utf8_lossy(&tr_missing.stderr).contains("not found"),
        "stderr={}",
        String::from_utf8_lossy(&tr_missing.stderr)
    );

    // 7. `autobus shard rebalance` (dry-run + real with lost-answer retry) and `autobus info` rebalance output.
    let rb_dry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "rebalance",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(rb_dry.status.code(), Some(0));
    assert!(String::from_utf8_lossy(&rb_dry.stdout).contains("dry run: nothing was changed"));

    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let rb_real = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "--json",
            "shard",
            "rebalance",
        ],
        None,
    )
    .await;
    assert_eq!(
        rb_real.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&rb_real.stderr)
    );
    let rb_resp: ShardRebalanceResponse = serde_json::from_slice(&rb_real.stdout).expect("json");
    let rb_slot = rb_resp.started_slot.expect("started_slot");

    let info_running_text = run_cli(&["--server", &url, "--key", reader, "info"], None).await;
    assert_eq!(info_running_text.status.code(), Some(0));
    let info_run_str = String::from_utf8_lossy(&info_running_text.stdout);
    assert!(
        info_run_str.contains(&format!(
            "rebalance: running (started_slot={rb_slot}, checked=0/2, next_shard=0)"
        )),
        "stdout={info_run_str}"
    );

    {
        let mut v = (*backend.registry_view_snapshot().expect("v")).clone();
        Arc::make_mut(&mut v.cluster).rebalance = Some(Rebalance {
            by: admin_seed.client_key(),
            expected: Slot(0),
            started: Slot(rb_slot),
            next: None,
        });
        backend.set_registry_view(Some(Arc::new(v)));
    }
    let info_done_json =
        run_cli(&["--server", &url, "--key", reader, "--json", "info"], None).await;
    assert_eq!(info_done_json.status.code(), Some(0));
    let info_done: ClusterInfoResponse =
        serde_json::from_slice(&info_done_json.stdout).expect("info json");
    let rebal = info_done.rebalance.expect("rebalance");
    assert!(!rebal.running);
    assert_eq!(rebal.checked_shards, 2);
    assert_eq!(rebal.total_shards, 2);

    // 8. Multi-page CLI auto-pagination (>1 page) under tight max_payload for
    //    `node list`, `shard list`, `token list`, `key list`, and `key list --all`.
    backend.set_max_payload(600);
    let nl_multi = run_cli(
        &["--server", &url, "--key", reader, "--json", "node", "list"],
        None,
    )
    .await;
    assert_eq!(nl_multi.status.code(), Some(0));
    let nl_resp: NodeListResponse = serde_json::from_slice(&nl_multi.stdout).expect("nl json");
    assert_eq!(nl_resp.nodes.len(), 5);
    assert_eq!(nl_resp.next_cursor, None);

    backend.set_max_payload(750);
    let sl_multi = run_cli(
        &["--server", &url, "--key", reader, "--json", "shard", "list"],
        None,
    )
    .await;
    assert_eq!(sl_multi.status.code(), Some(0));
    let sl_resp: ShardListResponse = serde_json::from_slice(&sl_multi.stdout).expect("sl json");
    assert_eq!(sl_resp.shards.len(), 2);
    assert_eq!(sl_resp.next_cursor, None);

    backend.set_max_payload(460);
    let tl_multi = run_cli(
        &["--server", &url, "--key", admin, "--json", "token", "list"],
        None,
    )
    .await;
    assert_eq!(tl_multi.status.code(), Some(0));
    let tl_resp: TokenListResponse = serde_json::from_slice(&tl_multi.stdout).expect("tl json");
    assert_eq!(tl_resp.tokens.len(), 4);
    assert_eq!(tl_resp.next_cursor, None);

    let kl_multi = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "key", "list", "--all",
        ],
        None,
    )
    .await;
    assert_eq!(kl_multi.status.code(), Some(0));
    let kl_resp: KeyListResponse = serde_json::from_slice(&kl_multi.stdout).expect("kl json");
    assert_eq!(kl_resp.keys.len(), 4);
    assert_eq!(kl_resp.next_cursor, None);
    backend.set_max_payload(1 << 20);

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn pub_recovery_and_id_not_ready_cap_backoff_without_rotating_nodes() {
    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x84; 16]);
    let gen_id = GenerationId([0x85; 16]);
    let seed = NKeySeed::generate_user();
    let key_path = write_seed_file(dir.path(), "rw.nk", &seed);
    let key = key_path.to_str().expect("utf8");

    let b1 = StubBackend::new(cluster, gen_id);
    let b2 = StubBackend::new(cluster, gen_id);
    b1.grant_key(seed.client_key(), Permissions::ALL);
    b2.grant_key(seed.client_key(), Permissions::ALL);

    let (addr1, h1, t1) = spawn_server(Arc::clone(&b1)).await;
    let (addr2, h2, t2) = spawn_server(Arc::clone(&b2)).await;
    let url1 = format!("ws://{addr1}");
    let url2 = format!("ws://{addr2}");
    b1.set_connect_urls(vec![addr2.to_string()]);

    // 1. Six consecutive recovery_in_progress / id_not_ready refusals on node 1
    //    must stay on node 1 (zero writes on node 2, zero reconnects in verbose
    //    stderr) and cap every retry pause at <= 200 ms.
    for i in 0..6 {
        let err = if i % 2 == 0 {
            PublishError::RecoveryInProgress
        } else {
            PublishError::IdNotReady
        };
        b1.script_publish(Err(err));
    }
    let out = run_cli(
        &[
            "-v",
            "--server",
            &url1,
            "--key",
            key,
            "pub",
            "orders",
            "warm-ok",
            "--retry-timeout",
            "10s",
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
    assert_eq!(b1.record_count("orders"), 1);
    assert_eq!(b2.record_count("orders"), 0);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        !stderr.contains(&format!("connecting to {url2}")),
        "must not rotate nodes for recovery_in_progress/id_not_ready: {stderr}"
    );
    assert!(
        !stderr.contains("reconnect=true"),
        "reconnect must stay false: {stderr}"
    );
    for line in stderr.lines() {
        if let Some(rest) = line.split("retry in ").nth(1)
            && let Some(ms_str) = rest.split("ms").next()
            && let Ok(ms) = ms_str.parse::<u64>()
        {
            assert!(ms <= 200, "backoff exceeded 200ms: {line}");
        }
    }

    // 2. Two consecutive shard_unavailable refusals still rotate to node 2.
    b1.script_publish(Err(PublishError::ShardUnavailable));
    b1.script_publish(Err(PublishError::ShardUnavailable));
    let rotated = run_cli(
        &[
            "-v",
            "--server",
            &url1,
            "--key",
            key,
            "pub",
            "orders",
            "rotate-ok",
            "--retry-timeout",
            "10s",
        ],
        None,
    )
    .await;
    assert_eq!(
        rotated.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&rotated.stderr)
    );
    assert_eq!(b2.record_count("orders"), 1);

    h1.shutdown();
    h2.shutdown();
    t1.await.expect("t1");
    t2.await.expect("t2");
}

#[tokio::test]
async fn pub_exhausted_retry_names_last_error_reason() {
    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x86; 16]);
    let gen_id = GenerationId([0x87; 16]);
    let seed = NKeySeed::generate_user();
    let key_path = write_seed_file(dir.path(), "rw.nk", &seed);
    let key = key_path.to_str().expect("utf8");

    let backend = StubBackend::new(cluster, gen_id);
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    backend.set_sticky_publish_error(Some(PublishError::CapacityExhausted));

    // 1. Short retry timeout ending during backoff wait (before resend) must
    //    name capacity_exhausted instead of a generic backoff message.
    for timeout in ["20ms", "0s", "150ms"] {
        let out = run_cli(
            &[
                "--server",
                &url,
                "--key",
                key,
                "pub",
                "orders",
                "one more",
                "--retry-timeout",
                timeout,
            ],
            None,
        )
        .await;
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert_eq!(
            out.status.code(),
            Some(3),
            "timeout={timeout} stderr={stderr}"
        );
        assert!(
            out.stdout.is_empty(),
            "timeout={timeout} stdout={:?}",
            out.stdout
        );
        assert!(
            stderr.contains("capacity_exhausted"),
            "timeout={timeout} stderr must name capacity_exhausted: {stderr}"
        );
    }

    // 2. Streaming line mode must report capacity_exhausted the same way.
    let lines_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "pub",
            "orders",
            "--lines",
            "--retry-timeout",
            "20ms",
        ],
        Some(b"line one\n"),
    )
    .await;
    let lines_err = String::from_utf8_lossy(&lines_out.stderr);
    assert_eq!(lines_out.status.code(), Some(3), "stderr={lines_err}");
    assert!(lines_out.stdout.is_empty(), "stdout={:?}", lines_out.stdout);
    assert!(
        lines_err.contains("capacity_exhausted"),
        "line mode stderr must name capacity_exhausted: {lines_err}"
    );

    // 3. Uncertain ID-bearing publish exhausting its budget names both the
    //    Nats-Msg-Id and the last server reason.
    backend.set_sticky_publish_error(Some(PublishError::UnknownOutcome));
    let ambig_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "pub",
            "orders",
            "uncertain",
            "--id",
            "cap-ambig",
            "--retry-timeout",
            "80ms",
        ],
        None,
    )
    .await;
    let ambig_err = String::from_utf8_lossy(&ambig_out.stderr);
    assert_eq!(ambig_out.status.code(), Some(5), "stderr={ambig_err}");
    assert!(ambig_out.stdout.is_empty(), "stdout={:?}", ambig_out.stdout);
    assert!(
        ambig_err.contains("cap-ambig") && ambig_err.contains("unknown_outcome"),
        "ambiguous stderr must name msg id and reason: {ambig_err}"
    );

    // 4. PUB.INFO retries exhausting timeout during wait/reconnect must name
    //    the last server reason instead of dropping it on reconnect timeout.
    backend.clear_scripts();
    for _ in 0..20 {
        backend.script_publish_info(Err(PublishError::CapacityExhausted));
    }
    let info_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "pub",
            "orders",
            "with-id",
            "--id",
            "pubinfo-cap",
            "--retry-timeout",
            "80ms",
        ],
        None,
    )
    .await;
    let info_err = String::from_utf8_lossy(&info_out.stderr);
    assert_eq!(info_out.status.code(), Some(3), "stderr={info_err}");
    assert!(info_out.stdout.is_empty(), "stdout={:?}", info_out.stdout);
    assert!(
        info_err.contains("capacity_exhausted"),
        "PUB.INFO timeout stderr must name capacity_exhausted: {info_err}"
    );

    handle.shutdown();
    task.await.expect("server task");
}

#[tokio::test]
async fn pub_info_retries_once_more_after_cut_wait_without_reconnect() {
    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x88; 16]);
    let gen_id = GenerationId([0x89; 16]);
    let seed = NKeySeed::generate_user();
    let key_path = write_seed_file(dir.path(), "rw.nk", &seed);
    let key = key_path.to_str().expect("utf8");

    let backend = StubBackend::new(cluster, gen_id);
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // First PUB.INFO answer is recovery_in_progress (no reconnect); the next
    // answer is good. With --retry-timeout 20ms (< 25ms minimum first backoff),
    // the wait is cut to the remaining budget and the query is still tried once
    // more after the wait.
    backend.script_publish_info(Err(PublishError::RecoveryInProgress));
    let out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "pub",
            "orders",
            "after-cut-wait",
            "--id",
            "cut-wait-1",
            "--retry-timeout",
            "20ms",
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
    assert_eq!(backend.record_count("orders"), 1);

    handle.shutdown();
    task.await.expect("server task");
}

#[tokio::test]
async fn cli_queue_list_and_info_text_json_paging_uncounted_errors_and_retries() {
    use autobus_core::id::Slot;
    use autobus_core::ingress::{QueueEntry, QueueInfo, QueuePage};
    use autobus_core::registry::KeyView;
    use autobus_nats::{MAX_QUEUE_LIST_LIMIT, QueueInfoResponse, QueueListResponse};

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x91; 16]);
    let gen_id = GenerationId([0x92; 16]);
    let read_seed = NKeySeed::generate_user();
    let pub_seed = NKeySeed::generate_user();
    let read_key_path = write_seed_file(dir.path(), "read.nk", &read_seed);
    let pub_key_path = write_seed_file(dir.path(), "pub.nk", &pub_seed);
    let read_key = read_key_path.to_str().expect("utf8");
    let pub_key = pub_key_path.to_str().expect("utf8");

    let backend = StubBackend::new(cluster, gen_id);
    let mut view = build_cli_ops_view(cluster, gen_id);
    {
        let keys = Arc::make_mut(&mut view.keys);
        keys.insert(
            read_seed.client_key(),
            KeyView {
                permissions: Permissions::READ,
                name: Some("reader".into()),
                by: None,
                changed: Slot(1),
            },
        );
        keys.insert(
            pub_seed.client_key(),
            KeyView {
                permissions: Permissions::PUBLISH,
                name: Some("publisher".into()),
                by: None,
                changed: Slot(1),
            },
        );
    }
    let shard_count = view.cluster.shard_count;
    backend.set_registry_view(Some(Arc::new(view)));
    backend.grant_key(read_seed.client_key(), Permissions::READ);
    backend.grant_key(pub_seed.client_key(), Permissions::PUBLISH);

    let pos = |off: u64| {
        Position::new(gen_id, Epoch::FIRST, Offset::new(off).expect("off")).expect("pos")
    };
    let q_alpha = QueueName::new("alpha.q").expect("q");
    for off in [1u64, 2, 3] {
        backend.push_record_explicit(
            q_alpha.clone(),
            pos(off),
            1_700_000_000_000 + off,
            None,
            Bytes::new(),
            Bytes::from_static(b"rec"),
        );
    }

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. `queue info` empty and populated (text and --json), plus `--after`.
    let info_empty = run_cli(
        &[
            "--server", &url, "--key", read_key, "queue", "info", "empty.q",
        ],
        None,
    )
    .await;
    assert_eq!(
        info_empty.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&info_empty.stderr)
    );
    let empty_shard =
        autobus_core::hash::shard_of(&QueueName::new("empty.q").expect("q"), shard_count).0;
    let empty_text = String::from_utf8_lossy(&info_empty.stdout);
    assert_eq!(
        empty_text,
        format!(
            "queue: empty.q\nshard: {empty_shard}\nfirst: -\nlast: -\nrecords: 0\nuncounted: 0\n"
        )
    );
    assert!(info_empty.stderr.is_empty());

    let info_empty_json = run_cli(
        &[
            "--server", &url, "--key", read_key, "--json", "queue", "info", "empty.q",
        ],
        None,
    )
    .await;
    assert_eq!(info_empty_json.status.code(), Some(0));
    let empty_raw = String::from_utf8_lossy(&info_empty_json.stdout);
    assert!(!empty_raw.contains("\"first\""));
    assert!(!empty_raw.contains("\"last\""));
    assert!(!empty_raw.contains("\"after\""));

    let after_first = pos(1).to_string();
    let info_after = run_cli(
        &[
            "--server",
            &url,
            "--key",
            read_key,
            "queue",
            "info",
            "alpha.q",
            "--after",
            &after_first,
        ],
        None,
    )
    .await;
    assert_eq!(info_after.status.code(), Some(0));
    let after_text = String::from_utf8_lossy(&info_after.stdout);
    assert!(after_text.contains("queue: alpha.q\n"), "out={after_text}");
    assert!(
        after_text.contains(&format!("first: {}\n", pos(1))),
        "out={after_text}"
    );
    assert!(
        after_text.contains(&format!("last: {}\n", pos(3))),
        "out={after_text}"
    );
    assert!(after_text.contains("records: 2\n"), "out={after_text}");
    assert!(
        after_text.contains(&format!("after: {after_first}\n")),
        "out={after_text}"
    );
    assert!(after_text.contains("uncounted: 0\n"), "out={after_text}");

    let info_after_json = run_cli(
        &[
            "--server",
            &url,
            "--key",
            read_key,
            "--json",
            "queue",
            "info",
            "alpha.q",
            "--after",
            &after_first,
        ],
        None,
    )
    .await;
    assert_eq!(info_after_json.status.code(), Some(0));
    let parsed_info: QueueInfoResponse =
        serde_json::from_slice(&info_after_json.stdout).expect("info json");
    assert_eq!(parsed_info.queue, "alpha.q");
    assert_eq!(parsed_info.records, 2);
    assert_eq!(parsed_info.after.as_deref(), Some(after_first.as_str()));

    // 2. `queue info` with uncounted > 0 warns on stderr and still exits 0.
    for is_json in [false, true] {
        backend.script_queue_info(Ok(QueueInfo {
            first: Some(pos(1)),
            last: Some(pos(3)),
            records: 3,
            uncounted: 7,
        }));
        let mut args = vec!["--server", &url, "--key", read_key];
        if is_json {
            args.push("--json");
        }
        args.extend(["queue", "info", "alpha.q"]);
        let out = run_cli(&args, None).await;
        assert_eq!(out.status.code(), Some(0));
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("7")
                && stderr.contains("too low")
                && stderr.contains("no holder")
                && stderr.contains("not recovered")
                && stderr.contains("ask again"),
            "missing uncounted warning: {stderr}"
        );
        if is_json {
            let resp: QueueInfoResponse =
                serde_json::from_slice(&out.stdout).expect("clean json on stdout");
            assert_eq!(resp.uncounted, 7);
        }
    }

    // 3. `queue list` follows multiple pages including an empty middle page,
    //    requests MAX_QUEUE_LIST_LIMIT, takes max uncounted across pages (never
    //    summing), warns on uncounted > 0, and exits 0.
    //    3a. Three pages each reporting uncounted=7 -> combined uncounted is 7.
    let script_pages_with_uncounted = |u1: u64, u2: u64, u3: u64| {
        backend.script_queues(Ok(QueuePage {
            queues: vec![QueueEntry {
                queue: QueueName::new("alpha.q").expect("q"),
                first: pos(1),
                last: pos(3),
                records: 3,
            }],
            next_after: Some(QueueName::new("alpha.q").expect("q")),
            uncounted: u1,
        }));
        backend.script_queues(Ok(QueuePage {
            queues: Vec::new(),
            next_after: Some(QueueName::new("mid.marker").expect("q")),
            uncounted: u2,
        }));
        backend.script_queues(Ok(QueuePage {
            queues: vec![QueueEntry {
                queue: QueueName::new("zeta.q").expect("q"),
                first: pos(10),
                last: pos(15),
                records: 6,
            }],
            next_after: None,
            uncounted: u3,
        }));
    };

    script_pages_with_uncounted(7, 7, 7);
    let list_text = run_cli(
        &["--server", &url, "--key", read_key, "queue", "list"],
        None,
    )
    .await;
    assert_eq!(list_text.status.code(), Some(0));
    let lt_stdout = String::from_utf8_lossy(&list_text.stdout);
    let lt_lines: Vec<&str> = lt_stdout.lines().collect();
    assert_eq!(lt_lines.len(), 3, "out={lt_stdout}");
    assert_eq!(lt_lines[0], "QUEUE\tFIRST\tLAST\tRECORDS");
    assert_eq!(lt_lines[1], format!("alpha.q\t{}\t{}\t3", pos(1), pos(3)));
    assert_eq!(lt_lines[2], format!("zeta.q\t{}\t{}\t6", pos(10), pos(15)));
    let lt_stderr = String::from_utf8_lossy(&list_text.stderr);
    assert!(
        lt_stderr.contains("warning: 7 offset(s)")
            && lt_stderr.contains("too low")
            && lt_stderr.contains("no holder")
            && lt_stderr.contains("not recovered")
            && lt_stderr.contains("ask again"),
        "stderr={lt_stderr}"
    );
    assert_eq!(
        backend.queues_log().first().map(|(_, lim)| *lim),
        Some(MAX_QUEUE_LIST_LIMIT)
    );

    // 3b. Three pages reporting 7, 0, 9 -> combined uncounted is max = 9.
    script_pages_with_uncounted(7, 0, 9);
    let list_json = run_cli(
        &[
            "--server", &url, "--key", read_key, "--json", "queue", "list",
        ],
        None,
    )
    .await;
    assert_eq!(list_json.status.code(), Some(0));
    let parsed_list: QueueListResponse =
        serde_json::from_slice(&list_json.stdout).expect("list json");
    assert_eq!(parsed_list.queues.len(), 2);
    assert_eq!(parsed_list.queues[0].queue, "alpha.q");
    assert_eq!(parsed_list.queues[1].queue, "zeta.q");
    assert_eq!(parsed_list.next_cursor, None);
    assert_eq!(parsed_list.uncounted, 9);
    let lj_stderr = String::from_utf8_lossy(&list_json.stderr);
    assert!(
        lj_stderr.contains("warning: 9 offset(s)") && lj_stderr.contains("too low"),
        "stderr={lj_stderr}"
    );

    // 3c. Non-advancing cursor (next_after == after and next_after < after)
    //     fails with exit 1 and prints nothing to stdout.
    for bad_next in ["beta.q", "alpha.q"] {
        backend.script_queues(Ok(QueuePage {
            queues: vec![QueueEntry {
                queue: QueueName::new("beta.q").expect("q"),
                first: pos(1),
                last: pos(2),
                records: 2,
            }],
            next_after: Some(QueueName::new("beta.q").expect("q")),
            uncounted: 0,
        }));
        backend.script_queues(Ok(QueuePage {
            queues: Vec::new(),
            next_after: Some(QueueName::new(bad_next).expect("q")),
            uncounted: 0,
        }));
        let stuck = run_cli(
            &["--server", &url, "--key", read_key, "queue", "list"],
            None,
        )
        .await;
        assert_eq!(
            stuck.status.code(),
            Some(1),
            "bad_next={bad_next} stderr={}",
            String::from_utf8_lossy(&stuck.stderr)
        );
        assert!(
            stuck.stdout.is_empty(),
            "non-advancing page must not emit partial output: {}",
            String::from_utf8_lossy(&stuck.stdout)
        );
        let stuck_err = String::from_utf8_lossy(&stuck.stderr);
        assert!(
            stuck_err.contains("non-advancing cursor"),
            "stderr={stuck_err}"
        );
    }

    // 4. `queue list` transparently resumes across max_payload-cut pages.
    for i in 0..5u64 {
        let q = QueueName::new(&format!("long-{i:02}.{}", "m".repeat(45))).expect("q");
        backend.push_record_explicit(
            q,
            pos(20 + i),
            1_700_000_000_200 + i,
            None,
            Bytes::new(),
            Bytes::from_static(b"v"),
        );
    }
    backend.set_max_payload(600);
    let cut_out = run_cli(
        &[
            "--server", &url, "--key", read_key, "--json", "queue", "list",
        ],
        None,
    )
    .await;
    assert_eq!(
        cut_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&cut_out.stderr)
    );
    let cut_resp: QueueListResponse = serde_json::from_slice(&cut_out.stdout).expect("cut json");
    assert_eq!(cut_resp.queues.len(), 6);
    assert_eq!(cut_resp.queues[0].queue, "alpha.q");
    assert_eq!(cut_resp.next_cursor, None);
    assert!(cut_out.stderr.is_empty());
    backend.set_max_payload(1 << 20);

    // 5. Permission denied (exit 4), invalid args/cursor (exit 2),
    //    HistoryUnavailable (exit 1), transient Unavailable retry (exit 0),
    //    persistent Unavailable timeout (exit 3).
    let no_perm_list = run_cli(&["--server", &url, "--key", pub_key, "queue", "list"], None).await;
    assert_eq!(no_perm_list.status.code(), Some(4));
    let no_perm_info = run_cli(
        &[
            "--server", &url, "--key", pub_key, "queue", "info", "alpha.q",
        ],
        None,
    )
    .await;
    assert_eq!(no_perm_info.status.code(), Some(4));

    let bad_q = run_cli(
        &[
            "--server", &url, "--key", read_key, "queue", "info", "bad.*",
        ],
        None,
    )
    .await;
    assert_eq!(bad_q.status.code(), Some(2));
    let bad_cur = run_cli(
        &[
            "--server",
            &url,
            "--key",
            read_key,
            "queue",
            "info",
            "alpha.q",
            "--after",
            "not-a-cursor",
        ],
        None,
    )
    .await;
    assert_eq!(bad_cur.status.code(), Some(2));

    backend.script_queue_info(Err(ReadError::InvalidCursor));
    let server_bad_cur = run_cli(
        &[
            "--server", &url, "--key", read_key, "queue", "info", "alpha.q",
        ],
        None,
    )
    .await;
    assert_eq!(server_bad_cur.status.code(), Some(2));

    backend.script_queue_info(Err(ReadError::HistoryUnavailable));
    let hist_out = run_cli(
        &[
            "--server", &url, "--key", read_key, "queue", "info", "alpha.q",
        ],
        None,
    )
    .await;
    assert_eq!(hist_out.status.code(), Some(1));

    // Transient Unavailable retries and succeeds for both info and list.
    backend.script_queue_info(Err(ReadError::Unavailable));
    let retry_info = run_cli(
        &[
            "--server", &url, "--key", read_key, "queue", "info", "alpha.q",
        ],
        None,
    )
    .await;
    assert_eq!(retry_info.status.code(), Some(0));

    backend.script_queues(Err(ReadError::Unavailable));
    let retry_list = run_cli(
        &["--server", &url, "--key", read_key, "queue", "list"],
        None,
    )
    .await;
    assert_eq!(retry_list.status.code(), Some(0));

    // Persistent Unavailable exhausts --timeout 1s and exits 3.
    for _ in 0..16 {
        backend.script_queues(Err(ReadError::Unavailable));
    }
    let unavail_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            read_key,
            "--timeout",
            "1s",
            "queue",
            "list",
        ],
        None,
    )
    .await;
    assert_eq!(unavail_out.status.code(), Some(3));

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn ops_cli_uncertain_retry_changed_and_no_answer_messages() {
    use autobus_core::id::{ReplicaId, Slot};
    use autobus_core::ingress::AdminError;
    use autobus_core::registry::{KeyAuthor, KeyView, Rejected, VoterChange};

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x95; 16]);
    let gen_id = GenerationId([0x96; 16]);
    let admin_seed = NKeySeed::generate_user();
    let admin_key_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin = admin_key_path.to_str().expect("utf8");

    let backend = StubBackend::new(cluster, gen_id);
    let mut view = build_cli_ops_view(cluster, gen_id);
    Arc::make_mut(&mut view.keys).insert(
        admin_seed.client_key(),
        KeyView {
            permissions: Permissions::ALL,
            name: Some("admin".into()),
            by: None,
            changed: Slot(1),
        },
    );
    backend.set_registry_view(Some(Arc::new(view)));
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.set_finalize_voters_on_apply(true);

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. `node promote`: server applies the change, finalizes the voter set
    //    (advancing elected_slot 30 -> 31), and loses the first answer
    //    (UnknownOutcome). The retry sends expect=30 and gets Rejected::Changed;
    //    the CLI must NOT say "by someone else" and MUST warn that an earlier
    //    try of this command may have made the change.
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let prom_changed = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "node",
            "promote",
            "4",
        ],
        None,
    )
    .await;
    assert_eq!(prom_changed.status.code(), Some(1));
    let prom_err = String::from_utf8_lossy(&prom_changed.stderr);
    assert!(
        !prom_err.contains("someone else"),
        "must not blame someone else: {prom_err}"
    );
    assert!(
        prom_err.contains("current slot is 51")
            && prom_err.contains("earlier try of this command")
            && prom_err.contains("may have made the change")
            && prom_err.contains("look before you try again"),
        "stderr={prom_err}"
    );
    assert_eq!(backend.recorded_admin_commands().len(), 2);

    // 2. `node demote`: server applies + finalizes voters and drops the
    //    connection (lost answer via disconnect). Retry gets Rejected::Changed;
    //    same honest message without blaming someone else.
    backend.clear_admin_commands();
    backend.script_admin_apply_then_close(handle.clone());
    let dem_changed = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "node",
            "demote",
            "3",
        ],
        None,
    )
    .await;
    assert_eq!(dem_changed.status.code(), Some(1));
    let dem_err = String::from_utf8_lossy(&dem_changed.stderr);
    assert!(
        !dem_err.contains("someone else"),
        "must not blame someone else: {dem_err}"
    );
    assert!(
        dem_err.contains("earlier try of this command")
            && dem_err.contains("may have made the change"),
        "stderr={dem_err}"
    );
    assert_eq!(backend.recorded_admin_commands().len(), 2);

    // 3. `cluster cancel-voters`: server applies cancel, clears the pending
    //    change, and loses the answer; retry gets Rejected::Changed and warns
    //    about the earlier try rather than blaming someone else.
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut v.cluster).change = Some(VoterChange {
            requested: Slot(99),
            voters: vec![ReplicaId(1), ReplicaId(2)],
            effective: None,
            cancelled: false,
        });
        backend.set_registry_view(Some(Arc::new(v)));
    }
    backend.clear_admin_commands();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let cancel_changed = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "cluster",
            "cancel-voters",
        ],
        None,
    )
    .await;
    assert_eq!(cancel_changed.status.code(), Some(1));
    let cancel_err = String::from_utf8_lossy(&cancel_changed.stderr);
    assert!(
        !cancel_err.contains("someone else"),
        "must not blame someone else: {cancel_err}"
    );
    assert!(
        cancel_err.contains("earlier try of this command")
            && cancel_err.contains("may have made the change"),
        "stderr={cancel_err}"
    );

    // 4. Genuine concurrent `Rejected::Changed` on the very first try (no
    //    uncertain prior try) still reports "changed by someone else".
    backend.script_admin(Ok(Err(Rejected::Changed { current: Slot(77) })));
    let genuine_changed = run_cli(
        &["--server", &url, "--key", admin, "node", "drain", "4"],
        None,
    )
    .await;
    assert_eq!(genuine_changed.status.code(), Some(1));
    let genuine_err = String::from_utf8_lossy(&genuine_changed.stderr);
    assert!(
        genuine_err.contains("changed by someone else")
            && genuine_err.contains("current slot is 77"),
        "stderr={genuine_err}"
    );

    // 5. No answer at all on a changing command: every try times out before any
    //    server reply -> exit 1 with warning that the change may have been made.
    backend.set_admin_delay(Duration::from_secs(2));
    let no_answer = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "400ms",
            "node",
            "drain",
            "4",
        ],
        None,
    )
    .await;
    backend.set_admin_delay(Duration::ZERO);
    assert_eq!(no_answer.status.code(), Some(1));
    let no_ans_err = String::from_utf8_lossy(&no_answer.stderr);
    assert!(
        no_ans_err.contains("request timed out")
            && no_ans_err.contains("no answer arrived")
            && no_ans_err.contains("may have been made")
            && no_ans_err.contains("look before you try again"),
        "stderr={no_ans_err}"
    );

    // 6. No answer at all on `--dry-run`: never mutates state, so exits 3 with
    //    bare timeout and NO "may have been made" warning.
    backend.set_rehearse_delay(Duration::from_secs(2));
    let dry_no_answer = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "400ms",
            "node",
            "drain",
            "4",
            "--dry-run",
        ],
        None,
    )
    .await;
    backend.set_rehearse_delay(Duration::ZERO);
    assert_eq!(dry_no_answer.status.code(), Some(3));
    let dry_err = String::from_utf8_lossy(&dry_no_answer.stderr);
    assert!(
        dry_err.contains("request timed out") && !dry_err.contains("may have been made"),
        "stderr={dry_err}"
    );

    // 7. Self-revoking admin key whose first answer is lost (`UnknownOutcome`):
    //    try 1 applies and removes the key, so try 2 is refused with `not_admin`
    //    (403, exit 4). The CLI MUST warn that an earlier try got no clear
    //    answer and may have made the change.
    let second_admin_seed = NKeySeed::generate_user();
    let second_admin_path = write_seed_file(dir.path(), "admin2.nk", &second_admin_seed);
    let second_admin = second_admin_path.to_str().expect("utf8");
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut v.keys).insert(
            second_admin_seed.client_key(),
            KeyView {
                permissions: Permissions::ALL,
                name: Some("temp-admin".into()),
                by: Some(KeyAuthor::Admin(admin_seed.client_key())),
                changed: Slot(2),
            },
        );
        backend.set_registry_view(Some(Arc::new(v)));
        backend.grant_key(second_admin_seed.client_key(), Permissions::ALL);
    }
    backend.clear_admin_commands();
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let self_rev_lost = run_cli(
        &[
            "--server",
            &url,
            "--key",
            second_admin,
            "--timeout",
            "3s",
            "key",
            "revoke",
            &second_admin_seed.public_key(),
        ],
        None,
    )
    .await;
    assert_eq!(self_rev_lost.status.code(), Some(4));
    let self_rev_err = String::from_utf8_lossy(&self_rev_lost.stderr);
    assert!(
        self_rev_err.contains("earlier try of this command")
            && self_rev_err.contains("may have made the change")
            && self_rev_err.contains("look before you try again"),
        "stderr={self_rev_err}"
    );

    // 8. Reconnect failing with `ClientError::Auth` after a disconnect on a
    //    changing command (e.g. caller's key revoked between try 1 and
    //    reconnect): exits 4 and still warns that the earlier try may have made
    //    the change.
    let third_admin_seed = NKeySeed::generate_user();
    let third_admin_path = write_seed_file(dir.path(), "admin3.nk", &third_admin_seed);
    let third_admin = third_admin_path.to_str().expect("utf8");
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut v.keys).insert(
            third_admin_seed.client_key(),
            KeyView {
                permissions: Permissions::ALL,
                name: Some("third-admin".into()),
                by: Some(KeyAuthor::Admin(admin_seed.client_key())),
                changed: Slot(3),
            },
        );
        backend.set_registry_view(Some(Arc::new(v)));
        backend.grant_key(third_admin_seed.client_key(), Permissions::ALL);
    }
    backend.script_admin_apply_then_revoke(handle.clone());
    let auth_after_disc = run_cli(
        &[
            "--server",
            &url,
            "--key",
            third_admin,
            "--timeout",
            "3s",
            "node",
            "drain",
            "4",
        ],
        None,
    )
    .await;
    assert_eq!(auth_after_disc.status.code(), Some(4));
    let auth_err = String::from_utf8_lossy(&auth_after_disc.stderr);
    assert!(
        auth_err.contains("earlier try of this command")
            && auth_err.contains("may have made the change")
            && auth_err.contains("look before you try again"),
        "stderr={auth_err}"
    );

    // 9. Special-cased refusal formatters in `report_client_error` (`node block`
    //    + `change_pending`, and `unsafe` concerns) also keep the warning after
    //    an uncertain try.
    backend.script_admin(Err(AdminError::UnknownOutcome));
    backend.script_admin(Ok(Err(Rejected::ChangePending)));
    let block_pending = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "node",
            "block",
            "4",
        ],
        None,
    )
    .await;
    assert_eq!(block_pending.status.code(), Some(1));
    let block_err = String::from_utf8_lossy(&block_pending.stderr);
    assert!(
        block_err.contains("voter reconfiguration is already pending")
            && block_err.contains("earlier try of this command")
            && block_err.contains("may have made the change"),
        "stderr={block_err}"
    );

    backend.script_admin(Err(AdminError::UnknownOutcome));
    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![autobus_core::registry::Concern::NoSequencer],
    })));
    let unsafe_after_uncertain = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "3s",
            "node",
            "drain",
            "4",
        ],
        None,
    )
    .await;
    assert_eq!(unsafe_after_uncertain.status.code(), Some(1));
    let unsafe_err = String::from_utf8_lossy(&unsafe_after_uncertain.stderr);
    assert!(
        unsafe_err.contains("earlier try of this command")
            && unsafe_err.contains("may have made the change"),
        "stderr={unsafe_err}"
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_config_set_explains_out_of_range_settings_and_defers_to_registry() {
    use autobus_core::id::Slot;
    use autobus_core::registry::{Applied, KeyView};

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x97; 16]);
    let gen_id = GenerationId([0x98; 16]);
    let admin_seed = NKeySeed::generate_user();
    let admin_key = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin = admin_key.to_str().expect("utf8");

    let backend = StubBackend::new(cluster, gen_id);
    let mut view = build_cli_ops_view(cluster, gen_id);
    Arc::make_mut(&mut view.keys).insert(
        admin_seed.client_key(),
        KeyView {
            permissions: Permissions::ALL,
            name: Some("admin".into()),
            by: None,
            changed: Slot(1),
        },
    );
    backend.set_registry_view(Some(Arc::new(view)));
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    for (args, expected) in [
        (
            &["config", "set", "--replication", "2"][..],
            "replication is either 1 or 3",
        ),
        (
            &["config", "set", "--node-timeout", "500ms"][..],
            "node_timeout_ms is from 1000 to 86400000",
        ),
        (
            &["config", "set", "--node-timeout", "2s", "--dry-run"][..],
            "liveness_interval_ms is from 100 to 666",
        ),
        (
            &["config", "set", "--tick-interval", "60001ms"][..],
            "max_tick_delta_ms is from 60001 to 86400000",
        ),
        (
            &["config", "set", "--retention", "120s"][..],
            "retention_ms is at least 120001",
        ),
    ] {
        let mut argv = vec!["--server", &url, "--key", admin];
        argv.extend_from_slice(args);
        let out = run_cli(&argv, None).await;
        assert_eq!(out.status.code(), Some(2), "args={args:?}");
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains(expected),
            "args={args:?} expected={expected:?} stderr={stderr}"
        );
    }

    // The CLI asks the registry without blocking locally: if a newer cluster
    // accepts a timer outside the old ranges, the command succeeds.
    backend.clear_admin_commands();
    backend.script_admin(Ok(Ok(Applied::SetConfig { changed: Slot(99) })));
    let accepted = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "config",
            "set",
            "--node-timeout",
            "500ms",
        ],
        None,
    )
    .await;
    assert_eq!(
        accepted.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&accepted.stderr)
    );
    assert_eq!(backend.recorded_admin_commands().len(), 1);

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_force_end_cut_off_epochs_and_non_member_holders_across_generations() {
    use std::collections::BTreeMap;

    use autobus_core::id::{
        Epoch, EpochKey, Incarnation, NodeId, Offset, ReplicaId, ShardId, Slot,
    };
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{
        ClusterView, Decision, EpochEvidence, EpochView, FenceReceipt, KeyView, Location,
        MemberEvidence, NodeState, NodeView, Phase, RegistryView, Settings, ShardView,
        StopEvidence, TailReport,
    };

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x99; 16]);
    let gen1 = GenerationId([0x9a; 16]);
    let gen2 = GenerationId([0x9b; 16]);
    let admin_seed = NKeySeed::generate_user();
    let admin_key = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin = admin_key.to_str().expect("utf8");

    let off = |v: u64| Offset::new(v).expect("offset");
    let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
    let inc = |generation: GenerationId, node: u64, slot: u64| Incarnation {
        generation,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };
    let mk_fence = |key: EpochKey, member: Incarnation, answered_by: Incarnation| FenceReceipt {
        key,
        member,
        answered_by,
        applied: Slot(58),
    };

    let mut nodes = BTreeMap::new();
    for (id, boot_slot, up, state) in [
        (1u64, 51u64, true, NodeState::Active),
        (2, 12, false, NodeState::Blocked),
        (3, 53, true, NodeState::Active),
        (5, 55, false, NodeState::Active),
    ] {
        nodes.insert(
            NodeId(id),
            NodeView {
                url: format!("ws://127.0.0.1:{}", 18_200 + id),
                weight: 10,
                state,
                changed: Slot(50),
                up,
                boot: Some(Slot(boot_slot)),
                stopped: !up,
                ..plain_node(id)
            },
        );
    }

    // Shard 0: cut-off gen1 Fenced epoch with clean survivor (tail=100, committed=60).
    let k0 = EpochKey {
        generation: gen1,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let s0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(15),
            superseded: Some(Slot(50)),
            phase: Phase::Fenced,
            last_transition_ms: 1_000,
            fenced: vec![NodeId(1), NodeId(3)],
            committed_prefix: off(50),
            durable: vec![off(100), Offset::ZERO, off(80)],
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(mk_fence(k0, inc(gen1, 1, 11), inc(gen2, 1, 51))),
                        tail: Some(TailReport {
                            clean: true,
                            floor: Offset::ZERO,
                            tail: off(100),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(60),
                            retained_bytes: 10_000,
                            newest_ms: 0,
                        }),
                        reported_by: Some(Slot(51)),
                    },
                    MemberEvidence::default(),
                    MemberEvidence {
                        fence: Some(mk_fence(k0, inc(gen1, 3, 13), inc(gen2, 3, 53))),
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(80),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(50),
                            retained_bytes: 8_000,
                            newest_ms: 0,
                        }),
                        reported_by: Some(Slot(53)),
                    },
                ],
                stop: Some(StopEvidence::Recovery {
                    generation: gen2,
                    was_open: false,
                }),
                ..EpochEvidence::default()
            }),
            ..plain_epoch(
                k0,
                inc(gen1, 2, 12),
                vec![inc(gen1, 1, 11), inc(gen1, 2, 12), inc(gen1, 3, 13)],
            )
        })],
        high_water: Epoch::new(1),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    // Shard 1: cut-off empty gen1 Fenced epoch.
    let k1 = EpochKey {
        generation: gen1,
        shard: ShardId(1),
        epoch: Epoch::FIRST,
    };
    let s1 = Arc::new(ShardView {
        shard: ShardId(1),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(15),
            superseded: Some(Slot(50)),
            phase: Phase::Fenced,
            last_transition_ms: 1_000,
            fenced: vec![NodeId(1), NodeId(3)],
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(mk_fence(k1, inc(gen1, 1, 11), inc(gen2, 1, 51))),
                        tail: Some(TailReport {
                            clean: true,
                            floor: Offset::ZERO,
                            tail: Offset::ZERO,
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: Offset::ZERO,
                            retained_bytes: 0,
                            newest_ms: 0,
                        }),
                        reported_by: Some(Slot(51)),
                    },
                    MemberEvidence::default(),
                    MemberEvidence {
                        fence: Some(mk_fence(k1, inc(gen1, 3, 13), inc(gen2, 3, 53))),
                        tail: Some(TailReport {
                            clean: true,
                            floor: Offset::ZERO,
                            tail: Offset::ZERO,
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: Offset::ZERO,
                            retained_bytes: 0,
                            newest_ms: 0,
                        }),
                        reported_by: Some(Slot(53)),
                    },
                ],
                stop: Some(StopEvidence::Recovery {
                    generation: gen2,
                    was_open: false,
                }),
                ..EpochEvidence::default()
            }),
            ..plain_epoch(
                k1,
                inc(gen1, 2, 12),
                vec![inc(gen1, 1, 11), inc(gen1, 2, 12), inc(gen1, 3, 13)],
            )
        })],
        high_water: Epoch::new(1),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    // Shard 2: gen1 Decided epoch where non-member node 5 (gen2:5:55) solely holds 41..=60.
    let k2 = EpochKey {
        generation: gen1,
        shard: ShardId(2),
        epoch: Epoch::FIRST,
    };
    let s2 = Arc::new(ShardView {
        shard: ShardId(2),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(15),
            superseded: Some(Slot(30)),
            phase: Phase::Decided,
            last_transition_ms: 1_000,
            fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
            committed_prefix: off(40),
            durable: vec![off(40), off(40), off(40)],
            stopped: true,
            decision: Some(Decision {
                decided_at: Slot(32),
                version: 0,
                end: off(60),
                losses: Vec::new(),
                sources: vec![Location {
                    node: NodeId(1),
                    range: range(1, 40),
                }],
                retained_bytes: Some(6_000),
            }),
            locations: vec![Location {
                node: NodeId(5),
                range: range(41, 60),
            }],
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: None,
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(40),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(40),
                            retained_bytes: 4_000,
                            newest_ms: 0,
                        }),
                        reported_by: Some(Slot(31)),
                    },
                    MemberEvidence {
                        fence: None,
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(40),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(40),
                            retained_bytes: 4_000,
                            newest_ms: 0,
                        }),
                        reported_by: Some(Slot(31)),
                    },
                    MemberEvidence {
                        fence: None,
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(40),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(40),
                            retained_bytes: 4_000,
                            newest_ms: 0,
                        }),
                        reported_by: Some(Slot(31)),
                    },
                ],
                stop: Some(StopEvidence::Recovery {
                    generation: gen2,
                    was_open: false,
                }),
                ..EpochEvidence::default()
            }),
            ..plain_epoch(
                k2,
                inc(gen1, 1, 11),
                vec![inc(gen1, 1, 11), inc(gen1, 2, 12), inc(gen1, 3, 13)],
            )
        })],
        high_water: Epoch::new(1),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    let mut keys = BTreeMap::new();
    keys.insert(
        admin_seed.client_key(),
        KeyView {
            permissions: Permissions::ALL,
            name: Some("admin".into()),
            by: None,
            changed: Slot(1),
        },
    );
    let view = RegistryView {
        applied: Slot(60),
        time_ms: 30_000,
        tick_seq: 10,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen1, gen2],
            begins: vec![Slot(0), Slot(50)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 3,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            configured: Slot(1),
            voters: vec![ReplicaId(1), ReplicaId(3)],
            elected: Slot(50),
            change: None,
            rebalance: None,
            settings: Settings::default(),
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(keys),
        tokens: Arc::new(BTreeMap::new()),
        shards: vec![s0, s1, s2],
    };

    let backend = StubBackend::new(cluster, gen2);
    backend.set_registry_view(Some(Arc::new(view)));
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    let gen1_s = gen1.to_string();
    let n2 = inc(gen1, 2, 12).to_string();
    let n5 = inc(gen2, 5, 55).to_string();

    // 1. Single-shard CLI review + apply on cut-off empty shard 1.
    let empty_rev = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "1",
            "--generation",
            &gen1_s,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--gone",
            &n2,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(empty_rev.status.code(), Some(2));
    let empty_stderr = String::from_utf8_lossy(&empty_rev.stderr);
    let empty_tok = format!("shard-1/{gen1_s}/e1:fenced:end=0:losses=1:end:gone=2:12");
    assert!(
        empty_stderr.contains("end: 0") && empty_stderr.contains(&empty_tok),
        "stderr={empty_stderr}"
    );
    let empty_apply = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "1",
            "--generation",
            &gen1_s,
            "--epoch",
            "1",
            "--expected-state",
            "fenced",
            "--gone",
            &n2,
            "--accept-loss",
            "--confirm-force-end",
            &empty_tok,
        ],
        None,
    )
    .await;
    assert_eq!(
        empty_apply.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&empty_apply.stderr)
    );

    // 2. Destroyed-node plan CLI generate + apply for node 2 ends cut-off clean-survivor shard 0
    //    at proved end=60, losses=[61:end].
    let plan2_path = dir.path().join("plan2.json");
    let plan2_str = plan2_path.to_str().expect("utf8");
    let gen_plan2 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "--destroyed-node",
            &n2,
            "--dry-run",
            "--plan-out",
            plan2_str,
        ],
        None,
    )
    .await;
    assert_eq!(
        gen_plan2.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&gen_plan2.stderr)
    );
    let plan2_stdout = String::from_utf8_lossy(&gen_plan2.stdout);
    assert!(
        plan2_stdout.contains("plan shard 0") && plan2_stdout.contains("61:end"),
        "stdout={plan2_stdout}"
    );
    let apply_plan2 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "--plan",
            plan2_str,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(
        apply_plan2.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&apply_plan2.stderr)
    );

    // 3. Destroyed-node plan CLI generate + apply for non-member node 5 (booted in gen2)
    //    validates and applies the earlier-generation gen1 stretch 41:60 on shard 2.
    let plan5_path = dir.path().join("plan5.json");
    let plan5_str = plan5_path.to_str().expect("utf8");
    let gen_plan5 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "--destroyed-node",
            &n5,
            "--dry-run",
            "--plan-out",
            plan5_str,
        ],
        None,
    )
    .await;
    assert_eq!(
        gen_plan5.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&gen_plan5.stderr)
    );
    let apply_plan5 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "--plan",
            plan5_str,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(
        apply_plan5.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&apply_plan5.stderr)
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_force_end_plan_handles_recovered_epochs_and_confirm_stop_prerequisite() {
    use autobus_core::id::{
        Epoch, EpochKey, Incarnation, NodeId, Offset, ReplicaId, ShardId, Slot,
    };
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{
        ClusterView, Decision, EpochEvidence, EpochView, KeyView, Location, MemberEvidence,
        NodeState, NodeView, Phase, RegistryView, Settings, ShardView, StopEvidence,
    };
    use std::collections::BTreeMap;

    let dir = tempdir().expect("tempdir");
    let admin_seed = NKeySeed::generate_user();
    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin = admin_path.to_str().expect("utf8");

    let cluster = ClusterId([0xd1; 16]);
    let gen1 = GenerationId([0xd2; 16]);
    let gen2 = GenerationId([0xd3; 16]);
    let off = |n: u64| Offset::new(n).expect("offset");
    let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
    let inc = |g: GenerationId, node: u64, slot: u64| Incarnation {
        generation: g,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };

    let n2_g1 = inc(gen1, 2, 12);
    let n3_g2 = inc(gen2, 3, 53);

    let mut nodes = BTreeMap::new();
    for (id, boot_slot, up, state) in [
        (1u64, 51u64, true, NodeState::Active),
        (2, 12, false, NodeState::Blocked),
        (3, 53, true, NodeState::Active),
    ] {
        nodes.insert(
            NodeId(id),
            NodeView {
                url: format!("wss://n{id}.example.com:7422"),
                weight: 10,
                state,
                changed: Slot(50),
                up,
                boot: Some(Slot(boot_slot)),
                stopped: !up,
                ..plain_node(id)
            },
        );
    }

    // Shard 0: pre-disaster recovered epoch (stopped=true, StopEvidence::Recovery)
    // with 11..=30 solely on destroyed node 2 (live node 1 holds 1..=10).
    let s0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(15),
            superseded: Some(Slot(30)),
            phase: Phase::Recovered,
            last_transition_ms: 1_000,
            committed_prefix: off(30),
            durable: vec![off(10), off(30)],
            stopped: true,
            decision: Some(Decision {
                decided_at: Slot(32),
                version: 0,
                end: off(30),
                losses: Vec::new(),
                sources: vec![
                    Location {
                        node: NodeId(1),
                        range: range(1, 10),
                    },
                    Location {
                        node: NodeId(2),
                        range: range(1, 30),
                    },
                ],
                retained_bytes: Some(3_000),
            }),
            recovered: Some(Slot(35)),
            locations: vec![
                Location {
                    node: NodeId(1),
                    range: range(1, 10),
                },
                Location {
                    node: NodeId(2),
                    range: range(1, 30),
                },
            ],
            evidence: Arc::new(EpochEvidence {
                members: vec![MemberEvidence::default(); 2],
                stop: Some(StopEvidence::Recovery {
                    generation: gen2,
                    was_open: false,
                }),
                ..EpochEvidence::default()
            }),
            ..plain_epoch(
                EpochKey {
                    generation: gen1,
                    shard: ShardId(0),
                    epoch: Epoch::FIRST,
                },
                inc(gen1, 1, 11),
                vec![inc(gen1, 1, 11), n2_g1],
            )
        })],
        high_water: Epoch::new(1),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    // Shard 1: running-generation recovered epoch (stopped=false) solely on node 2 ->
    // plan includes entry with confirm-stop note; applying before confirm-stop fails
    // shard 1 with stop_required (while shard 0 applies); after confirm-stop, re-applying
    // the exact same plan skips shard 0 and applies shard 1 cleanly.
    let s1 = Arc::new(ShardView {
        shard: ShardId(1),
        current: None,
        epochs: vec![Arc::new(EpochView {
            created: Slot(55),
            superseded: Some(Slot(58)),
            phase: Phase::Recovered,
            last_transition_ms: 2_000,
            committed_prefix: off(20),
            durable: vec![off(20), Offset::ZERO],
            decision: Some(Decision {
                decided_at: Slot(59),
                version: 0,
                end: off(20),
                losses: Vec::new(),
                sources: vec![Location {
                    node: NodeId(2),
                    range: range(1, 20),
                }],
                retained_bytes: Some(2_000),
            }),
            recovered: Some(Slot(60)),
            locations: vec![Location {
                node: NodeId(2),
                range: range(1, 20),
            }],
            evidence: Arc::new(EpochEvidence {
                members: vec![MemberEvidence::default(); 2],
                stop: None,
                ..EpochEvidence::default()
            }),
            ..plain_epoch(
                EpochKey {
                    generation: gen2,
                    shard: ShardId(1),
                    epoch: Epoch::FIRST,
                },
                n3_g2,
                vec![n2_g1, n3_g2],
            )
        })],
        high_water: Epoch::new(1),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    let mut keys = BTreeMap::new();
    keys.insert(
        admin_seed.client_key(),
        KeyView {
            permissions: Permissions::ALL,
            name: Some("admin".into()),
            by: None,
            changed: Slot(1),
        },
    );
    let view = RegistryView {
        applied: Slot(65),
        time_ms: 30_000,
        tick_seq: 10,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen1, gen2],
            begins: vec![Slot(0), Slot(50)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 2,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            configured: Slot(1),
            voters: vec![ReplicaId(1), ReplicaId(3)],
            elected: Slot(50),
            change: None,
            rebalance: None,
            settings: Settings::default(),
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(keys),
        tokens: Arc::new(BTreeMap::new()),
        shards: vec![s0, s1],
    };

    let backend = StubBackend::new(cluster, gen2);
    backend.set_registry_view(Some(Arc::new(view)));
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    let plan_path = dir.path().join("recovered-plan.json");
    let plan_str = plan_path.to_str().expect("utf8");
    let n2_str = n2_g1.to_string();
    let gen_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "--destroyed-node",
            &n2_str,
            "--dry-run",
            "--plan-out",
            plan_str,
        ],
        None,
    )
    .await;
    assert_eq!(
        gen_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&gen_out.stderr)
    );
    let gen_stdout = String::from_utf8_lossy(&gen_out.stdout);
    assert!(
        gen_stdout.contains("state=recovered (v0)")
            && gen_stdout.contains("11:30")
            && gen_stdout.contains("confirm-stop")
            && gen_stdout.contains(&n3_g2.to_string()),
        "stdout={gen_stdout}"
    );

    // Apply BEFORE confirm-stop: shard 0 applies, shard 1 fails with stop_required.
    let apply_before = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "shard",
            "force-end",
            "--plan",
            plan_str,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(apply_before.status.code(), Some(1));
    let before_json: serde_json::Value =
        serde_json::from_slice(&apply_before.stdout).expect("before json");
    assert_eq!(before_json["applied"], 1);
    assert_eq!(before_json["failed"], 1);
    assert_eq!(before_json["outcomes"][0]["status"], "applied");
    assert_eq!(before_json["outcomes"][1]["status"], "failed");

    // Record confirm-stop on shard 1, then re-apply the exact same plan file:
    // shard 0 is skipped (already advanced) and shard 1 applies cleanly!
    let confirm = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "confirm-stop",
            "1",
            "--generation",
            &gen2.to_string(),
            "--epoch",
            "1",
            "--sequencer",
            &n3_g2.to_string(),
            "--confirm-fenced",
            "--reason",
            "verified externally fenced",
        ],
        None,
    )
    .await;
    assert_eq!(
        confirm.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&confirm.stderr)
    );

    let apply_after = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "shard",
            "force-end",
            "--plan",
            plan_str,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(
        apply_after.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&apply_after.stderr)
    );
    let after_json: serde_json::Value =
        serde_json::from_slice(&apply_after.stdout).expect("after json");
    // Shard 0 replays idempotently via its plan request_id and shard 1 now applies.
    assert_eq!(after_json["applied"], 2);
    assert_eq!(after_json["skipped"], 0);
    assert_eq!(after_json["failed"], 0);
    let final_view = backend.registry_view_snapshot().expect("final view");
    let final_s0 = final_view.shards[0].epochs[0]
        .decision
        .as_ref()
        .expect("s0 decision");
    let final_s1 = final_view.shards[1].epochs[0]
        .decision
        .as_ref()
        .expect("s1 decision");
    assert_eq!(final_s0.version, 1);
    assert_eq!(final_s1.version, 1);
    assert!(final_view.shards[1].epochs[0].stopped);

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_cluster_admit_clients_info_admins_only_and_destroyed_node_list() {
    use autobus_core::id::{NodeId, ReplicaId, Slot};
    use autobus_core::registry::{
        ClusterView, KeyView, NodeState, NodeView, RegistryView, Settings,
    };
    use std::collections::{BTreeMap, BTreeSet};

    let dir = tempdir().expect("tempdir");
    let admin_seed = NKeySeed::generate_user();
    let app_seed = NKeySeed::generate_user();
    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let app_path = write_seed_file(dir.path(), "app.nk", &app_seed);
    let admin = admin_path.to_str().expect("utf8");
    let app = app_path.to_str().expect("utf8");

    let cluster = ClusterId([0xe1; 16]);
    let gen1 = GenerationId([0xe2; 16]);
    let gen2 = GenerationId([0xe3; 16]);

    let mut nodes = BTreeMap::new();
    for (id, boot_slot, up, state) in [
        (1u64, 51u64, true, NodeState::Active),
        (2, 12, false, NodeState::Blocked),
        (4, 54, false, NodeState::Blocked),
    ] {
        nodes.insert(
            NodeId(id),
            NodeView {
                url: format!("wss://n{id}.example.com:7422"),
                weight: 10,
                state,
                changed: Slot(50),
                up,
                boot: Some(Slot(boot_slot)),
                stopped: !up,
                ..plain_node(id)
            },
        );
    }

    let mut keys = BTreeMap::new();
    keys.insert(
        admin_seed.client_key(),
        KeyView {
            permissions: Permissions::ALL,
            name: Some("root".into()),
            by: None,
            changed: Slot(1),
        },
    );
    keys.insert(
        app_seed.client_key(),
        KeyView {
            permissions: Permissions::PUBLISH.union(Permissions::READ),
            name: Some("worker".into()),
            by: Some(autobus_core::registry::KeyAuthor::Admin(
                admin_seed.client_key(),
            )),
            changed: Slot(2),
        },
    );

    let destroyed: BTreeSet<NodeId> = [NodeId(2)].into_iter().collect();
    let view = RegistryView {
        applied: Slot(60),
        time_ms: 30_000,
        tick_seq: 10,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen1, gen2],
            begins: vec![Slot(0), Slot(50)],
            destroyed,
            admins_only: true,
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            configured: Slot(1),
            voters: vec![ReplicaId(1)],
            elected: Slot(50),
            change: None,
            rebalance: None,
            settings: Settings::default(),
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(keys),
        tokens: Arc::new(BTreeMap::new()),
        shards: Vec::new(),
    };

    let backend = StubBackend::new(cluster, gen2);
    backend.set_registry_view(Some(Arc::new(view)));
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(
        app_seed.client_key(),
        Permissions::PUBLISH.union(Permissions::READ),
    );
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. Both `info` and `cluster info` report admins_only in text and JSON.
    for cmd in [&["info"][..], &["cluster", "info"][..]] {
        let mut args = vec!["--server", &url, "--key", admin];
        args.extend_from_slice(cmd);
        let text_out = run_cli(&args, None).await;
        assert_eq!(text_out.status.code(), Some(0));
        let stdout = String::from_utf8_lossy(&text_out.stdout);
        assert!(stdout.contains("clients: admins only"), "stdout={stdout}");

        let mut json_args = vec!["--server", &url, "--key", admin, "--json"];
        json_args.extend_from_slice(cmd);
        let json_out = run_cli(&json_args, None).await;
        assert_eq!(json_out.status.code(), Some(0));
        let v: serde_json::Value = serde_json::from_slice(&json_out.stdout).expect("json");
        assert_eq!(v["admins_only"], true);
    }

    // 2. `node list` marks destroyed node 2 as blocked(destroyed) / destroyed:true
    //    while plain blocked node 4 stays blocked / destroyed:false.
    let nl_text = run_cli(&["--server", &url, "--key", admin, "node", "list"], None).await;
    assert_eq!(nl_text.status.code(), Some(0));
    let nl_stdout = String::from_utf8_lossy(&nl_text.stdout);
    assert!(
        nl_stdout.contains("\tblocked(destroyed)\t") && nl_stdout.contains("\tblocked\t"),
        "stdout={nl_stdout}"
    );
    let nl_json = run_cli(
        &["--server", &url, "--key", admin, "--json", "node", "list"],
        None,
    )
    .await;
    assert_eq!(nl_json.status.code(), Some(0));
    let nl_v: serde_json::Value = serde_json::from_slice(&nl_json.stdout).expect("nl json");
    let nodes_arr = nl_v["nodes"].as_array().expect("nodes array");
    assert_eq!(nodes_arr[1]["node_id"], 2);
    assert_eq!(nodes_arr[1]["destroyed"], true);
    assert_eq!(nodes_arr[2]["node_id"], 4);
    assert_eq!(nodes_arr[2]["destroyed"], false);

    // 3. Non-admin client gets retryable exit 3 (not exit 4 Auth) while admins_only holds.
    let non_admin_before = run_cli(
        &["--server", &url, "--key", app, "--timeout", "500ms", "info"],
        None,
    )
    .await;
    assert_eq!(
        non_admin_before.status.code(),
        Some(3),
        "stderr={}",
        String::from_utf8_lossy(&non_admin_before.stderr)
    );

    // 4. `cluster admit-clients` without --yes prints review to stderr and exits 2.
    let review = run_cli(
        &["--server", &url, "--key", admin, "cluster", "admit-clients"],
        None,
    )
    .await;
    assert_eq!(review.status.code(), Some(2));
    let review_err = String::from_utf8_lossy(&review.stderr);
    assert!(
        review_err.contains(&gen2.to_string())
            && review_err.contains("keys revoked")
            && review_err.contains(&app_seed.public_key())
            && review_err.contains("publish,read")
            && review_err.contains("node 2 (destroyed)")
            && review_err.contains("node 4 (blocked)")
            && review_err.contains("--yes"),
        "stderr={review_err}"
    );

    // 5. Wrong generation is refused; --dry-run succeeds without admitting;
    //    --yes admits clients and is idempotent on repeat.
    let wrong_gen = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "cluster",
            "admit-clients",
            "--generation",
            &gen1.to_string(),
            "--yes",
        ],
        None,
    )
    .await;
    assert_eq!(wrong_gen.status.code(), Some(2));

    let dry = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "cluster",
            "admit-clients",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(dry.status.code(), Some(0));

    let admit1 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "cluster",
            "admit-clients",
            "--generation",
            &gen2.to_string(),
            "--yes",
        ],
        None,
    )
    .await;
    assert_eq!(
        admit1.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&admit1.stderr)
    );
    let admit2 = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "cluster",
            "admit-clients",
            "--yes",
        ],
        None,
    )
    .await;
    assert_eq!(admit2.status.code(), Some(0));

    // 6. After admit-clients, `cluster info` text omits `clients: admins only`
    //    (JSON has `admins_only: false`) and the non-admin client succeeds.
    let after_info = run_cli(&["--server", &url, "--key", app, "cluster", "info"], None).await;
    assert_eq!(
        after_info.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&after_info.stderr)
    );
    let after_stdout = String::from_utf8_lossy(&after_info.stdout);
    assert!(
        !after_stdout.contains("clients: admins only"),
        "stdout={after_stdout}"
    );
    let after_json = run_cli(
        &["--server", &url, "--key", app, "--json", "cluster", "info"],
        None,
    )
    .await;
    assert_eq!(after_json.status.code(), Some(0));
    let v_after: serde_json::Value = serde_json::from_slice(&after_json.stdout).expect("json");
    assert_eq!(v_after["admins_only"], false);

    // 7. Unblocking destroyed node 2 explains that it was destroyed and cannot be unblocked.
    let unblock_destroyed = run_cli(
        &["--server", &url, "--key", admin, "node", "unblock", "2"],
        None,
    )
    .await;
    assert_eq!(unblock_destroyed.status.code(), Some(1));
    let unblock_err = String::from_utf8_lossy(&unblock_destroyed.stderr);
    assert!(
        unblock_err.contains("destroyed") && unblock_err.contains("cannot be unblocked"),
        "stderr={unblock_err}"
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_node_info_shows_node_fields_shard_counts_pagination_and_unknown_error() {
    use std::collections::{BTreeMap, BTreeSet};

    use autobus_core::id::{
        EpochKey, Incarnation, NodeId, NodeKey, Paths, ReplicaId, Roles, ShardId, Slot,
    };
    use autobus_core::registry::{
        BinaryVersion, ClusterView, EpochView, NodeState, NodeView, Rebind, RegistryView, Settings,
        ShardView, Suspicion,
    };

    let dir = tempdir().expect("tempdir");
    let gen_id: GenerationId = "5e91aa3f8e6d4920b65a741ac5500cef".parse().expect("gen");
    let backend = StubBackend::new(ClusterId([0x55; 16]), gen_id);
    let admin_seed = NKeySeed::generate_user();
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin = admin_path.to_str().expect("utf8");

    let inc = |node: u64, slot: u64| Incarnation {
        generation: gen_id,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };
    let mk_epoch = |shard: u32, seq: u64, reps: &[u64]| {
        let key = EpochKey {
            shard: ShardId(shard),
            generation: gen_id,
            epoch: Epoch::FIRST,
        };
        let ep = Arc::new(EpochView {
            created: Slot(20),
            last_transition_ms: 2_000,
            ..plain_epoch(
                key,
                inc(seq, 10 + seq),
                reps.iter().map(|&r| inc(r, 10 + r)).collect(),
            )
        });
        (key, ep)
    };

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        NodeView {
            rebind: Some(Rebind {
                operation: [0xaa; 16],
                previous: ReplicaId(9),
            }),
            key: NodeKey([0x11; 32]),
            url: "ws://127.0.0.1:9101".into(),
            zone: Some("az-a".into()),
            weight: 2,
            changed: Slot(4),
            boot: Some(Slot(11)),
            binary: Some(BinaryVersion {
                name: "0.1.0".into(),
                max_cluster: 1,
            }),
            banned: vec![inc(1, 2)],
            ..plain_node(1)
        },
    );
    let mut n2_susp = BTreeMap::new();
    n2_susp.insert(
        NodeId(1),
        Suspicion {
            reporter: inc(1, 11),
            seq: 3,
            failed: Paths::FRESH_DIAL.union(Paths::PROBE),
        },
    );
    nodes.insert(
        NodeId(2),
        NodeView {
            key: NodeKey([0x22; 32]),
            url: "ws://127.0.0.1:9102".into(),
            zone: Some("az-b".into()),
            roles: Roles::STORAGE,
            state: NodeState::Draining,
            changed: Slot(7),
            full: true,
            boot: Some(Slot(12)),
            binary: Some(BinaryVersion {
                name: "0.2.0".into(),
                max_cluster: 2,
            }),
            suspected_by: n2_susp,
            ..plain_node(2)
        },
    );
    nodes.insert(
        NodeId(3),
        NodeView {
            key: NodeKey([0x33; 32]),
            url: "ws://127.0.0.1:9103".into(),
            state: NodeState::Blocked,
            changed: Slot(9),
            up: false,
            boot: None,
            stopped: true,
            ..plain_node(3)
        },
    );

    let mut destroyed = BTreeSet::new();
    destroyed.insert(NodeId(3));

    let (k0, e0) = mk_epoch(0, 1, &[1, 2]);
    let (k1, e1) = mk_epoch(1, 1, &[2, 3]);
    let (k2, e2) = mk_epoch(2, 3, &[1, 2]);
    let shards = vec![
        Arc::new(ShardView {
            shard: ShardId(0),
            current: Some(k0),
            epochs: vec![e0],
            high_water: Some(Epoch::FIRST),
            trim: None,
            trim_ms: 0,
            earlier_trims: Vec::new(),
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        }),
        Arc::new(ShardView {
            shard: ShardId(1),
            current: Some(k1),
            epochs: vec![e1],
            high_water: Some(Epoch::FIRST),
            trim: None,
            trim_ms: 0,
            earlier_trims: Vec::new(),
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        }),
        Arc::new(ShardView {
            shard: ShardId(2),
            current: Some(k2),
            epochs: vec![e2],
            high_water: Some(Epoch::FIRST),
            trim: None,
            trim_ms: 0,
            earlier_trims: Vec::new(),
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        }),
        Arc::new(ShardView {
            shard: ShardId(3),
            current: None,
            epochs: Vec::new(),
            high_water: None,
            trim: None,
            trim_ms: 0,
            earlier_trims: Vec::new(),
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        }),
    ];

    let view = Arc::new(RegistryView {
        applied: Slot(30),
        time_ms: 5_000,
        tick_seq: 4,
        cluster: Arc::new(ClusterView {
            cluster_id: ClusterId([0x55; 16]),
            cluster_version: 1,
            generations: vec![gen_id],
            begins: vec![Slot(0)],
            destroyed,
            admins_only: false,
            shard_count: 4,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(1)],
            elected: Slot(1),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(BTreeMap::new()),
        tokens: Arc::new(BTreeMap::new()),
        shards,
    });
    backend.set_registry_view(Some(view));
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    // Shrink max_payload so NODE.LIST and SHARD.LIST both span multiple pages.
    backend.set_max_payload(900);

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. Node 1 text and JSON.
    let out1_txt = run_cli(
        &["--server", &url, "--key", admin, "node", "info", "1"],
        None,
    )
    .await;
    assert_eq!(
        out1_txt.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&out1_txt.stderr)
    );
    let txt1 = String::from_utf8(out1_txt.stdout).expect("utf8");
    for needle in [
        "node_id: 1\n",
        "replica_id: 1\n",
        "previous_replica: 9\n",
        "applied_slot: 30\n",
        "state: active\n",
        "up: yes\n",
        "voter: yes\n",
        "roles: storage,sequencer\n",
        "weight: 2\n",
        "zone: az-a\n",
        "url: ws://127.0.0.1:9101\n",
        "boot_slot: 11\n",
        "binary_version: 0.1.0\n",
        "max_cluster_version: 1\n",
        "sequencer_shards: 2\n",
        "replica_shards: 2\n",
        &format!("banned: {gen_id}:1:2\n"),
    ] {
        assert!(txt1.contains(needle), "missing {needle:?} in:\n{txt1}");
    }

    let out1_json = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "node", "info", "1",
        ],
        None,
    )
    .await;
    assert_eq!(out1_json.status.code(), Some(0));
    let v1: serde_json::Value = serde_json::from_slice(&out1_json.stdout).expect("json 1");
    assert_eq!(v1["node_id"], 1);
    assert_eq!(v1["replica_id"], 1);
    assert_eq!(v1["previous_replica"], 9);
    assert_eq!(v1["applied_slot"], 30);
    assert_eq!(v1["state"], "active");
    assert_eq!(v1["up"], true);
    assert_eq!(v1["voter"], true);
    assert_eq!(v1["weight"], 2);
    assert_eq!(v1["zone"], "az-a");
    assert_eq!(v1["binary_version"], "0.1.0");
    assert_eq!(v1["max_cluster_version"], 1);
    assert_eq!(v1["sequencer_shards"], 2);
    assert_eq!(v1["replica_shards"], 2);

    // 2. Node 2 (draining, full, suspected, replica-only across 3 shards).
    let out2_json = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "node", "info", "2",
        ],
        None,
    )
    .await;
    assert_eq!(out2_json.status.code(), Some(0));
    let v2: serde_json::Value = serde_json::from_slice(&out2_json.stdout).expect("json 2");
    assert_eq!(v2["node_id"], 2);
    assert_eq!(v2["draining"], true);
    assert_eq!(v2["full"], true);
    assert_eq!(v2["binary_version"], "0.2.0");
    assert_eq!(v2["max_cluster_version"], 2);
    assert_eq!(v2["shards_to_give_up"], 3);
    assert_eq!(v2["sequencer_shards"], 0);
    assert_eq!(v2["replica_shards"], 3);
    assert_eq!(v2["suspected_by"].as_array().map(Vec::len), Some(1));

    // 3. Node 3 (blocked & destroyed, paginated on a later NODE.LIST page).
    let out3_txt = run_cli(
        &["--server", &url, "--key", admin, "node", "info", "3"],
        None,
    )
    .await;
    assert_eq!(out3_txt.status.code(), Some(0));
    let txt3 = String::from_utf8(out3_txt.stdout).expect("utf8");
    assert!(
        txt3.contains("state: blocked(destroyed)\n")
            && txt3.contains("binary_version: -\n")
            && txt3.contains("max_cluster_version: -\n")
            && txt3.contains("stopped: yes\n")
            && txt3.contains("sequencer_shards: 1\n")
            && txt3.contains("replica_shards: 1\n"),
        "txt3={txt3}"
    );

    // 4. Unknown node exits with exit code 1 and a clear sentence on stderr.
    let out_missing = run_cli(
        &["--server", &url, "--key", admin, "node", "info", "999"],
        None,
    )
    .await;
    assert_eq!(out_missing.status.code(), Some(1));
    assert!(out_missing.stdout.is_empty());
    let missing_err = String::from_utf8_lossy(&out_missing.stderr);
    assert!(
        missing_err.contains("node 999") && missing_err.contains("not found"),
        "stderr={missing_err}"
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_cluster_upgrade_finalize_and_node_binary_versions() {
    use std::collections::{BTreeMap, BTreeSet};

    use autobus_core::id::{NodeId, ReplicaId, Slot};
    use autobus_core::ingress::AdminError;
    use autobus_core::registry::{
        BinaryVersion, ClusterView, NodeState, NodeView, RegistryView, Settings,
    };

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x66; 16]);
    let gen_id: GenerationId = "6f91aa3f8e6d4920b65a741ac5500cef".parse().expect("gen");
    let backend = StubBackend::new(cluster, gen_id);
    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let read_path = write_seed_file(dir.path(), "read.nk", &read_seed);
    let admin = admin_path.to_str().expect("utf8");
    let reader = read_path.to_str().expect("utf8");

    let mk_node = |id: u64, state: NodeState, up: bool, binary: Option<(&str, u32)>| NodeView {
        url: format!("ws://127.0.0.1:{}", 19_800 + id),
        weight: 10,
        state,
        up,
        boot: binary.map(|_| Slot(10 + id)),
        binary: binary.map(|(name, max_cluster)| BinaryVersion {
            name: name.into(),
            max_cluster,
        }),
        stopped: !up,
        ..plain_node(id)
    };

    let set_view = |cluster_version: u32, nodes: Vec<(u64, NodeView)>| {
        let map: BTreeMap<NodeId, NodeView> =
            nodes.into_iter().map(|(id, n)| (NodeId(id), n)).collect();
        let view = Arc::new(RegistryView {
            applied: Slot(30),
            time_ms: 5_000,
            tick_seq: 4,
            cluster: Arc::new(ClusterView {
                cluster_id: cluster,
                cluster_version,
                generations: vec![gen_id],
                begins: vec![Slot(0)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 1,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1)],
                elected: Slot(1),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(map),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: Vec::new(),
        });
        backend.set_registry_view(Some(view));
        grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
        grant_in_view(&backend, read_seed.client_key(), Permissions::READ);
    };

    // Scenario 1: node 1 supports 2, node 2 (down active) only supports 1,
    // node 3 (draining, never booted) blocks, while blocked node 4 (v1) and
    // removed node 5 (never booted) are excluded.
    set_view(
        1,
        vec![
            (1, mk_node(1, NodeState::Active, true, Some(("0.2.0", 2)))),
            (2, mk_node(2, NodeState::Active, false, Some(("0.1.0", 1)))),
            (3, mk_node(3, NodeState::Draining, false, None)),
            (4, mk_node(4, NodeState::Blocked, false, Some(("0.1.0", 1)))),
            (5, mk_node(5, NodeState::Removed, false, None)),
        ],
    );

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // Read-only key is refused with exit 4.
    let no_admin = run_cli(
        &[
            "--server",
            &url,
            "--key",
            reader,
            "cluster",
            "upgrade-finalize",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(no_admin.status.code(), Some(4));

    // `node list` shows binary version and max_cluster_version in text and JSON.
    let nl_txt = run_cli(&["--server", &url, "--key", reader, "node", "list"], None).await;
    assert_eq!(nl_txt.status.code(), Some(0));
    let nl_out = String::from_utf8(nl_txt.stdout).expect("utf8");
    assert!(
        nl_out.contains("TO_LEAVE\tBINARY\tMAX_VERSION\n")
            && nl_out.contains("\t0.2.0\t2\n")
            && nl_out.contains("\t0.1.0\t1\n")
            && nl_out.contains("\t-\t-\n"),
        "nl_out={nl_out}"
    );
    let nl_json = run_cli(
        &["--server", &url, "--key", reader, "--json", "node", "list"],
        None,
    )
    .await;
    assert_eq!(nl_json.status.code(), Some(0));
    let nlv: serde_json::Value = serde_json::from_slice(&nl_json.stdout).expect("nl json");
    let narr = nlv["nodes"].as_array().expect("nodes");
    assert_eq!(narr[0]["binary_version"], "0.2.0");
    assert_eq!(narr[0]["max_cluster_version"], 2);
    assert!(narr[2].get("binary_version").is_none());

    // Blocked dry-run exits 0, names blocking nodes and does NOT say "nothing to do".
    // Real call held back by blocking nodes still writes output to stdout (text or JSON)
    // and exits non-zero (1).
    let dry_blocked = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "cluster",
            "upgrade-finalize",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(dry_blocked.status.code(), Some(0));
    let db_txt = String::from_utf8(dry_blocked.stdout).expect("utf8");
    assert!(
        db_txt.contains("dry run: nothing was changed\n")
            && db_txt.contains(
                "cluster_version: 1 (not switched: node 2 cannot follow version 2, node 3 has never started)\n"
            )
            && !db_txt.contains("nothing to do"),
        "db_txt={db_txt}"
    );

    let real_blocked_txt = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "cluster",
            "upgrade-finalize",
        ],
        None,
    )
    .await;
    assert_eq!(real_blocked_txt.status.code(), Some(1));
    let rbt_txt = String::from_utf8(real_blocked_txt.stdout).expect("utf8");
    assert!(
        rbt_txt.contains(
            "cluster_version: 1 (not switched: node 2 cannot follow version 2, node 3 has never started)\n"
        ) && !rbt_txt.contains("nothing to do"),
        "rbt_txt={rbt_txt}"
    );

    let real_blocked_json = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "cluster",
            "upgrade-finalize",
        ],
        None,
    )
    .await;
    assert_eq!(real_blocked_json.status.code(), Some(1));
    let rbv: serde_json::Value = serde_json::from_slice(&real_blocked_json.stdout).expect("json");
    assert_eq!(rbv["changed"], false);
    assert_eq!(rbv["current_version"], 1);
    assert_eq!(rbv["target_version"], 1);
    let rbn = rbv["nodes"].as_array().expect("nodes");
    assert_eq!(rbn[0]["node_id"], 1);
    assert_eq!(rbn[0]["blocking"], false);
    assert_eq!(rbn[1]["node_id"], 2);
    assert_eq!(rbn[1]["blocking"], true);
    assert_eq!(rbn[2]["node_id"], 3);
    assert_eq!(rbn[2]["blocking"], true);
    assert_eq!(rbn[3]["node_id"], 4);
    assert_eq!(rbn[3]["blocking"], false);
    assert_eq!(rbn[4]["node_id"], 5);
    assert_eq!(rbn[4]["blocking"], false);

    // Scenario 2: all counting nodes support 2 (blocked/removed stay on v1 / unbooted).
    set_view(
        1,
        vec![
            (1, mk_node(1, NodeState::Active, true, Some(("0.2.0", 2)))),
            (
                2,
                mk_node(2, NodeState::Draining, false, Some(("0.2.0", 2))),
            ),
            (4, mk_node(4, NodeState::Blocked, false, Some(("0.1.0", 1)))),
            (5, mk_node(5, NodeState::Removed, false, None)),
        ],
    );

    let dry_ready = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "cluster",
            "upgrade-finalize",
            "--dry-run",
        ],
        None,
    )
    .await;
    assert_eq!(dry_ready.status.code(), Some(0));
    let drv: serde_json::Value = serde_json::from_slice(&dry_ready.stdout).expect("json");
    assert_eq!(drv["dry_run"], true);
    assert_eq!(drv["changed"], false);
    assert_eq!(drv["current_version"], 1);
    assert_eq!(drv["target_version"], 2);
    assert!(
        drv["nodes"]
            .as_array()
            .expect("nodes")
            .iter()
            .all(|n| n["blocking"] == false)
    );
    assert_eq!(
        backend
            .registry_view_snapshot()
            .expect("view")
            .cluster
            .cluster_version,
        1
    );

    // Real finalize advances 1 -> 2, states there is no way back, and repeat is a no-op.
    let real_ok = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "cluster",
            "upgrade-finalize",
        ],
        None,
    )
    .await;
    assert_eq!(
        real_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&real_ok.stderr)
    );
    let ro_txt = String::from_utf8(real_ok.stdout).expect("utf8");
    assert!(
        ro_txt.contains("cluster_version: 1 -> 2 (finalized; there is no way back"),
        "ro_txt={ro_txt}"
    );
    assert_eq!(
        backend
            .registry_view_snapshot()
            .expect("view")
            .cluster
            .cluster_version,
        2
    );

    let repeat_txt = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "cluster",
            "upgrade-finalize",
        ],
        None,
    )
    .await;
    assert_eq!(repeat_txt.status.code(), Some(0));
    let rpt_txt = String::from_utf8(repeat_txt.stdout).expect("utf8");
    assert!(
        rpt_txt.contains("cluster_version: 2 (nothing to do)\n"),
        "rpt_txt={rpt_txt}"
    );

    let repeat_json = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "cluster",
            "upgrade-finalize",
        ],
        None,
    )
    .await;
    assert_eq!(repeat_json.status.code(), Some(0));
    let rpv: serde_json::Value = serde_json::from_slice(&repeat_json.stdout).expect("json");
    assert_eq!(rpv["changed"], false);
    assert_eq!(rpv["current_version"], 2);
    assert_eq!(rpv["target_version"], 2);

    // Scenario 3: lost reply (UnknownOutcome after apply) is retried safely by the CLI.
    set_view(
        1,
        vec![
            (1, mk_node(1, NodeState::Active, true, Some(("0.2.0", 2)))),
            (2, mk_node(2, NodeState::Active, true, Some(("0.2.0", 2)))),
        ],
    );
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let retry_ok = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "cluster",
            "upgrade-finalize",
        ],
        None,
    )
    .await;
    assert_eq!(
        retry_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&retry_ok.stderr)
    );
    let rtv: serde_json::Value = serde_json::from_slice(&retry_ok.stdout).expect("json");
    assert_eq!(rtv["current_version"], 2);
    assert_eq!(rtv["target_version"], 2);
    assert_eq!(rtv["changed"], false);
    assert_eq!(
        backend
            .registry_view_snapshot()
            .expect("view")
            .cluster
            .cluster_version,
        2
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_read_and_follow_defaults_handle_max_payload_with_max_headers() {
    use autobus_core::ingress::MAX_MSG_ID_BYTES;
    use autobus_nats::{Client, ClientConfig, ClientPublish, EdgeLimits};

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x77; 16]);
    let gen_id: GenerationId = "7f91aa3f8e6d4920b65a741ac5500cef".parse().expect("gen");
    let backend = StubBackend::new(cluster, gen_id);
    backend.set_budget_by_encoded_len(true);
    let max_payload = 1024 * 1024u32;
    backend.set_max_payload(max_payload);

    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let key_path = write_seed_file(dir.path(), "user.nk", &seed);
    let key = key_path.to_str().expect("utf8");

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");
    let queue_name = "big-defaults";
    let queue = QueueName::new(queue_name).expect("queue");
    let limits = EdgeLimits::default();

    let client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("connect");

    // 1. Exact max_payload (1 MiB) record without headers.
    let exact_payload = Bytes::from(vec![b'x'; max_payload as usize]);
    let ack1 = client
        .publish(&ClientPublish {
            queue: queue.clone(),
            msg_id: None,
            expected_generation: None,
            min_dedup_ms: None,
            headers: Vec::new(),
            payload: exact_payload.clone(),
        })
        .await
        .expect("pub 1");

    // 2. Largest headers (16 KiB) + remaining payload totaling exact max_payload.
    let max_msg_id = "k".repeat(MAX_MSG_ID_BYTES);
    let fixed_hdr_bytes = 10 + (13 + MAX_MSG_ID_BYTES + 2) + (7 + 2) + 2;
    let big_hdr_val = "h".repeat(limits.max_header_bytes - fixed_hdr_bytes);
    let hpub_payload = Bytes::from(vec![b'y'; max_payload as usize - limits.max_header_bytes]);
    let ack2 = client
        .publish(&ClientPublish {
            queue: queue.clone(),
            msg_id: Some(max_msg_id.clone()),
            expected_generation: None,
            min_dedup_ms: None,
            headers: vec![("X-Big".into(), big_hdr_val.clone())],
            payload: hpub_payload.clone(),
        })
        .await
        .expect("pub 2");

    // `autobus read` with default flags (no --max-bytes) reads both intact.
    let read_out = run_cli(
        &[
            "--server", &url, "--key", key, "read", queue_name, "--format", "jsonl",
        ],
        None,
    )
    .await;
    assert_eq!(
        read_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&read_out.stderr)
    );
    let lines: Vec<serde_json::Value> = String::from_utf8(read_out.stdout)
        .expect("utf8")
        .lines()
        .map(|l| serde_json::from_str(l).expect("jsonl"))
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["cursor"], ack1.cursor);
    assert_eq!(
        lines[0]["data"].as_str().map(str::len),
        Some(max_payload as usize)
    );
    assert_eq!(lines[1]["cursor"], ack2.cursor);
    assert_eq!(lines[1]["msg_id"], max_msg_id);
    assert_eq!(lines[1]["headers"][0][0], "X-Big");
    assert_eq!(lines[1]["headers"][0][1], big_hdr_val);
    assert_eq!(
        lines[1]["data"].as_str().map(str::len),
        Some(hpub_payload.len())
    );

    // Explicit `--max-bytes 1MiB` still fails with 413 too_large as designed.
    let small_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key,
            "read",
            queue_name,
            "--max-bytes",
            "1MiB",
            "--limit",
            "1",
        ],
        None,
    )
    .await;
    assert_eq!(small_out.status.code(), Some(1));
    let small_err = String::from_utf8_lossy(&small_out.stderr);
    assert!(
        small_err.contains("required_bytes="),
        "expected required_bytes in stderr={small_err}"
    );

    // `autobus read --follow` with defaults (no --max-bytes) follows a new
    // max-headers + max-remaining-payload record published while waiting.
    let follow_url = url.clone();
    let follow_key = key.to_owned();
    let follow_after = ack2.cursor.clone();
    let follow_task = tokio::task::spawn_blocking(move || {
        Command::new(BIN)
            .args([
                "--server",
                &follow_url,
                "--key",
                &follow_key,
                "read",
                queue_name,
                "--after",
                &follow_after,
                "--follow",
                "--limit",
                "1",
                "--format",
                "jsonl",
            ])
            .output()
            .expect("spawn follow")
    });

    backend.wait_for_read_waiting().await;
    let ack3 = client
        .publish(&ClientPublish {
            queue: queue.clone(),
            msg_id: Some("n".repeat(MAX_MSG_ID_BYTES)),
            expected_generation: None,
            min_dedup_ms: None,
            headers: vec![("X-Big".into(), big_hdr_val.clone())],
            payload: Bytes::from(vec![b'z'; max_payload as usize - limits.max_header_bytes]),
        })
        .await
        .expect("pub 3");

    let follow_out = tokio::time::timeout(Duration::from_secs(10), follow_task)
        .await
        .expect("follow finished")
        .expect("join");
    assert_eq!(
        follow_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&follow_out.stderr)
    );
    let follow_val: serde_json::Value =
        serde_json::from_slice(&follow_out.stdout).expect("follow jsonl");
    assert_eq!(follow_val["cursor"], ack3.cursor);
    assert_eq!(
        follow_val["data"].as_str().map(str::len),
        Some(max_payload as usize - limits.max_header_bytes)
    );
    assert_eq!(follow_val["headers"][0][1], big_hdr_val);

    client.close().await;
    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_node_info_and_shard_info_show_compared_and_lacking() {
    use std::collections::{BTreeMap, BTreeSet};

    use autobus_core::id::{EpochKey, Incarnation, NodeId, ReplicaId, ShardId, Slot};
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{
        ClusterView, Decision, EpochView, Lacking, Location, NodeView, Phase, RegistryView,
        Settings, ShardView,
    };

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x81; 16]);
    let gen_id = GenerationId([0x82; 16]);
    let backend = StubBackend::new(cluster, gen_id);
    let admin_seed = NKeySeed::generate_user();
    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin = admin_path.to_str().expect("utf8");

    let off = |v: u64| Offset::new(v).expect("offset");
    let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
    let inc = |node: u64, slot: u64| Incarnation {
        generation: gen_id,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        NodeView {
            compared: true,
            boot: Some(Slot(11)),
            ..plain_node(1)
        },
    );
    nodes.insert(
        NodeId(2),
        NodeView {
            compared: false,
            boot: Some(Slot(12)),
            ..plain_node(2)
        },
    );
    nodes.insert(
        NodeId(3),
        NodeView {
            compared: true,
            boot: Some(Slot(13)),
            ..plain_node(3)
        },
    );

    let k1 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let k2 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::new(2).expect("e2"),
    };
    let locs = vec![
        Location {
            node: NodeId(1),
            range: range(1, 50),
        },
        Location {
            node: NodeId(2),
            range: range(1, 50),
        },
        Location {
            node: NodeId(3),
            range: range(1, 50),
        },
    ];
    let s0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: Some(k2),
        epochs: vec![
            Arc::new(EpochView {
                phase: Phase::Recovered,
                superseded: Some(Slot(15)),
                recovered: Some(Slot(20)),
                stopped: true,
                committed_prefix: off(50),
                durable: vec![off(50); 3],
                decision: Some(Decision {
                    decided_at: Slot(18),
                    version: 0,
                    end: off(50),
                    losses: Vec::new(),
                    sources: locs.clone(),
                    retained_bytes: Some(500),
                }),
                locations: locs,
                lacking: vec![
                    Lacking {
                        node: NodeId(2),
                        ranges: vec![range(10, 20), range(35, 40)],
                        at: Slot(21),
                    },
                    Lacking {
                        node: NodeId(3),
                        ranges: vec![range(5, 8)],
                        at: Slot(22),
                    },
                ],
                ..plain_epoch(k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            }),
            Arc::new(EpochView {
                committed_prefix: off(10),
                durable: vec![off(10); 3],
                lacking: vec![Lacking {
                    node: NodeId(2),
                    ranges: vec![range(1, 4)],
                    at: Slot(23),
                }],
                ..plain_epoch(k2, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            }),
        ],
        high_water: Epoch::new(2),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: Some(Slot(20)),
        write_cap: None,
        id_hold: None,
    });

    backend.set_registry_view(Some(Arc::new(RegistryView {
        applied: Slot(30),
        time_ms: 10_000,
        tick_seq: 2,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen_id],
            begins: vec![Slot(1)],
            destroyed: BTreeSet::new(),
            admins_only: false,
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
            elected: Slot(1),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(BTreeMap::new()),
        tokens: Arc::new(BTreeMap::new()),
        shards: vec![s0],
    })));
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. node info text and JSON show compared and lacking_epochs.
    let n1_txt = run_cli(
        &["--server", &url, "--key", admin, "node", "info", "1"],
        None,
    )
    .await;
    assert_eq!(n1_txt.status.code(), Some(0));
    let n1_out = String::from_utf8(n1_txt.stdout).expect("utf8");
    assert!(n1_out.contains("compared: yes\n"), "out={n1_out}");
    assert!(n1_out.contains("lacking_epochs: 0\n"), "out={n1_out}");

    let n2_txt = run_cli(
        &["--server", &url, "--key", admin, "node", "info", "2"],
        None,
    )
    .await;
    assert_eq!(n2_txt.status.code(), Some(0));
    let n2_out = String::from_utf8(n2_txt.stdout).expect("utf8");
    assert!(n2_out.contains("compared: no\n"), "out={n2_out}");
    assert!(n2_out.contains("lacking_epochs: 2\n"), "out={n2_out}");

    let n2_json = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "node", "info", "2",
        ],
        None,
    )
    .await;
    assert_eq!(n2_json.status.code(), Some(0));
    let n2_v: serde_json::Value = serde_json::from_slice(&n2_json.stdout).expect("json");
    assert_eq!(n2_v["compared"], false);
    assert_eq!(n2_v["lacking_epochs"], 2);

    // 2. shard info text and JSON show copies and lacking beside each other.
    let si_txt = run_cli(
        &["--server", &url, "--key", admin, "shard", "info", "0"],
        None,
    )
    .await;
    assert_eq!(si_txt.status.code(), Some(0));
    let si_out = String::from_utf8(si_txt.stdout).expect("utf8");
    assert!(
        si_out.contains("  copies: node 1 (1:50), node 2 (1:50), node 3 (1:50)\n"),
        "out={si_out}"
    );
    assert!(
        si_out.contains("  lacking: node 2 (10:20,35:40), node 3 (5:8)\n"),
        "out={si_out}"
    );
    assert!(si_out.contains("  lacking: node 2 (1:4)\n"), "out={si_out}");

    let si_json = run_cli(
        &[
            "--server", &url, "--key", admin, "--json", "shard", "info", "0",
        ],
        None,
    )
    .await;
    assert_eq!(si_json.status.code(), Some(0));
    let si_v: serde_json::Value = serde_json::from_slice(&si_json.stdout).expect("json");
    assert_eq!(si_v["epochs"][0]["lacking"][0]["node_id"], 2);
    assert_eq!(si_v["epochs"][0]["lacking"][0]["ranges"][0]["first"], 10);
    assert_eq!(si_v["epochs"][0]["lacking"][0]["ranges"][0]["last"], 20);
    assert_eq!(si_v["epochs"][0]["lacking"][1]["node_id"], 3);
    assert_eq!(si_v["epochs"][1]["lacking"][0]["node_id"], 2);

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_shard_force_end_range_who_has_preview_refusals_and_plan_apply() {
    use std::collections::{BTreeMap, BTreeSet};

    use autobus_core::id::{EpochKey, Incarnation, NodeId, ReplicaId, ShardId, Slot};
    use autobus_core::ingress::Holding;
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{
        ClusterView, Decision, EpochView, Location, NodeView, Phase, RegistryView, Settings,
        ShardView,
    };
    use autobus_nats::ShardForceEndResponse;

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x83; 16]);
    let gen_id = GenerationId([0x84; 16]);
    let gen_str = gen_id.to_string();
    let backend = StubBackend::new(cluster, gen_id);
    let admin_seed = NKeySeed::generate_user();
    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin = admin_path.to_str().expect("utf8");

    let off = |v: u64| Offset::new(v).expect("offset");
    let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
    let inc = |node: u64, slot: u64| Incarnation {
        generation: gen_id,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        NodeView {
            up: true,
            boot: Some(Slot(11)),
            ..plain_node(1)
        },
    );
    nodes.insert(
        NodeId(2),
        NodeView {
            up: true,
            boot: Some(Slot(12)),
            ..plain_node(2)
        },
    );
    nodes.insert(
        NodeId(3),
        NodeView {
            up: false,
            boot: Some(Slot(13)),
            ..plain_node(3)
        },
    );

    let n1 = inc(1, 11).to_string();
    let n2 = inc(2, 12).to_string();
    let n3 = inc(3, 13).to_string();
    let all_gone = format!("{n1},{n2},{n3}");

    // Shard 0: recovered epoch held by up nodes 1, 2 and down node 3 (1..=50).
    let k0 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let locs0 = vec![
        Location {
            node: NodeId(1),
            range: range(1, 50),
        },
        Location {
            node: NodeId(2),
            range: range(1, 50),
        },
        Location {
            node: NodeId(3),
            range: range(1, 50),
        },
    ];
    let s0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: None,
        epochs: vec![Arc::new(EpochView {
            phase: Phase::Recovered,
            superseded: Some(Slot(15)),
            recovered: Some(Slot(20)),
            stopped: true,
            committed_prefix: off(50),
            durable: vec![off(50); 3],
            decision: Some(Decision {
                decided_at: Slot(18),
                version: 0,
                end: off(50),
                losses: Vec::new(),
                sources: locs0.clone(),
                retained_bytes: Some(500),
            }),
            locations: locs0,
            ..plain_epoch(k0, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
        })],
        high_water: Some(Epoch::FIRST),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    });

    // Shards 1 and 2: recovered epochs where down node 3 is sole holder of 41..=60
    // (for plan-apply testing with one refused entry and one succeeding entry).
    let mk_plan_shard = |shard: u32| {
        let key = EpochKey {
            generation: gen_id,
            shard: ShardId(shard),
            epoch: Epoch::FIRST,
        };
        let locs = vec![
            Location {
                node: NodeId(1),
                range: range(1, 40),
            },
            Location {
                node: NodeId(2),
                range: range(1, 40),
            },
            Location {
                node: NodeId(3),
                range: range(1, 60),
            },
        ];
        Arc::new(ShardView {
            shard: ShardId(shard),
            current: None,
            epochs: vec![Arc::new(EpochView {
                phase: Phase::Recovered,
                superseded: Some(Slot(15)),
                recovered: Some(Slot(20)),
                stopped: true,
                committed_prefix: off(60),
                durable: vec![off(40), off(40), off(60)],
                decision: Some(Decision {
                    decided_at: Slot(18),
                    version: 0,
                    end: off(60),
                    losses: Vec::new(),
                    sources: locs.clone(),
                    retained_bytes: Some(600),
                }),
                locations: locs,
                ..plain_epoch(key, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            })],
            high_water: Some(Epoch::FIRST),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: None,
            write_cap: None,
            id_hold: None,
        })
    };

    backend.set_registry_view(Some(Arc::new(RegistryView {
        applied: Slot(30),
        time_ms: 20_000,
        tick_seq: 2,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen_id],
            begins: vec![Slot(1)],
            destroyed: BTreeSet::new(),
            admins_only: false,
            shard_count: 3,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
            elected: Slot(1),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(BTreeMap::new()),
        tokens: Arc::new(BTreeMap::new()),
        shards: vec![s0, mk_plan_shard(1), mk_plan_shard(2)],
    })));
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. Preview without --gone: prints reading line on stderr, shows all holders
    //    and down-holder warning, and prints --gone + --confirm-force-end to re-run.
    backend.script_who_has(Ok(vec![
        Holding {
            node: NodeId(1),
            has: Some(Vec::new()),
        },
        Holding {
            node: NodeId(2),
            has: Some(Vec::new()),
        },
        Holding {
            node: NodeId(3),
            has: None,
        },
    ]));
    let preview = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "20:30",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(preview.status.code(), Some(2));
    let p_err = String::from_utf8_lossy(&preview.stderr);
    let expected_token =
        format!("shard-0/{gen_str}/e1:recovered:v0:range=20:30:gone=1:11=up,2:12=up,3:13");
    assert!(
        p_err.contains("asking nodes on record to read shard 0 epoch 1 range 20:30"),
        "stderr={p_err}"
    );
    assert!(
        p_err.contains(&format!("node 1 ({n1}, up): has nothing")),
        "stderr={p_err}"
    );
    assert!(
        p_err.contains(&format!("node 2 ({n2}, up): has nothing")),
        "stderr={p_err}"
    );
    assert!(
        p_err.contains(&format!("node 3 ({n3}, down): did not say")),
        "stderr={p_err}"
    );
    assert!(
        p_err.contains("nobody knows what it has of 20:30")
            && p_err.contains("given up with the rest if it comes back"),
        "stderr={p_err}"
    );
    assert!(
        p_err.contains(&format!(
            "--gone {all_gone} --confirm-force-end {expected_token}"
        )),
        "stderr={p_err}"
    );
    assert!(backend.recorded_admin_commands().is_empty());

    // 2. Partial holding refuses with exit 1, showing held parts, unheld sub-ranges,
    //    and per-holder status.
    backend.script_who_has(Ok(vec![
        Holding {
            node: NodeId(1),
            has: Some(vec![range(22, 25)]),
        },
        Holding {
            node: NodeId(2),
            has: Some(Vec::new()),
        },
        Holding {
            node: NodeId(3),
            has: None,
        },
    ]));
    let still_held = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "20:30",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(still_held.status.code(), Some(1));
    let sh_err = String::from_utf8_lossy(&still_held.stderr);
    assert!(sh_err.contains("node 1 still has 22:25"), "stderr={sh_err}");
    assert!(sh_err.contains("20:21, 26:30"), "stderr={sh_err}");
    assert!(
        sh_err.contains(&format!("node 1 ({n1}, up): has parts 22:25")),
        "stderr={sh_err}"
    );

    // 3. Up silent holder refuses with exit 3 (retryable) asking operator to ask again later.
    backend.script_who_has(Ok(vec![
        Holding {
            node: NodeId(1),
            has: Some(Vec::new()),
        },
        Holding {
            node: NodeId(2),
            has: None,
        },
        Holding {
            node: NodeId(3),
            has: None,
        },
    ]));
    let no_ans = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "20:30",
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(no_ans.status.code(), Some(3));
    let na_err = String::from_utf8_lossy(&no_ans.stderr);
    assert!(
        na_err.contains("node 2 is up and did not say")
            && na_err.contains("ask again later")
            && na_err.contains(&format!("node 2 ({n2}, up): did not say")),
        "stderr={na_err}"
    );

    // 4. Apply with exact --gone and --confirm-force-end from preview:
    //    first fails if who_has changed (proposes nothing), then succeeds once empty.
    backend.script_who_has(Ok(vec![
        Holding {
            node: NodeId(1),
            has: Some(vec![range(24, 26)]),
        },
        Holding {
            node: NodeId(2),
            has: Some(Vec::new()),
        },
        Holding {
            node: NodeId(3),
            has: None,
        },
    ]));
    let apply_raced = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "20:30",
            "--gone",
            &all_gone,
            "--accept-loss",
            "--confirm-force-end",
            &expected_token,
        ],
        None,
    )
    .await;
    assert_eq!(apply_raced.status.code(), Some(1));
    assert!(backend.recorded_admin_commands().is_empty());

    backend.script_who_has(Ok(vec![
        Holding {
            node: NodeId(1),
            has: Some(Vec::new()),
        },
        Holding {
            node: NodeId(2),
            has: Some(Vec::new()),
        },
        Holding {
            node: NodeId(3),
            has: None,
        },
    ]));
    let apply_ok = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "shard",
            "force-end",
            "0",
            "--generation",
            &gen_str,
            "--epoch",
            "1",
            "--expected-state",
            "recovered",
            "--decision-version",
            "0",
            "--loss-range",
            "20:30",
            "--gone",
            &all_gone,
            "--accept-loss",
            "--confirm-force-end",
            &expected_token,
        ],
        None,
    )
    .await;
    assert_eq!(
        apply_ok.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&apply_ok.stderr)
    );
    let ao_err = String::from_utf8_lossy(&apply_ok.stderr);
    assert!(
        ao_err.contains("asking nodes on record to read shard 0 epoch 1 range 20:30"),
        "stderr={ao_err}"
    );
    let ao_resp: ShardForceEndResponse =
        serde_json::from_slice(&apply_ok.stdout).expect("apply json");
    assert_eq!(ao_resp.phase, "recovered");
    assert_eq!(ao_resp.decision_version, Some(1));

    // 5. Plan apply asks who_has on every range entry; a refused entry (still_held)
    //    is reported as failed and the remaining entry still applies.
    let plan_path = dir.path().join("plan-who-has.json");
    let plan_str = plan_path.to_str().expect("plan path");
    let gen_plan = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "shard",
            "force-end",
            "--destroyed-node",
            &n3,
            "--dry-run",
            "--plan-out",
            plan_str,
        ],
        None,
    )
    .await;
    assert_eq!(
        gen_plan.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&gen_plan.stderr)
    );

    // Shard 1 entry: node 1 unexpectedly holds 41:50 -> refused (still_held).
    // Shard 2 entry: down node 3 silent -> succeeds!
    backend.script_who_has(Ok(vec![
        Holding {
            node: NodeId(1),
            has: Some(vec![range(41, 50)]),
        },
        Holding {
            node: NodeId(3),
            has: None,
        },
    ]));
    backend.script_who_has(Ok(vec![Holding {
        node: NodeId(3),
        has: None,
    }]));
    let plan_apply = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--json",
            "shard",
            "force-end",
            "--plan",
            plan_str,
            "--accept-loss",
        ],
        None,
    )
    .await;
    assert_eq!(plan_apply.status.code(), Some(1));
    let pa_err = String::from_utf8_lossy(&plan_apply.stderr);
    assert!(
        pa_err.contains("asking nodes on record to read shard 1 epoch 1 range 41:60")
            && pa_err.contains("asking nodes on record to read shard 2 epoch 1 range 41:60"),
        "stderr={pa_err}"
    );
    let pa_v: serde_json::Value = serde_json::from_slice(&plan_apply.stdout).expect("plan json");
    assert_eq!(pa_v["total"], 2);
    assert_eq!(pa_v["applied"], 1);
    assert_eq!(pa_v["failed"], 1);
    assert_eq!(pa_v["outcomes"][0]["shard"], 1);
    assert_eq!(pa_v["outcomes"][0]["status"], "failed");
    assert!(
        pa_v["outcomes"][0]["detail"]
            .as_str()
            .expect("detail")
            .contains("node 1 still has 41:50")
    );
    assert_eq!(pa_v["outcomes"][1]["shard"], 2);
    assert_eq!(pa_v["outcomes"][1]["status"], "applied");

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_node_block_and_remove_wait_for_compare_and_report_lacking() {
    use std::collections::{BTreeMap, BTreeSet};

    use autobus_core::id::{EpochKey, Incarnation, NodeId, ReplicaId, ShardId, Slot};
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{
        Applied, ClusterView, Concern, Decision, EpochView, Lacking, Location, NodeState, NodeView,
        Phase, RegistryView, Rejected, Settings, ShardView,
    };

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x85; 16]);
    let gen_id = GenerationId([0x86; 16]);
    let backend = StubBackend::new(cluster, gen_id);
    let admin_seed = NKeySeed::generate_user();
    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin = admin_path.to_str().expect("utf8");

    let off = |v: u64| Offset::new(v).expect("offset");
    let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
    let inc = |node: u64, slot: u64| Incarnation {
        generation: gen_id,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };

    let build_view = |n1_state: NodeState,
                      n1_up: bool,
                      n1_lacking: bool,
                      n2_up: bool,
                      n2_compared: bool,
                      n2_lacking: bool,
                      phase: Phase| {
        let mut nodes = BTreeMap::new();
        nodes.insert(
            NodeId(1),
            NodeView {
                state: n1_state,
                up: n1_up,
                boot: Some(Slot(11)),
                ..plain_node(1)
            },
        );
        nodes.insert(
            NodeId(2),
            NodeView {
                up: n2_up,
                compared: n2_compared,
                boot: Some(Slot(12)),
                ..plain_node(2)
            },
        );
        let k0 = EpochKey {
            generation: gen_id,
            shard: ShardId(0),
            epoch: Epoch::FIRST,
        };
        let mut lacking = Vec::new();
        if n1_lacking {
            lacking.push(Lacking {
                node: NodeId(1),
                ranges: vec![range(5, 10)],
                at: Slot(21),
            });
        }
        if n2_lacking {
            lacking.push(Lacking {
                node: NodeId(2),
                ranges: vec![range(5, 10)],
                at: Slot(20),
            });
        }
        let locs = vec![
            Location {
                node: NodeId(1),
                range: range(1, 20),
            },
            Location {
                node: NodeId(2),
                range: range(1, 20),
            },
        ];
        let epoch_view = if phase == Phase::Recovered {
            EpochView {
                phase: Phase::Recovered,
                superseded: Some(Slot(15)),
                recovered: Some(Slot(18)),
                committed_prefix: off(20),
                durable: vec![off(20), off(20)],
                decision: Some(Decision {
                    decided_at: Slot(16),
                    version: 0,
                    end: off(20),
                    losses: Vec::new(),
                    sources: locs.clone(),
                    retained_bytes: Some(200),
                }),
                locations: locs,
                lacking,
                ..plain_epoch(k0, inc(1, 11), vec![inc(1, 11), inc(2, 12)])
            }
        } else {
            EpochView {
                phase: Phase::Open,
                committed_prefix: off(20),
                durable: vec![off(20), off(20)],
                lacking,
                ..plain_epoch(k0, inc(1, 11), vec![inc(1, 11), inc(2, 12)])
            }
        };
        let s0 = Arc::new(ShardView {
            shard: ShardId(0),
            current: (phase == Phase::Open).then_some(k0),
            epochs: vec![Arc::new(epoch_view)],
            high_water: Some(Epoch::FIRST),
            trim: None,
            earlier_trims: Vec::new(),
            trim_ms: 0,
            marks: Vec::new(),
            store_gate: Some(Slot(10)),
            write_cap: None,
            id_hold: None,
        });
        Arc::new(RegistryView {
            applied: Slot(30),
            time_ms: 10_000,
            tick_seq: 2,
            cluster: Arc::new(ClusterView {
                cluster_id: cluster,
                cluster_version: 1,
                generations: vec![gen_id],
                begins: vec![Slot(1)],
                destroyed: BTreeSet::new(),
                admins_only: false,
                shard_count: 1,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                configured: Slot(1),
                voters: vec![ReplicaId(1), ReplicaId(2)],
                elected: Slot(1),
                change: None,
                rebalance: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: vec![s0],
        })
    };

    backend.set_registry_view(Some(build_view(
        NodeState::Active,
        true,
        false,
        true,
        false,
        false,
        Phase::Recovered,
    )));
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. node block: uncompared refusal clears on retry (no mention of --force,
    //    exactly one waiting line on stderr). Works in text AND --json.
    for json_mode in [false, true] {
        backend.clear_scripts();
        backend.script_admin(Ok(Err(Rejected::Unsafe {
            concerns: vec![Concern::HidesLastCopy { shards: 1 }],
        })));
        backend.script_admin(Ok(Ok(Applied::Block { changed: Slot(31) })));
        let mut args = vec!["--server", &url, "--key", admin, "--timeout", "5s"];
        if json_mode {
            args.push("--json");
        }
        args.extend_from_slice(&["node", "block", "1"]);
        let out = run_cli(&args, None).await;
        assert_eq!(
            out.status.code(),
            Some(0),
            "json={json_mode} stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(
            err.lines()
                .filter(|l| l.contains("waiting for node 2"))
                .count(),
            1,
            "expected one waiting line, stderr={err}"
        );
        assert!(
            !err.contains("--force"),
            "must not mention --force while waiting: {err}"
        );
        if json_mode {
            let v: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json");
            assert_eq!(v["node"], 1);
            assert_eq!(v["changed_slot"], 31);
        }
    }

    // 2. node remove: uncompared refusal clears on retry (both text and --json).
    for json_mode in [false, true] {
        backend.clear_scripts();
        backend.script_admin(Ok(Err(Rejected::Unsafe {
            concerns: vec![Concern::TakesLastCopy { shards: 1 }],
        })));
        backend.script_admin(Ok(Ok(Applied::Remove { changed: Slot(32) })));
        let mut args = vec!["--server", &url, "--key", admin, "--timeout", "5s"];
        if json_mode {
            args.push("--json");
        }
        args.extend_from_slice(&["node", "remove", "1"]);
        let out = run_cli(&args, None).await;
        assert_eq!(
            out.status.code(),
            Some(0),
            "json={json_mode} stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(
            err.lines()
                .filter(|l| l.contains("waiting for node 2"))
                .count(),
            1,
            "expected one waiting line, stderr={err}"
        );
        if json_mode {
            let v: serde_json::Value = serde_json::from_slice(&out.stdout).expect("json");
            assert_eq!(v["node"], 1);
            assert_eq!(v["changed_slot"], 32);
        }
    }

    // 3. Refusal still there after --timeout expires:
    //    prints one waiting line, polls every 1s (and once more at the end if
    //    less than 1s remains), then prints the refusal; node block mentions
    //    --force only after waiting; node remove does not suggest shard force-end.
    backend.clear_scripts();
    for _ in 0..5 {
        backend.script_admin(Ok(Err(Rejected::Unsafe {
            concerns: vec![Concern::HidesLastCopy { shards: 1 }],
        })));
    }
    let t_block = std::time::Instant::now();
    let block_timeout = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "2s",
            "node",
            "block",
            "1",
        ],
        None,
    )
    .await;
    let block_elapsed = t_block.elapsed();
    assert_eq!(block_timeout.status.code(), Some(1));
    assert!(
        block_elapsed >= Duration::from_millis(1900) && block_elapsed < Duration::from_secs(6),
        "expected ~2s wait, got {block_elapsed:?}"
    );
    let bt_err = String::from_utf8_lossy(&block_timeout.stderr);
    assert_eq!(
        bt_err
            .lines()
            .filter(|l| l.contains("waiting for node 2"))
            .count(),
        1,
        "stderr={bt_err}"
    );
    let wait_pos = bt_err.find("waiting for node 2").expect("wait line");
    let force_pos = bt_err.find("--force").expect("force after wait");
    assert!(wait_pos < force_pos, "stderr={bt_err}");

    backend.clear_scripts();
    for _ in 0..5 {
        backend.script_admin(Ok(Err(Rejected::Unsafe {
            concerns: vec![Concern::TakesLastCopy { shards: 1 }],
        })));
    }
    let t_remove = std::time::Instant::now();
    let remove_timeout = run_cli(
        &[
            "--server",
            &url,
            "--key",
            admin,
            "--timeout",
            "1500ms",
            "--json",
            "node",
            "remove",
            "1",
        ],
        None,
    )
    .await;
    let remove_elapsed = t_remove.elapsed();
    assert_eq!(remove_timeout.status.code(), Some(1));
    assert!(
        remove_elapsed >= Duration::from_millis(1400) && remove_elapsed < Duration::from_secs(5),
        "expected ~1.5s wait (1s + final 500ms retry), got {remove_elapsed:?}"
    );
    let rt_err = String::from_utf8_lossy(&remove_timeout.stderr);
    assert_eq!(
        rt_err
            .lines()
            .filter(|l| l.contains("waiting for node 2"))
            .count(),
        1,
        "stderr={rt_err}"
    );
    assert!(rt_err.contains("still has not compared"), "stderr={rt_err}");
    assert!(
        !rt_err.contains("shard force-end"),
        "must not suggest shard force-end while uncompared: {rt_err}"
    );

    // 4. Up node has compared and lacks records that up active target holds in a
    //    recovered epoch -> returns at once without waiting, names node 2 getting
    //    records again from others.
    backend.set_registry_view(Some(build_view(
        NodeState::Active,
        true,
        false,
        true,
        true,
        true,
        Phase::Recovered,
    )));
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    backend.clear_scripts();
    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![Concern::TakesLastCopy { shards: 1 }],
    })));
    let lacking_remove = run_cli(
        &["--server", &url, "--key", admin, "node", "remove", "1"],
        None,
    )
    .await;
    assert_eq!(lacking_remove.status.code(), Some(1));
    let lr_err = String::from_utf8_lossy(&lacking_remove.stderr);
    assert!(!lr_err.contains("waiting for"), "stderr={lr_err}");
    assert!(
        lr_err.contains("node 2")
            && lr_err.contains("getting them again from others")
            && lr_err.contains("takes a moment"),
        "stderr={lr_err}"
    );
    assert!(
        !lr_err.contains("shard force-end"),
        "must not suggest shard force-end while another up node is copying: {lr_err}"
    );

    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![Concern::HidesLastCopy { shards: 1 }],
    })));
    let lacking_block = run_cli(
        &["--server", &url, "--key", admin, "node", "block", "1"],
        None,
    )
    .await;
    assert_eq!(lacking_block.status.code(), Some(1));
    let lb_err = String::from_utf8_lossy(&lacking_block.stderr);
    assert!(!lb_err.contains("waiting for"), "stderr={lb_err}");
    assert!(
        lb_err.contains("node 2") && lb_err.contains("getting them again from others"),
        "stderr={lb_err}"
    );

    // 4b. The three states where nobody can give node 2 its missing records:
    //     (a) target is blocked or down, (b) target lacks the same records,
    //     (c) epoch is still open. In all three, node remove does NOT claim
    //     node 2 is getting them again and MUST show `autobus shard force-end`.
    for (label, view, expect_drain_note) in [
        (
            "target blocked and down",
            build_view(
                NodeState::Blocked,
                false,
                false,
                true,
                true,
                true,
                Phase::Recovered,
            ),
            false,
        ),
        (
            "target lacks same range",
            build_view(
                NodeState::Active,
                true,
                true,
                true,
                true,
                true,
                Phase::Recovered,
            ),
            false,
        ),
        (
            "epoch still open",
            build_view(
                NodeState::Active,
                true,
                false,
                true,
                true,
                true,
                Phase::Open,
            ),
            true,
        ),
    ] {
        backend.set_registry_view(Some(view));
        grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
        backend.clear_scripts();
        for _ in 0..2 {
            backend.script_admin(Ok(Err(Rejected::Unsafe {
                concerns: vec![Concern::TakesLastCopy { shards: 1 }],
            })));
        }
        let rem = run_cli(
            &["--server", &url, "--key", admin, "node", "remove", "1"],
            None,
        )
        .await;
        assert_eq!(rem.status.code(), Some(1), "case={label}");
        let err = String::from_utf8_lossy(&rem.stderr);
        assert!(
            !err.contains("getting them again"),
            "case={label} stderr={err}"
        );
        assert!(
            err.contains("holds the only copy") && err.contains("autobus shard force-end"),
            "case={label} stderr={err}"
        );
        if expect_drain_note {
            assert!(
                err.contains("draining node 1 ends the epoch"),
                "case={label} stderr={err}"
            );
        }
    }

    // 4c. Stale bare last-copy refusal race (peer finished comparing between
    //     the registry refusal and the view fetch): CLI asks once more
    //     immediately and succeeds without showing --force or shard force-end.
    backend.set_registry_view(Some(build_view(
        NodeState::Active,
        true,
        false,
        true,
        true,
        false,
        Phase::Recovered,
    )));
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    backend.clear_scripts();
    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![Concern::HidesLastCopy { shards: 1 }],
    })));
    backend.script_admin(Ok(Ok(Applied::Block { changed: Slot(33) })));
    let race_block = run_cli(
        &["--server", &url, "--key", admin, "node", "block", "1"],
        None,
    )
    .await;
    assert_eq!(
        race_block.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&race_block.stderr)
    );
    let rb_err = String::from_utf8_lossy(&race_block.stderr);
    assert!(
        !rb_err.contains("waiting for") && !rb_err.contains("--force"),
        "stderr={rb_err}"
    );

    backend.clear_scripts();
    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![Concern::TakesLastCopy { shards: 1 }],
    })));
    backend.script_admin(Ok(Ok(Applied::Remove { changed: Slot(34) })));
    let race_remove = run_cli(
        &["--server", &url, "--key", admin, "node", "remove", "1"],
        None,
    )
    .await;
    assert_eq!(
        race_remove.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&race_remove.stderr)
    );
    let rr_err = String::from_utf8_lossy(&race_remove.stderr);
    assert!(
        !rr_err.contains("waiting for") && !rr_err.contains("shard force-end"),
        "stderr={rr_err}"
    );

    // 5. Genuine last copy (node 2 is down; confirmed on immediate re-ask):
    //    keeps today's text and shard force-end hint.
    backend.set_registry_view(Some(build_view(
        NodeState::Active,
        true,
        false,
        false,
        true,
        false,
        Phase::Recovered,
    )));
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    backend.clear_scripts();
    for _ in 0..2 {
        backend.script_admin(Ok(Err(Rejected::Unsafe {
            concerns: vec![Concern::TakesLastCopy { shards: 1 }],
        })));
    }
    let genuine_remove = run_cli(
        &["--server", &url, "--key", admin, "node", "remove", "1"],
        None,
    )
    .await;
    assert_eq!(genuine_remove.status.code(), Some(1));
    let gr_err = String::from_utf8_lossy(&genuine_remove.stderr);
    assert!(
        gr_err.contains("holds the only copy") && gr_err.contains("autobus shard force-end"),
        "stderr={gr_err}"
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_json_outputs_match_pinned_v1_fields() {
    use std::collections::BTreeMap;

    use autobus_core::id::{EpochKey, Incarnation, NodeId, ReplicaId, ShardId, Slot};
    use autobus_core::ingress::QueueInfo;
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{
        BinaryVersion, ClusterView, Decision, EpochView, Lacking, Location, NodeState, NodeView,
        Phase, RegistryView, Settings, ShardView,
    };
    use serde_json::Value;

    fn check_json_superset(actual: &Value, expected: &Value, path: &str) -> Result<(), String> {
        match (actual, expected) {
            (Value::Object(act), Value::Object(exp)) => {
                for (key, exp_val) in exp {
                    let child_path = format!("{path}.{key}");
                    let Some(act_val) = act.get(key) else {
                        return Err(format!(
                            "missing or renamed CLI --json field {child_path}: keep v1 field names or bump version"
                        ));
                    };
                    check_json_superset(act_val, exp_val, &child_path)?;
                }
                Ok(())
            }
            (Value::Array(act), Value::Array(exp)) => {
                if act.len() != exp.len() {
                    return Err(format!(
                        "JSON array length changed at {path}: got {}, pinned {}",
                        act.len(),
                        exp.len()
                    ));
                }
                for (idx, (a, e)) in act.iter().zip(exp.iter()).enumerate() {
                    check_json_superset(a, e, &format!("{path}[{idx}]"))?;
                }
                Ok(())
            }
            (a, e) if a == e => Ok(()),
            (a, e) => Err(format!("JSON value changed at {path}: got {a}, pinned {e}")),
        }
    }

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0xaa; 16]);
    let gen_id = GenerationId([0x22; 16]);
    let backend = StubBackend::new(cluster, gen_id);
    let admin_seed = NKeySeed::generate_user();
    let admin_path = write_seed_file(dir.path(), "admin.nk", &admin_seed);
    let admin = admin_path.to_str().expect("utf8");

    let off = |v: u64| Offset::new(v).expect("offset");
    let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
    let inc = |node: u64, slot: u64| Incarnation {
        generation: gen_id,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        NodeView {
            replica: ReplicaId(1),
            key: autobus_core::id::NodeKey([0x01; 32]),
            url: "wss://n1.example.com:7422".into(),
            zone: Some("zone-a".into()),
            roles: autobus_core::id::Roles::ALL,
            weight: 1,
            state: NodeState::Active,
            changed: Slot(10),
            up: true,
            boot: Some(Slot(11)),
            stopped: false,
            compared: true,
            binary: Some(BinaryVersion {
                name: "0.1.0".into(),
                max_cluster: 1,
            }),
            ..plain_node(1)
        },
    );
    nodes.insert(
        NodeId(2),
        NodeView {
            replica: ReplicaId(2),
            key: autobus_core::id::NodeKey([0x02; 32]),
            url: "wss://n2.example.com:7422".into(),
            zone: Some("zone-b".into()),
            roles: autobus_core::id::Roles::STORAGE,
            weight: 1,
            state: NodeState::Blocked,
            changed: Slot(12),
            up: false,
            boot: Some(Slot(5)),
            stopped: false,
            compared: false,
            binary: Some(BinaryVersion {
                name: "0.1.0".into(),
                max_cluster: 1,
            }),
            ..plain_node(2)
        },
    );

    let k0_e1 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let k0_e2 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::new(2).expect("e2"),
    };
    let locs = vec![Location {
        node: NodeId(1),
        range: range(1, 20),
    }];
    let s0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: Some(k0_e2),
        epochs: vec![
            Arc::new(EpochView {
                created: Slot(1),
                superseded: Some(Slot(5)),
                phase: Phase::Recovered,
                last_transition_ms: 10_000,
                fenced: vec![NodeId(1)],
                committed_prefix: off(20),
                durable: vec![off(20)],
                decision: Some(Decision {
                    decided_at: Slot(6),
                    version: 0,
                    end: off(20),
                    losses: Vec::new(),
                    sources: locs.clone(),
                    retained_bytes: Some(500),
                }),
                stopped: true,
                recovered: Some(Slot(7)),
                locations: locs,
                lacking: vec![Lacking {
                    node: NodeId(1),
                    ranges: vec![range(3, 4)],
                    at: Slot(9),
                }],
                ..plain_epoch(k0_e1, inc(1, 11), vec![inc(1, 11)])
            }),
            Arc::new(EpochView {
                created: Slot(8),
                phase: Phase::Open,
                last_transition_ms: 20_000,
                committed_prefix: off(5),
                durable: vec![off(5)],
                ..plain_epoch(k0_e2, inc(1, 11), vec![inc(1, 11)])
            }),
        ],
        high_water: Some(Epoch::new(2).expect("e2")),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: Some(Slot(8)),
        write_cap: None,
        id_hold: None,
    });

    backend.set_registry_view(Some(Arc::new(RegistryView {
        applied: Slot(30),
        time_ms: 50_000,
        tick_seq: 4,
        cluster: Arc::new(ClusterView {
            cluster_id: cluster,
            cluster_version: 1,
            generations: vec![gen_id],
            begins: vec![Slot(0)],
            destroyed: [NodeId(2)].into_iter().collect(),
            admins_only: false,
            shard_count: 1,
            max_payload: 1_048_576,
            max_dedup_window_ms: 120_000,
            settings: Settings {
                replication: 1,
                retention_ms: 60_000,
                dedup_window_ms: 96_000,
                liveness_interval_ms: 1_500,
                tick_interval_ms: 2_000,
                node_timeout_ms: 9_000,
                store_timeout_ms: 4_000,
                reseat_cooldown_ms: 20_000,
                follow_interval_ms: 350,
                max_tick_delta_ms: 45_000,
                placement_holddown_ms: 25_000,
                trickle_rebalance_rate: 3,
                recovery_takeover_timeout_ms: 20_000,
                fresh_dial_interval_ms: 45_000,
                lag_reply_budget_ms: 12_000,
                seal_clean_wait_ms: 750,
                max_planned_moves: 5,
                max_stalled_moves: 3,
                unrecovered_write_cap_bytes: 33_554_432,
                unrecovered_write_cap_age_ms: 300_000,
            },
            configured: Slot(1),
            voters: vec![ReplicaId(1)],
            elected: Slot(1),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(BTreeMap::new()),
        tokens: Arc::new(BTreeMap::new()),
        shards: vec![s0],
    })));
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    backend.script_queue_info(Ok(QueueInfo {
        first: Some(Position::new(gen_id, Epoch::FIRST, off(1)).expect("p1")),
        last: Some(Position::new(gen_id, Epoch::FIRST, off(20)).expect("p2")),
        records: 20,
        uncounted: 0,
    }));

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    let run_json = |subargs: &[&'static str]| {
        let mut args = vec!["--server", url.as_str(), "--key", admin, "--json"];
        args.extend_from_slice(subargs);
        async move {
            let out = run_cli(&args, None).await;
            assert_eq!(
                out.status.code(),
                Some(0),
                "args={args:?} stderr={}",
                String::from_utf8_lossy(&out.stderr)
            );
            serde_json::from_slice::<Value>(&out.stdout).expect("valid json stdout")
        }
    };

    // 1. autobus --json info
    let info_json = run_json(&["info"]).await;
    let pinned_info: Value = serde_json::from_str(
        r#"{
            "cluster_id": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "cluster_version": 1,
            "active_generation": "22222222222222222222222222222222",
            "generations": ["22222222222222222222222222222222"],
            "applied_slot": 30,
            "registry_time_ms": 50000,
            "tick_seq": 4,
            "shard_count": 1,
            "max_payload": 1048576,
            "max_dedup_window_ms": 120000,
            "configured_slot": 1,
            "elected_slot": 1,
            "voter_replicas": [1],
            "voter_nodes": [1],
            "settings": {
                "replication": 1,
                "retention_ms": 60000,
                "dedup_window_ms": 96000,
                "liveness_interval_ms": 1500,
                "tick_interval_ms": 2000,
                "node_timeout_ms": 9000,
                "store_timeout_ms": 4000,
                "reseat_cooldown_ms": 20000,
                "follow_interval_ms": 350,
                "max_tick_delta_ms": 45000,
                "placement_holddown_ms": 25000,
                "trickle_rebalance_rate": 3,
                "recovery_takeover_timeout_ms": 20000,
                "fresh_dial_interval_ms": 45000,
                "lag_reply_budget_ms": 12000,
                "seal_clean_wait_ms": 750,
                "max_planned_moves": 5,
                "max_stalled_moves": 3,
                "unrecovered_write_cap_bytes": 33554432,
                "unrecovered_write_cap_age_ms": 300000
            },
            "moves": {
                "waiting": 0,
                "running": 0,
                "stalled": 0,
                "unresolved": 0,
                "blocked": 0,
                "may_start": 5,
                "has_place": true
            },
            "node_count": 2,
            "active_tokens": 0,
            "admins_only": false
        }"#,
    )
    .expect("pinned info");
    check_json_superset(&info_json, &pinned_info, "cli.info").expect("cli info schema");

    // 2. autobus --json node list
    let nl_json = run_json(&["node", "list"]).await;
    let pinned_nl: Value = serde_json::from_str(
        r#"{
            "applied_slot": 30,
            "nodes": [
                {
                    "node_id": 1,
                    "replica_id": 1,
                    "key": "0101010101010101010101010101010101010101010101010101010101010101",
                    "url": "wss://n1.example.com:7422",
                    "zone": "zone-a",
                    "roles": ["storage", "sequencer"],
                    "weight": 1,
                    "state": "active",
                    "changed_slot": 10,
                    "full": false,
                    "draining": false,
                    "shards_to_give_up": 0,
                    "up": true,
                    "boot_slot": 11,
                    "binary_version": "0.1.0",
                    "max_cluster_version": 1,
                    "stopped": false,
                    "compared": true,
                    "lacking_epochs": 1,
                    "voter": true,
                    "suspected_by": [],
                    "destroyed": false
                },
                {
                    "node_id": 2,
                    "replica_id": 2,
                    "state": "blocked",
                    "up": false,
                    "destroyed": true
                }
            ]
        }"#,
    )
    .expect("pinned node list");
    check_json_superset(&nl_json, &pinned_nl, "cli.node_list").expect("cli node list schema");

    // 3. autobus --json node info 1 and 2 (active + destroyed)
    let ni_json = run_json(&["node", "info", "1"]).await;
    let pinned_ni: Value = serde_json::from_str(
        r#"{
            "applied_slot": 30,
            "node_id": 1,
            "replica_id": 1,
            "key": "0101010101010101010101010101010101010101010101010101010101010101",
            "url": "wss://n1.example.com:7422",
            "zone": "zone-a",
            "roles": ["storage", "sequencer"],
            "weight": 1,
            "state": "active",
            "changed_slot": 10,
            "full": false,
            "draining": false,
            "shards_to_give_up": 0,
            "up": true,
            "boot_slot": 11,
            "binary_version": "0.1.0",
            "max_cluster_version": 1,
            "stopped": false,
            "compared": true,
            "lacking_epochs": 1,
            "voter": true,
            "suspected_by": [],
            "destroyed": false,
            "sequencer_shards": 1,
            "replica_shards": 1
        }"#,
    )
    .expect("pinned node info");
    check_json_superset(&ni_json, &pinned_ni, "cli.node_info").expect("cli node info schema");

    let ni2_json = run_json(&["node", "info", "2"]).await;
    let pinned_ni2: Value = serde_json::from_str(
        r#"{
            "applied_slot": 30,
            "node_id": 2,
            "state": "blocked",
            "up": false,
            "destroyed": true,
            "sequencer_shards": 0,
            "replica_shards": 0
        }"#,
    )
    .expect("pinned destroyed node info");
    check_json_superset(&ni2_json, &pinned_ni2, "cli.node_info_destroyed")
        .expect("cli destroyed node info schema");

    // 4. autobus --json shard list
    let sl_json = run_json(&["shard", "list"]).await;
    let pinned_sl: Value = serde_json::from_str(
        r#"{
            "applied_slot": 30,
            "registry_time_ms": 50000,
            "shards": [
                {
                    "shard": 0,
                    "current_generation": "22222222222222222222222222222222",
                    "current_epoch": 2,
                    "phase": "open",
                    "sequencer": "22222222222222222222222222222222:1:11",
                    "replicas": ["22222222222222222222222222222222:1:11"],
                    "retained_epochs": 2,
                    "unresolved_count": 0,
                    "highest_epoch": 2,
                    "store_gate": 8,
                    "id_ready": true,
                    "stalled": false,
                    "has_to_move": false,
                    "blocked_on": [],
                    "retained_bytes": 500
                }
            ]
        }"#,
    )
    .expect("pinned shard list");
    check_json_superset(&sl_json, &pinned_sl, "cli.shard_list").expect("cli shard list schema");

    // 5. autobus --json shard info 0
    let si_json = run_json(&["shard", "info", "0"]).await;
    let pinned_si: Value = serde_json::from_str(
        r#"{
            "applied_slot": 30,
            "registry_time_ms": 50000,
            "shard": 0,
            "current_generation": "22222222222222222222222222222222",
            "current_epoch": 2,
            "highest_epoch": 2,
            "trim_hold": {
                "reason": "no_mark",
                "retention_ms": 60000,
                "trim_after_ms": 121875
            },
            "store_gate": 8,
            "id_ready": true,
            "stalled": false,
            "has_to_move": false,
            "epochs": [
                {
                    "generation": "22222222222222222222222222222222",
                    "shard": 0,
                    "epoch": 1,
                    "phase": "recovered",
                    "sequencer": "22222222222222222222222222222222:1:11",
                    "replicas": ["22222222222222222222222222222222:1:11"],
                    "dedup_window_ms": 120000,
                    "created_slot": 1,
                    "floor": 0,
                    "superseded_slot": 5,
                    "last_transition_ms": 10000,
                    "fenced": [1],
                    "committed_prefix": 20,
                    "durable": [
                        {
                            "node_id": 1,
                            "incarnation": "22222222222222222222222222222222:1:11",
                            "offset": 20
                        }
                    ],
                    "durable_prefix": 20,
                    "repair_from": 20,
                    "repair_ranges": [],
                    "stopped": true,
                    "recovered_slot": 7,
                    "decision": {
                        "decided_at_slot": 6,
                        "version": 0,
                        "end": 20,
                        "losses": [],
                        "sources": [{"node_id": 1, "first": 1, "last": 20}],
                        "retained_bytes": 500
                    },
                    "locations": [{"node_id": 1, "first": 1, "last": 20}],
                    "lacking": [
                        {
                            "node_id": 1,
                            "ranges": [{"first": 3, "last": 4}],
                            "at_slot": 9
                        }
                    ],
                    "blocked_on": []
                },
                {
                    "generation": "22222222222222222222222222222222",
                    "shard": 0,
                    "epoch": 2,
                    "phase": "open",
                    "committed_prefix": 5,
                    "durable_prefix": 5,
                    "repair_from": 5,
                    "stopped": false
                }
            ]
        }"#,
    )
    .expect("pinned shard info");
    check_json_superset(&si_json, &pinned_si, "cli.shard_info").expect("cli shard info schema");

    // 6. autobus --json queue info orders
    let qi_json = run_json(&["queue", "info", "orders"]).await;
    let pinned_qi: Value = serde_json::from_str(
        r#"{
            "queue": "orders",
            "first": "22222222222222222222222222222222:1:1",
            "last": "22222222222222222222222222222222:1:20",
            "records": 20,
            "uncounted": 0
        }"#,
    )
    .expect("pinned queue info");
    check_json_superset(&qi_json, &pinned_qi, "cli.queue_info").expect("cli queue info schema");

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_queue_info_prints_shard_in_text_only() {
    use autobus_core::hash::shard_of;
    use autobus_core::id::Slot;
    use autobus_core::registry::KeyView;
    use autobus_nats::QueueInfoResponse;

    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x61; 16]);
    let gen_id = GenerationId([0x62; 16]);
    let read_seed = NKeySeed::generate_user();
    let key_path = write_seed_file(dir.path(), "read.nk", &read_seed);
    let key_str = key_path.to_str().expect("utf8");

    let backend = StubBackend::new(cluster, gen_id);
    let mut view = build_cli_ops_view(cluster, gen_id);
    // Use a non-default shard count so the test proves the CLI derives the
    // shard from cluster INFO rather than hardcoding 256.
    Arc::make_mut(&mut view.cluster).shard_count = 64;
    Arc::make_mut(&mut view.keys).insert(
        read_seed.client_key(),
        KeyView {
            permissions: Permissions::READ,
            name: Some("reader".into()),
            by: None,
            changed: Slot(1),
        },
    );
    backend.set_registry_view(Some(Arc::new(view)));
    backend.grant_key(read_seed.client_key(), Permissions::READ);

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    let queue = QueueName::new("orders.eu").expect("queue");
    let expected_shard = shard_of(&queue, 64);

    let text_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key_str,
            "queue",
            "info",
            "orders.eu",
        ],
        None,
    )
    .await;
    assert_eq!(
        text_out.status.code(),
        Some(0),
        "stderr={}",
        String::from_utf8_lossy(&text_out.stderr)
    );
    let text = String::from_utf8_lossy(&text_out.stdout);
    let lines: Vec<&str> = text.lines().collect();
    assert!(lines.len() >= 2, "out={text}");
    assert_eq!(lines[0], "queue: orders.eu", "out={text}");
    assert_eq!(
        lines[1],
        format!("shard: {}", expected_shard.0),
        "shard line must appear right behind queue: out={text}"
    );

    let json_out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key_str,
            "--json",
            "queue",
            "info",
            "orders.eu",
        ],
        None,
    )
    .await;
    assert_eq!(json_out.status.code(), Some(0));
    let json_val: serde_json::Value = serde_json::from_slice(&json_out.stdout).expect("json");
    assert!(
        json_val.get("shard").is_none(),
        "--json queue info must stay unchanged: {json_val}"
    );
    let parsed: QueueInfoResponse =
        serde_json::from_slice(&json_out.stdout).expect("QueueInfoResponse");
    assert_eq!(parsed.queue, "orders.eu");

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn cli_read_out_of_reach_prints_full_text_once_on_give_up() {
    let dir = tempdir().expect("tempdir");
    let cluster = ClusterId([0x71; 16]);
    let gen_id = GenerationId([0x7d; 16]);
    let read_seed = NKeySeed::generate_user();
    let key_path = write_seed_file(dir.path(), "read.nk", &read_seed);
    let key_str = key_path.to_str().expect("utf8");

    let backend = StubBackend::new(cluster, gen_id);
    backend.grant_key(read_seed.client_key(), Permissions::READ);
    let from = Position::new(
        gen_id,
        Epoch::new(7).expect("epoch"),
        Offset::new(42).expect("offset"),
    )
    .expect("position");
    let err = ReadError::OutOfReach {
        shard: autobus_core::id::ShardId(17),
        from,
    };
    let expected_msg = err.to_string();
    backend.set_sticky_read_error(Some(err));

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    let out = run_cli(
        &[
            "--server",
            &url,
            "--key",
            key_str,
            "--timeout",
            "200ms",
            "read",
            "orders",
        ],
        None,
    )
    .await;
    assert_eq!(out.status.code(), Some(3));
    assert!(out.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(
        stderr.matches(&expected_msg).count(),
        1,
        "expected full OutOfReach text once on stderr, got: {stderr:?}"
    );
    assert_eq!(
        stderr.lines().count(),
        1,
        "expected single stderr line on give-up, got: {stderr:?}"
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[cfg(not(target_os = "linux"))]
#[tokio::test]
async fn non_linux_cli_hides_and_refuses_node_commands() {
    let help = run_cli(&["--help"], None).await;
    assert_eq!(help.status.code(), Some(0));
    let help_stdout = String::from_utf8_lossy(&help.stdout);
    assert!(
        help_stdout.contains("pub") && help_stdout.contains("read") && help_stdout.contains("node"),
        "expected client/admin commands in --help: {help_stdout}"
    );
    assert!(
        help_stdout.contains("requires Linux"),
        "expected Linux-only note in --help: {help_stdout}"
    );
    for hidden in ["  init ", "  join ", "  run ", "  local "] {
        assert!(
            !help_stdout.contains(hidden),
            "node command {hidden:?} must be hidden from --help on non-Linux: {help_stdout}"
        );
    }

    for args in [
        &["init", "--data", "dir"][..],
        &["join", "--data", "dir", "--seed", "ws://127.0.0.1:7422"][..],
        &["run", "--data", "dir"][..],
        &["local", "inspect", "--data", "dir"][..],
        &["run", "--help"][..],
    ] {
        let out = run_cli(args, None).await;
        assert_eq!(
            out.status.code(),
            Some(2),
            "args={args:?} stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(
            stderr.contains("only supported on Linux"),
            "args={args:?} stderr={stderr}"
        );
    }
}

#[tokio::test]
async fn wireguard_flag_and_env_reject_missing_and_invalid_files_with_exit_2() {
    let dir = tempdir().expect("tempdir");
    let seed = NKeySeed::generate_user();
    let key_path = write_seed_file(dir.path(), "wg-client.nk", &seed);
    let key_str = key_path.to_str().expect("utf8");
    let missing_wg = dir.path().join("missing-wg.conf");
    let missing_wg_str = missing_wg.to_str().expect("utf8");

    // 1. --wireguard with a missing file fails with exit code 2.
    let out_flag = run_cli(
        &[
            "--server",
            "ws://10.7.0.2:7422",
            "--key",
            key_str,
            "--wireguard",
            missing_wg_str,
            "info",
        ],
        None,
    )
    .await;
    assert_eq!(
        out_flag.status.code(),
        Some(2),
        "stderr={}",
        String::from_utf8_lossy(&out_flag.stderr)
    );
    let flag_stderr = String::from_utf8_lossy(&out_flag.stderr);
    assert!(
        flag_stderr.contains("--wireguard"),
        "expected --wireguard in stderr, got: {flag_stderr}"
    );

    // 2. AUTOBUS_WIREGUARD with an invalid wg-quick file fails with exit code 2
    //    and never leaks file values.
    let invalid_wg = dir.path().join("invalid-wg.conf");
    fs::write(
        &invalid_wg,
        "[Interface]\nUnknownKey = super-secret-value\n",
    )
    .expect("write");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&invalid_wg, fs::Permissions::from_mode(0o600)).expect("chmod 600");
    }

    let key_owned = key_str.to_owned();
    let invalid_wg_owned = invalid_wg.to_str().expect("utf8").to_owned();
    let out_env = tokio::task::spawn_blocking(move || {
        Command::new(BIN)
            .args(["info"])
            .env("AUTOBUS_SERVER", "ws://10.7.0.2:7422")
            .env("AUTOBUS_KEY", &key_owned)
            .env("AUTOBUS_WIREGUARD", &invalid_wg_owned)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .output()
            .expect("run autobus with AUTOBUS_WIREGUARD")
    })
    .await
    .expect("join");
    assert_eq!(
        out_env.status.code(),
        Some(2),
        "stderr={}",
        String::from_utf8_lossy(&out_env.stderr)
    );
    let env_stderr = String::from_utf8_lossy(&out_env.stderr);
    assert!(
        env_stderr.contains("--wireguard"),
        "expected --wireguard in stderr, got: {env_stderr}"
    );
    assert!(
        !env_stderr.contains("super-secret-value"),
        "stderr must never leak config values: {env_stderr}"
    );
}
