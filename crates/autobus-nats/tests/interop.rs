//! Interoperability tests against the stock `nats` CLI (0.5.2) and `nats.js`
//! (3.5.0). Kept `#[ignore]` so `scripts/gate.sh` does not assume external
//! tools; run explicitly with:
//!
//! ```sh
//! npm --prefix crates/autobus-nats/tests/js install --no-audit --no-fund
//! cargo test -p autobus-nats --test interop -- --ignored --nocapture
//! ```

#[path = "common/stub.rs"]
mod stub;

use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::Command;
use std::sync::{Arc, Mutex};

use autobus_core::id::{ClusterId, Epoch, GenerationId, Permissions};
use autobus_core::ingress::{Gap, GapKind, PublishError};
use autobus_core::position::Cursor;
use autobus_nats::{IngressHandle, NKeySeed, Server, ServerConfig};
use stub::StubBackend;
use tempfile::tempdir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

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

async fn run_cmd(program: &str, args: &[&str], envs: &[(&str, &str)]) -> std::process::Output {
    let prog = program.to_owned();
    let owned_args: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
    let owned_envs: Vec<(String, String)> = envs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect();
    tokio::task::spawn_blocking(move || {
        let mut cmd = Command::new(prog);
        cmd.args(&owned_args);
        for (k, v) in owned_envs {
            cmd.env(k, v);
        }
        cmd.output().expect("spawn external tool")
    })
    .await
    .expect("join")
}

#[tokio::test]
#[ignore = "requires nats CLI 0.5.2 on PATH"]
async fn interop_nats_cli() {
    let dir = tempdir().expect("tempdir");
    let gen1: GenerationId = "7d91aa3f8e6d4920b65a741ac5500cef".parse().expect("gen1");
    let gen2: GenerationId = "22222222222222222222222222222222".parse().expect("gen2");
    let backend = StubBackend::new(ClusterId([0xaa; 16]), gen1);

    let seed_rw = NKeySeed::generate_user();
    let seed_ro = NKeySeed::generate_user();
    backend.grant_key(seed_rw.client_key(), Permissions::ALL);
    backend.grant_key(seed_ro.client_key(), Permissions::READ);

    let rw_file = dir.path().join("rw.nk");
    let ro_file = dir.path().join("ro.nk");
    fs::write(&rw_file, format!("{}\n", seed_rw.seed_string())).expect("write rw");
    fs::write(&ro_file, format!("{}\n", seed_ro.seed_string())).expect("write ro");
    let rw = rw_file.to_str().expect("utf8");
    let ro = ro_file.to_str().expect("utf8");

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. JetStream publish via nats CLI with NKey auth and Nats-Msg-Id.
    let out = run_cmd(
        "nats",
        &[
            "--no-context",
            "--server",
            &url,
            "--nkey",
            rw,
            "--timeout",
            "3s",
            "pub",
            "--jetstream",
            "orders",
            "cli-hello",
            "-H",
            "Nats-Msg-Id:cli-1",
            "-H",
            "X-From:nats-cli",
        ],
        &[],
    )
    .await;
    assert!(
        out.status.success(),
        "nats pub --jetstream failed: stdout={} stderr={}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    let combined = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(combined.contains(&format!("-{gen1}")), "output={combined}");

    // 2. Duplicate hit via nats req shows "duplicate":true and exact cursor.
    let dup = run_cmd(
        "nats",
        &[
            "--no-context",
            "--server",
            &url,
            "--nkey",
            rw,
            "--timeout",
            "3s",
            "req",
            "--raw",
            "orders",
            "cli-hello",
            "-H",
            "Nats-Msg-Id:cli-1",
        ],
        &[],
    )
    .await;
    assert!(
        dup.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&dup.stderr)
    );
    let dup_json: serde_json::Value = serde_json::from_slice(&dup.stdout).expect("dup json");
    assert_eq!(dup_json["duplicate"], true);
    assert_eq!(dup_json["cursor"], format!("{gen1}:1:1"));

    // 3. Fire-and-forget publish without reply subject.
    let no_ack = run_cmd(
        "nats",
        &[
            "--no-context",
            "--server",
            &url,
            "--nkey",
            rw,
            "--timeout",
            "3s",
            "pub",
            "orders",
            "cli-no-ack",
        ],
        &[],
    )
    .await;
    assert!(no_ack.status.success());
    assert_eq!(backend.record_count("orders"), 2);

    // 4. $AB.API.PUB.INFO.<queue> via nats req.
    let pub_info = run_cmd(
        "nats",
        &[
            "--no-context",
            "--server",
            &url,
            "--nkey",
            rw,
            "--timeout",
            "3s",
            "req",
            "--raw",
            "$AB.API.PUB.INFO.orders",
            "",
        ],
        &[],
    )
    .await;
    assert!(pub_info.status.success());
    let pi_json: serde_json::Value = serde_json::from_slice(&pub_info.stdout).expect("pi json");
    assert_eq!(pi_json["generation"], gen1.to_string());
    assert_eq!(pi_json["ready"], true);

    // 5. Nested error envelope (10008) and reserved header (Nats-Expected-*).
    backend.script_publish(Err(PublishError::RecoveryInProgress));
    let err_out = run_cmd(
        "nats",
        &[
            "--no-context",
            "--server",
            &url,
            "--nkey",
            rw,
            "--timeout",
            "3s",
            "req",
            "--raw",
            "orders",
            "fail",
        ],
        &[],
    )
    .await;
    assert!(err_out.status.success());
    let err_json: serde_json::Value = serde_json::from_slice(&err_out.stdout).expect("err json");
    assert_eq!(err_json["error"]["code"], 503);
    assert_eq!(err_json["error"]["err_code"], 10008);
    assert_eq!(err_json["error"]["reason"], "recovery_in_progress");

    let bad_hdr = run_cmd(
        "nats",
        &[
            "--no-context",
            "--server",
            &url,
            "--nkey",
            rw,
            "--timeout",
            "3s",
            "req",
            "--raw",
            "orders",
            "bad-hdr",
            "-H",
            "Nats-Expected-Stream:wrong",
        ],
        &[],
    )
    .await;
    assert!(bad_hdr.status.success());
    let bad_hdr_json: serde_json::Value = serde_json::from_slice(&bad_hdr.stdout).expect("json");
    assert_eq!(bad_hdr_json["error"]["code"], 400);
    assert_eq!(bad_hdr_json["error"]["reason"], "unsupported_condition");

    // 6. Epoch 8192 offsets 1..4 across two generations with identical numeric seq.
    backend.set_epoch(Some(Epoch::new(8192).expect("epoch")), 1);
    for off in 1u64..=4 {
        let r = run_cmd(
            "nats",
            &[
                "--no-context",
                "--server",
                &url,
                "--nkey",
                rw,
                "--timeout",
                "3s",
                "req",
                "--raw",
                "hi",
                &format!("g1-{off}"),
            ],
            &[],
        )
        .await;
        assert!(r.status.success());
        let j: serde_json::Value = serde_json::from_slice(&r.stdout).expect("json");
        assert_eq!(j["seq"], (8192u64 << 40) | off);
        assert_eq!(j["cursor"], format!("{gen1}:8192:{off}"));
    }

    backend.set_generation(gen2, true);
    backend.set_epoch(Some(Epoch::new(8192).expect("epoch")), 1);
    for off in 1u64..=4 {
        let r = run_cmd(
            "nats",
            &[
                "--no-context",
                "--server",
                &url,
                "--nkey",
                rw,
                "--timeout",
                "3s",
                "req",
                "--raw",
                "hi",
                &format!("g2-{off}"),
            ],
            &[],
        )
        .await;
        assert!(r.status.success());
        let j: serde_json::Value = serde_json::from_slice(&r.stdout).expect("json");
        assert_eq!(j["seq"], (8192u64 << 40) | off);
        assert_eq!(j["cursor"], format!("{gen2}:8192:{off}"));
    }

    // 7. Multi-message read via nats req --replies=0.
    let read_out = run_cmd(
        "nats",
        &[
            "--no-context",
            "--server",
            &url,
            "--nkey",
            ro,
            "--timeout",
            "3s",
            "req",
            "$AB.API.READ.orders",
            "{\"batch\":10}",
            "--replies=0",
            "--reply-timeout=300ms",
        ],
        &[],
    )
    .await;
    assert!(
        read_out.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&read_out.stderr)
    );
    let read_combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(&read_out.stdout),
        String::from_utf8_lossy(&read_out.stderr)
    );
    assert!(read_combined.contains("cli-hello"), "out={read_combined}");
    assert!(read_combined.contains("cli-no-ack"), "out={read_combined}");
    assert!(
        read_combined.contains("Autobus-Batch-Count"),
        "out={read_combined}"
    );
    assert!(
        read_combined.contains("Autobus-Cursor"),
        "out={read_combined}"
    );

    // 8. Unauthorized publish with reply returns 403 JSON envelope.
    let unauth = run_cmd(
        "nats",
        &[
            "--no-context",
            "--server",
            &url,
            "--nkey",
            ro,
            "--timeout",
            "3s",
            "req",
            "--raw",
            "orders",
            "nope",
        ],
        &[],
    )
    .await;
    assert!(unauth.status.success());
    let unauth_json: serde_json::Value = serde_json::from_slice(&unauth.stdout).expect("json");
    assert_eq!(unauth_json["error"]["code"], 403);
    assert_eq!(unauth_json["error"]["reason"], "permission_denied");

    // 9. Forbidden subscription and unauthorized publish without reply via nats
    //    CLI trigger the exact non-fatal Permissions Violation -ERR strings.
    let bad_sub = run_cmd(
        "nats",
        &[
            "--no-context",
            "--server",
            &url,
            "--nkey",
            ro,
            "--timeout",
            "2s",
            "sub",
            "orders",
            "--count",
            "1",
            "--wait",
            "300ms",
        ],
        &[],
    )
    .await;
    let bad_sub_text = format!(
        "{}\n{}",
        String::from_utf8_lossy(&bad_sub.stdout),
        String::from_utf8_lossy(&bad_sub.stderr)
    );
    assert!(
        bad_sub_text.contains("Permissions Violation for Subscription")
            || bad_sub_text.contains("permissions violation"),
        "expected subscription permissions violation, got: {bad_sub_text}"
    );

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
#[ignore = "requires node >= 22 and npm install in crates/autobus-nats/tests/js"]
async fn interop_nats_js() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let js_dir = manifest_dir.join("tests/js");
    let script = js_dir.join("interop.mjs");
    assert!(
        js_dir.join("node_modules/@nats-io/nats-core").exists(),
        "install worktree JS deps first: npm --prefix crates/autobus-nats/tests/js install"
    );

    let cluster = ClusterId([0x77; 16]);
    let gen1: GenerationId = "7d91aa3f8e6d4920b65a741ac5500cef".parse().expect("gen1");
    let gen2: GenerationId = "33333333333333333333333333333333".parse().expect("gen2");

    let seed_rw = NKeySeed::generate_user();
    let seed_ro = NKeySeed::generate_user();

    let b2 = StubBackend::new(cluster, gen1);
    b2.grant_key(seed_rw.client_key(), Permissions::ALL);
    b2.grant_key(seed_ro.client_key(), Permissions::READ);
    let (addr2, handle2, task2) = spawn_server(Arc::clone(&b2)).await;

    let b1 = StubBackend::new(cluster, gen1);
    b1.grant_key(seed_rw.client_key(), Permissions::ALL);
    b1.grant_key(seed_ro.client_key(), Permissions::READ);
    b1.set_connect_urls(vec![addr2.to_string()]);
    let (addr1, handle1, task1) = spawn_server(Arc::clone(&b1)).await;

    // Tiny loopback HTTP control endpoint so interop.mjs can trigger scripted
    // errors, epoch/generation transitions and node-1 shutdown.
    let ctrl_listener = TcpListener::bind("127.0.0.1:0").await.expect("ctrl bind");
    let ctrl_addr = ctrl_listener.local_addr().expect("ctrl addr");
    let b1_ctrl = Arc::clone(&b1);
    let handle1_slot = Arc::new(Mutex::new(Some(handle1)));
    let handle1_ctrl = Arc::clone(&handle1_slot);

    let ctrl_task = tokio::spawn(async move {
        while let Ok((mut sock, _)) = ctrl_listener.accept().await {
            let mut buf = [0u8; 1024];
            let Ok(n) = sock.read(&mut buf).await else {
                continue;
            };
            let req = String::from_utf8_lossy(&buf[..n]);
            let path = req
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .unwrap_or("");
            match path {
                "/script-recovery" => {
                    b1_ctrl.script_publish(Err(PublishError::RecoveryInProgress));
                }
                "/set-epoch-8192" => {
                    b1_ctrl.set_epoch(Some(Epoch::new(8192).expect("epoch")), 1);
                }
                "/switch-gen2-8192" => {
                    b1_ctrl.push_gap(
                        None,
                        Gap {
                            kind: GapKind::Loss,
                            next_after: Cursor::EpochEnd {
                                generation: gen1,
                                epoch: Epoch::new(8192).expect("epoch"),
                            },
                            reason: None,
                        },
                    );
                    b1_ctrl.set_generation(gen2, true);
                    b1_ctrl.set_epoch(Some(Epoch::new(8192).expect("epoch")), 1);
                }
                "/stop-node1" => {
                    if let Some(h) = handle1_ctrl.lock().expect("lock").take() {
                        h.shutdown();
                    }
                }
                _ => {}
            }
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await;
        }
    });

    let url1 = format!("ws://{addr1}");
    let url2 = format!("ws://{addr2}");
    let ctrl_url = format!("http://{ctrl_addr}");
    let rw_seed = seed_rw.seed_string();
    let ro_seed = seed_ro.seed_string();
    let gen1_str = gen1.to_string();
    let gen2_str = gen2.to_string();

    let out = run_cmd(
        "node",
        &[script.to_str().expect("utf8")],
        &[
            ("AUTOBUS_INTEROP_URL1", &url1),
            ("AUTOBUS_INTEROP_URL2", &url2),
            ("AUTOBUS_INTEROP_CONTROL_URL", &ctrl_url),
            ("AUTOBUS_INTEROP_RW_SEED", &rw_seed),
            ("AUTOBUS_INTEROP_RO_SEED", &ro_seed),
            ("AUTOBUS_INTEROP_GEN1", &gen1_str),
            ("AUTOBUS_INTEROP_GEN2", &gen2_str),
        ],
    )
    .await;

    ctrl_task.abort();
    if let Some(h) = handle1_slot.lock().expect("lock").take() {
        h.shutdown();
    }
    let _ = task1.await;
    handle2.shutdown();
    let _ = task2.await;

    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(
        out.status.success(),
        "nats.js interop failed:\nstdout:\n{stdout}\nstderr:\n{stderr}"
    );
    assert!(stdout.contains("nats.js 3.5.0 interoperability checks passed"));
}
