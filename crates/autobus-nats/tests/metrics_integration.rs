//! Integration tests for the loopback `/metrics` listener, edge metrics
//! (`autobus_edge_*`), and peer transport metrics (`autobus_peer_*`).

#[path = "common/stub.rs"]
mod stub;

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use autobus_core::id::{ClusterId, GenerationId, NodeId, Permissions, ReplicaId, Roles, Slot};
use autobus_core::ingress::{Publish, PublishError, ReadError};
use autobus_core::metrics::Page;
use autobus_core::peer::{Forward, LinkClass, PeerId, PeerMessage};
use autobus_core::queue::QueueName;
use autobus_core::registry::{ClusterView, NodeState, NodeView, RegistryView, Settings};
use autobus_core::wire::RegistryMessage;
use autobus_nats::metrics::METRICS_CONTENT_TYPE;
use autobus_nats::{
    Client, ClientConfig, ClientPublish, EdgeLimits, NKeySeed, NodeSigner, PeerConfig, PeerLimits,
    PeerSendError, ReadRequestPayload, Server, ServerConfig, peer_transport,
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use stub::{MetricsBehavior, StubBackend};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

const CLUSTER: ClusterId = ClusterId([0x41; 16]);
const GEN: GenerationId = GenerationId([0x42; 16]);

struct HttpReply {
    status: u16,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

async fn raw_http(addr: SocketAddr, method: &str, path: &str) -> io::Result<HttpReply> {
    let mut stream = TcpStream::connect(addr).await?;
    let req = format!("{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await?;
    let mut raw = Vec::new();
    stream.read_to_end(&mut raw).await?;
    let split = raw
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing HTTP header end"))?;
    let head = std::str::from_utf8(&raw[..split])
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let mut lines = head.split("\r\n");
    let status_line = lines
        .next()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing status line"))?;
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing status code"))?
        .parse()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
    let mut headers = BTreeMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let body = raw[split + 4..].to_vec();
    Ok(HttpReply {
        status,
        headers,
        body,
    })
}

async fn scrape_metrics(addr: SocketAddr) -> String {
    let reply = raw_http(addr, "GET", "/metrics")
        .await
        .expect("GET /metrics");
    assert_eq!(reply.status, 200, "unexpected status: {}", reply.status);
    assert_eq!(
        reply.headers.get("content-type").map(String::as_str),
        Some(METRICS_CONTENT_TYPE)
    );
    String::from_utf8(reply.body).expect("metrics utf8")
}

fn metric_u64(page: &str, key: &str) -> u64 {
    for line in page.lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        if let Some((name, value)) = line.split_once(' ')
            && name == key
        {
            return value
                .trim()
                .parse::<u64>()
                .unwrap_or_else(|e| panic!("bad u64 for {key}: {value:?} ({e})"));
        }
    }
    panic!("metric {key:?} not found on page:\n{page}");
}

fn metric_f64(page: &str, key: &str) -> f64 {
    for line in page.lines() {
        if line.starts_with('#') || line.is_empty() {
            continue;
        }
        if let Some((name, value)) = line.split_once(' ')
            && name == key
        {
            return value
                .trim()
                .parse::<f64>()
                .unwrap_or_else(|e| panic!("bad f64 for {key}: {value:?} ({e})"));
        }
    }
    panic!("metric {key:?} not found on page:\n{page}");
}

fn make_backend_page(val: u64) -> Page {
    let mut page = Page::default();
    page.gauge("autobus_test_backend_gauge", "Backend sample gauge.", val);
    page
}

fn client_cfg(url: &str, seed: NKeySeed) -> ClientConfig {
    ClientConfig {
        servers: vec![url.to_owned()],
        seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
    }
}

fn client_pub(queue: &str, payload: &[u8]) -> ClientPublish {
    ClientPublish {
        queue: QueueName::new(queue).expect("queue"),
        msg_id: None,
        expected_generation: None,
        min_dedup_ms: None,
        headers: Vec::new(),
        payload: Bytes::copy_from_slice(payload),
    }
}

fn read_payload(batch: u32, max_bytes: u64) -> ReadRequestPayload {
    ReadRequestPayload {
        after: None,
        start_time: None,
        tail: None,
        batch: Some(batch),
        max_bytes: Some(max_bytes),
        wait_ms: Some(0),
    }
}

#[tokio::test]
async fn metrics_listener_refuses_non_loopback_addresses() {
    let backend = StubBackend::new(CLUSTER, GEN);
    for bad in ["0.0.0.0:0", "192.0.2.1:9090", "[::]:0"] {
        let bad_addr: SocketAddr = bad.parse().expect("addr");
        let cfg = ServerConfig {
            metrics_listen: Some(bad_addr),
            ..ServerConfig::default()
        };
        let err = match Server::bind(
            "127.0.0.1:0".parse().expect("addr"),
            Arc::clone(&backend),
            cfg.clone(),
        )
        .await
        {
            Ok(_) => panic!("Server::bind must refuse non-loopback metrics address {bad}"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        let msg = err.to_string();
        assert!(
            msg.contains("loopback") && msg.contains("public listener"),
            "unexpected error for {bad}: {msg}"
        );

        let pub_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let err2 = match Server::from_listener(pub_listener, Arc::clone(&backend), cfg) {
            Ok(_) => {
                panic!("Server::from_listener must refuse non-loopback metrics address {bad}")
            }
            Err(err) => err,
        };
        assert_eq!(err2.kind(), io::ErrorKind::InvalidInput);
    }

    // Binding to an already-occupied loopback port must fail Server::bind.
    let occupied = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind occupied");
    let occupied_addr = occupied.local_addr().expect("occupied addr");
    let bind_err = match Server::bind(
        "127.0.0.1:0".parse().expect("addr"),
        Arc::clone(&backend),
        ServerConfig {
            metrics_listen: Some(occupied_addr),
            ..ServerConfig::default()
        },
    )
    .await
    {
        Ok(_) => panic!("Server::bind must fail when metrics_listen port is already in use"),
        Err(err) => err,
    };
    assert_eq!(bind_err.kind(), io::ErrorKind::AddrInUse);
    drop(occupied);
}

#[tokio::test]
async fn metrics_listener_http_contract_and_public_isolation() {
    let backend = StubBackend::new(CLUSTER, GEN);
    backend.set_metrics_behavior(MetricsBehavior::Page(make_backend_page(42)));

    let cfg = ServerConfig {
        metrics_listen: Some("127.0.0.1:0".parse().expect("addr")),
        ..ServerConfig::default()
    };
    let (server, handle) = Server::bind(
        "127.0.0.1:0".parse().expect("addr"),
        Arc::clone(&backend),
        cfg,
    )
    .await
    .expect("bind");
    let pub_addr = handle.local_addr();
    let metrics_addr = handle.metrics_addr().expect("metrics addr");
    let task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    // GET /metrics returns 200 with Prometheus Content-Type, backend page first,
    // then autobus_node_answers 1 and edge metrics appended behind it.
    let get = raw_http(metrics_addr, "GET", "/metrics")
        .await
        .expect("GET /metrics");
    assert_eq!(get.status, 200);
    assert_eq!(
        get.headers.get("content-type").map(String::as_str),
        Some(METRICS_CONTENT_TYPE)
    );
    let content_len: usize = get
        .headers
        .get("content-length")
        .expect("content-length")
        .parse()
        .expect("u64");
    assert_eq!(content_len, get.body.len());
    let body = String::from_utf8(get.body).expect("utf8");
    let backend_pos = body
        .find("autobus_test_backend_gauge 42\n")
        .expect("backend gauge present");
    let answers_pos = body
        .find("autobus_node_answers 1\n")
        .expect("node answers gauge present");
    let edge_pos = body
        .find("autobus_edge_connections 0\n")
        .expect("edge gauge present");
    assert!(
        backend_pos < answers_pos && answers_pos < edge_pos,
        "backend page must precede edge page:\n{body}"
    );

    // HEAD /metrics returns 200 with matching Content-Type and Content-Length
    // and an empty body.
    let head = raw_http(metrics_addr, "HEAD", "/metrics")
        .await
        .expect("HEAD /metrics");
    assert_eq!(head.status, 200);
    assert_eq!(
        head.headers.get("content-type").map(String::as_str),
        Some(METRICS_CONTENT_TYPE)
    );
    assert_eq!(
        head.headers
            .get("content-length")
            .and_then(|v| v.parse::<usize>().ok()),
        Some(content_len)
    );
    assert!(head.body.is_empty(), "HEAD body must be empty");

    // Any other path returns 404.
    let not_found = raw_http(metrics_addr, "GET", "/other")
        .await
        .expect("GET /other");
    assert_eq!(not_found.status, 404);
    let health_on_metrics = raw_http(metrics_addr, "GET", "/_autobus/health")
        .await
        .expect("GET /_autobus/health");
    assert_eq!(health_on_metrics.status, 404);

    // Any other method on /metrics returns 405 with Allow: GET, HEAD.
    let post = raw_http(metrics_addr, "POST", "/metrics")
        .await
        .expect("POST /metrics");
    assert_eq!(post.status, 405);
    assert_eq!(
        post.headers.get("allow").map(String::as_str),
        Some("GET, HEAD")
    );

    // Public listener never serves /metrics; it stays a WebSocket upgrade route.
    let pub_metrics = raw_http(pub_addr, "GET", "/metrics")
        .await
        .expect("public GET /metrics");
    assert_eq!(pub_metrics.status, 426);
    assert!(
        !String::from_utf8_lossy(&pub_metrics.body).contains("autobus_edge_"),
        "public listener must never emit metrics"
    );

    handle.shutdown();
    task.await.expect("server stopped");
}

#[tokio::test]
async fn metrics_listener_answers_when_backend_not_ready_or_hangs() {
    let backend = StubBackend::new(CLUSTER, GEN);
    backend.set_metrics_behavior(MetricsBehavior::NotReady);

    let cfg = ServerConfig {
        metrics_listen: Some("127.0.0.1:0".parse().expect("addr")),
        ..ServerConfig::default()
    };
    let (server, handle) = Server::bind(
        "127.0.0.1:0".parse().expect("addr"),
        Arc::clone(&backend),
        cfg,
    )
    .await
    .expect("bind");
    let metrics_addr = handle.metrics_addr().expect("metrics addr");
    let task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    // NotReady backend -> 200 with autobus_node_answers 0 and edge metrics alone.
    let page_nr = scrape_metrics(metrics_addr).await;
    assert_eq!(metric_u64(&page_nr, "autobus_node_answers"), 0);
    assert_eq!(metric_u64(&page_nr, "autobus_edge_connections"), 0);
    assert!(!page_nr.contains("autobus_test_backend_gauge"));

    // Hanging backend -> times out after 2 s, still returns 200 with
    // autobus_node_answers 0 and edge metrics intact.
    backend.set_metrics_behavior(MetricsBehavior::Hang);
    let started = Instant::now();
    let page_hang = scrape_metrics(metrics_addr).await;
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(1800) && elapsed < Duration::from_secs(4),
        "expected ~2s backend timeout, got {elapsed:?}"
    );
    assert_eq!(metric_u64(&page_hang, "autobus_node_answers"), 0);
    assert_eq!(metric_u64(&page_hang, "autobus_edge_connections"), 0);

    handle.shutdown();
    task.await.expect("server stopped");
}

#[tokio::test]
async fn metrics_listener_caps_concurrent_scrapes_with_503() {
    let backend = StubBackend::new(CLUSTER, GEN);
    let entered = Arc::new(AtomicUsize::new(0));
    let entered_notify = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let released = Arc::new(AtomicBool::new(false));
    backend.set_metrics_behavior(MetricsBehavior::Hold {
        entered: Arc::clone(&entered),
        entered_notify: Arc::clone(&entered_notify),
        release: Arc::clone(&release),
        released: Arc::clone(&released),
        page: make_backend_page(7),
    });

    let cfg = ServerConfig {
        metrics_listen: Some("127.0.0.1:0".parse().expect("addr")),
        ..ServerConfig::default()
    };
    let (server, handle) = Server::bind(
        "127.0.0.1:0".parse().expect("addr"),
        Arc::clone(&backend),
        cfg,
    )
    .await
    .expect("bind");
    let metrics_addr = handle.metrics_addr().expect("metrics addr");
    let task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    // Launch 4 concurrent scrapes that park inside backend.metrics().
    let mut parked = Vec::new();
    for _ in 0..4 {
        parked.push(tokio::spawn(async move {
            raw_http(metrics_addr, "GET", "/metrics")
                .await
                .expect("parked GET /metrics")
        }));
    }

    // Wait until all 4 slots are occupied inside backend.metrics().
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let notified = entered_notify.notified();
            if entered.load(Ordering::Acquire) >= 4 {
                break;
            }
            notified.await;
        }
    })
    .await
    .expect("4 scrapes entered backend");

    // Excess scrapes get 503 immediately without waiting on the barrier.
    let excess_start = Instant::now();
    let excess1 = raw_http(metrics_addr, "GET", "/metrics")
        .await
        .expect("excess 1");
    let excess2 = raw_http(metrics_addr, "HEAD", "/metrics")
        .await
        .expect("excess 2");
    assert_eq!(excess1.status, 503);
    assert_eq!(excess2.status, 503);
    assert!(excess2.body.is_empty());
    assert!(
        excess_start.elapsed() < Duration::from_secs(1),
        "503 should be immediate"
    );

    // Release the 4 held scrapes and verify they all succeed with 200.
    released.store(true, Ordering::Release);
    release.notify_waiters();
    for jh in parked {
        let reply = jh.await.expect("join");
        assert_eq!(reply.status, 200);
        let text = String::from_utf8(reply.body).expect("utf8");
        assert_eq!(metric_u64(&text, "autobus_node_answers"), 1);
        assert_eq!(metric_u64(&text, "autobus_test_backend_gauge"), 7);
    }

    handle.shutdown();
    task.await.expect("server stopped");
}

#[tokio::test]
async fn metrics_listener_answers_while_not_ready_and_stops_last_at_shutdown() {
    let backend = StubBackend::new(CLUSTER, GEN);
    backend.set_metrics_behavior(MetricsBehavior::Page(make_backend_page(9)));
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);

    let limits = EdgeLimits {
        shutdown_timeout: Duration::from_secs(3),
        noreply_drain_timeout: Duration::from_secs(2),
        ..EdgeLimits::default()
    };
    let cfg = ServerConfig {
        limits,
        metrics_listen: Some("127.0.0.1:0".parse().expect("addr")),
        ..ServerConfig::default()
    };
    let (server, handle) = Server::bind(
        "127.0.0.1:0".parse().expect("addr"),
        Arc::clone(&backend),
        cfg,
    )
    .await
    .expect("bind");
    let pub_addr = handle.local_addr();
    let metrics_addr = handle.metrics_addr().expect("metrics addr");
    let task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    // While not ready (draining / admitting no clients), /_autobus/ready returns
    // 503, yet /metrics still answers 200.
    backend.set_ready(false);
    let ready = raw_http(pub_addr, "GET", "/_autobus/ready")
        .await
        .expect("ready");
    assert_eq!(ready.status, 503);
    let page_draining = scrape_metrics(metrics_addr).await;
    assert_eq!(metric_u64(&page_draining, "autobus_node_answers"), 1);
    assert_eq!(metric_u64(&page_draining, "autobus_test_backend_gauge"), 9);

    // Re-enable readiness, connect a client, and kick off a slow noreply publish
    // so the public WebSocket task stays in its noreply drain window during
    // shutdown.
    backend.set_ready(true);
    let client = Client::connect(client_cfg(&format!("ws://{pub_addr}"), seed))
        .await
        .expect("connect");
    backend.set_publish_delay(Duration::from_millis(600));
    client
        .publish_no_ack(&client_pub("orders", b"slow"))
        .await
        .expect("noreply pub");
    // Give the server a moment to spawn the noreply backend task before shutdown.
    tokio::time::sleep(Duration::from_millis(80)).await;

    // Begin server shutdown: public accept loop stops immediately, public WS
    // task drains the 600 ms noreply publish, and /metrics MUST remain alive
    // until that public task finishes.
    handle.shutdown();
    tokio::time::sleep(Duration::from_millis(80)).await;
    let page_during_shutdown = scrape_metrics(metrics_addr).await;
    assert_eq!(metric_u64(&page_during_shutdown, "autobus_node_answers"), 1);

    // Wait for server shutdown to complete; now the metrics listener is closed.
    task.await.expect("server stopped");
    assert!(
        TcpStream::connect(metrics_addr).await.is_err(),
        "metrics listener must close after server shutdown completes"
    );
    client.close().await;
}

#[tokio::test]
async fn edge_metrics_moved_by_each_counted_event() {
    let backend = StubBackend::new(CLUSTER, GEN);
    backend.set_metrics_behavior(MetricsBehavior::Page(make_backend_page(1)));

    let all_seed = NKeySeed::generate_user();
    let pub_only_seed = NKeySeed::generate_user();
    let read_only_seed = NKeySeed::generate_user();
    let unknown_seed = NKeySeed::generate_user();
    backend.grant_key(all_seed.client_key(), Permissions::ALL);
    backend.grant_key(pub_only_seed.client_key(), Permissions::PUBLISH);
    backend.grant_key(read_only_seed.client_key(), Permissions::READ);

    let limits = EdgeLimits {
        max_connections: 2,
        auth_timeout: Duration::from_millis(150),
        max_inflight_msgs_per_conn: 1,
        max_subs_per_conn: 2,
        max_outbound_bytes_per_conn: 1024,
        ..EdgeLimits::default()
    };
    let cfg = ServerConfig {
        limits,
        metrics_listen: Some("127.0.0.1:0".parse().expect("addr")),
        ..ServerConfig::default()
    };
    let (server, handle) = Server::bind(
        "127.0.0.1:0".parse().expect("addr"),
        Arc::clone(&backend),
        cfg,
    )
    .await
    .expect("bind");
    let pub_addr = handle.local_addr();
    let metrics_addr = handle.metrics_addr().expect("metrics addr");
    let ws_url = format!("ws://{pub_addr}");
    let task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    // 1. Rejected: not_ready.
    backend.set_ready(false);
    let _ = raw_http(pub_addr, "GET", "/").await;
    backend.set_ready(true);

    // 2. Rejected: bad_upgrade.
    let bad_up = raw_http(pub_addr, "GET", "/").await.expect("bad upgrade");
    assert_eq!(bad_up.status, 426);

    // 3. Rejected: auth (unknown key).
    let auth_err = Client::connect(client_cfg(&ws_url, unknown_seed)).await;
    assert!(auth_err.is_err());

    // 4. Rejected: auth_timeout (raw WS that never sends CONNECT).
    {
        let (mut ws, _) = connect_async(&ws_url).await.expect("raw ws");
        let _info = ws.next().await;
        // Wait for auth_timeout (150ms) and server -ERR/close.
        while let Some(Ok(_)) = ws.next().await {}
    }

    // 5. Rejected: protocol (raw WS sending a Text frame before CONNECT).
    {
        let (mut ws, _) = connect_async(&ws_url).await.expect("raw ws");
        let _info = ws.next().await;
        let _ = ws.send(Message::Text("bad".into())).await;
        while let Some(Ok(_)) = ws.next().await {}
    }

    // 6. Connections now, accepted, and rejected by limit (max_connections = 2).
    let c1 = Client::connect(client_cfg(&ws_url, all_seed.clone()))
        .await
        .expect("c1");
    let c2 = Client::connect(client_cfg(&ws_url, read_only_seed))
        .await
        .expect("c2");
    let c3_res = Client::connect(client_cfg(&ws_url, pub_only_seed.clone())).await;
    assert!(c3_res.is_err(), "3rd connection must hit max_connections=2");

    let page_open = scrape_metrics(metrics_addr).await;
    assert_eq!(metric_u64(&page_open, "autobus_edge_connections"), 2);
    assert_eq!(
        metric_u64(&page_open, "autobus_edge_connections_accepted_total"),
        2
    );
    assert_eq!(
        metric_u64(
            &page_open,
            r#"autobus_edge_connections_rejected_total{reason="not_ready"}"#
        ),
        1
    );
    assert_eq!(
        metric_u64(
            &page_open,
            r#"autobus_edge_connections_rejected_total{reason="bad_upgrade"}"#
        ),
        1
    );
    assert_eq!(
        metric_u64(
            &page_open,
            r#"autobus_edge_connections_rejected_total{reason="limit"}"#
        ),
        1
    );
    assert_eq!(
        metric_u64(
            &page_open,
            r#"autobus_edge_connections_rejected_total{reason="auth"}"#
        ),
        1
    );
    assert_eq!(
        metric_u64(
            &page_open,
            r#"autobus_edge_connections_rejected_total{reason="auth_timeout"}"#
        ),
        1
    );
    assert_eq!(
        metric_u64(
            &page_open,
            r#"autobus_edge_connections_rejected_total{reason="protocol"}"#
        ),
        1
    );

    let orders_q = QueueName::new("orders").expect("q");
    let bigq = QueueName::new("bigq").expect("q");

    // 7. Publishes by result + publish latency + inflight gauge + delayed commands.
    // Publish permission_denied via read-only c2.
    let _ = c2.publish(&client_pub("orders", b"nope")).await;
    c2.close().await;

    // Wait briefly for c2 teardown so a slot frees up for pub_only client.
    tokio::time::sleep(Duration::from_millis(40)).await;
    let c_pub = Client::connect(client_cfg(&ws_url, pub_only_seed))
        .await
        .expect("c_pub");

    // Read permission_denied via publish-only c_pub.
    let _ = c_pub
        .read_batch(&orders_q, &read_payload(1, 4096), None, 1, 4096)
        .await;
    c_pub.close().await;
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Normal publish (ok) + duplicate publish (duplicate).
    let mut p_dup = client_pub("orders", b"payload-1");
    p_dup.msg_id = Some("m1".into());
    let ack1 = c1.publish(&p_dup).await.expect("pub ok");
    assert!(!ack1.duplicate);
    let ack2 = c1.publish(&p_dup).await.expect("pub dup");
    assert!(ack2.duplicate);

    // Condition failed (wrong expected generation).
    let mut p_cond = client_pub("orders", b"cond");
    p_cond.expected_generation = Some(GenerationId([0x99; 16]));
    let _ = c1.publish(&p_cond).await;

    // Invalid publish (empty Nats-Msg-Id rejected by parse_publish_headers).
    let mut p_inv = client_pub("orders", b"x");
    p_inv.msg_id = Some(String::new());
    let _ = c1.publish(&p_inv).await;

    // Scripted backend publish errors: unavailable, overloaded, unknown_outcome.
    backend.script_publish(Err(PublishError::ShardUnavailable));
    let _ = c1.publish(&client_pub("orders", b"u")).await;
    backend.script_publish(Err(PublishError::CapacityExhausted));
    let _ = c1.publish(&client_pub("orders", b"o")).await;
    backend.script_publish(Err(PublishError::UnknownOutcome));
    let _ = c1.publish(&client_pub("orders", b"k")).await;

    // Inflight gauge + delayed commands backpressure (max_inflight_msgs_per_conn = 1).
    backend.set_publish_delay(Duration::from_millis(250));
    let slow1 = client_pub("orders", b"slow-1");
    let slow2 = client_pub("orders", b"slow-2");
    let pub_fut1 = c1.publish(&slow1);
    let pub_fut2 = c1.publish(&slow2);
    let (res1, res2, mid_page) = tokio::join!(pub_fut1, pub_fut2, async {
        tokio::time::sleep(Duration::from_millis(80)).await;
        scrape_metrics(metrics_addr).await
    });
    res1.expect("slow-1");
    res2.expect("slow-2");
    backend.set_publish_delay(Duration::ZERO);
    assert_eq!(metric_u64(&mid_page, "autobus_edge_commands_inflight"), 1);
    assert!(
        metric_u64(&mid_page, "autobus_edge_commands_delayed_total") >= 1,
        "expected autobus_edge_commands_delayed_total >= 1:\n{mid_page}"
    );
    assert!(
        !mid_page.contains("inflight_limit"),
        "inflight_limit must not appear under commands_rejected_total:\n{mid_page}"
    );

    // 8. Reads by result: ok, invalid, unavailable, history_unavailable, too_large.
    let batch = c1
        .read_batch(&orders_q, &read_payload(10, 65536), None, 10, 65536)
        .await
        .expect("read ok");
    assert!(!batch.items.is_empty());

    // Invalid read (max_items = 0 fails validation).
    let _ = c1
        .read_batch(&orders_q, &read_payload(0, 4096), None, 1, 4096)
        .await;
    backend.script_read(Err(ReadError::Unavailable));
    let _ = c1
        .read_batch(&orders_q, &read_payload(1, 4096), None, 1, 4096)
        .await;
    backend.script_read(Err(ReadError::HistoryUnavailable));
    let _ = c1
        .read_batch(&orders_q, &read_payload(1, 4096), None, 1, 4096)
        .await;
    backend.script_read(Err(ReadError::TooLarge { required: 4096 }));
    let _ = c1
        .read_batch(&orders_q, &read_payload(1, 4096), None, 1, 4096)
        .await;

    // 9. sub_limit and outbound_limit on raw authenticated WebSocket connections.
    {
        let (mut ws, _) = connect_async(&ws_url).await.expect("raw sub ws");
        let info_msg = ws.next().await.expect("info").expect("frame");
        let info_bytes = match info_msg {
            Message::Binary(b) => b,
            other => panic!("expected INFO binary, got {other:?}"),
        };
        let info_str = std::str::from_utf8(&info_bytes).expect("utf8");
        let json_str = info_str
            .strip_prefix("INFO ")
            .expect("INFO prefix")
            .trim_end();
        let info_val: serde_json::Value = serde_json::from_str(json_str).expect("info json");
        let nonce = info_val["nonce"].as_str().expect("nonce");
        let sig = all_seed.sign_nonce(nonce).expect("sign");
        let connect_cmd = format!(
            "CONNECT {{\"verbose\":false,\"pedantic\":false,\"headers\":true,\"nkey\":\"{}\",\"sig\":\"{}\"}}\r\n\
             SUB _INBOX.a 1\r\nSUB _INBOX.b 2\r\nSUB _INBOX.c 3\r\n",
            all_seed.public_key(),
            sig
        );
        ws.send(Message::Binary(Bytes::from(connect_cmd)))
            .await
            .expect("send subs");
        while let Some(Ok(_)) = ws.next().await {}
    }

    // outbound_limit: read a record whose delivery exceeds max_outbound_bytes_per_conn (1024).
    c1.publish(&client_pub("bigq", &vec![b'Z'; 1500]))
        .await
        .expect("pub big");
    let _ = c1
        .read_batch(&bigq, &read_payload(1, 4096), None, 1, 4096)
        .await;
    c1.close().await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    // 10. Publish & read not_ready on an already-open authenticated connection.
    let c_nr = Client::connect(client_cfg(&ws_url, all_seed.clone()))
        .await
        .expect("c_nr");
    backend.set_ready(false);
    let _ = c_nr.publish(&client_pub("orders", b"nr")).await;
    c_nr.close().await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    backend.set_ready(true);
    let c_nr2 = Client::connect(client_cfg(&ws_url, all_seed))
        .await
        .expect("c_nr2");
    backend.set_ready(false);
    let _ = c_nr2
        .read_batch(&orders_q, &read_payload(1, 4096), None, 1, 4096)
        .await;
    c_nr2.close().await;
    tokio::time::sleep(Duration::from_millis(80)).await;

    let final_page = scrape_metrics(metrics_addr).await;
    assert_eq!(metric_u64(&final_page, "autobus_edge_connections"), 0);
    assert_eq!(metric_u64(&final_page, "autobus_edge_commands_inflight"), 0);
    assert!(
        metric_u64(
            &final_page,
            r#"autobus_edge_commands_rejected_total{reason="sub_limit"}"#
        ) >= 1
    );
    assert!(
        metric_u64(
            &final_page,
            r#"autobus_edge_commands_rejected_total{reason="outbound_limit"}"#
        ) >= 1
    );

    // Every publish result bucket moved.
    for result in [
        "ok",
        "duplicate",
        "invalid",
        "permission_denied",
        "condition_failed",
        "not_ready",
        "unavailable",
        "overloaded",
        "unknown_outcome",
    ] {
        let key = format!(r#"autobus_edge_publishes_total{{result="{result}"}}"#);
        assert!(
            metric_u64(&final_page, &key) >= 1,
            "expected {key} >= 1:\n{final_page}"
        );
    }

    // Publish latency histogram recorded observations and positive sum.
    let hist_count = metric_u64(&final_page, "autobus_edge_publish_seconds_count");
    let hist_inf = metric_u64(
        &final_page,
        r#"autobus_edge_publish_seconds_bucket{le="+Inf"}"#,
    );
    let hist_sum = metric_f64(&final_page, "autobus_edge_publish_seconds_sum");
    assert!(
        hist_count >= 8,
        "expected hist_count >= 8, got {hist_count}"
    );
    assert_eq!(hist_count, hist_inf);
    assert!(hist_sum > 0.0, "expected hist_sum > 0, got {hist_sum}");

    // Every read result bucket moved.
    for result in [
        "ok",
        "invalid",
        "permission_denied",
        "not_ready",
        "unavailable",
        "history_unavailable",
        "too_large",
    ] {
        let key = format!(r#"autobus_edge_reads_total{{result="{result}"}}"#);
        assert!(
            metric_u64(&final_page, &key) >= 1,
            "expected {key} >= 1:\n{final_page}"
        );
    }

    assert!(metric_u64(&final_page, "autobus_edge_bytes_in_total") > 0);
    assert!(metric_u64(&final_page, "autobus_edge_bytes_out_total") > 0);

    handle.shutdown();
    task.await.expect("server stopped");
}

fn peer_test_view(
    s1: &NodeSigner,
    url1: String,
    s2: &NodeSigner,
    url2: String,
    s3: &NodeSigner,
    url3: String,
) -> Arc<RegistryView> {
    let mut nodes = BTreeMap::new();
    for (id, signer, url) in [(1u64, s1, url1), (2u64, s2, url2), (3u64, s3, url3)] {
        nodes.insert(
            NodeId(id),
            NodeView {
                replica: ReplicaId(id as u32),
                rebind: None,
                key: signer.node_key(),
                url,
                zone: None,
                roles: Roles::ALL,
                weight: 1,
                state: NodeState::Active,
                changed: Slot(1),
                full: false,
                up: true,
                boot: Some(Slot(5)),
                binary: None,
                stopped: false,
                suspected_by: BTreeMap::new(),
                banned: Vec::new(),
            },
        );
    }
    Arc::new(RegistryView {
        applied: Slot(10),
        time_ms: 1_000,
        tick_seq: 1,
        cluster: Arc::new(ClusterView {
            cluster_id: CLUSTER,
            cluster_version: 1,
            generations: vec![GEN],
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
        nodes: Arc::new(nodes),
        keys: Arc::new(BTreeMap::new()),
        tokens: Arc::new(BTreeMap::new()),
        shards: Vec::new(),
    })
}

#[tokio::test]
async fn peer_metrics_moved_by_links_dial_failures_and_queues() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind l1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind l2");
    let dead_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind l3");
    let dead_addr = dead_listener.local_addr().expect("dead addr");
    drop(dead_listener);

    let url1 = format!("ws://{}", l1.local_addr().expect("addr1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr2"));
    let url3 = format!("ws://{dead_addr}");

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let s3 = NodeSigner::generate();
    let view = peer_test_view(&s1, url1, &s2, url2, &s3, url3);

    let mut cfg1 = PeerConfig::new(
        s1,
        Arc::clone(&view),
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        },
    );
    cfg1.limits = PeerLimits {
        reconnect_base: Duration::from_millis(20),
        reconnect_max: Duration::from_millis(50),
        bulk_queue_msgs: 4,
        bulk_queue_bytes: 2 * 1024 * 1024,
        write_timeout: Duration::from_secs(5),
        ..PeerLimits::default()
    };

    let mut cfg2 = PeerConfig::new(
        s2,
        Arc::clone(&view),
        PeerId {
            node: NodeId(2),
            boot: Some(Slot(5)),
        },
    );
    cfg2.limits = PeerLimits {
        reconnect_base: Duration::from_millis(20),
        reconnect_max: Duration::from_millis(50),
        // Tiny receiver queue so leaving node 2's bulk receiver unread stops
        // reading its TCP socket and backs up node 1's bulk outbound queue.
        event_channel_capacity: 1,
        ..PeerLimits::default()
    };

    let (runner1, peers1, mut rx1, acceptor1) = peer_transport(cfg1);
    let (runner2, peers2, mut rx2, acceptor2) = peer_transport(cfg2);

    let b1 = StubBackend::new(CLUSTER, GEN);
    b1.set_metrics_behavior(MetricsBehavior::Page(make_backend_page(11)));
    let (srv1, h1) = Server::from_listener(
        l1,
        b1,
        ServerConfig {
            peer: Some(acceptor1),
            metrics_listen: Some("127.0.0.1:0".parse().expect("addr")),
            ..ServerConfig::default()
        },
    )
    .expect("srv1");
    let metrics_addr = h1.metrics_addr().expect("metrics addr");

    let b2 = StubBackend::new(CLUSTER, GEN);
    let (srv2, h2) = Server::from_listener(
        l2,
        b2,
        ServerConfig {
            peer: Some(acceptor2),
            ..ServerConfig::default()
        },
    )
    .expect("srv2");

    let srv1_task = tokio::spawn(async move {
        let _ = srv1.run().await;
    });
    let srv2_task = tokio::spawn(async move {
        let _ = srv2.run().await;
    });
    let peer1_task = tokio::spawn(runner1.run());
    let peer2_task = tokio::spawn(runner2.run());

    // Wait until node 1 has all 3 outbound link classes up to node 2 and at
    // least one dial failure on each class against unreachable node 3.
    let up_page = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let page = scrape_metrics(metrics_addr).await;
            let all_up = ["control", "data", "bulk"].iter().all(|class| {
                metric_u64(
                    &page,
                    &format!(r#"autobus_peer_connections{{class="{class}"}}"#),
                ) >= 1
            });
            let all_dial_failed = ["control", "data", "bulk"].iter().all(|class| {
                metric_u64(
                    &page,
                    &format!(r#"autobus_peer_dial_failures_total{{class="{class}"}}"#),
                ) >= 1
            });
            let out_ready = peers1
                .links_up()
                .iter()
                .filter(|(p, _, dialed)| p.node == NodeId(2) && *dialed)
                .count()
                == 3;
            let peer2_ctrl_ready = peers2
                .links_up()
                .iter()
                .any(|(p, c, dialed)| p.node == NodeId(1) && *c == LinkClass::Control && *dialed);
            if all_up && all_dial_failed && out_ready && peer2_ctrl_ready {
                return page;
            }
            // Drain node 1 receivers so its link announcements never stall.
            while rx1.control.try_recv().is_ok() {}
            while rx1.data.try_recv().is_ok() {}
            while rx1.bulk.try_recv().is_ok() {}
            // Drain node 2 control/data, and drain only its initial Bulk Up event.
            while rx2.control.try_recv().is_ok() {}
            while rx2.data.try_recv().is_ok() {}
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("links up and dial failures recorded");

    for class in ["control", "data", "bulk"] {
        assert!(
            metric_u64(
                &up_page,
                &format!(r#"autobus_peer_connections{{class="{class}"}}"#)
            ) >= 1
        );
        assert!(
            metric_u64(
                &up_page,
                &format!(r#"autobus_peer_dial_failures_total{{class="{class}"}}"#)
            ) >= 1
        );
    }

    // Send one control message from node 1 to node 2 and vice versa to move
    // bytes_out and bytes_in on control.
    peers1
        .try_send(
            NodeId(2),
            LinkClass::Control,
            PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from_static(b"hello-c"))),
        )
        .expect("send control");
    peers2
        .try_send(
            NodeId(1),
            LinkClass::Control,
            PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from_static(b"reply-c"))),
        )
        .expect("reply control");
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            while rx1.control.try_recv().is_ok() {}
            while rx2.control.try_recv().is_ok() {}
            let page = scrape_metrics(metrics_addr).await;
            if metric_u64(&page, r#"autobus_peer_bytes_out_total{class="control"}"#) > 0
                && metric_u64(&page, r#"autobus_peer_bytes_in_total{class="control"}"#) > 0
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("peer bytes_in and bytes_out moved");

    // Backpressure node 1's bulk outbound queue: leave rx2.bulk unread so node 2
    // pauses reading the bulk TCP stream once its 1-slot channel fills, then
    // pump 512 KiB messages until the loopback TCP buffers saturate and the
    // queue remains full even after waiting briefly for the writer.
    let big_publish = Publish {
        queue: QueueName::new("bulkq").expect("q"),
        msg_id: None,
        headers: Bytes::new(),
        payload: Bytes::from(vec![b'B'; 512 * 1024]),
        expected_generation: None,
        min_dedup_ms: None,
    };
    let mut stalled = false;
    for i in 0..512u64 {
        let msg = PeerMessage::Forward(Forward {
            id: i,
            publish: big_publish.clone(),
            budget_ms: 1_000,
        });
        match peers1.try_send(NodeId(2), LinkClass::Bulk, msg) {
            Ok(_) => {}
            Err(PeerSendError::Full { .. }) => {
                // Give the writer a chance to drain into the TCP socket; once
                // the kernel buffers are full, another try_send stays Full.
                tokio::time::sleep(Duration::from_millis(25)).await;
                let probe = PeerMessage::Forward(Forward {
                    id: 10_000 + i,
                    publish: big_publish.clone(),
                    budget_ms: 1_000,
                });
                if matches!(
                    peers1.try_send(NodeId(2), LinkClass::Bulk, probe),
                    Err(PeerSendError::Full { .. })
                ) {
                    stalled = true;
                    break;
                }
            }
            Err(other) => panic!("unexpected send error: {other}"),
        }
    }
    assert!(
        stalled,
        "expected bulk outbound queue to saturate and stall"
    );

    let full_page = scrape_metrics(metrics_addr).await;
    assert!(
        metric_u64(&full_page, r#"autobus_peer_queue_messages{class="bulk"}"#) > 0,
        "expected bulk queue_messages > 0 while stalled:\n{full_page}"
    );
    assert!(
        metric_u64(&full_page, r#"autobus_peer_queue_bytes{class="bulk"}"#) > 0,
        "expected bulk queue_bytes > 0 while stalled:\n{full_page}"
    );
    assert!(
        metric_u64(&full_page, r#"autobus_peer_queue_full_total{class="bulk"}"#) >= 1,
        "expected bulk queue_full_total >= 1:\n{full_page}"
    );

    // Shut down node 2 while queued messages are still stuck on node 1's bulk
    // link, and verify node 1's peer connections and queue gauges all return to
    // zero with no leak.
    peers2.shutdown();
    h2.shutdown();
    peer2_task.await.expect("peer2");
    srv2_task.await.expect("srv2");

    // Shut down node 1's peer transport (keeps node 1's /metrics alive!).
    peers1.shutdown();
    peer1_task.await.expect("peer1");

    let drained_page = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let page = scrape_metrics(metrics_addr).await;
            let all_zero = ["control", "data", "bulk"].iter().all(|class| {
                metric_u64(
                    &page,
                    &format!(r#"autobus_peer_connections{{class="{class}"}}"#),
                ) == 0
                    && metric_u64(
                        &page,
                        &format!(r#"autobus_peer_queue_messages{{class="{class}"}}"#),
                    ) == 0
                    && metric_u64(
                        &page,
                        &format!(r#"autobus_peer_queue_bytes{{class="{class}"}}"#),
                    ) == 0
            });
            if all_zero {
                return page;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("peer connections and queue gauges returned to 0 after teardown");

    assert!(
        metric_u64(
            &drained_page,
            r#"autobus_peer_queue_full_total{class="bulk"}"#
        ) >= 1
    );

    h1.shutdown();
    srv1_task.await.expect("srv1");
}
