//! Integration tests for `autobus-nats` server, client, lifecycle controls and
//! adversarial wire framing.

#[path = "common/stub.rs"]
mod stub;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{ClusterId, Epoch, GenerationId, Offset, Permissions};
use autobus_core::ingress::{Gap, GapKind, PublishError, ReadError};
use autobus_core::position::{Cursor, Position};
use autobus_core::queue::QueueName;
use autobus_nats::envelope::{
    ERR_CODE_INVALID_CURSOR, ERR_CODE_PERMISSION_DENIED, ERR_CODE_TEMPORARY_UNAVAILABLE,
    ERR_CODE_TOO_LARGE, ERR_CODE_UNKNOWN_OUTCOME, ERR_CODE_UNSUPPORTED,
};
use autobus_nats::proto::{
    ConnectInfo, ServerOp, ServerParser, encode_connect, encode_hpub, encode_ping, encode_pub,
    encode_sub,
};
use autobus_nats::{
    Client, ClientConfig, ClientError, ClientPublish, IngressHandle, NKeySeed, ReadRequestPayload,
    Server, ServerConfig, VerifiedItem,
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use stub::StubBackend;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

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

async fn http_get_status(addr: SocketAddr, path: &str) -> u16 {
    let mut stream = TcpStream::connect(addr).await.expect("tcp connect");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    stream.write_all(req.as_bytes()).await.expect("write");
    let mut buf = Vec::new();
    stream.read_to_end(&mut buf).await.expect("read");
    let line = std::str::from_utf8(&buf)
        .expect("utf8")
        .lines()
        .next()
        .expect("status line");
    line.split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("u16")
}

async fn raw_ws_connect_and_auth(
    url: &str,
    seed: &NKeySeed,
) -> (
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>,
    ServerParser,
) {
    let (mut ws, _) = connect_async(url).await.expect("ws connect");
    let mut parser = ServerParser::new(64 * 1024, 4 * 1024 * 1024);
    let info = loop {
        let frame = ws.next().await.expect("info frame").expect("ok");
        if let Message::Binary(data) = frame {
            parser.feed(&data);
            if let Some(ServerOp::Info(info)) = parser.next_op().expect("parse") {
                break info;
            }
        }
    };
    let nonce = info.nonce.expect("nonce");
    let sig = seed.sign_nonce(&nonce).expect("sign");
    let connect = ConnectInfo {
        verbose: false,
        pedantic: false,
        nkey: Some(seed.public_key()),
        sig: Some(sig),
        headers: true,
        ..Default::default()
    };
    let mut wire = Vec::new();
    wire.extend_from_slice(&encode_connect(&connect));
    wire.extend_from_slice(&encode_ping());
    ws.send(Message::Binary(Bytes::from(wire)))
        .await
        .expect("send connect");

    loop {
        let frame = ws.next().await.expect("pong").expect("ok");
        if let Message::Binary(data) = frame {
            parser.feed(&data);
            if let Some(ServerOp::Pong) = parser.next_op().expect("parse") {
                break;
            }
        }
    }
    (ws, parser)
}

async fn next_server_op(
    ws: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<TcpStream>>,
    parser: &mut ServerParser,
) -> Option<ServerOp> {
    loop {
        if let Some(op) = parser.next_op().expect("parse") {
            return Some(op);
        }
        let frame = ws.next().await?;
        let Ok(msg) = frame else {
            return None;
        };
        match msg {
            Message::Binary(data) => parser.feed(&data),
            Message::Close(_) => return None,
            _ => {}
        }
    }
}

#[tokio::test]
async fn health_ready_and_upgrade_gate_follow_readiness() {
    let backend = StubBackend::new(ClusterId([1; 16]), GenerationId([2; 16]));
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;

    assert_eq!(http_get_status(addr, "/_autobus/health").await, 200);
    assert_eq!(http_get_status(addr, "/_autobus/ready").await, 200);
    assert_eq!(http_get_status(addr, "/_autobus/unknown").await, 404);

    backend.set_ready(false);
    assert_eq!(http_get_status(addr, "/_autobus/health").await, 200);
    assert_eq!(http_get_status(addr, "/_autobus/ready").await, 503);
    assert_eq!(http_get_status(addr, "/").await, 503);

    handle.shutdown();
    task.await.expect("server stopped");
}

#[tokio::test]
async fn auth_permissions_and_non_fatal_err_keep_connection_open() {
    let backend = StubBackend::new(ClusterId([0xaa; 16]), GenerationId([0xbb; 16]));
    let seed_read_only = NKeySeed::generate_user();
    let seed_unknown = NKeySeed::generate_user();
    backend.grant_key(seed_read_only.client_key(), Permissions::READ);

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // Unknown key fails authentication.
    let err = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: seed_unknown,
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await;
    assert!(matches!(err, Err(ClientError::Auth(_))));

    // Read-only key: test exact -ERR strings keeping socket open, plus 403
    // envelope with reply inbox and 501 for unsupported $AB.API.* subject.
    let (mut ws, mut parser) = raw_ws_connect_and_auth(&url, &seed_read_only).await;

    // 1. Forbidden subscription -> exact non-fatal -ERR.
    ws.send(Message::Binary(encode_sub("orders", "1")))
        .await
        .expect("send sub");
    let op = next_server_op(&mut ws, &mut parser).await.expect("err");
    assert_eq!(
        op,
        ServerOp::Err("Permissions Violation for Subscription to \"orders\"".into())
    );

    // 2. Unauthorized publish without reply -> exact non-fatal -ERR.
    ws.send(Message::Binary(encode_pub("orders", None, b"hi")))
        .await
        .expect("send pub");
    let op = next_server_op(&mut ws, &mut parser).await.expect("err");
    assert_eq!(
        op,
        ServerOp::Err("Permissions Violation for Publish to \"orders\"".into())
    );

    // 3. Reserved publish without reply -> exact non-fatal -ERR.
    ws.send(Message::Binary(encode_pub("$SECRET", None, b"hi")))
        .await
        .expect("send pub");
    let op = next_server_op(&mut ws, &mut parser).await.expect("err");
    assert_eq!(
        op,
        ServerOp::Err("Permissions Violation for Publish to \"$SECRET\"".into())
    );

    // 4. Connection is STILL open: subscribe to valid reply inbox and check 403
    //    envelope with reply + 501 for unsupported $AB.API.UNKNOWN.ENDPOINT.
    let mut batch = Vec::new();
    batch.extend_from_slice(&encode_sub("_INBOX.mux.*", "2"));
    batch.extend_from_slice(&encode_pub("orders", Some("_INBOX.mux.1"), b"hi"));
    batch.extend_from_slice(&encode_pub(
        "$AB.API.UNKNOWN.ENDPOINT",
        Some("_INBOX.mux.2"),
        b"{}",
    ));
    ws.send(Message::Binary(Bytes::from(batch)))
        .await
        .expect("send");

    let ServerOp::Msg { payload: p1, .. } =
        next_server_op(&mut ws, &mut parser).await.expect("403")
    else {
        panic!("expected MSG");
    };
    let e1: autobus_nats::ErrorEnvelope = serde_json::from_slice(&p1).expect("json");
    assert_eq!(e1.error.code, 403);
    assert_eq!(e1.error.err_code, ERR_CODE_PERMISSION_DENIED);

    let ServerOp::Msg { payload: p2, .. } =
        next_server_op(&mut ws, &mut parser).await.expect("501")
    else {
        panic!("expected MSG");
    };
    let e2: autobus_nats::ErrorEnvelope = serde_json::from_slice(&p2).expect("json");
    assert_eq!(e2.error.code, 501);
    assert_eq!(e2.error.err_code, ERR_CODE_UNSUPPORTED);

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn inbox_replies_are_isolated_per_connection() {
    let backend = StubBackend::new(ClusterId([1; 16]), GenerationId([2; 16]));
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    let (mut ws_a, mut parser_a) = raw_ws_connect_and_auth(&url, &seed).await;
    let (mut ws_b, mut parser_b) = raw_ws_connect_and_auth(&url, &seed).await;

    // Both connections subscribe to the exact same inbox name.
    ws_a.send(Message::Binary(encode_sub("_INBOX.shared", "1")))
        .await
        .expect("sub a");
    ws_b.send(Message::Binary(encode_sub("_INBOX.shared", "1")))
        .await
        .expect("sub b");

    // Connection A publishes with reply _INBOX.shared.
    ws_a.send(Message::Binary(encode_pub(
        "orders",
        Some("_INBOX.shared"),
        b"payload",
    )))
    .await
    .expect("pub a");

    // A receives the reply.
    let op_a = next_server_op(&mut ws_a, &mut parser_a)
        .await
        .expect("reply a");
    assert!(matches!(op_a, ServerOp::Msg { .. }));

    // B must NOT receive A's reply; PING on B yields only PONG.
    ws_b.send(Message::Binary(encode_ping()))
        .await
        .expect("ping b");
    let op_b = next_server_op(&mut ws_b, &mut parser_b)
        .await
        .expect("pong b");
    assert_eq!(op_b, ServerOp::Pong);

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn publish_read_follow_gaps_errors_and_high_epoch_round_trip() {
    let gen1: GenerationId = "7d91aa3f8e6d4920b65a741ac5500cef".parse().expect("valid");
    let gen2: GenerationId = "11111111111111111111111111111111".parse().expect("valid");
    let backend = StubBackend::new(ClusterId([0x42; 16]), gen1);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("connect");

    let queue = QueueName::new("orders").expect("valid");

    // Empty queue read without cursor yields <gen1>:0:0.
    let empty_batch = client
        .read_batch(
            &queue,
            &ReadRequestPayload::default(),
            None,
            100,
            1024 * 1024,
        )
        .await
        .expect("empty read");
    assert!(empty_batch.items.is_empty());
    assert_eq!(empty_batch.next_after, Cursor::GenerationStart(gen1));

    // Publish with message ID and custom headers, then test duplicate hit.
    let info = client.publish_info(&queue).await.expect("pub info");
    assert_eq!(info.generation, gen1.to_string());
    assert!(info.ready && info.id_ready);

    // Move to epoch 8192 so seq exceeds JS Number.MAX_SAFE_INTEGER.
    backend.set_epoch(Some(Epoch::new(8192).expect("epoch")), 1);
    let req = ClientPublish {
        queue: queue.clone(),
        msg_id: Some("msg-1".into()),
        expected_generation: Some(gen1),
        min_dedup_ms: Some(info.dedup_window_ms),
        headers: vec![("X-Env".into(), "test".into())],
        payload: Bytes::from_static(b"first"),
    };
    let ack1 = client.publish(&req).await.expect("pub 1");
    assert!(!ack1.duplicate);
    assert_eq!(ack1.seq, (8192u64 << 40) | 1);
    assert_eq!(ack1.cursor, format!("{gen1}:8192:1"));

    let dup = client.publish(&req).await.expect("dup");
    assert!(dup.duplicate);
    assert_eq!(dup.cursor, ack1.cursor);

    // Scripted errors: 10008 retryable, unknown_outcome, too_large, invalid_cursor.
    backend.script_publish(Err(PublishError::RecoveryInProgress));
    let Err(ClientError::Server(env)) = client.publish(&req).await else {
        panic!("expected server error");
    };
    assert_eq!(env.error.err_code, ERR_CODE_TEMPORARY_UNAVAILABLE);
    assert!(env.error.retryable);

    backend.script_publish(Err(PublishError::UnknownOutcome));
    let Err(ClientError::Server(env)) = client.publish(&req).await else {
        panic!("expected unknown outcome");
    };
    assert_eq!(env.error.err_code, ERR_CODE_UNKNOWN_OUTCOME);
    assert!(!env.error.retryable);

    backend.script_read(Err(ReadError::TooLarge { required: 8192 }));
    let Err(ClientError::Server(env)) = client
        .read_batch(&queue, &ReadRequestPayload::default(), None, 10, 64)
        .await
    else {
        panic!("expected too_large");
    };
    assert_eq!(env.error.err_code, ERR_CODE_TOO_LARGE);
    assert_eq!(
        env.error.required_bytes,
        Some(8192 + autobus_nats::MAX_RECORD_DELIVERY_OVERHEAD)
    );

    let bad_req = ReadRequestPayload {
        after: Some("not-a-cursor".into()),
        ..Default::default()
    };
    let Err(ClientError::Server(env)) = client.read_batch(&queue, &bad_req, None, 10, 1024).await
    else {
        panic!("expected invalid_cursor");
    };
    assert_eq!(env.error.err_code, ERR_CODE_INVALID_CURSOR);

    // Add an EpochEnd loss gap, switch to gen2 with cluster_recovery gap, and
    // publish at epoch 8192 offset 1 in gen2 (identical numeric seq!).
    backend.push_gap(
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
    backend.set_generation(gen2, true);
    backend.set_epoch(Some(Epoch::new(8192).expect("epoch")), 1);
    let ack2 = client
        .publish(&ClientPublish {
            queue: queue.clone(),
            msg_id: None,
            expected_generation: Some(gen2),
            min_dedup_ms: None,
            headers: Vec::new(),
            payload: Bytes::from_static(b"second-gen"),
        })
        .await
        .expect("pub gen2");
    assert_eq!(ack2.seq, ack1.seq);
    assert_ne!(ack2.stream, ack1.stream);
    assert_ne!(ack2.cursor, ack1.cursor);

    // Read full history across both generations and gaps.
    let full = client
        .read_batch(
            &queue,
            &ReadRequestPayload::default(),
            None,
            10,
            1024 * 1024,
        )
        .await
        .expect("full read");
    assert_eq!(full.items.len(), 4);
    assert!(
        matches!(&full.items[0], VerifiedItem::Record(r) if r.payload == b"first"[..] && r.msg_id.as_deref() == Some("msg-1"))
    );
    assert!(
        matches!(&full.items[1], VerifiedItem::Gap(g) if g.kind == GapKind::Loss && g.reason.is_none())
    );
    assert!(
        matches!(&full.items[2], VerifiedItem::Gap(g) if g.reason.as_deref() == Some("cluster_recovery"))
    );
    assert!(matches!(&full.items[3], VerifiedItem::Record(r) if r.payload == b"second-gen"[..]));

    // Follow wait ignores traffic on another queue and wakes when target queue
    // receives a record. Wait on an observable hook instead of fixed sleep.
    let after_full = full.next_after;
    let other_q = QueueName::new("other").expect("valid");
    let backend_bg = Arc::clone(&backend);
    let target_q = queue.clone();
    let writer = tokio::spawn(async move {
        backend_bg.wait_for_read_waiting().await;
        backend_bg.push_record_explicit(
            other_q,
            Position::new(
                gen2,
                Epoch::new(8192).expect("e"),
                Offset::new(2).expect("o"),
            )
            .expect("p"),
            1_800_000_000_000,
            None,
            Bytes::new(),
            Bytes::from_static(b"noise"),
        );
        backend_bg.wait_for_read_waiting().await;
        backend_bg.push_record_explicit(
            target_q,
            Position::new(
                gen2,
                Epoch::new(8192).expect("e"),
                Offset::new(3).expect("o"),
            )
            .expect("p"),
            1_800_000_000_001,
            None,
            Bytes::new(),
            Bytes::from_static(b"wake-up"),
        );
    });

    let follow_req = ReadRequestPayload {
        after: Some(after_full.to_string()),
        batch: Some(10),
        max_bytes: Some(1024 * 1024),
        wait_ms: Some(1_000),
        ..Default::default()
    };
    let follow_batch = client
        .read_batch(&queue, &follow_req, Some(after_full), 10, 1024 * 1024)
        .await
        .expect("follow read");
    writer.await.expect("writer");
    assert_eq!(follow_batch.items.len(), 1);
    assert!(
        matches!(&follow_batch.items[0], VerifiedItem::Record(r) if r.payload == b"wake-up"[..])
    );

    client.close().await;
    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn ingress_handle_revokes_key_closes_on_isolation_and_updates_connect_urls() {
    let backend = StubBackend::new(ClusterId([7; 16]), GenerationId([8; 16]));
    let seed_a = NKeySeed::generate_user();
    let seed_b = NKeySeed::generate_user();
    backend.grant_key(seed_a.client_key(), Permissions::ALL);
    backend.grant_key(seed_b.client_key(), Permissions::ALL);

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    let (mut ws_a, mut parser_a) = raw_ws_connect_and_auth(&url, &seed_a).await;
    let (mut ws_b, mut parser_b) = raw_ws_connect_and_auth(&url, &seed_b).await;

    // Connect URL refresh pushes INFO to both authenticated connections.
    handle.update_connect_urls(vec!["127.0.0.1:9999".into()]);
    let op_a = next_server_op(&mut ws_a, &mut parser_a)
        .await
        .expect("info a");
    let op_b = next_server_op(&mut ws_b, &mut parser_b)
        .await
        .expect("info b");
    assert!(matches!(op_a, ServerOp::Info(i) if i.connect_urls == vec!["127.0.0.1:9999"]));
    assert!(matches!(op_b, ServerOp::Info(i) if i.connect_urls == vec!["127.0.0.1:9999"]));

    // Revoking key A closes A while leaving B alive.
    backend.revoke_key(seed_a.client_key());
    handle.revoke_key(seed_a.client_key());
    let closed_a = tokio::time::timeout(
        Duration::from_secs(1),
        next_server_op(&mut ws_a, &mut parser_a),
    )
    .await
    .expect("timeout");
    assert_eq!(closed_a, None);

    ws_b.send(Message::Binary(encode_ping()))
        .await
        .expect("ping b");
    assert_eq!(
        next_server_op(&mut ws_b, &mut parser_b).await,
        Some(ServerOp::Pong)
    );

    // Isolation close closes B within jitter bound.
    let start = tokio::time::Instant::now();
    handle.close_all_clients(Duration::from_millis(120));
    let closed_b = tokio::time::timeout(
        Duration::from_secs(1),
        next_server_op(&mut ws_b, &mut parser_b),
    )
    .await
    .expect("timeout");
    assert_eq!(closed_b, None);
    assert!(start.elapsed() < Duration::from_secs(2));

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn client_discovers_connect_urls_and_fails_over() {
    let cluster = ClusterId([9; 16]);
    let gen_id = GenerationId([10; 16]);
    let seed = NKeySeed::generate_user();

    let b2 = StubBackend::new(cluster, gen_id);
    b2.grant_key(seed.client_key(), Permissions::ALL);
    let (addr2, handle2, task2) = spawn_server(Arc::clone(&b2)).await;

    let b1 = StubBackend::new(cluster, gen_id);
    b1.grant_key(seed.client_key(), Permissions::ALL);
    b1.set_connect_urls(vec![addr2.to_string()]);
    let (addr1, handle1, task1) = spawn_server(Arc::clone(&b1)).await;

    let mut client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr1}")],
        seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("connect node 1");

    assert!(client.known_servers().contains(&format!("ws://{addr2}")));

    // Shut down node 1, then reconnect -> must fail over to node 2.
    handle1.shutdown();
    task1.await.expect("node 1 stopped");

    client.reconnect().await.expect("failover to node 2");
    let ack = client
        .publish(&ClientPublish {
            queue: QueueName::new("orders").expect("q"),
            msg_id: None,
            expected_generation: None,
            min_dedup_ms: None,
            headers: Vec::new(),
            payload: Bytes::from_static(b"after-failover"),
        })
        .await
        .expect("pub on node 2");
    assert_eq!(ack.cursor, format!("{gen_id}:1:1"));
    assert_eq!(b2.record_count("orders"), 1);

    client.close().await;
    handle2.shutdown();
    task2.await.expect("node 2 stopped");
}

#[tokio::test]
async fn split_ws_frames_and_reserved_hpub_headers_work_over_wire() {
    let backend = StubBackend::new(ClusterId([3; 16]), GenerationId([4; 16]));
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;

    let (mut ws, mut parser) = raw_ws_connect_and_auth(&format!("ws://{addr}"), &seed).await;
    ws.send(Message::Binary(encode_sub("_INBOX.split.*", "1")))
        .await
        .expect("sub");

    // Send an HPUB split across 2-byte binary frames with a forbidden
    // Nats-Expected-Stream header.
    let bad_hpub = encode_hpub(
        "orders",
        Some("_INBOX.split.1"),
        b"NATS/1.0\r\nNats-Expected-Stream: s1\r\n\r\n",
        b"hello",
    );
    for chunk in bad_hpub.chunks(2) {
        ws.send(Message::Binary(Bytes::copy_from_slice(chunk)))
            .await
            .expect("chunk");
    }

    let ServerOp::Msg { payload, .. } = next_server_op(&mut ws, &mut parser).await.expect("err")
    else {
        panic!("expected MSG");
    };
    let env: autobus_nats::ErrorEnvelope = serde_json::from_slice(&payload).expect("json");
    assert_eq!(env.error.code, 400);
    assert_eq!(env.error.reason, "unsupported_condition");

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn client_read_batch_discards_dropped_reply_and_ignores_obsolete_inbox() {
    use autobus_nats::BatchVerifyError;
    use autobus_nats::headers::{encode_eob_headers, encode_record_headers};
    use autobus_nats::proto::{
        ClientOp, ClientParser, WireServerInfo, encode_hmsg, encode_info, encode_pong,
    };
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    let gen_id: GenerationId = "7d91aa3f8e6d4920b65a741ac5500cef".parse().expect("valid");
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let seed = NKeySeed::generate_user();

    let mock = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = accept_async(stream).await.expect("ws");
        let info = WireServerInfo {
            server_id: "mock".into(),
            server_name: "mock".into(),
            version: "0.1".into(),
            proto: 1,
            max_payload: 1024 * 1024,
            headers: true,
            auth_required: true,
            nonce: Some("mocknonce".into()),
            connect_urls: Vec::new(),
            cluster: Some("00".repeat(16)),
        };
        ws.send(Message::Binary(encode_info(&info)))
            .await
            .expect("info");

        let mut parser = ClientParser::new(4096, 1024 * 1024);
        let mut attempt = 0usize;
        let mut first_inbox = String::new();
        let mut first_sid = String::new();
        let mut last_sid = String::new();

        let make_rec = |off: u64| {
            autobus_core::record::Record::new(autobus_core::record::RecordFields {
                position: Position::new(gen_id, Epoch::FIRST, Offset::new(off).expect("o"))
                    .expect("p"),
                queue: QueueName::new("orders").expect("q"),
                timestamp_ms: 1_700_000_000_000 + off,
                msg_id: None,
                headers: Bytes::new(),
                payload: Bytes::from(format!("r-{off}")),
            })
        };

        while let Some(Ok(frame)) = ws.next().await {
            if let Message::Binary(data) = frame {
                parser.feed(&data);
                while let Some(op) = parser.next_op().expect("parse") {
                    match op {
                        ClientOp::Ping => {
                            let _ = ws.send(Message::Binary(encode_pong())).await;
                        }
                        ClientOp::Sub { sid, .. } => {
                            last_sid = sid;
                        }
                        ClientOp::Pub { subject, reply, .. }
                            if subject == "$AB.API.READ.orders" =>
                        {
                            attempt += 1;
                            let reply = reply.expect("reply");
                            let sid = last_sid.clone();
                            let r11 = make_rec(11);
                            let r25 = make_rec(25);
                            let r49 = make_rec(49);
                            let eob = encode_eob_headers(r49.position().cursor(), 3);

                            if attempt == 1 {
                                first_inbox = reply.clone();
                                first_sid = sid.clone();
                                // Drop middle record 25 while EOB declares count=3.
                                let mut out = Vec::new();
                                out.extend_from_slice(&encode_hmsg(
                                    &reply,
                                    &sid,
                                    None,
                                    &encode_record_headers(&r11),
                                    r11.payload(),
                                ));
                                out.extend_from_slice(&encode_hmsg(
                                    &reply,
                                    &sid,
                                    None,
                                    &encode_record_headers(&r49),
                                    r49.payload(),
                                ));
                                out.extend_from_slice(&encode_hmsg(&reply, &sid, None, &eob, b""));
                                let _ = ws.send(Message::Binary(Bytes::from(out))).await;
                            } else {
                                // Inject a late reply to the obsolete first inbox,
                                // then deliver the complete valid batch on the new inbox.
                                let mut out = Vec::new();
                                out.extend_from_slice(&encode_hmsg(
                                    &first_inbox,
                                    &first_sid,
                                    None,
                                    &encode_record_headers(&r25),
                                    r25.payload(),
                                ));
                                for r in [&r11, &r25, &r49] {
                                    out.extend_from_slice(&encode_hmsg(
                                        &reply,
                                        &sid,
                                        None,
                                        &encode_record_headers(r),
                                        r.payload(),
                                    ));
                                }
                                out.extend_from_slice(&encode_hmsg(&reply, &sid, None, &eob, b""));
                                let _ = ws.send(Message::Binary(Bytes::from(out))).await;
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    });

    let client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("connect");

    let queue = QueueName::new("orders").expect("q");
    let req = ReadRequestPayload {
        batch: Some(10),
        max_bytes: Some(1024 * 1024),
        ..Default::default()
    };

    // Attempt 1 fails with CountMismatch (expected 3, got 2).
    let err = client
        .read_batch(&queue, &req, None, 10, 1024 * 1024)
        .await
        .expect_err("must reject missing middle record");
    assert!(matches!(
        err,
        ClientError::BatchVerify(BatchVerifyError::CountMismatch {
            expected: 3,
            actual: 2
        })
    ));

    // Attempt 2 ignores the late reply to the obsolete inbox and verifies all 3.
    let ok = client
        .read_batch(&queue, &req, None, 10, 1024 * 1024)
        .await
        .expect("retry succeeds");
    assert_eq!(ok.items.len(), 3);
    assert_eq!(ok.next_after.to_string(), format!("{gen_id}:1:49"));

    client.close().await;
    mock.await.expect("mock done");
}

// Test-only ECDSA P-256 CA and leaf certificate for 127.0.0.1 / localhost.
const TEST_CA_PEM: &[u8] = b"\
-----BEGIN CERTIFICATE-----\n\
MIIBmzCCAUGgAwIBAgIUbe9uvAxLjdJFYY5IDiqkjwoXt6IwCgYIKoZIzj0EAwIw\n\
GjEYMBYGA1UEAwwPYXV0b2J1cy10ZXN0LWNhMCAXDTI2MTIyMzEwNTMxMFoYDzIx\n\
MjYxMTI5MTA1MzEwWjAaMRgwFgYDVQQDDA9hdXRvYnVzLXRlc3QtY2EwWTATBgcq\n\
hkjOPQIBBggqhkjOPQMBBwNCAASlIJwUf31uPySpIPnk6XMPzzEUeIKyTLUJ/bxi\n\
HBcsoCjJ6KkiyXNKPt+qasL1Z9pXVCkVWlW0zSBMmUGEGBe7o2MwYTAdBgNVHQ4E\n\
FgQUUHSHcB/kp63YMmCvyFJwdSsR78YwHwYDVR0jBBgwFoAUUHSHcB/kp63YMmCv\n\
yFJwdSsR78YwDwYDVR0TAQH/BAUwAwEB/zAOBgNVHQ8BAf8EBAMCAQYwCgYIKoZI\n\
zj0EAwIDSAAwRQIgOjd4Iex0XI5Kpi0dtzlXRAkfXHaXP8wqIWRs/cRzwbUCIQCN\n\
17az/jer+e0IDYrNRa4yZRMzonKFCznICbKiXw4hpA==\n\
-----END CERTIFICATE-----\n";

const TEST_SRV_CERT_PEM: &[u8] = b"\
-----BEGIN CERTIFICATE-----\n\
MIIBxjCCAWugAwIBAgIUR/KIGiHmZZ0ActoahbXUlXMt4YgwCgYIKoZIzj0EAwIw\n\
GjEYMBYGA1UEAwwPYXV0b2J1cy10ZXN0LWNhMCAXDTI2MTIyMzEwNTMxMFoYDzIx\n\
MjYxMTI5MTA1MzEwWjAUMRIwEAYDVQQDDAkxMjcuMC4wLjEwWTATBgcqhkjOPQIB\n\
BggqhkjOPQMBBwNCAATvK6IeKbMNve3cztDk+Lv96LaWPgb4nB/8yrVppeQcpbz+\n\
3zt26QReNIo0OezYp7IgoMkFpW0TcEO/1Wes5u5fo4GSMIGPMAwGA1UdEwEB/wQC\n\
MAAwDgYDVR0PAQH/BAQDAgeAMBMGA1UdJQQMMAoGCCsGAQUFBwMBMBoGA1UdEQQT\n\
MBGHBH8AAAGCCWxvY2FsaG9zdDAdBgNVHQ4EFgQUbyR6TH18tSqYiOY42ftJdwQ3\n\
YmUwHwYDVR0jBBgwFoAUUHSHcB/kp63YMmCvyFJwdSsR78YwCgYIKoZIzj0EAwID\n\
SQAwRgIhAKQPfLLsyZHy3x3hyvlboPnwHdk1y0CjHLDEZaWiIhoSAiEA0xxCnP2g\n\
9N6nRF6VQwEWKfwU1n20FgcDEAKyoufe+hg=\n\
-----END CERTIFICATE-----\n";

const TEST_SRV_KEY_PEM: &[u8] = b"\
-----BEGIN PRIVATE KEY-----\n\
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgJnsJmPw/LkT+0rNY\n\
75ULGgndkYpnS7USx6alXULri1ihRANCAATvK6IeKbMNve3cztDk+Lv96LaWPgb4\n\
nB/8yrVppeQcpbz+3zt26QReNIo0OezYp7IgoMkFpW0TcEO/1Wes5u5f\n\
-----END PRIVATE KEY-----\n";

#[tokio::test]
async fn client_connects_over_wss_with_custom_ca_and_rejects_untrusted() {
    use std::io::{Cursor as IoCursor, Read, Write};
    use std::net::{TcpListener as StdTcpListener, TcpStream as StdTcpStream};

    let gen_id: GenerationId = "66666666666666666666666666666666".parse().expect("gen");
    let backend = StubBackend::new(ClusterId([0x66; 16]), gen_id);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let (backend_addr, handle, server_task) = spawn_server(Arc::clone(&backend)).await;

    let certs: Vec<_> = rustls_pemfile::certs(&mut IoCursor::new(TEST_SRV_CERT_PEM))
        .collect::<Result<_, _>>()
        .expect("cert pem");
    let key = rustls_pemfile::private_key(&mut IoCursor::new(TEST_SRV_KEY_PEM))
        .expect("key pem")
        .expect("key present");
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls_server_cfg = Arc::new(
        rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .expect("versions")
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .expect("server cert"),
    );

    // Minimal blocking TLS reverse proxy simulating Caddy TLS termination.
    let tls_listener = StdTcpListener::bind("127.0.0.1:0").expect("tls bind");
    let tls_addr = tls_listener.local_addr().expect("tls addr");
    let proxy_thread = std::thread::spawn(move || {
        // Expect two connections: untrusted rejection + trusted publish/read.
        for _ in 0..2 {
            let Ok((mut client_tcp, _)) = tls_listener.accept() else {
                break;
            };
            let cfg = Arc::clone(&tls_server_cfg);
            std::thread::spawn(move || {
                let Ok(mut conn) = rustls::ServerConnection::new(cfg) else {
                    return;
                };
                if conn.complete_io(&mut client_tcp).is_err() {
                    return;
                }
                let Ok(upstream) = StdTcpStream::connect(backend_addr) else {
                    return;
                };
                let _ = client_tcp.set_read_timeout(Some(Duration::from_millis(50)));
                let _ = upstream.set_read_timeout(Some(Duration::from_millis(50)));
                let mut tls_stream = rustls::StreamOwned::new(conn, client_tcp);
                let mut up_clone = upstream.try_clone().expect("clone");
                let mut buf_c = [0u8; 4096];
                let mut buf_u = [0u8; 4096];
                loop {
                    let mut progressed = false;
                    match tls_stream.read(&mut buf_c) {
                        Ok(0) => break,
                        Ok(n) => {
                            if up_clone.write_all(&buf_c[..n]).is_err() {
                                break;
                            }
                            progressed = true;
                        }
                        Err(e)
                            if matches!(
                                e.kind(),
                                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                            ) => {}
                        Err(_) => break,
                    }
                    match up_clone.read(&mut buf_u) {
                        Ok(0) => break,
                        Ok(n) => {
                            if tls_stream.write_all(&buf_u[..n]).is_err()
                                || tls_stream.flush().is_err()
                            {
                                break;
                            }
                            progressed = true;
                        }
                        Err(e)
                            if matches!(
                                e.kind(),
                                std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                            ) => {}
                        Err(_) => break,
                    }
                    if !progressed {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
            });
        }
    });

    let wss_url = format!("wss://127.0.0.1:{}", tls_addr.port());

    // Without custom CA, self-signed cert must be rejected.
    let untrusted = Client::connect(ClientConfig {
        servers: vec![wss_url.clone()],
        seed: seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await;
    assert!(untrusted.is_err(), "expected untrusted TLS rejection");

    // With custom CA PEM, wss:// succeeds for publish and read.
    let client = Client::connect(ClientConfig {
        servers: vec![wss_url],
        seed,
        ca_pem: Some(TEST_CA_PEM.to_vec()),
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("wss connect with custom CA");

    let queue = QueueName::new("tlsq").expect("q");
    let ack = client
        .publish(&ClientPublish {
            queue: queue.clone(),
            msg_id: None,
            expected_generation: None,
            min_dedup_ms: None,
            headers: Vec::new(),
            payload: Bytes::from_static(b"over-wss"),
        })
        .await
        .expect("publish over wss");
    assert_eq!(ack.cursor, format!("{gen_id}:1:1"));

    let batch = client
        .read_batch(
            &queue,
            &ReadRequestPayload::default(),
            None,
            10,
            1024 * 1024,
        )
        .await
        .expect("read over wss");
    assert_eq!(batch.items.len(), 1);

    client.close().await;
    handle.shutdown();
    server_task.await.expect("server stopped");
    let _ = proxy_thread.join();
}

async fn spawn_server_with_limits(
    backend: Arc<StubBackend>,
    limits: autobus_nats::EdgeLimits,
) -> (SocketAddr, IngressHandle, tokio::task::JoinHandle<()>) {
    let addr: SocketAddr = "127.0.0.1:0".parse().expect("addr");
    let config = ServerConfig {
        limits,
        ..Default::default()
    };
    let (server, handle) = Server::bind(addr, backend, config).await.expect("bind");
    let bound = handle.local_addr();
    let task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    (bound, handle, task)
}

#[tokio::test]
async fn wire_auth_rejects_bad_sig_wrong_nonce_missing_sig_non_user_early_op_and_timeout() {
    let backend = StubBackend::new(ClusterId([1; 16]), GenerationId([2; 16]));
    let seed = NKeySeed::generate_user();
    let other_seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);

    // Use default auth_timeout (5s) for signature/protocol rejection checks so
    // heavy load never turns them into Authorization Timeout; test the timeout
    // itself on a dedicated short-timeout server below.
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    let open_and_read_info = |url: String| async move {
        let (mut ws, _) = connect_async(&url).await.expect("ws connect");
        let mut parser = ServerParser::new(64 * 1024, 4 * 1024 * 1024);
        let info = loop {
            let frame = ws.next().await.expect("info").expect("ok");
            if let Message::Binary(data) = frame {
                parser.feed(&data);
                if let Some(ServerOp::Info(info)) = parser.next_op().expect("parse") {
                    break info;
                }
            }
        };
        (ws, parser, info.nonce.expect("nonce"))
    };

    // 1. Wrong signature (signed by another user key for this granted pubkey).
    let (mut ws, mut parser, nonce) = open_and_read_info(url.clone()).await;
    let bad_sig = other_seed.sign_nonce(&nonce).expect("sign");
    ws.send(Message::Binary(encode_connect(&ConnectInfo {
        nkey: Some(seed.public_key()),
        sig: Some(bad_sig),
        ..Default::default()
    })))
    .await
    .expect("send");
    assert_eq!(
        next_server_op(&mut ws, &mut parser).await,
        Some(ServerOp::Err("Authorization Violation".into()))
    );
    assert_eq!(next_server_op(&mut ws, &mut parser).await, None);

    // 2. Signature over a different nonce.
    let (mut ws, mut parser, _nonce) = open_and_read_info(url.clone()).await;
    let stale_sig = seed.sign_nonce("some-other-nonce").expect("sign");
    ws.send(Message::Binary(encode_connect(&ConnectInfo {
        nkey: Some(seed.public_key()),
        sig: Some(stale_sig),
        ..Default::default()
    })))
    .await
    .expect("send");
    assert_eq!(
        next_server_op(&mut ws, &mut parser).await,
        Some(ServerOp::Err("Authorization Violation".into()))
    );

    // 3. Missing sig.
    let (mut ws, mut parser, _nonce) = open_and_read_info(url.clone()).await;
    ws.send(Message::Binary(encode_connect(&ConnectInfo {
        nkey: Some(seed.public_key()),
        sig: None,
        ..Default::default()
    })))
    .await
    .expect("send");
    assert_eq!(
        next_server_op(&mut ws, &mut parser).await,
        Some(ServerOp::Err("Authorization Violation".into()))
    );

    // 4. Non-user NKey (account key A...).
    let (mut ws, mut parser, nonce) = open_and_read_info(url.clone()).await;
    let acct = nkeys::KeyPair::new_account();
    let acct_sig = base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        acct.sign(nonce.as_bytes()).expect("sign"),
    );
    ws.send(Message::Binary(encode_connect(&ConnectInfo {
        nkey: Some(acct.public_key()),
        sig: Some(acct_sig),
        ..Default::default()
    })))
    .await
    .expect("send");
    assert_eq!(
        next_server_op(&mut ws, &mut parser).await,
        Some(ServerOp::Err("Authorization Violation".into()))
    );

    // 5. Op before CONNECT.
    let (mut ws, mut parser, _nonce) = open_and_read_info(url.clone()).await;
    ws.send(Message::Binary(encode_pub("orders", None, b"early")))
        .await
        .expect("send");
    assert_eq!(
        next_server_op(&mut ws, &mut parser).await,
        Some(ServerOp::Err("Authorization Violation".into()))
    );

    // 6. Auth timeout when peer stays silent after INFO.
    let to_limits = autobus_nats::EdgeLimits {
        auth_timeout: Duration::from_millis(120),
        ..Default::default()
    };
    let (to_addr, to_handle, to_task) =
        spawn_server_with_limits(Arc::clone(&backend), to_limits).await;
    let (mut ws, mut parser, _nonce) = open_and_read_info(format!("ws://{to_addr}")).await;
    assert_eq!(
        next_server_op(&mut ws, &mut parser).await,
        Some(ServerOp::Err("Authorization Timeout".into()))
    );
    assert_eq!(next_server_op(&mut ws, &mut parser).await, None);

    to_handle.shutdown();
    to_task.await.expect("timeout server stopped");
    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn pipelined_300_noreply_publishes_backpressure_without_dropping_any() {
    let backend = StubBackend::new(ClusterId([1; 16]), GenerationId([2; 16]));
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    backend.set_publish_delay(Duration::from_millis(2));
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;

    // Connect with verbose=true so we also verify exact +OK count matches 300.
    let (mut ws, _) = connect_async(format!("ws://{addr}")).await.expect("ws");
    let mut parser = ServerParser::new(64 * 1024, 4 * 1024 * 1024);
    let nonce = loop {
        let Message::Binary(data) = ws.next().await.expect("info").expect("ok") else {
            continue;
        };
        parser.feed(&data);
        if let Some(ServerOp::Info(info)) = parser.next_op().expect("parse") {
            break info.nonce.expect("nonce");
        }
    };
    let sig = seed.sign_nonce(&nonce).expect("sign");
    let mut init = Vec::new();
    init.extend_from_slice(&encode_connect(&ConnectInfo {
        verbose: true,
        nkey: Some(seed.public_key()),
        sig: Some(sig),
        headers: true,
        ..Default::default()
    }));
    init.extend_from_slice(&encode_ping());
    ws.send(Message::Binary(Bytes::from(init)))
        .await
        .expect("send init");
    // Drain CONNECT +OK and PONG.
    loop {
        if let Some(ServerOp::Pong) = next_server_op(&mut ws, &mut parser).await {
            break;
        }
    }

    // Coalesce 300 no-reply PUB commands (> 256 max_inflight_msgs_per_conn)
    // into a single binary WebSocket frame, followed by PING.
    let mut burst = Vec::new();
    for _ in 0..300 {
        burst.extend_from_slice(b"PUB orders 1\r\nx\r\n");
    }
    burst.extend_from_slice(&encode_ping());
    ws.send(Message::Binary(Bytes::from(burst)))
        .await
        .expect("send burst");

    let mut oks = 0usize;
    loop {
        match next_server_op(&mut ws, &mut parser).await.expect("op") {
            ServerOp::Ok => oks += 1,
            ServerOp::Pong => break,
            other => panic!("unexpected op {other:?}"),
        }
    }
    assert_eq!(oks, 300);

    // Close client socket; server must still drain in-flight no-reply publishes.
    let _ = ws.close(None).await;
    handle.shutdown();
    task.await.expect("server stopped");
    assert_eq!(backend.record_count("orders"), 300);
}

#[tokio::test]
async fn stalled_unreading_peer_does_not_block_bounded_server_shutdown() {
    let backend = StubBackend::new(ClusterId([1; 16]), GenerationId([2; 16]));
    let limits = autobus_nats::EdgeLimits {
        auth_timeout: Duration::from_millis(150),
        write_timeout: Duration::from_millis(150),
        shutdown_timeout: Duration::from_millis(300),
        ..Default::default()
    };
    let (addr, handle, task) = spawn_server_with_limits(Arc::clone(&backend), limits).await;

    // Complete WS upgrade, never read from socket, and blast PINGs to fill
    // server outbound buffers.
    let (mut ws, _) = connect_async(format!("ws://{addr}")).await.expect("ws");
    let pings = Bytes::from("PING\r\n".repeat(4000));
    for _ in 0..8 {
        if ws.send(Message::Binary(pings.clone())).await.is_err() {
            break;
        }
    }

    let start = tokio::time::Instant::now();
    handle.shutdown();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server.run must return within bounded shutdown")
        .expect("join");
    assert!(start.elapsed() < Duration::from_secs(2));
    drop(ws);
}

#[tokio::test]
async fn edge_cuts_read_tail_to_wire_budget_and_adds_overhead_to_too_large() {
    let gen_id: GenerationId = "7d91aa3f8e6d4920b65a741ac5500cef".parse().expect("gen");
    let backend = StubBackend::new(ClusterId([0x44; 16]), gen_id);
    backend.set_budget_by_encoded_len(true);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);

    let queue = QueueName::new("budgetq").expect("q");
    // 10 records of 1,000 bytes each: canonical encoded_len is ~1,056 bytes,
    // while wire size with delivery headers is ~1,165 bytes.
    for off in 1u64..=10 {
        backend.push_record_explicit(
            queue.clone(),
            Position::new(gen_id, Epoch::FIRST, Offset::new(off).expect("o")).expect("p"),
            1_700_000_000_000 + off,
            None,
            Bytes::new(),
            Bytes::from(vec![b'x'; 1_000]),
        );
    }

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("connect");

    // Pick max_bytes = 3,300: backend (counting encoded_len ~1,056) returns 3
    // records (~3,168 encoded), whose wire bytes (~3,495) exceed 3,300.
    // The edge must cut the 3rd record and set next_after to offset 2 so the
    // client verifier succeeds and the next read picks up offset 3.
    let req1 = ReadRequestPayload {
        batch: Some(10),
        max_bytes: Some(3_300),
        ..Default::default()
    };
    let b1 = client
        .read_batch(&queue, &req1, None, 10, 3_300)
        .await
        .expect("wire-trimmed batch must verify");
    assert_eq!(b1.items.len(), 2);
    assert_eq!(b1.next_after.to_string(), format!("{gen_id}:1:2"));

    let req2 = ReadRequestPayload {
        after: Some(b1.next_after.to_string()),
        batch: Some(10),
        max_bytes: Some(3_300),
        ..Default::default()
    };
    let b2 = client
        .read_batch(&queue, &req2, Some(b1.next_after), 10, 3_300)
        .await
        .expect("next batch");
    assert_eq!(b2.items.len(), 2);
    assert_eq!(b2.next_after.to_string(), format!("{gen_id}:1:4"));

    // A limit smaller than the first record on the wire returns TooLarge with
    // exact required_bytes that succeeds when retried.
    let tiny_req = ReadRequestPayload {
        batch: Some(10),
        max_bytes: Some(500),
        ..Default::default()
    };
    let Err(ClientError::Server(env)) = client.read_batch(&queue, &tiny_req, None, 10, 500).await
    else {
        panic!("expected too_large");
    };
    let required = env.error.required_bytes.expect("required_bytes");
    let retry_req = ReadRequestPayload {
        batch: Some(10),
        max_bytes: Some(required),
        ..Default::default()
    };
    let fit = client
        .read_batch(&queue, &retry_req, None, 10, required)
        .await
        .expect("retry with reported required_bytes must succeed");
    assert_eq!(fit.items.len(), 1);

    client.close().await;
    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn closing_connection_refuses_new_reply_ops_with_503_and_noreply_drains_on_close() {
    let backend = StubBackend::new(ClusterId([1; 16]), GenerationId([2; 16]));
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    // 1. Delayed no-reply publish is not aborted when the client closes immediately.
    backend.set_publish_delay(Duration::from_millis(80));
    {
        let (mut ws, _parser) = raw_ws_connect_and_auth(&url, &seed).await;
        ws.send(Message::Binary(encode_pub("noreplyq", None, b"keep-me")))
            .await
            .expect("send");
        let _ = ws.close(None).await;
    }
    backend
        .wait_for_record_count("noreplyq", 1, Duration::from_secs(2))
        .await;
    assert_eq!(backend.record_count("noreplyq"), 1);

    // 2. Reply-bearing publish arriving after ingress loses readiness gets an
    //    explicit 503 ingress_not_ready instead of silent drop or immediate EOF.
    backend.set_publish_delay(Duration::ZERO);
    let (mut ws, mut parser) = raw_ws_connect_and_auth(&url, &seed).await;
    ws.send(Message::Binary(encode_sub("_INBOX.close.*", "1")))
        .await
        .expect("sub");
    ws.send(Message::Binary(encode_ping())).await.expect("ping");
    assert_eq!(
        next_server_op(&mut ws, &mut parser).await,
        Some(ServerOp::Pong)
    );

    backend.set_ready(false);
    ws.send(Message::Binary(encode_pub(
        "orders",
        Some("_INBOX.close.1"),
        b"late",
    )))
    .await
    .expect("send late pub");
    let Some(ServerOp::Msg { payload, .. }) = next_server_op(&mut ws, &mut parser).await else {
        panic!("expected 503 ingress_not_ready reply before close");
    };
    let env: autobus_nats::ErrorEnvelope = serde_json::from_slice(&payload).expect("json");
    assert_eq!(env.error.code, 503);
    assert_eq!(env.error.reason, "ingress_not_ready");
    assert!(env.error.retryable);
    assert_eq!(next_server_op(&mut ws, &mut parser).await, None);

    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn ws_limits_header_timeout_conn_cap_pong_accounting_and_read_budget_backpressure() {
    use tokio::io::AsyncReadExt;

    let gen_id: GenerationId = "dddddddddddddddddddddddddddddddd".parse().expect("gen");
    let backend = StubBackend::new(ClusterId([0xdd; 16]), gen_id);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let queue = QueueName::new("rbudget").expect("q");
    backend.push_record_explicit(
        queue,
        Position::new(gen_id, Epoch::FIRST, Offset::new(1).expect("o")).expect("p"),
        1_700_000_000_001,
        None,
        Bytes::new(),
        Bytes::from_static(b"hello-read"),
    );

    // 1. Pre-auth oversized binary frame rejected immediately, read byte budget
    //    backpressured, and WS Ping frames accounted against outbound limit.
    let limits = autobus_nats::EdgeLimits {
        max_control_line: 1024,
        max_connections: 16,
        max_inflight_bytes_per_conn: 4096,
        max_outbound_bytes_per_conn: 2048,
        write_timeout: Duration::from_millis(150),
        shutdown_timeout: Duration::from_millis(300),
        ..Default::default()
    };
    let (addr, handle, task) = spawn_server_with_limits(Arc::clone(&backend), limits).await;
    let url = format!("ws://{addr}");

    {
        let (mut ws, _) = connect_async(&url).await.expect("ws");
        let mut parser = ServerParser::new(64 * 1024, 4 * 1024 * 1024);
        let _ = next_server_op(&mut ws, &mut parser).await;
        // > max_control_line (1024) + 4096 triggers immediate control-line error.
        let big = Bytes::from(vec![b'A'; 8192]);
        let _ = ws.send(Message::Binary(big)).await;
        assert_eq!(
            next_server_op(&mut ws, &mut parser).await,
            Some(ServerOp::Err("Maximum Control Line Exceeded".into()))
        );
    }

    // 2. Idle TCP connection sending no HTTP headers times out,
    //    and a 2nd concurrent connection is rejected while max_connections=1.
    let cap_limits = autobus_nats::EdgeLimits {
        http_header_timeout: Duration::from_millis(250),
        max_connections: 1,
        shutdown_timeout: Duration::from_millis(300),
        ..Default::default()
    };
    let (cap_addr, cap_handle, cap_task) =
        spawn_server_with_limits(Arc::clone(&backend), cap_limits).await;
    let mut idle = tokio::net::TcpStream::connect(cap_addr)
        .await
        .expect("tcp1");
    let mut second = tokio::net::TcpStream::connect(cap_addr)
        .await
        .expect("tcp2");
    let mut buf2 = [0u8; 16];
    let n2 = tokio::time::timeout(Duration::from_secs(1), second.read(&mut buf2))
        .await
        .expect("2nd conn rejected quickly")
        .expect("read2");
    assert_eq!(n2, 0, "2nd connection must be dropped while at cap");

    let mut buf1 = [0u8; 16];
    let n1 = tokio::time::timeout(Duration::from_secs(2), idle.read(&mut buf1))
        .await
        .expect("idle HTTP conn must hit header timeout")
        .expect("read1");
    assert_eq!(n1, 0);
    drop(idle);
    drop(second);
    cap_handle.shutdown();
    cap_task.await.expect("cap server stopped");

    // 3. Read requests charged by max_bytes backpressure cleanly instead of
    //    running unbounded concurrently.
    {
        let (mut ws, mut parser) = raw_ws_connect_and_auth(&url, &seed).await;
        ws.send(Message::Binary(encode_sub("_INBOX.rb.*", "1")))
            .await
            .expect("sub");
        let mut two_reads = Vec::new();
        two_reads.extend_from_slice(&encode_pub(
            "$AB.API.READ.rbudget",
            Some("_INBOX.rb.1"),
            br#"{"batch":10,"max_bytes":4096}"#,
        ));
        two_reads.extend_from_slice(&encode_pub(
            "$AB.API.READ.rbudget",
            Some("_INBOX.rb.2"),
            br#"{"batch":10,"max_bytes":4096}"#,
        ));
        ws.send(Message::Binary(Bytes::from(two_reads)))
            .await
            .expect("send two reads");
        let mut eob_count = 0usize;
        while eob_count < 2 {
            match next_server_op(&mut ws, &mut parser).await.expect("op") {
                ServerOp::Hmsg { headers, .. } if headers.starts_with(b"NATS/1.0 204 EOB") => {
                    eob_count += 1;
                }
                ServerOp::Hmsg { .. } | ServerOp::Ping => {}
                other => panic!("unexpected op {other:?}"),
            }
        }
        assert_eq!(eob_count, 2);
    }

    // 4. WebSocket Ping frames are accounted against max_outbound_bytes_per_conn
    //    so an unreading peer flooding WS Ping does not grow the queue unbounded.
    let (mut ws_pong, _) = connect_async(&url).await.expect("ws_pong");
    for _ in 0..128 {
        if ws_pong
            .send(Message::Ping(Bytes::from(vec![b'p'; 64])))
            .await
            .is_err()
        {
            break;
        }
    }

    handle.shutdown();
    tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .expect("server must shut down bounded after WS Ping flood")
        .expect("stopped");
    drop(ws_pong);
}

#[tokio::test]
async fn max_subs_stale_connection_max_payload_and_reserved_hpub_without_reply() {
    let backend = StubBackend::new(ClusterId([1; 16]), GenerationId([2; 16]));
    backend.set_max_payload(64);
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    // Keep default ping_interval (30s) for non-ping assertions so a busy host
    // never injects PING or Stale Connection mid-check; test stale connection
    // on a dedicated short-ping server below.
    let limits = autobus_nats::EdgeLimits {
        max_subs_per_conn: 2,
        ..Default::default()
    };
    let (addr, handle, task) = spawn_server_with_limits(Arc::clone(&backend), limits).await;
    let url = format!("ws://{addr}");

    // 1. Reserved header on HPUB without reply produces non-fatal -ERR and
    //    keeps connection open.
    let (mut ws, mut parser) = raw_ws_connect_and_auth(&url, &seed).await;
    ws.send(Message::Binary(encode_hpub(
        "orders",
        None,
        b"NATS/1.0\r\nNats-Subject: bad\r\n\r\n",
        b"x",
    )))
    .await
    .expect("send");
    assert_eq!(
        next_server_op(&mut ws, &mut parser).await,
        Some(ServerOp::Err(
            "Permissions Violation for Publish to \"orders\"".into()
        ))
    );
    ws.send(Message::Binary(encode_ping())).await.expect("ping");
    assert_eq!(
        next_server_op(&mut ws, &mut parser).await,
        Some(ServerOp::Pong)
    );

    // 2. Exceeding max_subs_per_conn returns fatal error.
    ws.send(Message::Binary(encode_sub("_INBOX.s1", "1")))
        .await
        .expect("s1");
    ws.send(Message::Binary(encode_sub("_INBOX.s2", "2")))
        .await
        .expect("s2");
    ws.send(Message::Binary(encode_sub("_INBOX.s3", "3")))
        .await
        .expect("s3");
    let sub_err = loop {
        match next_server_op(&mut ws, &mut parser).await {
            Some(ServerOp::Ping) => continue,
            other => break other,
        }
    };
    assert_eq!(
        sub_err,
        Some(ServerOp::Err("Maximum Subscriptions Exceeded".into()))
    );

    // 3. Oversized payload over wire returns Maximum Payload Violation, and
    //    Client::publish surfaces it as ClientError::ServerErr (not Disconnected).
    let (mut ws, mut parser) = raw_ws_connect_and_auth(&url, &seed).await;
    ws.send(Message::Binary(encode_pub("orders", None, &[b'a'; 100])))
        .await
        .expect("oversize");
    let payload_err = loop {
        match next_server_op(&mut ws, &mut parser).await {
            Some(ServerOp::Ping) => continue,
            other => break other,
        }
    };
    assert_eq!(
        payload_err,
        Some(ServerOp::Err("Maximum Payload Violation".into()))
    );
    let oversized_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("connect");
    let pub_err = oversized_client
        .publish(&ClientPublish {
            queue: QueueName::new("orders").expect("q"),
            msg_id: None,
            expected_generation: None,
            min_dedup_ms: None,
            headers: Vec::new(),
            payload: Bytes::from(vec![b'a'; 100]),
        })
        .await
        .expect_err("oversized publish must fail");
    assert!(
        matches!(pub_err, ClientError::ServerErr(ref m) if m.contains("Maximum Payload")),
        "expected ServerErr(Maximum Payload), got {pub_err:?}"
    );
    oversized_client.close().await;

    // 4. Stale connection when client ignores server PINGs.
    let stale_limits = autobus_nats::EdgeLimits {
        ping_interval: Duration::from_millis(60),
        max_pings_out: 1,
        ..Default::default()
    };
    let (stale_addr, stale_handle, stale_task) =
        spawn_server_with_limits(Arc::clone(&backend), stale_limits).await;
    let (mut ws, mut parser) = raw_ws_connect_and_auth(&format!("ws://{stale_addr}"), &seed).await;
    let mut saw_stale = false;
    while let Some(op) = next_server_op(&mut ws, &mut parser).await {
        if op == ServerOp::Err("Stale Connection".into()) {
            saw_stale = true;
            break;
        }
    }
    assert!(saw_stale, "expected Stale Connection");

    stale_handle.shutdown();
    stale_task.await.expect("stale server stopped");
    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn client_fails_over_after_close_during_auth_when_info_advertised_peer() {
    use autobus_nats::proto::{WireServerInfo, encode_info};
    use tokio::net::TcpListener;
    use tokio_tungstenite::accept_async;

    let cluster = ClusterId([0xcc; 16]);
    let gen_id: GenerationId = "cccccccccccccccccccccccccccccccc".parse().expect("gen");
    let seed = NKeySeed::generate_user();

    let b2 = StubBackend::new(cluster, gen_id);
    b2.grant_key(seed.client_key(), Permissions::ALL);
    let (addr2, handle2, task2) = spawn_server(Arc::clone(&b2)).await;

    // Node 1 sends INFO advertising node 2 as host:port, then closes during auth.
    let listener1 = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr1 = listener1.local_addr().expect("addr1");
    let mock1 = tokio::spawn(async move {
        let (stream, _) = listener1.accept().await.expect("accept");
        let mut ws = accept_async(stream).await.expect("ws");
        let info = WireServerInfo {
            server_id: "dying-1".into(),
            server_name: "dying-1".into(),
            version: "0.1.0".into(),
            proto: 1,
            max_payload: 1024 * 1024,
            headers: true,
            auth_required: true,
            nonce: Some("authclosenonce".into()),
            connect_urls: vec![addr2.to_string()],
            cluster: Some(cluster.to_string()),
        };
        let _ = ws.send(Message::Binary(encode_info(&info))).await;
        // Read CONNECT, then close immediately before sending PONG.
        let _ = ws.next().await;
        let _ = ws.close(None).await;
    });

    let client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr1}")],
        seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("must fail over to peer learned from INFO before auth close");

    let ack = client
        .publish(&ClientPublish {
            queue: QueueName::new("orders").expect("q"),
            msg_id: None,
            expected_generation: None,
            min_dedup_ms: None,
            headers: Vec::new(),
            payload: Bytes::from_static(b"survived-auth-close"),
        })
        .await
        .expect("pub on node 2");
    assert_eq!(ack.cursor, format!("{gen_id}:1:1"));

    client.close().await;
    mock1.await.expect("mock1");
    handle2.shutdown();
    task2.await.expect("node 2 stopped");
}

#[tokio::test]
async fn close_all_clients_spreads_disconnects_within_250ms_jitter_bound() {
    const CLIENT_COUNT: usize = 24;
    const JITTER: Duration = Duration::from_millis(250);
    // `tokio/test-util` is not enabled in this workspace, so this test measures
    // real loopback sockets on wall-clock time. A +150 ms margin above the 250 ms
    // jitter ceiling absorbs Tokio worker scheduling and loopback TCP/WebSocket
    // close delivery under parallel `cargo test` load while still failing cleanly
    // if jitter is raised materially above 250 ms (e.g. 500 ms).
    const MAX_ALLOWED: Duration = Duration::from_millis(400);

    let backend = StubBackend::new(ClusterId([0x41; 16]), GenerationId([0x42; 16]));
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);

    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

    let mut sockets = Vec::with_capacity(CLIENT_COUNT);
    for _ in 0..CLIENT_COUNT {
        sockets.push(raw_ws_connect_and_auth(&url, &seed).await);
    }

    let (closed_tx, mut closed_rx) = tokio::sync::mpsc::unbounded_channel::<Duration>();
    let start = std::time::Instant::now();
    let mut readers = Vec::with_capacity(CLIENT_COUNT);
    for (mut ws, mut parser) in sockets {
        let tx = closed_tx.clone();
        readers.push(tokio::spawn(async move {
            let op = next_server_op(&mut ws, &mut parser).await;
            assert_eq!(op, None, "expected clean close, got {op:?}");
            let _ = tx.send(start.elapsed());
        }));
    }
    drop(closed_tx);

    // Let reader tasks park on ws.next() before firing close_all_clients.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    let close_started = std::time::Instant::now();
    handle.close_all_clients(JITTER);

    let mut close_offsets = Vec::with_capacity(CLIENT_COUNT);
    let deadline = tokio::time::Instant::now() + MAX_ALLOWED;
    while close_offsets.len() < CLIENT_COUNT {
        match tokio::time::timeout_at(deadline, closed_rx.recv()).await {
            Ok(Some(at)) => {
                close_offsets.push(at.saturating_sub(close_started.duration_since(start)));
            }
            Ok(None) => break,
            Err(_) => {
                panic!(
                    "isolation close exceeded {MAX_ALLOWED:?} bound: {} of {CLIENT_COUNT} clients still open (closed so far: {close_offsets:?})",
                    CLIENT_COUNT - close_offsets.len()
                );
            }
        }
    }

    assert_eq!(close_offsets.len(), CLIENT_COUNT);
    let min_t = *close_offsets.iter().min().expect("non-empty");
    let max_t = *close_offsets.iter().max().expect("non-empty");
    assert!(
        max_t <= MAX_ALLOWED,
        "latest close {max_t:?} exceeded {MAX_ALLOWED:?} bound (min={min_t:?})"
    );
    // Spread check: 24 uniform draws in [0, 250 ms] must not all close together
    // at t=0 or all wait until the end of the window.
    assert!(
        min_t < Duration::from_millis(200),
        "earliest close {min_t:?} was not spread into the jitter window (max={max_t:?})"
    );
    assert!(
        max_t.saturating_sub(min_t) >= Duration::from_millis(50),
        "clients closed too tightly together (min={min_t:?}, max={max_t:?}, offsets={close_offsets:?})"
    );

    for reader in readers {
        reader.await.expect("reader joined");
    }
    handle.shutdown();
    task.await.expect("server stopped");
}

#[tokio::test]
async fn revoke_key_barrier_enforces_permission_changes_across_pub_read_admin_and_handshake() {
    use autobus_core::id::{NodeId, ReplicaId, Slot};
    use autobus_core::registry::{ClusterView, KeyView, NodeView, RegistryView, Settings};
    use autobus_nats::KeyListRequest;
    use std::collections::BTreeMap;

    let cluster_id = ClusterId([0x71; 16]);
    let gen_id = GenerationId([0x72; 16]);
    let backend = StubBackend::new(cluster_id, gen_id);

    let pub_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let admin_seed = NKeySeed::generate_user();
    let handshake_seed = NKeySeed::generate_user();
    let gain_seed = NKeySeed::generate_user();

    backend.grant_key(pub_seed.client_key(), Permissions::PUBLISH);
    backend.grant_key(read_seed.client_key(), Permissions::READ);
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(handshake_seed.client_key(), Permissions::ALL);
    backend.grant_key(gain_seed.client_key(), Permissions::READ);

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        NodeView {
            url: "ws://127.0.0.1:7421".into(),
            weight: 10,
            ..stub::plain_node(1)
        },
    );
    let mut keys = BTreeMap::new();
    keys.insert(
        admin_seed.client_key(),
        KeyView {
            permissions: Permissions::ALL,
            name: None,
            by: None,
            changed: Slot(1),
        },
    );
    backend.set_registry_view(Some(Arc::new(RegistryView {
        applied: Slot(10),
        time_ms: 50_000,
        tick_seq: 1,
        cluster: Arc::new(ClusterView {
            cluster_id,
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
        keys: Arc::new(keys),
        tokens: Arc::new(BTreeMap::new()),
        shards: Vec::new(),
    })));

    let (addr, handle, server_task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");
    let queue = QueueName::new("perm-test").expect("q");

    // 1. PUBLISH permission lost while connected (including immediate pipelined PUB after revoke_key returns).
    let (mut pub_ws, mut pub_parser) = raw_ws_connect_and_auth(&url, &pub_seed).await;
    pub_ws
        .send(Message::Binary(encode_sub("_INBOX.p1", "1")))
        .await
        .expect("sub");
    pub_ws
        .send(Message::Binary(encode_pub(
            "perm-test",
            Some("_INBOX.p1"),
            b"before-revoke",
        )))
        .await
        .expect("pub before");
    let ack_op = next_server_op(&mut pub_ws, &mut pub_parser)
        .await
        .expect("ack");
    assert!(matches!(ack_op, ServerOp::Msg { .. }));
    assert_eq!(backend.record_count("perm-test"), 1);

    // Revoke PUBLISH and call revoke_key synchronously; immediately send another PUB on the old socket.
    backend.grant_key(pub_seed.client_key(), Permissions::READ);
    handle.revoke_key(pub_seed.client_key());
    let _ = pub_ws
        .send(Message::Binary(encode_pub(
            "perm-test",
            Some("_INBOX.p1"),
            b"after-revoke-must-not-append",
        )))
        .await;
    let closed = tokio::time::timeout(
        Duration::from_secs(1),
        next_server_op(&mut pub_ws, &mut pub_parser),
    )
    .await
    .expect("timeout");
    assert_eq!(
        closed, None,
        "revoked publish connection must close without answering"
    );
    assert_eq!(
        backend.record_count("perm-test"),
        1,
        "no publish may run under old permissions after revoke_key returned"
    );

    // Reconnecting gets the new READ-only permissions: publish refused (403), read succeeds.
    let reconnected_pub = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: pub_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("reconnect with READ");
    assert!(matches!(
        reconnected_pub
            .publish(&ClientPublish {
                queue: queue.clone(),
                msg_id: None,
                expected_generation: None,
                min_dedup_ms: None,
                headers: Vec::new(),
                payload: Bytes::from_static(b"denied"),
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    let batch = reconnected_pub
        .read_batch(&queue, &ReadRequestPayload::default(), None, 10, 1 << 20)
        .await
        .expect("read now allowed");
    assert_eq!(batch.items.len(), 1);
    reconnected_pub.close().await;

    // 2. READ permission lost while a follow read (`wait_ms: 5000`) is in flight:
    //    revoke_key aborts the in-flight read immediately without delivering items.
    let read_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: read_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("read connect");
    let first_batch = read_client
        .read_batch(&queue, &ReadRequestPayload::default(), None, 10, 1 << 20)
        .await
        .expect("initial read");
    let follow_cursor = first_batch.next_after;

    let read_queue = queue.clone();
    let follow_task = tokio::spawn(async move {
        let req = ReadRequestPayload {
            after: Some(follow_cursor.to_string()),
            wait_ms: Some(5_000),
            ..Default::default()
        };
        let started = std::time::Instant::now();
        let res = read_client
            .read_batch(&read_queue, &req, Some(follow_cursor), 10, 1 << 20)
            .await;
        (res, started.elapsed())
    });
    backend.wait_for_read_waiting().await;

    // Revoke read_seed while the follow read is parked, then push a record right after:
    // the revoked reader must NOT receive the record and must disconnect immediately (<1s).
    backend.revoke_key(read_seed.client_key());
    handle.revoke_key(read_seed.client_key());
    backend.push_record_explicit(
        queue.clone(),
        Position::new(gen_id, Epoch::FIRST, Offset::new(2).expect("off 2")).expect("pos"),
        1_800_000_000_001,
        None,
        Bytes::new(),
        Bytes::from_static(b"after-read-revoke"),
    );
    let (follow_res, elapsed) = tokio::time::timeout(Duration::from_secs(2), follow_task)
        .await
        .expect("follow join timeout")
        .expect("follow join");
    assert!(
        follow_res.is_err(),
        "in-flight read must abort without delivering items after revoke_key, got {follow_res:?}"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "in-flight follow read took {elapsed:?} instead of aborting promptly"
    );
    // Reconnecting with revoked key fails with Auth.
    assert!(matches!(
        Client::connect(ClientConfig {
            servers: vec![url.clone()],
            seed: read_seed.clone(),
            ca_pem: None,
            request_timeout: Duration::from_secs(2),
            verbose: false,
            dialer: None,
        })
        .await,
        Err(ClientError::Auth(_))
    ));

    // 3. ADMIN permission lost while connected: existing connection closes and cannot run admin APIs;
    //    reconnecting with READ-only fails admin with 403 and succeeds on INFO.
    let admin_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: admin_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("admin connect");
    admin_client
        .key_list(&KeyListRequest::default())
        .await
        .expect("admin key_list works before revoke");

    backend.grant_key(admin_seed.client_key(), Permissions::READ);
    handle.revoke_key(admin_seed.client_key());
    let admin_after = admin_client.key_list(&KeyListRequest::default()).await;
    assert!(
        matches!(admin_after, Err(ClientError::Disconnected(_))),
        "revoked admin connection must disconnect instead of executing under old admin perm, got {admin_after:?}"
    );
    admin_client.close().await;

    let demoted_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: admin_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("reconnect demoted");
    assert!(matches!(
        demoted_client.key_list(&KeyListRequest::default()).await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    demoted_client
        .cluster_info()
        .await
        .expect("INFO still works with READ");
    demoted_client.close().await;

    // 4. Gaining a permission while connected: revoke_key forces disconnect so client reconnects with new perms.
    let (mut gain_ws, mut gain_parser) = raw_ws_connect_and_auth(&url, &gain_seed).await;
    backend.grant_key(
        gain_seed.client_key(),
        Permissions::READ.union(Permissions::PUBLISH),
    );
    handle.revoke_key(gain_seed.client_key());
    assert_eq!(
        tokio::time::timeout(
            Duration::from_secs(1),
            next_server_op(&mut gain_ws, &mut gain_parser),
        )
        .await
        .expect("gain close timeout"),
        None
    );
    let gained_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: gain_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("reconnect gained");
    gained_client
        .publish(&ClientPublish {
            queue: queue.clone(),
            msg_id: None,
            expected_generation: None,
            min_dedup_ms: None,
            headers: Vec::new(),
            payload: Bytes::from_static(b"after-gaining-publish"),
        })
        .await
        .expect("publish works after reconnect");
    gained_client.close().await;

    // 5. In-flight publish aborted when revoke_key runs while publish is waiting in backend.
    let inflight_pub_seed = NKeySeed::generate_user();
    backend.grant_key(inflight_pub_seed.client_key(), Permissions::PUBLISH);
    let inflight_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: inflight_pub_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("inflight pub connect");
    backend.set_publish_delay(Duration::from_secs(5));
    let q_pub = queue.clone();
    let pub_task = tokio::spawn(async move {
        let started = std::time::Instant::now();
        let res = inflight_client
            .publish(&ClientPublish {
                queue: q_pub,
                msg_id: None,
                expected_generation: None,
                min_dedup_ms: None,
                headers: Vec::new(),
                payload: Bytes::from_static(b"slow-inflight"),
            })
            .await;
        (res, started.elapsed())
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    backend.revoke_key(inflight_pub_seed.client_key());
    handle.revoke_key(inflight_pub_seed.client_key());
    let (pub_res, pub_elapsed) = tokio::time::timeout(Duration::from_secs(2), pub_task)
        .await
        .expect("pub task join")
        .expect("pub join");
    backend.set_publish_delay(Duration::ZERO);
    assert!(
        matches!(pub_res, Err(ClientError::Disconnected(_))),
        "in-flight publish must disconnect without reply on revoke_key, got {pub_res:?}"
    );
    assert!(pub_elapsed < Duration::from_secs(2));

    // 6. Mid-handshake `authorize()` race: connection has called `backend.authorize(key)`
    //    (which already read the OLD `Permissions::ALL`) and has no `auth` yet when
    //    `handle.revoke_key(key)` runs. Pipelined SUB + PUB right behind CONNECT must NEVER run.
    let count_before_handshake = backend.record_count("perm-test");
    backend.set_authorize_hold(true);

    let (mut hs_ws, _) = connect_async(&url).await.expect("ws connect");
    let mut hs_parser = ServerParser::new(64 * 1024, 2 * 1024 * 1024);
    let info_op = next_server_op(&mut hs_ws, &mut hs_parser)
        .await
        .expect("initial INFO");
    let ServerOp::Info(info) = info_op else {
        panic!("expected INFO, got {info_op:?}");
    };
    let nonce = info.nonce.expect("nonce");
    let sig = handshake_seed.sign_nonce(&nonce).expect("sign");
    let connect = ConnectInfo {
        verbose: true,
        pedantic: false,
        nkey: Some(handshake_seed.public_key()),
        sig: Some(sig),
        headers: true,
        name: Some("race-client".into()),
        lang: None,
        version: None,
        protocol: Some(1),
        echo: None,
        no_responders: None,
    };
    let mut pipelined = Vec::new();
    pipelined.extend_from_slice(&encode_connect(&connect));
    pipelined.extend_from_slice(&encode_sub("_INBOX.hs", "1"));
    pipelined.extend_from_slice(&encode_pub(
        "perm-test",
        Some("_INBOX.hs"),
        b"must-not-run-after-handshake-revoke",
    ));
    hs_ws
        .send(Message::Binary(Bytes::from(pipelined)))
        .await
        .expect("send pipelined connect+pub");

    // Wait until server is parked inside `backend.authorize(handshake_seed)` with old perms in hand!
    backend.wait_for_authorize_entered(1).await;

    // Now revoke the key and invoke `handle.revoke_key`, then release the stalled `authorize()`.
    backend.revoke_key(handshake_seed.client_key());
    handle.revoke_key(handshake_seed.client_key());
    backend.set_authorize_hold(false);

    // Connection must close immediately without +OK and without running the pipelined PUB.
    let hs_op = tokio::time::timeout(
        Duration::from_secs(2),
        next_server_op(&mut hs_ws, &mut hs_parser),
    )
    .await
    .expect("handshake close timeout");
    assert_eq!(
        hs_op, None,
        "mid-authorize revoked connection must close with no +OK or reply, got {hs_op:?}"
    );
    assert_eq!(
        backend.record_count("perm-test"),
        count_before_handshake,
        "pipelined PUB after mid-authorize revoke_key must not execute"
    );

    handle.shutdown();
    server_task.await.expect("stopped");
}

#[tokio::test]
async fn default_read_max_bytes_reads_and_follows_max_payload_and_max_headers_record() {
    use autobus_core::ingress::MAX_MSG_ID_BYTES;
    use autobus_nats::EdgeLimits;

    let backend = StubBackend::new(ClusterId([0x44; 16]), GenerationId([0x45; 16]));
    backend.set_budget_by_encoded_len(true);
    let max_payload = 1024 * 1024u32;
    backend.set_max_payload(max_payload);

    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);

    let limits = EdgeLimits::default();
    let (addr, handle, task) = spawn_server_with_limits(Arc::clone(&backend), limits.clone()).await;
    let url = format!("ws://{addr}");
    let queue_name = "q".repeat(QueueName::MAX_BYTES);
    let queue = QueueName::new(&queue_name).expect("max queue");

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

    // 1. Exact max_payload PUB (1 MiB payload, no headers).
    let exact_payload = Bytes::from(vec![b'a'; max_payload as usize]);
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
        .expect("publish exact max_payload");

    // 2. Largest HPUB accepted by the server: max_header_bytes (16 KiB) of wire
    //    headers (max Nats-Msg-Id + user header packing up to 16384 bytes) plus
    //    remaining payload totaling exact max_payload.
    let max_msg_id = "m".repeat(MAX_MSG_ID_BYTES);
    // NATS/1.0\r\n (10) + Nats-Msg-Id: <128>\r\n (143) + X-Big: <val>\r\n (9+val) + \r\n (2) = 16384
    let fixed_hdr_bytes = 10 + (13 + MAX_MSG_ID_BYTES + 2) + (7 + 2) + 2;
    let big_hdr_val = "h".repeat(limits.max_header_bytes - fixed_hdr_bytes);
    let hpub_payload = Bytes::from(vec![b'b'; max_payload as usize - limits.max_header_bytes]);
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
        .expect("publish max_headers + max remaining payload");

    // Reading with an explicit 1 MiB max_bytes still refuses with 413 too_large.
    let explicit_req = ReadRequestPayload {
        max_bytes: Some(u64::from(max_payload)),
        ..Default::default()
    };
    let explicit_err = client
        .read_batch(&queue, &explicit_req, None, 100, u64::from(max_payload))
        .await
        .expect_err("explicit 1 MiB max_bytes must still return 413");
    match explicit_err {
        ClientError::Server(env) => {
            assert_eq!(env.error.code, 413);
            assert_eq!(env.error.reason, "too_large");
            assert!(env.error.required_bytes.unwrap_or(0) > u64::from(max_payload));
        }
        other => panic!("expected 413 server error, got {other:?}"),
    }

    // Omitting max_bytes in $AB.API.READ reads both large records cleanly.
    let verifier_cap = limits.effective_max_read_bytes(max_payload);
    let batch1 = client
        .read_batch(
            &queue,
            &ReadRequestPayload {
                batch: Some(10),
                ..Default::default()
            },
            None,
            10,
            verifier_cap,
        )
        .await
        .expect("default read of exact max_payload must succeed");
    assert_eq!(batch1.items.len(), 1);
    match &batch1.items[0] {
        VerifiedItem::Record(rec) => {
            assert_eq!(rec.position.cursor().to_string(), ack1.cursor);
            assert_eq!(rec.payload.len(), max_payload as usize);
        }
        other => panic!("expected record 1, got {other:?}"),
    }

    let batch2 = client
        .read_batch(
            &queue,
            &ReadRequestPayload {
                after: Some(batch1.next_after.to_string()),
                batch: Some(10),
                ..Default::default()
            },
            Some(batch1.next_after),
            10,
            verifier_cap,
        )
        .await
        .expect("default read of max_headers HPUB must succeed");
    assert_eq!(batch2.items.len(), 1);
    match &batch2.items[0] {
        VerifiedItem::Record(rec) => {
            assert_eq!(rec.position.cursor().to_string(), ack2.cursor);
            assert_eq!(rec.msg_id.as_deref(), Some(max_msg_id.as_str()));
            assert_eq!(rec.headers, vec![("X-Big".into(), big_hdr_val.clone())]);
            assert_eq!(rec.payload, hpub_payload);
        }
        other => panic!("expected record 2, got {other:?}"),
    }

    // 3. Follow without max_bytes while a max-payload + max-headers record arrives.
    let follow_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("connect follower");
    let follow_queue = queue.clone();
    let follow_after = batch2.next_after;
    let follow_task = tokio::spawn(async move {
        let res = follow_client
            .read_batch(
                &follow_queue,
                &ReadRequestPayload {
                    after: Some(follow_after.to_string()),
                    batch: Some(10),
                    wait_ms: Some(3_000),
                    ..Default::default()
                },
                Some(follow_after),
                10,
                verifier_cap,
            )
            .await;
        follow_client.close().await;
        res
    });

    backend.wait_for_read_waiting().await;
    // Publish a 3rd record via raw wire HPUB packing 64 space-less headers
    // (16384 B raw -> normalized with spaces) + remaining payload = max_payload.
    let mut raw_hdrs = Vec::with_capacity(limits.max_header_bytes);
    raw_hdrs.extend_from_slice(b"NATS/1.0\r\n");
    raw_hdrs.extend_from_slice(b"Nats-Msg-Id:");
    raw_hdrs.extend(std::iter::repeat_n(b'f', MAX_MSG_ID_BYTES));
    raw_hdrs.extend_from_slice(b"\r\n");
    for i in 0..62usize {
        raw_hdrs.extend_from_slice(format!("X-H{i:02}:v\r\n").as_bytes());
    }
    let last_prefix = b"X-Pad:";
    let remaining_hdr = limits.max_header_bytes - raw_hdrs.len() - last_prefix.len() - 4;
    raw_hdrs.extend_from_slice(last_prefix);
    raw_hdrs.extend(std::iter::repeat_n(b'p', remaining_hdr));
    raw_hdrs.extend_from_slice(b"\r\n\r\n");
    assert_eq!(raw_hdrs.len(), limits.max_header_bytes);
    let follow_payload = vec![b'c'; max_payload as usize - limits.max_header_bytes];
    let (mut pub_ws, mut pub_parser) = raw_ws_connect_and_auth(&url, &seed).await;
    pub_ws
        .send(Message::Binary(encode_sub("_INBOX.bigpub", "1")))
        .await
        .expect("sub");
    pub_ws
        .send(Message::Binary(encode_hpub(
            queue.as_str(),
            Some("_INBOX.bigpub"),
            &raw_hdrs,
            &follow_payload,
        )))
        .await
        .expect("hpub");
    let pub_reply = loop {
        match next_server_op(&mut pub_ws, &mut pub_parser)
            .await
            .expect("op")
        {
            ServerOp::Msg { payload, .. } => break payload,
            ServerOp::Ping => continue,
            other => panic!("unexpected op {other:?}"),
        }
    };
    let ack3: autobus_nats::PublishReply = serde_json::from_slice(&pub_reply).expect("ack3");

    let followed = follow_task
        .await
        .expect("follow join")
        .expect("default follow without max_bytes must receive max-header+payload record");
    assert_eq!(followed.items.len(), 1);
    match &followed.items[0] {
        VerifiedItem::Record(rec) => {
            assert_eq!(rec.position.cursor().to_string(), ack3.cursor);
            assert_eq!(rec.headers.len(), 63);
            assert_eq!(rec.payload.len(), follow_payload.len());
            assert_eq!(rec.payload.as_ref(), follow_payload.as_slice());
        }
        other => panic!("expected followed record 3, got {other:?}"),
    }

    client.close().await;
    handle.shutdown();
    task.await.expect("stopped");
}

#[tokio::test]
async fn read_batch_coalesces_small_records_into_fewer_ws_frames() {
    let backend = StubBackend::new(ClusterId([0x66; 16]), GenerationId([0x77; 16]));
    let seed = NKeySeed::generate_user();
    backend.grant_key(seed.client_key(), Permissions::ALL);
    let (addr, handle, task) = spawn_server(Arc::clone(&backend)).await;
    let url = format!("ws://{addr}");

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
    let queue = QueueName::new("coalesce").expect("queue");
    for i in 0..50u32 {
        client
            .publish(&ClientPublish {
                queue: queue.clone(),
                msg_id: None,
                expected_generation: None,
                min_dedup_ms: None,
                headers: Vec::new(),
                payload: Bytes::from(format!("rec-{i:04}")),
            })
            .await
            .expect("publish");
    }

    let (mut ws, mut parser) = raw_ws_connect_and_auth(&url, &seed).await;
    let mut req_wire = Vec::new();
    req_wire.extend_from_slice(&encode_sub("_INBOX.coal", "1"));
    req_wire.extend_from_slice(&encode_pub(
        "$AB.API.READ.coalesce",
        Some("_INBOX.coal"),
        br#"{"batch":100}"#,
    ));
    ws.send(Message::Binary(Bytes::from(req_wire)))
        .await
        .expect("send read");

    let mut ws_frames = 0usize;
    let mut records = 0usize;
    let mut saw_eob = false;
    while !saw_eob {
        let frame = ws.next().await.expect("ws frame").expect("ok");
        let Message::Binary(data) = frame else {
            continue;
        };
        ws_frames += 1;
        parser.feed(&data);
        while let Some(op) = parser.next_op().expect("parse") {
            match op {
                ServerOp::Hmsg { headers, .. } if headers.starts_with(b"NATS/1.0 204 EOB") => {
                    saw_eob = true;
                }
                ServerOp::Hmsg { .. } => {
                    records += 1;
                }
                ServerOp::Ping => {}
                other => panic!("unexpected op {other:?}"),
            }
        }
    }
    assert_eq!(records, 50);
    assert_eq!(
        ws_frames, 1,
        "50 small records plus EOB should coalesce into 1 WebSocket frame, got {ws_frames}"
    );

    client.close().await;
    handle.shutdown();
    task.await.expect("stopped");
}
