//! Integration tests for `/_autobus/peer` links, Ed25519 handshakes, control
//! and data link classes, chunking, backpressure, and shared listener isolation.

#[path = "common/stub.rs"]
mod stub;

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::time::Duration;

use autobus_core::codec::{Decode, Encode};
use autobus_core::id::{
    ClusterId, Epoch, EpochKey, GenerationId, Incarnation, JoinToken, Member, NodeId, NodeKey,
    Offset, Permissions, ReplicaId, Roles, ShardId, Slot, TokenId,
};
use autobus_core::ingress::AdminError;
use autobus_core::peer::{LinkClass, MAX_UNCHUNKED, Origin, PeerId, PeerMessage};
use autobus_core::position::Position;
use autobus_core::queue::QueueName;
use autobus_core::record::{Record, RecordFields};
use autobus_core::registry::{
    ClusterView, Command, FenceReceipt, Genesis, NodeState, NodeView, RegistryView, Rejected,
    SealAnswer, Settings, TailReport,
};
use autobus_core::wire::{
    Fetch, JoinAnswer, JoinRefusal, JoinRequest, RangeCall, RangeDone, RangeReply, RebindRequest,
    RegistryMessage, Reply, Request, Seal, SeedRequest, Store, StoreAnswer,
};
use autobus_nats::peer::proto::{
    ClientAuth, ClientHello, ConnectHello, HandshakeRole, JoinHello, JoinServerHello, JoinSubmit,
    NodeRemovedTranscriptInput, PeerFrame, ServerAuthAck, ServerHandshakeMsg, TranscriptInput,
    WIRE_VERSION_MAX, WIRE_VERSION_MIN, build_join_submit_transcript, build_link_transcript,
    build_node_removed_transcript,
};
use autobus_nats::peer::verify_node_signature;
use autobus_nats::{
    Client, ClientConfig, ClientError, DisconnectReason, EdgeLimits, HandshakeError,
    HandshakeReject, IngressHandle, JoinError, JoinOutcome, NKeySeed, NodeSigner, PeerAcceptor,
    PeerCatchUp, PeerConfig, PeerEvent, PeerHandle, PeerLimits, PeerReceivers, PeerSendError,
    ProbeError, ProbeResult, RegistryReader, Server, ServerConfig, TokenCreateRequest, dial_join,
    dial_registry, peer_endpoint_url, peer_transport, probe_peer, token_hash,
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use stub::StubBackend;
use tokio::net::TcpListener;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

const CLUSTER: ClusterId = ClusterId([0x42; 16]);
const GEN: GenerationId = GenerationId([0x77; 16]);

fn node_view(id: u64, key: NodeKey, url: String, state: NodeState, boot: Option<Slot>) -> NodeView {
    NodeView {
        key,
        url,
        zone: Some("z1".into()),
        state,
        up: matches!(state, NodeState::Active | NodeState::Draining),
        boot,
        ..stub::plain_node(id)
    }
}

fn build_view(
    cluster_id: ClusterId,
    generation: GenerationId,
    applied: Slot,
    nodes: BTreeMap<NodeId, NodeView>,
) -> Arc<RegistryView> {
    Arc::new(RegistryView {
        applied,
        time_ms: 1_000,
        tick_seq: 1,
        cluster: Arc::new(ClusterView {
            cluster_id,
            cluster_version: 1,
            generations: vec![generation],
            begins: vec![Slot(0)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 16,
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

struct TestNode {
    addr: SocketAddr,
    ingress: IngressHandle,
    peers: PeerHandle,
    rx: PeerReceivers,
    server_task: tokio::task::JoinHandle<()>,
    peer_task: tokio::task::JoinHandle<()>,
}

impl TestNode {
    async fn stop(self) {
        self.peers.shutdown();
        self.ingress.shutdown();
        tokio::time::timeout(Duration::from_secs(3), self.peer_task)
            .await
            .expect("peer runner must stop within bound")
            .expect("peer runner task panicked");
        tokio::time::timeout(Duration::from_secs(3), self.server_task)
            .await
            .expect("server must stop within bound")
            .expect("server task panicked");
    }
}

async fn spawn_peer_node(
    listener: TcpListener,
    backend: Arc<StubBackend>,
    edge_limits: EdgeLimits,
    peer_cfg: PeerConfig,
) -> TestNode {
    let (runner, peers, rx, acceptor) = peer_transport(peer_cfg);
    let server_cfg = ServerConfig {
        limits: edge_limits,
        health_check: None,
        peer: Some(acceptor),
        metrics_listen: None,
    };
    let (server, ingress) =
        Server::from_listener(listener, Arc::clone(&backend), server_cfg).expect("server");
    let addr = ingress.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let peer_task = tokio::spawn(runner.run());
    TestNode {
        addr,
        ingress,
        peers,
        rx,
        server_task,
        peer_task,
    }
}

async fn wait_for_up(
    rx: &mut tokio::sync::mpsc::Receiver<PeerEvent>,
    peer_node: NodeId,
    dialed: bool,
) -> Origin {
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = rx.recv().await {
            if let PeerEvent::Up { origin } = ev
                && origin.peer.node == peer_node
                && origin.dialed == dialed
            {
                return origin;
            }
        }
        panic!("event channel closed before Up for node {peer_node}");
    })
    .await
    .expect("timed out waiting for peer Up")
}

async fn wait_for_message(
    rx: &mut tokio::sync::mpsc::Receiver<PeerEvent>,
) -> (Origin, PeerMessage) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = rx.recv().await {
            if let PeerEvent::Message {
                origin, message, ..
            } = ev
            {
                return (origin, message);
            }
        }
        panic!("event channel closed before Message");
    })
    .await
    .expect("timed out waiting for PeerEvent::Message")
}

async fn wait_for_down(
    rx: &mut tokio::sync::mpsc::Receiver<PeerEvent>,
    target_link: u64,
) -> DisconnectReason {
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = rx.recv().await {
            if let PeerEvent::Down { origin, reason } = ev
                && origin.link == target_link
            {
                return reason;
            }
        }
        panic!("event channel closed before Down for link {target_link}");
    })
    .await
    .expect("timed out waiting for PeerEvent::Down")
}

#[tokio::test]
async fn two_listeners_exchange_store_max_payload_on_data_and_seal_on_control() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind 1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind 2");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            url1.clone(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    nodes.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            url2.clone(),
            NodeState::Active,
            Some(Slot(6)),
        ),
    );
    let view = build_view(CLUSTER, GEN, Slot(10), nodes);

    let b1 = StubBackend::new(CLUSTER, GEN);
    let b2 = StubBackend::new(CLUSTER, GEN);
    // Keep client readiness FALSE on node 2 while peer traffic succeeds,
    // verifying /_autobus/peer stays open whenever the daemon is healthy.
    b2.set_ready(false);

    let mut n1 = spawn_peer_node(
        l1,
        b1,
        EdgeLimits::default(),
        PeerConfig::new(
            s1,
            Arc::clone(&view),
            PeerId {
                node: NodeId(1),
                boot: Some(Slot(5)),
            },
        ),
    )
    .await;
    let mut n2 = spawn_peer_node(
        l2,
        b2,
        EdgeLimits::default(),
        PeerConfig::new(
            s2,
            Arc::clone(&view),
            PeerId {
                node: NodeId(2),
                boot: Some(Slot(6)),
            },
        ),
    )
    .await;

    // Wait for node 1's outbound Control and Data links to node 2 to come Up.
    let ctrl_out = wait_for_up(&mut n1.rx.control, NodeId(2), true).await;
    let data_out = wait_for_up(&mut n1.rx.data, NodeId(2), true).await;
    assert_eq!(ctrl_out.class, LinkClass::Control);
    assert_eq!(data_out.class, LinkClass::Data);
    assert_eq!(ctrl_out.peer.boot, Some(Slot(6)));

    // 1. Exchange Request::Store carrying a max-size 1 MiB client record (which
    //    chunks over Data) and verify Reply::Store returns on the same dialed link.
    let key = EpochKey {
        generation: GEN,
        shard: ShardId(7),
        epoch: Epoch::FIRST,
    };
    let seq_inc = Incarnation {
        generation: GEN,
        node: NodeId(1),
        boot_slot: Slot(5),
    };
    let rep_inc = Incarnation {
        generation: GEN,
        node: NodeId(2),
        boot_slot: Slot(6),
    };
    let member = Member {
        key,
        sequencer: seq_inc,
        replica: rep_inc,
    };
    let max_record = Record::new(RecordFields {
        position: Position::new(GEN, Epoch::FIRST, Offset::new(1).expect("o")).expect("p"),
        queue: QueueName::new("orders").expect("q"),
        timestamp_ms: 1_700_000_000_001,
        msg_id: Some(Bytes::from_static(b"big-1")),
        headers: Bytes::from_static(b"X-Trace: ok\r\n"),
        payload: Bytes::from(vec![0xab; 1 << 20]),
    });
    let store_msg = PeerMessage::Request(Request::Store(Store {
        member,
        required_slot: Slot(10),
        committed: Offset::ZERO,
        records: vec![max_record],
    }));

    // Control link refuses messages exceeding MAX_UNCHUNKED.
    assert!(matches!(
        n1.peers.try_send(NodeId(2), LinkClass::Control, store_msg.clone()),
        Err(PeerSendError::TooLarge { limit, .. }) if limit == MAX_UNCHUNKED
    ));

    let sent_data_origin = n1
        .peers
        .try_send(NodeId(2), LinkClass::Data, store_msg.clone())
        .expect("send max-payload store on data");
    assert_eq!(sent_data_origin, data_out);

    let (inbound_data_origin, received_store) = wait_for_message(&mut n2.rx.data).await;
    assert!(!inbound_data_origin.dialed);
    assert_eq!(inbound_data_origin.peer.node, NodeId(1));
    assert_eq!(received_store, store_msg);

    let store_reply = PeerMessage::Reply(Reply::Store {
        member,
        responder: rep_inc,
        answer: StoreAnswer::Stored {
            tail: Offset::new(1).expect("o"),
        },
    });
    n2.peers
        .reply(inbound_data_origin, store_reply.clone())
        .expect("reply on inbound data link");

    let (reply_origin, received_reply) = wait_for_message(&mut n1.rx.data).await;
    assert_eq!(reply_origin, data_out);
    assert_eq!(received_reply, store_reply);

    // 2. Exchange Request::Seal and Reply::Sealed on Control and verify reply
    //    returns on node 1's dialed Control link.
    let seal_msg = PeerMessage::Request(Request::Seal(Seal {
        member,
        required_slot: Slot(10),
    }));
    let sent_ctrl_origin = n1
        .peers
        .try_send(NodeId(2), LinkClass::Control, seal_msg.clone())
        .expect("send seal on control");
    assert_eq!(sent_ctrl_origin, ctrl_out);

    let (inbound_ctrl_origin, received_seal) = wait_for_message(&mut n2.rx.control).await;
    assert!(!inbound_ctrl_origin.dialed);
    assert_eq!(received_seal, seal_msg);

    let sealed_reply = PeerMessage::Reply(Reply::Sealed(SealAnswer {
        fence: FenceReceipt {
            key,
            member: rep_inc,
            answered_by: rep_inc,
            applied: Slot(10),
        },
        tail: Some(TailReport {
            clean: true,
            floor: Offset::ZERO,
            tail: Offset::new(1).expect("o"),
            beyond: Vec::new(),
            unavailable: Vec::new(),
            committed: Offset::new(1).expect("o"),
            retained_bytes: (1 << 20) + 64,
            newest_ms: 0,
        }),
    }));
    n2.peers
        .reply(inbound_ctrl_origin, sealed_reply.clone())
        .expect("reply sealed on control");

    let (ctrl_reply_origin, received_sealed) = wait_for_message(&mut n1.rx.control).await;
    assert_eq!(ctrl_reply_origin, ctrl_out);
    assert_eq!(received_sealed, sealed_reply);

    // 3. Verify node 2's /_autobus/health is 200 while /_autobus/ready is 503.
    let health_resp = raw_http_status(n2.addr, "/_autobus/health").await;
    let ready_resp = raw_http_status(n2.addr, "/_autobus/ready").await;
    assert_eq!(health_resp, 200);
    assert_eq!(ready_resp, 503);

    n1.stop().await;
    n2.stop().await;
}

async fn raw_http_status(addr: SocketAddr, path: &str) -> u16 {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut tcp = tokio::net::TcpStream::connect(addr).await.expect("tcp");
    let req = format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n");
    tcp.write_all(req.as_bytes()).await.expect("write");
    let mut resp = Vec::new();
    tcp.read_to_end(&mut resp).await.expect("read");
    let text = String::from_utf8_lossy(&resp);
    text.split_whitespace()
        .nth(1)
        .expect("status code")
        .parse()
        .expect("u16")
}

#[tokio::test]
async fn client_connection_cap_does_not_starve_peer_endpoint() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind 1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind 2");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            url1.clone(),
            NodeState::Active,
            Some(Slot(1)),
        ),
    );
    nodes.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            url2.clone(),
            NodeState::Active,
            Some(Slot(1)),
        ),
    );
    let view = build_view(CLUSTER, GEN, Slot(2), nodes);

    let b1 = StubBackend::new(CLUSTER, GEN);
    let user_seed = NKeySeed::generate_user();
    b1.grant_key(user_seed.client_key(), Permissions::ALL);

    // Restrict client connections to 1 on node 1, while peer limit stays 16.
    let edge_limits = EdgeLimits {
        max_connections: 1,
        ..Default::default()
    };
    let mut n1 = spawn_peer_node(
        l1,
        b1,
        edge_limits,
        PeerConfig::new(
            s1,
            Arc::clone(&view),
            PeerId {
                node: NodeId(1),
                boot: Some(Slot(1)),
            },
        ),
    )
    .await;

    // Occupy 100% of node 1's client connection cap.
    let client1 = Client::connect(ClientConfig {
        servers: vec![url1.clone()],
        seed: user_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("client 1 connects");

    // A second client is rejected while client 1 holds the single client slot.
    let client2 = Client::connect(ClientConfig {
        servers: vec![url1.clone()],
        seed: user_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(1),
        verbose: false,
        dialer: None,
    })
    .await;
    assert!(client2.is_err(), "2nd client must hit client limit");

    // Meanwhile node 2 still connects cleanly over /_autobus/peer!
    let mut n2 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        PeerConfig::new(
            s2,
            Arc::clone(&view),
            PeerId {
                node: NodeId(2),
                boot: Some(Slot(1)),
            },
        ),
    )
    .await;

    let _ = wait_for_up(&mut n2.rx.control, NodeId(1), true).await;
    let _ = wait_for_up(&mut n1.rx.control, NodeId(2), false).await;

    client1.close().await;
    n2.stop().await;
    n1.stop().await;
}

#[tokio::test]
async fn handshake_matrix_rejects_bad_peers_enforces_pre_boot_and_catches_up() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let peer_url = peer_endpoint_url(&format!("ws://{addr}")).expect("url");

    let server_signer = NodeSigner::generate();
    let valid_signer = NodeSigner::generate();
    let wrong_signer = NodeSigner::generate();
    let blocked_signer = NodeSigner::generate();
    let removed_signer = NodeSigner::generate();
    let late_signer = NodeSigner::generate();

    let server_key = server_signer.node_key();
    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(
            1,
            server_signer.node_key(),
            format!("ws://{addr}"),
            NodeState::Active,
            Some(Slot(10)),
        ),
    );
    nodes.insert(
        NodeId(2),
        node_view(
            2,
            valid_signer.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(20)),
        ),
    );
    nodes.insert(
        NodeId(3),
        node_view(
            3,
            blocked_signer.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Blocked,
            Some(Slot(15)),
        ),
    );
    nodes.insert(
        NodeId(4),
        node_view(
            4,
            removed_signer.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Removed,
            Some(Slot(15)),
        ),
    );
    let initial_view = build_view(CLUSTER, GEN, Slot(25), nodes.clone());

    // Catch-up view adds NodeId(5) at slot 30.
    let mut later_nodes = nodes;
    later_nodes.insert(
        NodeId(5),
        node_view(
            5,
            late_signer.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(30)),
        ),
    );
    let later_view = build_view(CLUSTER, GEN, Slot(30), later_nodes);
    let catch_up_calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&catch_up_calls);
    let later_ref = Arc::clone(&later_view);
    let catch_up: PeerCatchUp = Arc::new(move |_slot| {
        calls_ref.fetch_add(1, Ordering::AcqRel);
        let v = Arc::clone(&later_ref);
        Box::pin(async move { Some(v) })
    });

    let mut cfg = PeerConfig::new(
        server_signer,
        initial_view,
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(10)),
        },
    );
    cfg.min_version = 1;
    cfg.max_version = 2;
    cfg.catch_up = Some(catch_up);

    let mut node = spawn_peer_node(
        listener,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg,
    )
    .await;

    let send_step1 = |hello: ClientHello| {
        let url = peer_url.clone();
        async move {
            let (mut ws, _) = connect_async(&url).await.expect("ws");
            ws.send(Message::Binary(Bytes::from(
                ConnectHello::Link(hello).to_bytes(),
            )))
            .await
            .expect("send hello");
            let Message::Binary(reply) = ws.next().await.expect("reply").expect("ok") else {
                panic!("expected binary handshake response");
            };
            let msg = ServerHandshakeMsg::from_slice(&reply).expect("decode response");
            (ws, msg)
        }
    };

    let base_hello = |node_id: NodeId, boot: Option<Slot>, class: LinkClass| ClientHello {
        min_version: 1,
        max_version: 1,
        capabilities: 0,
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        node: node_id,
        boot_slot: boot,
        nonce: [0x11; 32],
        dialed_url: peer_url.clone(),
        class,
        registry_slot: Slot(25),
    };

    // 1. Cluster mismatch.
    let mut h = base_hello(NodeId(2), Some(Slot(20)), LinkClass::Control);
    h.cluster_id = ClusterId([0x99; 16]);
    let (_, resp) = send_step1(h).await;
    assert_eq!(
        resp,
        ServerHandshakeMsg::Reject(HandshakeReject::ClusterMismatch)
    );

    // 2. Generation mismatch names both generations.
    let other_gen = GenerationId([0xee; 16]);
    let mut h = base_hello(NodeId(2), Some(Slot(20)), LinkClass::Control);
    h.recovery_generation = other_gen;
    let (_, resp) = send_step1(h).await;
    assert_eq!(
        resp,
        ServerHandshakeMsg::Reject(HandshakeReject::GenerationMismatch {
            local: GEN,
            remote: other_gen,
        })
    );

    // 3. Incompatible wire version.
    let mut h = base_hello(NodeId(2), Some(Slot(20)), LinkClass::Control);
    h.min_version = 3;
    h.max_version = 4;
    let (_, resp) = send_step1(h).await;
    assert_eq!(
        resp,
        ServerHandshakeMsg::Reject(HandshakeReject::IncompatibleVersion {
            local_min: 1,
            local_max: 2,
        })
    );

    // 4. Unknown node (even after catch-up).
    let h = base_hello(NodeId(99), Some(Slot(1)), LinkClass::Control);
    let (_, resp) = send_step1(h).await;
    assert_eq!(
        resp,
        ServerHandshakeMsg::Reject(HandshakeReject::UnknownNode)
    );

    // 5. Blocked and Removed nodes rejected with distinct reasons (and Removed is signed).
    let (_, resp) = send_step1(base_hello(NodeId(3), Some(Slot(15)), LinkClass::Control)).await;
    assert_eq!(
        resp,
        ServerHandshakeMsg::Reject(HandshakeReject::NodeBlocked)
    );
    let h4 = base_hello(NodeId(4), Some(Slot(15)), LinkClass::Control);
    let (_, resp) = send_step1(h4.clone()).await;
    match resp {
        ServerHandshakeMsg::Reject(HandshakeReject::NodeRemoved { slot, signature }) => {
            assert_eq!(slot, Slot(1));
            let transcript = build_node_removed_transcript(&NodeRemovedTranscriptInput {
                cluster_id: CLUSTER,
                recovery_generation: GEN,
                dialer_node: NodeId(4),
                acceptor_node: NodeId(1),
                dialer_nonce: &h4.nonce,
                removed_slot: slot,
            });
            assert!(verify_node_signature(server_key, &transcript, &signature).is_ok());
        }
        other => panic!("expected signed NodeRemoved rejection, got {other:?}"),
    }

    // 6. Stale boot_slot rejected with current boot slot.
    let (_, resp) = send_step1(base_hello(NodeId(2), Some(Slot(19)), LinkClass::Control)).await;
    assert_eq!(
        resp,
        ServerHandshakeMsg::Reject(HandshakeReject::StaleBoot { current: Slot(20) })
    );

    // 7. Pre-boot peer rejected on Data link.
    let (_, resp) = send_step1(base_hello(NodeId(2), None, LinkClass::Data)).await;
    assert_eq!(
        resp,
        ServerHandshakeMsg::Reject(HandshakeReject::ClassNotAllowedBeforeBoot)
    );

    // 8. Wrong key / forged signature rejected in step 3 with BadSignature.
    let h = base_hello(NodeId(2), Some(Slot(20)), LinkClass::Control);
    let (mut ws, resp) = send_step1(h.clone()).await;
    let ServerHandshakeMsg::Hello(sh) = resp else {
        panic!("expected ServerHello, got {resp:?}");
    };
    let transcript = build_link_transcript(&TranscriptInput {
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        version: sh.version,
        capabilities: sh.capabilities,
        dialer_node: h.node,
        acceptor_node: sh.node,
        dialer_boot: h.boot_slot,
        acceptor_boot: sh.boot_slot,
        dialer_nonce: &h.nonce,
        acceptor_nonce: &sh.nonce,
        dialed_url: &h.dialed_url,
        class: h.class,
        dialer_slot: h.registry_slot,
        acceptor_slot: sh.registry_slot,
        role: HandshakeRole::Dialer,
    });
    let forged_sig = wrong_signer.sign(&transcript).expect("sign");
    ws.send(Message::Binary(Bytes::from(
        ClientAuth {
            signature: forged_sig,
        }
        .to_bytes(),
    )))
    .await
    .expect("send auth");
    let Message::Binary(ack) = ws.next().await.expect("ack").expect("ok") else {
        panic!("expected binary ack");
    };
    assert_eq!(
        ServerAuthAck::from_slice(&ack).expect("decode ack"),
        ServerAuthAck::Reject(HandshakeReject::BadSignature)
    );

    // 9. Wrong nonce signed in step 3 rejected with BadSignature.
    let (mut ws, resp) = send_step1(h.clone()).await;
    let ServerHandshakeMsg::Hello(sh) = resp else {
        panic!("expected ServerHello");
    };
    let wrong_nonce = [0x99; 32];
    let bad_transcript = build_link_transcript(&TranscriptInput {
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        version: sh.version,
        capabilities: sh.capabilities,
        dialer_node: h.node,
        acceptor_node: sh.node,
        dialer_boot: h.boot_slot,
        acceptor_boot: sh.boot_slot,
        dialer_nonce: &h.nonce,
        acceptor_nonce: &wrong_nonce,
        dialed_url: &h.dialed_url,
        class: h.class,
        dialer_slot: h.registry_slot,
        acceptor_slot: sh.registry_slot,
        role: HandshakeRole::Dialer,
    });
    let bad_sig = valid_signer.sign(&bad_transcript).expect("sign");
    ws.send(Message::Binary(Bytes::from(
        ClientAuth { signature: bad_sig }.to_bytes(),
    )))
    .await
    .expect("send auth");
    let Message::Binary(ack) = ws.next().await.expect("ack").expect("ok") else {
        panic!("expected binary ack");
    };
    assert_eq!(
        ServerAuthAck::from_slice(&ack).expect("decode ack"),
        ServerAuthAck::Reject(HandshakeReject::BadSignature)
    );

    // 10. Catch-up admits NodeId(5) and N/N+1 negotiates version 2!
    let mut h5 = base_hello(NodeId(5), Some(Slot(30)), LinkClass::Control);
    h5.min_version = 2;
    h5.max_version = 3;
    h5.registry_slot = Slot(30);
    let (mut ws5, resp5) = send_step1(h5.clone()).await;
    let ServerHandshakeMsg::Hello(sh5) = resp5 else {
        panic!("catch-up must admit NodeId(5), got {resp5:?}");
    };
    assert_eq!(sh5.version, 2);
    assert!(catch_up_calls.load(Ordering::Acquire) >= 1);
    let t5 = build_link_transcript(&TranscriptInput {
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        version: sh5.version,
        capabilities: sh5.capabilities,
        dialer_node: h5.node,
        acceptor_node: sh5.node,
        dialer_boot: h5.boot_slot,
        acceptor_boot: sh5.boot_slot,
        dialer_nonce: &h5.nonce,
        acceptor_nonce: &sh5.nonce,
        dialed_url: &h5.dialed_url,
        class: h5.class,
        dialer_slot: h5.registry_slot,
        acceptor_slot: sh5.registry_slot,
        role: HandshakeRole::Dialer,
    });
    let sig5 = late_signer.sign(&t5).expect("sign");
    ws5.send(Message::Binary(Bytes::from(
        ClientAuth { signature: sig5 }.to_bytes(),
    )))
    .await
    .expect("send auth 5");
    let Message::Binary(ack5) = ws5.next().await.expect("ack5").expect("ok") else {
        panic!("expected ack5");
    };
    assert_eq!(
        ServerAuthAck::from_slice(&ack5).expect("decode"),
        ServerAuthAck::Ok
    );
    let _ = wait_for_up(&mut node.rx.control, NodeId(5), false).await;
    drop(ws5);

    // 11. Pre-boot peer (boot: None) admitted on Control: Registry message
    //     passes, then a non-allowed_before_boot() message closes the link.
    let h_pre = base_hello(NodeId(2), None, LinkClass::Control);
    let (mut ws_pre, resp_pre) = send_step1(h_pre.clone()).await;
    let ServerHandshakeMsg::Hello(sh_pre) = resp_pre else {
        panic!("pre-boot Control must be admitted, got {resp_pre:?}");
    };
    let t_pre = build_link_transcript(&TranscriptInput {
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        version: sh_pre.version,
        capabilities: sh_pre.capabilities,
        dialer_node: h_pre.node,
        acceptor_node: sh_pre.node,
        dialer_boot: h_pre.boot_slot,
        acceptor_boot: sh_pre.boot_slot,
        dialer_nonce: &h_pre.nonce,
        acceptor_nonce: &sh_pre.nonce,
        dialed_url: &h_pre.dialed_url,
        class: h_pre.class,
        dialer_slot: h_pre.registry_slot,
        acceptor_slot: sh_pre.registry_slot,
        role: HandshakeRole::Dialer,
    });
    let sig_pre = valid_signer.sign(&t_pre).expect("sign");
    ws_pre
        .send(Message::Binary(Bytes::from(
            ClientAuth { signature: sig_pre }.to_bytes(),
        )))
        .await
        .expect("send auth pre");
    let Message::Binary(ack_pre) = ws_pre.next().await.expect("ack").expect("ok") else {
        panic!("expected ack");
    };
    assert_eq!(
        ServerAuthAck::from_slice(&ack_pre).expect("decode"),
        ServerAuthAck::Ok
    );
    let pre_origin = wait_for_up(&mut node.rx.control, NodeId(2), false).await;
    assert_eq!(pre_origin.peer.boot, None);

    // Allowed message before boot passes through.
    let reg_msg = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 1 });
    ws_pre
        .send(Message::Binary(Bytes::from(
            PeerFrame::Single(Bytes::from(reg_msg.to_bytes())).to_bytes(),
        )))
        .await
        .expect("send registry msg");
    let (got_origin, got_msg) = wait_for_message(&mut node.rx.control).await;
    assert_eq!(got_origin, pre_origin);
    assert_eq!(got_msg, reg_msg);

    // Disallowed message before boot closes the link immediately.
    let bad_pre_msg = PeerMessage::Request(Request::Seal(Seal {
        member: Member {
            key: EpochKey {
                generation: GEN,
                shard: ShardId(1),
                epoch: Epoch::FIRST,
            },
            sequencer: Incarnation {
                generation: GEN,
                node: NodeId(2),
                boot_slot: Slot(20),
            },
            replica: Incarnation {
                generation: GEN,
                node: NodeId(1),
                boot_slot: Slot(10),
            },
        },
        required_slot: Slot(25),
    }));
    ws_pre
        .send(Message::Binary(Bytes::from(
            PeerFrame::Single(Bytes::from(bad_pre_msg.to_bytes())).to_bytes(),
        )))
        .await
        .expect("send forbidden pre-boot msg");

    let reason = wait_for_down(&mut node.rx.control, pre_origin.link).await;
    assert!(
        matches!(reason, DisconnectReason::ProtocolError(_)),
        "expected ProtocolError, got {reason:?}"
    );

    node.stop().await;
}

#[tokio::test]
async fn full_queue_returns_full_drop_discards_inflight_and_redial_plus_block_work() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind 1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind 2");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            url1.clone(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    nodes.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            url2.clone(),
            NodeState::Active,
            Some(Slot(6)),
        ),
    );
    let view = build_view(CLUSTER, GEN, Slot(10), nodes.clone());

    // Small bounded send queue on node 1 to verify PeerSendError::Full cleanly.
    let mut cfg1 = PeerConfig::new(
        s1.clone(),
        Arc::clone(&view),
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        },
    );
    cfg1.limits = PeerLimits {
        data_queue_msgs: 2,
        data_queue_bytes: 256 * 1024,
        reconnect_base: Duration::from_millis(20),
        reconnect_max: Duration::from_millis(80),
        ..Default::default()
    };
    let mut n1 = spawn_peer_node(
        l1,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg1,
    )
    .await;

    let mut cfg2 = PeerConfig::new(
        s2.clone(),
        Arc::clone(&view),
        PeerId {
            node: NodeId(2),
            boot: Some(Slot(6)),
        },
    );
    cfg2.limits = PeerLimits {
        reconnect_base: Duration::from_millis(20),
        reconnect_max: Duration::from_millis(80),
        ..Default::default()
    };
    let n2 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg2,
    )
    .await;

    let data_origin1 = wait_for_up(&mut n1.rx.data, NodeId(2), true).await;
    let ctrl_origin1 = wait_for_up(&mut n1.rx.control, NodeId(2), true).await;

    // 1. Burst messages on Data without yielding so the 2-msg queue fills and
    //    returns PeerSendError::Full immediately without blocking.
    let small_msg = PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from(vec![7u8; 4096])));
    let mut saw_full = false;
    for _ in 0..64 {
        if matches!(
            n1.peers
                .try_send(NodeId(2), LinkClass::Data, small_msg.clone()),
            Err(PeerSendError::Full {
                class: LinkClass::Data,
                ..
            })
        ) {
            saw_full = true;
            break;
        }
    }
    assert!(
        saw_full,
        "bounded data queue must return PeerSendError::Full"
    );

    // 2. Stop node 2 -> node 1 observes Down, reply to old Origin fails with
    //    Disconnected, and nothing is replayed once node 2 returns at a new URL.
    n2.stop().await;
    let _ = wait_for_down(&mut n1.rx.data, data_origin1.link).await;
    let _ = wait_for_down(&mut n1.rx.control, ctrl_origin1.link).await;
    assert_eq!(
        n1.peers.reply(data_origin1, small_msg.clone()),
        Err(PeerSendError::Disconnected)
    );

    // Start node 2 on a fresh listener and update topology (UrlChanged).
    let l2_new = TcpListener::bind("127.0.0.1:0").await.expect("bind 2b");
    let url2_new = format!("ws://{}", l2_new.local_addr().expect("addr2b"));
    let mut nodes2 = nodes.clone();
    nodes2.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2_new, NodeState::Active, Some(Slot(6))),
    );
    let view2 = build_view(CLUSTER, GEN, Slot(11), nodes2.clone());
    let mut n2_new = spawn_peer_node(
        l2_new,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        PeerConfig::new(
            s2,
            Arc::clone(&view2),
            PeerId {
                node: NodeId(2),
                boot: Some(Slot(6)),
            },
        ),
    )
    .await;
    n1.peers.update(
        Arc::clone(&view2),
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        },
    );

    let data_origin2 = wait_for_up(&mut n1.rx.data, NodeId(2), true).await;
    assert_ne!(data_origin2.link, data_origin1.link);

    // Send one fresh message and confirm only that fresh message arrives (none
    // of the old link's dropped burst was replayed).
    let fresh = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 2 });
    let sent_fresh_origin = n1
        .peers
        .try_send(NodeId(2), LinkClass::Data, fresh.clone())
        .expect("send fresh");
    assert_eq!(sent_fresh_origin, data_origin2);
    // Reply to the old Origin must still fail even while a new link to node 2 is up.
    assert_eq!(
        n1.peers.reply(data_origin1, small_msg.clone()),
        Err(PeerSendError::Disconnected)
    );
    let (_, got_fresh) = wait_for_message(&mut n2_new.rx.data).await;
    assert_eq!(got_fresh, fresh);

    // 3. Blocking node 2 immediately closes active links with Blocked.
    let mut blocked_nodes = nodes2;
    blocked_nodes.get_mut(&NodeId(2)).expect("n2").state = NodeState::Blocked;
    let blocked_view = build_view(CLUSTER, GEN, Slot(12), blocked_nodes);
    n1.peers.update(
        blocked_view,
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        },
    );
    let block_reason = wait_for_down(&mut n1.rx.data, data_origin2.link).await;
    assert_eq!(block_reason, DisconnectReason::Blocked);

    n1.stop().await;
    n2_new.stop().await;
}

#[tokio::test]
async fn bulk_links_carry_chunked_snapshot_and_fetch_and_allow_pre_boot_registry_only() {
    use autobus_core::range::OffsetRange;
    use autobus_core::store::{ReadItems, ReadPage, Select};
    use autobus_core::wire::DecisionRef;

    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind 1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind 2");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let mut nodes = BTreeMap::new();
    // Node 1 starts pre-boot (boot: None); Node 2 is booted (boot: Some(Slot(6))).
    nodes.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1.clone(), NodeState::Active, None),
    );
    nodes.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            url2.clone(),
            NodeState::Active,
            Some(Slot(6)),
        ),
    );
    let view = build_view(CLUSTER, GEN, Slot(10), nodes.clone());

    let mut n1 = spawn_peer_node(
        l1,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        PeerConfig::new(
            s1.clone(),
            Arc::clone(&view),
            PeerId {
                node: NodeId(1),
                boot: None,
            },
        ),
    )
    .await;
    let mut n2 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        PeerConfig::new(
            s2.clone(),
            Arc::clone(&view),
            PeerId {
                node: NodeId(2),
                boot: Some(Slot(6)),
            },
        ),
    )
    .await;

    // 1. Pre-boot node 1 connects on Bulk to node 2 and pulls a >1 MiB chunked
    //    SnapshotPart.
    let bulk_pre = wait_for_up(&mut n1.rx.bulk, NodeId(2), true).await;
    assert_eq!(bulk_pre.class, LinkClass::Bulk);
    let snap_req = PeerMessage::Registry(RegistryMessage::SnapshotRead {
        read: 1,
        through: None,
        at_least: Slot(10),
        offset: 0,
        max_bytes: 2 << 20,
    });
    let sent_bulk_pre = n1
        .peers
        .try_send(NodeId(2), LinkClass::Bulk, snap_req.clone())
        .expect("send snapshot read before boot");
    assert_eq!(sent_bulk_pre, bulk_pre);
    let (in_bulk_pre, got_req) = wait_for_message(&mut n2.rx.bulk).await;
    assert_eq!(in_bulk_pre.peer.boot, None);
    assert_eq!(got_req, snap_req);

    // Reply with a 1.5 MiB SnapshotPart that chunks cleanly over Bulk.
    let big_part = PeerMessage::Registry(RegistryMessage::SnapshotPart {
        read: 1,
        through: Slot(10),
        total: (3 << 19) as u64,
        sha256: [0x33; 32],
        offset: 0,
        bytes: Bytes::from(vec![0x5c; 3 << 19]),
    });
    n2.peers
        .reply(in_bulk_pre, big_part.clone())
        .expect("reply chunked snapshot part");
    let (got_reply_origin, got_part) = wait_for_message(&mut n1.rx.bulk).await;
    assert_eq!(got_reply_origin, bulk_pre);
    assert_eq!(got_part, big_part);

    // 2. Sending a non-allowed_before_boot() message (Request::Fetch) from
    //    pre-boot node 1 causes node 2 to close the Bulk link.
    let epoch_key = EpochKey {
        generation: GEN,
        shard: ShardId(2),
        epoch: Epoch::FIRST,
    };
    let fetch_call = RangeCall {
        id: 1,
        to: Incarnation {
            generation: GEN,
            node: NodeId(2),
            boot_slot: Slot(6),
        },
        key: epoch_key,
        required_slot: Slot(10),
        decision: Some(DecisionRef {
            decided_at: Slot(8),
            version: 1,
        }),
        range: OffsetRange::new(Offset::new(1).expect("o"), Offset::new(10).expect("o"))
            .expect("range"),
        timeout_ms: 2_000,
    };
    let fetch_msg = PeerMessage::Request(Request::Fetch(Fetch {
        call: fetch_call,
        select: Select::Queue(QueueName::new("orders").expect("q")),
        start_ms: None,
        max_items: 10,
        max_bytes: 2 << 20,
    }));
    n1.peers
        .try_send(NodeId(2), LinkClass::Bulk, fetch_msg.clone())
        .expect("send fetch pre-boot");
    let reason = wait_for_down(&mut n2.rx.bulk, in_bulk_pre.link).await;
    assert!(matches!(reason, DisconnectReason::ProtocolError(_)));

    // 3. Boot node 1 (Slot(11)); now Fetch and RangeReply exchange cleanly over Bulk.
    let mut booted_nodes = nodes;
    booted_nodes.get_mut(&NodeId(1)).expect("n1").boot = Some(Slot(11));
    let booted_view = build_view(CLUSTER, GEN, Slot(11), booted_nodes);
    n2.peers.update(
        Arc::clone(&booted_view),
        PeerId {
            node: NodeId(2),
            boot: Some(Slot(6)),
        },
    );
    n1.peers.update(
        booted_view,
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(11)),
        },
    );

    // Wait for a fresh booted Bulk outbound link from node 1 to node 2.
    let bulk_booted = loop {
        let up = wait_for_up(&mut n1.rx.bulk, NodeId(2), true).await;
        if up.link != bulk_pre.link {
            break up;
        }
    };
    n1.peers
        .try_send(NodeId(2), LinkClass::Bulk, fetch_msg.clone())
        .expect("send fetch booted");
    let (in_bulk_booted, got_fetch) = wait_for_message(&mut n2.rx.bulk).await;
    assert_eq!(in_bulk_booted.peer.boot, Some(Slot(11)));
    assert_eq!(got_fetch, fetch_msg);

    let range_reply = PeerMessage::Reply(Reply::Range(Box::new(RangeReply {
        call: fetch_call,
        result: Ok(RangeDone::Page(ReadPage {
            items: ReadItems::Records(Vec::new()),
            scanned_through: Offset::new(10).expect("o"),
        })),
    })));
    n2.peers
        .reply(in_bulk_booted, range_reply.clone())
        .expect("reply range page");
    let (reply_origin, got_range) = wait_for_message(&mut n1.rx.bulk).await;
    assert_eq!(reply_origin, bulk_booted);
    assert_eq!(got_range, range_reply);

    n1.stop().await;
    n2.stop().await;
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

struct TlsProxy {
    addr: SocketAddr,
    stop: Arc<std::sync::atomic::AtomicBool>,
    handle: Option<std::thread::JoinHandle<()>>,
}

impl TlsProxy {
    fn start(upstream_addr: SocketAddr) -> Self {
        use std::io::{Cursor as IoCursor, Read, Write};
        use std::net::{TcpListener as StdTcpListener, TcpStream as StdTcpStream};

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

        let listener = StdTcpListener::bind("127.0.0.1:0").expect("tls bind");
        listener.set_nonblocking(true).expect("nonblocking");
        let addr = listener.local_addr().expect("tls addr");
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_bg = Arc::clone(&stop);

        let handle = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Acquire) {
                let (mut client_tcp, _) = match listener.accept() {
                    Ok(pair) => pair,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                        continue;
                    }
                    Err(_) => break,
                };
                let cfg = Arc::clone(&tls_server_cfg);
                let stop_conn = Arc::clone(&stop_bg);
                std::thread::spawn(move || {
                    let _ = client_tcp.set_nonblocking(false);
                    let _ = client_tcp.set_read_timeout(Some(Duration::from_secs(2)));
                    let Ok(mut conn) = rustls::ServerConnection::new(cfg) else {
                        return;
                    };
                    if conn.complete_io(&mut client_tcp).is_err() {
                        return;
                    }
                    let Ok(mut upstream) = StdTcpStream::connect(upstream_addr) else {
                        return;
                    };
                    let _ = client_tcp.set_nodelay(true);
                    let _ = upstream.set_nodelay(true);
                    let _ = client_tcp.set_nonblocking(true);
                    let _ = upstream.set_nonblocking(true);

                    let mut to_upstream: Vec<u8> = Vec::new();
                    let mut buf = [0u8; 65_536];
                    let mut client_eof = false;
                    let mut upstream_eof = false;

                    while !stop_conn.load(Ordering::Acquire) {
                        let mut progressed = false;

                        // Flush encrypted TLS records to client.
                        while conn.wants_write() {
                            match conn.write_tls(&mut client_tcp) {
                                Ok(0) => {
                                    client_eof = true;
                                    break;
                                }
                                Ok(_) => progressed = true,
                                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                                Err(_) => return,
                            }
                        }

                        // Read TLS bytes from client.
                        if !client_eof && to_upstream.len() < 256 * 1024 {
                            match conn.read_tls(&mut client_tcp) {
                                Ok(0) => client_eof = true,
                                Ok(_) => {
                                    progressed = true;
                                    if conn.process_new_packets().is_err() {
                                        return;
                                    }
                                }
                                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                                Err(_) => return,
                            }
                        }

                        // Drain any decrypted plaintext (including bytes buffered
                        // during complete_io) into `to_upstream`.
                        while to_upstream.len() < 256 * 1024 {
                            match conn.reader().read(&mut buf) {
                                Ok(0) => break,
                                Ok(n) => {
                                    to_upstream.extend_from_slice(&buf[..n]);
                                    progressed = true;
                                }
                                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                                Err(_) => return,
                            }
                        }

                        // Drain decrypted bytes to upstream.
                        while !to_upstream.is_empty() {
                            match upstream.write(&to_upstream) {
                                Ok(0) => return,
                                Ok(n) => {
                                    to_upstream.drain(..n);
                                    progressed = true;
                                }
                                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                                Err(_) => return,
                            }
                        }

                        // Read plaintext from upstream and encrypt into TLS buffer.
                        // Wait until the previous TLS records have drained so
                        // `conn.writer()` never hits rustls's 64 KiB send buffer
                        // limit when the client socket briefly returns WouldBlock.
                        if !upstream_eof && !conn.wants_write() {
                            match upstream.read(&mut buf[..16_384]) {
                                Ok(0) => {
                                    upstream_eof = true;
                                    conn.send_close_notify();
                                    progressed = true;
                                }
                                Ok(n) => {
                                    if conn.writer().write_all(&buf[..n]).is_err() {
                                        return;
                                    }
                                    progressed = true;
                                }
                                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                                Err(_) => return,
                            }
                        }

                        // Flush any newly encrypted records immediately.
                        while conn.wants_write() {
                            match conn.write_tls(&mut client_tcp) {
                                Ok(0) => {
                                    client_eof = true;
                                    break;
                                }
                                Ok(_) => progressed = true,
                                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                                Err(_) => return,
                            }
                        }

                        if (client_eof && to_upstream.is_empty())
                            || (upstream_eof && !conn.wants_write())
                        {
                            break;
                        }
                        if !progressed {
                            std::thread::sleep(Duration::from_millis(1));
                        }
                    }
                });
            }
        });

        Self {
            addr,
            stop,
            handle: Some(handle),
        }
    }
}

impl Drop for TlsProxy {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(h) = self.handle.take() {
            let _ = h.join();
        }
    }
}

#[tokio::test]
async fn wss_peer_links_and_probe_verify_custom_ca_reject_untrusted_and_answer_probe_only() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind 1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind 2");
    let addr1 = l1.local_addr().expect("addr1");
    let addr2 = l2.local_addr().expect("addr2");
    let proxy2 = TlsProxy::start(addr2);

    let url1 = format!("ws://{addr1}");
    let wss_url2 = format!("wss://127.0.0.1:{}", proxy2.addr.port());

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let other_signer = NodeSigner::generate();

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            url1.clone(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    nodes.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            wss_url2.clone(),
            NodeState::Active,
            Some(Slot(6)),
        ),
    );
    let view = build_view(CLUSTER, GEN, Slot(10), nodes);

    let mut cfg1 = PeerConfig::new(
        s1.clone(),
        Arc::clone(&view),
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        },
    );
    cfg1.ca_pem = Some(TEST_CA_PEM.to_vec());

    let mut cfg2 = PeerConfig::new(
        s2.clone(),
        Arc::clone(&view),
        PeerId {
            node: NodeId(2),
            boot: Some(Slot(6)),
        },
    );
    cfg2.ca_pem = Some(TEST_CA_PEM.to_vec());

    let mut n1 = spawn_peer_node(
        l1,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg1,
    )
    .await;
    let mut n2 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg2,
    )
    .await;

    // 1. Node 1 dials node 2 over wss:// with custom CA across all 3 link classes.
    let ctrl_up = wait_for_up(&mut n1.rx.control, NodeId(2), true).await;
    let data_up = wait_for_up(&mut n1.rx.data, NodeId(2), true).await;
    let bulk_up = wait_for_up(&mut n1.rx.bulk, NodeId(2), true).await;
    assert_eq!(ctrl_up.peer.node, NodeId(2));
    assert_eq!(data_up.peer.node, NodeId(2));
    assert_eq!(bulk_up.peer.node, NodeId(2));

    let msg = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 3 });
    let sent_wss_origin = n1
        .peers
        .try_send(NodeId(2), LinkClass::Control, msg.clone())
        .expect("send over wss");
    assert_eq!(sent_wss_origin, ctrl_up);
    let (_, got) = wait_for_message(&mut n2.rx.control).await;
    assert_eq!(got, msg);

    // 2. PeerHandle::probe over wss:// returns verified NodeKey + PeerId.
    let res = n1
        .peers
        .probe(&wss_url2, Some(s2.node_key()), Duration::from_secs(3))
        .await
        .expect("wss probe succeeds with custom CA");
    assert_eq!(
        res,
        ProbeResult {
            key: s2.node_key(),
            peer: Some(PeerId {
                node: NodeId(2),
                boot: Some(Slot(6)),
            }),
        }
    );

    // 3. Probe rejects wrong expected_key with UnexpectedKey.
    let mismatch = n1
        .peers
        .probe(
            &wss_url2,
            Some(other_signer.node_key()),
            Duration::from_secs(3),
        )
        .await
        .expect_err("wrong expected_key must fail");
    assert_eq!(
        mismatch,
        ProbeError::UnexpectedKey {
            expected: other_signer.node_key(),
            actual: s2.node_key(),
        }
    );

    // 4. Standalone probe_peer over wss:// WITHOUT custom CA rejects untrusted cert.
    let untrusted = probe_peer(&wss_url2, Some(s2.node_key()), None, Duration::from_secs(3))
        .await
        .expect_err("untrusted cert must be rejected");
    assert!(matches!(untrusted, ProbeError::Transport(_)));

    // 5. Probe-only acceptor (pre-admission joiner listener) returns verified
    //    NodeKey with peer: None.
    let joiner_signer = NodeSigner::generate();
    let joiner_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind joiner");
    let joiner_url = format!("ws://{}", joiner_listener.local_addr().expect("addr"));
    let joiner_backend = StubBackend::new(CLUSTER, GEN);
    joiner_backend.set_ready(false);
    let joiner_cfg = ServerConfig {
        limits: EdgeLimits::default(),
        health_check: None,
        peer: Some(PeerAcceptor::probe_only(joiner_signer.clone(), 8)),
        metrics_listen: None,
    };
    let (joiner_srv, joiner_handle) =
        Server::from_listener(joiner_listener, joiner_backend, joiner_cfg).expect("joiner srv");
    let joiner_task = tokio::spawn(async move {
        let _ = joiner_srv.run().await;
    });

    let joiner_probe = probe_peer(
        &joiner_url,
        Some(joiner_signer.node_key()),
        None,
        Duration::from_secs(3),
    )
    .await
    .expect("probe-only listener answers");
    assert_eq!(
        joiner_probe,
        ProbeResult {
            key: joiner_signer.node_key(),
            peer: None,
        }
    );

    joiner_handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), joiner_task).await;
    n1.stop().await;
    n2.stop().await;
    drop(proxy2);
}

#[tokio::test]
async fn join_link_proves_unadmitted_key_promotes_to_bulk_and_exchanges_chunked_snapshots() {
    let seed_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind seed");
    let seed_addr = seed_listener.local_addr().expect("seed addr");
    let seed_url = format!("ws://{seed_addr}");
    let tls_proxy = TlsProxy::start(seed_addr);
    let seed_wss = format!("wss://127.0.0.1:{}", tls_proxy.addr.port());

    let seed_signer = NodeSigner::generate();
    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(
            1,
            seed_signer.node_key(),
            seed_url.clone(),
            NodeState::Active,
            Some(Slot(1)),
        ),
    );
    let view = build_view(CLUSTER, GEN, Slot(10), nodes);

    let mut seed = spawn_peer_node(
        seed_listener,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        PeerConfig::new(
            seed_signer,
            view,
            PeerId {
                node: NodeId(1),
                boot: Some(Slot(1)),
            },
        ),
    )
    .await;

    // Fresh joiner key that is NOT present in seed's RegistryView.
    let joiner_signer = NodeSigner::generate();
    let base_req = JoinRequest {
        cluster: CLUSTER,
        token: TokenId([0x77; 16]),
        secret: [0xcd; 32],
        url: "ws://127.0.0.1:9002".into(),
        zone: Some("z2".into()),
        roles: Roles::ALL,
    };

    // 1. Cluster mismatch fails on the joiner BEFORE sending JoinRequest.
    let mut wrong_cluster_req = base_req.clone();
    wrong_cluster_req.cluster = ClusterId([0x99; 16]);
    let wrong_err = dial_join(
        &seed_url,
        &joiner_signer,
        SeedRequest::Join(wrong_cluster_req),
        None,
        Duration::from_secs(3),
    )
    .await
    .expect_err("wrong cluster must fail");
    assert_eq!(
        wrong_err,
        JoinError::WrongCluster {
            expected: ClusterId([0x99; 16]),
            actual: CLUSTER,
        }
    );

    // 2. Seed refusing a join request delivers JoinOutcome::Refused and closes cleanly.
    let seed_handle_refuse = seed.peers.clone();
    let refuse_signer = joiner_signer.clone();
    let refuse_req = SeedRequest::Join(base_req.clone());
    let refuse_task = tokio::spawn(async move {
        dial_join(
            &seed_url,
            &refuse_signer,
            refuse_req,
            None,
            Duration::from_secs(3),
        )
        .await
    });
    let (refuse_link, got_key, got_req) = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(ev) = seed.rx.control.recv().await {
            if let PeerEvent::Join { link, key, request } = ev {
                return (link, key, request);
            }
        }
        panic!("control closed before PeerEvent::Join");
    })
    .await
    .expect("join event");
    assert_eq!(got_key, joiner_signer.node_key());
    assert_eq!(got_req, SeedRequest::Join(base_req.clone()));
    seed_handle_refuse
        .answer_join(refuse_link, JoinAnswer::Refused(JoinRefusal::Token))
        .expect("answer refused");
    let refused = refuse_task.await.expect("join").expect("outcome");
    assert!(matches!(refused, JoinOutcome::Refused(JoinRefusal::Token)));

    // 3. Untrusted wss:// join without custom CA fails TLS verification.
    let untrusted = dial_join(
        &seed_wss,
        &joiner_signer,
        SeedRequest::Join(base_req.clone()),
        None,
        Duration::from_secs(3),
    )
    .await
    .expect_err("untrusted wss must fail");
    assert!(matches!(untrusted, JoinError::Transport(_)));

    // 4. Seed admitting a join over wss:// with custom CA promotes the exact
    //    same connection into LinkClass::Bulk for PeerId { node: 2, boot: None }
    //    and exchanges a >1 MiB chunked SnapshotPart!
    let joiner_signer_ok = joiner_signer.clone();
    let admit_req = SeedRequest::Join(base_req.clone());
    let admit_task = tokio::spawn(async move {
        dial_join(
            &seed_wss,
            &joiner_signer_ok,
            admit_req,
            Some(TEST_CA_PEM),
            Duration::from_secs(5),
        )
        .await
    });

    let (admit_link, proven_key, proven_req) =
        tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(ev) = seed.rx.control.recv().await {
                if let PeerEvent::Join { link, key, request } = ev {
                    return (link, key, request);
                }
            }
            panic!("control closed before PeerEvent::Join");
        })
        .await
        .expect("admit join event");
    assert_eq!(proven_key, joiner_signer.node_key());
    assert_eq!(proven_req, SeedRequest::Join(base_req));

    let genesis = Genesis {
        generation: GEN,
        voters: vec![ReplicaId(1)],
        leader_order: vec![ReplicaId(1)],
        max_entry_bytes: 523_264,
        max_message_bytes: 1_047_552,
    };
    seed.peers
        .answer_join(
            admit_link,
            JoinAnswer::Admitted {
                node: NodeId(2),
                replica: ReplicaId(2),
                genesis: genesis.clone(),
                through: Slot(10),
            },
        )
        .expect("answer admitted");

    // Seed sees PeerEvent::Up on Bulk with PeerId { node: 2, boot: None } and
    // the exact same link ID.
    let promoted_origin = wait_for_up(&mut seed.rx.bulk, NodeId(2), false).await;
    assert_eq!(promoted_origin.class, LinkClass::Bulk);
    assert_eq!(
        promoted_origin.peer,
        PeerId {
            node: NodeId(2),
            boot: None,
        }
    );
    assert_eq!(promoted_origin.link, admit_link);

    let outcome = admit_task.await.expect("join task").expect("join ok");
    let JoinOutcome::Admitted {
        node,
        replica,
        genesis: got_genesis,
        through,
        mut link,
    } = outcome
    else {
        panic!("expected Admitted");
    };
    assert_eq!(node, NodeId(2));
    assert_eq!(replica, ReplicaId(2));
    assert_eq!(got_genesis, genesis);
    assert_eq!(through, Slot(10));

    // Exchange SnapshotRead and a >1 MiB chunked SnapshotPart on the same link.
    let snap_read = PeerMessage::Registry(RegistryMessage::SnapshotRead {
        read: 7,
        through: None,
        at_least: Slot(10),
        offset: 0,
        max_bytes: 2 << 20,
    });
    link.send(snap_read.clone(), Duration::from_secs(3))
        .await
        .expect("joiner send SnapshotRead");
    let (msg_origin, got_snap_read) = wait_for_message(&mut seed.rx.bulk).await;
    assert_eq!(msg_origin, promoted_origin);
    assert_eq!(got_snap_read, snap_read);

    let chunked_part = PeerMessage::Registry(RegistryMessage::SnapshotPart {
        read: 7,
        through: Slot(10),
        total: (3 << 19) as u64,
        sha256: [0xaa; 32],
        offset: 0,
        bytes: Bytes::from(vec![0x7e; 3 << 19]),
    });
    seed.peers
        .reply(promoted_origin, chunked_part.clone())
        .expect("seed reply chunked SnapshotPart");
    let got_part = link
        .recv(Duration::from_secs(5))
        .await
        .expect("joiner recv chunked SnapshotPart");
    assert_eq!(got_part, chunked_part);

    // Sending a non-allowed_before_boot() message on the promoted pre-boot link
    // causes the seed to close it with ProtocolError.
    let disallowed = PeerMessage::Request(Request::Seal(Seal {
        member: Member {
            key: EpochKey {
                generation: GEN,
                shard: ShardId(1),
                epoch: Epoch::FIRST,
            },
            sequencer: Incarnation {
                generation: GEN,
                node: NodeId(1),
                boot_slot: Slot(1),
            },
            replica: Incarnation {
                generation: GEN,
                node: NodeId(2),
                boot_slot: Slot(1),
            },
        },
        required_slot: Slot(10),
    }));
    let _ = link.send(disallowed, Duration::from_secs(2)).await;
    let down_reason = wait_for_down(&mut seed.rx.bulk, promoted_origin.link).await;
    assert!(
        matches!(down_reason, DisconnectReason::ProtocolError(_)),
        "expected ProtocolError, got {down_reason:?}"
    );

    link.close().await;
    seed.stop().await;
    drop(tls_proxy);
}

#[tokio::test]
async fn token_create_api_proposes_hashed_command_and_enforces_admin_permission() {
    let backend = StubBackend::new(CLUSTER, GEN);
    let admin_seed = NKeySeed::generate_user();
    let user_seed = NKeySeed::generate_user();
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(
        user_seed.client_key(),
        Permissions::PUBLISH.union(Permissions::READ),
    );
    let mut initial_view = (*build_view(CLUSTER, GEN, Slot(10), BTreeMap::new())).clone();
    initial_view.time_ms = 100_000;
    backend.set_registry_view(Some(Arc::new(initial_view)));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let addr = handle.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    // 1. Non-admin key is refused with 403 permission_denied.
    let user_client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: user_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("user connect");
    let join_token = JoinToken {
        cluster: CLUSTER,
        token: TokenId([0x44; 16]),
        secret: [0x99; 32],
    };
    let req = TokenCreateRequest::from_join_token(&join_token, 3_700_000, 2, Roles::ALL);
    let denied = user_client
        .create_token(&req)
        .await
        .expect_err("non-admin must fail");
    assert!(matches!(denied, ClientError::Server(ref env) if env.error.code == 403));
    assert!(backend.recorded_admin_commands().is_empty());
    user_client.close().await;

    // 2. Admin key succeeds; backend receives Command::TokenCreate with exact
    //    canonical token_hash, expires_ms, and caller key.
    let admin_client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: admin_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(2),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("admin connect");
    let resp = admin_client
        .create_token(&req)
        .await
        .expect("admin token create");
    assert_eq!(resp.token_id, join_token.token.to_string());
    assert_eq!(resp.expires_ms, 3_700_000);
    assert_eq!(resp.uses, 2);
    assert_eq!(resp.roles, vec!["storage", "sequencer"]);

    let log = backend.recorded_admin_commands();
    assert_eq!(log.len(), 1);
    assert_eq!(log[0].0, admin_seed.client_key());
    assert_eq!(
        log[0].1,
        Command::TokenCreate {
            by: admin_seed.client_key(),
            token: join_token.token,
            secret_sha256: token_hash(&join_token),
            expires_ms: 3_700_000,
            uses: 2,
            roles: Roles::ALL,
        }
    );

    // 2b. Sending the exact same request a second time is idempotent and leaves
    //     one token with its original uses untouched.
    let resp_repeat = admin_client
        .create_token(&req)
        .await
        .expect("repeated identical token create");
    assert_eq!(resp_repeat, resp);
    let snap = backend.registry_view_snapshot().expect("view");
    assert_eq!(snap.tokens.len(), 1);
    let stored = snap.tokens.get(&join_token.token).expect("stored token");
    assert_eq!(stored.expires_ms, 3_700_000);
    assert_eq!(stored.uses_left, 2);

    // 3. Invalid request (expires_ms == 0) returns 400 without calling backend.
    let mut bad_req = req.clone();
    bad_req.expires_ms = 0;
    let bad = admin_client
        .create_token(&bad_req)
        .await
        .expect_err("zero expiry must fail");
    assert!(matches!(bad, ClientError::Server(ref env) if env.error.code == 400));

    // 3b. Request with an expiry in the past (or at registry time) is refused
    //     as non-retryable and creates no token.
    for past_expiry in [99_999u64, 100_000u64] {
        let past_token = JoinToken {
            cluster: CLUSTER,
            token: TokenId([past_expiry as u8; 16]),
            secret: [0xaa; 32],
        };
        let past_req =
            TokenCreateRequest::from_join_token(&past_token, past_expiry, 1, Roles::STORAGE);
        let refused = admin_client
            .create_token(&past_req)
            .await
            .expect_err("past expiry must be refused");
        assert!(
            matches!(
                refused,
                ClientError::Server(ref env)
                    if !env.error.retryable
                        && env.error.code == 409
                        && env.error.description.contains("expiry")
            ),
            "expected non-retryable expiry refusal, got {refused:?}"
        );
        let snap = backend.registry_view_snapshot().expect("view");
        assert!(
            !snap.tokens.contains_key(&past_token.token),
            "refused past-expiry request must create nothing"
        );
    }

    // 3c. Expiry beyond MAX_TOKEN_LIFE_MS (365 days) ahead of registry time is
    //     refused as 400 invalid_request naming the 365-day / MAX_TOKEN_LIFE_MS
    //     limit; the exact boundary succeeds.
    let max_life = autobus_core::registry::MAX_TOKEN_LIFE_MS;
    let over_token = JoinToken {
        cluster: CLUSTER,
        token: TokenId([0xab; 16]),
        secret: [0xbb; 32],
    };
    let over_req =
        TokenCreateRequest::from_join_token(&over_token, 100_000 + max_life + 1, 1, Roles::STORAGE);
    let over_err = admin_client
        .create_token(&over_req)
        .await
        .expect_err("over-max-life expiry must be refused");
    assert!(
        matches!(
            over_err,
            ClientError::Server(ref env)
                if env.error.code == 400
                    && env.error.reason == "invalid_request"
                    && !env.error.retryable
                    && env.error.description.contains("365 days")
                    && env.error.description.contains(&max_life.to_string())
        ),
        "expected 400 naming MAX_TOKEN_LIFE_MS, got {over_err:?}"
    );
    let boundary_token = JoinToken {
        cluster: CLUSTER,
        token: TokenId([0xac; 16]),
        secret: [0xbc; 32],
    };
    let boundary_req =
        TokenCreateRequest::from_join_token(&boundary_token, 100_000 + max_life, 1, Roles::STORAGE);
    admin_client
        .create_token(&boundary_req)
        .await
        .expect("exact MAX_TOKEN_LIFE_MS boundary succeeds");

    // 4. Backend NotReady -> retryable 503; registry NotPermitted -> 403.
    backend.script_admin(Err(AdminError::NotReady));
    let nr = admin_client
        .create_token(&req)
        .await
        .expect_err("not ready");
    assert!(
        matches!(nr, ClientError::Server(ref env) if env.error.code == 503 && env.error.retryable)
    );

    backend.script_admin(Ok(Err(Rejected::NotPermitted)));
    let np = admin_client.create_token(&req).await.expect_err("rejected");
    assert!(matches!(np, ClientError::Server(ref env) if env.error.code == 403));

    admin_client.close().await;
    handle.shutdown();
    server_task.await.expect("stopped");
}

#[tokio::test]
async fn version_9_peer_is_refused_by_version_10_node_for_links_and_joins() {
    assert_eq!((WIRE_VERSION_MIN, WIRE_VERSION_MAX), (10, 10));

    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind l1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind l2");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            url1.clone(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    nodes.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            url2.clone(),
            NodeState::Active,
            Some(Slot(6)),
        ),
    );
    let view = build_view(CLUSTER, GEN, Slot(10), nodes);

    // Node 1 uses the default wire version range (10..=10); Node 2 offers only 9..=9.
    let cfg1 = PeerConfig::new(
        s1,
        Arc::clone(&view),
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        },
    );
    assert_eq!((cfg1.min_version, cfg1.max_version), (10, 10));

    let mut cfg2 = PeerConfig::new(
        s2,
        Arc::clone(&view),
        PeerId {
            node: NodeId(2),
            boot: Some(Slot(6)),
        },
    );
    cfg2.min_version = 9;
    cfg2.max_version = 9;

    let mut node_v10 = spawn_peer_node(
        l1,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg1,
    )
    .await;
    let mut node_v9 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg2,
    )
    .await;

    // 1. Node offering only version 9 dialing version-10 node is refused with
    //    IncompatibleVersion { 10..=10 } and emits the operator-facing error.
    let v9_err = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = node_v9.rx.control.recv().await {
            match ev {
                PeerEvent::Up { .. } => panic!("incompatible version-9 peer must never reach Up"),
                PeerEvent::HandshakeFailed {
                    node: Some(n),
                    class: Some(LinkClass::Control),
                    dialed: true,
                    error,
                } => {
                    assert_eq!(n, NodeId(1));
                    return error;
                }
                _ => {}
            }
        }
        panic!("control receiver closed before HandshakeFailed");
    })
    .await
    .expect("timed out waiting for version-9 HandshakeFailed");
    assert_eq!(
        v9_err,
        HandshakeError::Rejected(HandshakeReject::IncompatibleVersion {
            local_min: 10,
            local_max: 10,
        })
    );
    assert_eq!(
        v9_err.to_string(),
        "peer rejected handshake: incompatible wire protocol version (supported 10..=10)"
    );
    assert_eq!(
        node_v9
            .peers
            .last_handshake_error(NodeId(1), LinkClass::Control),
        Some(v9_err)
    );

    // 2. Version-10 node dialing version-9 node is likewise refused with 9..=9.
    let v10_err = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = node_v10.rx.control.recv().await {
            match ev {
                PeerEvent::Up { .. } => {
                    panic!("incompatible version-10 peer must never reach Up")
                }
                PeerEvent::HandshakeFailed {
                    node: Some(n),
                    class: Some(LinkClass::Control),
                    dialed: true,
                    error,
                } => {
                    assert_eq!(n, NodeId(2));
                    return error;
                }
                _ => {}
            }
        }
        panic!("control receiver closed before HandshakeFailed");
    })
    .await
    .expect("timed out waiting for version-10 HandshakeFailed");
    assert_eq!(
        v10_err,
        HandshakeError::Rejected(HandshakeReject::IncompatibleVersion {
            local_min: 9,
            local_max: 9,
        })
    );
    assert_eq!(
        v10_err.to_string(),
        "peer rejected handshake: incompatible wire protocol version (supported 9..=9)"
    );

    // 3. A join offering only version 9 is refused by the version-10 seed with
    //    IncompatibleVersion { 10..=10 }.
    let peer_url1 = peer_endpoint_url(&url1).expect("peer url");
    let joiner = NodeSigner::generate();
    let (mut ws, _) = connect_async(&peer_url1).await.expect("connect join");
    let join_hello = JoinHello {
        min_version: 9,
        max_version: 9,
        key: joiner.node_key(),
        nonce: [0x55; 32],
        dialed_url: peer_url1,
    };
    ws.send(Message::Binary(Bytes::from(
        ConnectHello::Join(join_hello).to_bytes(),
    )))
    .await
    .expect("send join hello");
    let Message::Binary(reply) = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .expect("join reply timeout")
        .expect("ws stream")
        .expect("ws frame")
    else {
        panic!("expected binary JoinServerHello");
    };
    let join_reply = JoinServerHello::from_slice(&reply).expect("decode JoinServerHello");
    assert_eq!(
        join_reply,
        JoinServerHello::Reject(HandshakeReject::IncompatibleVersion {
            local_min: 10,
            local_max: 10,
        })
    );
    if let JoinServerHello::Reject(reject) = join_reply {
        assert_eq!(
            reject.to_string(),
            "incompatible wire protocol version (supported 10..=10)"
        );
    }

    node_v9.stop().await;
    node_v10.stop().await;
}

#[tokio::test]
async fn banned_incarnation_closes_live_links_refuses_both_directions_and_allows_next_boot() {
    use autobus_core::id::Incarnation;
    use autobus_nats::peer::proto::LOCAL_CAPABILITIES;

    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind 1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind 2");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr 1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr 2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();

    let mut nodes_initial = BTreeMap::new();
    nodes_initial.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            url1.clone(),
            NodeState::Active,
            Some(Slot(10)),
        ),
    );
    nodes_initial.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            url2.clone(),
            NodeState::Active,
            Some(Slot(12)),
        ),
    );
    let view_initial = build_view(CLUSTER, GEN, Slot(15), nodes_initial.clone());

    let limits = PeerLimits {
        reconnect_base: Duration::from_millis(20),
        reconnect_max: Duration::from_millis(50),
        ..Default::default()
    };

    let mut cfg1 = PeerConfig::new(
        s1.clone(),
        Arc::clone(&view_initial),
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(10)),
        },
    );
    cfg1.limits = limits.clone();
    let mut cfg2 = PeerConfig::new(
        s2.clone(),
        Arc::clone(&view_initial),
        PeerId {
            node: NodeId(2),
            boot: Some(Slot(12)),
        },
    );
    cfg2.limits = limits;

    let mut n1 = spawn_peer_node(
        l1,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg1,
    )
    .await;
    let mut n2 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg2,
    )
    .await;

    async fn wait_for_both_up(
        rx: &mut tokio::sync::mpsc::Receiver<PeerEvent>,
        peer_node: NodeId,
        expected_boot: Option<Slot>,
    ) -> (Origin, Origin) {
        let mut out_origin = None;
        let mut in_origin = None;
        tokio::time::timeout(Duration::from_secs(5), async {
            while out_origin.is_none() || in_origin.is_none() {
                let ev = rx.recv().await.expect("event channel open");
                if let PeerEvent::Up { origin } = ev
                    && origin.peer.node == peer_node
                    && origin.peer.boot == expected_boot
                {
                    if origin.dialed {
                        out_origin = Some(origin);
                    } else {
                        in_origin = Some(origin);
                    }
                }
            }
        })
        .await
        .expect("timed out waiting for both outbound and inbound Up");
        (out_origin.expect("out"), in_origin.expect("in"))
    }

    // 1. Establish live Control and Data links in both directions.
    let (n1_ctrl_out, n1_ctrl_in) =
        wait_for_both_up(&mut n1.rx.control, NodeId(2), Some(Slot(12))).await;
    let (n1_data_out, n1_data_in) =
        wait_for_both_up(&mut n1.rx.data, NodeId(2), Some(Slot(12))).await;

    // 2. Apply a registry update that bans node 2's boot slot 12 while keeping
    //    node 2 Active (only that incarnation is banned, not the node itself).
    let banned_inc = Incarnation {
        generation: GEN,
        node: NodeId(2),
        boot_slot: Slot(12),
    };
    let mut nodes_banned = nodes_initial;
    nodes_banned
        .get_mut(&NodeId(2))
        .expect("node 2")
        .banned
        .push(banned_inc);
    let view_banned = build_view(CLUSTER, GEN, Slot(20), nodes_banned.clone());
    n1.peers.update(
        Arc::clone(&view_banned),
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(10)),
        },
    );

    // All four live links on node 1 close with DisconnectReason::Banned.
    let mut expected_ctrl_down: std::collections::HashSet<u64> =
        [n1_ctrl_out.link, n1_ctrl_in.link].into_iter().collect();
    let mut saw_outbound_local_reject = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !expected_ctrl_down.is_empty() || !saw_outbound_local_reject {
            let ev = n1.rx.control.recv().await.expect("n1 control channel open");
            match ev {
                PeerEvent::Down { origin, reason } if expected_ctrl_down.remove(&origin.link) => {
                    assert_eq!(reason, DisconnectReason::Banned);
                }
                PeerEvent::Up { origin } if origin.peer.boot == Some(Slot(12)) => {
                    panic!("banned incarnation must never reach Up again: {origin:?}");
                }
                PeerEvent::HandshakeFailed {
                    node: Some(NodeId(2)),
                    class: Some(LinkClass::Control),
                    dialed: true,
                    error,
                } => {
                    assert_eq!(
                        error,
                        HandshakeError::LocalReject(HandshakeReject::BootBanned)
                    );
                    saw_outbound_local_reject = true;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("timed out waiting for control close and outbound reject of banned incarnation");

    let mut expected_data_down: std::collections::HashSet<u64> =
        [n1_data_out.link, n1_data_in.link].into_iter().collect();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !expected_data_down.is_empty() {
            let ev = n1.rx.data.recv().await.expect("n1 data channel open");
            match ev {
                PeerEvent::Down { origin, reason } if expected_data_down.remove(&origin.link) => {
                    assert_eq!(reason, DisconnectReason::Banned);
                }
                PeerEvent::Up { origin } if origin.peer.boot == Some(Slot(12)) => {
                    panic!("banned incarnation must never reach Data Up again: {origin:?}");
                }
                _ => {}
            }
        }
    })
    .await
    .expect("timed out waiting for data links to close with Banned");

    assert!(
        n1.peers.links_up().is_empty(),
        "node 1 must hold no active link to banned incarnation"
    );
    assert_eq!(
        n1.peers.last_handshake_error(NodeId(2), LinkClass::Control),
        Some(HandshakeError::LocalReject(HandshakeReject::BootBanned))
    );

    // 3. Inbound handshake from the banned boot slot 12 is refused directly
    //    with HandshakeReject::BootBanned.
    let peer_url1 = peer_endpoint_url(&url1).expect("peer url1");
    let (mut ws, _) = connect_async(&peer_url1).await.expect("connect n1");
    let banned_hello = ClientHello {
        min_version: WIRE_VERSION_MIN,
        max_version: WIRE_VERSION_MAX,
        capabilities: LOCAL_CAPABILITIES,
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        node: NodeId(2),
        boot_slot: Some(Slot(12)),
        nonce: [0x33; 32],
        dialed_url: peer_url1.clone(),
        class: LinkClass::Control,
        registry_slot: Slot(20),
    };
    ws.send(Message::Binary(Bytes::from(
        ConnectHello::Link(banned_hello).to_bytes(),
    )))
    .await
    .expect("send banned hello");
    let Message::Binary(reply) = tokio::time::timeout(Duration::from_secs(5), ws.next())
        .await
        .expect("inbound reject timeout")
        .expect("ws stream")
        .expect("ws frame")
    else {
        panic!("expected binary ServerHandshakeMsg");
    };
    assert_eq!(
        ServerHandshakeMsg::from_slice(&reply).expect("decode ServerHandshakeMsg"),
        ServerHandshakeMsg::Reject(HandshakeReject::BootBanned)
    );
    let _ = ws.close(None).await;

    // 4. Node 2's outbound dialer (still presenting banned boot 12) observes
    //    HandshakeError::Rejected(HandshakeReject::BootBanned) from node 1.
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = n2.rx.control.recv().await {
            if let PeerEvent::HandshakeFailed {
                node: Some(n),
                class: Some(LinkClass::Control),
                dialed: true,
                error: HandshakeError::Rejected(HandshakeReject::BootBanned),
            } = ev
                && n == NodeId(1)
            {
                return;
            }
        }
        panic!("n2 control channel closed before remote BootBanned rejection");
    })
    .await
    .expect("timed out waiting for n2 to observe inbound rejection from n1");

    // 5. A later non-banned boot (slot 30) of node 2 is allowed in both
    //    directions while the old banned boot (slot 12) stays rejected with
    //    BootBanned (not merely StaleBoot).
    let mut nodes_restarted = nodes_banned;
    nodes_restarted.get_mut(&NodeId(2)).expect("node 2").boot = Some(Slot(30));
    let view_restarted = build_view(CLUSTER, GEN, Slot(30), nodes_restarted);
    n1.peers.update(
        Arc::clone(&view_restarted),
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(10)),
        },
    );
    n2.peers.update(
        Arc::clone(&view_restarted),
        PeerId {
            node: NodeId(2),
            boot: Some(Slot(30)),
        },
    );

    let (new_ctrl_out, new_ctrl_in) =
        wait_for_both_up(&mut n1.rx.control, NodeId(2), Some(Slot(30))).await;
    let (new_data_out, new_data_in) =
        wait_for_both_up(&mut n1.rx.data, NodeId(2), Some(Slot(30))).await;
    assert_eq!(new_ctrl_out.peer.boot, Some(Slot(30)));
    assert_eq!(new_ctrl_in.peer.boot, Some(Slot(30)));
    assert_eq!(new_data_out.peer.boot, Some(Slot(30)));
    assert_eq!(new_data_in.peer.boot, Some(Slot(30)));

    // Even after boot 30 is active, presenting banned boot 12 still gets
    // HandshakeReject::BootBanned.
    let (mut ws2, _) = connect_async(&peer_url1).await.expect("connect n1 again");
    let old_banned_hello = ClientHello {
        min_version: WIRE_VERSION_MIN,
        max_version: WIRE_VERSION_MAX,
        capabilities: LOCAL_CAPABILITIES,
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        node: NodeId(2),
        boot_slot: Some(Slot(12)),
        nonce: [0x44; 32],
        dialed_url: peer_url1,
        class: LinkClass::Control,
        registry_slot: Slot(30),
    };
    ws2.send(Message::Binary(Bytes::from(
        ConnectHello::Link(old_banned_hello).to_bytes(),
    )))
    .await
    .expect("send old banned hello");
    let Message::Binary(reply2) = tokio::time::timeout(Duration::from_secs(5), ws2.next())
        .await
        .expect("old banned reject timeout")
        .expect("ws2 stream")
        .expect("ws2 frame")
    else {
        panic!("expected binary ServerHandshakeMsg");
    };
    assert_eq!(
        ServerHandshakeMsg::from_slice(&reply2).expect("decode ServerHandshakeMsg"),
        ServerHandshakeMsg::Reject(HandshakeReject::BootBanned)
    );
    let _ = ws2.close(None).await;

    n1.stop().await;
    n2.stop().await;
}

#[tokio::test]
async fn ask_commit_and_commits_travel_on_data_link_and_are_refused_before_boot() {
    use autobus_core::peer::{AskCommit, Commits};
    use autobus_core::registry::CommitReport;
    use autobus_nats::peer::proto::LOCAL_CAPABILITIES;

    let key = EpochKey {
        generation: GEN,
        shard: ShardId(3),
        epoch: Epoch::FIRST,
    };
    let seq_inc = Incarnation {
        generation: GEN,
        node: NodeId(2),
        boot_slot: Slot(6),
    };
    let ask_1 = PeerMessage::AskCommit(AskCommit { id: 11, key });
    let ask_2 = PeerMessage::AskCommit(AskCommit { id: 22, key });
    let commits_some = PeerMessage::Commits(Commits {
        id: 11,
        report: Some(CommitReport {
            key,
            sequencer: seq_inc,
            committed: Offset::new(42).expect("offset"),
        }),
    });
    let commits_none = PeerMessage::Commits(Commits {
        id: 22,
        report: None,
    });

    assert!(!ask_1.allowed_before_boot());
    assert!(!commits_some.allowed_before_boot());
    assert!(!commits_none.allowed_before_boot());

    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind l1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind l2");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();

    // Node 1 is booted (Slot(5)); Node 2 starts pre-boot (boot: None).
    let mut nodes_pre = BTreeMap::new();
    nodes_pre.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            url1.clone(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    nodes_pre.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2.clone(), NodeState::Active, None),
    );
    let view_pre = build_view(CLUSTER, GEN, Slot(5), nodes_pre.clone());

    let limits = PeerLimits {
        reconnect_base: Duration::from_millis(20),
        reconnect_max: Duration::from_millis(50),
        ..Default::default()
    };

    let mut cfg1 = PeerConfig::new(
        s1,
        Arc::clone(&view_pre),
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        },
    );
    cfg1.limits = limits.clone();
    let mut cfg2 = PeerConfig::new(
        s2,
        Arc::clone(&view_pre),
        PeerId {
            node: NodeId(2),
            boot: None,
        },
    );
    cfg2.limits = limits;

    let mut n1 = spawn_peer_node(
        l1,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg1,
    )
    .await;
    let mut n2 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg2,
    )
    .await;

    async fn wait_for_both_up(
        rx: &mut tokio::sync::mpsc::Receiver<PeerEvent>,
        peer_node: NodeId,
        expected_boot: Option<Slot>,
    ) -> (Origin, Origin) {
        let mut out_origin = None;
        let mut in_origin = None;
        tokio::time::timeout(Duration::from_secs(5), async {
            while out_origin.is_none() || in_origin.is_none() {
                let ev = rx.recv().await.expect("event channel open");
                if let PeerEvent::Up { origin } = ev
                    && origin.peer.node == peer_node
                    && origin.peer.boot == expected_boot
                {
                    if origin.dialed {
                        out_origin = Some(origin);
                    } else {
                        in_origin = Some(origin);
                    }
                }
            }
        })
        .await
        .expect("timed out waiting for outbound and inbound Up");
        (out_origin.expect("out"), in_origin.expect("in"))
    }

    // 1. Before node 2 has a boot applied, a Data handshake is refused outright
    //    with ClassNotAllowedBeforeBoot, and neither node opens a Data link.
    let peer_url1 = peer_endpoint_url(&url1).expect("peer url1");
    let (mut ws_data, _) = connect_async(&peer_url1).await.expect("connect data");
    let pre_data_hello = ClientHello {
        min_version: WIRE_VERSION_MIN,
        max_version: WIRE_VERSION_MAX,
        capabilities: LOCAL_CAPABILITIES,
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        node: NodeId(2),
        boot_slot: None,
        nonce: [0x66; 32],
        dialed_url: peer_url1,
        class: LinkClass::Data,
        registry_slot: Slot(5),
    };
    ws_data
        .send(Message::Binary(Bytes::from(
            ConnectHello::Link(pre_data_hello).to_bytes(),
        )))
        .await
        .expect("send pre-boot data hello");
    let Message::Binary(data_reply) = tokio::time::timeout(Duration::from_secs(5), ws_data.next())
        .await
        .expect("data reject timeout")
        .expect("ws stream")
        .expect("ws frame")
    else {
        panic!("expected binary ServerHandshakeMsg");
    };
    assert_eq!(
        ServerHandshakeMsg::from_slice(&data_reply).expect("decode ServerHandshakeMsg"),
        ServerHandshakeMsg::Reject(HandshakeReject::ClassNotAllowedBeforeBoot)
    );
    let _ = ws_data.close(None).await;

    // 2. Over admitted pre-boot links (Control and Bulk), sending either
    //    AskCommit or Commits from pre-boot node 2 closes the link with
    //    ProtocolError and never delivers the message.
    let (n1_ctrl_out, n1_ctrl_in) = wait_for_both_up(&mut n1.rx.control, NodeId(2), None).await;
    let (_n2_ctrl_out, n2_ctrl_in) =
        wait_for_both_up(&mut n2.rx.control, NodeId(1), Some(Slot(5))).await;
    let (_n1_bulk_out, n1_bulk_in) = wait_for_both_up(&mut n1.rx.bulk, NodeId(2), None).await;
    let (_n2_bulk_out, _n2_bulk_in) =
        wait_for_both_up(&mut n2.rx.bulk, NodeId(1), Some(Slot(5))).await;
    assert!(
        n1.rx.data.try_recv().is_err() && n2.rx.data.try_recv().is_err(),
        "no Data link may open before both nodes are booted"
    );

    n2.peers
        .try_send(NodeId(1), LinkClass::Control, ask_1.clone())
        .expect("send AskCommit on pre-boot control");
    n2.peers
        .reply(n2_ctrl_in, commits_none.clone())
        .expect("reply Commits(None) on pre-boot control");
    n2.peers
        .try_send(NodeId(1), LinkClass::Bulk, commits_some.clone())
        .expect("send Commits(Some) on pre-boot bulk");

    let mut ctrl_in_down = None;
    let mut ctrl_out_down = None;
    tokio::time::timeout(Duration::from_secs(5), async {
        while ctrl_in_down.is_none() || ctrl_out_down.is_none() {
            let ev = n1.rx.control.recv().await.expect("n1 control open");
            match ev {
                PeerEvent::Message {
                    origin, message, ..
                } if origin.link == n1_ctrl_in.link || origin.link == n1_ctrl_out.link => {
                    panic!(
                        "disallowed pre-boot message {message:?} delivered on control {origin:?}"
                    );
                }
                PeerEvent::Down { origin, reason } if origin.link == n1_ctrl_in.link => {
                    ctrl_in_down = Some(reason);
                }
                PeerEvent::Down { origin, reason } if origin.link == n1_ctrl_out.link => {
                    ctrl_out_down = Some(reason);
                }
                _ => {}
            }
        }
    })
    .await
    .expect("timed out waiting for pre-boot control disconnects");
    assert!(matches!(
        ctrl_in_down,
        Some(DisconnectReason::ProtocolError(_))
    ));
    assert!(matches!(
        ctrl_out_down,
        Some(DisconnectReason::ProtocolError(_))
    ));

    let bulk_in_down = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = n1.rx.bulk.recv().await {
            match ev {
                PeerEvent::Message {
                    origin, message, ..
                } if origin.link == n1_bulk_in.link => {
                    panic!("disallowed pre-boot message {message:?} delivered on bulk {origin:?}");
                }
                PeerEvent::Down { origin, reason } if origin.link == n1_bulk_in.link => {
                    return reason;
                }
                _ => {}
            }
        }
        panic!("n1 bulk channel closed before pre-boot disconnect");
    })
    .await
    .expect("timed out waiting for pre-boot bulk disconnect");
    assert!(matches!(bulk_in_down, DisconnectReason::ProtocolError(_)));

    // 3. Apply node 2's boot (Slot(6)) and verify AskCommit and Commits cross
    //    the real Data link in both directions, carrying both Some and None.
    let mut nodes_booted = nodes_pre;
    nodes_booted.get_mut(&NodeId(2)).expect("n2").boot = Some(Slot(6));
    let view_booted = build_view(CLUSTER, GEN, Slot(6), nodes_booted);
    n2.peers.update(
        Arc::clone(&view_booted),
        PeerId {
            node: NodeId(2),
            boot: Some(Slot(6)),
        },
    );
    n1.peers.update(
        view_booted,
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        },
    );

    let (n1_data_out, n1_data_in) =
        wait_for_both_up(&mut n1.rx.data, NodeId(2), Some(Slot(6))).await;
    let (n2_data_out, n2_data_in) =
        wait_for_both_up(&mut n2.rx.data, NodeId(1), Some(Slot(5))).await;

    // Direction 1: node 1 -> node 2 AskCommit, node 2 -> node 1 Commits(Some).
    let sent_12 = n1
        .peers
        .try_send(NodeId(2), LinkClass::Data, ask_1.clone())
        .expect("send AskCommit 1->2");
    assert_eq!(sent_12, n1_data_out);
    let (got_in_12, got_ask_1) = wait_for_message(&mut n2.rx.data).await;
    assert_eq!(got_in_12, n2_data_in);
    assert!(!got_in_12.dialed);
    assert_eq!(got_in_12.class, LinkClass::Data);
    assert_eq!(got_ask_1, ask_1);

    n2.peers
        .reply(got_in_12, commits_some.clone())
        .expect("reply Commits(Some) 2->1");
    let (got_reply_12, got_commits_1) = wait_for_message(&mut n1.rx.data).await;
    assert_eq!(got_reply_12, n1_data_out);
    assert!(got_reply_12.dialed);
    assert_eq!(got_reply_12.class, LinkClass::Data);
    assert_eq!(got_commits_1, commits_some);

    // Direction 2: node 2 -> node 1 AskCommit, node 1 -> node 2 Commits(None).
    let sent_21 = n2
        .peers
        .try_send(NodeId(1), LinkClass::Data, ask_2.clone())
        .expect("send AskCommit 2->1");
    assert_eq!(sent_21, n2_data_out);
    let (got_in_21, got_ask_2) = wait_for_message(&mut n1.rx.data).await;
    assert_eq!(got_in_21, n1_data_in);
    assert!(!got_in_21.dialed);
    assert_eq!(got_in_21.class, LinkClass::Data);
    assert_eq!(got_ask_2, ask_2);

    n1.peers
        .reply(got_in_21, commits_none.clone())
        .expect("reply Commits(None) 1->2");
    let (got_reply_21, got_commits_2) = wait_for_message(&mut n2.rx.data).await;
    assert_eq!(got_reply_21, n2_data_out);
    assert!(got_reply_21.dialed);
    assert_eq!(got_reply_21.class, LinkClass::Data);
    assert_eq!(got_commits_2, commits_none);

    n1.stop().await;
    n2.stop().await;
}

#[tokio::test]
async fn blocked_and_unblocked_node_reconnects_both_directions_and_inflight_requests_fail() {
    use std::collections::{HashMap, HashSet};

    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind 1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind 2");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr 1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr 2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(10)),
    };
    let local2 = PeerId {
        node: NodeId(2),
        boot: Some(Slot(12)),
    };

    let mut nodes_active = BTreeMap::new();
    nodes_active.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(10))),
    );
    nodes_active.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2, NodeState::Active, Some(Slot(12))),
    );
    let view_initial = build_view(CLUSTER, GEN, Slot(15), nodes_active.clone());

    let limits = PeerLimits {
        reconnect_base: Duration::from_millis(20),
        reconnect_max: Duration::from_millis(60),
        ..Default::default()
    };
    let mut cfg1 = PeerConfig::new(s1, Arc::clone(&view_initial), local1);
    cfg1.limits = limits.clone();
    let mut cfg2 = PeerConfig::new(s2, Arc::clone(&view_initial), local2);
    cfg2.limits = limits;

    let mut n1 = spawn_peer_node(
        l1,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg1,
    )
    .await;
    let mut n2 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg2,
    )
    .await;

    async fn wait_for_both_up(
        rx: &mut tokio::sync::mpsc::Receiver<PeerEvent>,
        peer: PeerId,
    ) -> (Origin, Origin) {
        let mut out_origin = None;
        let mut in_origin = None;
        tokio::time::timeout(Duration::from_secs(5), async {
            while out_origin.is_none() || in_origin.is_none() {
                let ev = rx.recv().await.expect("event channel open");
                if let PeerEvent::Up { origin } = ev
                    && origin.peer == peer
                {
                    if origin.dialed {
                        out_origin = Some(origin);
                    } else {
                        in_origin = Some(origin);
                    }
                }
            }
        })
        .await
        .expect("timed out waiting for outbound and inbound Up");
        (out_origin.expect("out"), in_origin.expect("in"))
    }

    async fn wait_for_links_down(
        rx: &mut tokio::sync::mpsc::Receiver<PeerEvent>,
        out_link: u64,
        in_link: u64,
    ) -> (DisconnectReason, DisconnectReason) {
        let mut reasons: HashMap<u64, DisconnectReason> = HashMap::new();
        tokio::time::timeout(Duration::from_secs(5), async {
            while reasons.len() < 2 {
                let ev = rx.recv().await.expect("event channel open");
                match ev {
                    PeerEvent::Message { origin, .. } if origin.link == out_link => {
                        panic!("unexpected reply on blocked in-flight link {out_link}");
                    }
                    PeerEvent::Down { origin, reason }
                        if origin.link == out_link || origin.link == in_link =>
                    {
                        reasons.insert(origin.link, reason);
                    }
                    _ => {}
                }
            }
        })
        .await
        .expect("in-flight links hung instead of closing with an error");
        (
            reasons.remove(&out_link).expect("out down"),
            reasons.remove(&in_link).expect("in down"),
        )
    }

    // 1. Wait for Control, Data, and Bulk links in BOTH directions on BOTH nodes.
    let (n1_ctrl_out, n1_ctrl_in) = wait_for_both_up(&mut n1.rx.control, local2).await;
    let (n1_data_out, n1_data_in) = wait_for_both_up(&mut n1.rx.data, local2).await;
    let (n1_bulk_out, n1_bulk_in) = wait_for_both_up(&mut n1.rx.bulk, local2).await;
    let (n2_ctrl_out, n2_ctrl_in) = wait_for_both_up(&mut n2.rx.control, local1).await;
    let (n2_data_out, n2_data_in) = wait_for_both_up(&mut n2.rx.data, local1).await;
    let (n2_bulk_out, n2_bulk_in) = wait_for_both_up(&mut n2.rx.bulk, local1).await;

    // 2. Start in-flight requests in BOTH directions on Control, Data, and Bulk
    //    (each request is delivered to the peer and held without replying yet,
    //    simulating in-flight RPCs underway when the block arrives).
    let req_ctrl_12 = PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from_static(b"c12")));
    let req_ctrl_21 = PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from_static(b"c21")));
    let req_data_12 = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 101 });
    let req_data_21 = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 202 });
    let req_bulk_12 = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 303 });
    let req_bulk_21 = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 404 });

    assert_eq!(
        n1.peers
            .try_send(NodeId(2), LinkClass::Control, req_ctrl_12.clone()),
        Ok(n1_ctrl_out)
    );
    assert_eq!(
        n2.peers
            .try_send(NodeId(1), LinkClass::Control, req_ctrl_21.clone()),
        Ok(n2_ctrl_out)
    );
    assert_eq!(
        n1.peers
            .try_send(NodeId(2), LinkClass::Data, req_data_12.clone()),
        Ok(n1_data_out)
    );
    assert_eq!(
        n2.peers
            .try_send(NodeId(1), LinkClass::Data, req_data_21.clone()),
        Ok(n2_data_out)
    );
    assert_eq!(
        n1.peers
            .try_send(NodeId(2), LinkClass::Bulk, req_bulk_12.clone()),
        Ok(n1_bulk_out)
    );
    assert_eq!(
        n2.peers
            .try_send(NodeId(1), LinkClass::Bulk, req_bulk_21.clone()),
        Ok(n2_bulk_out)
    );

    let (got_n2_ctrl_in, m) = wait_for_message(&mut n2.rx.control).await;
    assert_eq!((got_n2_ctrl_in, m), (n2_ctrl_in, req_ctrl_12));
    let (got_n1_ctrl_in, m) = wait_for_message(&mut n1.rx.control).await;
    assert_eq!((got_n1_ctrl_in, m), (n1_ctrl_in, req_ctrl_21));
    let (got_n2_data_in, m) = wait_for_message(&mut n2.rx.data).await;
    assert_eq!((got_n2_data_in, m), (n2_data_in, req_data_12));
    let (got_n1_data_in, m) = wait_for_message(&mut n1.rx.data).await;
    assert_eq!((got_n1_data_in, m), (n1_data_in, req_data_21));
    let (got_n2_bulk_in, m) = wait_for_message(&mut n2.rx.bulk).await;
    assert_eq!((got_n2_bulk_in, m), (n2_bulk_in, req_bulk_12));
    let (got_n1_bulk_in, m) = wait_for_message(&mut n1.rx.bulk).await;
    assert_eq!((got_n1_bulk_in, m), (n1_bulk_in, req_bulk_21));

    // Also queue a large chunked Bulk payload right before blocking so we check
    // link close completes promptly and nothing leaks onto reconnected links.
    let stale_bulk = PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from(vec![
        0x5a;
        128 * 1024
    ])));
    let _ = n1.peers.try_send(NodeId(2), LinkClass::Bulk, stale_bulk);

    // 3. Block node 2 on node 1. Every in-flight request link on BOTH nodes
    //    across Control, Data, and Bulk must close promptly with an error
    //    instead of hanging, and replies on old Origins must fail.
    let mut nodes_blocked = nodes_active.clone();
    nodes_blocked.get_mut(&NodeId(2)).expect("n2").state = NodeState::Blocked;
    nodes_blocked.get_mut(&NodeId(2)).expect("n2").changed = Slot(20);
    let view_blocked = build_view(CLUSTER, GEN, Slot(20), nodes_blocked);
    n1.peers.update(Arc::clone(&view_blocked), local1);

    assert_eq!(
        wait_for_links_down(&mut n1.rx.control, n1_ctrl_out.link, n1_ctrl_in.link).await,
        (DisconnectReason::Blocked, DisconnectReason::Blocked)
    );
    assert_eq!(
        wait_for_links_down(&mut n1.rx.data, n1_data_out.link, n1_data_in.link).await,
        (DisconnectReason::Blocked, DisconnectReason::Blocked)
    );
    assert_eq!(
        wait_for_links_down(&mut n1.rx.bulk, n1_bulk_out.link, n1_bulk_in.link).await,
        (DisconnectReason::Blocked, DisconnectReason::Blocked)
    );

    let (n2_ctrl_out_err, n2_ctrl_in_err) =
        wait_for_links_down(&mut n2.rx.control, n2_ctrl_out.link, n2_ctrl_in.link).await;
    let (n2_data_out_err, n2_data_in_err) =
        wait_for_links_down(&mut n2.rx.data, n2_data_out.link, n2_data_in.link).await;
    let (n2_bulk_out_err, n2_bulk_in_err) =
        wait_for_links_down(&mut n2.rx.bulk, n2_bulk_out.link, n2_bulk_in.link).await;
    for reason in [
        n2_ctrl_out_err,
        n2_ctrl_in_err,
        n2_data_out_err,
        n2_data_in_err,
        n2_bulk_out_err,
        n2_bulk_in_err,
    ] {
        assert!(
            matches!(
                reason,
                DisconnectReason::PeerClosed | DisconnectReason::IoError(_)
            ),
            "unexpected node 2 disconnect reason: {reason:?}"
        );
    }

    let dummy_reply = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 999 });
    for old_origin in [n1_ctrl_in, n1_data_in, n1_bulk_in] {
        assert_eq!(
            n1.peers.reply(old_origin, dummy_reply.clone()),
            Err(PeerSendError::Disconnected)
        );
    }
    for old_origin in [n2_ctrl_in, n2_data_in, n2_bulk_in] {
        assert_eq!(
            n2.peers.reply(old_origin, dummy_reply.clone()),
            Err(PeerSendError::Disconnected)
        );
    }
    for class in [LinkClass::Control, LinkClass::Data, LinkClass::Bulk] {
        assert_eq!(
            n1.peers.try_send(NodeId(2), class, dummy_reply.clone()),
            Err(PeerSendError::Disconnected)
        );
    }
    assert!(
        n1.peers.links_up().is_empty(),
        "node 1 must hold no active link while node 2 is blocked"
    );

    // Wait for node 2's redial to observe RemoteReject(NodeBlocked) from node 1
    // (never NodeRemoved) and check its operator-facing message text.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ev = n2.rx.control.recv().await.expect("n2 control open");
            if let PeerEvent::HandshakeFailed {
                node: Some(NodeId(1)),
                dialed: true,
                error,
                ..
            } = ev
            {
                assert!(
                    !matches!(
                        error,
                        HandshakeError::Rejected(HandshakeReject::NodeRemoved { .. })
                    ),
                    "blocked node must never be told it was removed: {error:?}"
                );
                if error == HandshakeError::Rejected(HandshakeReject::NodeBlocked) {
                    assert!(
                        error.to_string().contains("an operator blocked this node"),
                        "error={error}"
                    );
                    return;
                }
            }
        }
    })
    .await
    .expect("timed out waiting for node 2 redial refusal while blocked");

    // Simulate node 2 also having applied its own block view before losing links;
    // unblocking on node 1 must still reconnect both directions without restart.
    n2.peers.update(view_blocked, local2);

    // 4. Unblock node 2 on node 1 WITHOUT restarting either node (and before
    //    node 2 even learns the unblock view). Both directions across Control,
    //    Data, and Bulk must come back Up with fresh link IDs.
    let mut nodes_unblocked = nodes_active;
    nodes_unblocked.get_mut(&NodeId(2)).expect("n2").changed = Slot(25);
    let view_unblocked = build_view(CLUSTER, GEN, Slot(25), nodes_unblocked);
    n1.peers.update(Arc::clone(&view_unblocked), local1);

    let (n1_ctrl_out2, n1_ctrl_in2) = wait_for_both_up(&mut n1.rx.control, local2).await;
    let (n1_data_out2, n1_data_in2) = wait_for_both_up(&mut n1.rx.data, local2).await;
    let (n1_bulk_out2, n1_bulk_in2) = wait_for_both_up(&mut n1.rx.bulk, local2).await;
    let (n2_ctrl_out2, n2_ctrl_in2) = wait_for_both_up(&mut n2.rx.control, local1).await;
    let (n2_data_out2, n2_data_in2) = wait_for_both_up(&mut n2.rx.data, local1).await;
    let (n2_bulk_out2, n2_bulk_in2) = wait_for_both_up(&mut n2.rx.bulk, local1).await;

    assert_ne!(n1_ctrl_out2.link, n1_ctrl_out.link);
    assert_ne!(n1_ctrl_in2.link, n1_ctrl_in.link);
    assert_ne!(n1_data_out2.link, n1_data_out.link);
    assert_ne!(n1_data_in2.link, n1_data_in.link);
    assert_ne!(n1_bulk_out2.link, n1_bulk_out.link);
    assert_ne!(n1_bulk_in2.link, n1_bulk_in.link);

    let expected_n1: HashSet<(PeerId, LinkClass, bool)> = [
        (local2, LinkClass::Control, true),
        (local2, LinkClass::Control, false),
        (local2, LinkClass::Data, true),
        (local2, LinkClass::Data, false),
        (local2, LinkClass::Bulk, true),
        (local2, LinkClass::Bulk, false),
    ]
    .into_iter()
    .collect();
    let got_n1: HashSet<_> = n1.peers.links_up().into_iter().collect();
    assert_eq!(got_n1, expected_n1);

    let expected_n2: HashSet<(PeerId, LinkClass, bool)> = [
        (local1, LinkClass::Control, true),
        (local1, LinkClass::Control, false),
        (local1, LinkClass::Data, true),
        (local1, LinkClass::Data, false),
        (local1, LinkClass::Bulk, true),
        (local1, LinkClass::Bulk, false),
    ]
    .into_iter()
    .collect();
    let got_n2: HashSet<_> = n2.peers.links_up().into_iter().collect();
    assert_eq!(got_n2, expected_n2);

    // Pre-block Origins must still be rejected even after fresh links are Up.
    assert_eq!(
        n1.peers.reply(n1_ctrl_in, dummy_reply.clone()),
        Err(PeerSendError::Disconnected)
    );
    assert_eq!(
        n2.peers.reply(n2_ctrl_in, dummy_reply.clone()),
        Err(PeerSendError::Disconnected)
    );

    // Deliver the unblock view to node 2 as well, then prove fresh request/reply
    // exchanges work cleanly in BOTH directions on Control, Data, and Bulk
    // (with no stale pre-block message replayed).
    n2.peers.update(view_unblocked, local2);

    let after_12 = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 1201 });
    let reply_21 = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 1202 });
    let after_21 = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 2101 });
    let reply_12 = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 2102 });

    for (class, n1_out, n2_in, n2_out, n1_in) in [
        (
            LinkClass::Control,
            n1_ctrl_out2,
            n2_ctrl_in2,
            n2_ctrl_out2,
            n1_ctrl_in2,
        ),
        (
            LinkClass::Data,
            n1_data_out2,
            n2_data_in2,
            n2_data_out2,
            n1_data_in2,
        ),
        (
            LinkClass::Bulk,
            n1_bulk_out2,
            n2_bulk_in2,
            n2_bulk_out2,
            n1_bulk_in2,
        ),
    ] {
        let (rx1, rx2) = match class {
            LinkClass::Control => (&mut n1.rx.control, &mut n2.rx.control),
            LinkClass::Data => (&mut n1.rx.data, &mut n2.rx.data),
            LinkClass::Bulk => (&mut n1.rx.bulk, &mut n2.rx.bulk),
        };
        assert_eq!(
            n1.peers.try_send(NodeId(2), class, after_12.clone()),
            Ok(n1_out)
        );
        let (got_in, msg) = wait_for_message(rx2).await;
        assert_eq!((got_in, msg), (n2_in, after_12.clone()));
        n2.peers
            .reply(got_in, reply_21.clone())
            .expect("reply 2->1 after unblock");
        let (got_rep, msg) = wait_for_message(rx1).await;
        assert_eq!((got_rep, msg), (n1_out, reply_21.clone()));

        assert_eq!(
            n2.peers.try_send(NodeId(1), class, after_21.clone()),
            Ok(n2_out)
        );
        let (got_in, msg) = wait_for_message(rx1).await;
        assert_eq!((got_in, msg), (n1_in, after_21.clone()));
        n1.peers
            .reply(got_in, reply_12.clone())
            .expect("reply 1->2 after unblock");
        let (got_rep, msg) = wait_for_message(rx2).await;
        assert_eq!((got_rep, msg), (n2_out, reply_12.clone()));
    }

    n1.stop().await;
    n2.stop().await;
}

#[tokio::test]
async fn removed_node_receives_signed_refusal_and_rejects_forged_wrong_node_and_replayed_refusals()
{
    // Part A: real acceptor (node 1) marks node 2 Removed at slot 412 while
    // node 2 still believes both nodes are Active. Node 2 must observe the
    // verified NodeRemoved event carrying Slot(412).
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind l1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind l2");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let s3 = NodeSigner::generate();

    let mut nodes_active = BTreeMap::new();
    nodes_active.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            url1.clone(),
            NodeState::Active,
            Some(Slot(10)),
        ),
    );
    nodes_active.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            url2.clone(),
            NodeState::Active,
            Some(Slot(11)),
        ),
    );
    let mut nodes_removed = nodes_active.clone();
    {
        let n2 = nodes_removed.get_mut(&NodeId(2)).expect("n2");
        n2.state = NodeState::Removed;
        n2.changed = Slot(412);
    }

    let view_n1 = build_view(CLUSTER, GEN, Slot(412), nodes_removed);
    let view_n2 = build_view(CLUSTER, GEN, Slot(20), nodes_active);

    let local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(10)),
    };
    let local2 = PeerId {
        node: NodeId(2),
        boot: Some(Slot(11)),
    };

    let mut cfg1 = PeerConfig::new(s1.clone(), view_n1, local1);
    cfg1.limits.reconnect_base = Duration::from_millis(10);
    cfg1.limits.reconnect_max = Duration::from_millis(30);
    let mut cfg2 = PeerConfig::new(s2.clone(), view_n2, local2);
    cfg2.limits.reconnect_base = Duration::from_millis(10);
    cfg2.limits.reconnect_max = Duration::from_millis(30);

    let n1 = spawn_peer_node(
        l1,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg1,
    )
    .await;
    let mut n2 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg2,
    )
    .await;

    let removed_err = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = n2.rx.control.recv().await {
            if let PeerEvent::HandshakeFailed {
                node: Some(NodeId(1)),
                dialed: true,
                error: err @ HandshakeError::Rejected(HandshakeReject::NodeRemoved { .. }),
                ..
            } = ev
            {
                return err;
            }
        }
        panic!("n2 control channel closed before verified NodeRemoved event");
    })
    .await
    .expect("timed out waiting for verified NodeRemoved event");

    match &removed_err {
        HandshakeError::Rejected(HandshakeReject::NodeRemoved { slot, .. }) => {
            assert_eq!(*slot, Slot(412));
        }
        other => panic!("unexpected error: {other:?}"),
    }
    assert!(
        removed_err
            .to_string()
            .contains("an operator removed this node from the cluster"),
        "display={removed_err}"
    );
    assert!(
        removed_err.to_string().contains("412"),
        "display={removed_err}"
    );

    n1.stop().await;
    n2.stop().await;

    // Part B: scripted listener at node 1's URL serves (1) a corrupted
    // signature, (2) a signature made by another cluster member (node 3),
    // (3) a replayed valid signature from attempt 1 (wrong dialer_nonce), and
    // finally (4) a fresh valid signature by node 1. None of (1)-(3) may emit
    // Rejected(NodeRemoved), and the dialer must keep dialing through attempt 4.
    let fake_l1 = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake l1");
    let fake_url1 = format!("ws://{}", fake_l1.local_addr().expect("fake addr1"));
    let l2b = TcpListener::bind("127.0.0.1:0").await.expect("bind l2b");
    let url2b = format!("ws://{}", l2b.local_addr().expect("addr2b"));

    let mut nodes_b = BTreeMap::new();
    nodes_b.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            fake_url1,
            NodeState::Active,
            Some(Slot(10)),
        ),
    );
    nodes_b.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2b, NodeState::Active, None),
    );
    // Node 3 is a real member of the cluster (key in view) but marked Blocked
    // here so node 2 only dials node 1. The scripted listener below serves
    // Control attempts 1 -> 2 -> 3 -> 4 sequentially (holding any concurrent
    // Bulk dial open until shutdown) and drains each closed connection before
    // dropping the socket so the dialer never loses a refusal to a TCP reset.
    nodes_b.insert(
        NodeId(3),
        node_view(
            3,
            s3.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Blocked,
            Some(Slot(12)),
        ),
    );
    let view_b = build_view(CLUSTER, GEN, Slot(20), nodes_b);
    let local2b = PeerId {
        node: NodeId(2),
        boot: None,
    };

    let forged_attempts = Arc::new(AtomicU32::new(0));
    let forged_bg = Arc::clone(&forged_attempts);
    let (stop_tx, mut stop_rx) = tokio::sync::watch::channel(false);
    let s1_bg = s1.clone();
    let s3_bg = s3.clone();
    let fake_server = tokio::spawn(async move {
        let mut first_nonce: Option<[u8; 32]> = None;
        let mut replayed_sig: Option<[u8; 64]> = None;
        let mut control_attempt: u32 = 0;
        let mut parked_bulk = Vec::new();
        loop {
            let accepted = tokio::select! {
                _ = stop_rx.changed() => break,
                res = fake_l1.accept() => res,
            };
            let Ok((tcp, _)) = accepted else {
                break;
            };
            let Ok(mut ws) = tokio_tungstenite::accept_async(tcp).await else {
                continue;
            };
            let Some(Ok(Message::Binary(frame))) = ws.next().await else {
                continue;
            };
            let Ok(ConnectHello::Link(hello)) = ConnectHello::from_slice(&frame) else {
                continue;
            };
            assert_eq!(hello.node, NodeId(2));
            if hello.class != LinkClass::Control {
                // Hold concurrent non-Control dials open until the test stops
                // so Control runs attempts 1..=4 deterministically with no RST.
                let mut bulk_stop = stop_rx.clone();
                parked_bulk.push(tokio::spawn(async move {
                    let _ = bulk_stop.changed().await;
                    let _ = ws.close(None).await;
                }));
                continue;
            }
            control_attempt = control_attempt.saturating_add(1);
            let transcript = build_node_removed_transcript(&NodeRemovedTranscriptInput {
                cluster_id: CLUSTER,
                recovery_generation: GEN,
                dialer_node: NodeId(2),
                acceptor_node: NodeId(1),
                dialer_nonce: &hello.nonce,
                removed_slot: Slot(412),
            });
            let sig = match control_attempt {
                1 => {
                    // Valid signature captured for replay on attempt 3, sent corrupted here.
                    let good = s1_bg.sign(&transcript).expect("sign attempt 1");
                    first_nonce = Some(hello.nonce);
                    replayed_sig = Some(good);
                    let mut bad = good;
                    bad[0] ^= 0xff;
                    forged_bg.store(1, Ordering::Release);
                    bad
                }
                2 => {
                    // Valid signature over the current nonce, but by another node (node 3).
                    forged_bg.store(2, Ordering::Release);
                    s3_bg.sign(&transcript).expect("sign attempt 2 with node 3")
                }
                3 => {
                    // Replay the genuine node-1 signature from attempt 1 against a new nonce.
                    assert_ne!(
                        Some(hello.nonce),
                        first_nonce,
                        "dialer must pick a fresh nonce per handshake"
                    );
                    forged_bg.store(3, Ordering::Release);
                    replayed_sig.expect("attempt 1 signature")
                }
                _ => {
                    // Attempt 4+ sends a genuine, fresh node-1 signature.
                    s1_bg.sign(&transcript).expect("sign genuine attempt")
                }
            };
            let reject = ServerHandshakeMsg::Reject(HandshakeReject::NodeRemoved {
                slot: Slot(412),
                signature: sig,
            });
            let _ = ws
                .send(Message::Binary(Bytes::from(reject.to_bytes())))
                .await;
            let _ = ws.close(None).await;
            // Read until the dialer closes its side so dropping the socket
            // never emits a TCP RST while the refusal frame is still unread.
            let _ = tokio::time::timeout(Duration::from_secs(1), async {
                while let Some(res) = ws.next().await {
                    if res.is_err() {
                        break;
                    }
                }
            })
            .await;
        }
        for handle in parked_bulk {
            let _ = handle.await;
        }
    });

    let mut cfg2b = PeerConfig::new(s2, view_b, local2b);
    cfg2b.limits.reconnect_base = Duration::from_millis(10);
    cfg2b.limits.reconnect_max = Duration::from_millis(25);
    let mut n2b = spawn_peer_node(
        l2b,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg2b,
    )
    .await;

    let mut saw_bad_sig = false;
    let verified_slot = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = n2b.rx.control.recv().await {
            if let PeerEvent::HandshakeFailed {
                node: Some(NodeId(1)),
                class: Some(LinkClass::Control),
                dialed: true,
                error,
            } = ev
            {
                match error {
                    HandshakeError::LocalReject(HandshakeReject::BadSignature) => {
                        saw_bad_sig = true;
                    }
                    HandshakeError::Rejected(HandshakeReject::NodeRemoved { slot, .. }) => {
                        let forged = forged_attempts.load(Ordering::Acquire);
                        assert_eq!(
                            forged, 3,
                            "NodeRemoved must not fire before all 3 forged/wrong-node/replayed attempts failed (saw {forged})"
                        );
                        return slot;
                    }
                    other => panic!("unexpected failure during forgery test: {other:?}"),
                }
            }
        }
        panic!("n2b control channel closed before attempt 4 verified NodeRemoved");
    })
    .await
    .expect("timed out waiting for attempt 4 verified NodeRemoved");

    assert!(saw_bad_sig, "forged refusals must surface as BadSignature");
    assert_eq!(forged_attempts.load(Ordering::Acquire), 3);
    assert_eq!(verified_slot, Slot(412));

    n2b.stop().await;
    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(2), fake_server).await;

    // Part C: real acceptor drains unread client bytes after sending signed
    // NodeRemoved so a dialer that already has pipelined bytes in the
    // acceptor's receive buffer still reads the refusal instead of hitting a
    // TCP reset.
    let l1c = TcpListener::bind("127.0.0.1:0").await.expect("bind l1c");
    let url1c = format!("ws://{}", l1c.local_addr().expect("addr1c"));
    let mut nodes_c = BTreeMap::new();
    nodes_c.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            url1c.clone(),
            NodeState::Active,
            Some(Slot(10)),
        ),
    );
    let mut n2_removed = node_view(
        2,
        s3.node_key(),
        "ws://127.0.0.1:1".into(),
        NodeState::Removed,
        Some(Slot(11)),
    );
    n2_removed.changed = Slot(412);
    nodes_c.insert(NodeId(2), n2_removed);
    let view_c = build_view(CLUSTER, GEN, Slot(412), nodes_c);
    let n1c = spawn_peer_node(
        l1c,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        PeerConfig::new(
            s1.clone(),
            view_c,
            PeerId {
                node: NodeId(1),
                boot: Some(Slot(10)),
            },
        ),
    )
    .await;
    let peer_url1c = format!("{url1c}/_autobus/peer");
    let (mut ws_c, _) = connect_async(&peer_url1c).await.expect("connect n1c");
    let nonce_c = [0x77u8; 32];
    let hello_c = ClientHello {
        min_version: WIRE_VERSION_MIN,
        max_version: WIRE_VERSION_MAX,
        capabilities: 0,
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        node: NodeId(2),
        boot_slot: Some(Slot(11)),
        nonce: nonce_c,
        dialed_url: peer_url1c,
        class: LinkClass::Control,
        registry_slot: Slot(20),
    };
    ws_c.send(Message::Binary(Bytes::from(
        ConnectHello::Link(hello_c).to_bytes(),
    )))
    .await
    .expect("send hello_c");
    // Pipeline an extra frame into the acceptor's receive buffer before
    // reading the server's reply so a server that dropped the socket without
    // draining would emit a TCP RST.
    ws_c.send(Message::Binary(Bytes::from_static(
        b"pipelined-after-hello",
    )))
    .await
    .expect("send pipelined frame");
    tokio::time::sleep(Duration::from_millis(20)).await;
    let frame_c = tokio::time::timeout(Duration::from_secs(5), ws_c.next())
        .await
        .expect("timed out waiting for NodeRemoved after pipelined bytes")
        .expect("stream closed before NodeRemoved")
        .expect("NodeRemoved must not be lost to TCP reset");
    let Message::Binary(raw_c) = frame_c else {
        panic!("expected binary NodeRemoved reply, got {frame_c:?}");
    };
    match ServerHandshakeMsg::from_slice(&raw_c).expect("decode ServerHandshakeMsg") {
        ServerHandshakeMsg::Reject(HandshakeReject::NodeRemoved { slot, signature }) => {
            assert_eq!(slot, Slot(412));
            let transcript = build_node_removed_transcript(&NodeRemovedTranscriptInput {
                cluster_id: CLUSTER,
                recovery_generation: GEN,
                dialer_node: NodeId(2),
                acceptor_node: NodeId(1),
                dialer_nonce: &nonce_c,
                removed_slot: slot,
            });
            assert!(verify_node_signature(s1.node_key(), &transcript, &signature).is_ok());
        }
        other => panic!("expected signed NodeRemoved after pipelined frame, got {other:?}"),
    }
    let _ = ws_c.close(None).await;
    n1c.stop().await;
}

#[tokio::test]
async fn removed_node_event_redelivers_when_control_queue_was_full_on_first_refusal() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind l1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind l2");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();

    let mut nodes_active = BTreeMap::new();
    nodes_active.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(10))),
    );
    nodes_active.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2, NodeState::Active, None),
    );
    let view_active = build_view(CLUSTER, GEN, Slot(20), nodes_active.clone());

    let local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(10)),
    };
    let local2 = PeerId {
        node: NodeId(2),
        boot: None,
    };

    let mut cfg1 = PeerConfig::new(s1, Arc::clone(&view_active), local1);
    cfg1.limits.reconnect_base = Duration::from_millis(10);
    cfg1.limits.reconnect_max = Duration::from_millis(25);
    let mut cfg2 = PeerConfig::new(s2, view_active, local2);
    // Capacity 1 so the initial Up event fills node 2's control queue completely.
    cfg2.limits.event_channel_capacity = 1;
    cfg2.limits.reconnect_base = Duration::from_millis(10);
    cfg2.limits.reconnect_max = Duration::from_millis(25);

    let mut n1 = spawn_peer_node(
        l1,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg1,
    )
    .await;
    let mut n2 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg2,
    )
    .await;

    // Wait until node 1 sees node 2's Control link Up, and node 2's outbound
    // Control link is announced (filling its 1-slot control event queue while
    // we deliberately leave n2.rx.control undrained).
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = n1.rx.control.recv().await {
            if matches!(ev, PeerEvent::Up { origin } if origin.peer.node == NodeId(2)) {
                return;
            }
        }
        panic!("n1 control closed before Up");
    })
    .await
    .expect("timed out waiting for initial Control link Up");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if !n2.peers.links_up().is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for n2 link up");

    // Mark node 2 Removed on node 1 at Slot(555) while n2.rx.control is STILL FULL.
    let mut nodes_removed = nodes_active;
    {
        let nv = nodes_removed.get_mut(&NodeId(2)).expect("n2");
        nv.state = NodeState::Removed;
        nv.changed = Slot(555);
    }
    n1.peers
        .update(build_view(CLUSTER, GEN, Slot(555), nodes_removed), local1);

    // Wait until node 2 has observed at least one verified NodeRemoved refusal
    // while its control queue was full (and wait a bit more for a second hit).
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if matches!(
                n2.peers
                    .last_handshake_error_in(NodeId(1), LinkClass::Control, true),
                Some(HandshakeError::Rejected(HandshakeReject::NodeRemoved {
                    slot: Slot(555),
                    ..
                }))
            ) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for n2 to record NodeRemoved while control queue was full");
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Now drain n2.rx.control: the pre-filled Up/Down events come out first,
    // and the next refusal must deliver HandshakeFailed(Rejected(NodeRemoved)).
    let got_slot = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = n2.rx.control.recv().await {
            if let PeerEvent::HandshakeFailed {
                node: Some(NodeId(1)),
                class: Some(LinkClass::Control),
                dialed: true,
                error: HandshakeError::Rejected(HandshakeReject::NodeRemoved { slot, .. }),
            } = ev
            {
                return slot;
            }
        }
        panic!("n2 control channel closed before redelivered NodeRemoved");
    })
    .await
    .expect("NodeRemoved event was lost when control queue was full on first refusal");
    assert_eq!(got_slot, Slot(555));

    n1.stop().await;
    n2.stop().await;
}

#[tokio::test]
async fn blocked_node_event_redelivers_when_control_queue_was_full_on_first_refusal() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind 1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("bind 2");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr 1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("addr 2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();

    let mut nodes_active = BTreeMap::new();
    nodes_active.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(10))),
    );
    nodes_active.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2, NodeState::Active, None),
    );
    let view_active = build_view(CLUSTER, GEN, Slot(20), nodes_active.clone());

    let local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(10)),
    };
    let local2 = PeerId {
        node: NodeId(2),
        boot: None,
    };

    let mut cfg1 = PeerConfig::new(s1, Arc::clone(&view_active), local1);
    cfg1.limits.reconnect_base = Duration::from_millis(10);
    cfg1.limits.reconnect_max = Duration::from_millis(25);
    let mut cfg2 = PeerConfig::new(s2, view_active, local2);
    // Capacity 1 so the initial Up event fills node 2's control queue completely.
    cfg2.limits.event_channel_capacity = 1;
    cfg2.limits.reconnect_base = Duration::from_millis(10);
    cfg2.limits.reconnect_max = Duration::from_millis(25);

    let mut n1 = spawn_peer_node(
        l1,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg1,
    )
    .await;
    let mut n2 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        cfg2,
    )
    .await;

    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = n1.rx.control.recv().await {
            if matches!(ev, PeerEvent::Up { origin } if origin.peer.node == NodeId(2)) {
                return;
            }
        }
        panic!("n1 control closed before Up");
    })
    .await
    .expect("timed out waiting for initial Control link Up");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if !n2.peers.links_up().is_empty() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("timed out waiting for n2 link up");

    // Mark node 2 Blocked on node 1 while n2.rx.control is STILL FULL.
    let mut nodes_blocked = nodes_active;
    {
        let nv = nodes_blocked.get_mut(&NodeId(2)).expect("n2");
        nv.state = NodeState::Blocked;
        nv.changed = Slot(666);
    }
    n1.peers
        .update(build_view(CLUSTER, GEN, Slot(666), nodes_blocked), local1);

    // Wait until node 2 has observed at least one NodeBlocked refusal while its
    // control queue was full, then let at least one more refusal hit while full.
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if matches!(
                n2.peers
                    .last_handshake_error_in(NodeId(1), LinkClass::Control, true),
                Some(HandshakeError::Rejected(HandshakeReject::NodeBlocked))
            ) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for n2 to record NodeBlocked while control queue was full");
    tokio::time::sleep(Duration::from_millis(40)).await;

    // Drain n2.rx.control: once space opens, the next refusal must deliver
    // HandshakeFailed(Rejected(NodeBlocked)).
    tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = n2.rx.control.recv().await {
            if let PeerEvent::HandshakeFailed {
                node: Some(NodeId(1)),
                class: Some(LinkClass::Control),
                dialed: true,
                error: HandshakeError::Rejected(HandshakeReject::NodeBlocked),
            } = ev
            {
                return;
            }
        }
        panic!("n2 control channel closed before redelivered NodeBlocked");
    })
    .await
    .expect("NodeBlocked event was lost when control queue was full on first refusal");

    n1.stop().await;
    n2.stop().await;
}

#[tokio::test]
async fn rebind_seed_link_with_earlier_boot_and_existing_links_reads_snapshot() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind seed");
    let l2 = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind old node");
    let url1 = format!("ws://{}", l1.local_addr().expect("seed addr"));
    let url2 = format!("ws://{}", l2.local_addr().expect("node2 addr"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();

    // Node 2 already belongs to the cluster with an earlier boot (Slot(5)) and
    // existing peer links to node 1 (the seed).
    let mut nodes_initial = BTreeMap::new();
    nodes_initial.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            url1.clone(),
            NodeState::Active,
            Some(Slot(10)),
        ),
    );
    nodes_initial.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            url2.clone(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    let view_initial = build_view(CLUSTER, GEN, Slot(15), nodes_initial.clone());

    let local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(10)),
    };
    let local2_old = PeerId {
        node: NodeId(2),
        boot: Some(Slot(5)),
    };

    let mut seed = spawn_peer_node(
        l1,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        PeerConfig::new(s1, Arc::clone(&view_initial), local1),
    )
    .await;
    let mut old_n2_cfg = PeerConfig::new(s2.clone(), view_initial, local2_old);
    old_n2_cfg.limits.reconnect_base = Duration::from_secs(60);
    old_n2_cfg.limits.reconnect_max = Duration::from_secs(60);
    let old_n2 = spawn_peer_node(
        l2,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        old_n2_cfg,
    )
    .await;

    // Wait until node 2's earlier boot has established its inbound Bulk link
    // (as well as Control) with the seed.
    let old_in_bulk = wait_for_up(&mut seed.rx.bulk, NodeId(2), false).await;
    assert_eq!(
        old_in_bulk.peer,
        PeerId {
            node: NodeId(2),
            boot: Some(Slot(5)),
        }
    );
    let _old_in_ctrl = wait_for_up(&mut seed.rx.control, NodeId(2), false).await;

    let base_rebind = RebindRequest {
        cluster: CLUSTER,
        generation: GEN,
        node: NodeId(2),
        previous: ReplicaId(2),
        operation: [0xab; 16],
        last_boot: Some(Incarnation {
            generation: GEN,
            node: NodeId(2),
            boot_slot: Slot(5),
        }),
    };

    // 1. Cluster mismatch fails on the rebinding dialer before sending JoinSubmit.
    let mut wrong_cluster = base_rebind.clone();
    wrong_cluster.cluster = ClusterId([0xee; 16]);
    let wrong_err = dial_join(
        &url1,
        &s2,
        SeedRequest::Rebind(wrong_cluster),
        None,
        Duration::from_secs(3),
    )
    .await
    .expect_err("wrong cluster rebind must fail");
    assert_eq!(
        wrong_err,
        JoinError::WrongCluster {
            expected: ClusterId([0xee; 16]),
            actual: CLUSTER,
        }
    );

    // 2. Seed refusing a Rebind (e.g. non-voter / Retry) delivers JoinOutcome::Refused.
    let url1_refuse = url1.clone();
    let s2_refuse = s2.clone();
    let refuse_req = SeedRequest::Rebind(base_rebind.clone());
    let refuse_task = tokio::spawn(async move {
        dial_join(
            &url1_refuse,
            &s2_refuse,
            refuse_req,
            None,
            Duration::from_secs(3),
        )
        .await
    });
    let (refuse_link, got_key, got_req) = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(ev) = seed.rx.control.recv().await {
            if let PeerEvent::Join { link, key, request } = ev {
                return (link, key, request);
            }
        }
        panic!("control closed before PeerEvent::Join");
    })
    .await
    .expect("rebind refuse event");
    assert_eq!(got_key, s2.node_key());
    assert_eq!(got_req, SeedRequest::Rebind(base_rebind.clone()));
    seed.peers
        .answer_join(refuse_link, JoinAnswer::Refused(JoinRefusal::Retry))
        .expect("answer rebind retry");
    let refused = refuse_task.await.expect("rebind task").expect("outcome");
    assert!(matches!(refused, JoinOutcome::Refused(JoinRefusal::Retry)));

    // 3. While node 2's earlier-boot links are STILL live on the seed, admit
    //    the Rebind with a new ReplicaId(9) that is NOT YET in seed's
    //    RegistryView (seed still holds ReplicaId(2) and boot: Some(Slot(5))).
    let url1_ok = url1.clone();
    let s2_ok = s2.clone();
    let ok_req = SeedRequest::Rebind(base_rebind.clone());
    let admit_task = tokio::spawn(async move {
        dial_join(&url1_ok, &s2_ok, ok_req, None, Duration::from_secs(5)).await
    });

    let (admit_link, proven_key, proven_req) =
        tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(ev) = seed.rx.control.recv().await {
                if let PeerEvent::Join { link, key, request } = ev {
                    return (link, key, request);
                }
            }
            panic!("control closed before rebind PeerEvent::Join");
        })
        .await
        .expect("rebind admit event");
    assert_eq!(proven_key, s2.node_key());
    assert_eq!(proven_req, SeedRequest::Rebind(base_rebind.clone()));

    let genesis = Genesis {
        generation: GEN,
        voters: vec![ReplicaId(1)],
        leader_order: vec![ReplicaId(1)],
        max_entry_bytes: 523_264,
        max_message_bytes: 1_047_552,
    };
    seed.peers
        .answer_join(
            admit_link,
            JoinAnswer::Admitted {
                node: NodeId(2),
                replica: ReplicaId(9),
                genesis: genesis.clone(),
                through: Slot(25),
            },
        )
        .expect("answer rebind admitted");

    // Seed keeps the existing boot-5 inbound Bulk link up and admits the
    // unbooted promoted rebind Bulk link alongside it with PeerId { node: 2, boot: None }
    // and the exact admit_link ID.
    let promoted = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = seed.rx.bulk.recv().await {
            match ev {
                PeerEvent::Down { origin, reason } if origin.link == old_in_bulk.link => {
                    panic!(
                        "promoted unbooted rebind link must not prematurely replace booted bulk link: {reason:?}"
                    );
                }
                PeerEvent::Up { origin } if origin.link == admit_link => {
                    return origin;
                }
                _ => {}
            }
        }
        panic!("bulk closed before promoted rebind Up");
    })
    .await
    .expect("promoted rebind Up");
    assert_eq!(
        promoted.peer,
        PeerId {
            node: NodeId(2),
            boot: None,
        }
    );
    assert_eq!(promoted.class, LinkClass::Bulk);
    assert!(!promoted.dialed);
    let up_now = seed.peers.links_up();
    assert!(
        up_now.contains(&(promoted.peer, LinkClass::Bulk, false)),
        "links_up must report the promoted rebind link with boot: None"
    );
    assert!(
        up_now.contains(&(
            PeerId {
                node: NodeId(2),
                boot: Some(Slot(5)),
            },
            LinkClass::Bulk,
            false,
        )),
        "links_up must keep the earlier-boot Bulk link up alongside the unbooted promoted link"
    );
    assert!(
        up_now.contains(&(
            PeerId {
                node: NodeId(2),
                boot: Some(Slot(5)),
            },
            LinkClass::Control,
            false,
        )),
        "links_up must keep existing non-Bulk links distinguishable by earlier boot"
    );
    old_n2.stop().await;

    let outcome = admit_task.await.expect("rebind task").expect("rebind ok");
    let JoinOutcome::Admitted {
        node,
        replica,
        genesis: got_genesis,
        through,
        mut link,
    } = outcome
    else {
        panic!("expected Admitted");
    };
    assert_eq!(node, NodeId(2));
    assert_eq!(replica, ReplicaId(9));
    assert_eq!(got_genesis, genesis);
    assert_eq!(through, Slot(25));

    // Registry updates at the same earlier boot (first before ReplicaId(9) is
    // applied, then with ReplicaId(9) applied, and even with the old Slot(5)
    // incarnation banned) must NOT close the promoted pre-boot rebind link.
    seed.peers.update(
        build_view(CLUSTER, GEN, Slot(24), nodes_initial.clone()),
        local1,
    );
    let mut nodes_rebound = nodes_initial.clone();
    {
        let nv = nodes_rebound.get_mut(&NodeId(2)).expect("n2");
        nv.replica = ReplicaId(9);
        nv.banned.push(Incarnation {
            generation: GEN,
            node: NodeId(2),
            boot_slot: Slot(5),
        });
    }
    seed.peers.update(
        build_view(CLUSTER, GEN, Slot(25), nodes_rebound.clone()),
        local1,
    );

    // Read a >1 MiB chunked snapshot over the promoted link.
    let snap_read = PeerMessage::Registry(RegistryMessage::SnapshotRead {
        read: 19,
        through: None,
        at_least: Slot(25),
        offset: 0,
        max_bytes: 2 << 20,
    });
    link.send(snap_read.clone(), Duration::from_secs(3))
        .await
        .expect("rebind send SnapshotRead");
    let (msg_origin, got_snap_read) = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = seed.rx.bulk.recv().await {
            if let PeerEvent::Message {
                origin, message, ..
            } = ev
            {
                return (origin, message);
            }
        }
        panic!("bulk closed before SnapshotRead");
    })
    .await
    .expect("SnapshotRead message");
    assert_eq!(msg_origin, promoted);
    assert_eq!(got_snap_read, snap_read);

    let chunked_part = PeerMessage::Registry(RegistryMessage::SnapshotPart {
        read: 19,
        through: Slot(25),
        total: (3 << 19) as u64,
        sha256: [0x55; 32],
        offset: 0,
        bytes: Bytes::from(vec![0x3c; 3 << 19]),
    });
    seed.peers
        .reply(promoted, chunked_part.clone())
        .expect("seed reply chunked SnapshotPart");
    let got_part = link
        .recv(Duration::from_secs(5))
        .await
        .expect("rebind recv chunked SnapshotPart");
    assert_eq!(got_part, chunked_part);

    // Pre-boot message restriction goes by the link (boot: None), NOT by
    // node_view.boot (Some(Slot(5))): a non-pre-boot message closes the link.
    let disallowed = PeerMessage::Request(Request::Seal(Seal {
        member: Member {
            key: EpochKey {
                generation: GEN,
                shard: ShardId(1),
                epoch: Epoch::FIRST,
            },
            sequencer: Incarnation {
                generation: GEN,
                node: NodeId(1),
                boot_slot: Slot(10),
            },
            replica: Incarnation {
                generation: GEN,
                node: NodeId(2),
                boot_slot: Slot(5),
            },
        },
        required_slot: Slot(25),
    }));
    let _ = link.send(disallowed, Duration::from_secs(2)).await;
    let down_reason = wait_for_down(&mut seed.rx.bulk, promoted.link).await;
    assert!(
        matches!(down_reason, DisconnectReason::ProtocolError(_)),
        "expected ProtocolError for disallowed message on promoted rebind link, got {down_reason:?}"
    );
    link.close().await;

    // 4. Open another promoted rebind link and verify that once node 2 boots at
    //    a newer boot slot (Slot(30) > Slot(5)), update() closes it as Superseded.
    let url1_sup = url1.clone();
    let s2_sup = s2.clone();
    let sup_req = SeedRequest::Rebind(base_rebind);
    let sup_task = tokio::spawn(async move {
        dial_join(&url1_sup, &s2_sup, sup_req, None, Duration::from_secs(5)).await
    });
    let sup_link = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(ev) = seed.rx.control.recv().await {
            if let PeerEvent::Join { link, .. } = ev {
                return link;
            }
        }
        panic!("control closed before second rebind PeerEvent::Join");
    })
    .await
    .expect("second rebind event");
    seed.peers
        .answer_join(
            sup_link,
            JoinAnswer::Admitted {
                node: NodeId(2),
                replica: ReplicaId(9),
                genesis,
                through: Slot(25),
            },
        )
        .expect("answer second rebind");
    let promoted2 = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = seed.rx.bulk.recv().await {
            if let PeerEvent::Up { origin } = ev
                && origin.link == sup_link
            {
                return origin;
            }
        }
        panic!("bulk closed before second promoted Up");
    })
    .await
    .expect("second promoted Up");
    let JoinOutcome::Admitted { link: link2, .. } =
        sup_task.await.expect("sup task").expect("sup ok")
    else {
        panic!("expected Admitted");
    };

    let mut nodes_booted = nodes_rebound;
    nodes_booted.get_mut(&NodeId(2)).expect("n2").boot = Some(Slot(30));
    seed.peers
        .update(build_view(CLUSTER, GEN, Slot(30), nodes_booted), local1);
    let sup_reason = wait_for_down(&mut seed.rx.bulk, promoted2.link).await;
    assert_eq!(sup_reason, DisconnectReason::Superseded { by: Slot(30) });

    link2.close().await;
    seed.stop().await;
}

#[tokio::test]
async fn a_node_that_does_not_run_reads_a_registry_over_an_ordinary_link() {
    let mut listeners = Vec::new();
    for _ in 0..3 {
        listeners.push(TcpListener::bind("127.0.0.1:0").await.expect("bind"));
    }
    let addrs: Vec<SocketAddr> = listeners
        .iter()
        .map(|listener| listener.local_addr().expect("address"))
        .collect();
    let proxy = TlsProxy::start(addrs[0]);
    let seed_url = format!("wss://127.0.0.1:{}", proxy.addr.port());
    let signers: Vec<NodeSigner> = (0..5).map(|_| NodeSigner::generate()).collect();
    let states = [
        NodeState::Active,
        NodeState::Active,
        NodeState::Draining,
        NodeState::Blocked,
        NodeState::Removed,
    ];
    let nodes = (1..)
        .zip(&signers)
        .zip(states)
        .map(|((id, signer), state)| {
            let url = match addrs.get(id as usize - 1) {
                Some(addr) => format!("ws://{addr}"),
                None => "ws://127.0.0.1:1".to_owned(),
            };
            let view = node_view(id, signer.node_key(), url, state, Some(Slot(id)));
            (NodeId(id), view)
        });
    let mut nodes: BTreeMap<_, _> = nodes.collect();
    let last_start = Incarnation {
        generation: GEN,
        node: NodeId(3),
        boot_slot: Slot(3),
    };
    let drained = nodes.get_mut(&NodeId(3)).expect("node 3");
    drained.banned.push(last_start);
    let view = build_view(CLUSTER, GEN, Slot(15), nodes);
    let running = |id: u64| {
        let boot = Some(Slot(id));
        let node = NodeId(id);
        let signer = signers[id as usize - 1].clone();
        PeerConfig::new(signer, Arc::clone(&view), PeerId { node, boot })
    };
    let mut listeners = listeners.into_iter();
    let mut start = |cfg| {
        spawn_peer_node(
            listeners.next().expect("one each"),
            StubBackend::new(CLUSTER, GEN),
            EdgeLimits::default(),
            cfg,
        )
    };
    let mut seed = start(running(1)).await;
    let other = start(running(2)).await;
    let from_other = wait_for_up(&mut seed.rx.bulk, NodeId(2), false).await;

    let reader = |id: u64| RegistryReader {
        cluster: CLUSTER,
        generation: GEN,
        node: NodeId(id),
        applied: Slot(500),
    };
    let dial = async |id: u64, reader| {
        let signer = &signers[id as usize - 1];
        let ca = Some(TEST_CA_PEM);
        dial_registry(&seed_url, signer, reader, ca, Duration::from_secs(5)).await
    };
    // One that is drained and whose last start is banned reads as well, and so
    // does one that runs somewhere. That one keeps its link.
    for id in [3, 2] {
        let mut link = dial(id, reader(id)).await.expect("it gets a link");
        let origin = loop {
            let origin = wait_for_up(&mut seed.rx.bulk, NodeId(id), false).await;
            if origin.peer.boot.is_none() {
                break origin;
            }
        };
        let ask = PeerMessage::Registry(RegistryMessage::SnapshotRead {
            read: 1,
            through: None,
            at_least: Slot(0),
            offset: 0,
            max_bytes: 1 << 20,
        });
        let wait = Duration::from_secs(5);
        link.send(ask.clone(), wait).await.expect("asked");
        assert_eq!(wait_for_message(&mut seed.rx.bulk).await, (origin, ask));
        let part = PeerMessage::Registry(RegistryMessage::SnapshotPart {
            read: 1,
            through: Slot(15),
            total: 300_000,
            sha256: [7; 32],
            offset: 0,
            bytes: Bytes::from(vec![0x5a; 300_000]),
        });
        seed.peers.reply(origin, part.clone()).expect("answered");
        assert_eq!(link.recv(wait).await, Ok(part));
        link.close().await;
    }
    let to_other = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 9 });
    let sent = seed.peers.reply(from_other, to_other);
    sent.expect("the link of the process that runs stands");

    // Everybody else hears why there is none.
    let refused = async |id, reader| match dial(id, reader).await {
        Err(JoinError::Rejected(why)) => why,
        other => panic!("{other:?}"),
    };
    let why = refused(4, reader(4)).await;
    assert_eq!(why, HandshakeReject::NodeBlocked);
    let why = refused(5, reader(5)).await;
    assert!(matches!(why, HandshakeReject::NodeRemoved { .. }), "{why}");
    let why = refused(3, reader(77)).await;
    assert_eq!(why, HandshakeReject::UnknownNode);
    // The key is that of another node.
    let why = refused(3, reader(2)).await;
    assert_eq!(why, HandshakeReject::BadSignature);
    let cluster = ClusterId([0xee; 16]);
    let why = refused(
        3,
        RegistryReader {
            cluster,
            ..reader(3)
        },
    )
    .await;
    assert_eq!(why, HandshakeReject::ClusterMismatch);
    let generation = GenerationId([0xee; 16]);
    let earlier = RegistryReader {
        generation,
        ..reader(3)
    };
    let why = refused(3, earlier).await;
    let is_other = matches!(why, HandshakeReject::GenerationMismatch { .. });
    assert!(is_other, "{why}");

    let untrusted = dial_registry(
        &seed_url,
        &signers[2],
        reader(3),
        None,
        Duration::from_secs(5),
    );
    let untrusted = untrusted.await.expect_err("nobody knows its CA");
    assert!(matches!(untrusted, JoinError::Transport(_)), "{untrusted}");

    seed.stop().await;
    other.stop().await;
    drop(proxy);
}

#[tokio::test]
async fn seed_submit_rejects_changed_kind_or_changed_field_under_same_signature() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind seed");
    let seed_url = format!("ws://{}", listener.local_addr().expect("seed addr"));
    let ws_url = peer_endpoint_url(&seed_url).expect("ws url");

    let seed_signer = NodeSigner::generate();
    let client_signer = NodeSigner::generate();
    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(
            1,
            seed_signer.node_key(),
            seed_url.clone(),
            NodeState::Active,
            Some(Slot(1)),
        ),
    );
    let view = build_view(CLUSTER, GEN, Slot(10), nodes);
    let mut seed = spawn_peer_node(
        listener,
        StubBackend::new(CLUSTER, GEN),
        EdgeLimits::default(),
        PeerConfig::new(
            seed_signer,
            view,
            PeerId {
                node: NodeId(1),
                boot: Some(Slot(1)),
            },
        ),
    )
    .await;

    let base_join = JoinRequest {
        cluster: CLUSTER,
        token: TokenId([0x44; 16]),
        secret: [0x55; 32],
        url: "ws://127.0.0.1:9002".into(),
        zone: Some("z2".into()),
        roles: Roles::ALL,
    };
    let base_rebind = RebindRequest {
        cluster: CLUSTER,
        generation: GEN,
        node: NodeId(2),
        previous: ReplicaId(2),
        operation: [0x66; 16],
        last_boot: Some(Incarnation {
            generation: GEN,
            node: NodeId(2),
            boot_slot: Slot(5),
        }),
    };

    let tampered_cases: Vec<(&str, SeedRequest, SeedRequest)> = vec![
        (
            "changed kind Join -> Rebind",
            SeedRequest::Join(base_join.clone()),
            SeedRequest::Rebind(base_rebind.clone()),
        ),
        (
            "changed kind Rebind -> Join",
            SeedRequest::Rebind(base_rebind.clone()),
            SeedRequest::Join(base_join.clone()),
        ),
        (
            "changed JoinRequest.roles",
            SeedRequest::Join(base_join.clone()),
            SeedRequest::Join(JoinRequest {
                roles: Roles::STORAGE,
                ..base_join.clone()
            }),
        ),
        (
            "changed RebindRequest.previous",
            SeedRequest::Rebind(base_rebind.clone()),
            SeedRequest::Rebind(RebindRequest {
                previous: ReplicaId(99),
                ..base_rebind.clone()
            }),
        ),
        (
            "changed RebindRequest.last_boot",
            SeedRequest::Rebind(base_rebind.clone()),
            SeedRequest::Rebind(RebindRequest {
                last_boot: None,
                ..base_rebind.clone()
            }),
        ),
    ];

    for (label, signed_req, sent_req) in tampered_cases {
        let (mut ws, _) = connect_async(&ws_url).await.expect("connect ws");
        let client_nonce = [0x31u8; 32];
        let hello = ConnectHello::Join(JoinHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX,
            key: client_signer.node_key(),
            nonce: client_nonce,
            dialed_url: ws_url.clone(),
        });
        ws.send(Message::Binary(hello.to_bytes().into()))
            .await
            .expect("send JoinHello");
        let challenge_raw = match tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("challenge timeout")
            .expect("challenge frame")
            .expect("challenge ok")
        {
            Message::Binary(b) => b,
            other => panic!("{label}: expected binary challenge, got {other:?}"),
        };
        let JoinServerHello::Challenge {
            version,
            cluster_id,
            seed_key,
            nonce: seed_nonce,
            ..
        } = JoinServerHello::from_slice(&challenge_raw).expect("decode challenge")
        else {
            panic!("{label}: expected Challenge");
        };

        // Sign `signed_req`, then transmit `sent_req` under that exact signature.
        let transcript = build_join_submit_transcript(
            cluster_id,
            version,
            client_signer.node_key(),
            seed_key,
            &client_nonce,
            &seed_nonce,
            &ws_url,
            &signed_req,
        );
        let sig = client_signer.sign(&transcript).expect("sign");
        let submit = JoinSubmit {
            request: sent_req,
            signature: sig,
        };
        ws.send(Message::Binary(submit.to_bytes().into()))
            .await
            .expect("send tampered JoinSubmit");

        // Seed must reject the bad signature and close the socket without
        // emitting PeerEvent::Join.
        let closed = tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(frame) = ws.next().await {
                match frame {
                    Ok(Message::Close(_)) | Err(_) => return true,
                    Ok(Message::Binary(b)) => {
                        panic!("{label}: seed must not answer tampered submit, got {b:?}")
                    }
                    Ok(_) => {}
                }
            }
            true
        })
        .await
        .expect("close timeout");
        assert!(closed, "{label}: connection must close");
    }

    // Confirm none of the tampered submits produced a PeerEvent::Join, then
    // verify a valid Rebind still succeeds right after.
    assert!(
        seed.rx.control.try_recv().is_err(),
        "tampered submits must not emit PeerEvent::Join"
    );

    let seed_url_valid = seed_url.clone();
    let valid_signer = client_signer.clone();
    let valid_req = SeedRequest::Rebind(base_rebind.clone());
    let valid_task = tokio::spawn(async move {
        dial_join(
            &seed_url_valid,
            &valid_signer,
            valid_req,
            None,
            Duration::from_secs(3),
        )
        .await
    });
    let (link, key, got_req) = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(ev) = seed.rx.control.recv().await {
            if let PeerEvent::Join { link, key, request } = ev {
                return (link, key, request);
            }
        }
        panic!("control closed before valid PeerEvent::Join");
    })
    .await
    .expect("valid rebind event");
    assert_eq!(key, client_signer.node_key());
    assert_eq!(got_req, SeedRequest::Rebind(base_rebind));
    seed.peers
        .answer_join(link, JoinAnswer::Refused(JoinRefusal::Retry))
        .expect("answer valid rebind");
    let out = valid_task.await.expect("valid task").expect("valid ok");
    assert!(matches!(out, JoinOutcome::Refused(JoinRefusal::Retry)));

    seed.stop().await;
}

/// Two processes sharing node 2's Ed25519 key connect to node 1: the first is
/// booted (`boot: Some(5)`) and the second is not (`boot: None`). The unbooted
/// process's inbound links must coexist without replacing the booted process's
/// links; both keep exchanging messages and replies on their own links; and
/// once a new boot (`Slot(11)`) applies in node 1's view, the first process's
/// links close with `Superseded { by: Slot(11) }`.
#[tokio::test]
async fn inbound_preboot_copy_does_not_displace_booted_peer_until_new_boot_applies() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind 1");
    let l2a = TcpListener::bind("127.0.0.1:0").await.expect("bind 2a");
    let l2b = TcpListener::bind("127.0.0.1:0").await.expect("bind 2b");
    let url1 = format!("ws://{}", l1.local_addr().expect("addr1"));
    let url2 = format!("ws://{}", l2a.local_addr().expect("addr2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(5))),
    );
    nodes.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2, NodeState::Active, Some(Slot(5))),
    );
    let view = build_view(CLUSTER, GEN, Slot(10), nodes);

    let b1 = StubBackend::new(CLUSTER, GEN);
    let b2a = StubBackend::new(CLUSTER, GEN);
    let b2b = StubBackend::new(CLUSTER, GEN);

    let local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(5)),
    };
    let local2_booted = PeerId {
        node: NodeId(2),
        boot: Some(Slot(5)),
    };
    let local2_preboot = PeerId {
        node: NodeId(2),
        boot: None,
    };

    let mut n1 = spawn_peer_node(
        l1,
        b1,
        EdgeLimits::default(),
        PeerConfig::new(s1, Arc::clone(&view), local1),
    )
    .await;
    let mut n2_booted = spawn_peer_node(
        l2a,
        b2a,
        EdgeLimits::default(),
        PeerConfig::new(s2.clone(), Arc::clone(&view), local2_booted),
    )
    .await;

    // Wait for node 2 (booted at slot 5) to establish inbound Control and Bulk
    // links on node 1, plus outbound Control/Bulk on node 2 itself.
    let booted_in_ctrl = wait_for_up(&mut n1.rx.control, NodeId(2), false).await;
    assert_eq!(booted_in_ctrl.peer, local2_booted);
    let booted_in_bulk = wait_for_up(&mut n1.rx.bulk, NodeId(2), false).await;
    assert_eq!(booted_in_bulk.peer, local2_booted);
    let _ = wait_for_up(&mut n2_booted.rx.control, NodeId(1), true).await;
    let _ = wait_for_up(&mut n2_booted.rx.bulk, NodeId(1), true).await;

    // Now start a second process under node 2's same key BEFORE it has a boot.
    // It gets in immediately even while the booted process's links are live.
    let mut n2_preboot = spawn_peer_node(
        l2b,
        b2b,
        EdgeLimits::default(),
        PeerConfig::new(s2, Arc::clone(&view), local2_preboot),
    )
    .await;

    let preboot_in_ctrl = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = n1.rx.control.recv().await {
            match ev {
                PeerEvent::Down { origin, reason } if origin.link == booted_in_ctrl.link => {
                    panic!("pre-boot control link displaced booted link: {reason:?}");
                }
                PeerEvent::Up { origin } if origin.peer == local2_preboot && !origin.dialed => {
                    return origin;
                }
                _ => {}
            }
        }
        panic!("n1 control closed before pre-boot Up");
    })
    .await
    .expect("pre-boot control Up");

    let preboot_in_bulk = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = n1.rx.bulk.recv().await {
            match ev {
                PeerEvent::Down { origin, reason } if origin.link == booted_in_bulk.link => {
                    panic!("pre-boot bulk link displaced booted link: {reason:?}");
                }
                PeerEvent::Up { origin } if origin.peer == local2_preboot && !origin.dialed => {
                    return origin;
                }
                _ => {}
            }
        }
        panic!("n1 bulk closed before pre-boot Up");
    })
    .await
    .expect("pre-boot bulk Up");

    let _ = wait_for_up(&mut n2_preboot.rx.control, NodeId(1), true).await;
    let _ = wait_for_up(&mut n2_preboot.rx.bulk, NodeId(1), true).await;

    // links_up on node 1 reports BOTH booted and pre-boot inbound links at once.
    let up_now = n1.peers.links_up();
    assert!(up_now.contains(&(local2_booted, LinkClass::Control, false)));
    assert!(up_now.contains(&(local2_booted, LinkClass::Bulk, false)));
    assert!(up_now.contains(&(local2_preboot, LinkClass::Control, false)));
    assert!(up_now.contains(&(local2_preboot, LinkClass::Bulk, false)));

    // Both processes send messages and each receives its answer on its own link.
    let from_booted = PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from_static(
        b"from-booted",
    )));
    let answer_booted = PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from_static(
        b"answer-booted",
    )));
    let from_preboot = PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from_static(
        b"from-preboot",
    )));
    let answer_preboot = PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from_static(
        b"answer-preboot",
    )));
    let bulk_from_booted = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 101 });
    let bulk_answer_booted = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 102 });
    let bulk_from_preboot = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 201 });
    let bulk_answer_preboot = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 202 });

    n2_booted
        .peers
        .try_send(NodeId(1), LinkClass::Control, from_booted.clone())
        .expect("booted send ctrl");
    n2_preboot
        .peers
        .try_send(NodeId(1), LinkClass::Control, from_preboot.clone())
        .expect("preboot send ctrl");

    let mut got_booted_ctrl = false;
    let mut got_preboot_ctrl = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !(got_booted_ctrl && got_preboot_ctrl) {
            match n1.rx.control.recv().await.expect("n1 ctrl open") {
                PeerEvent::Message {
                    origin, message, ..
                } if origin == booted_in_ctrl => {
                    assert_eq!(message, from_booted);
                    n1.peers
                        .reply(origin, answer_booted.clone())
                        .expect("reply to booted ctrl");
                    got_booted_ctrl = true;
                }
                PeerEvent::Message {
                    origin, message, ..
                } if origin == preboot_in_ctrl => {
                    assert_eq!(message, from_preboot);
                    n1.peers
                        .reply(origin, answer_preboot.clone())
                        .expect("reply to preboot ctrl");
                    got_preboot_ctrl = true;
                }
                PeerEvent::Down { origin, reason }
                    if origin.link == booted_in_ctrl.link
                        || origin.link == preboot_in_ctrl.link =>
                {
                    panic!("neither link should drop while exchanging messages: {reason:?}");
                }
                _ => {}
            }
        }
    })
    .await
    .expect("both control messages delivered and answered");

    let (_, recv_booted) = wait_for_message(&mut n2_booted.rx.control).await;
    assert_eq!(recv_booted, answer_booted);
    let (_, recv_preboot) = wait_for_message(&mut n2_preboot.rx.control).await;
    assert_eq!(recv_preboot, answer_preboot);

    // Same isolation on Bulk links.
    n2_booted
        .peers
        .try_send(NodeId(1), LinkClass::Bulk, bulk_from_booted.clone())
        .expect("booted send bulk");
    n2_preboot
        .peers
        .try_send(NodeId(1), LinkClass::Bulk, bulk_from_preboot.clone())
        .expect("preboot send bulk");

    let mut got_booted_bulk = false;
    let mut got_preboot_bulk = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !(got_booted_bulk && got_preboot_bulk) {
            match n1.rx.bulk.recv().await.expect("n1 bulk open") {
                PeerEvent::Message {
                    origin, message, ..
                } if origin == booted_in_bulk => {
                    assert_eq!(message, bulk_from_booted);
                    n1.peers
                        .reply(origin, bulk_answer_booted.clone())
                        .expect("reply to booted bulk");
                    got_booted_bulk = true;
                }
                PeerEvent::Message {
                    origin, message, ..
                } if origin == preboot_in_bulk => {
                    assert_eq!(message, bulk_from_preboot);
                    n1.peers
                        .reply(origin, bulk_answer_preboot.clone())
                        .expect("reply to preboot bulk");
                    got_preboot_bulk = true;
                }
                PeerEvent::Down { origin, reason }
                    if origin.link == booted_in_bulk.link
                        || origin.link == preboot_in_bulk.link =>
                {
                    panic!("neither bulk link should drop while exchanging messages: {reason:?}");
                }
                _ => {}
            }
        }
    })
    .await
    .expect("both bulk messages delivered and answered");

    let (_, recv_booted_bulk) = wait_for_message(&mut n2_booted.rx.bulk).await;
    assert_eq!(recv_booted_bulk, bulk_answer_booted);
    let (_, recv_preboot_bulk) = wait_for_message(&mut n2_preboot.rx.bulk).await;
    assert_eq!(recv_preboot_bulk, bulk_answer_preboot);

    // Once the newcomer's boot (Slot(11)) applies on record, node 1 closes the
    // first process's old links as Superseded (and the pre-boot links too).
    let mut nodes_boot11 = (*view.nodes).clone();
    nodes_boot11.get_mut(&NodeId(2)).expect("node 2").boot = Some(Slot(11));
    let view_boot11 = build_view(CLUSTER, GEN, Slot(11), nodes_boot11);
    n1.peers.update(Arc::clone(&view_boot11), local1);

    let mut booted_ctrl_superseded = false;
    let mut preboot_ctrl_superseded = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !(booted_ctrl_superseded && preboot_ctrl_superseded) {
            if let PeerEvent::Down { origin, reason } =
                n1.rx.control.recv().await.expect("n1 ctrl open")
            {
                if origin.link == booted_in_ctrl.link {
                    assert_eq!(reason, DisconnectReason::Superseded { by: Slot(11) });
                    booted_ctrl_superseded = true;
                } else if origin.link == preboot_in_ctrl.link {
                    assert_eq!(reason, DisconnectReason::Superseded { by: Slot(11) });
                    preboot_ctrl_superseded = true;
                }
            }
        }
    })
    .await
    .expect("control links superseded on boot 11");

    let mut booted_bulk_superseded = false;
    let mut preboot_bulk_superseded = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !(booted_bulk_superseded && preboot_bulk_superseded) {
            if let PeerEvent::Down { origin, reason } =
                n1.rx.bulk.recv().await.expect("n1 bulk open")
            {
                if origin.link == booted_in_bulk.link {
                    assert_eq!(reason, DisconnectReason::Superseded { by: Slot(11) });
                    booted_bulk_superseded = true;
                } else if origin.link == preboot_in_bulk.link {
                    assert_eq!(reason, DisconnectReason::Superseded { by: Slot(11) });
                    preboot_bulk_superseded = true;
                }
            }
        }
    })
    .await
    .expect("bulk links superseded on boot 11");

    // Once the newcomer switches to boot 11, its booted link comes up cleanly.
    let local2_boot11 = PeerId {
        node: NodeId(2),
        boot: Some(Slot(11)),
    };
    n2_preboot.peers.update(view_boot11, local2_boot11);
    let new_boot_ctrl = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(ev) = n1.rx.control.recv().await {
            if let PeerEvent::Up { origin } = ev
                && origin.peer == local2_boot11
                && !origin.dialed
            {
                return origin;
            }
        }
        panic!("n1 ctrl closed before boot 11 Up");
    })
    .await
    .expect("boot 11 control Up");
    assert_eq!(new_boot_ctrl.peer, local2_boot11);

    n2_booted.stop().await;
    n2_preboot.stop().await;
    n1.stop().await;
}

#[tokio::test]
async fn client_and_join_hello_ignore_trailing_bytes_and_name_incompatible_versions() {
    use autobus_nats::peer::HandshakeReject;
    use autobus_nats::peer::proto::{
        LOCAL_CAPABILITIES, ProbeHello, ServerAuthAck, ServerHandshakeMsg, TranscriptInput,
        WIRE_VERSION_MAX, WIRE_VERSION_MIN, build_link_transcript,
    };

    let cluster = ClusterId([0x71; 16]);
    let gen_id = GenerationId([0x72; 16]);
    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let a1 = l1.local_addr().expect("addr");
    let ws_url = format!("ws://{a1}/_autobus/peer");

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(
            1,
            s1.node_key(),
            format!("ws://{a1}"),
            NodeState::Active,
            Some(Slot(1)),
        ),
    );
    nodes.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(2)),
        ),
    );
    let view = build_view(cluster, gen_id, Slot(10), nodes);
    let backend = StubBackend::new(cluster, gen_id);
    backend.set_registry_view(Some(Arc::clone(&view)));
    let peer_cfg = PeerConfig::new(
        s1,
        Arc::clone(&view),
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(1)),
        },
    );
    let n1 = spawn_peer_node(l1, backend, EdgeLimits::default(), peer_cfg).await;

    let trailing = [0x2a, 0x00, 0x01, 0x02];

    // 1. ClientHello with compatible version range [10, 11] plus trailing bytes
    //    from a newer version completes the full authenticated link handshake.
    {
        let (mut ws, _) = connect_async(&ws_url).await.expect("ws connect");
        let dialer_nonce = [0x11u8; 32];
        let hello = ClientHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX + 1,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: cluster,
            recovery_generation: gen_id,
            node: NodeId(2),
            boot_slot: Some(Slot(2)),
            nonce: dialer_nonce,
            dialed_url: ws_url.clone(),
            class: LinkClass::Control,
            registry_slot: Slot(10),
        };
        let mut bytes = ConnectHello::Link(hello).to_bytes();
        bytes.extend_from_slice(&trailing);
        ws.send(Message::Binary(bytes.into()))
            .await
            .expect("send ClientHello+trailing");

        let reply = match tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("reply timeout")
            .expect("reply frame")
            .expect("reply ok")
        {
            Message::Binary(b) => b,
            other => panic!("expected binary ServerHandshakeMsg, got {other:?}"),
        };
        let ServerHandshakeMsg::Hello(sh) =
            ServerHandshakeMsg::from_slice(&reply).expect("decode ServerHandshakeMsg")
        else {
            panic!("expected ServerHandshakeMsg::Hello");
        };
        assert_eq!(sh.version, WIRE_VERSION_MAX);

        let transcript = build_link_transcript(&TranscriptInput {
            cluster_id: cluster,
            recovery_generation: gen_id,
            version: sh.version,
            capabilities: sh.capabilities,
            dialer_node: NodeId(2),
            acceptor_node: sh.node,
            dialer_boot: Some(Slot(2)),
            acceptor_boot: sh.boot_slot,
            dialer_nonce: &dialer_nonce,
            acceptor_nonce: &sh.nonce,
            dialed_url: &ws_url,
            class: LinkClass::Control,
            dialer_slot: Slot(10),
            acceptor_slot: sh.registry_slot,
            role: HandshakeRole::Dialer,
        });
        let sig = s2.sign(&transcript).expect("sign");
        ws.send(Message::Binary(
            ClientAuth { signature: sig }.to_bytes().into(),
        ))
        .await
        .expect("send ClientAuth");

        let ack_raw = match tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("ack timeout")
            .expect("ack frame")
            .expect("ack ok")
        {
            Message::Binary(b) => b,
            other => panic!("expected binary ServerAuthAck, got {other:?}"),
        };
        assert_eq!(
            ServerAuthAck::from_slice(&ack_raw).expect("decode ack"),
            ServerAuthAck::Ok
        );
    }

    // 2. ClientHello with incompatible version range [11, 12] plus trailing bytes
    //    is refused with IncompatibleVersion naming 10..=10, NOT Protocol(trailing bytes).
    {
        let (mut ws, _) = connect_async(&ws_url).await.expect("ws connect");
        let hello = ClientHello {
            min_version: WIRE_VERSION_MAX + 1,
            max_version: WIRE_VERSION_MAX + 2,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: cluster,
            recovery_generation: gen_id,
            node: NodeId(2),
            boot_slot: Some(Slot(2)),
            nonce: [0x22u8; 32],
            dialed_url: ws_url.clone(),
            class: LinkClass::Control,
            registry_slot: Slot(10),
        };
        let mut bytes = ConnectHello::Link(hello).to_bytes();
        bytes.extend_from_slice(&trailing);
        ws.send(Message::Binary(bytes.into()))
            .await
            .expect("send incompatible ClientHello+trailing");

        let reply = match tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("reply timeout")
            .expect("reply frame")
            .expect("reply ok")
        {
            Message::Binary(b) => b,
            other => panic!("expected binary ServerHandshakeMsg, got {other:?}"),
        };
        let msg = ServerHandshakeMsg::from_slice(&reply).expect("decode ServerHandshakeMsg");
        assert_eq!(
            msg,
            ServerHandshakeMsg::Reject(HandshakeReject::IncompatibleVersion {
                local_min: WIRE_VERSION_MIN,
                local_max: WIRE_VERSION_MAX,
            })
        );
        let ServerHandshakeMsg::Reject(rej) = msg else {
            unreachable!()
        };
        assert!(
            rej.to_string()
                .contains(&format!("{WIRE_VERSION_MIN}..={WIRE_VERSION_MAX}")),
            "display={rej}"
        );
    }

    // 3. JoinHello with compatible version range [10, 11] plus trailing bytes
    //    receives JoinServerHello::Challenge at version 10.
    {
        let joiner = NodeSigner::generate();
        let (mut ws, _) = connect_async(&ws_url).await.expect("ws connect");
        let join = JoinHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX + 1,
            key: joiner.node_key(),
            nonce: [0x33u8; 32],
            dialed_url: ws_url.clone(),
        };
        let mut bytes = ConnectHello::Join(join).to_bytes();
        bytes.extend_from_slice(&trailing);
        ws.send(Message::Binary(bytes.into()))
            .await
            .expect("send JoinHello+trailing");

        let reply = match tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("reply timeout")
            .expect("reply frame")
            .expect("reply ok")
        {
            Message::Binary(b) => b,
            other => panic!("expected binary JoinServerHello, got {other:?}"),
        };
        assert!(matches!(
            JoinServerHello::from_slice(&reply).expect("decode JoinServerHello"),
            JoinServerHello::Challenge { version, .. } if version == WIRE_VERSION_MAX
        ));
    }

    // 4. JoinHello with incompatible version range [11, 12] plus trailing bytes
    //    receives JoinServerHello::Reject(IncompatibleVersion) naming 10..=10.
    {
        let joiner = NodeSigner::generate();
        let (mut ws, _) = connect_async(&ws_url).await.expect("ws connect");
        let join = JoinHello {
            min_version: WIRE_VERSION_MAX + 1,
            max_version: WIRE_VERSION_MAX + 2,
            key: joiner.node_key(),
            nonce: [0x44u8; 32],
            dialed_url: ws_url.clone(),
        };
        let mut bytes = ConnectHello::Join(join).to_bytes();
        bytes.extend_from_slice(&trailing);
        ws.send(Message::Binary(bytes.into()))
            .await
            .expect("send incompatible JoinHello+trailing");

        let reply = match tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("reply timeout")
            .expect("reply frame")
            .expect("reply ok")
        {
            Message::Binary(b) => b,
            other => panic!("expected binary JoinServerHello, got {other:?}"),
        };
        assert_eq!(
            JoinServerHello::from_slice(&reply).expect("decode JoinServerHello"),
            JoinServerHello::Reject(HandshakeReject::IncompatibleVersion {
                local_min: WIRE_VERSION_MIN,
                local_max: WIRE_VERSION_MAX,
            })
        );
    }

    // 5. ProbeHello carries no version and still rejects trailing bytes.
    {
        let (mut ws, _) = connect_async(&ws_url).await.expect("ws connect");
        let mut bytes = ConnectHello::Probe(ProbeHello {
            nonce: [0x55u8; 32],
            dialed_url: ws_url.clone(),
        })
        .to_bytes();
        bytes.push(0x00);
        ws.send(Message::Binary(bytes.into()))
            .await
            .expect("send ProbeHello+trailing");
        let reply = match tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("reply timeout")
            .expect("reply frame")
            .expect("reply ok")
        {
            Message::Binary(b) => b,
            other => panic!("expected reject for probe with trailing byte, got {other:?}"),
        };
        assert!(matches!(
            ServerHandshakeMsg::from_slice(&reply).expect("decode reject"),
            ServerHandshakeMsg::Reject(HandshakeReject::Protocol(ref d)) if d.contains("trailing")
        ));
    }

    n1.stop().await;
}
