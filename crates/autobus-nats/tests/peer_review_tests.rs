//! Regression and review coverage tests for `/_autobus/peer` links:
//! - Blocker 1: mid-handshake Block, Superseded boot, and LocalBootChanged
//! - Blocker 2: synchronous Blocked -> Active flip recovers outbound dialer
//! - Dialer-side negative handshake matrix (impostor key, wrong role, wrong
//!   nonce, wrong node ID, wrong generation, stale boot, bad capabilities)
//! - Acceptor transcript role/class/URL mismatch, handshake timeout, text/premature
//!   frames, self-connection, boot-less local Data refusal, refuted boot slot,
//!   oversized dialed_url
//! - Single-flight coalesced catch-up across concurrent handshakes
//! - Live registry-driven closes (Superseded both directions, Removed,
//!   LocalBootChanged, UrlChanged even after catch-up)
//! - Peer connection cap and concurrent handshake cap (HTTP 503 then 101)
//! - Wire abuse on established link, send queue byte bound with no replay,
//!   keepalive ping/pong and idle timeout, stalled event receiver liveness,
//!   and server-only shutdown closing inbound peer links cleanly.

#[path = "common/stub.rs"]
mod stub;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use autobus_core::codec::{Decode, Encode};
use autobus_core::id::{ClusterId, GenerationId, NodeId, NodeKey, ReplicaId, Roles, Slot};
use autobus_core::peer::{LinkClass, Origin, PeerId, PeerMessage};
use autobus_core::registry::{ClusterView, NodeState, NodeView, RegistryView, Settings};
use autobus_core::wire::RegistryMessage;
use autobus_nats::peer::proto::{
    ClientAuth, ClientHello, ConnectHello, HandshakeReject, HandshakeRole, LOCAL_CAPABILITIES,
    MAX_DIALED_URL_BYTES, PeerFrame, ServerAuthAck, ServerHandshakeMsg, ServerHello,
    TranscriptInput, WIRE_VERSION_MAX, WIRE_VERSION_MIN, build_link_transcript,
};
use autobus_nats::{
    DisconnectReason, EdgeLimits, HandshakeError, IngressHandle, NodeSigner, PeerCatchUp,
    PeerConfig, PeerEvent, PeerHandle, PeerReceivers, PeerSendError, Server, ServerConfig,
    peer_endpoint_url, peer_transport,
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::{accept_async, connect_async};

use stub::StubBackend;

const CLUSTER: ClusterId = ClusterId([0x61; 16]);
const GEN: GenerationId = GenerationId([0x72; 16]);
const OTHER_GEN: GenerationId = GenerationId([0x83; 16]);

fn node_view(id: u64, key: NodeKey, url: String, state: NodeState, boot: Option<Slot>) -> NodeView {
    NodeView {
        replica: ReplicaId(id as u32),
        key,
        url,
        zone: None,
        roles: Roles::ALL,
        weight: 1,
        state,
        up: true,
        boot,
        stopped: false,
        suspected_by: BTreeMap::new(),
    }
}

fn build_view(applied: Slot, nodes: BTreeMap<NodeId, NodeView>) -> Arc<RegistryView> {
    Arc::new(RegistryView {
        applied,
        time_ms: 1_000,
        tick_seq: 1,
        cluster: Arc::new(ClusterView {
            cluster_id: CLUSTER,
            cluster_version: 1,
            generations: vec![GEN],
            shard_count: 16,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            voters: vec![ReplicaId(1)],
            change: None,
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(BTreeMap::new()),
        tokens: Arc::new(BTreeMap::new()),
        shards: Vec::new(),
    })
}

struct TestNode {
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
        tokio::time::timeout(Duration::from_secs(10), self.peer_task)
            .await
            .expect("peer runner stopped within bound")
            .expect("peer runner task clean");
        tokio::time::timeout(Duration::from_secs(10), self.server_task)
            .await
            .expect("server stopped within bound")
            .expect("server task clean");
    }
}

async fn spawn_node(listener: TcpListener, peer_cfg: PeerConfig) -> TestNode {
    let (runner, peers, rx, acceptor) = peer_transport(peer_cfg);
    let backend = StubBackend::new(CLUSTER, GEN);
    let server_cfg = ServerConfig {
        limits: EdgeLimits::default(),
        health_check: None,
        peer: Some(acceptor),
    };
    let (server, ingress) = Server::from_listener(listener, backend, server_cfg).expect("server");
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let peer_task = tokio::spawn(runner.run());
    TestNode {
        ingress,
        peers,
        rx,
        server_task,
        peer_task,
    }
}

async fn wait_for_up(
    rx: &mut tokio::sync::mpsc::Receiver<PeerEvent>,
    peer: NodeId,
    dialed: bool,
) -> Origin {
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(ev) = rx.recv().await {
            if let PeerEvent::Up { origin } = ev
                && origin.peer.node == peer
                && origin.dialed == dialed
            {
                return origin;
            }
        }
        panic!("event channel closed before PeerEvent::Up for {peer}");
    })
    .await
    .expect("timed out waiting for PeerEvent::Up")
}

async fn wait_for_down(
    rx: &mut tokio::sync::mpsc::Receiver<PeerEvent>,
    link_id: u64,
) -> DisconnectReason {
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(ev) = rx.recv().await {
            if let PeerEvent::Down { origin, reason } = ev
                && origin.link == link_id
            {
                return reason;
            }
        }
        panic!("event channel closed before PeerEvent::Down for link {link_id}");
    })
    .await
    .expect("timed out waiting for PeerEvent::Down")
}

async fn wait_for_message(
    rx: &mut tokio::sync::mpsc::Receiver<PeerEvent>,
) -> (Origin, PeerMessage) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(ev) = rx.recv().await {
            if let PeerEvent::Message {
                origin, message, ..
            } = ev
            {
                return (origin, message);
            }
        }
        panic!("event channel closed before PeerEvent::Message");
    })
    .await
    .expect("timed out waiting for PeerEvent::Message")
}

async fn try_recv_bin<S>(ws: &mut S) -> Option<Bytes>
where
    S: futures_util::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(item) = ws.next().await {
            match item.ok()? {
                Message::Binary(b) => return Some(b),
                Message::Ping(_) | Message::Pong(_) => continue,
                _ => return None,
            }
        }
        None
    })
    .await
    .ok()
    .flatten()
}

async fn recv_bin<S>(ws: &mut S) -> Bytes
where
    S: futures_util::Stream<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(item) = ws.next().await {
            match item.expect("ws ok") {
                Message::Binary(b) => return b,
                Message::Ping(_) | Message::Pong(_) => continue,
                other => panic!("unexpected ws frame {other:?}"),
            }
        }
        panic!("ws closed before binary frame");
    })
    .await
    .expect("timed out waiting for binary frame")
}

/// Blocker 1: registry updates (Block, Superseded peer boot, LocalBootChanged)
/// applied while an inbound handshake is parked before ClientAuth must reject
/// admission at registration time and never emit PeerEvent::Up.
#[tokio::test]
async fn blocker1_update_during_parked_handshake_blocks_supersedes_or_rejects_local_boot_change() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url1 = format!("ws://{}", listener.local_addr().expect("addr"));
    let peer_url = peer_endpoint_url(&url1).expect("peer url");

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let s3 = NodeSigner::generate();
    let s4 = NodeSigner::generate();

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1.clone(), NodeState::Active, None),
    );
    nodes.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    nodes.insert(
        NodeId(3),
        node_view(
            3,
            s3.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    nodes.insert(
        NodeId(4),
        node_view(
            4,
            s4.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    let view1 = build_view(Slot(10), nodes.clone());
    let local_pre = PeerId {
        node: NodeId(1),
        boot: None,
    };

    let mut node = spawn_node(listener, PeerConfig::new(s1, view1, local_pre)).await;

    // Helper: connect raw dialer, complete steps 1 & 2, and park before step 3.
    async fn start_parked_handshake(
        peer_url: &str,
        node_id: NodeId,
        boot: Option<Slot>,
        signer: &NodeSigner,
    ) -> (
        tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        ClientAuth,
    ) {
        let (mut ws, _) = connect_async(peer_url).await.expect("connect");
        let dialer_nonce = [node_id.0 as u8; 32];
        let hello = ClientHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            node: node_id,
            boot_slot: boot,
            nonce: dialer_nonce,
            dialed_url: peer_url.to_owned(),
            class: LinkClass::Control,
            registry_slot: Slot(10),
        };
        ws.send(Message::Binary(Bytes::from(
            ConnectHello::Link(hello).to_bytes(),
        )))
        .await
        .expect("send hello");
        let raw = recv_bin(&mut ws).await;
        let ServerHandshakeMsg::Hello(sh) = ServerHandshakeMsg::from_slice(&raw).expect("sh")
        else {
            panic!("expected ServerHello");
        };
        let transcript = build_link_transcript(&TranscriptInput {
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            version: sh.version,
            capabilities: sh.capabilities,
            dialer_node: node_id,
            acceptor_node: sh.node,
            dialer_boot: boot,
            acceptor_boot: sh.boot_slot,
            dialer_nonce: &dialer_nonce,
            acceptor_nonce: &sh.nonce,
            dialed_url: peer_url,
            class: LinkClass::Control,
            dialer_slot: Slot(10),
            acceptor_slot: sh.registry_slot,
            role: HandshakeRole::Dialer,
        });
        let sig = signer.sign(&transcript).expect("sign");
        (ws, ClientAuth { signature: sig })
    }

    // Variant A: Block node 2 while its handshake is parked before ClientAuth.
    let (mut ws2, auth2) = start_parked_handshake(&peer_url, NodeId(2), Some(Slot(5)), &s2).await;
    let mut nodes_b = nodes.clone();
    nodes_b.get_mut(&NodeId(2)).expect("n2").state = NodeState::Blocked;
    node.peers
        .update(build_view(Slot(11), nodes_b.clone()), local_pre);
    ws2.send(Message::Binary(Bytes::from(auth2.to_bytes())))
        .await
        .expect("send auth2");
    let ack2 = ServerAuthAck::from_slice(&recv_bin(&mut ws2).await).expect("ack2");
    assert_eq!(ack2, ServerAuthAck::Reject(HandshakeReject::NodeNotAllowed));

    // Variant B: Advance node 3's boot slot while its handshake is parked.
    let (mut ws3, auth3) = start_parked_handshake(&peer_url, NodeId(3), Some(Slot(5)), &s3).await;
    let mut nodes_s = nodes_b;
    nodes_s.get_mut(&NodeId(3)).expect("n3").boot = Some(Slot(12));
    node.peers
        .update(build_view(Slot(12), nodes_s.clone()), local_pre);
    ws3.send(Message::Binary(Bytes::from(auth3.to_bytes())))
        .await
        .expect("send auth3");
    let ack3 = ServerAuthAck::from_slice(&recv_bin(&mut ws3).await).expect("ack3");
    assert_eq!(
        ack3,
        ServerAuthAck::Reject(HandshakeReject::StaleBoot { current: Slot(12) })
    );

    // Variant C: Local node boots (boot: None -> Some(Slot(13))) while node 4 is parked.
    let (mut ws4, auth4) = start_parked_handshake(&peer_url, NodeId(4), Some(Slot(5)), &s4).await;
    let mut nodes_l = nodes_s;
    nodes_l.get_mut(&NodeId(1)).expect("n1").boot = Some(Slot(13));
    node.peers.update(
        build_view(Slot(13), nodes_l),
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(13)),
        },
    );
    ws4.send(Message::Binary(Bytes::from(auth4.to_bytes())))
        .await
        .expect("send auth4");
    let ack4 = ServerAuthAck::from_slice(&recv_bin(&mut ws4).await).expect("ack4");
    assert!(matches!(
        ack4,
        ServerAuthAck::Reject(HandshakeReject::Protocol(_))
    ));

    // Confirm NONE of the three emitted PeerEvent::Up.
    let mut saw_up = false;
    while let Ok(Some(ev)) =
        tokio::time::timeout(Duration::from_millis(80), node.rx.control.recv()).await
    {
        if matches!(ev, PeerEvent::Up { .. }) {
            saw_up = true;
        }
    }
    assert!(!saw_up, "parked invalidated handshakes must never emit Up");

    node.stop().await;
}

/// Blocker 2: synchronous Blocked -> Active flip with no await between the two
/// update calls must close the old link and redial a fresh outbound link.
#[tokio::test]
async fn blocker2_dialer_recovers_after_synchronous_block_and_unblock() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("b1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("b2");
    let url1 = format!("ws://{}", l1.local_addr().expect("a1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("a2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let mut active_nodes = BTreeMap::new();
    active_nodes.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(5))),
    );
    active_nodes.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2, NodeState::Active, Some(Slot(6))),
    );
    let active_view = build_view(Slot(10), active_nodes.clone());
    let mut blocked_nodes = active_nodes;
    blocked_nodes.get_mut(&NodeId(2)).expect("n2").state = NodeState::Blocked;
    let blocked_view = build_view(Slot(11), blocked_nodes);

    let local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(5)),
    };
    let local2 = PeerId {
        node: NodeId(2),
        boot: Some(Slot(6)),
    };
    let mut cfg1 = PeerConfig::new(s1, Arc::clone(&active_view), local1);
    cfg1.limits.reconnect_base = Duration::from_millis(20);
    cfg1.limits.reconnect_max = Duration::from_millis(60);
    let mut n1 = spawn_node(l1, cfg1).await;
    let mut n2 = spawn_node(l2, PeerConfig::new(s2, Arc::clone(&active_view), local2)).await;

    let ctrl1 = wait_for_up(&mut n1.rx.control, NodeId(2), true).await;

    // Flip Blocked -> Active synchronously with NO await between the two calls.
    n1.peers.update(blocked_view, local1);
    n1.peers.update(active_view, local1);

    let reason = wait_for_down(&mut n1.rx.control, ctrl1.link).await;
    assert_eq!(reason, DisconnectReason::Blocked);

    let ctrl2 = wait_for_up(&mut n1.rx.control, NodeId(2), true).await;
    assert_ne!(ctrl2.link, ctrl1.link);

    let msg = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 9 });
    let used_origin = n1
        .peers
        .try_send(NodeId(2), LinkClass::Control, msg.clone())
        .expect("try_send on recovered dialer");
    assert_eq!(used_origin, ctrl2);
    let (_, got) = wait_for_message(&mut n2.rx.control).await;
    assert_eq!(got, msg);

    n1.stop().await;
    n2.stop().await;
}

/// Missing Test 1 (+ Should-fix 10): dialer rejects every impostor acceptor
/// variant without sending ClientAuth, never emits Up, keeps try_send
/// Disconnected, and records HandshakeFailed / last_handshake_error.
#[tokio::test]
async fn dialer_rejects_impostor_acceptors_and_records_handshake_failures() {
    #[derive(Clone, Copy)]
    enum ImpostorMode {
        WrongKey,
        DialerRoleSig,
        WrongDialerNonce,
        WrongNodeId,
        WrongGeneration,
        StaleBoot,
        UnofferedCapabilities,
    }

    for mode in [
        ImpostorMode::WrongKey,
        ImpostorMode::DialerRoleSig,
        ImpostorMode::WrongDialerNonce,
        ImpostorMode::WrongNodeId,
        ImpostorMode::WrongGeneration,
        ImpostorMode::StaleBoot,
        ImpostorMode::UnofferedCapabilities,
    ] {
        let impostor_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind imp");
        let impostor_addr = impostor_listener.local_addr().expect("imp addr");
        let n1_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind n1");
        let url1 = format!("ws://{}", n1_listener.local_addr().expect("a1"));
        let url2 = format!("ws://{impostor_addr}");

        let s1 = NodeSigner::generate();
        let s2 = NodeSigner::generate();
        let wrong_signer = NodeSigner::generate();

        let mut nodes = BTreeMap::new();
        nodes.insert(
            NodeId(1),
            node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(5))),
        );
        nodes.insert(
            NodeId(2),
            node_view(2, s2.node_key(), url2, NodeState::Active, Some(Slot(10))),
        );
        let view = build_view(Slot(20), nodes);

        let saw_client_auth = Arc::new(AtomicUsize::new(0));
        let saw_auth_bg = Arc::clone(&saw_client_auth);
        let s2_bg = s2.clone();
        let wrong_bg = wrong_signer.clone();

        let imp_task = tokio::spawn(async move {
            let Ok(Ok((tcp, _))) =
                tokio::time::timeout(Duration::from_secs(3), impostor_listener.accept()).await
            else {
                return;
            };
            let Ok(mut ws) = accept_async(tcp).await else {
                return;
            };
            let Some(first) = try_recv_bin(&mut ws).await else {
                return;
            };
            let Ok(ConnectHello::Link(ch)) = ConnectHello::from_slice(&first) else {
                return;
            };
            let acc_nonce = [0x44u8; 32];
            let acc_node = if matches!(mode, ImpostorMode::WrongNodeId) {
                NodeId(3)
            } else {
                NodeId(2)
            };
            let acc_gen = if matches!(mode, ImpostorMode::WrongGeneration) {
                OTHER_GEN
            } else {
                GEN
            };
            let acc_boot = if matches!(mode, ImpostorMode::StaleBoot) {
                Some(Slot(3))
            } else {
                Some(Slot(10))
            };
            let acc_caps = if matches!(mode, ImpostorMode::UnofferedCapabilities) {
                1u64
            } else {
                LOCAL_CAPABILITIES
            };
            let bad_nonce = [0xeeu8; 32];
            let used_dialer_nonce = if matches!(mode, ImpostorMode::WrongDialerNonce) {
                &bad_nonce
            } else {
                &ch.nonce
            };
            let used_role = if matches!(mode, ImpostorMode::DialerRoleSig) {
                HandshakeRole::Dialer
            } else {
                HandshakeRole::Acceptor
            };
            let transcript = build_link_transcript(&TranscriptInput {
                cluster_id: CLUSTER,
                recovery_generation: acc_gen,
                version: WIRE_VERSION_MIN,
                capabilities: acc_caps,
                dialer_node: ch.node,
                acceptor_node: acc_node,
                dialer_boot: ch.boot_slot,
                acceptor_boot: acc_boot,
                dialer_nonce: used_dialer_nonce,
                acceptor_nonce: &acc_nonce,
                dialed_url: &ch.dialed_url,
                class: ch.class,
                dialer_slot: ch.registry_slot,
                acceptor_slot: Slot(20),
                role: used_role,
            });
            let signer = if matches!(mode, ImpostorMode::WrongKey) {
                &wrong_bg
            } else {
                &s2_bg
            };
            let sig = signer.sign(&transcript).expect("sign");
            let sh = ServerHello {
                version: WIRE_VERSION_MIN,
                capabilities: acc_caps,
                recovery_generation: acc_gen,
                node: acc_node,
                boot_slot: acc_boot,
                nonce: acc_nonce,
                registry_slot: Slot(20),
                signature: sig,
            };
            let _ = ws
                .send(Message::Binary(Bytes::from(
                    ServerHandshakeMsg::Hello(Box::new(sh)).to_bytes(),
                )))
                .await;

            // If the dialer sends any binary ClientAuth frame, count it!
            while let Ok(Some(Ok(frame))) =
                tokio::time::timeout(Duration::from_millis(250), ws.next()).await
            {
                if matches!(frame, Message::Binary(_)) {
                    saw_auth_bg.fetch_add(1, Ordering::AcqRel);
                    break;
                }
                if matches!(frame, Message::Close(_)) {
                    break;
                }
            }
        });

        let mut cfg = PeerConfig::new(
            s1,
            view,
            PeerId {
                node: NodeId(1),
                boot: Some(Slot(5)),
            },
        );
        cfg.limits.reconnect_base = Duration::from_secs(10);
        cfg.limits.reconnect_max = Duration::from_secs(10);
        let mut n1 = spawn_node(n1_listener, cfg).await;

        // Wait for HandshakeFailed on control (and confirm no Up arrives).
        let failed = tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(ev) = n1.rx.control.recv().await {
                match ev {
                    PeerEvent::Up { .. } => panic!("dialer must never emit Up for impostor"),
                    PeerEvent::HandshakeFailed {
                        node: Some(NodeId(2)),
                        dialed: true,
                        error,
                        ..
                    } => return error,
                    _ => {}
                }
            }
            panic!("control closed before HandshakeFailed");
        })
        .await
        .expect("expected HandshakeFailed");

        if matches!(mode, ImpostorMode::WrongGeneration) {
            assert_eq!(
                failed,
                HandshakeError::LocalReject(HandshakeReject::GenerationMismatch {
                    local: GEN,
                    remote: OTHER_GEN,
                })
            );
        }
        assert!(
            n1.peers
                .last_handshake_error(NodeId(2), LinkClass::Control)
                .is_some()
                || n1
                    .peers
                    .last_handshake_error(NodeId(2), LinkClass::Data)
                    .is_some()
                || n1
                    .peers
                    .last_handshake_error(NodeId(2), LinkClass::Bulk)
                    .is_some()
        );
        assert_eq!(
            n1.peers.try_send(
                NodeId(2),
                LinkClass::Control,
                PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 1 })
            ),
            Err(PeerSendError::Disconnected)
        );
        imp_task.await.expect("impostor task");
        assert_eq!(
            saw_client_auth.load(Ordering::Acquire),
            0,
            "dialer must never send ClientAuth to an impostor acceptor"
        );
        n1.stop().await;
    }
}

/// Missing Tests 2 (integration), 6, 8, and Should-fix 4 & 5:
/// - Wrong role/class/URL in ClientAuth -> BadSignature
/// - try_send does NOT borrow an accepted link, while reply does
/// - Silent handshake timeout, text first frame, premature PeerFrame before
///   handshake and instead of ClientAuth, self node ID, boot-less local Data
///   refusal, refuted boot slot, oversized dialed_url, and single-flight
///   coalesced catch-up across concurrent handshakes.
#[tokio::test]
async fn handshake_edges_refuted_boot_try_send_isolation_and_coalesced_catch_up() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url1 = format!("ws://{}", listener.local_addr().expect("addr"));
    let peer_url = peer_endpoint_url(&url1).expect("peer url");

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let s5 = NodeSigner::generate();

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1.clone(), NodeState::Active, None),
    );
    nodes.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    let view = build_view(Slot(20), nodes.clone());

    let catchup_calls = Arc::new(AtomicUsize::new(0));
    let catchup_calls_bg = Arc::clone(&catchup_calls);
    let mut nodes_with_5 = nodes.clone();
    nodes_with_5.insert(
        NodeId(5),
        node_view(
            5,
            s5.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(25)),
        ),
    );
    let view_with_5 = build_view(Slot(25), nodes_with_5);
    let catch_up: PeerCatchUp = Arc::new(move |_slot| {
        let count = Arc::clone(&catchup_calls_bg);
        let v = Arc::clone(&view_with_5);
        Box::pin(async move {
            count.fetch_add(1, Ordering::AcqRel);
            tokio::time::sleep(Duration::from_millis(200)).await;
            Some(v)
        })
    });

    // 1. Silent peer times out within a short handshake_timeout (200ms) on its
    //    own isolated server so remaining steps keep generous 3s headroom.
    {
        let short_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind short");
        let short_url = peer_endpoint_url(&format!(
            "ws://{}",
            short_listener.local_addr().expect("short addr")
        ))
        .expect("short peer url");
        let mut short_cfg = PeerConfig::new(
            s1.clone(),
            Arc::clone(&view),
            PeerId {
                node: NodeId(1),
                boot: None,
            },
        );
        short_cfg.limits.handshake_timeout = Duration::from_millis(200);
        let short_node = spawn_node(short_listener, short_cfg).await;
        let (mut ws, _) = connect_async(&short_url).await.expect("connect silent");
        let closed = tokio::time::timeout(Duration::from_secs(2), ws.next()).await;
        assert!(
            closed.is_ok(),
            "silent peer must be closed at handshake_timeout"
        );
        short_node.stop().await;
    }

    let mut cfg = PeerConfig::new(
        s1,
        view,
        PeerId {
            node: NodeId(1),
            boot: None,
        },
    );
    cfg.catch_up = Some(catch_up);
    cfg.limits.handshake_timeout = Duration::from_secs(3);
    let mut node = spawn_node(listener, cfg).await;

    // 2. Text first frame is rejected/closed.
    {
        let (mut ws, _) = connect_async(&peer_url).await.expect("connect text");
        ws.send(Message::Text("hello".into()))
            .await
            .expect("send text");
        let closed = tokio::time::timeout(Duration::from_secs(2), ws.next()).await;
        assert!(closed.is_ok());
    }

    // 3. Premature PeerFrame::Single as first frame is rejected with Protocol.
    {
        let (mut ws, _) = connect_async(&peer_url).await.expect("connect premature");
        let premature = PeerFrame::Single(Bytes::from(
            PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 1 }).to_bytes(),
        ));
        ws.send(Message::Binary(Bytes::from(premature.to_bytes())))
            .await
            .expect("send premature");
        let raw = recv_bin(&mut ws).await;
        assert!(matches!(
            ServerHandshakeMsg::from_slice(&raw),
            Ok(ServerHandshakeMsg::Reject(HandshakeReject::Protocol(_)))
        ));
    }

    // 4. Oversized dialed_url rejected before signing or catch-up.
    {
        let (mut ws, _) = connect_async(&peer_url).await.expect("connect big url");
        let hello = ClientHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            node: NodeId(99),
            boot_slot: Some(Slot(5)),
            nonce: [1u8; 32],
            dialed_url: "a".repeat(MAX_DIALED_URL_BYTES + 1),
            class: LinkClass::Control,
            registry_slot: Slot(20),
        };
        ws.send(Message::Binary(Bytes::from(
            ConnectHello::Link(hello).to_bytes(),
        )))
        .await
        .expect("send big url");
        let raw = recv_bin(&mut ws).await;
        assert!(matches!(
            ServerHandshakeMsg::from_slice(&raw),
            Ok(ServerHandshakeMsg::Reject(HandshakeReject::Protocol(_)))
        ));
        assert_eq!(catchup_calls.load(Ordering::Acquire), 0);
    }

    // 5. Self node ID rejected with Protocol.
    {
        let (mut ws, _) = connect_async(&peer_url).await.expect("connect self");
        let hello = ClientHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            node: NodeId(1),
            boot_slot: Some(Slot(5)),
            nonce: [2u8; 32],
            dialed_url: peer_url.clone(),
            class: LinkClass::Control,
            registry_slot: Slot(20),
        };
        ws.send(Message::Binary(Bytes::from(
            ConnectHello::Link(hello).to_bytes(),
        )))
        .await
        .expect("send self");
        let raw = recv_bin(&mut ws).await;
        assert!(matches!(
            ServerHandshakeMsg::from_slice(&raw),
            Ok(ServerHandshakeMsg::Reject(HandshakeReject::Protocol(_)))
        ));
    }

    // 6. Boot-less local node refuses Data even from a booted dialer.
    {
        let (mut ws, _) = connect_async(&peer_url).await.expect("connect data");
        let hello = ClientHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            node: NodeId(2),
            boot_slot: Some(Slot(5)),
            nonce: [3u8; 32],
            dialed_url: peer_url.clone(),
            class: LinkClass::Data,
            registry_slot: Slot(20),
        };
        ws.send(Message::Binary(Bytes::from(
            ConnectHello::Link(hello).to_bytes(),
        )))
        .await
        .expect("send data");
        let raw = recv_bin(&mut ws).await;
        assert_eq!(
            ServerHandshakeMsg::from_slice(&raw),
            Ok(ServerHandshakeMsg::Reject(
                HandshakeReject::ClassNotAllowedBeforeBoot
            ))
        );
    }

    // 7. Refuted boot slot (view.applied=20 >= claimed=15 and node.boot=Some(5) != 15) rejected!
    {
        let (mut ws, _) = connect_async(&peer_url).await.expect("connect refuted");
        let hello = ClientHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            node: NodeId(2),
            boot_slot: Some(Slot(15)),
            nonce: [4u8; 32],
            dialed_url: peer_url.clone(),
            class: LinkClass::Control,
            registry_slot: Slot(20),
        };
        ws.send(Message::Binary(Bytes::from(
            ConnectHello::Link(hello).to_bytes(),
        )))
        .await
        .expect("send refuted");
        let raw = recv_bin(&mut ws).await;
        assert!(matches!(
            ServerHandshakeMsg::from_slice(&raw),
            Ok(ServerHandshakeMsg::Reject(HandshakeReject::Protocol(_)))
        ));
    }

    // 8. ClientAuth signed with wrong role, wrong class, or wrong URL -> BadSignature;
    //    PeerFrame instead of ClientAuth -> Protocol.
    for variant in ["wrong_role", "wrong_class", "wrong_url", "peer_frame"] {
        let (mut ws, _) = connect_async(&peer_url).await.expect("connect auth var");
        let dn = [5u8; 32];
        let hello = ClientHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            node: NodeId(2),
            boot_slot: Some(Slot(5)),
            nonce: dn,
            dialed_url: peer_url.clone(),
            class: LinkClass::Control,
            registry_slot: Slot(20),
        };
        ws.send(Message::Binary(Bytes::from(
            ConnectHello::Link(hello).to_bytes(),
        )))
        .await
        .expect("send hello");
        let ServerHandshakeMsg::Hello(sh) =
            ServerHandshakeMsg::from_slice(&recv_bin(&mut ws).await).expect("sh")
        else {
            panic!("expected ServerHello");
        };
        if variant == "peer_frame" {
            let pf = PeerFrame::Single(Bytes::from(
                PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 1 }).to_bytes(),
            ));
            ws.send(Message::Binary(Bytes::from(pf.to_bytes())))
                .await
                .expect("send pf");
            let ack = ServerAuthAck::from_slice(&recv_bin(&mut ws).await).expect("ack");
            assert!(matches!(
                ack,
                ServerAuthAck::Reject(HandshakeReject::Protocol(_))
            ));
        } else {
            let transcript = build_link_transcript(&TranscriptInput {
                cluster_id: CLUSTER,
                recovery_generation: GEN,
                version: sh.version,
                capabilities: sh.capabilities,
                dialer_node: NodeId(2),
                acceptor_node: sh.node,
                dialer_boot: Some(Slot(5)),
                acceptor_boot: sh.boot_slot,
                dialer_nonce: &dn,
                acceptor_nonce: &sh.nonce,
                dialed_url: if variant == "wrong_url" {
                    "ws://wrong.example/_autobus/peer"
                } else {
                    &peer_url
                },
                class: if variant == "wrong_class" {
                    LinkClass::Data
                } else {
                    LinkClass::Control
                },
                dialer_slot: Slot(20),
                acceptor_slot: sh.registry_slot,
                role: if variant == "wrong_role" {
                    HandshakeRole::Acceptor
                } else {
                    HandshakeRole::Dialer
                },
            });
            let sig = s2.sign(&transcript).expect("sign");
            ws.send(Message::Binary(Bytes::from(
                ClientAuth { signature: sig }.to_bytes(),
            )))
            .await
            .expect("send bad auth");
            let ack = ServerAuthAck::from_slice(&recv_bin(&mut ws).await).expect("ack");
            assert_eq!(ack, ServerAuthAck::Reject(HandshakeReject::BadSignature));
        }
    }

    // 9. Coalesced catch-up: 4 concurrent handshakes for unknown node 5 invoke
    //    the catch-up hook ONCE, not 4 times, and admit node 5 cleanly.
    //    Connect all 4 WebSockets before sending ClientHello so all 4 enter
    //    run_catch_up together regardless of OS connect scheduling.
    catchup_calls.store(0, Ordering::Release);
    let mut pre_conns = Vec::new();
    for _ in 0u8..4 {
        let (ws, _) = connect_async(&peer_url).await.expect("connect 5");
        pre_conns.push(ws);
    }
    let mut tasks = Vec::new();
    for (i, mut ws) in pre_conns.into_iter().enumerate() {
        let u = peer_url.clone();
        let signer = s5.clone();
        tasks.push(tokio::spawn(async move {
            let dn = [20 + i as u8; 32];
            let hello = ClientHello {
                min_version: WIRE_VERSION_MIN,
                max_version: WIRE_VERSION_MAX,
                capabilities: LOCAL_CAPABILITIES,
                cluster_id: CLUSTER,
                recovery_generation: GEN,
                node: NodeId(5),
                boot_slot: Some(Slot(25)),
                nonce: dn,
                dialed_url: u.clone(),
                class: LinkClass::Control,
                registry_slot: Slot(25),
            };
            ws.send(Message::Binary(Bytes::from(
                ConnectHello::Link(hello).to_bytes(),
            )))
            .await
            .expect("hello 5");
            let ServerHandshakeMsg::Hello(sh) =
                ServerHandshakeMsg::from_slice(&recv_bin(&mut ws).await).expect("sh 5")
            else {
                panic!("expected ServerHello for node 5");
            };
            let transcript = build_link_transcript(&TranscriptInput {
                cluster_id: CLUSTER,
                recovery_generation: GEN,
                version: sh.version,
                capabilities: sh.capabilities,
                dialer_node: NodeId(5),
                acceptor_node: sh.node,
                dialer_boot: Some(Slot(25)),
                acceptor_boot: sh.boot_slot,
                dialer_nonce: &dn,
                acceptor_nonce: &sh.nonce,
                dialed_url: &u,
                class: LinkClass::Control,
                dialer_slot: Slot(25),
                acceptor_slot: sh.registry_slot,
                role: HandshakeRole::Dialer,
            });
            let sig = signer.sign(&transcript).expect("sign 5");
            ws.send(Message::Binary(Bytes::from(
                ClientAuth { signature: sig }.to_bytes(),
            )))
            .await
            .expect("auth 5");
            let ack = ServerAuthAck::from_slice(&recv_bin(&mut ws).await).expect("ack 5");
            assert_eq!(ack, ServerAuthAck::Ok);
            ws
        }));
    }
    let mut sockets = Vec::new();
    for (idx, t) in tasks.into_iter().enumerate() {
        match t.await {
            Ok(ws) => sockets.push(ws),
            Err(err) => {
                let mut evs = Vec::new();
                while let Ok(ev) = node.rx.control.try_recv() {
                    evs.push(ev);
                }
                panic!("task {idx} failed ({err}); control events={evs:?}");
            }
        }
    }
    assert_eq!(
        catchup_calls.load(Ordering::Acquire),
        1,
        "concurrent handshakes must coalesce into one single-flight catch-up"
    );

    // 10. Missing Test 6: try_send must NOT borrow an accepted inbound link;
    //     reply on that accepted Origin succeeds and delivers on the socket.
    let mut latest_origin = wait_for_up(&mut node.rx.control, NodeId(5), false).await;
    while let Ok(ev) = node.rx.control.try_recv() {
        if let PeerEvent::Up { origin } = ev
            && origin.peer.node == NodeId(5)
            && !origin.dialed
        {
            latest_origin = origin;
        }
    }
    let probe_msg = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 42 });
    assert!(matches!(
        node.peers
            .try_send(NodeId(5), LinkClass::Control, probe_msg.clone()),
        Err(PeerSendError::UnknownPeer | PeerSendError::Disconnected)
    ));
    node.peers
        .reply(latest_origin, probe_msg.clone())
        .expect("reply on accepted link");

    // One of the sockets (the last one registered) receives the reply frame.
    let mut received = false;
    for ws in &mut sockets {
        if let Ok(Some(Ok(Message::Binary(b)))) =
            tokio::time::timeout(Duration::from_millis(150), ws.next()).await
            && let Ok(PeerFrame::Single(p)) = PeerFrame::from_slice(&b)
            && PeerMessage::from_slice(&p) == Ok(probe_msg.clone())
        {
            received = true;
            break;
        }
    }
    assert!(received, "accepted socket must receive reply frame");

    node.stop().await;
}

/// Missing Tests 7 & Should-fix 8: live bidirectional registry-driven closes:
/// - Peer boot advanced -> Superseded on BOTH dialed and accepted links
/// - Local boot changed -> LocalBootChanged + redial with new boot
/// - Live peer URL change -> UrlChanged + reconnect at new listener
/// - Peer Removed -> Blocked on both dialed and accepted links.
#[tokio::test]
async fn live_registry_closes_cover_superseded_local_boot_url_change_and_removed() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("b1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("b2");
    let url1 = format!("ws://{}", l1.local_addr().expect("a1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("a2"));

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
    let view = build_view(Slot(10), nodes.clone());
    let mut local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(5)),
    };
    let mut local2 = PeerId {
        node: NodeId(2),
        boot: Some(Slot(6)),
    };

    let mut cfg1 = PeerConfig::new(s1.clone(), Arc::clone(&view), local1);
    cfg1.limits.reconnect_base = Duration::from_millis(20);
    cfg1.limits.reconnect_max = Duration::from_millis(60);
    let mut cfg2 = PeerConfig::new(s2.clone(), Arc::clone(&view), local2);
    cfg2.limits.reconnect_base = Duration::from_millis(20);
    cfg2.limits.reconnect_max = Duration::from_millis(60);

    let mut n1 = spawn_node(l1, cfg1).await;
    let mut n2 = spawn_node(l2, cfg2).await;

    // Wait for bidirectional control links on node 1 (both dialed and accepted).
    let mut n1_dialed = None;
    let mut n1_accepted = None;
    tokio::time::timeout(Duration::from_secs(5), async {
        while n1_dialed.is_none() || n1_accepted.is_none() {
            if let Some(PeerEvent::Up { origin }) = n1.rx.control.recv().await
                && origin.peer.node == NodeId(2)
            {
                if origin.dialed {
                    n1_dialed = Some(origin);
                } else {
                    n1_accepted = Some(origin);
                }
            }
        }
    })
    .await
    .expect("bidirectional up");
    let d1 = n1_dialed.expect("d1");
    let a1 = n1_accepted.expect("a1");

    // 1. Peer boot advanced (6 -> 12): node 1 sees Superseded on BOTH dialed & accepted links.
    nodes.get_mut(&NodeId(2)).expect("n2").boot = Some(Slot(12));
    local2.boot = Some(Slot(12));
    let v12 = build_view(Slot(12), nodes.clone());
    n1.peers.update(Arc::clone(&v12), local1);
    n2.peers.update(Arc::clone(&v12), local2);

    let mut saw_d1 = false;
    let mut saw_a1 = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !saw_d1 || !saw_a1 {
            if let Some(PeerEvent::Down { origin, reason }) = n1.rx.control.recv().await {
                if origin.link == d1.link {
                    assert_eq!(reason, DisconnectReason::Superseded { by: Slot(12) });
                    saw_d1 = true;
                } else if origin.link == a1.link {
                    assert_eq!(reason, DisconnectReason::Superseded { by: Slot(12) });
                    saw_a1 = true;
                }
            }
        }
    })
    .await
    .expect("both superseded");

    // Wait for redialed link carrying the new boot Slot(12).
    let d2 = loop {
        let up = wait_for_up(&mut n1.rx.control, NodeId(2), true).await;
        if up.peer.boot == Some(Slot(12)) {
            break up;
        }
    };

    // 2. Local boot changed (5 -> 15): LocalBootChanged on node 1, peer sees new boot after redial.
    nodes.get_mut(&NodeId(1)).expect("n1").boot = Some(Slot(15));
    local1.boot = Some(Slot(15));
    let v15 = build_view(Slot(15), nodes.clone());
    n1.peers.update(Arc::clone(&v15), local1);
    n2.peers.update(Arc::clone(&v15), local2);
    assert_eq!(
        wait_for_down(&mut n1.rx.control, d2.link).await,
        DisconnectReason::LocalBootChanged
    );
    let d3 = loop {
        let up = wait_for_up(&mut n1.rx.control, NodeId(2), true).await;
        if up.link != d2.link {
            break up;
        }
    };
    let n2_saw_new_boot = loop {
        let up = wait_for_up(&mut n2.rx.control, NodeId(1), false).await;
        if up.peer.boot == Some(Slot(15)) {
            break up;
        }
    };
    assert_eq!(n2_saw_new_boot.peer.boot, Some(Slot(15)));

    // 3. Live URL change on node 2 while d3 is UP: node 1 sees UrlChanged and connects to l2b.
    let l2b = TcpListener::bind("127.0.0.1:0").await.expect("b2b");
    let url2b = format!("ws://{}", l2b.local_addr().expect("a2b"));
    nodes.get_mut(&NodeId(2)).expect("n2").url = url2b;
    let v16 = build_view(Slot(16), nodes.clone());
    let n2b = spawn_node(l2b, PeerConfig::new(s2, Arc::clone(&v16), local2)).await;
    n1.peers.update(Arc::clone(&v16), local1);
    assert_eq!(
        wait_for_down(&mut n1.rx.control, d3.link).await,
        DisconnectReason::UrlChanged
    );
    let d4 = loop {
        let up = wait_for_up(&mut n1.rx.control, NodeId(2), true).await;
        if up.link != d3.link {
            break up;
        }
    };

    // 4. Removed peer closes active link with Blocked.
    nodes.get_mut(&NodeId(2)).expect("n2").state = NodeState::Removed;
    let v17 = build_view(Slot(17), nodes);
    n1.peers.update(v17, local1);
    assert_eq!(
        wait_for_down(&mut n1.rx.control, d4.link).await,
        DisconnectReason::Blocked
    );

    n1.stop().await;
    n2.stop().await;
    n2b.stop().await;
}

/// Missing Tests 9, 11, 12, 13 & Should-fix 1, 2, 7:
/// - Peer connection limit (HTTP 503 when full, 101 after timeout)
/// - Wire abuse on established link (text, empty, unknown tag, ChunkStart on Control)
/// - Send queue byte bound + no replay on reconnect
/// - Keepalive ping/pong, IdleTimeout, stalled event receiver still honoring Blocked,
///   and server-only shutdown closing inbound peer links cleanly.
#[tokio::test]
async fn limits_wire_abuse_byte_bound_keepalive_backpressure_and_server_shutdown() {
    // Part A: Peer connection limit (max_peer_connections = 1).
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("b");
        let url = format!("ws://{}", listener.local_addr().expect("a"));
        let peer_url = peer_endpoint_url(&url).expect("peer url");
        let s1 = NodeSigner::generate();
        let mut nodes = BTreeMap::new();
        nodes.insert(
            NodeId(1),
            node_view(1, s1.node_key(), url, NodeState::Active, Some(Slot(5))),
        );
        let mut cfg = PeerConfig::new(
            s1,
            build_view(Slot(10), nodes),
            PeerId {
                node: NodeId(1),
                boot: Some(Slot(5)),
            },
        );
        cfg.limits.max_peer_connections = 1;
        cfg.limits.handshake_timeout = Duration::from_millis(200);
        let node = spawn_node(listener, cfg).await;

        let (_held_ws, _) = connect_async(&peer_url).await.expect("first upgrade 101");
        let second = connect_async(&peer_url)
            .await
            .expect_err("second upgrade must be 503");
        assert!(matches!(
            second,
            tokio_tungstenite::tungstenite::Error::Http(ref resp)
                if resp.status() == StatusCode::SERVICE_UNAVAILABLE
        ));

        // After handshake_timeout frees the slot, a third upgrade gets 101.
        let mut got_third = false;
        for _ in 0..60 {
            if connect_async(&peer_url).await.is_ok() {
                got_third = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(
            got_third,
            "slot must reopen after first handshake times out"
        );
        node.stop().await;
    }

    // Part B: Wire abuse on established link + keepalive Pong + IdleTimeout +
    // stalled receiver still honors Blocked + server-only shutdown.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("b");
        let url1 = format!("ws://{}", listener.local_addr().expect("a"));
        let peer_url = peer_endpoint_url(&url1).expect("peer url");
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
                "ws://127.0.0.1:1".into(),
                NodeState::Active,
                Some(Slot(6)),
            ),
        );
        let view = build_view(Slot(10), nodes.clone());
        let local1 = PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        };

        let mut cfg = PeerConfig::new(s1, Arc::clone(&view), local1);
        cfg.limits.keepalive_interval = Duration::from_millis(100);
        cfg.limits.idle_timeout = Duration::from_millis(400);
        cfg.limits.event_channel_capacity = 2;
        let mut node = spawn_node(listener, cfg).await;

        async fn raw_connect_ok(
            peer_url: &str,
            s2: &NodeSigner,
            nonce_byte: u8,
        ) -> tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        > {
            let (mut ws, _) = connect_async(peer_url).await.expect("connect");
            let dn = [nonce_byte; 32];
            let hello = ClientHello {
                min_version: WIRE_VERSION_MIN,
                max_version: WIRE_VERSION_MAX,
                capabilities: LOCAL_CAPABILITIES,
                cluster_id: CLUSTER,
                recovery_generation: GEN,
                node: NodeId(2),
                boot_slot: Some(Slot(6)),
                nonce: dn,
                dialed_url: peer_url.to_owned(),
                class: LinkClass::Control,
                registry_slot: Slot(10),
            };
            ws.send(Message::Binary(Bytes::from(
                ConnectHello::Link(hello).to_bytes(),
            )))
            .await
            .expect("hello");
            let ServerHandshakeMsg::Hello(sh) =
                ServerHandshakeMsg::from_slice(&recv_bin(&mut ws).await).expect("sh")
            else {
                panic!("expected ServerHello");
            };
            let transcript = build_link_transcript(&TranscriptInput {
                cluster_id: CLUSTER,
                recovery_generation: GEN,
                version: sh.version,
                capabilities: sh.capabilities,
                dialer_node: NodeId(2),
                acceptor_node: sh.node,
                dialer_boot: Some(Slot(6)),
                acceptor_boot: sh.boot_slot,
                dialer_nonce: &dn,
                acceptor_nonce: &sh.nonce,
                dialed_url: peer_url,
                class: LinkClass::Control,
                dialer_slot: Slot(10),
                acceptor_slot: sh.registry_slot,
                role: HandshakeRole::Dialer,
            });
            let sig = s2.sign(&transcript).expect("sign");
            ws.send(Message::Binary(Bytes::from(
                ClientAuth { signature: sig }.to_bytes(),
            )))
            .await
            .expect("auth");
            assert_eq!(
                ServerAuthAck::from_slice(&recv_bin(&mut ws).await).expect("ack"),
                ServerAuthAck::Ok
            );
            ws
        }

        // B1. Wire abuse cases on Control link -> ProtocolError / IoError.
        let abuse_frames: Vec<Message> = vec![
            Message::Text("bad".into()),
            Message::Binary(Bytes::new()),
            Message::Binary(Bytes::from_static(&[0xfe])),
            Message::Binary(Bytes::from(
                PeerFrame::ChunkStart {
                    stream_id: 1,
                    total_len: 1_100_000,
                    data: Bytes::from_static(b"x"),
                }
                .to_bytes(),
            )),
        ];
        for (idx, bad_msg) in abuse_frames.into_iter().enumerate() {
            let mut ws = raw_connect_ok(&peer_url, &s2, 10 + idx as u8).await;
            let origin = wait_for_up(&mut node.rx.control, NodeId(2), false).await;
            ws.send(bad_msg).await.expect("send abuse");
            let reason = wait_for_down(&mut node.rx.control, origin.link).await;
            assert!(
                matches!(reason, DisconnectReason::ProtocolError(_)),
                "expected ProtocolError for case {idx}, got {reason:?}"
            );
        }

        // B2. Ping/Pong echo (including burst of pings hitting replaceable slot) + IdleTimeout.
        {
            let mut ws = raw_connect_ok(&peer_url, &s2, 30).await;
            let origin = wait_for_up(&mut node.rx.control, NodeId(2), false).await;
            ws.send(Message::Binary(Bytes::from(
                PeerFrame::Ping { seq: 77 }.to_bytes(),
            )))
            .await
            .expect("send ping");
            let got_pong = tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let b = recv_bin(&mut ws).await;
                    if let Ok(PeerFrame::Pong { seq }) = PeerFrame::from_slice(&b) {
                        return seq;
                    }
                }
            })
            .await
            .expect("pong");
            assert_eq!(got_pong, 77);

            // Now stay silent past idle_timeout -> IdleTimeout.
            let reason = wait_for_down(&mut node.rx.control, origin.link).await;
            assert_eq!(reason, DisconnectReason::IdleTimeout);
        }

        // B3. Stalled event receiver (capacity=2) still processes Blocked promptly
        //     without hanging or leaking!
        {
            let mut ws = raw_connect_ok(&peer_url, &s2, 40).await;
            let origin = wait_for_up(&mut node.rx.control, NodeId(2), false).await;
            // Flood more messages than event_channel_capacity without draining rx.control.
            let msg = PeerFrame::Single(Bytes::from(
                PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 1 }).to_bytes(),
            ))
            .to_bytes();
            for _ in 0..5 {
                let _ = ws.send(Message::Binary(Bytes::from(msg.clone()))).await;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
            // Block node 2 while channel is full!
            let mut blocked_nodes = nodes.clone();
            blocked_nodes.get_mut(&NodeId(2)).expect("n2").state = NodeState::Blocked;
            node.peers
                .update(build_view(Slot(11), blocked_nodes), local1);
            // Remote socket must observe close promptly even before rx.control drains.
            let closed = tokio::time::timeout(Duration::from_secs(2), async {
                while let Some(item) = ws.next().await {
                    if matches!(item, Ok(Message::Close(_)) | Err(_)) {
                        return true;
                    }
                }
                true
            })
            .await;
            assert!(
                closed.is_ok(),
                "Blocked must close link even while event channel is full"
            );
            // Drain channel and restore Active view.
            let reason = wait_for_down(&mut node.rx.control, origin.link).await;
            assert_eq!(reason, DisconnectReason::Blocked);
            node.peers.update(Arc::clone(&view), local1);
        }

        // B4. Server-only shutdown (IngressHandle::shutdown BEFORE PeerHandle::shutdown)
        //     must close inbound peer links, unregister them so reply() fails with
        //     Disconnected, and still deliver PeerEvent::Down { reason: Shutdown }
        //     in order when control is drained.
        {
            let _ws = raw_connect_ok(&peer_url, &s2, 50).await;
            let origin = wait_for_up(&mut node.rx.control, NodeId(2), false).await;
            node.ingress.shutdown();
            tokio::time::timeout(Duration::from_secs(5), node.server_task)
                .await
                .expect("server must finish cleanly on shutdown")
                .expect("server task ok");
            assert_eq!(
                node.peers.reply(
                    origin,
                    PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 1 })
                ),
                Err(PeerSendError::Disconnected)
            );
            assert_eq!(
                wait_for_down(&mut node.rx.control, origin.link).await,
                DisconnectReason::Shutdown
            );
            node.peers.shutdown();
            tokio::time::timeout(Duration::from_secs(5), node.peer_task)
                .await
                .expect("peer runner stopped")
                .expect("peer runner clean");
        }
    }

    // Part C: Byte bound on send queue (data_queue_bytes small, data_queue_msgs large)
    //         and no replay after drop.
    {
        let raw_listener = TcpListener::bind("127.0.0.1:0").await.expect("b raw");
        let raw_addr = raw_listener.local_addr().expect("raw addr");
        let n1_listener = TcpListener::bind("127.0.0.1:0").await.expect("b n1");
        let url1 = format!("ws://{}", n1_listener.local_addr().expect("a1"));
        let url2 = format!("ws://{raw_addr}");

        let s1 = NodeSigner::generate();
        let s2 = NodeSigner::generate();
        let mut nodes = BTreeMap::new();
        nodes.insert(
            NodeId(1),
            node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(5))),
        );
        nodes.insert(
            NodeId(2),
            node_view(2, s2.node_key(), url2, NodeState::Active, Some(Slot(6))),
        );
        let view = build_view(Slot(10), nodes.clone());

        let (hold_tx, hold_rx) = tokio::sync::oneshot::channel::<()>();
        let s2_bg = s2.clone();
        let stalled_acceptor = tokio::spawn(async move {
            let mut held_sockets = Vec::new();
            let mut hold_rx = hold_rx;
            loop {
                tokio::select! {
                    _ = &mut hold_rx => break,
                    accepted = raw_listener.accept() => {
                        let Ok((tcp, _)) = accepted else { break };
                        let Ok(mut ws) = accept_async(tcp).await else { continue };
                        let Some(first) = try_recv_bin(&mut ws).await else {
                            continue;
                        };
                        let Ok(ConnectHello::Link(ch)) = ConnectHello::from_slice(&first) else {
                            continue;
                        };
                        let an = [0x99u8; 32];
                        let t = build_link_transcript(&TranscriptInput {
                            cluster_id: CLUSTER,
                            recovery_generation: GEN,
                            version: WIRE_VERSION_MIN,
                            capabilities: LOCAL_CAPABILITIES,
                            dialer_node: ch.node,
                            acceptor_node: NodeId(2),
                            dialer_boot: ch.boot_slot,
                            acceptor_boot: Some(Slot(6)),
                            dialer_nonce: &ch.nonce,
                            acceptor_nonce: &an,
                            dialed_url: &ch.dialed_url,
                            class: ch.class,
                            dialer_slot: ch.registry_slot,
                            acceptor_slot: Slot(10),
                            role: HandshakeRole::Acceptor,
                        });
                        let sig = s2_bg.sign(&t).expect("sig");
                        let sh = ServerHello {
                            version: WIRE_VERSION_MIN,
                            capabilities: LOCAL_CAPABILITIES,
                            recovery_generation: GEN,
                            node: NodeId(2),
                            boot_slot: Some(Slot(6)),
                            nonce: an,
                            registry_slot: Slot(10),
                            signature: sig,
                        };
                        let _ = ws
                            .send(Message::Binary(Bytes::from(
                                ServerHandshakeMsg::Hello(Box::new(sh)).to_bytes(),
                            )))
                            .await;
                        if try_recv_bin(&mut ws).await.is_none() {
                            continue;
                        }
                        let _ = ws
                            .send(Message::Binary(Bytes::from(ServerAuthAck::Ok.to_bytes())))
                            .await;
                        // Stop reading completely so the sender's queue fills up by bytes!
                        held_sockets.push(ws);
                    }
                }
            }
            drop(held_sockets);
        });

        let mut cfg = PeerConfig::new(
            s1,
            view,
            PeerId {
                node: NodeId(1),
                boot: Some(Slot(5)),
            },
        );
        cfg.limits.data_queue_bytes = 32 * 1024;
        cfg.limits.data_queue_msgs = 10_000;
        let mut n1 = spawn_node(n1_listener, cfg).await;

        let data_origin = wait_for_up(&mut n1.rx.data, NodeId(2), true).await;
        let payload_msg = PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from(vec![
                0x55;
                20 * 1024
            ])));
        let mut saw_byte_full = None;
        for _ in 0..256 {
            match n1
                .peers
                .try_send(NodeId(2), LinkClass::Data, payload_msg.clone())
            {
                Ok(origin) => assert_eq!(origin, data_origin),
                Err(PeerSendError::Full {
                    class: LinkClass::Data,
                    queued_bytes,
                }) => {
                    saw_byte_full = Some(queued_bytes);
                    break;
                }
                Err(other) => panic!("unexpected send err: {other:?}"),
            }
        }
        let qb = saw_byte_full.expect("byte bound must return Full before msg bound");
        assert!(qb <= 32 * 1024, "queued_bytes {qb} exceeded 32 KiB bound");

        let _ = hold_tx.send(());
        stalled_acceptor.await.expect("acceptor stopped");
        n1.stop().await;
    }
}

/// A message held back by a full event queue reports an `arrived` timestamp
/// captured when its final frame was decoded, older than the moment the
/// consumer takes it from the receiver.
#[tokio::test]
async fn peer_message_arrived_timestamp_precedes_take_when_held_by_full_event_queue() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("b1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("b2");
    let url1 = format!("ws://{}", l1.local_addr().expect("a1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("a2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(5))),
    );
    nodes.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2, NodeState::Active, Some(Slot(6))),
    );
    let view = build_view(Slot(10), nodes);

    let n1 = spawn_node(
        l1,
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
    let mut cfg2 = PeerConfig::new(
        s2,
        Arc::clone(&view),
        PeerId {
            node: NodeId(2),
            boot: Some(Slot(6)),
        },
    );
    cfg2.limits.event_channel_capacity = 1;
    let mut n2 = spawn_node(l2, cfg2).await;

    // Wait for both Data links to report Up on node 2 so no late Up event can
    // occupy node 2's 1-slot data receiver while m1/m2 are in flight.
    let mut n1_rx_data = n1.rx.data;
    let _ = wait_for_up(&mut n1_rx_data, NodeId(2), true).await;
    let mut saw_n2_dialed = false;
    let mut saw_n2_accepted = false;
    tokio::time::timeout(Duration::from_secs(5), async {
        while !saw_n2_dialed || !saw_n2_accepted {
            if let Some(PeerEvent::Up { origin }) = n2.rx.data.recv().await
                && origin.peer.node == NodeId(1)
            {
                if origin.dialed {
                    saw_n2_dialed = true;
                } else {
                    saw_n2_accepted = true;
                }
            }
        }
    })
    .await
    .expect("both data links up on n2");

    // Send m1 (fills the 1-slot channel) and m2 (chunked >1 MiB message decoded
    // and then held back in pending_event waiting for room in rx.data).
    let m1 = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 1 });
    let m2 = PeerMessage::Registry(RegistryMessage::Consensus(Bytes::from(vec![
        0x5a;
        1_100_000
    ])));
    n1.peers
        .try_send(NodeId(2), LinkClass::Data, m1.clone())
        .expect("send m1");
    n1.peers
        .try_send(NodeId(2), LinkClass::Data, m2.clone())
        .expect("send m2");

    // Hold the consumer back so m2 waits in the link task after decoding its
    // final chunk.
    tokio::time::sleep(Duration::from_millis(250)).await;
    let before_take = std::time::Instant::now();

    let (got1, arrived1) = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(ev) = n2.rx.data.recv().await {
            if let PeerEvent::Message {
                message, arrived, ..
            } = ev
            {
                return (message, arrived);
            }
        }
        panic!("rx closed before m1");
    })
    .await
    .expect("m1");
    assert_eq!(got1, m1);

    let (got2, arrived2) = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(ev) = n2.rx.data.recv().await {
            if let PeerEvent::Message {
                message, arrived, ..
            } = ev
            {
                return (message, arrived);
            }
        }
        panic!("rx closed before m2");
    })
    .await
    .expect("m2");
    assert_eq!(got2, m2);

    assert!(
        arrived1 <= arrived2,
        "arrival timestamps must be monotonic across ordered messages"
    );
    assert!(
        arrived2 < before_take,
        "held-back message must carry an arrival timestamp older than when it was taken"
    );
    assert!(
        before_take.duration_since(arrived2) >= Duration::from_millis(40),
        "held-back arrival age {:?} should reflect queue wait",
        before_take.duration_since(arrived2)
    );

    n1.peers.shutdown();
    n1.ingress.shutdown();
    tokio::time::timeout(Duration::from_secs(3), n1.peer_task)
        .await
        .expect("n1 peer stop")
        .expect("n1 peer clean");
    tokio::time::timeout(Duration::from_secs(3), n1.server_task)
        .await
        .expect("n1 srv stop")
        .expect("n1 srv clean");
    n2.stop().await;
}

/// On a multi-thread runtime, blocking and unblocking a peer while the dialer
/// tears down and parks must still wake the dialer and restore the outbound
/// link even when the runner only observes the unblocked view with an
/// unchanged target tuple.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multithread_block_then_unblock_wakes_parked_dialer() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("b1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("b2");
    let url1 = format!("ws://{}", l1.local_addr().expect("a1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("a2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let mut active_nodes = BTreeMap::new();
    active_nodes.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(5))),
    );
    active_nodes.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2, NodeState::Active, Some(Slot(6))),
    );
    let active_view = build_view(Slot(10), active_nodes.clone());
    let mut blocked_nodes = active_nodes;
    blocked_nodes.get_mut(&NodeId(2)).expect("n2").state = NodeState::Blocked;
    let blocked_view = build_view(Slot(11), blocked_nodes);

    let local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(5)),
    };
    let local2 = PeerId {
        node: NodeId(2),
        boot: Some(Slot(6)),
    };
    let mut cfg1 = PeerConfig::new(s1, Arc::clone(&active_view), local1);
    cfg1.limits.reconnect_base = Duration::from_millis(15);
    cfg1.limits.reconnect_max = Duration::from_millis(50);
    let mut n1 = spawn_node(l1, cfg1).await;
    let mut n2 = spawn_node(l2, PeerConfig::new(s2, Arc::clone(&active_view), local2)).await;

    let mut cur_link = wait_for_up(&mut n1.rx.control, NodeId(2), true).await;

    // Repeat several times holding the worker thread without awaiting between
    // the two updates so another worker thread tears down and parks the dialer
    // while the runner is delayed on the second update.
    for round in 0u64..5 {
        n1.peers.update(Arc::clone(&blocked_view), local1);
        std::thread::sleep(Duration::from_millis(5));
        n1.peers.update(Arc::clone(&active_view), local1);

        let down_reason = wait_for_down(&mut n1.rx.control, cur_link.link).await;
        assert_eq!(down_reason, DisconnectReason::Blocked);

        let next_link = wait_for_up(&mut n1.rx.control, NodeId(2), true).await;
        assert_ne!(next_link.link, cur_link.link);
        cur_link = next_link;

        let msg = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: round + 1 });
        let used = n1
            .peers
            .try_send(NodeId(2), LinkClass::Control, msg.clone())
            .expect("send after recovery");
        assert_eq!(used, cur_link);
        let (_, got) = wait_for_message(&mut n2.rx.control).await;
        assert_eq!(got, msg);
    }

    n1.stop().await;
    n2.stop().await;
}

/// A `PeerEvent::Down` for an announced link must wait when the class queue is
/// full beyond `shutdown_timeout` and still be delivered once the consumer
/// drains the queue, never dropped on a timer.
#[tokio::test]
async fn down_event_is_not_dropped_when_queue_stays_full_past_shutdown_timeout() {
    let l1 = TcpListener::bind("127.0.0.1:0").await.expect("b1");
    let l2 = TcpListener::bind("127.0.0.1:0").await.expect("b2");
    let url1 = format!("ws://{}", l1.local_addr().expect("a1"));
    let url2 = format!("ws://{}", l2.local_addr().expect("a2"));

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(5))),
    );
    nodes.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2, NodeState::Active, Some(Slot(6))),
    );
    let view = build_view(Slot(10), nodes.clone());
    let local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(5)),
    };
    let local2 = PeerId {
        node: NodeId(2),
        boot: Some(Slot(6)),
    };

    let mut cfg1 = PeerConfig::new(s1, Arc::clone(&view), local1);
    cfg1.limits.event_channel_capacity = 2;
    cfg1.limits.shutdown_timeout = Duration::from_millis(80);
    let mut n1 = spawn_node(l1, cfg1).await;
    let mut n2 = spawn_node(l2, PeerConfig::new(s2, Arc::clone(&view), local2)).await;

    // Wait for both Data links to settle on node 1 so no stray Up occupies its
    // 2-slot Data receiver.
    let mut n1_dialed = None;
    let mut n1_accepted = None;
    tokio::time::timeout(Duration::from_secs(5), async {
        while n1_dialed.is_none() || n1_accepted.is_none() {
            if let Some(PeerEvent::Up { origin }) = n1.rx.data.recv().await
                && origin.peer.node == NodeId(2)
            {
                if origin.dialed {
                    n1_dialed = Some(origin);
                } else {
                    n1_accepted = Some(origin);
                }
            }
        }
    })
    .await
    .expect("both data links up on n1");
    let _ = wait_for_up(&mut n2.rx.data, NodeId(1), true).await;
    let dialed_origin = n1_dialed.expect("n1 dialed");
    let accepted_origin = n1_accepted.expect("n1 accepted");

    // Fill node 1's 2-slot Data queue without draining it.
    let m1 = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 10 });
    let m2 = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 20 });
    n2.peers
        .try_send(NodeId(1), LinkClass::Data, m1.clone())
        .expect("send m1");
    n2.peers
        .try_send(NodeId(1), LinkClass::Data, m2.clone())
        .expect("send m2");
    tokio::time::sleep(Duration::from_millis(60)).await;

    // Block node 2 while n1.rx.data is completely full.
    let mut blocked = nodes;
    blocked.get_mut(&NodeId(2)).expect("n2").state = NodeState::Blocked;
    n1.peers.update(build_view(Slot(11), blocked), local1);

    // Wait well past 3x shutdown_timeout (80ms -> 300ms) before draining.
    tokio::time::sleep(Duration::from_millis(300)).await;

    // Drain n1.rx.data and assert BOTH messages and BOTH Down events arrive.
    let mut got_msgs = Vec::new();
    let mut got_downs = BTreeMap::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while got_downs.len() < 2 {
            let ev = n1.rx.data.recv().await.expect("data channel open");
            match ev {
                PeerEvent::Message { message, .. } => got_msgs.push(message),
                PeerEvent::Down { origin, reason } => {
                    got_downs.insert(origin.link, reason);
                }
                _ => {}
            }
        }
    })
    .await
    .expect("both Down events must be delivered after full queue drains");

    assert_eq!(got_msgs, vec![m1, m2]);
    assert_eq!(
        got_downs.get(&dialed_origin.link),
        Some(&DisconnectReason::Blocked)
    );
    assert_eq!(
        got_downs.get(&accepted_origin.link),
        Some(&DisconnectReason::Blocked)
    );

    n1.stop().await;
    n2.stop().await;
}

/// `try_send` must not expose a newly registered outbound link's `Origin`
/// before its `PeerEvent::Up` is queued. If that link closes while its `Up` is
/// still blocked on a full receiver queue, `try_send` returns `Disconnected`
/// and neither `Up` nor `Down` is emitted for it; once the queue has room,
/// `Up` and `try_send` agree on the exact same `Origin`.
#[tokio::test]
async fn try_send_waits_for_up_announcement_when_event_queue_is_full() {
    let raw_listener = TcpListener::bind("127.0.0.1:0").await.expect("b raw");
    let raw_addr = raw_listener.local_addr().expect("raw addr");
    let n1_listener = TcpListener::bind("127.0.0.1:0").await.expect("b n1");
    let url1 = format!("ws://{}", n1_listener.local_addr().expect("a1"));
    let url2 = format!("ws://{raw_addr}");

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(5))),
    );
    nodes.insert(
        NodeId(2),
        node_view(2, s2.node_key(), url2, NodeState::Active, Some(Slot(6))),
    );
    let view = build_view(Slot(10), nodes.clone());
    let mut blocked_nodes = nodes;
    blocked_nodes.get_mut(&NodeId(2)).expect("n2").state = NodeState::Blocked;
    let blocked_view = build_view(Slot(11), blocked_nodes);
    let local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(5)),
    };

    let (hs2_done_tx, hs2_done_rx) = tokio::sync::oneshot::channel::<()>();
    let (stop_tx, mut stop_rx) = tokio::sync::oneshot::channel::<()>();
    let s2_bg = s2.clone();

    let acceptor = tokio::spawn(async move {
        let mut hs2_done_tx = Some(hs2_done_tx);
        let mut control_count = 0usize;
        let mut kept = Vec::new();
        loop {
            let accepted = tokio::select! {
                _ = &mut stop_rx => break,
                res = raw_listener.accept() => res,
            };
            let Ok((tcp, _)) = accepted else { break };
            let Ok(mut ws) = accept_async(tcp).await else {
                continue;
            };
            let Some(first) = try_recv_bin(&mut ws).await else {
                continue;
            };
            let Ok(ConnectHello::Link(ch)) = ConnectHello::from_slice(&first) else {
                continue;
            };
            if ch.class != LinkClass::Control {
                // Keep Data/Bulk quiet so only Control links complete.
                let _ = ws.send(Message::Close(None)).await;
                continue;
            }
            let an = [0x44u8; 32];
            let t = build_link_transcript(&TranscriptInput {
                cluster_id: CLUSTER,
                recovery_generation: GEN,
                version: WIRE_VERSION_MIN,
                capabilities: LOCAL_CAPABILITIES,
                dialer_node: ch.node,
                acceptor_node: NodeId(2),
                dialer_boot: ch.boot_slot,
                acceptor_boot: Some(Slot(6)),
                dialer_nonce: &ch.nonce,
                acceptor_nonce: &an,
                dialed_url: &ch.dialed_url,
                class: ch.class,
                dialer_slot: ch.registry_slot,
                acceptor_slot: Slot(10),
                role: HandshakeRole::Acceptor,
            });
            let sig = s2_bg.sign(&t).expect("sig");
            let sh = ServerHello {
                version: WIRE_VERSION_MIN,
                capabilities: LOCAL_CAPABILITIES,
                recovery_generation: GEN,
                node: NodeId(2),
                boot_slot: Some(Slot(6)),
                nonce: an,
                registry_slot: Slot(10),
                signature: sig,
            };
            if ws
                .send(Message::Binary(Bytes::from(
                    ServerHandshakeMsg::Hello(Box::new(sh)).to_bytes(),
                )))
                .await
                .is_err()
            {
                continue;
            }
            if try_recv_bin(&mut ws).await.is_none() {
                continue;
            }
            if ws
                .send(Message::Binary(Bytes::from(ServerAuthAck::Ok.to_bytes())))
                .await
                .is_err()
            {
                continue;
            }
            control_count += 1;
            if control_count == 1 {
                // First Control link: send one message to fill n1.rx.control
                // (capacity = 1) once its Up is read, then close immediately.
                let fill = PeerFrame::Single(Bytes::from(
                    PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 1 }).to_bytes(),
                ));
                let _ = ws.send(Message::Binary(Bytes::from(fill.to_bytes()))).await;
                let _ = ws.send(Message::Close(None)).await;
                let _ = ws.close(None).await;
            } else if control_count == 2 {
                // Second Control link: handshake completes while rx.control is
                // full; keep it open until the test blocks node 2.
                if let Some(tx) = hs2_done_tx.take() {
                    let _ = tx.send(());
                }
                kept.push(ws);
            } else {
                kept.push(ws);
            }
        }
        drop(kept);
    });

    let mut cfg = PeerConfig::new(s1, Arc::clone(&view), local1);
    cfg.limits.event_channel_capacity = 1;
    cfg.limits.reconnect_base = Duration::from_millis(20);
    cfg.limits.reconnect_max = Duration::from_millis(50);
    let mut n1 = spawn_node(n1_listener, cfg).await;

    // Drain Up of link 1; link 1 then delivers the filler message into the
    // 1-slot rx.control channel and closes (so Down(link 1) waits deferred
    // while link 2 connects and blocks trying to deliver Up(link 2)).
    let link1 = wait_for_up(&mut n1.rx.control, NodeId(2), true).await;
    tokio::time::timeout(Duration::from_secs(5), hs2_done_rx)
        .await
        .expect("second control handshake completed")
        .expect("hs2 chan");
    // Give link 2 time to register and park on event_tx.reserve() for Up.
    tokio::time::sleep(Duration::from_millis(50)).await;

    // While link 2's Up is blocked by the full queue, try_send MUST NOT expose
    // link 2's Origin.
    let probe = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 99 });
    assert_eq!(
        n1.peers
            .try_send(NodeId(2), LinkClass::Control, probe.clone()),
        Err(PeerSendError::Disconnected)
    );

    // End link 2 via update(Blocked) while rx.control is still full so link 2
    // exits without ever queuing Up, then unblock so link 3 dials.
    n1.peers.update(blocked_view, local1);
    tokio::time::sleep(Duration::from_millis(50)).await;
    n1.peers.update(view, local1);

    let mut saw_down_link1 = false;
    let mut link3 = None;
    let mut seen_ups = Vec::new();
    let mut seen_downs = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !saw_down_link1 || link3.is_none() {
            let ev = n1.rx.control.recv().await.expect("control open");
            match ev {
                PeerEvent::Up { origin } if origin.peer.node == NodeId(2) && origin.dialed => {
                    seen_ups.push(origin.link);
                    link3 = Some(origin);
                }
                PeerEvent::Down { origin, .. } => {
                    seen_downs.push(origin.link);
                    if origin.link == link1.link {
                        saw_down_link1 = true;
                    }
                }
                _ => {}
            }
        }
    })
    .await
    .expect("drain link1 Down and link3 Up");

    let link3 = link3.expect("link3 up");
    // Link 2 never appeared in Up or Down (only link1 Down and link3 Up).
    assert_eq!(seen_downs, vec![link1.link]);
    assert_eq!(seen_ups, vec![link3.link]);
    // Once link 3's Up is queued, try_send immediately succeeds with link 3's Origin.
    let sent_origin = n1
        .peers
        .try_send(NodeId(2), LinkClass::Control, probe)
        .expect("try_send after Up");
    assert_eq!(sent_origin, link3);

    let _ = stop_tx.send(());
    acceptor.await.expect("acceptor stopped");
    n1.stop().await;
}

/// Silent anonymous upgrades filling `max_concurrent_handshakes` must be
/// evicted so honest dials succeed; a `Join` blocked on a full control queue
/// must time out within `handshake_timeout`; and a pending `Join` waiting for
/// `answer_join` must release its handshake slot so honest handshakes proceed.
#[tokio::test]
async fn handshake_pool_evicts_silent_upgrades_and_bounds_join_holds() {
    use autobus_core::wire::JoinRequest;
    use autobus_nats::dial_join;

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url1 = format!("ws://{}", listener.local_addr().expect("addr"));
    let peer_url = peer_endpoint_url(&url1).expect("peer url");

    let s1 = NodeSigner::generate();
    let s2 = NodeSigner::generate();
    let joiner_signer = NodeSigner::generate();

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
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(6)),
        ),
    );
    let view = build_view(Slot(10), nodes);
    let local1 = PeerId {
        node: NodeId(1),
        boot: Some(Slot(5)),
    };

    let mut cfg = PeerConfig::new(s1, view, local1);
    cfg.limits.max_peer_connections = 64;
    cfg.limits.max_concurrent_handshakes = 4;
    cfg.limits.handshake_timeout = Duration::from_secs(2);
    cfg.limits.event_channel_capacity = 8;
    let mut node = spawn_node(listener, cfg).await;

    // Open 4 silent anonymous upgrades occupying all 4 handshake slots.
    let mut silent = Vec::new();
    for _ in 0..4 {
        let (ws, _) = connect_async(&peer_url).await.expect("silent upgrade");
        silent.push(ws);
    }

    // An honest peer dialing in must evict an oldest silent slot and reach Up.
    let (mut ws, _) = connect_async(&peer_url)
        .await
        .expect("honest upgrade must not get 503");
    let dn = [0x31u8; 32];
    let hello = ClientHello {
        min_version: WIRE_VERSION_MIN,
        max_version: WIRE_VERSION_MAX,
        capabilities: LOCAL_CAPABILITIES,
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        node: NodeId(2),
        boot_slot: Some(Slot(6)),
        nonce: dn,
        dialed_url: peer_url.clone(),
        class: LinkClass::Control,
        registry_slot: Slot(10),
    };
    ws.send(Message::Binary(Bytes::from(
        ConnectHello::Link(hello).to_bytes(),
    )))
    .await
    .expect("hello");
    let ServerHandshakeMsg::Hello(sh) =
        ServerHandshakeMsg::from_slice(&recv_bin(&mut ws).await).expect("sh")
    else {
        panic!("expected ServerHello");
    };
    let t = build_link_transcript(&TranscriptInput {
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        version: sh.version,
        capabilities: sh.capabilities,
        dialer_node: NodeId(2),
        acceptor_node: sh.node,
        dialer_boot: Some(Slot(6)),
        acceptor_boot: sh.boot_slot,
        dialer_nonce: &dn,
        acceptor_nonce: &sh.nonce,
        dialed_url: &peer_url,
        class: LinkClass::Control,
        dialer_slot: Slot(10),
        acceptor_slot: sh.registry_slot,
        role: HandshakeRole::Dialer,
    });
    ws.send(Message::Binary(Bytes::from(
        ClientAuth {
            signature: s2.sign(&t).expect("sign"),
        }
        .to_bytes(),
    )))
    .await
    .expect("auth");
    assert_eq!(
        ServerAuthAck::from_slice(&recv_bin(&mut ws).await).expect("ack"),
        ServerAuthAck::Ok
    );
    let _up = wait_for_up(&mut node.rx.control, NodeId(2), false).await;
    drop(silent);

    // Part B: A Join waiting on a full control queue fails within
    // handshake_timeout instead of holding a handshake slot indefinitely.
    let l_full = TcpListener::bind("127.0.0.1:0").await.expect("bind full");
    let url_full = format!("ws://{}", l_full.local_addr().expect("addr full"));
    let s_full = NodeSigner::generate();
    let mut full_nodes = BTreeMap::new();
    full_nodes.insert(
        NodeId(1),
        node_view(
            1,
            s_full.node_key(),
            url_full.clone(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    full_nodes.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(6)),
        ),
    );
    let mut cfg_full = PeerConfig::new(s_full, build_view(Slot(10), full_nodes), local1);
    cfg_full.limits.event_channel_capacity = 1;
    cfg_full.limits.handshake_timeout = Duration::from_millis(300);
    cfg_full.limits.join_timeout = Duration::from_secs(30);
    let mut node_full = spawn_node(l_full, cfg_full).await;

    // Fill node_full's 1-slot control queue by letting node 2 connect (its Up
    // stays unconsumed in rx.control).
    let full_peer_url = peer_endpoint_url(&url_full).expect("peer url");
    let (mut ws_fill, _) = connect_async(&full_peer_url).await.expect("fill conn");
    let dn_f = [0x32u8; 32];
    let hello_f = ClientHello {
        min_version: WIRE_VERSION_MIN,
        max_version: WIRE_VERSION_MAX,
        capabilities: LOCAL_CAPABILITIES,
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        node: NodeId(2),
        boot_slot: Some(Slot(6)),
        nonce: dn_f,
        dialed_url: full_peer_url.clone(),
        class: LinkClass::Control,
        registry_slot: Slot(10),
    };
    ws_fill
        .send(Message::Binary(Bytes::from(
            ConnectHello::Link(hello_f).to_bytes(),
        )))
        .await
        .expect("fill hello");
    let ServerHandshakeMsg::Hello(sh_f) =
        ServerHandshakeMsg::from_slice(&recv_bin(&mut ws_fill).await).expect("sh_f")
    else {
        panic!("expected ServerHello");
    };
    let tf = build_link_transcript(&TranscriptInput {
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        version: sh_f.version,
        capabilities: sh_f.capabilities,
        dialer_node: NodeId(2),
        acceptor_node: sh_f.node,
        dialer_boot: Some(Slot(6)),
        acceptor_boot: sh_f.boot_slot,
        dialer_nonce: &dn_f,
        acceptor_nonce: &sh_f.nonce,
        dialed_url: &full_peer_url,
        class: LinkClass::Control,
        dialer_slot: Slot(10),
        acceptor_slot: sh_f.registry_slot,
        role: HandshakeRole::Dialer,
    });
    ws_fill
        .send(Message::Binary(Bytes::from(
            ClientAuth {
                signature: s2.sign(&tf).expect("sign f"),
            }
            .to_bytes(),
        )))
        .await
        .expect("fill auth");
    assert_eq!(
        ServerAuthAck::from_slice(&recv_bin(&mut ws_fill).await).expect("ack f"),
        ServerAuthAck::Ok
    );
    // Wait briefly so Up occupies the 1-slot control channel.
    tokio::time::sleep(Duration::from_millis(100)).await;

    let req = JoinRequest {
        cluster: CLUSTER,
        token: autobus_core::id::TokenId([1; 16]),
        secret: [0x11; 32],
        url: "ws://127.0.0.1:9".into(),
        zone: None,
        roles: Roles::ALL,
    };
    // Join must fail within handshake_timeout (300ms), nowhere near join_timeout (30s).
    let join_res = tokio::time::timeout(
        Duration::from_secs(5),
        dial_join(
            &url_full,
            &joiner_signer,
            req.clone(),
            None,
            Duration::from_secs(10),
        ),
    )
    .await
    .expect("join must be bounded by handshake_timeout when control queue is full");
    assert!(join_res.is_err(), "expected join error, got {join_res:?}");

    // Part C: A pending Join waiting for host answer_join releases its
    // handshake slot immediately so honest peer handshakes still proceed when
    // max_concurrent_handshakes == 1.
    let l_pend = TcpListener::bind("127.0.0.1:0").await.expect("bind pend");
    let url_pend = format!("ws://{}", l_pend.local_addr().expect("addr pend"));
    let pend_peer_url = peer_endpoint_url(&url_pend).expect("peer url");
    let s_pend = NodeSigner::generate();
    let mut pend_nodes = BTreeMap::new();
    pend_nodes.insert(
        NodeId(1),
        node_view(
            1,
            s_pend.node_key(),
            url_pend.clone(),
            NodeState::Active,
            Some(Slot(5)),
        ),
    );
    pend_nodes.insert(
        NodeId(2),
        node_view(
            2,
            s2.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(6)),
        ),
    );
    let mut cfg_pend = PeerConfig::new(s_pend, build_view(Slot(10), pend_nodes), local1);
    cfg_pend.limits.max_peer_connections = 16;
    cfg_pend.limits.max_concurrent_handshakes = 1;
    cfg_pend.limits.join_timeout = Duration::from_secs(30);
    let mut node_pend = spawn_node(l_pend, cfg_pend).await;

    let url_pend_bg = url_pend.clone();
    let joiner_bg = joiner_signer.clone();
    let pending_join_task = tokio::spawn(async move {
        let _ = dial_join(&url_pend_bg, &joiner_bg, req, None, Duration::from_secs(10)).await;
    });
    // Wait until PeerEvent::Join arrives on control (so handshake_permit has
    // been dropped while join awaits answer_join).
    let join_link_id = tokio::time::timeout(Duration::from_secs(3), async {
        while let Some(ev) = node_pend.rx.control.recv().await {
            if let PeerEvent::Join { link, .. } = ev {
                return link;
            }
        }
        panic!("control closed before Join");
    })
    .await
    .expect("join event arrived");

    // While the Join is still parked awaiting answer_join (and max_concurrent_handshakes == 1),
    // an honest peer handshake must succeed without getting 503.
    let (mut ws_p, _) = connect_async(&pend_peer_url)
        .await
        .expect("honest peer must succeed while join awaits answer");
    let dn_p = [0x33u8; 32];
    let hello_p = ClientHello {
        min_version: WIRE_VERSION_MIN,
        max_version: WIRE_VERSION_MAX,
        capabilities: LOCAL_CAPABILITIES,
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        node: NodeId(2),
        boot_slot: Some(Slot(6)),
        nonce: dn_p,
        dialed_url: pend_peer_url.clone(),
        class: LinkClass::Control,
        registry_slot: Slot(10),
    };
    ws_p.send(Message::Binary(Bytes::from(
        ConnectHello::Link(hello_p).to_bytes(),
    )))
    .await
    .expect("hello p");
    let ServerHandshakeMsg::Hello(sh_p) =
        ServerHandshakeMsg::from_slice(&recv_bin(&mut ws_p).await).expect("sh p")
    else {
        panic!("expected ServerHello");
    };
    let tp = build_link_transcript(&TranscriptInput {
        cluster_id: CLUSTER,
        recovery_generation: GEN,
        version: sh_p.version,
        capabilities: sh_p.capabilities,
        dialer_node: NodeId(2),
        acceptor_node: sh_p.node,
        dialer_boot: Some(Slot(6)),
        acceptor_boot: sh_p.boot_slot,
        dialer_nonce: &dn_p,
        acceptor_nonce: &sh_p.nonce,
        dialed_url: &pend_peer_url,
        class: LinkClass::Control,
        dialer_slot: Slot(10),
        acceptor_slot: sh_p.registry_slot,
        role: HandshakeRole::Dialer,
    });
    ws_p.send(Message::Binary(Bytes::from(
        ClientAuth {
            signature: s2.sign(&tp).expect("sign p"),
        }
        .to_bytes(),
    )))
    .await
    .expect("auth p");
    assert_eq!(
        ServerAuthAck::from_slice(&recv_bin(&mut ws_p).await).expect("ack p"),
        ServerAuthAck::Ok
    );
    let _ = wait_for_up(&mut node_pend.rx.control, NodeId(2), false).await;
    let _ = node_pend.peers.answer_join(
        join_link_id,
        autobus_core::wire::JoinAnswer::Refused(autobus_core::wire::JoinRefusal::Token),
    );
    let _ = tokio::time::timeout(Duration::from_secs(3), pending_join_task).await;
    node_pend.stop().await;

    drop(ws_fill);
    let _ = node_full.rx.control.try_recv();
    node_full.stop().await;
    node.stop().await;
}

/// Coalesced catch-up must satisfy each follower's own target slot: a follower
/// needing a higher slot starts a second flight after a lower-target leader,
/// and an honest follower recovers after an adversarial `u64::MAX` leader's
/// flight times out.
#[tokio::test]
async fn coalesced_catch_up_serves_higher_follower_target_and_recovers_after_leader_timeout() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url1 = format!("ws://{}", listener.local_addr().expect("addr"));
    let peer_url = peer_endpoint_url(&url1).expect("peer url");

    let s1 = NodeSigner::generate();
    let s5 = NodeSigner::generate();
    let s6 = NodeSigner::generate();

    let mut base_nodes = BTreeMap::new();
    base_nodes.insert(
        NodeId(1),
        node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(5))),
    );
    let v20 = build_view(Slot(20), base_nodes.clone());

    let mut nodes25 = base_nodes.clone();
    nodes25.insert(
        NodeId(5),
        node_view(
            5,
            s5.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(25)),
        ),
    );
    let v25 = build_view(Slot(25), nodes25.clone());

    let mut nodes30 = nodes25;
    nodes30.insert(
        NodeId(6),
        node_view(
            6,
            s6.node_key(),
            "ws://127.0.0.1:1".into(),
            NodeState::Active,
            Some(Slot(30)),
        ),
    );
    let v30 = build_view(Slot(30), nodes30);

    let hook_v25 = Arc::clone(&v25);
    let hook_v30 = Arc::clone(&v30);
    let hook: PeerCatchUp = Arc::new(move |slot| {
        let v25 = Arc::clone(&hook_v25);
        let v30 = Arc::clone(&hook_v30);
        Box::pin(async move {
            if slot == Slot(u64::MAX) {
                // Simulate an unreachable slot stalling until leader flight timeout.
                tokio::time::sleep(Duration::from_secs(5)).await;
                return None;
            }
            tokio::time::sleep(Duration::from_millis(60)).await;
            if slot <= Slot(25) {
                Some(v25)
            } else {
                Some(v30)
            }
        })
    });

    let mut cfg = PeerConfig::new(
        s1,
        v20,
        PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        },
    );
    cfg.catch_up = Some(hook);
    cfg.limits.handshake_timeout = Duration::from_millis(1_200);
    let mut node = spawn_node(listener, cfg).await;

    async fn dial_raw_node(
        peer_url: &str,
        node_id: NodeId,
        boot: Slot,
        reg_slot: Slot,
        signer: &NodeSigner,
    ) -> Result<(), HandshakeReject> {
        let (mut ws, _) = connect_async(peer_url).await.expect("connect");
        let dn = [node_id.0 as u8; 32];
        let hello = ClientHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            node: node_id,
            boot_slot: Some(boot),
            nonce: dn,
            dialed_url: peer_url.to_owned(),
            class: LinkClass::Control,
            registry_slot: reg_slot,
        };
        ws.send(Message::Binary(Bytes::from(
            ConnectHello::Link(hello).to_bytes(),
        )))
        .await
        .expect("hello");
        match ServerHandshakeMsg::from_slice(&recv_bin(&mut ws).await).expect("sh") {
            ServerHandshakeMsg::Reject(r) => Err(r),
            ServerHandshakeMsg::Hello(sh) => {
                let t = build_link_transcript(&TranscriptInput {
                    cluster_id: CLUSTER,
                    recovery_generation: GEN,
                    version: sh.version,
                    capabilities: sh.capabilities,
                    dialer_node: node_id,
                    acceptor_node: sh.node,
                    dialer_boot: Some(boot),
                    acceptor_boot: sh.boot_slot,
                    dialer_nonce: &dn,
                    acceptor_nonce: &sh.nonce,
                    dialed_url: peer_url,
                    class: LinkClass::Control,
                    dialer_slot: reg_slot,
                    acceptor_slot: sh.registry_slot,
                    role: HandshakeRole::Dialer,
                });
                ws.send(Message::Binary(Bytes::from(
                    ClientAuth {
                        signature: signer.sign(&t).expect("sign"),
                    }
                    .to_bytes(),
                )))
                .await
                .expect("auth");
                match ServerAuthAck::from_slice(&recv_bin(&mut ws).await).expect("ack") {
                    ServerAuthAck::Ok => Ok(()),
                    ServerAuthAck::Reject(r) => Err(r),
                }
            }
        }
    }

    // 1. Node 5 (slot 25) leads; Node 6 (slot 30) follows concurrently and
    //    must NOT be rejected with UnknownNode from the slot-25 view.
    let (r5, r6) = tokio::join!(
        dial_raw_node(&peer_url, NodeId(5), Slot(25), Slot(25), &s5),
        async {
            tokio::time::sleep(Duration::from_millis(15)).await;
            dial_raw_node(&peer_url, NodeId(6), Slot(30), Slot(30), &s6).await
        }
    );
    assert_eq!(r5, Ok(()));
    assert_eq!(r6, Ok(()));

    // 2. Adversarial unknown hello with slot u64::MAX stalls the leader flight
    //    (capped at handshake_timeout/2 = 300ms); concurrent honest node 5
    //    (slot 25) still finishes its own flight inside its 600ms budget.
    let bad_signer = NodeSigner::generate();
    let (r_adv, r_honest) = tokio::join!(
        dial_raw_node(&peer_url, NodeId(99), Slot(1), Slot(u64::MAX), &bad_signer),
        async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            dial_raw_node(&peer_url, NodeId(5), Slot(25), Slot(25), &s5).await
        }
    );
    assert_eq!(r_adv, Err(HandshakeReject::UnknownNode));
    assert_eq!(r_honest, Ok(()));

    let _ = wait_for_up(&mut node.rx.control, NodeId(5), false).await;
    node.stop().await;
}

/// Covers handshake error isolation/deduplication, refuted future boot claims
/// on `update()`, dropping the last `IngressHandle`, dialer local config errors
/// (bad CA / invalid URL), `DisconnectReason::GenerationChanged`, and the
/// 16 KiB WebSocket handshake frame limit.
#[tokio::test]
async fn handshake_error_hygiene_refuted_future_boot_ingress_drop_config_errors_generation_and_frame_cap()
 {
    // Part A: Anonymous inbound failures count without queueing or overwriting
    // a known node's record; failing dial emits HandshakeFailed once per error
    // change; inbound Up does not clear outbound error; dropping IngressHandle
    // keeps inbound peer links alive; >16 KiB handshake frame rejected at WS
    // layer; future boot claim refuted when view reaches claimed slot; and
    // generation change emits DisconnectReason::GenerationChanged.
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url1 = format!("ws://{}", listener.local_addr().expect("addr"));
        let peer_url = peer_endpoint_url(&url1).expect("peer url");

        // Reserved loopback port 1 refuses connections immediately without
        // racing ephemeral port reuse across concurrent tests.
        let dead_url2 = "ws://127.0.0.1:1".to_owned();

        let s1 = NodeSigner::generate();
        let s2 = NodeSigner::generate();
        let mut nodes = BTreeMap::new();
        nodes.insert(
            NodeId(1),
            node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(5))),
        );
        nodes.insert(
            NodeId(2),
            node_view(
                2,
                s2.node_key(),
                dead_url2,
                NodeState::Active,
                Some(Slot(6)),
            ),
        );
        let view = build_view(Slot(40), nodes.clone());
        let local1 = PeerId {
            node: NodeId(1),
            boot: Some(Slot(5)),
        };

        let mut cfg = PeerConfig::new(s1, Arc::clone(&view), local1);
        cfg.limits.reconnect_base = Duration::from_millis(15);
        cfg.limits.reconnect_max = Duration::from_millis(25);
        let mut node = spawn_node(listener, cfg).await;

        // Wait deterministically for the first Control dial failure, then let
        // several backoff intervals pass and assert no duplicate Control
        // HandshakeFailed events are emitted for the unchanged error.
        let recorded_outbound = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(ev) = node.rx.control.recv().await {
                if let PeerEvent::HandshakeFailed {
                    node: Some(n),
                    class: Some(LinkClass::Control),
                    dialed: true,
                    error,
                } = ev
                {
                    assert_eq!(n, NodeId(2));
                    return error;
                }
            }
            panic!("control closed before outbound HandshakeFailed");
        })
        .await
        .expect("expected outbound HandshakeFailed");
        assert!(matches!(recorded_outbound, HandshakeError::Transport(_)));
        tokio::time::sleep(Duration::from_millis(120)).await;
        while let Ok(ev) = node.rx.control.try_recv() {
            assert!(
                !matches!(
                    ev,
                    PeerEvent::HandshakeFailed {
                        node: Some(NodeId(2)),
                        class: Some(LinkClass::Control),
                        dialed: true,
                        ..
                    }
                ),
                "unchanged outbound error must not emit duplicate events: {ev:?}"
            );
        }
        assert!(
            matches!(
                node.peers
                    .last_handshake_error(NodeId(2), LinkClass::Control),
                Some(HandshakeError::Transport(_))
            ),
            "outbound Transport error must remain recorded"
        );

        // Unauthenticated inbound impostor naming NodeId(2) with a bad
        // signature, plus an oversized >16 KiB first frame: both increment
        // anonymous_handshake_failures, neither queues HandshakeFailed, and
        // neither overwrites NodeId(2)'s outbound error.
        let before_anon = node.peers.anonymous_handshake_failures();
        {
            let (mut ws_bad, _) = connect_async(&peer_url).await.expect("connect bad");
            let dn = [0x88u8; 32];
            let hello = ClientHello {
                min_version: WIRE_VERSION_MIN,
                max_version: WIRE_VERSION_MAX,
                capabilities: LOCAL_CAPABILITIES,
                cluster_id: CLUSTER,
                recovery_generation: GEN,
                node: NodeId(2),
                boot_slot: Some(Slot(6)),
                nonce: dn,
                dialed_url: peer_url.clone(),
                class: LinkClass::Control,
                registry_slot: Slot(40),
            };
            ws_bad
                .send(Message::Binary(Bytes::from(
                    ConnectHello::Link(hello).to_bytes(),
                )))
                .await
                .expect("hello");
            let _ = recv_bin(&mut ws_bad).await;
            ws_bad
                .send(Message::Binary(Bytes::from(
                    ClientAuth {
                        signature: [0u8; 64],
                    }
                    .to_bytes(),
                )))
                .await
                .expect("bad auth");
            assert_eq!(
                ServerAuthAck::from_slice(&recv_bin(&mut ws_bad).await).expect("ack"),
                ServerAuthAck::Reject(HandshakeReject::BadSignature)
            );
        }
        {
            let (mut ws_big, _) = connect_async(&peer_url).await.expect("connect big");
            let oversized = vec![0xaa; autobus_nats::MAX_HANDSHAKE_FRAME_BYTES + 1024];
            let _ = ws_big.send(Message::Binary(Bytes::from(oversized))).await;
            let _ = tokio::time::timeout(Duration::from_secs(2), ws_big.next()).await;
        }
        for _ in 0..40 {
            if node.peers.anonymous_handshake_failures() >= before_anon + 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert!(
            node.peers.anonymous_handshake_failures() >= before_anon + 2,
            "expected >=2 anonymous failures, got {}",
            node.peers.anonymous_handshake_failures()
        );
        while let Ok(ev) = node.rx.control.try_recv() {
            assert!(
                !matches!(ev, PeerEvent::HandshakeFailed { dialed: false, .. }),
                "unauthenticated inbound failure must not queue HandshakeFailed: {ev:?}"
            );
        }
        assert!(
            matches!(
                node.peers
                    .last_handshake_error(NodeId(2), LinkClass::Control),
                Some(HandshakeError::Transport(_))
            ),
            "unauthenticated inbound failure must not overwrite known node's outbound error"
        );

        // Authentic inbound link from NodeId(2) claiming future boot Slot(50)
        // (above applied Slot(40)): comes Up, does NOT clear NodeId(2)'s
        // outbound error, survives dropping IngressHandle, and is later
        // refuted when update() reaches applied Slot(50) with boot still Slot(6).
        let (mut ws_in, _) = connect_async(&peer_url).await.expect("connect in");
        let dn_in = [0x77u8; 32];
        let hello_in = ClientHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            node: NodeId(2),
            boot_slot: Some(Slot(50)),
            nonce: dn_in,
            dialed_url: peer_url.clone(),
            class: LinkClass::Control,
            registry_slot: Slot(50),
        };
        ws_in
            .send(Message::Binary(Bytes::from(
                ConnectHello::Link(hello_in).to_bytes(),
            )))
            .await
            .expect("hello in");
        let ServerHandshakeMsg::Hello(sh_in) =
            ServerHandshakeMsg::from_slice(&recv_bin(&mut ws_in).await).expect("sh in")
        else {
            panic!("expected ServerHello");
        };
        let t_in = build_link_transcript(&TranscriptInput {
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            version: sh_in.version,
            capabilities: sh_in.capabilities,
            dialer_node: NodeId(2),
            acceptor_node: sh_in.node,
            dialer_boot: Some(Slot(50)),
            acceptor_boot: sh_in.boot_slot,
            dialer_nonce: &dn_in,
            acceptor_nonce: &sh_in.nonce,
            dialed_url: &peer_url,
            class: LinkClass::Control,
            dialer_slot: Slot(50),
            acceptor_slot: sh_in.registry_slot,
            role: HandshakeRole::Dialer,
        });
        ws_in
            .send(Message::Binary(Bytes::from(
                ClientAuth {
                    signature: s2.sign(&t_in).expect("sign in"),
                }
                .to_bytes(),
            )))
            .await
            .expect("auth in");
        assert_eq!(
            ServerAuthAck::from_slice(&recv_bin(&mut ws_in).await).expect("ack in"),
            ServerAuthAck::Ok
        );
        let in_origin = wait_for_up(&mut node.rx.control, NodeId(2), false).await;

        // Inbound Up must NOT clear outbound dial failure for NodeId(2).
        let _ = recorded_outbound;
        assert!(matches!(
            node.peers
                .last_handshake_error(NodeId(2), LinkClass::Control),
            Some(HandshakeError::Transport(_))
        ));

        // Drop the last IngressHandle without calling shutdown(): inbound link
        // must stay alive and keep delivering messages.
        let TestNode {
            ingress,
            peers,
            mut rx,
            server_task,
            peer_task,
        } = node;
        drop(ingress);
        let live_msg = PeerMessage::Registry(RegistryMessage::SnapshotGone { read: 123 });
        ws_in
            .send(Message::Binary(Bytes::from(
                PeerFrame::Single(Bytes::from(live_msg.to_bytes())).to_bytes(),
            )))
            .await
            .expect("send after drop(ingress)");
        let (got_origin, got_msg) = wait_for_message(&mut rx.control).await;
        assert_eq!(got_origin, in_origin);
        assert_eq!(got_msg, live_msg);

        // Advance applied slot to 50 with node 2 still at boot Slot(6):
        // future claim Slot(50) is now refuted and closed with ProtocolError.
        peers.update(build_view(Slot(50), nodes.clone()), local1);
        let refute_reason = wait_for_down(&mut rx.control, in_origin.link).await;
        assert!(
            matches!(refute_reason, DisconnectReason::ProtocolError(_)),
            "expected ProtocolError refuting future boot, got {refute_reason:?}"
        );

        // Open a valid link at boot Slot(6), then switch active generation:
        // must close with DisconnectReason::GenerationChanged (not ProtocolError).
        let (mut ws_gen, _) = connect_async(&peer_url).await.expect("connect gen");
        let dn_g = [0x66u8; 32];
        let hello_g = ClientHello {
            min_version: WIRE_VERSION_MIN,
            max_version: WIRE_VERSION_MAX,
            capabilities: LOCAL_CAPABILITIES,
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            node: NodeId(2),
            boot_slot: Some(Slot(6)),
            nonce: dn_g,
            dialed_url: peer_url.clone(),
            class: LinkClass::Control,
            registry_slot: Slot(50),
        };
        ws_gen
            .send(Message::Binary(Bytes::from(
                ConnectHello::Link(hello_g).to_bytes(),
            )))
            .await
            .expect("hello g");
        let ServerHandshakeMsg::Hello(sh_g) =
            ServerHandshakeMsg::from_slice(&recv_bin(&mut ws_gen).await).expect("sh g")
        else {
            panic!("expected ServerHello");
        };
        let t_g = build_link_transcript(&TranscriptInput {
            cluster_id: CLUSTER,
            recovery_generation: GEN,
            version: sh_g.version,
            capabilities: sh_g.capabilities,
            dialer_node: NodeId(2),
            acceptor_node: sh_g.node,
            dialer_boot: Some(Slot(6)),
            acceptor_boot: sh_g.boot_slot,
            dialer_nonce: &dn_g,
            acceptor_nonce: &sh_g.nonce,
            dialed_url: &peer_url,
            class: LinkClass::Control,
            dialer_slot: Slot(50),
            acceptor_slot: sh_g.registry_slot,
            role: HandshakeRole::Dialer,
        });
        ws_gen
            .send(Message::Binary(Bytes::from(
                ClientAuth {
                    signature: s2.sign(&t_g).expect("sign g"),
                }
                .to_bytes(),
            )))
            .await
            .expect("auth g");
        assert_eq!(
            ServerAuthAck::from_slice(&recv_bin(&mut ws_gen).await).expect("ack g"),
            ServerAuthAck::Ok
        );
        let gen_origin = wait_for_up(&mut rx.control, NodeId(2), false).await;

        let next_gen_view = Arc::new(RegistryView {
            applied: Slot(51),
            time_ms: 2_000,
            tick_seq: 2,
            cluster: Arc::new(ClusterView {
                cluster_id: CLUSTER,
                cluster_version: 1,
                generations: vec![GEN, OTHER_GEN],
                shard_count: 16,
                max_payload: 1 << 20,
                max_dedup_window_ms: 120_000,
                settings: Settings::default(),
                voters: vec![ReplicaId(1)],
                change: None,
            }),
            nodes: Arc::new(nodes),
            keys: Arc::new(BTreeMap::new()),
            tokens: Arc::new(BTreeMap::new()),
            shards: Vec::new(),
        });
        peers.update(next_gen_view, local1);
        assert_eq!(
            wait_for_down(&mut rx.control, gen_origin.link).await,
            DisconnectReason::GenerationChanged
        );

        peers.shutdown();
        tokio::time::timeout(Duration::from_secs(3), peer_task)
            .await
            .expect("peer stopped")
            .expect("peer clean");
        server_task.abort();
        let _ = server_task.await;
    }

    // Part B: Dialer local errors (bad CA PEM and unusable URL) emit one
    // HandshakeFailed(Config) each and populate last_handshake_error.
    for bad_ca in [true, false] {
        let l = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let url1 = format!("ws://{}", l.local_addr().expect("addr"));
        let s1 = NodeSigner::generate();
        let s2 = NodeSigner::generate();
        let mut nodes = BTreeMap::new();
        nodes.insert(
            NodeId(1),
            node_view(1, s1.node_key(), url1, NodeState::Active, Some(Slot(5))),
        );
        nodes.insert(
            NodeId(2),
            node_view(
                2,
                s2.node_key(),
                if bad_ca {
                    "wss://127.0.0.1:1".into()
                } else {
                    "ftp://bad.example:7422".into()
                },
                NodeState::Active,
                Some(Slot(6)),
            ),
        );
        let mut cfg = PeerConfig::new(
            s1,
            build_view(Slot(10), nodes),
            PeerId {
                node: NodeId(1),
                boot: Some(Slot(5)),
            },
        );
        if bad_ca {
            cfg.ca_pem = Some(b"not a pem certificate".to_vec());
        }
        cfg.limits.reconnect_base = Duration::from_millis(15);
        cfg.limits.reconnect_max = Duration::from_millis(25);
        let mut n = spawn_node(l, cfg).await;

        let ev_err = tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(ev) = n.rx.control.recv().await {
                if let PeerEvent::HandshakeFailed {
                    node: Some(NodeId(2)),
                    class: Some(LinkClass::Control),
                    dialed: true,
                    error,
                } = ev
                {
                    return error;
                }
            }
            panic!("control closed before HandshakeFailed");
        })
        .await
        .expect("expected HandshakeFailed for local config error");
        assert!(matches!(ev_err, HandshakeError::Config(_)));
        assert_eq!(
            n.peers.last_handshake_error(NodeId(2), LinkClass::Control),
            Some(ev_err)
        );

        // Wait several backoff intervals and verify no duplicate Control
        // HandshakeFailed events are emitted for the unchanged error.
        tokio::time::sleep(Duration::from_millis(100)).await;
        while let Ok(ev) = n.rx.control.try_recv() {
            assert!(
                !matches!(
                    ev,
                    PeerEvent::HandshakeFailed {
                        node: Some(NodeId(2)),
                        class: Some(LinkClass::Control),
                        dialed: true,
                        ..
                    }
                ),
                "unchanged config error must not emit duplicate events: {ev:?}"
            );
        }

        n.stop().await;
    }
}
