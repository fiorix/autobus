//! Integration tests for `$AB.API.INFO`, `$AB.API.NODE.LIST`,
//! `$AB.API.NODE.PROMOTE`, `$AB.API.SHARD.LIST`, `$AB.API.SHARD.INFO`,
//! `$AB.API.TOKEN.LIST`, and `$AB.API.KEY.LIST` over the NATS WebSocket edge.

#[path = "common/stub.rs"]
mod stub;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{
    ClientKey, ClusterId, Epoch, EpochKey, GenerationId, Incarnation, NodeId, NodeKey, Offset,
    Paths, Permissions, ReplicaId, Roles, ShardId, Slot, TokenId,
};
use autobus_core::ingress::{AdminError, Backend};
use autobus_core::position::Position;
use autobus_core::range::{LossRange, OffsetRange};
use autobus_core::registry::{
    ClusterView, Command, Decision, EpochView, IdHold, Location, NodeState, NodeView, Phase,
    RegistryView, Rejected, Settings, ShardView, StopEvidence, Suspicion, TokenView, VoterChange,
    WriteCap,
};
use autobus_nats::envelope::{
    ERR_CODE_CONFLICT, ERR_CODE_INVALID_REQUEST, ERR_CODE_PERMISSION_DENIED,
    ERR_CODE_TEMPORARY_UNAVAILABLE, ERR_CODE_TOO_LARGE, ERR_CODE_UNKNOWN_OUTCOME,
    ERR_CODE_UNSUPPORTED,
};
use autobus_nats::proto::{
    ConnectInfo, ServerOp, ServerParser, encode_connect, encode_pub, encode_sub,
};
use autobus_nats::{
    Client, ClientConfig, ClientError, ErrorEnvelope, KeyListRequest, MAX_OPERATOR_REASON_BYTES,
    NKeySeed, NodeListRequest, NodePromoteRequest, Server, ServerConfig, ShardConfirmStopRequest,
    ShardInfoResponse, ShardListRequest, TokenListRequest, encode_lower_hex,
    encode_user_public_key,
};
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use stub::StubBackend;

const CLUSTER: ClusterId = ClusterId([0x41; 16]);
const GEN1: GenerationId = GenerationId([0x11; 16]);
const GEN2: GenerationId = GenerationId([0x22; 16]);

fn build_rich_view() -> Arc<RegistryView> {
    let mut nodes = BTreeMap::new();
    for id in 1u64..=6 {
        let mut suspected_by = BTreeMap::new();
        if id == 4 {
            suspected_by.insert(
                NodeId(1),
                Suspicion {
                    reporter: Incarnation {
                        generation: GEN2,
                        node: NodeId(1),
                        boot_slot: Slot(11),
                    },
                    seq: 7,
                    failed: Paths::HEARTBEAT.union(Paths::FRESH_DIAL),
                },
            );
        }
        nodes.insert(
            NodeId(id),
            NodeView {
                replica: ReplicaId(id as u32),
                key: NodeKey([id as u8; 32]),
                url: format!("wss://node-{id}.cluster.example.com:7422"),
                zone: Some(format!("az-{}", (id % 3) + 1)),
                roles: if id == 6 { Roles::STORAGE } else { Roles::ALL },
                weight: 10,
                state: match id {
                    5 => NodeState::Draining,
                    6 => NodeState::Blocked,
                    _ => NodeState::Active,
                },
                up: id != 4 && id != 6,
                boot: if id == 6 { None } else { Some(Slot(10 + id)) },
                stopped: id == 6,
                suspected_by,
            },
        );
    }

    let inc = |node: u64, slot: u64| Incarnation {
        generation: GEN2,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };
    let off = |v: u64| Offset::new(v).expect("offset");

    let mut shards = Vec::new();

    // Shard 0: healthy.
    let k0 = EpochKey {
        generation: GEN2,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    shards.push(Arc::new(ShardView {
        shard: ShardId(0),
        current: Some(k0),
        epochs: vec![Arc::new(EpochView {
            key: k0,
            sequencer: inc(1, 11),
            replicas: vec![inc(1, 11), inc(2, 12), inc(3, 13)],
            dedup_window_ms: 120_000,
            created: Slot(20),
            superseded: None,
            phase: Phase::Open,
            last_transition_ms: 10_000,
            fenced: Vec::new(),
            committed_prefix: off(50),
            durable: vec![off(50), off(50), off(50)],
            decision: None,
            stopped: false,
            recovered: None,
            locations: Vec::new(),
        })],
        high_water: Some(Epoch::FIRST),
        trim: Position::new(GEN2, Epoch::FIRST, off(10)),
        store_gate: Some(Slot(20)),
        write_cap: None,
        id_hold: None,
    }));

    // Shard 1: stalled with decided epoch 1 needing sequencer stop + repair.
    let k1_1 = EpochKey {
        generation: GEN2,
        shard: ShardId(1),
        epoch: Epoch::FIRST,
    };
    let k1_2 = EpochKey {
        generation: GEN2,
        shard: ShardId(1),
        epoch: Epoch::new(2).expect("epoch 2"),
    };
    shards.push(Arc::new(ShardView {
        shard: ShardId(1),
        current: Some(k1_2),
        epochs: vec![
            Arc::new(EpochView {
                key: k1_1,
                sequencer: inc(1, 11),
                replicas: vec![inc(1, 11), inc(2, 12), inc(4, 14)],
                dedup_window_ms: 120_000,
                created: Slot(20),
                superseded: Some(Slot(30)),
                phase: Phase::Decided,
                last_transition_ms: 15_000,
                fenced: vec![NodeId(1), NodeId(2)],
                committed_prefix: off(200),
                durable: vec![off(200), off(120), off(120)],
                decision: Some(Decision {
                    decided_at: Slot(32),
                    version: 2,
                    end: off(200),
                    losses: vec![LossRange::bounded(
                        OffsetRange::new(off(140), off(149)).expect("loss"),
                    )],
                    sources: vec![Location {
                        node: NodeId(1),
                        range: OffsetRange::new(off(1), off(200)).expect("src"),
                    }],
                    retained_bytes: 16_384,
                }),
                stopped: false,
                recovered: None,
                locations: Vec::new(),
            }),
            Arc::new(EpochView {
                key: k1_2,
                sequencer: inc(2, 12),
                replicas: vec![inc(1, 11), inc(2, 12), inc(3, 13)],
                dedup_window_ms: 120_000,
                created: Slot(30),
                superseded: None,
                phase: Phase::Open,
                last_transition_ms: 15_000,
                fenced: Vec::new(),
                committed_prefix: off(8),
                durable: vec![off(8), off(8), off(8)],
                decision: None,
                stopped: false,
                recovered: None,
                locations: Vec::new(),
            }),
        ],
        high_water: Epoch::new(2),
        trim: None,
        store_gate: Some(Slot(32)),
        write_cap: Some(WriteCap {
            since_ms: 15_000,
            used_bytes: Some(4_096),
        }),
        id_hold: Some(IdHold {
            since: Slot(32),
            base_ms: Some(16_000),
            window_ms: 120_000,
        }),
    }));

    // Shard 2: healthy.
    let k2 = EpochKey {
        generation: GEN2,
        shard: ShardId(2),
        epoch: Epoch::FIRST,
    };
    shards.push(Arc::new(ShardView {
        shard: ShardId(2),
        current: Some(k2),
        epochs: vec![Arc::new(EpochView {
            key: k2,
            sequencer: inc(2, 12),
            replicas: vec![inc(1, 11), inc(2, 12), inc(3, 13)],
            dedup_window_ms: 120_000,
            created: Slot(20),
            superseded: None,
            phase: Phase::Open,
            last_transition_ms: 10_000,
            fenced: Vec::new(),
            committed_prefix: off(10),
            durable: vec![off(10), off(10), off(10)],
            decision: None,
            stopped: false,
            recovered: None,
            locations: Vec::new(),
        })],
        high_water: Some(Epoch::FIRST),
        trim: None,
        store_gate: Some(Slot(20)),
        write_cap: None,
        id_hold: None,
    }));

    // Shard 3: unassigned (stalled).
    shards.push(Arc::new(ShardView {
        shard: ShardId(3),
        current: None,
        epochs: Vec::new(),
        high_water: None,
        trim: None,
        store_gate: None,
        write_cap: None,
        id_hold: None,
    }));

    let mut tokens = BTreeMap::new();
    for (idx, uses_left, roles) in [
        (0x11u8, 3, Roles::ALL),
        (0x22u8, 1, Roles::STORAGE),
        (0x33u8, 0, Roles::SEQUENCER),
        (0x44u8, 2, Roles::ALL),
        (0x99u8, 3, Roles::ALL),
    ] {
        tokens.insert(
            TokenId([idx; 16]),
            TokenView {
                secret_sha256: [idx.wrapping_add(0x55); 32],
                expires_ms: 500_000 + u64::from(idx),
                uses_left,
                roles,
            },
        );
    }

    let mut keys = BTreeMap::new();
    for (idx, perms) in [
        (0x10u8, Permissions::ALL),
        (0x20u8, Permissions::PUBLISH),
        (0x30u8, Permissions::READ),
        (0x40u8, Permissions::PUBLISH.union(Permissions::READ)),
        (0x50u8, Permissions::ADMIN),
    ] {
        keys.insert(ClientKey([idx; 32]), perms);
    }

    Arc::new(RegistryView {
        applied: Slot(50),
        time_ms: 90_000,
        tick_seq: 17,
        cluster: Arc::new(ClusterView {
            cluster_id: CLUSTER,
            cluster_version: 1,
            generations: vec![GEN1, GEN2],
            shard_count: 4,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
            change: Some(VoterChange {
                requested: Slot(45),
                voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(5)],
                effective: None,
            }),
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(keys),
        tokens: Arc::new(tokens),
        shards,
    })
}

async fn next_op(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    parser: &mut ServerParser,
) -> ServerOp {
    loop {
        if let Some(op) = parser.next_op().expect("parse op") {
            return op;
        }
        let msg = tokio::time::timeout(Duration::from_secs(3), ws.next())
            .await
            .expect("ws timeout")
            .expect("ws stream")
            .expect("ws frame");
        if let Message::Binary(data) = msg {
            parser.feed(&data);
        }
    }
}

#[tokio::test]
async fn admin_read_apis_serve_info_paginated_lists_shard_info_and_enforce_permissions() {
    let backend = StubBackend::new(CLUSTER, GEN2);
    let read_seed = NKeySeed::generate_user();
    let pub_only_seed = NKeySeed::generate_user();
    backend.grant_key(read_seed.client_key(), Permissions::READ);
    backend.grant_key(pub_only_seed.client_key(), Permissions::PUBLISH);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let addr = handle.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    let read_client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: read_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
    })
    .await
    .expect("read connect");

    // 1. Before a registry view is available, all four read APIs return retryable 503.
    let err_info = read_client
        .cluster_info()
        .await
        .expect_err("not ready info");
    assert!(
        matches!(err_info, ClientError::Server(ref env) if env.error.code == 503 && env.error.retryable)
    );
    let err_nodes = read_client
        .node_list(&NodeListRequest::default())
        .await
        .expect_err("not ready nodes");
    assert!(
        matches!(err_nodes, ClientError::Server(ref env) if env.error.code == 503 && env.error.retryable)
    );
    let err_shards = read_client
        .shard_list(&ShardListRequest::default())
        .await
        .expect_err("not ready shards");
    assert!(
        matches!(err_shards, ClientError::Server(ref env) if env.error.code == 503 && env.error.retryable)
    );
    let err_shard = read_client
        .shard_info(ShardId(0))
        .await
        .expect_err("not ready shard info");
    assert!(
        matches!(err_shard, ClientError::Server(ref env) if env.error.code == 503 && env.error.retryable)
    );

    // Install applied registry view.
    backend.set_registry_view(Some(build_rich_view()));

    // 2. PUBLISH-only key is refused with 403 on all four read endpoints.
    let pub_client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: pub_only_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
    })
    .await
    .expect("pub connect");
    assert!(matches!(
        pub_client.cluster_info().await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    assert!(matches!(
        pub_client.node_list(&NodeListRequest::default()).await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    assert!(matches!(
        pub_client.shard_list(&ShardListRequest::default()).await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    assert!(matches!(
        pub_client.shard_info(ShardId(0)).await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    pub_client.close().await;

    // 3. $AB.API.INFO returns cluster state, generations, voters, change, settings.
    let info = read_client.cluster_info().await.expect("cluster info");
    assert_eq!(info.cluster_id, CLUSTER.to_string());
    assert_eq!(
        info.active_generation.as_deref(),
        Some(GEN2.to_string().as_str())
    );
    assert_eq!(info.generations.len(), 2);
    assert_eq!(info.applied_slot, 50);
    assert_eq!(info.registry_time_ms, 90_000);
    assert_eq!(info.shard_count, 4);
    assert_eq!(info.voters, vec![1, 2, 3]);
    assert_eq!(info.voter_nodes, vec![1, 2, 3]);
    assert_eq!(info.node_count, 6);
    assert_eq!(info.active_tokens, 5);
    let vc = info.voter_change.expect("pending voter change");
    assert_eq!(vc.requested_slot, 45);
    assert_eq!(vc.voters, vec![1, 2, 5]);
    assert_eq!(vc.effective_slot, None);

    // 4. $AB.API.NODE.LIST paginates cleanly by explicit limit.
    let mut seen_nodes = Vec::new();
    let mut cursor = None;
    let mut pages = 0;
    loop {
        let page = read_client
            .node_list(&NodeListRequest {
                after: cursor,
                limit: Some(2),
            })
            .await
            .expect("node page");
        pages += 1;
        assert!(page.nodes.len() <= 2);
        seen_nodes.extend(page.nodes);
        cursor = page.next_cursor;
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(pages, 3);
    assert_eq!(
        seen_nodes.iter().map(|n| n.node_id).collect::<Vec<_>>(),
        vec![1, 2, 3, 4, 5, 6]
    );
    assert_eq!(seen_nodes[3].suspected_by.len(), 1);
    assert_eq!(
        seen_nodes[3].suspected_by[0].failed_paths,
        vec!["heartbeat", "fresh_dial"]
    );
    assert_eq!(seen_nodes[4].state, "draining");
    assert_eq!(seen_nodes[5].state, "blocked");
    assert_eq!(seen_nodes[5].boot_slot, None);

    // 5. $AB.API.SHARD.LIST with --stalled filters healthy shards and paginates.
    let all_shards = read_client
        .shard_list(&ShardListRequest::default())
        .await
        .expect("all shards");
    assert_eq!(all_shards.shards.len(), 4);
    assert_eq!(all_shards.next_cursor, None);

    let st_p1 = read_client
        .shard_list(&ShardListRequest {
            after: None,
            limit: Some(1),
            stalled: true,
        })
        .await
        .expect("stalled p1");
    assert_eq!(st_p1.shards.len(), 1);
    assert_eq!(st_p1.shards[0].shard, 1);
    assert_eq!(st_p1.next_cursor.as_deref(), Some("1"));

    let st_p2 = read_client
        .shard_list(&ShardListRequest {
            after: st_p1.next_cursor,
            limit: Some(1),
            stalled: true,
        })
        .await
        .expect("stalled p2");
    assert_eq!(st_p2.shards.len(), 1);
    assert_eq!(st_p2.shards[0].shard, 3);
    assert_eq!(st_p2.next_cursor, None);

    // 6. $AB.API.SHARD.INFO returns full epoch evidence, repair stretches around
    //    loss ranges, and 404 for unknown shard.
    let s1 = read_client.shard_info(ShardId(1)).await.expect("shard 1");
    assert_eq!(s1.shard, 1);
    assert_eq!(s1.epochs.len(), 2);
    let ep1 = &s1.epochs[0];
    assert_eq!(ep1.phase, "decided");
    assert_eq!(ep1.repair_from, 120);
    // (120, 200] minus loss [140, 149] yields [121..=139] and [150..=200].
    assert_eq!(ep1.repair_ranges.len(), 2);
    assert_eq!(
        (ep1.repair_ranges[0].first, ep1.repair_ranges[0].last),
        (121, 139)
    );
    assert_eq!(
        (ep1.repair_ranges[1].first, ep1.repair_ranges[1].last),
        (150, 200)
    );
    assert_eq!(
        ep1.blocked_on,
        vec!["sequencer_stop", "repair:121:139", "repair:150:200"]
    );

    let missing = read_client
        .shard_info(ShardId(99))
        .await
        .expect_err("unknown shard");
    assert!(matches!(missing, ClientError::Server(ref env) if env.error.code == 404));

    // 7. Raw wire checks: $AB.API.SHARD.INFO.<N> subject form, invalid cursor
    //    400, malformed INFO payload 400, and unsupported $AB.API.CONFIG.SET 501.
    let (mut ws, _) = connect_async(format!("ws://{addr}")).await.expect("raw ws");
    let mut parser = ServerParser::new(64 * 1024, 1 << 20);
    let ServerOp::Info(wire_info) = next_op(&mut ws, &mut parser).await else {
        panic!("expected INFO");
    };
    let nonce = wire_info.nonce.expect("nonce");
    let connect = ConnectInfo {
        verbose: false,
        pedantic: false,
        nkey: Some(read_seed.public_key()),
        sig: Some(read_seed.sign_nonce(&nonce).expect("sig")),
        protocol: Some(1),
        headers: true,
        ..ConnectInfo::default()
    };
    let mut batch = Vec::new();
    batch.extend_from_slice(&encode_connect(&connect));
    batch.extend_from_slice(&encode_sub("_INBOX.adm.*", "1"));
    batch.extend_from_slice(&encode_pub(
        "$AB.API.SHARD.INFO.1",
        Some("_INBOX.adm.1"),
        b"",
    ));
    batch.extend_from_slice(&encode_pub(
        "$AB.API.NODE.LIST",
        Some("_INBOX.adm.2"),
        br#"{"after":"01"}"#,
    ));
    batch.extend_from_slice(&encode_pub(
        "$AB.API.INFO",
        Some("_INBOX.adm.3"),
        br#"{"unexpected":true}"#,
    ));
    batch.extend_from_slice(&encode_pub(
        "$AB.API.CONFIG.SET",
        Some("_INBOX.adm.4"),
        b"{}",
    ));
    ws.send(Message::Binary(Bytes::from(batch)))
        .await
        .expect("send raw batch");

    let mut replies: BTreeMap<String, Bytes> = BTreeMap::new();
    for _ in 0..4 {
        let ServerOp::Msg {
            subject, payload, ..
        } = next_op(&mut ws, &mut parser).await
        else {
            panic!("expected MSG");
        };
        replies.insert(subject, payload);
    }

    let suffix_info: ShardInfoResponse =
        serde_json::from_slice(&replies["_INBOX.adm.1"]).expect("suffix shard info");
    assert_eq!(suffix_info, s1);

    let bad_cursor: ErrorEnvelope =
        serde_json::from_slice(&replies["_INBOX.adm.2"]).expect("bad cursor err");
    assert_eq!(bad_cursor.error.code, 400);
    assert_eq!(bad_cursor.error.err_code, ERR_CODE_INVALID_REQUEST);

    let bad_info: ErrorEnvelope =
        serde_json::from_slice(&replies["_INBOX.adm.3"]).expect("bad info err");
    assert_eq!(bad_info.error.code, 400);

    let unsupported_cfg: ErrorEnvelope =
        serde_json::from_slice(&replies["_INBOX.adm.4"]).expect("unsupported config set");
    assert_eq!(unsupported_cfg.error.code, 501);
    assert_eq!(unsupported_cfg.error.err_code, ERR_CODE_UNSUPPORTED);

    // 8. $AB.API.NODE.PROMOTE: requires ADMIN permission, reads expect from
    //    Backend::registry(), sorts node IDs ascending, and returns registry
    //    refusals verbatim.
    let non_admin_promote = read_client
        .promote_nodes(&NodePromoteRequest {
            nodes: vec![4],
            expect: None,
        })
        .await
        .expect_err("read-only cannot promote");
    assert!(matches!(non_admin_promote, ClientError::Server(ref env) if env.error.code == 403));

    let admin_seed = NKeySeed::generate_user();
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    let admin_client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: admin_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
    })
    .await
    .expect("admin connect");

    assert!(matches!(
        admin_client
            .promote_nodes(&NodePromoteRequest {
                nodes: Vec::new(),
                expect: None,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 400
    ));
    assert!(matches!(
        admin_client
            .promote_nodes(&NodePromoteRequest {
                nodes: vec![4, 4],
                expect: None,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 400
    ));
    assert!(backend.recorded_admin_commands().is_empty());

    let promoted = admin_client
        .promote_nodes(&NodePromoteRequest {
            nodes: vec![5, 4],
            expect: None,
        })
        .await
        .expect("promote ok");
    assert_eq!(promoted.voters, vec![1, 2, 3, 4, 5]);
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 1);
    assert_eq!(
        cmds[0],
        (
            admin_seed.client_key(),
            Command::Promote {
                by: admin_seed.client_key(),
                expect: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
                nodes: vec![NodeId(4), NodeId(5)],
            }
        )
    );

    backend.script_admin(Ok(Err(Rejected::ChangePending)));
    let pending_err = admin_client
        .promote_nodes(&NodePromoteRequest {
            nodes: vec![4],
            expect: None,
        })
        .await
        .expect_err("change pending");
    assert!(matches!(
        pending_err,
        ClientError::Server(ref env)
            if env.error.code == 409 && env.error.err_code == ERR_CODE_CONFLICT
    ));

    backend.script_admin(Ok(Err(Rejected::NotReady { node: NodeId(4) })));
    let not_ready_err = admin_client
        .promote_nodes(&NodePromoteRequest {
            nodes: vec![4],
            expect: None,
        })
        .await
        .expect_err("not ready");
    assert!(matches!(
        not_ready_err,
        ClientError::Server(ref env) if env.error.code == 503 && env.error.retryable
    ));

    // 8b. $AB.API.TOKEN.LIST and $AB.API.KEY.LIST require ADMIN permission
    //     (READ-only is refused with 403), return 503 when view is absent,
    //     paginate by explicit limit and max_payload, reject invalid cursors
    //     with 400, and never expose token secrets or secret hashes.
    assert!(matches!(
        read_client.token_list(&TokenListRequest::default()).await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    assert!(matches!(
        read_client.key_list(&KeyListRequest::default()).await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));

    // Explicit limit pagination for $AB.API.TOKEN.LIST.
    let expected_token_ids: Vec<String> = [0x11u8, 0x22, 0x33, 0x44, 0x99]
        .into_iter()
        .map(|b| TokenId([b; 16]).to_string())
        .collect();
    let mut seen_tokens = Vec::new();
    let mut t_cursor = None;
    let mut t_pages = 0;
    loop {
        let page = admin_client
            .token_list(&TokenListRequest {
                after: t_cursor,
                limit: Some(2),
            })
            .await
            .expect("token page");
        t_pages += 1;
        let wire = serde_json::to_string(&page).expect("token page json");
        assert!(!wire.contains("secret"));
        for b in [0x11u8, 0x22, 0x33, 0x44, 0x99] {
            assert!(!wire.contains(&encode_lower_hex(&[b.wrapping_add(0x55); 32])));
        }
        assert!(page.tokens.len() <= 2);
        seen_tokens.extend(page.tokens);
        t_cursor = page.next_cursor;
        if t_cursor.is_none() {
            break;
        }
    }
    assert_eq!(t_pages, 3);
    assert_eq!(
        seen_tokens
            .iter()
            .map(|t| t.token_id.clone())
            .collect::<Vec<_>>(),
        expected_token_ids
    );
    assert_eq!(seen_tokens[0].uses_left, 3);
    assert_eq!(seen_tokens[1].roles, vec!["storage"]);
    assert_eq!(seen_tokens[2].uses_left, 0);
    assert_eq!(seen_tokens[2].roles, vec!["sequencer"]);

    // Explicit limit pagination for $AB.API.KEY.LIST.
    let expected_keys: Vec<String> = [0x10u8, 0x20, 0x30, 0x40, 0x50]
        .into_iter()
        .map(|b| encode_user_public_key(ClientKey([b; 32])))
        .collect();
    let mut seen_keys = Vec::new();
    let mut k_cursor = None;
    let mut k_pages = 0;
    loop {
        let page = admin_client
            .key_list(&KeyListRequest {
                after: k_cursor,
                limit: Some(2),
            })
            .await
            .expect("key page");
        k_pages += 1;
        assert!(page.keys.len() <= 2);
        seen_keys.extend(page.keys);
        k_cursor = page.next_cursor;
        if k_cursor.is_none() {
            break;
        }
    }
    assert_eq!(k_pages, 3);
    assert_eq!(
        seen_keys.iter().map(|k| k.key.clone()).collect::<Vec<_>>(),
        expected_keys
    );
    assert_eq!(seen_keys[0].permissions, vec!["publish", "read", "admin"]);
    assert_eq!(seen_keys[1].permissions, vec!["publish"]);
    assert_eq!(seen_keys[2].permissions, vec!["read"]);
    assert_eq!(seen_keys[3].permissions, vec!["publish", "read"]);
    assert_eq!(seen_keys[4].permissions, vec!["admin"]);

    // Invalid cursors and zero limits return 400.
    assert!(matches!(
        admin_client
            .token_list(&TokenListRequest {
                after: Some("not-hex".into()),
                limit: None,
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 400 && env.error.err_code == ERR_CODE_INVALID_REQUEST
    ));
    assert!(matches!(
        admin_client
            .key_list(&KeyListRequest {
                after: Some("not-an-nkey".into()),
                limit: None,
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 400 && env.error.err_code == ERR_CODE_INVALID_REQUEST
    ));

    // Byte-budget pagination under tight max_payload for TOKEN.LIST and KEY.LIST.
    backend.set_max_payload(340);
    let mut byte_tokens = Vec::new();
    let mut next_tok = None;
    let mut tok_byte_pages = 0;
    loop {
        let page = admin_client
            .token_list(&TokenListRequest {
                after: next_tok,
                limit: None,
            })
            .await
            .expect("token max_payload page");
        tok_byte_pages += 1;
        assert!(!page.tokens.is_empty());
        byte_tokens.extend(page.tokens.into_iter().map(|t| t.token_id));
        next_tok = page.next_cursor;
        if next_tok.is_none() {
            break;
        }
    }
    assert!(tok_byte_pages >= 2);
    assert_eq!(byte_tokens, expected_token_ids);

    let mut byte_keys = Vec::new();
    let mut next_key = None;
    let mut key_byte_pages = 0;
    loop {
        let page = admin_client
            .key_list(&KeyListRequest {
                after: next_key,
                limit: None,
            })
            .await
            .expect("key max_payload page");
        key_byte_pages += 1;
        assert!(!page.keys.is_empty());
        byte_keys.extend(page.keys.into_iter().map(|k| k.key));
        next_key = page.next_cursor;
        if next_key.is_none() {
            break;
        }
    }
    assert!(key_byte_pages >= 2);
    assert_eq!(byte_keys, expected_keys);
    backend.set_max_payload(1 << 20);

    // When the registry view is unavailable, both return retryable 503.
    let saved_view = backend.registry_view_snapshot();
    backend.set_registry_view(None);
    assert!(matches!(
        admin_client.token_list(&TokenListRequest::default()).await,
        Err(ClientError::Server(ref env)) if env.error.code == 503 && env.error.retryable
    ));
    assert!(matches!(
        admin_client.key_list(&KeyListRequest::default()).await,
        Err(ClientError::Server(ref env)) if env.error.code == 503 && env.error.retryable
    ));
    backend.set_registry_view(saved_view);

    admin_client.close().await;

    // 9. Lower max_payload forces multi-page splitting without explicit limit.
    backend.set_max_payload(900);
    let mut byte_paginated = Vec::new();
    let mut next = None;
    let mut byte_pages = 0;
    loop {
        let page = read_client
            .node_list(&NodeListRequest {
                after: next,
                limit: None,
            })
            .await
            .expect("max_payload page");
        byte_pages += 1;
        assert!(!page.nodes.is_empty());
        byte_paginated.extend(page.nodes.into_iter().map(|n| n.node_id));
        next = page.next_cursor;
        if next.is_none() {
            break;
        }
    }
    assert!(byte_pages >= 2, "expected multiple pages under 900B cap");
    assert_eq!(byte_paginated, vec![1, 2, 3, 4, 5, 6]);

    read_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn shard_confirm_stop_api_enforces_permissions_validation_and_rejections() {
    let backend = StubBackend::new(CLUSTER, GEN2);
    backend.set_registry_view(Some(build_rich_view()));

    let admin_seed = NKeySeed::generate_user();
    let other_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let pub_read_seed = NKeySeed::generate_user();
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(other_seed.client_key(), Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);
    backend.grant_key(
        pub_read_seed.client_key(),
        Permissions::PUBLISH.union(Permissions::READ),
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let addr = handle.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    let connect = |seed: NKeySeed| async move {
        Client::connect(ClientConfig {
            servers: vec![format!("ws://{addr}")],
            seed,
            ca_pem: None,
            request_timeout: Duration::from_secs(3),
            verbose: false,
        })
        .await
        .expect("connect")
    };

    let admin_client = connect(admin_seed.clone()).await;
    let read_client = connect(read_seed).await;
    let pub_read_client = connect(pub_read_seed).await;

    let valid_req = ShardConfirmStopRequest {
        shard: 1,
        generation: GEN2.to_string(),
        epoch: 1,
        sequencer: format!("{GEN2}:1:11"),
        confirm_fenced: true,
        reason: "node 1 power cut and disk destroyed".into(),
    };

    // 1. Non-admin callers are refused with 403 and never reach Backend::admin.
    for client in [&read_client, &pub_read_client] {
        assert!(matches!(
            client.confirm_stop(&valid_req).await,
            Err(ClientError::Server(ref env))
                if env.error.code == 403
                    && env.error.err_code == ERR_CODE_PERMISSION_DENIED
                    && !env.error.retryable
        ));
    }
    assert!(backend.recorded_admin_commands().is_empty());

    // 2. Client-side / edge request validation rejects malformed inputs with 400.
    let mut bad_unfenced = valid_req.clone();
    bad_unfenced.confirm_fenced = false;
    let mut bad_gen = valid_req.clone();
    bad_gen.generation = "not-hex".into();
    let mut bad_epoch = valid_req.clone();
    bad_epoch.epoch = 0;
    let mut bad_seq = valid_req.clone();
    bad_seq.sequencer = format!("{GEN2}:01:11");
    let mut wrong_seq_gen = valid_req.clone();
    wrong_seq_gen.sequencer = format!("{GEN1}:1:11");
    let mut blank_reason = valid_req.clone();
    blank_reason.reason = "   ".into();
    let mut long_reason = valid_req.clone();
    long_reason.reason = "x".repeat(MAX_OPERATOR_REASON_BYTES + 1);

    for bad in [
        bad_unfenced,
        bad_gen,
        bad_epoch,
        bad_seq,
        wrong_seq_gen,
        blank_reason,
        long_reason,
    ] {
        assert!(matches!(
            admin_client.confirm_stop(&bad).await,
            Err(ClientError::Server(ref env))
                if env.error.code == 400
                    && env.error.err_code == ERR_CODE_INVALID_REQUEST
                    && !env.error.retryable
        ));
    }
    assert!(backend.recorded_admin_commands().is_empty());

    // 3. Raw wire JSON attempting to pass another caller's key is rejected (400).
    let (mut ws, _) = connect_async(format!("ws://{addr}")).await.expect("ws");
    let mut parser = ServerParser::new(64 * 1024, 1 << 20);
    let nonce = loop {
        let Some(Ok(Message::Binary(data))) = ws.next().await else {
            panic!("expected INFO");
        };
        parser.feed(&data);
        if let Some(ServerOp::Info(info)) = parser.next_op().expect("info") {
            break info.nonce.expect("nonce");
        }
    };
    let conn = ConnectInfo {
        verbose: false,
        pedantic: false,
        nkey: Some(admin_seed.public_key()),
        sig: Some(admin_seed.sign_nonce(&nonce).expect("sig")),
        protocol: Some(1),
        headers: true,
        ..ConnectInfo::default()
    };
    let spoofed = format!(
        r#"{{"shard":1,"generation":"{GEN2}","epoch":1,"sequencer":"{GEN2}:1:11","confirm_fenced":true,"reason":"ok","key":"{}"}}"#,
        other_seed.client_key()
    );
    let mut raw = Vec::new();
    raw.extend_from_slice(&encode_connect(&conn));
    raw.extend_from_slice(&encode_sub("_INBOX.cs.*", "1"));
    raw.extend_from_slice(&encode_pub(
        "$AB.API.SHARD.CONFIRM_STOP",
        Some("_INBOX.cs.1"),
        spoofed.as_bytes(),
    ));
    ws.send(Message::Binary(Bytes::from(raw)))
        .await
        .expect("send raw");
    let spoof_err: ErrorEnvelope = loop {
        let Some(Ok(Message::Binary(data))) = ws.next().await else {
            panic!("expected reply");
        };
        parser.feed(&data);
        if let Some(ServerOp::Msg { payload, .. }) = parser.next_op().expect("msg") {
            break serde_json::from_slice(&payload).expect("err json");
        }
    };
    assert_eq!(spoof_err.error.code, 400);
    assert_eq!(spoof_err.error.err_code, ERR_CODE_INVALID_REQUEST);
    assert!(backend.recorded_admin_commands().is_empty());

    // 4. Author mismatch at Backend::admin is refused with AdminError::NotAdmin,
    //    and AdminError::NotAdmin / Rejected::NotPermitted map to 403 over wire.
    let direct_mismatch = backend
        .admin(
            other_seed.client_key(),
            Command::StopSequencer {
                key: EpochKey {
                    generation: GEN2,
                    shard: ShardId(1),
                    epoch: Epoch::FIRST,
                },
                sequencer: Incarnation {
                    generation: GEN2,
                    node: NodeId(1),
                    boot_slot: Slot(11),
                },
                evidence: StopEvidence::Operator {
                    key: admin_seed.client_key(),
                    reason: "mismatched author".into(),
                },
            },
        )
        .await;
    assert_eq!(direct_mismatch, Err(AdminError::NotAdmin));

    backend.script_admin(Err(AdminError::NotAdmin));
    assert!(matches!(
        admin_client.confirm_stop(&valid_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 403
                && env.error.err_code == ERR_CODE_PERMISSION_DENIED
                && !env.error.retryable
    ));

    backend.script_admin(Ok(Err(Rejected::NotPermitted)));
    assert!(matches!(
        admin_client.confirm_stop(&valid_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 403
                && env.error.err_code == ERR_CODE_PERMISSION_DENIED
                && !env.error.retryable
    ));

    // 5. Accepted confirmation records StopSequencer bound to caller's key and
    //    flips epoch 1 stopped=true; repeating it when already recorded succeeds.
    let before_cmds = backend.recorded_admin_commands().len();
    let resp = admin_client
        .confirm_stop(&valid_req)
        .await
        .expect("confirm stop ok");
    assert_eq!(resp.shard, 1);
    assert_eq!(resp.generation, GEN2.to_string());
    assert_eq!(resp.epoch, 1);
    assert_eq!(resp.sequencer, format!("{GEN2}:1:11"));
    assert!(resp.stopped);

    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), before_cmds + 1);
    assert_eq!(
        cmds[before_cmds],
        (
            admin_seed.client_key(),
            Command::StopSequencer {
                key: EpochKey {
                    generation: GEN2,
                    shard: ShardId(1),
                    epoch: Epoch::FIRST,
                },
                sequencer: Incarnation {
                    generation: GEN2,
                    node: NodeId(1),
                    boot_slot: Slot(11),
                },
                evidence: StopEvidence::Operator {
                    key: admin_seed.client_key(),
                    reason: "node 1 power cut and disk destroyed".into(),
                },
            }
        )
    );
    let info = read_client
        .shard_info(ShardId(1))
        .await
        .expect("shard info");
    assert!(info.epochs[0].stopped);

    // Repeating on an already-stopped epoch succeeds idempotently.
    let repeat = admin_client
        .confirm_stop(&valid_req)
        .await
        .expect("idempotent repeat ok");
    assert_eq!(repeat, resp);

    // 6. Registry and backend rejection mappings.
    // Open epoch -> 409 wrong_state mentioning open.
    let open_req = ShardConfirmStopRequest {
        shard: 1,
        generation: GEN2.to_string(),
        epoch: 2,
        sequencer: format!("{GEN2}:2:12"),
        confirm_fenced: true,
        reason: "still open".into(),
    };
    assert!(matches!(
        admin_client.confirm_stop(&open_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.err_code == ERR_CODE_CONFLICT
                && env.error.reason == "wrong_state"
                && !env.error.retryable
                && env.error.description.contains("open")
    ));

    // Unknown epoch -> 404 not_found.
    let unknown_ep = ShardConfirmStopRequest {
        epoch: 99,
        ..valid_req.clone()
    };
    assert!(matches!(
        admin_client.confirm_stop(&unknown_ep).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 404 && env.error.reason == "not_found" && !env.error.retryable
    ));

    // Non-member node -> 409 not_member.
    let non_member = ShardConfirmStopRequest {
        sequencer: format!("{GEN2}:99:11"),
        ..valid_req.clone()
    };
    assert!(matches!(
        admin_client.confirm_stop(&non_member).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.err_code == ERR_CODE_CONFLICT
                && env.error.reason == "not_member"
                && !env.error.retryable
                && env.error.description.contains("99")
    ));

    // Member node that is not the sequencer (or wrong boot slot) -> 400 invalid_request.
    let replica_not_seq = ShardConfirmStopRequest {
        sequencer: format!("{GEN2}:2:12"),
        ..valid_req.clone()
    };
    assert!(matches!(
        admin_client.confirm_stop(&replica_not_seq).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 400
                && env.error.err_code == ERR_CODE_INVALID_REQUEST
                && env.error.reason == "invalid_request"
                && !env.error.retryable
                && env.error.description.contains("sequencer")
    ));

    // Contradiction -> 409 contradiction.
    backend.script_admin(Ok(Err(Rejected::Contradiction { node: NodeId(1) })));
    assert!(matches!(
        admin_client.confirm_stop(&valid_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.err_code == ERR_CODE_CONFLICT
                && env.error.reason == "contradiction"
                && !env.error.retryable
                && env.error.description.contains('1')
    ));

    // StaleIncarnation -> 409 stale_incarnation.
    backend.script_admin(Ok(Err(Rejected::StaleIncarnation {
        current: Some(Slot(55)),
    })));
    assert!(matches!(
        admin_client.confirm_stop(&valid_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "stale_incarnation"
                && !env.error.retryable
                && env.error.description.contains("55")
    ));

    // NotBootstrapped and AdminError::NotReady -> 503 retryable.
    backend.script_admin(Ok(Err(Rejected::NotBootstrapped)));
    assert!(matches!(
        admin_client.confirm_stop(&valid_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 503
                && env.error.err_code == ERR_CODE_TEMPORARY_UNAVAILABLE
                && env.error.reason == "not_bootstrapped"
                && env.error.retryable
    ));

    backend.script_admin(Err(AdminError::NotReady));
    assert!(matches!(
        admin_client.confirm_stop(&valid_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 503
                && env.error.err_code == ERR_CODE_TEMPORARY_UNAVAILABLE
                && env.error.reason == "not_ready"
                && env.error.retryable
    ));

    // AdminError::TooLarge -> 413 too_large; AdminError::UnknownOutcome -> 504 unknown_outcome.
    backend.script_admin(Err(AdminError::TooLarge));
    assert!(matches!(
        admin_client.confirm_stop(&valid_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 413
                && env.error.err_code == ERR_CODE_TOO_LARGE
                && !env.error.retryable
    ));

    backend.script_admin(Err(AdminError::UnknownOutcome));
    assert!(matches!(
        admin_client.confirm_stop(&valid_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 504
                && env.error.err_code == ERR_CODE_UNKNOWN_OUTCOME
                && env.error.reason == "unknown_outcome"
                && !env.error.retryable
    ));

    admin_client.close().await;
    read_client.close().await;
    pub_read_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}
