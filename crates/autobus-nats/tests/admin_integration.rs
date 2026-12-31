//! Integration tests for `$AB.API.INFO`, `$AB.API.CONFIG.SET`,
//! `$AB.API.NODE.{LIST,DRAIN,UNDRAIN,BLOCK,UNBLOCK,REMOVE,PROMOTE,DEMOTE}`,
//! `$AB.API.CLUSTER.CANCEL_VOTERS`, `$AB.API.SHARD.{LIST,INFO,CONFIRM_STOP,FORCE_END,ABANDON_EPOCH}`,
//! `$AB.API.TOKEN.LIST`, and `$AB.API.KEY.LIST` over the NATS WebSocket edge.

#[path = "common/stub.rs"]
mod stub;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use autobus_core::id::{
    ClientKey, ClusterId, Epoch, EpochKey, GenerationId, Incarnation, NodeId, Offset, Paths,
    Permissions, ReplicaId, Roles, ShardId, Slot, TokenId,
};
use autobus_core::ingress::{AdminError, Backend, QueueEntry, QueueInfo, QueuePage, ReadError};
use autobus_core::position::{Cursor, LogPoint, Position};
use autobus_core::queue::QueueName;
use autobus_core::range::{LossRange, OffsetRange};
use autobus_core::registry::{
    Abandoned, Applied, ClusterView, Command, Concern, Decision, EpochEvidence, EpochView,
    FenceReceipt, ForcedLoss, IdHold, KeyAuthor, KeyView, Location, Mark, MemberEvidence,
    NodeState, NodeView, Phase, Rebalance, RegistryView, Rejected, RepairReceipt, Settings,
    ShardView, StopEvidence, Suspicion, TailReport, TokenView, VoterChange, WriteCap,
};
use autobus_nats::envelope::{
    ERR_CODE_CONFLICT, ERR_CODE_HISTORY_UNAVAILABLE, ERR_CODE_INVALID_CURSOR,
    ERR_CODE_INVALID_REQUEST, ERR_CODE_PERMISSION_DENIED, ERR_CODE_TEMPORARY_UNAVAILABLE,
    ERR_CODE_TOO_LARGE, ERR_CODE_UNKNOWN_OUTCOME, ERR_CODE_UNSUPPORTED,
};
use autobus_nats::proto::{
    ConnectInfo, ServerOp, ServerParser, encode_connect, encode_pub, encode_sub,
};
use autobus_nats::{
    Client, ClientConfig, ClientError, ClusterCancelVotersRequest, ConfigSetRequest,
    DEFAULT_QUEUE_LIST_LIMIT, ErrorEnvelope, KeyAddRequest, KeyListRequest, KeyRevokeRequest,
    LossRangeInfo, MAX_OPERATOR_REASON_BYTES, NKeySeed, NodeBlockRequest, NodeDemoteRequest,
    NodeDrainRequest, NodeListRequest, NodePromoteRequest, NodeRemoveRequest, NodeRolesRequest,
    NodeUnblockRequest, NodeUndrainRequest, NodeUpdateRequest, OffsetRangeInfo, QueueInfoRequest,
    QueueListRequest, RebalanceInfo, ReviewedEndInfo, Server, ServerConfig,
    ShardAbandonEpochRequest, ShardConfirmStopRequest, ShardForceEndRequest, ShardInfoResponse,
    ShardListRequest, ShardRebalanceRequest, TokenCreateRequest, TokenListRequest,
    TokenRevokeRequest, encode_lower_hex, encode_user_public_key,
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

fn grant_in_view(backend: &StubBackend, key: ClientKey, perms: Permissions) {
    backend.grant_key(key, perms);
    if let Some(view) = backend.registry_view_snapshot() {
        let mut updated = (*view).clone();
        Arc::make_mut(&mut updated.keys).insert(
            key,
            KeyView {
                permissions: perms,
                name: None,
                by: None,
                changed: Slot(1),
            },
        );
        backend.set_registry_view(Some(Arc::new(updated)));
    }
}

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
                url: format!("wss://node-{id}.cluster.example.com:7422"),
                zone: Some(format!("az-{}", (id % 3) + 1)),
                roles: if id == 6 { Roles::STORAGE } else { Roles::ALL },
                weight: 10,
                state: match id {
                    5 => NodeState::Draining,
                    6 => NodeState::Blocked,
                    _ => NodeState::Active,
                },
                changed: Slot(5 + id),
                full: id == 3,
                up: id != 4 && id != 6,
                boot: if id == 6 { None } else { Some(Slot(10 + id)) },
                stopped: id == 6,
                suspected_by,
                ..stub::plain_node(id)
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
            created: Slot(20),
            floor: off(10),
            last_transition_ms: 10_000,
            committed_prefix: off(50),
            durable: vec![off(50), off(50), off(50)],
            ..stub::plain_epoch(k0, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
        })],
        high_water: Some(Epoch::FIRST),
        trim: Some(Cursor::At {
            generation: GEN2,
            epoch: Epoch::FIRST,
            offset: off(10),
        }),
        earlier_trims: Vec::new(),
        trim_ms: 8_000,
        marks: vec![Mark {
            through: LogPoint {
                generation: GEN2,
                epoch: Epoch::FIRST,
                offset: off(50),
            },
            since_ms: Some(12_000),
            newest_ms: 25_000,
        }],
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
                    retained_bytes: Some(16_384),
                }),
                ..stub::plain_epoch(k1_1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(4, 14)])
            }),
            Arc::new(EpochView {
                created: Slot(30),
                last_transition_ms: 15_000,
                committed_prefix: off(8),
                durable: vec![off(8), off(8), off(8)],
                ..stub::plain_epoch(k1_2, inc(2, 12), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            }),
        ],
        high_water: Epoch::new(2),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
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
            created: Slot(20),
            last_transition_ms: 10_000,
            committed_prefix: off(10),
            durable: vec![off(10), off(10), off(10)],
            ..stub::plain_epoch(k2, inc(2, 12), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
        })],
        high_water: Some(Epoch::FIRST),
        trim: None,
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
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
        earlier_trims: Vec::new(),
        trim_ms: 0,
        marks: Vec::new(),
        store_gate: None,
        write_cap: None,
        id_hold: None,
    }));

    let mut tokens = BTreeMap::new();
    let token_creator = ClientKey([0x10; 32]);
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
                by: token_creator,
                secret_sha256: [idx.wrapping_add(0x55); 32],
                expires_ms: 500_000 + u64::from(idx),
                uses_left,
                roles,
            },
        );
    }

    let mut keys = BTreeMap::new();
    for (idx, perms, name, by, changed) in [
        (0x10u8, Permissions::ALL, Some("bootstrap"), None, Slot(1)),
        (
            0x20u8,
            Permissions::PUBLISH,
            Some("writer"),
            Some(token_creator),
            Slot(10),
        ),
        (
            0x30u8,
            Permissions::READ,
            None,
            Some(token_creator),
            Slot(11),
        ),
        (
            0x40u8,
            Permissions::PUBLISH.union(Permissions::READ),
            Some("worker"),
            Some(token_creator),
            Slot(12),
        ),
        (
            0x50u8,
            Permissions::ADMIN,
            Some("ops"),
            Some(token_creator),
            Slot(13),
        ),
    ] {
        keys.insert(
            ClientKey([idx; 32]),
            KeyView {
                permissions: perms,
                name: name.map(str::to_owned),
                by: by.map(KeyAuthor::Admin),
                changed,
            },
        );
    }

    Arc::new(RegistryView {
        applied: Slot(50),
        time_ms: 90_000,
        tick_seq: 17,
        cluster: Arc::new(ClusterView {
            cluster_id: CLUSTER,
            cluster_version: 1,
            generations: vec![GEN1, GEN2],
            begins: vec![Slot(0), Slot(1)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 4,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(40),
            voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(3)],
            elected: Slot(35),
            change: Some(VoterChange {
                requested: Slot(45),
                voters: vec![ReplicaId(1), ReplicaId(2), ReplicaId(5)],
                effective: None,
                cancelled: false,
            }),
            rebalance: None,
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
    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let pub_only_seed = NKeySeed::generate_user();
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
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
        dialer: None,
    })
    .await
    .expect("read connect");

    // 1. Before a registry view is available, all four read APIs return retryable 503.
    backend.set_registry_view(None);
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

    // Install applied registry view with the real test keys replacing the
    // first three synthetic entries so fresh-view permission checks match
    // CONNECT while keeping five keys across all permission shapes.
    let mut rich = (*build_rich_view()).clone();
    {
        let keys = Arc::make_mut(&mut rich.keys);
        keys.remove(&ClientKey([0x10; 32]));
        keys.remove(&ClientKey([0x20; 32]));
        keys.remove(&ClientKey([0x30; 32]));
        keys.insert(
            admin_seed.client_key(),
            KeyView {
                permissions: Permissions::ALL,
                name: Some("bootstrap".into()),
                by: None,
                changed: Slot(1),
            },
        );
        keys.insert(
            pub_only_seed.client_key(),
            KeyView {
                permissions: Permissions::PUBLISH,
                name: Some("writer".into()),
                by: Some(KeyAuthor::Admin(admin_seed.client_key())),
                changed: Slot(10),
            },
        );
        keys.insert(
            read_seed.client_key(),
            KeyView {
                permissions: Permissions::READ,
                name: None,
                by: Some(KeyAuthor::Admin(admin_seed.client_key())),
                changed: Slot(11),
            },
        );
    }
    backend.set_registry_view(Some(Arc::new(rich)));

    // 2. PUBLISH-only key is refused with 403 on all four read endpoints.
    let pub_client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: pub_only_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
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
    assert_eq!(info.voter_replicas, vec![1, 2, 3]);
    assert_eq!(info.voter_nodes, vec![1, 2, 3]);
    assert_eq!(info.node_count, 6);
    assert_eq!(info.active_tokens, 5);
    let vc = info.voter_change.expect("pending voter change");
    assert_eq!(vc.requested_slot, 45);
    assert_eq!(vc.voter_replicas, vec![1, 2, 5]);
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
    //    loss ranges, trim diagnostics, and 404 for unknown shard.
    let s0 = read_client.shard_info(ShardId(0)).await.expect("shard 0");
    assert_eq!(s0.epochs[0].floor, 10);
    assert_eq!(s0.trim_ms, Some(8_000));
    let s0_hold = s0.trim_hold.as_ref().expect("shard 0 trim_hold");
    assert_eq!(s0_hold.reason, "not_old_enough");
    assert_eq!(s0_hold.retention_ms, Settings::default().retention_ms);
    let s0_mark = s0_hold.oldest_mark.as_ref().expect("oldest mark");
    assert_eq!(s0_mark.through, format!("{GEN2}:1:50"));
    assert_eq!(s0_mark.since_ms, Some(12_000));
    assert_eq!(s0_mark.age_ms, Some(s0.registry_time_ms - 12_000));
    assert_eq!(
        s0_mark.eligible_at_ms,
        Some(12_000 + Settings::default().retention_ms)
    );
    assert!(s0_hold.blocking_epoch.is_none());

    let s1 = read_client.shard_info(ShardId(1)).await.expect("shard 1");
    assert_eq!(s1.shard, 1);
    assert_eq!(s1.trim_ms, None);
    assert_eq!(s1.epochs.len(), 2);
    let s1_hold = s1.trim_hold.as_ref().expect("shard 1 trim_hold");
    assert_eq!(s1_hold.reason, "unrecovered_epoch");
    assert!(s1_hold.oldest_mark.is_none());
    let s1_blocker = s1_hold.blocking_epoch.as_ref().expect("blocking epoch");
    assert_eq!(s1_blocker.generation, GEN2.to_string());
    assert_eq!(s1_blocker.epoch, 1);
    assert_eq!(s1_blocker.phase, "decided");

    let s2 = read_client.shard_info(ShardId(2)).await.expect("shard 2");
    let s2_hold = s2.trim_hold.as_ref().expect("shard 2 trim_hold");
    assert_eq!(s2_hold.reason, "no_mark");
    assert!(s2_hold.oldest_mark.is_none());
    assert!(s2_hold.blocking_epoch.is_none());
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
        "$AB.API.UNKNOWN.ENDPOINT",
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

    // 8. $AB.API.NODE.PROMOTE: requires ADMIN permission, reads expect
    //    (elected slot) from Backend::registry(), sorts node IDs ascending,
    //    and returns registry refusals verbatim.
    let non_admin_promote = read_client
        .promote_nodes(&NodePromoteRequest {
            nodes: vec![4],
            expect: None,
            dry_run: false,
        })
        .await
        .expect_err("read-only cannot promote");
    assert!(matches!(non_admin_promote, ClientError::Server(ref env) if env.error.code == 403));

    let admin_client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: admin_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("admin connect");

    assert!(matches!(
        admin_client
            .promote_nodes(&NodePromoteRequest {
                nodes: Vec::new(),
                expect: None,
                dry_run: false,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 400
    ));
    assert!(matches!(
        admin_client
            .promote_nodes(&NodePromoteRequest {
                nodes: vec![4, 4],
                expect: None,
                dry_run: false,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 400
    ));
    assert!(backend.recorded_admin_commands().is_empty());

    // Script the Promote reply because the fixture view already has a pending
    // voter change at slot 45 and node 4 is down.
    backend.script_admin(Ok(Ok(autobus_core::registry::Applied::Promote {
        voters: vec![
            ReplicaId(1),
            ReplicaId(2),
            ReplicaId(3),
            ReplicaId(4),
            ReplicaId(5),
        ],
    })));
    let promoted = admin_client
        .promote_nodes(&NodePromoteRequest {
            nodes: vec![5, 4],
            expect: None,
            dry_run: false,
        })
        .await
        .expect("promote ok");
    assert!(!promoted.dry_run);
    assert_eq!(promoted.expect, 35);
    assert_eq!(promoted.voter_replicas, vec![1, 2, 3, 4, 5]);
    let cmds = backend.recorded_admin_commands();
    assert_eq!(cmds.len(), 1);
    assert_eq!(
        cmds[0],
        (
            admin_seed.client_key(),
            Command::Promote {
                by: admin_seed.client_key(),
                expect: Slot(35),
                nodes: vec![NodeId(4), NodeId(5)],
            }
        )
    );

    backend.script_admin(Ok(Err(Rejected::ChangePending)));
    let pending_err = admin_client
        .promote_nodes(&NodePromoteRequest {
            nodes: vec![4],
            expect: None,
            dry_run: false,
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
            dry_run: false,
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

    // Explicit limit pagination for $AB.API.KEY.LIST (ordered by raw ClientKey).
    let mut expected_entries: Vec<(ClientKey, String, Vec<&'static str>)> = vec![
        (
            admin_seed.client_key(),
            admin_seed.public_key(),
            vec!["publish", "read", "admin"],
        ),
        (
            pub_only_seed.client_key(),
            pub_only_seed.public_key(),
            vec!["publish"],
        ),
        (read_seed.client_key(), read_seed.public_key(), vec!["read"]),
        (
            ClientKey([0x40; 32]),
            encode_user_public_key(ClientKey([0x40; 32])),
            vec!["publish", "read"],
        ),
        (
            ClientKey([0x50; 32]),
            encode_user_public_key(ClientKey([0x50; 32])),
            vec!["admin"],
        ),
    ];
    expected_entries.sort_by_key(|(raw, _, _)| *raw);
    let expected_keys: Vec<String> = expected_entries.iter().map(|(_, k, _)| k.clone()).collect();
    let mut seen_keys = Vec::new();
    let mut k_cursor = None;
    let mut k_pages = 0;
    loop {
        let page = admin_client
            .key_list(&KeyListRequest {
                after: k_cursor,
                limit: Some(2),
                include_revoked: false,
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
    for (got, (_, _, expected_perms)) in seen_keys.iter().zip(expected_entries.iter()) {
        assert_eq!(got.permissions, *expected_perms);
    }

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
                include_revoked: false,
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 400 && env.error.err_code == ERR_CODE_INVALID_REQUEST
    ));

    // Byte-budget pagination under tight max_payload for TOKEN.LIST and KEY.LIST.
    backend.set_max_payload(460);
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
                include_revoked: false,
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
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    grant_in_view(&backend, other_seed.client_key(), Permissions::ALL);
    grant_in_view(&backend, read_seed.client_key(), Permissions::READ);
    grant_in_view(
        &backend,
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
            dialer: None,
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

    // Trimmed -> final 410 trimmed refusal, distinct from 404 not_found.
    let floor = LogPoint {
        generation: GEN2,
        epoch: Epoch::new(2).expect("epoch 2"),
        offset: Offset::ZERO,
    };
    backend.script_admin(Ok(Err(Rejected::Trimmed { floor })));
    assert!(matches!(
        admin_client.confirm_stop(&valid_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 410
                && env.error.err_code == ERR_CODE_HISTORY_UNAVAILABLE
                && env.error.reason == "trimmed"
                && !env.error.retryable
                && env.error.description.contains("trimmed")
                && env.error.description.contains(&floor.to_string())
                && !env.error.description.contains("unknown")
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

#[tokio::test]
async fn shard_info_and_list_evidence_redacts_operator_details_for_read_and_shows_for_admin() {
    let backend = StubBackend::new(CLUSTER, GEN2);
    let mut view = (*build_rich_view()).clone();

    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let op_key = admin_seed.client_key();
    let op_nkey = encode_user_public_key(op_key);
    backend.grant_key(op_key, Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);
    {
        let keys = Arc::make_mut(&mut view.keys);
        keys.insert(
            op_key,
            KeyView {
                permissions: Permissions::ALL,
                name: None,
                by: None,
                changed: Slot(1),
            },
        );
        keys.insert(
            read_seed.client_key(),
            KeyView {
                permissions: Permissions::READ,
                name: None,
                by: None,
                changed: Slot(1),
            },
        );
    }

    let inc = |node: u64, slot: u64| Incarnation {
        generation: GEN2,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };
    let off = |v: u64| Offset::new(v).expect("offset");

    let stop_reason = "operator-stop-secret-reason";
    let forced_reason = "operator-forced-secret-reason";
    let abandon_reason = "operator-abandon-secret-reason";

    let s1_k1 = view.shards[1].epochs[0].key;
    let s1_mut = Arc::make_mut(&mut view.shards[1]);
    let ep1_mut = Arc::make_mut(&mut s1_mut.epochs[0]);
    ep1_mut.stopped = true;
    ep1_mut.evidence = Arc::new(EpochEvidence {
        members: vec![
            MemberEvidence {
                fence: Some(FenceReceipt {
                    key: s1_k1,
                    member: inc(1, 11),
                    answered_by: inc(1, 11),
                    applied: Slot(31),
                }),
                tail: Some(TailReport {
                    clean: false,
                    floor: Offset::ZERO,
                    tail: off(139),
                    beyond: vec![OffsetRange::new(off(150), off(200)).expect("beyond")],
                    unavailable: vec![OffsetRange::new(off(140), off(149)).expect("unavail")],
                    committed: off(200),
                    retained_bytes: 16_384,
                    newest_ms: 0,
                }),
                ..MemberEvidence::default()
            },
            MemberEvidence {
                fence: Some(FenceReceipt {
                    key: s1_k1,
                    member: inc(2, 12),
                    answered_by: inc(2, 12),
                    applied: Slot(31),
                }),
                tail: None,
                ..MemberEvidence::default()
            },
            MemberEvidence::default(),
        ],
        reported_bytes: Some(24_576),
        stop: Some(StopEvidence::Operator {
            key: op_key,
            reason: stop_reason.into(),
        }),
        final_commit: Some(off(200)),
        receipts: vec![RepairReceipt {
            key: s1_k1,
            decided_at: Slot(32),
            holder: inc(3, 13),
            ranges: vec![
                OffsetRange::new(off(121), off(139)).expect("r1"),
                OffsetRange::new(off(150), off(200)).expect("r2"),
            ],
        }],
        forced: vec![ForcedLoss {
            slot: Slot(32),
            by: op_key,
            range: Some(OffsetRange::new(off(140), off(149)).expect("forced")),
            gone: vec![inc(4, 14)],
            reason: forced_reason.into(),
        }],
        abandoned: Some(Abandoned {
            slot: Slot(35),
            by: op_key,
            banned: vec![inc(1, 11), inc(2, 12), inc(4, 14)],
            reason: abandon_reason.into(),
        }),
    });
    backend.set_registry_view(Some(Arc::new(view)));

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
            dialer: None,
        })
        .await
        .expect("connect")
    };

    let read_client = connect(read_seed).await;
    let admin_client = connect(admin_seed).await;

    // 1. Read-only caller sees fences, tails, reported_bytes, stop kind,
    //    final_commit, receipts, forced loss slot/range/gone, abandoned slot/banned,
    //    and ZERO operator keys or reasons.
    let read_info = read_client
        .shard_info(ShardId(1))
        .await
        .expect("read shard info");
    let read_wire = serde_json::to_string(&read_info).expect("serialize read");
    assert!(!read_wire.contains(&op_nkey));
    assert!(!read_wire.contains(stop_reason));
    assert!(!read_wire.contains(forced_reason));
    assert!(!read_wire.contains(abandon_reason));

    let rep = &read_info.epochs[0];
    assert_eq!(rep.reported_bytes, Some(24_576));
    assert_eq!(rep.final_commit, Some(200));
    assert_eq!(rep.member_evidence.len(), 2);
    assert_eq!(
        rep.member_evidence[0].tail.as_ref().expect("tail").tail,
        139
    );
    assert_eq!(rep.stop_evidence.as_ref().expect("stop").kind, "operator");
    assert_eq!(rep.stop_evidence.as_ref().expect("stop").operator_key, None);
    assert_eq!(rep.stop_evidence.as_ref().expect("stop").reason, None);
    assert_eq!(rep.receipts.len(), 1);
    assert_eq!(rep.forced_losses.len(), 1);
    assert_eq!(rep.forced_losses[0].operator_key, None);
    assert_eq!(rep.forced_losses[0].reason, None);
    assert_eq!(rep.abandoned.as_ref().expect("abandoned").banned.len(), 3);
    assert_eq!(
        rep.abandoned.as_ref().expect("abandoned").operator_key,
        None
    );
    assert_eq!(rep.abandoned.as_ref().expect("abandoned").reason, None);

    // 2. Admin caller sees the exact same evidence PLUS operator keys and reasons.
    let admin_info = admin_client
        .shard_info(ShardId(1))
        .await
        .expect("admin shard info");
    let aep = &admin_info.epochs[0];
    assert_eq!(
        aep.stop_evidence
            .as_ref()
            .expect("stop")
            .operator_key
            .as_deref(),
        Some(op_nkey.as_str())
    );
    assert_eq!(
        aep.stop_evidence.as_ref().expect("stop").reason.as_deref(),
        Some(stop_reason)
    );
    assert_eq!(
        aep.forced_losses[0].operator_key.as_deref(),
        Some(op_nkey.as_str())
    );
    assert_eq!(aep.forced_losses[0].reason.as_deref(), Some(forced_reason));
    assert_eq!(
        aep.abandoned
            .as_ref()
            .expect("abandoned")
            .operator_key
            .as_deref(),
        Some(op_nkey.as_str())
    );
    assert_eq!(
        aep.abandoned.as_ref().expect("abandoned").reason.as_deref(),
        Some(abandon_reason)
    );

    // 3. SHARD.LIST exposes compact evidence summaries without leaking operator fields.
    let list = read_client
        .shard_list(&ShardListRequest::default())
        .await
        .expect("shard list");
    let list_wire = serde_json::to_string(&list).expect("serialize list");
    assert!(!list_wire.contains(&op_nkey));
    assert!(!list_wire.contains(stop_reason));
    assert!(!list_wire.contains(forced_reason));
    assert!(!list_wire.contains(abandon_reason));
    let s1 = &list.shards[1];
    assert_eq!(s1.loss_ranges_count, 1);
    assert_eq!(s1.forced_loss_count, 1);
    assert_eq!(s1.abandoned_epochs, 1);
    assert_eq!(s1.receipt_count, 1);
    assert_eq!(s1.retained_bytes, 16_384);
    assert_eq!(s1.reported_bytes, Some(24_576));
    assert_eq!(s1.oldest_unresolved_stop_kind.as_deref(), Some("operator"));
    assert_eq!(s1.oldest_unresolved_final_commit, Some(200));
    assert_eq!(s1.oldest_unresolved_tails_reported, Some(1));

    read_client.close().await;
    admin_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn shard_abandon_epoch_enforces_admin_flags_author_binding_idempotency_and_rejections() {
    let backend = StubBackend::new(CLUSTER, GEN2);
    let mut view = (*build_rich_view()).clone();
    let inc = |node: u64, slot: u64| Incarnation {
        generation: GEN2,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };

    // Shard 2 epoch 1: superseded unfenced Closing epoch with sequencer-only
    // node 4 and replicas 1, 2, 3 plus open successor epoch 2.
    let s2_k1 = EpochKey {
        generation: GEN2,
        shard: ShardId(2),
        epoch: Epoch::FIRST,
    };
    let s2_k2 = EpochKey {
        generation: GEN2,
        shard: ShardId(2),
        epoch: Epoch::new(2).expect("epoch 2"),
    };
    {
        let s2 = Arc::make_mut(&mut view.shards[2]);
        s2.current = Some(s2_k2);
        s2.high_water = Epoch::new(2);
        s2.epochs = vec![
            Arc::new(EpochView {
                created: Slot(20),
                superseded: Some(Slot(40)),
                phase: Phase::Closing,
                last_transition_ms: 20_000,
                ..stub::plain_epoch(s2_k1, inc(4, 14), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            }),
            Arc::new(EpochView {
                created: Slot(40),
                last_transition_ms: 20_000,
                ..stub::plain_epoch(s2_k2, inc(2, 12), vec![inc(1, 11), inc(2, 12), inc(5, 15)])
            }),
        ];
    }

    // Shard 0 epoch 1: Fenced epoch with ONE member fenced so we verify
    // refusal once any member has a fence on record (ForceEnd is the way).
    let s0_k1 = EpochKey {
        generation: GEN2,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let s0_k2 = EpochKey {
        generation: GEN2,
        shard: ShardId(0),
        epoch: Epoch::new(2).expect("epoch 2"),
    };
    {
        let s0 = Arc::make_mut(&mut view.shards[0]);
        s0.current = Some(s0_k2);
        s0.high_water = Epoch::new(2);
        s0.epochs = vec![
            Arc::new(EpochView {
                created: Slot(20),
                superseded: Some(Slot(35)),
                phase: Phase::Fenced,
                last_transition_ms: 18_000,
                fenced: vec![NodeId(1)],
                ..stub::plain_epoch(s0_k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            }),
            Arc::new(EpochView {
                created: Slot(35),
                last_transition_ms: 18_000,
                ..stub::plain_epoch(s0_k2, inc(2, 12), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            }),
        ];
    }
    backend.set_registry_view(Some(Arc::new(view)));

    let admin_seed = NKeySeed::generate_user();
    let other_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    grant_in_view(&backend, other_seed.client_key(), Permissions::ALL);
    grant_in_view(&backend, read_seed.client_key(), Permissions::READ);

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
            dialer: None,
        })
        .await
        .expect("connect")
    };

    let admin_client = connect(admin_seed.clone()).await;
    let read_client = connect(read_seed).await;

    let req_id = [0xAB; 16];
    let valid_req = ShardAbandonEpochRequest {
        request_id: Some(encode_lower_hex(&req_id)),
        shard: 2,
        generation: GEN2.to_string(),
        epoch: 1,
        sequencer: format!("{GEN2}:4:14"),
        members: vec![
            format!("{GEN2}:3:13"),
            format!("{GEN2}:1:11"),
            format!("{GEN2}:2:12"),
        ],
        waive_linearizability: true,
        accept_loss: true,
        reason: "nodes 1,2,3,4 lost in rack power event".into(),
    };

    // 1. Non-admin caller is refused with 403 and never reaches Backend::admin.
    assert!(matches!(
        read_client.abandon_epoch(&valid_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 403
                && env.error.err_code == ERR_CODE_PERMISSION_DENIED
                && !env.error.retryable
    ));
    assert!(backend.recorded_admin_commands().is_empty());

    // 2. Missing either safety flag or bad inputs fail with 400 before Backend::admin.
    let mut no_waive = valid_req.clone();
    no_waive.waive_linearizability = false;
    let mut no_loss = valid_req.clone();
    no_loss.accept_loss = false;
    let mut bad_req_id = valid_req.clone();
    bad_req_id.request_id = Some("short".into());
    let mut empty_members = valid_req.clone();
    empty_members.members.clear();
    let mut dup_member = valid_req.clone();
    dup_member.members.push(format!("{GEN2}:1:11"));
    let mut long_reason = valid_req.clone();
    long_reason.reason = "x".repeat(MAX_OPERATOR_REASON_BYTES + 1);

    for bad in [
        no_waive,
        no_loss,
        bad_req_id,
        empty_members,
        dup_member,
        long_reason,
    ] {
        assert!(matches!(
            admin_client.abandon_epoch(&bad).await,
            Err(ClientError::Server(ref env))
                if env.error.code == 400
                    && env.error.err_code == ERR_CODE_INVALID_REQUEST
                    && !env.error.retryable
        ));
    }
    assert!(backend.recorded_admin_commands().is_empty());

    // 3. Raw wire JSON attempting to spoof `by` is rejected with 400.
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
        r#"{{"shard":2,"generation":"{GEN2}","epoch":1,"sequencer":"{GEN2}:4:14","members":["{GEN2}:1:11","{GEN2}:2:12","{GEN2}:3:13"],"waive_linearizability":true,"accept_loss":true,"reason":"ok","by":"{}"}}"#,
        other_seed.client_key()
    );
    let mut raw = Vec::new();
    raw.extend_from_slice(&encode_connect(&conn));
    raw.extend_from_slice(&encode_sub("_INBOX.ab.*", "1"));
    raw.extend_from_slice(&encode_pub(
        "$AB.API.SHARD.ABANDON_EPOCH",
        Some("_INBOX.ab.1"),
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

    // 4. Author mismatch at Backend::admin returns AdminError::NotAdmin.
    let mismatch = backend
        .admin(
            other_seed.client_key(),
            Command::AbandonEpoch {
                request_id: [0x11; 16],
                by: admin_seed.client_key(),
                key: s2_k1,
                sequencer: inc(4, 14),
                members: vec![inc(1, 11), inc(2, 12), inc(3, 13)],
                waive_order: true,
                accept_loss: true,
                reason: "spoof".into(),
            },
        )
        .await;
    assert_eq!(mismatch, Err(AdminError::NotAdmin));

    // 5. Refusal once ANY member has a fence on record (Closing with fence -> 409 wrong_state).
    let fenced_closing_req = ShardAbandonEpochRequest {
        request_id: None,
        shard: 0,
        generation: GEN2.to_string(),
        epoch: 1,
        sequencer: format!("{GEN2}:1:11"),
        members: vec![
            format!("{GEN2}:1:11"),
            format!("{GEN2}:2:12"),
            format!("{GEN2}:3:13"),
        ],
        waive_linearizability: true,
        accept_loss: true,
        reason: "already fenced".into(),
    };
    assert!(matches!(
        admin_client.abandon_epoch(&fenced_closing_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.err_code == ERR_CODE_CONFLICT
                && env.error.reason == "wrong_state"
                && !env.error.retryable
                && env.error.description.contains("force-end")
    ));

    // 5b. Missing member -> 409 incomplete_evidence; wrong boot of a member -> 409 not_member.
    let missing_member_req = ShardAbandonEpochRequest {
        request_id: None,
        members: vec![format!("{GEN2}:1:11"), format!("{GEN2}:2:12")],
        ..valid_req.clone()
    };
    assert!(matches!(
        admin_client.abandon_epoch(&missing_member_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.err_code == ERR_CODE_CONFLICT
                && env.error.reason == "incomplete_evidence"
                && !env.error.retryable
                && env.error.description.contains('3')
    ));

    let wrong_boot_member_req = ShardAbandonEpochRequest {
        request_id: None,
        members: vec![
            format!("{GEN2}:1:11"),
            format!("{GEN2}:2:99"),
            format!("{GEN2}:3:13"),
        ],
        ..valid_req.clone()
    };
    assert!(matches!(
        admin_client.abandon_epoch(&wrong_boot_member_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.err_code == ERR_CODE_CONFLICT
                && env.error.reason == "not_member"
                && !env.error.retryable
                && env.error.description.contains('2')
    ));

    // 6. Accepted abandon-epoch binds `by: caller`, canonicalizes `members`,
    //    returns banned incarnations (including sequencer-only node 4), updates
    //    SHARD.INFO (admin vs read redaction) and NODE.LIST banned list.
    let before = backend.recorded_admin_commands().len();
    let resp = admin_client
        .abandon_epoch(&valid_req)
        .await
        .expect("abandon epoch ok");
    assert_eq!(resp.shard, 2);
    assert_eq!(resp.generation, GEN2.to_string());
    assert_eq!(resp.epoch, 1);
    assert_eq!(resp.sequencer, format!("{GEN2}:4:14"));
    assert_eq!(
        resp.banned,
        vec![
            format!("{GEN2}:1:11"),
            format!("{GEN2}:2:12"),
            format!("{GEN2}:3:13"),
            format!("{GEN2}:4:14"),
        ]
    );

    let cmds = backend.recorded_admin_commands();
    assert_eq!(
        cmds[before],
        (
            admin_seed.client_key(),
            Command::AbandonEpoch {
                request_id: req_id,
                by: admin_seed.client_key(),
                key: s2_k1,
                sequencer: inc(4, 14),
                members: vec![inc(1, 11), inc(2, 12), inc(3, 13)],
                waive_order: true,
                accept_loss: true,
                reason: "nodes 1,2,3,4 lost in rack power event".into(),
            }
        )
    );

    // Repeating with the same request_id + fields succeeds idempotently.
    let repeat = admin_client
        .abandon_epoch(&valid_req)
        .await
        .expect("idempotent repeat ok");
    assert_eq!(repeat, resp);

    // Reusing the same request_id with different fields -> 409 nonce_conflict.
    let mut conflict = valid_req.clone();
    conflict.reason = "different reason with same request_id".into();
    assert!(matches!(
        admin_client.abandon_epoch(&conflict).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.err_code == ERR_CODE_CONFLICT
                && env.error.reason == "nonce_conflict"
                && !env.error.retryable
    ));

    // Verify SHARD.INFO shows abandonment (redacted for read, full for admin)
    // and NODE.LIST shows the banned incarnations.
    let admin_s2 = admin_client.shard_info(ShardId(2)).await.expect("admin s2");
    assert_eq!(admin_s2.epochs[0].phase, "recovered");
    let ab_admin = admin_s2.epochs[0].abandoned.as_ref().expect("abandoned");
    assert_eq!(ab_admin.banned, resp.banned);
    assert_eq!(
        ab_admin.operator_key.as_deref(),
        Some(encode_user_public_key(admin_seed.client_key()).as_str())
    );
    assert_eq!(
        ab_admin.reason.as_deref(),
        Some("nodes 1,2,3,4 lost in rack power event")
    );

    let read_s2 = read_client.shard_info(ShardId(2)).await.expect("read s2");
    let ab_read = read_s2.epochs[0].abandoned.as_ref().expect("abandoned");
    assert_eq!(ab_read.banned, resp.banned);
    assert_eq!(ab_read.operator_key, None);
    assert_eq!(ab_read.reason, None);

    let nodes = read_client
        .node_list(&NodeListRequest::default())
        .await
        .expect("node list");
    assert_eq!(nodes.nodes[0].banned, vec![format!("{GEN2}:1:11")]);
    assert_eq!(nodes.nodes[3].banned, vec![format!("{GEN2}:4:14")]);

    // 7. Remaining rejection mappings.
    // Open epoch -> 409 wrong_state.
    let open_req = ShardAbandonEpochRequest {
        request_id: None,
        shard: 2,
        generation: GEN2.to_string(),
        epoch: 2,
        sequencer: format!("{GEN2}:2:12"),
        members: vec![
            format!("{GEN2}:1:11"),
            format!("{GEN2}:2:12"),
            format!("{GEN2}:5:15"),
        ],
        waive_linearizability: true,
        accept_loss: true,
        reason: "open epoch".into(),
    };
    assert!(matches!(
        admin_client.abandon_epoch(&open_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "wrong_state"
                && env.error.description.contains("open")
    ));

    // Already recovered epoch with fresh request_id -> 409 wrong_state saying it already has an end.
    let mut fresh_recovered = valid_req.clone();
    fresh_recovered.request_id = None;
    assert!(matches!(
        admin_client.abandon_epoch(&fresh_recovered).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "wrong_state"
                && env.error.description.contains("already has an end")
                && env.error.description.contains("recovered")
    ));

    // Decided epoch -> 409 wrong_state saying it already has an end.
    backend.script_admin(Ok(Err(Rejected::WrongState {
        phase: Phase::Decided,
        version: Some(2),
    })));
    assert!(matches!(
        admin_client.abandon_epoch(&fresh_recovered).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "wrong_state"
                && env.error.description.contains("already has an end")
                && env.error.description.contains("decided")
                && env.error.description.contains('2')
    ));

    // A Closing WrongState (if ever produced) falls through to the plain
    // rejection text and never claims a member fence is on record.
    backend.script_admin(Ok(Err(Rejected::WrongState {
        phase: Phase::Closing,
        version: None,
    })));
    assert!(matches!(
        admin_client.abandon_epoch(&fresh_recovered).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "wrong_state"
                && env.error.description.contains("closing")
                && !env.error.description.contains("fence")
    ));

    // Empty reason is accepted on the wire and omitted from admin SHARD.INFO when unrecorded.
    let empty_reason_req = ShardAbandonEpochRequest {
        request_id: None,
        reason: String::new(),
        ..valid_req.clone()
    };
    backend.script_admin(Ok(Ok(autobus_core::registry::Applied::AbandonEpoch {
        banned: vec![inc(1, 11)],
    })));
    let empty_ok = admin_client
        .abandon_epoch(&empty_reason_req)
        .await
        .expect("empty reason accepted");
    assert_eq!(empty_ok.banned, vec![format!("{GEN2}:1:11")]);
    let last_cmd = backend
        .recorded_admin_commands()
        .pop()
        .expect("recorded command");
    assert!(matches!(
        last_cmd.1,
        Command::AbandonEpoch { ref reason, .. } if reason.is_empty()
    ));

    // Unknown epoch -> 404 not_found.
    let unknown_ep = ShardAbandonEpochRequest {
        request_id: None,
        epoch: 99,
        ..valid_req.clone()
    };
    assert!(matches!(
        admin_client.abandon_epoch(&unknown_ep).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 404 && env.error.reason == "not_found"
    ));

    // Scripted NotMember, Invalid, NotPermitted, Contradiction, NotReady, TooLarge, UnknownOutcome.
    backend.script_admin(Ok(Err(Rejected::NotMember { node: NodeId(77) })));
    assert!(matches!(
        admin_client.abandon_epoch(&fresh_recovered).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409 && env.error.reason == "not_member"
    ));

    backend.script_admin(Ok(Err(Rejected::Invalid)));
    assert!(matches!(
        admin_client.abandon_epoch(&fresh_recovered).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 400 && env.error.reason == "invalid_request"
    ));

    backend.script_admin(Ok(Err(Rejected::NotPermitted)));
    assert!(matches!(
        admin_client.abandon_epoch(&fresh_recovered).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
    ));

    backend.script_admin(Ok(Err(Rejected::Contradiction { node: NodeId(2) })));
    assert!(matches!(
        admin_client.abandon_epoch(&fresh_recovered).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409 && env.error.reason == "contradiction"
    ));

    backend.script_admin(Err(AdminError::NotReady));
    assert!(matches!(
        admin_client.abandon_epoch(&fresh_recovered).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 503
                && env.error.err_code == ERR_CODE_TEMPORARY_UNAVAILABLE
                && env.error.retryable
    ));

    backend.script_admin(Err(AdminError::TooLarge));
    assert!(matches!(
        admin_client.abandon_epoch(&fresh_recovered).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 413 && env.error.err_code == ERR_CODE_TOO_LARGE
    ));

    backend.script_admin(Err(AdminError::UnknownOutcome));
    assert!(matches!(
        admin_client.abandon_epoch(&fresh_recovered).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 504 && env.error.err_code == ERR_CODE_UNKNOWN_OUTCOME
    ));

    admin_client.close().await;
    read_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn shard_force_end_api_covers_both_forms_review_author_binding_idempotency_and_every_refusal()
{
    use autobus_core::registry::{ExpectedState, ReviewedEnd};

    let backend = StubBackend::new(CLUSTER, GEN2);
    let mut view = (*build_rich_view()).clone();
    let inc = |node: u64, slot: u64| Incarnation {
        generation: GEN2,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };
    let off = |v: u64| Offset::new(v).expect("offset");

    // Node 4 rebooted to slot 24 (blocked since) so epoch replica 4:14 differs
    // from NodeView::boot (4:24), verifying `gone` takes last boot 4:24.
    {
        let nm = Arc::make_mut(&mut view.nodes);
        let n4 = nm.get_mut(&NodeId(4)).expect("node 4");
        n4.boot = Some(Slot(24));
        n4.state = NodeState::Blocked;
        n4.up = false;
    }

    // Shard 0 epoch 1: Fenced with member 1 clean (tail 100), member 2 dirty
    // (tail 80), member 4 silent.
    let s0_k1 = EpochKey {
        generation: GEN2,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let s0_k2 = EpochKey {
        generation: GEN2,
        shard: ShardId(0),
        epoch: Epoch::new(2).expect("e2"),
    };
    {
        let s0 = Arc::make_mut(&mut view.shards[0]);
        s0.current = Some(s0_k2);
        s0.high_water = Epoch::new(2);
        s0.epochs = vec![
            Arc::new(EpochView {
                created: Slot(20),
                superseded: Some(Slot(30)),
                phase: Phase::Fenced,
                last_transition_ms: 15_000,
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
                                retained_bytes: 8_192,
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
                                retained_bytes: 4_096,
                                newest_ms: 0,
                            }),
                            ..MemberEvidence::default()
                        },
                        MemberEvidence::default(),
                    ],
                    ..EpochEvidence::default()
                }),
                ..stub::plain_epoch(s0_k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(4, 14)])
            }),
            Arc::new(EpochView {
                created: Slot(30),
                last_transition_ms: 15_000,
                ..stub::plain_epoch(s0_k2, inc(2, 12), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
            }),
        ];
    }

    // Shard 2 epoch 1: Recovered, unstopped initially, version 0, end 60,
    // locations on node 1 (1..=60), silent member 4 (durable 40).
    let s2_k1 = EpochKey {
        generation: GEN2,
        shard: ShardId(2),
        epoch: Epoch::FIRST,
    };
    {
        let s2 = Arc::make_mut(&mut view.shards[2]);
        s2.epochs[0] = Arc::new(EpochView {
            created: Slot(20),
            superseded: Some(Slot(28)),
            phase: Phase::Recovered,
            last_transition_ms: 12_000,
            fenced: vec![NodeId(1), NodeId(2)],
            committed_prefix: off(10),
            durable: vec![off(60), off(10), off(40)],
            decision: Some(Decision {
                decided_at: Slot(29),
                version: 0,
                end: off(60),
                losses: Vec::new(),
                sources: vec![Location {
                    node: NodeId(1),
                    range: OffsetRange::new(off(1), off(60)).expect("r"),
                }],
                retained_bytes: Some(4_096),
            }),
            recovered: Some(Slot(30)),
            locations: vec![Location {
                node: NodeId(1),
                range: OffsetRange::new(off(1), off(60)).expect("r"),
            }],
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s2_k1,
                            member: inc(1, 11),
                            answered_by: inc(1, 11),
                            applied: Slot(29),
                        }),
                        tail: Some(TailReport {
                            clean: true,
                            floor: Offset::ZERO,
                            tail: off(60),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(60),
                            retained_bytes: 4_096,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s2_k1,
                            member: inc(2, 12),
                            answered_by: inc(2, 12),
                            applied: Slot(29),
                        }),
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(10),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(10),
                            retained_bytes: 512,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence::default(),
                ],
                ..EpochEvidence::default()
            }),
            ..stub::plain_epoch(s2_k1, inc(2, 12), vec![inc(1, 11), inc(2, 12), inc(4, 14)])
        });
    }
    backend.set_registry_view(Some(Arc::new(view)));

    let admin_seed = NKeySeed::generate_user();
    let other_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    grant_in_view(&backend, other_seed.client_key(), Permissions::ALL);
    grant_in_view(&backend, read_seed.client_key(), Permissions::READ);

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
            dialer: None,
        })
        .await
        .expect("connect")
    };

    let admin_client = connect(admin_seed.clone()).await;
    let read_client = connect(read_seed).await;

    let fenced_preview = ShardForceEndRequest {
        request_id: None,
        shard: 0,
        generation: GEN2.to_string(),
        epoch: 1,
        expected_state: "fenced".into(),
        decision_version: None,
        loss_range: None,
        reviewed: None,
        gone: vec![format!("{GEN2}:4:24")],
        accept_loss: true,
        reason: String::new(),
        dry_run: true,
    };

    // 1. Non-admin is refused with 403 on BOTH dry_run and apply.
    assert!(matches!(
        read_client.force_end(&fenced_preview).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
    ));
    let mut non_admin_apply = fenced_preview.clone();
    non_admin_apply.dry_run = false;
    non_admin_apply.reviewed = Some(ReviewedEndInfo {
        end: 100,
        losses: Vec::new(),
    });
    assert!(matches!(
        read_client.force_end(&non_admin_apply).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
    ));
    assert!(backend.recorded_admin_commands().is_empty());

    // 2. Spoofed `by` on raw wire is rejected with 400; author mismatch at Backend::admin -> NotAdmin.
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
        r#"{{"shard":0,"generation":"{GEN2}","epoch":1,"expected_state":"fenced","gone":["{GEN2}:4:24"],"accept_loss":true,"dry_run":true,"by":"{}"}}"#,
        other_seed.client_key()
    );
    let mut raw = Vec::new();
    raw.extend_from_slice(&encode_connect(&conn));
    raw.extend_from_slice(&encode_sub("_INBOX.fe.*", "1"));
    raw.extend_from_slice(&encode_pub(
        "$AB.API.SHARD.FORCE_END",
        Some("_INBOX.fe.1"),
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

    assert_eq!(
        backend
            .admin(
                other_seed.client_key(),
                Command::ForceEnd {
                    request_id: [0x22; 16],
                    by: admin_seed.client_key(),
                    key: s0_k1,
                    expect: ExpectedState {
                        phase: Phase::Fenced,
                        version: None,
                    },
                    range: None,
                    reviewed: Some(ReviewedEnd {
                        end: off(100),
                        losses: Vec::new(),
                    }),
                    gone: vec![inc(4, 24)],
                    answers: Vec::new(),
                    accept_loss: true,
                    reason: String::new(),
                },
            )
            .await,
        Err(AdminError::NotAdmin)
    );

    // 3. Fenced dry-run: missing silent down node 4 -> 409 incomplete_evidence naming
    //    node 4 as down with boot 4:24; if node 4 is UP -> says up and may still answer
    //    without offering boot 4:24 (yet naming 4:24 directly is still allowed on the subject);
    //    stale boot 4:14 -> 409 stale_incarnation; clean preview -> end=100, losses=[].
    let mut missing_gone = fenced_preview.clone();
    missing_gone.gone.clear();
    assert!(matches!(
        admin_client.force_end(&missing_gone).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "incomplete_evidence"
                && env.error.description.contains("node 4 is down")
                && env.error.description.contains(&format!("{GEN2}:4:24"))
    ));

    // Flip node 4 to up: refusal states it is up and may still answer and does NOT offer 4:24,
    // while explicitly naming 4:24 in the subject itself still succeeds.
    {
        let mut live_view = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut live_view.nodes)
            .get_mut(&NodeId(4))
            .expect("node 4")
            .up = true;
        backend.set_registry_view(Some(Arc::new(live_view)));
    }
    let live_err = admin_client
        .force_end(&missing_gone)
        .await
        .expect_err("missing live node 4 refused");
    assert!(matches!(
        live_err,
        ClientError::Server(ref env)
            if env.error.code == 409
                && env.error.reason == "incomplete_evidence"
                && env.error.description.contains("node 4 is up")
                && env.error.description.contains("may still answer")
                && !env.error.description.contains(&format!("{GEN2}:4:24"))
    ));
    let live_named = admin_client
        .force_end(&fenced_preview)
        .await
        .expect("subject still allows naming a live node as gone");
    assert_eq!(live_named.end, Some(100));
    {
        let mut down_view = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut down_view.nodes)
            .get_mut(&NodeId(4))
            .expect("node 4")
            .up = false;
        backend.set_registry_view(Some(Arc::new(down_view)));
    }

    let mut stale_gone = fenced_preview.clone();
    stale_gone.gone = vec![format!("{GEN2}:4:14")];
    assert!(matches!(
        admin_client.force_end(&stale_gone).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "stale_incarnation"
                && env.error.description.contains("24")
    ));

    let clean_preview = admin_client
        .force_end(&fenced_preview)
        .await
        .expect("clean preview ok");
    assert!(clean_preview.dry_run);
    assert_eq!(clean_preview.end, Some(100));
    assert!(clean_preview.losses.is_empty());

    // Dirty preview when clean member 1 is also given up -> end=80, losses=[81:end].
    let dirty_preview_req = ShardForceEndRequest {
        gone: vec![format!("{GEN2}:1:11"), format!("{GEN2}:4:24")],
        ..fenced_preview.clone()
    };
    let dirty_preview = admin_client
        .force_end(&dirty_preview_req)
        .await
        .expect("dirty preview ok");
    assert_eq!(dirty_preview.end, Some(80));
    assert_eq!(
        dirty_preview.losses,
        vec![LossRangeInfo {
            first: 81,
            last: None
        }]
    );

    // 4. Fenced apply with mismatched review -> 409 review_changed (non-retryable).
    let req_id_fenced = [0xCD; 16];
    let bad_review_apply = ShardForceEndRequest {
        request_id: Some(encode_lower_hex(&req_id_fenced)),
        dry_run: false,
        reviewed: Some(ReviewedEndInfo {
            end: 90,
            losses: vec![LossRangeInfo {
                first: 91,
                last: None,
            }],
        }),
        ..dirty_preview_req.clone()
    };
    assert!(matches!(
        admin_client.force_end(&bad_review_apply).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "review_changed"
                && !env.error.retryable
                && env.error.description.contains("end=80")
                && env.error.description.contains("81:end")
                && env.error.end == Some(80)
                && env.error.losses
                    == Some(vec![LossRangeInfo {
                        first: 81,
                        last: None,
                    }])
    ));

    // 5. Fenced apply with exact review and empty reason succeeds, binds `by: caller`,
    //    is idempotent on same request_id, rejects conflicting request_id with NonceConflict,
    //    and omits empty reason from admin SHARD.INFO.
    let good_fenced_apply = ShardForceEndRequest {
        request_id: Some(encode_lower_hex(&req_id_fenced)),
        dry_run: false,
        reviewed: Some(ReviewedEndInfo {
            end: 80,
            losses: vec![LossRangeInfo {
                first: 81,
                last: None,
            }],
        }),
        ..dirty_preview_req.clone()
    };
    let applied = admin_client
        .force_end(&good_fenced_apply)
        .await
        .expect("fenced apply ok");
    assert!(!applied.dry_run);
    assert_eq!(applied.phase, "decided");
    assert_eq!(applied.decision_version, Some(0));
    assert_eq!(applied.end, Some(80));
    assert_eq!(
        applied.losses,
        vec![LossRangeInfo {
            first: 81,
            last: None
        }]
    );

    // Idempotent repeat with same request_id.
    let repeat = admin_client
        .force_end(&good_fenced_apply)
        .await
        .expect("idempotent repeat ok");
    assert_eq!(repeat, applied);

    // Conflicting fields under same request_id -> 409 nonce_conflict.
    let mut conflict = good_fenced_apply.clone();
    conflict.reason = "different reason".into();
    assert!(matches!(
        admin_client.force_end(&conflict).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409 && env.error.reason == "nonce_conflict"
    ));

    // SHARD.INFO for admin shows ForcedLoss with operator_key and omitted empty reason.
    let s0_info = admin_client.shard_info(ShardId(0)).await.expect("s0 info");
    assert_eq!(s0_info.epochs[0].phase, "decided");
    assert_eq!(s0_info.epochs[0].forced_losses.len(), 1);
    assert_eq!(
        s0_info.epochs[0].forced_losses[0].operator_key.as_deref(),
        Some(encode_user_public_key(admin_seed.client_key()).as_str())
    );
    assert_eq!(s0_info.epochs[0].forced_losses[0].reason, None);

    // 6. Recovered form on shard 2 epoch 1: unstopped preview still runs
    //    who_has and returns stop_required_sequencer alongside holders/warnings,
    //    while apply before confirm-stop fails with 409 stop_required naming
    //    the exact confirm-stop command; after confirm-stop, preview clears
    //    stop_required_sequencer, missing silent durable node 4 ->
    //    incomplete_evidence, and with both 1:11 and 4:24 -> apply bumps
    //    version 0 -> 1.
    let rec_preview_req = ShardForceEndRequest {
        request_id: None,
        shard: 2,
        generation: GEN2.to_string(),
        epoch: 1,
        expected_state: "recovered".into(),
        decision_version: Some(0),
        loss_range: Some(OffsetRangeInfo {
            first: 20,
            last: 30,
        }),
        reviewed: None,
        gone: vec![format!("{GEN2}:1:11"), format!("{GEN2}:4:24")],
        accept_loss: true,
        reason: "segment damaged".into(),
        dry_run: true,
    };
    let unstopped_preview = admin_client
        .force_end(&rec_preview_req)
        .await
        .expect("unstopped range preview succeeds with stop_required_sequencer");
    assert!(unstopped_preview.dry_run);
    assert_eq!(
        unstopped_preview.stop_required_sequencer.as_deref(),
        Some(format!("{GEN2}:2:12").as_str())
    );
    assert_eq!(unstopped_preview.holders.len(), 2);
    assert_eq!(unstopped_preview.warnings.len(), 1);

    let mut unstopped_apply = rec_preview_req.clone();
    unstopped_apply.dry_run = false;
    unstopped_apply.request_id = Some("01".repeat(16));
    let stop_err = admin_client
        .force_end(&unstopped_apply)
        .await
        .expect_err("unstopped apply must fail with stop_required");
    match stop_err {
        ClientError::Server(ref env) => {
            assert_eq!(env.error.code, 409);
            assert_eq!(env.error.reason, "stop_required");
            assert!(
                !env.error.description.contains("has loss"),
                "desc={}",
                env.error.description
            );
            assert!(
                env.error
                    .description
                    .contains("could still acknowledge records")
                    && env.error.description.contains("no longer runs")
                    && env.error.description.contains(&format!(
                        "autobus shard confirm-stop 2 --generation {GEN2} --epoch 1 --sequencer {GEN2}:2:12 --confirm-fenced --reason \"...\""
                    )),
                "desc={}",
                env.error.description
            );
        }
        other => panic!("expected 409 stop_required, got {other:?}"),
    }

    // Confirm stop on shard 2 epoch 1, then verify may_hold requires silent durable node 4.
    admin_client
        .confirm_stop(&ShardConfirmStopRequest {
            shard: 2,
            generation: GEN2.to_string(),
            epoch: 1,
            sequencer: format!("{GEN2}:2:12"),
            confirm_fenced: true,
            reason: "node 2 fenced".into(),
        })
        .await
        .expect("confirm stop ok");

    // Preview without gone is allowed for decided/recovered ranges (Rule 1):
    // who_has runs, reports each holder's status and liveness, names the
    // required incarnations in gone, and warns plainly about down holder 4.
    let mut rec_empty_gone = rec_preview_req.clone();
    rec_empty_gone.gone.clear();
    let rec_suggested = admin_client
        .force_end(&rec_empty_gone)
        .await
        .expect("empty-gone range preview succeeds and names incarnations");
    assert!(rec_suggested.dry_run);
    assert_eq!(rec_suggested.stop_required_sequencer, None);
    assert_eq!(
        rec_suggested.gone,
        vec![format!("{GEN2}:1:11"), format!("{GEN2}:4:24")]
    );
    assert_eq!(rec_suggested.holders.len(), 2);
    assert_eq!(
        (
            rec_suggested.holders[0].node_id,
            rec_suggested.holders[0].up,
            rec_suggested.holders[0].status.as_str()
        ),
        (1, true, "none")
    );
    assert_eq!(
        (
            rec_suggested.holders[1].node_id,
            rec_suggested.holders[1].up,
            rec_suggested.holders[1].status.as_str()
        ),
        (4, false, "no_answer")
    );
    assert_eq!(rec_suggested.warnings.len(), 1);
    assert!(
        rec_suggested.warnings[0].contains("nobody knows what it has")
            && rec_suggested.warnings[0].contains("given up with the rest if it comes back"),
        "warnings={:?}",
        rec_suggested.warnings
    );

    let mut rec_missing_4 = rec_preview_req.clone();
    rec_missing_4.gone = vec![format!("{GEN2}:1:11")];
    assert!(matches!(
        admin_client.force_end(&rec_missing_4).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "incomplete_evidence"
                && env.error.description.contains("node 4 is down")
                && env.error.description.contains(&format!("{GEN2}:4:24"))
    ));

    let rec_preview = admin_client
        .force_end(&rec_preview_req)
        .await
        .expect("rec preview ok");
    assert!(rec_preview.dry_run);
    assert_eq!(rec_preview.decision_version, Some(0));
    assert_eq!(
        rec_preview.losses,
        vec![LossRangeInfo {
            first: 20,
            last: Some(30)
        }]
    );

    let mut rec_apply = rec_preview_req.clone();
    rec_apply.dry_run = false;
    rec_apply.request_id = Some(encode_lower_hex(&[0xEF; 16]));
    let rec_applied = admin_client
        .force_end(&rec_apply)
        .await
        .expect("rec apply ok");
    assert!(!rec_applied.dry_run);
    assert_eq!(rec_applied.phase, "recovered");
    assert_eq!(rec_applied.decision_version, Some(1));
    assert_eq!(
        rec_applied.losses,
        vec![LossRangeInfo {
            first: 20,
            last: Some(30)
        }]
    );

    // Stale decision version 0 -> 409 wrong_state; overlapping range -> 400 invalid_request.
    let mut stale_v = rec_apply.clone();
    stale_v.request_id = None;
    assert!(matches!(
        admin_client.force_end(&stale_v).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "wrong_state"
                && env.error.description.contains('1')
    ));
    let mut overlap = rec_preview_req.clone();
    overlap.decision_version = Some(1);
    overlap.loss_range = Some(OffsetRangeInfo {
        first: 25,
        last: 35,
    });
    assert!(matches!(
        admin_client.force_end(&overlap).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 400 && env.error.reason == "invalid_request"
    ));

    // 7. Remaining refusal mappings: Open/Closing WrongState, UnknownEpoch, UnknownNode,
    //    NotPermitted, Exhausted, NotReady, TooLarge, UnknownOutcome.
    let open_fe = ShardForceEndRequest {
        shard: 0,
        epoch: 2,
        ..fenced_preview.clone()
    };
    assert!(matches!(
        admin_client.force_end(&open_fe).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "wrong_state"
                && env.error.description.contains("applied fence")
    ));

    let unknown_ep = ShardForceEndRequest {
        epoch: 99,
        ..fenced_preview.clone()
    };
    assert!(matches!(
        admin_client.force_end(&unknown_ep).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 404 && env.error.reason == "not_found"
    ));

    let unknown_node = ShardForceEndRequest {
        gone: vec![format!("{GEN2}:999:1")],
        ..rec_preview_req.clone()
    };
    let mut un_v1 = unknown_node;
    un_v1.decision_version = Some(1);
    un_v1.loss_range = Some(OffsetRangeInfo { first: 1, last: 5 });
    assert!(matches!(
        admin_client.force_end(&un_v1).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 404 && env.error.reason == "not_found"
    ));

    backend.script_admin(Ok(Err(Rejected::NotPermitted)));
    assert!(matches!(
        admin_client.force_end(&stale_v).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
    ));

    backend.script_admin(Ok(Err(Rejected::Exhausted)));
    assert!(matches!(
        admin_client.force_end(&stale_v).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409 && env.error.reason == "exhausted"
    ));

    backend.script_admin(Err(AdminError::NotReady));
    assert!(matches!(
        admin_client.force_end(&stale_v).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 503
                && env.error.err_code == ERR_CODE_TEMPORARY_UNAVAILABLE
                && env.error.retryable
    ));

    backend.script_admin(Err(AdminError::TooLarge));
    assert!(matches!(
        admin_client.force_end(&stale_v).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 413 && env.error.err_code == ERR_CODE_TOO_LARGE
    ));

    backend.script_admin(Err(AdminError::UnknownOutcome));
    assert!(matches!(
        admin_client.force_end(&stale_v).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 504 && env.error.err_code == ERR_CODE_UNKNOWN_OUTCOME
    ));

    // 8. Withdrawn source range (may_hold == {}, unknown retained_bytes):
    //    SHARD.INFO reports unheld_repair_ranges=[5:5], retained_bytes=None, and
    //    unheld_down_nodes naming both down members and down active/draining
    //    non-member storage nodes (omitting non-storage nodes); SHARD.LIST marks
    //    retained_bytes_lower_bound=true; SHARD.FORCE_END reviews (carrying
    //    unheld_down_nodes while down, empty once up) and applies 5:5 with gone=[].
    {
        let mut cur = (*backend.registry_view_snapshot().expect("view")).clone();
        cur.time_ms = 25_000;
        let nm = Arc::make_mut(&mut cur.nodes);
        for nv in nm.values_mut() {
            nv.up = true;
        }
        nm.get_mut(&NodeId(3)).expect("node 3").up = false;
        nm.insert(
            NodeId(4),
            autobus_core::registry::NodeView {
                url: "ws://127.0.0.1:18004".into(),
                roles: autobus_core::id::Roles::STORAGE,
                weight: 10,
                up: false,
                boot: Some(Slot(14)),
                ..stub::plain_node(4)
            },
        );
        nm.insert(
            NodeId(5),
            autobus_core::registry::NodeView {
                url: "ws://127.0.0.1:18005".into(),
                roles: autobus_core::id::Roles::SEQUENCER,
                weight: 0,
                up: false,
                boot: Some(Slot(15)),
                ..stub::plain_node(5)
            },
        );
        let s1 = Arc::make_mut(&mut cur.shards[1]);
        let s1_k2 = EpochKey {
            generation: GEN2,
            shard: ShardId(1),
            epoch: Epoch::new(2).expect("epoch 2"),
        };
        s1.epochs = vec![Arc::new(EpochView {
            created: Slot(30),
            superseded: Some(Slot(35)),
            phase: Phase::Decided,
            last_transition_ms: 15_000,
            fenced: vec![NodeId(1), NodeId(2), NodeId(3)],
            durable: vec![off(4), off(4), off(4)],
            decision: Some(Decision {
                decided_at: Slot(36),
                version: 0,
                end: off(7),
                losses: Vec::new(),
                sources: vec![Location {
                    node: NodeId(1),
                    range: OffsetRange::new(off(1), off(7)).expect("1:7"),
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
                            beyond: vec![OffsetRange::new(off(6), off(7)).expect("6:7")],
                            unavailable: vec![OffsetRange::new(off(5), off(5)).expect("5:5")],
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
            ..stub::plain_epoch(s1_k2, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
        })];
        backend.set_registry_view(Some(Arc::new(cur)));
    }
    // While recovery_takeover_timeout_ms has not elapsed (10 s < 15 s),
    // SHARD.INFO reports unheld_search_remaining_ms = Some(5_000).
    let s1_early = admin_client
        .shard_info(ShardId(1))
        .await
        .expect("s1 early info");
    assert_eq!(
        s1_early.epochs[0].unheld_repair_ranges,
        vec![OffsetRangeInfo { first: 5, last: 5 }]
    );
    assert_eq!(s1_early.epochs[0].unheld_search_remaining_ms, Some(5_000));
    assert_eq!(s1_early.epochs[0].unheld_down_nodes, vec![3, 4]);

    // After the wait (15 s >= 15 s), search wait clears while down member 3 and
    // non-member storage node 4 are still named (and sequencer-only node 5 is not).
    {
        let mut ready = (*backend.registry_view_snapshot().expect("view")).clone();
        ready.time_ms = 30_000;
        backend.set_registry_view(Some(Arc::new(ready)));
    }
    let s1_down = admin_client
        .shard_info(ShardId(1))
        .await
        .expect("s1 down info");
    assert_eq!(s1_down.epochs[0].unheld_search_remaining_ms, None);
    assert_eq!(s1_down.epochs[0].unheld_down_nodes, vec![3, 4]);

    let unheld_review_req = ShardForceEndRequest {
        request_id: None,
        shard: 1,
        generation: GEN2.to_string(),
        epoch: 2,
        expected_state: "decided".into(),
        decision_version: Some(0),
        loss_range: Some(OffsetRangeInfo { first: 5, last: 5 }),
        reviewed: None,
        gone: Vec::new(),
        accept_loss: true,
        reason: String::new(),
        dry_run: true,
    };
    let unheld_review_down = admin_client
        .force_end(&unheld_review_req)
        .await
        .expect("empty-gone review with down nodes ok");
    assert!(unheld_review_down.gone.is_empty());
    assert_eq!(unheld_review_down.unheld_down_nodes, vec![3, 4]);

    // Bring nodes 3 and 4 back UP (leaving sequencer-only node 5 down).
    {
        let mut all_up = (*backend.registry_view_snapshot().expect("view")).clone();
        let nm = Arc::make_mut(&mut all_up.nodes);
        nm.get_mut(&NodeId(3)).expect("node 3").up = true;
        nm.get_mut(&NodeId(4)).expect("node 4").up = true;
        backend.set_registry_view(Some(Arc::new(all_up)));
    }
    let s1_info = admin_client.shard_info(ShardId(1)).await.expect("s1 info");
    assert_eq!(
        s1_info.epochs[0]
            .decision
            .as_ref()
            .expect("dec")
            .retained_bytes,
        None
    );
    assert_eq!(
        s1_info.epochs[0].unheld_repair_ranges,
        vec![OffsetRangeInfo { first: 5, last: 5 }]
    );
    assert_eq!(s1_info.epochs[0].unheld_search_remaining_ms, None);
    assert!(s1_info.epochs[0].unheld_down_nodes.is_empty());
    let s_list = admin_client
        .shard_list(&ShardListRequest::default())
        .await
        .expect("shard list");
    assert!(s_list.shards[1].retained_bytes_lower_bound);

    let unheld_review = admin_client
        .force_end(&unheld_review_req)
        .await
        .expect("empty-gone review ok");
    assert!(unheld_review.gone.is_empty());
    assert!(unheld_review.unheld_down_nodes.is_empty());
    assert_eq!(
        unheld_review.losses,
        vec![LossRangeInfo {
            first: 5,
            last: Some(5),
        }]
    );
    let unheld_apply = admin_client
        .force_end(&ShardForceEndRequest {
            request_id: Some(encode_lower_hex(&[0x42; 16])),
            dry_run: false,
            ..unheld_review_req
        })
        .await
        .expect("empty-gone apply ok");
    assert_eq!(unheld_apply.decision_version, Some(1));
    assert!(unheld_apply.gone.is_empty());
    assert!(unheld_apply.unheld_down_nodes.is_empty());
    let s1_after = admin_client.shard_info(ShardId(1)).await.expect("s1 after");
    assert!(s1_after.epochs[0].unheld_repair_ranges.is_empty());

    admin_client.close().await;
    read_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn shard_force_end_plan_api_enforces_admin_dry_run_live_guard_and_exclusions() {
    use autobus_core::id::{Epoch, EpochKey, Incarnation, NodeId, Offset, ShardId, Slot};
    use autobus_core::range::OffsetRange;
    use autobus_core::registry::{
        Decision, EpochEvidence, EpochView, FenceReceipt, Location, MemberEvidence, NodeState,
        Phase, TailReport,
    };
    use autobus_nats::ShardForceEndPlanRequest;

    let backend = StubBackend::new(CLUSTER, GEN2);
    let mut view = (*build_rich_view()).clone();
    let inc = |node: u64, slot: u64| Incarnation {
        generation: GEN2,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };
    let off = |v: u64| Offset::new(v).expect("offset");

    // Node 4 is down at boot 24.
    {
        let nm = Arc::make_mut(&mut view.nodes);
        let n4 = nm.get_mut(&NodeId(4)).expect("node 4");
        n4.boot = Some(Slot(24));
        n4.state = NodeState::Blocked;
        n4.up = false;
    }

    // Shard 0 epoch 1: Closing (unfenced) naming node 4 -> excluded (`no_fence`).
    let s0_k1 = EpochKey {
        generation: GEN2,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    {
        let s0 = Arc::make_mut(&mut view.shards[0]);
        s0.epochs = vec![Arc::new(EpochView {
            created: Slot(20),
            superseded: Some(Slot(25)),
            phase: Phase::Closing,
            last_transition_ms: 10_000,
            committed_prefix: off(30),
            durable: vec![off(30), off(30), off(30)],
            ..stub::plain_epoch(s0_k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(4, 14)])
        })];
    }

    // Shard 1 epoch 1: Fenced with members 1 & 2 dirty and node 4 silent -> INCLUDED.
    let s1_k1 = EpochKey {
        generation: GEN2,
        shard: ShardId(1),
        epoch: Epoch::FIRST,
    };
    {
        let s1 = Arc::make_mut(&mut view.shards[1]);
        s1.epochs = vec![Arc::new(EpochView {
            created: Slot(20),
            superseded: Some(Slot(25)),
            phase: Phase::Fenced,
            last_transition_ms: 10_000,
            fenced: vec![NodeId(1), NodeId(2)],
            committed_prefix: off(50),
            durable: vec![off(70), off(50), off(40)],
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s1_k1,
                            member: inc(1, 11),
                            answered_by: inc(1, 11),
                            applied: Slot(26),
                        }),
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(70),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(70),
                            retained_bytes: 7_000,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s1_k1,
                            member: inc(2, 12),
                            answered_by: inc(2, 12),
                            applied: Slot(26),
                        }),
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(50),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(50),
                            retained_bytes: 5_000,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence::default(),
                ],
                ..EpochEvidence::default()
            }),
            ..stub::plain_epoch(s1_k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(4, 14)])
        })];
    }

    // Shard 2 epoch 1: Decided with node 4 sole holder of 41..=60 -> INCLUDED.
    let s2_k1 = EpochKey {
        generation: GEN2,
        shard: ShardId(2),
        epoch: Epoch::FIRST,
    };
    {
        let s2 = Arc::make_mut(&mut view.shards[2]);
        s2.epochs = vec![Arc::new(EpochView {
            created: Slot(20),
            superseded: Some(Slot(25)),
            phase: Phase::Decided,
            last_transition_ms: 10_000,
            fenced: vec![NodeId(1), NodeId(2), NodeId(4)],
            committed_prefix: off(40),
            durable: vec![off(40), off(40), off(60)],
            decision: Some(Decision {
                decided_at: Slot(27),
                version: 0,
                end: off(60),
                losses: Vec::new(),
                sources: vec![
                    Location {
                        node: NodeId(1),
                        range: OffsetRange::new(off(1), off(40)).expect("r"),
                    },
                    Location {
                        node: NodeId(2),
                        range: OffsetRange::new(off(1), off(40)).expect("r"),
                    },
                    Location {
                        node: NodeId(4),
                        range: OffsetRange::new(off(1), off(60)).expect("r"),
                    },
                ],
                retained_bytes: Some(6_000),
            }),
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s2_k1,
                            member: inc(1, 11),
                            answered_by: inc(1, 11),
                            applied: Slot(26),
                        }),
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
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s2_k1,
                            member: inc(2, 12),
                            answered_by: inc(2, 12),
                            applied: Slot(26),
                        }),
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
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s2_k1,
                            member: inc(4, 14),
                            answered_by: inc(4, 14),
                            applied: Slot(26),
                        }),
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(60),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(60),
                            retained_bytes: 6_000,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                ],
                ..EpochEvidence::default()
            }),
            ..stub::plain_epoch(s2_k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(4, 14)])
        })];
    }
    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);
    {
        let keys = Arc::make_mut(&mut view.keys);
        keys.insert(
            admin_seed.client_key(),
            KeyView {
                permissions: Permissions::ALL,
                name: None,
                by: None,
                changed: Slot(1),
            },
        );
        keys.insert(
            read_seed.client_key(),
            KeyView {
                permissions: Permissions::READ,
                name: None,
                by: None,
                changed: Slot(1),
            },
        );
    }
    // Start at time_ms = 20_000 (10 s after last_transition_ms = 10_000, less than
    // recovery_takeover_timeout_ms = 15_000) so shard 2 is initially held out.
    view.time_ms = 20_000;
    backend.set_registry_view(Some(Arc::new(view.clone())));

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
            dialer: None,
        })
        .await
        .expect("connect")
    };
    let admin_client = connect(admin_seed).await;
    let read_client = connect(read_seed).await;

    let plan_req = ShardForceEndPlanRequest {
        destroyed_node: format!("{GEN2}:4:24"),
        dry_run: true,
        after_shard: None,
    };

    // 1. Non-admin is refused with 403.
    assert!(matches!(
        read_client.force_end_plan(&plan_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
    ));

    // 2. dry_run=false is refused with 400.
    let mut bad_dry = plan_req.clone();
    bad_dry.dry_run = false;
    assert!(matches!(
        admin_client.force_end_plan(&bad_dry).await,
        Err(ClientError::Server(ref env)) if env.error.code == 400
    ));

    // 3. Live node 1 is refused with 409 node_is_up.
    let live_req = ShardForceEndPlanRequest {
        destroyed_node: format!("{GEN2}:1:11"),
        dry_run: true,
        after_shard: None,
    };
    assert!(matches!(
        admin_client.force_end_plan(&live_req).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409 && env.error.reason == "node_is_up"
    ));

    // 4a. Before recovery_takeover_timeout_ms elapses (10 s < 15 s), decided shard 2
    //     is excluded with `recovery_searching` and remaining seconds (5 s); only fenced
    //     shard 1 enters the plan.
    let early = admin_client
        .force_end_plan(&plan_req)
        .await
        .expect("early plan ok");
    assert!(early.dry_run);
    assert_eq!(early.entries.len(), 1);
    assert_eq!(
        (
            early.entries[0].shard,
            early.entries[0].expected_state.as_str()
        ),
        (1, "fenced")
    );
    assert_eq!(early.excluded.len(), 2);
    assert_eq!(
        (early.excluded[0].shard, early.excluded[0].reason.as_str()),
        (0, "no_fence")
    );
    assert_eq!(
        (early.excluded[1].shard, early.excluded[1].reason.as_str()),
        (2, "recovery_searching")
    );
    assert_eq!(
        early.excluded[1].detail,
        "recovery is still looking for a copy, try again after 5 s"
    );

    // 4b. Once recovery_takeover_timeout_ms has elapsed (20 s >= 15 s), down node 4
    //     produces both plan entries and 1 unfenced exclusion, proposing nothing.
    view.time_ms = 30_000;
    backend.set_registry_view(Some(Arc::new(view)));
    let resp = admin_client
        .force_end_plan(&plan_req)
        .await
        .expect("plan ok");
    assert!(resp.dry_run);
    assert_eq!(resp.cluster_id, CLUSTER.to_string());
    assert_eq!(resp.entries.len(), 2);
    assert_eq!(
        (
            resp.entries[0].shard,
            resp.entries[0].expected_state.as_str()
        ),
        (1, "fenced")
    );
    assert_eq!(
        (
            resp.entries[1].shard,
            resp.entries[1].expected_state.as_str()
        ),
        (2, "decided")
    );
    assert_eq!(resp.excluded.len(), 1);
    assert_eq!(
        (resp.excluded[0].shard, resp.excluded[0].reason.as_str()),
        (0, "no_fence")
    );
    assert!(backend.recorded_admin_commands().is_empty());

    admin_client.close().await;
    read_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

fn build_ops_view() -> RegistryView {
    let inc = |node: u64, slot: u64| Incarnation {
        generation: GEN2,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };
    let off = |v: u64| Offset::new(v).expect("offset");

    let mut nodes = BTreeMap::new();
    // Nodes 1, 2, 3 are active voters (ALL roles); node 4 is an active non-voter (ALL roles).
    for id in 1u64..=4 {
        nodes.insert(
            NodeId(id),
            NodeView {
                url: format!("wss://node-{id}.example:4222"),
                zone: Some(format!("az-{id}")),
                weight: 10,
                changed: Slot(10 + id),
                full: id == 4,
                boot: Some(Slot(5 + id)),
                ..stub::plain_node(id)
            },
        );
    }

    let k0 = EpochKey {
        generation: GEN2,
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
            ..stub::plain_epoch(k0, inc(1, 6), vec![inc(1, 6), inc(2, 7), inc(3, 8)])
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
        generation: GEN2,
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
            ..stub::plain_epoch(k1, inc(3, 8), vec![inc(1, 6), inc(2, 7), inc(3, 8)])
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
            cluster_id: CLUSTER,
            cluster_version: 1,
            generations: vec![GEN2],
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
async fn ops_endpoints_enforce_permissions_expect_dry_run_concerns_and_all_settings() {
    let backend = StubBackend::new(CLUSTER, GEN2);
    backend.set_registry_view(Some(Arc::new(build_ops_view())));

    let admin_seed = NKeySeed::generate_user();
    let other_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let pub_seed = NKeySeed::generate_user();
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    grant_in_view(&backend, other_seed.client_key(), Permissions::ALL);
    grant_in_view(&backend, read_seed.client_key(), Permissions::READ);
    grant_in_view(&backend, pub_seed.client_key(), Permissions::PUBLISH);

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
            dialer: None,
        })
        .await
        .expect("connect")
    };
    let admin_client = connect(admin_seed.clone()).await;
    let read_client = connect(read_seed).await;
    let pub_client = connect(pub_seed).await;

    // 1. Who may ask: READ and PUBLISH are refused (403) on all 6 admin subjects
    //    for both real and dry_run calls, proposing and rehearsing nothing.
    for client in [&read_client, &pub_client] {
        for dry_run in [false, true] {
            assert!(matches!(
                client
                    .config_set(&ConfigSetRequest {
                        dry_run,
                        trickle_rebalance_rate: Some(2),
                        ..ConfigSetRequest::default()
                    })
                    .await,
                Err(ClientError::Server(ref env))
                    if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
            ));
            assert!(matches!(
                client
                    .drain_node(&NodeDrainRequest {
                        node: 3,
                        expect: None,
                        force: false,
                        dry_run,
                    })
                    .await,
                Err(ClientError::Server(ref env))
                    if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
            ));
            assert!(matches!(
                client
                    .undrain_node(&NodeUndrainRequest {
                        node: 3,
                        expect: None,
                        dry_run,
                    })
                    .await,
                Err(ClientError::Server(ref env))
                    if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
            ));
            assert!(matches!(
                client
                    .promote_nodes(&NodePromoteRequest {
                        nodes: vec![4],
                        expect: None,
                        dry_run,
                    })
                    .await,
                Err(ClientError::Server(ref env))
                    if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
            ));
            assert!(matches!(
                client
                    .demote_node(&NodeDemoteRequest {
                        node: 3,
                        expect: None,
                        dry_run,
                    })
                    .await,
                Err(ClientError::Server(ref env))
                    if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
            ));
            assert!(matches!(
                client
                    .cancel_voters(&ClusterCancelVotersRequest {
                        requested_slot: None,
                        dry_run,
                    })
                    .await,
                Err(ClientError::Server(ref env))
                    if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
            ));
        }
    }
    assert!(backend.recorded_admin_commands().is_empty());
    assert!(backend.recorded_rehearse_commands().is_empty());

    // Author mismatch on Backend::rehearse returns AdminError::NotAdmin.
    assert_eq!(
        backend
            .rehearse(
                other_seed.client_key(),
                Command::Drain {
                    by: admin_seed.client_key(),
                    node: NodeId(3),
                    expect: Slot(13),
                    force: false,
                },
            )
            .await,
        Err(AdminError::NotAdmin)
    );
    backend.clear_rehearse_commands();

    // READ client sees the new view fields on INFO, NODE.LIST, SHARD.INFO, SHARD.LIST.
    let initial_info = read_client.cluster_info().await.expect("read info");
    assert_eq!(initial_info.configured_slot, 40);
    assert_eq!(initial_info.elected_slot, 30);
    assert_eq!(initial_info.moves.waiting, 0);
    assert_eq!(initial_info.moves.running, 0);
    assert_eq!(initial_info.moves.stalled, 0);
    assert!(initial_info.moves.has_place);
    let initial_nodes = read_client
        .node_list(&NodeListRequest::default())
        .await
        .expect("read nodes");
    let n4_init = initial_nodes
        .nodes
        .iter()
        .find(|n| n.node_id == 4)
        .expect("n4");
    assert_eq!(n4_init.changed_slot, 14);
    assert!(n4_init.full);
    assert!(!n4_init.draining);
    assert_eq!(n4_init.shards_to_give_up, 0);

    // 2. Edge refuses only what it cannot read (unknown/malformed JSON -> 400 without
    //    calling Backend), while forwarding invalid semantic values to the registry.
    let (mut ws, _) = connect_async(format!("ws://{addr}")).await.expect("raw ws");
    let mut parser = ServerParser::new(64 * 1024, 1 << 20);
    let ServerOp::Info(wire_info) = next_op(&mut ws, &mut parser).await else {
        panic!("expected INFO");
    };
    let nonce = wire_info.nonce.expect("nonce");
    let conn = ConnectInfo {
        verbose: false,
        pedantic: false,
        nkey: Some(admin_seed.public_key()),
        sig: Some(admin_seed.sign_nonce(&nonce).expect("sig")),
        protocol: Some(1),
        headers: true,
        ..ConnectInfo::default()
    };
    let bad_subjects = [
        "$AB.API.CONFIG.SET",
        "$AB.API.NODE.DRAIN",
        "$AB.API.NODE.UNDRAIN",
        "$AB.API.NODE.PROMOTE",
        "$AB.API.NODE.DEMOTE",
        "$AB.API.CLUSTER.CANCEL_VOTERS",
    ];
    let mut batch = Vec::new();
    batch.extend_from_slice(&encode_connect(&conn));
    batch.extend_from_slice(&encode_sub("_INBOX.bad.*", "1"));
    for (idx, subj) in bad_subjects.iter().enumerate() {
        batch.extend_from_slice(&encode_pub(
            subj,
            Some(&format!("_INBOX.bad.{idx}")),
            br#"{"unknown_field":true}"#,
        ));
    }
    ws.send(Message::Binary(Bytes::from(batch)))
        .await
        .expect("send bad batch");
    for _ in 0..bad_subjects.len() {
        let ServerOp::Msg { payload, .. } = next_op(&mut ws, &mut parser).await else {
            panic!("expected MSG");
        };
        let err: ErrorEnvelope = serde_json::from_slice(&payload).expect("err json");
        assert_eq!(err.error.code, 400);
        assert_eq!(err.error.err_code, ERR_CODE_INVALID_REQUEST);
    }
    assert!(backend.recorded_admin_commands().is_empty());
    assert!(backend.recorded_rehearse_commands().is_empty());

    // Invalid value (replication = 2) passes through edge to registry, not checked twice.
    assert!(matches!(
        admin_client
            .config_set(&ConfigSetRequest {
                replication: Some(2),
                ..ConfigSetRequest::default()
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 400 && env.error.reason == "invalid_request"
    ));
    assert_eq!(backend.recorded_admin_commands().len(), 1);
    assert!(matches!(
        &backend.recorded_admin_commands()[0].1,
        Command::SetConfig { expect, change, .. }
            if *expect == Slot(40) && change.replication == Some(2)
    ));
    backend.clear_admin_commands();

    // 3. Concerns on NODE.DRAIN:
    //    Node 4 is full, so only nodes 1, 2, 3 take storage seats (3 == R=3).
    //    Draining node 3 leaves 2 < 3 -> Concern::TooFewStores { left: 2, need: 3 }.
    //    Verify both dry_run and real call return the exact same concern, and dry_run
    //    calls rehearse (not admin).
    for dry_run in [true, false] {
        let err = admin_client
            .drain_node(&NodeDrainRequest {
                node: 3,
                expect: None,
                force: false,
                dry_run,
            })
            .await
            .expect_err("drain without force must be refused");
        let ClientError::Server(env) = err else {
            panic!("expected server error, got {err:?}");
        };
        assert_eq!(env.error.code, 409);
        assert_eq!(env.error.err_code, ERR_CODE_CONFLICT);
        assert_eq!(env.error.reason, "unsafe");
        assert!(env.error.description.contains('2'));
        assert!(env.error.description.contains('3'));
        assert!(env.error.description.contains("force"));
        let concerns = env.error.concerns.as_ref().expect("concerns");
        assert_eq!(concerns.len(), 1);
        assert_eq!(concerns[0].kind, "too_few_stores");
        assert!(concerns[0].forceable);
        assert_eq!(concerns[0].left, Some(2));
        assert_eq!(concerns[0].need, Some(3));
    }
    assert_eq!(backend.recorded_rehearse_commands().len(), 1);
    assert_eq!(backend.recorded_admin_commands().len(), 1);
    backend.clear_rehearse_commands();
    backend.clear_admin_commands();

    // Multi-concern check: when node 3 is the ONLY sequencer-taking node too,
    // draining it produces BOTH TooFewStores and NoSequencer.
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        let nm = Arc::make_mut(&mut v.nodes);
        nm.get_mut(&NodeId(1)).expect("n1").roles = Roles::STORAGE;
        nm.get_mut(&NodeId(2)).expect("n2").roles = Roles::STORAGE;
        backend.set_registry_view(Some(Arc::new(v)));
    }
    let multi_err = admin_client
        .drain_node(&NodeDrainRequest {
            node: 3,
            expect: Some(13),
            force: false,
            dry_run: true,
        })
        .await
        .expect_err("multi-concern drain");
    let ClientError::Server(multi_env) = multi_err else {
        panic!("expected server error");
    };
    let multi_concerns = multi_env.error.concerns.as_ref().expect("concerns");
    assert_eq!(multi_concerns.len(), 2);
    assert_eq!(multi_concerns[0].kind, "too_few_stores");
    assert!(multi_concerns[0].forceable);
    assert_eq!(multi_concerns[1].kind, "no_sequencer");
    assert!(multi_concerns[1].forceable);
    assert!(multi_env.error.description.contains("sequencer"));
    assert!(backend.recorded_admin_commands().is_empty());
    backend.clear_rehearse_commands();

    // Restore roles on nodes 1 & 2, and make node 4 not full so we can observe
    // has_place flip between "slot" and "node" cleanly.
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        let nm = Arc::make_mut(&mut v.nodes);
        nm.get_mut(&NodeId(1)).expect("n1").roles = Roles::ALL;
        nm.get_mut(&NodeId(2)).expect("n2").roles = Roles::ALL;
        backend.set_registry_view(Some(Arc::new(v)));
    }

    // Stale expect slot on NODE.DRAIN -> 409 changed with current_slot = Some(13).
    let stale_drain = admin_client
        .drain_node(&NodeDrainRequest {
            node: 3,
            expect: Some(9),
            force: true,
            dry_run: true,
        })
        .await
        .expect_err("stale expect");
    assert!(matches!(
        stale_drain,
        ClientError::Server(ref env)
            if env.error.code == 409
                && env.error.reason == "changed"
                && env.error.current_slot == Some(13)
                && env.error.description.contains("13")
    ));
    assert!(backend.recorded_admin_commands().is_empty());
    backend.clear_rehearse_commands();

    // dry_run with force: true succeeds via rehearse, proposes nothing, omits changed_slot.
    let dry_drain = admin_client
        .drain_node(&NodeDrainRequest {
            node: 3,
            expect: None,
            force: true,
            dry_run: true,
        })
        .await
        .expect("dry drain ok");
    assert!(dry_drain.dry_run);
    assert_eq!(dry_drain.node, 3);
    assert_eq!(dry_drain.expect, 13);
    assert_eq!(dry_drain.changed_slot, None);
    assert!(backend.recorded_admin_commands().is_empty());
    assert_eq!(backend.recorded_rehearse_commands().len(), 1);
    backend.clear_rehearse_commands();

    // Real drain with named expect = 13 and force = true mutates view and returns changed_slot.
    let drained = admin_client
        .drain_node(&NodeDrainRequest {
            node: 3,
            expect: Some(13),
            force: true,
            dry_run: false,
        })
        .await
        .expect("real drain ok");
    assert!(!drained.dry_run);
    assert_eq!(drained.node, 3);
    assert_eq!(drained.expect, 13);
    let drain_slot = drained.changed_slot.expect("changed_slot");
    assert_eq!(drain_slot, 51);
    assert_eq!(backend.recorded_admin_commands().len(), 1);
    backend.clear_admin_commands();

    // View now shows node 3 draining with 2 shards to give up, and shards 0 & 1 waiting for "node"
    // (because node 4 is full, leaving only 2 eligible storage nodes < R=3).
    let nodes_after_drain = read_client
        .node_list(&NodeListRequest::default())
        .await
        .expect("nodes after drain");
    let n3_drained = nodes_after_drain
        .nodes
        .iter()
        .find(|n| n.node_id == 3)
        .expect("n3");
    assert_eq!(n3_drained.changed_slot, drain_slot);
    assert!(n3_drained.draining);
    assert_eq!(n3_drained.shards_to_give_up, 2);

    let info_no_place = read_client.cluster_info().await.expect("info no place");
    assert_eq!(info_no_place.moves.waiting, 2);
    assert!(!info_no_place.moves.has_place);
    let s0_no_place = read_client.shard_info(ShardId(0)).await.expect("s0");
    assert!(s0_no_place.has_to_move);
    assert_eq!(s0_no_place.move_waiting_for.as_deref(), Some("node"));

    // Clearing node 4's full flag gives 3 eligible storage nodes (1, 2, 4) -> waits for "slot".
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut v.nodes)
            .get_mut(&NodeId(4))
            .expect("n4")
            .full = false;
        backend.set_registry_view(Some(Arc::new(v)));
    }
    let s0_has_place = read_client.shard_info(ShardId(0)).await.expect("s0 slot");
    assert!(s0_has_place.has_to_move);
    assert_eq!(s0_has_place.move_waiting_for.as_deref(), Some("slot"));
    let slist = read_client
        .shard_list(&ShardListRequest::default())
        .await
        .expect("slist");
    assert!(slist.shards[1].has_to_move);
    assert_eq!(slist.shards[1].move_waiting_for.as_deref(), Some("slot"));

    // 4. NODE.UNDRAIN: dry_run (omitted expect -> reads slot 51), stale expect -> changed,
    //    then real undrain returns new changed_slot and clears draining.
    let dry_undrain = admin_client
        .undrain_node(&NodeUndrainRequest {
            node: 3,
            expect: None,
            dry_run: true,
        })
        .await
        .expect("dry undrain");
    assert!(dry_undrain.dry_run);
    assert_eq!(dry_undrain.expect, drain_slot);
    assert_eq!(dry_undrain.changed_slot, None);
    assert!(backend.recorded_admin_commands().is_empty());
    backend.clear_rehearse_commands();

    assert!(matches!(
        admin_client
            .undrain_node(&NodeUndrainRequest {
                node: 3,
                expect: Some(13),
                dry_run: false,
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "changed"
                && env.error.current_slot == Some(drain_slot)
    ));
    backend.clear_admin_commands();

    let undrained = admin_client
        .undrain_node(&NodeUndrainRequest {
            node: 3,
            expect: Some(drain_slot),
            dry_run: false,
        })
        .await
        .expect("real undrain");
    assert!(!undrained.dry_run);
    assert_eq!(undrained.expect, drain_slot);
    assert_eq!(undrained.changed_slot, Some(52));
    let n3_active = read_client
        .node_list(&NodeListRequest::default())
        .await
        .expect("nodes")
        .nodes
        .into_iter()
        .find(|n| n.node_id == 3)
        .expect("n3");
    assert!(!n3_active.draining);
    assert_eq!(n3_active.shards_to_give_up, 0);
    backend.clear_admin_commands();

    // 5. Voter commands: PROMOTE (dry_run + real), CANCEL_VOTERS (dry_run + real),
    //    and DEMOTE including Concern::NoMajority (forceable == false).
    let dry_promote = admin_client
        .promote_nodes(&NodePromoteRequest {
            nodes: vec![4],
            expect: None,
            dry_run: true,
        })
        .await
        .expect("dry promote");
    assert!(dry_promote.dry_run);
    assert_eq!(dry_promote.expect, 30);
    assert_eq!(dry_promote.voter_replicas, vec![1, 2, 3, 4]);
    assert!(backend.recorded_admin_commands().is_empty());
    assert!(
        read_client
            .cluster_info()
            .await
            .expect("info")
            .voter_change
            .is_none()
    );
    backend.clear_rehearse_commands();

    let real_promote = admin_client
        .promote_nodes(&NodePromoteRequest {
            nodes: vec![4],
            expect: Some(30),
            dry_run: false,
        })
        .await
        .expect("real promote");
    assert!(!real_promote.dry_run);
    assert_eq!(real_promote.expect, 30);
    assert_eq!(real_promote.voter_replicas, vec![1, 2, 3, 4]);
    let change_info = read_client
        .cluster_info()
        .await
        .expect("info")
        .voter_change
        .expect("pending change");
    let change_slot = change_info.requested_slot;
    assert_eq!(change_slot, 53);
    assert!(!change_info.cancelled);
    backend.clear_admin_commands();

    // Stale requested slot on CANCEL_VOTERS -> 409 changed with current_slot = 53.
    assert!(matches!(
        admin_client
            .cancel_voters(&ClusterCancelVotersRequest {
                requested_slot: Some(1),
                dry_run: true,
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "changed"
                && env.error.current_slot == Some(change_slot)
    ));
    backend.clear_rehearse_commands();

    // dry_run CANCEL_VOTERS with omitted requested_slot reads change_slot and does not mutate view.
    let dry_cancel = admin_client
        .cancel_voters(&ClusterCancelVotersRequest {
            requested_slot: None,
            dry_run: true,
        })
        .await
        .expect("dry cancel");
    assert!(dry_cancel.dry_run);
    assert_eq!(dry_cancel.requested_slot, change_slot);
    assert!(backend.recorded_admin_commands().is_empty());
    assert!(
        !read_client
            .cluster_info()
            .await
            .expect("info")
            .voter_change
            .expect("change")
            .cancelled
    );
    backend.clear_rehearse_commands();

    // Real CANCEL_VOTERS sets cancelled = true in INFO.
    let real_cancel = admin_client
        .cancel_voters(&ClusterCancelVotersRequest {
            requested_slot: None,
            dry_run: false,
        })
        .await
        .expect("real cancel");
    assert!(!real_cancel.dry_run);
    assert_eq!(real_cancel.requested_slot, change_slot);
    assert!(
        read_client
            .cluster_info()
            .await
            .expect("info")
            .voter_change
            .expect("change")
            .cancelled
    );
    backend.clear_admin_commands();

    // Clear pending voter change and mark voter 3 down so demoting voter 2 triggers
    // Concern::NoMajority { left: 1, need: 2 } with forceable == false.
    {
        let mut v = (*backend.registry_view_snapshot().expect("view")).clone();
        Arc::make_mut(&mut v.cluster).change = None;
        Arc::make_mut(&mut v.nodes)
            .get_mut(&NodeId(3))
            .expect("n3")
            .up = false;
        backend.set_registry_view(Some(Arc::new(v)));
    }
    for dry_run in [true, false] {
        let err = admin_client
            .demote_node(&NodeDemoteRequest {
                node: 2,
                expect: None,
                dry_run,
            })
            .await
            .expect_err("no majority demote must fail");
        let ClientError::Server(env) = err else {
            panic!("expected server error");
        };
        assert_eq!(env.error.code, 409);
        assert_eq!(env.error.reason, "unsafe");
        assert!(env.error.description.contains('1'));
        assert!(env.error.description.contains('2'));
        assert!(env.error.description.contains("cannot be overridden"));
        let concerns = env.error.concerns.as_ref().expect("concerns");
        assert_eq!(concerns.len(), 1);
        assert_eq!(concerns[0].kind, "no_majority");
        assert!(!concerns[0].forceable);
        assert_eq!(concerns[0].left, Some(1));
        assert_eq!(concerns[0].need, Some(2));
    }
    assert_eq!(backend.recorded_rehearse_commands().len(), 1);
    assert_eq!(backend.recorded_admin_commands().len(), 1);
    backend.clear_rehearse_commands();
    backend.clear_admin_commands();

    // Demoting down voter 3 (leaving voters 1 & 2, both up -> 2 >= 2) succeeds in dry_run and real.
    let dry_demote = admin_client
        .demote_node(&NodeDemoteRequest {
            node: 3,
            expect: None,
            dry_run: true,
        })
        .await
        .expect("dry demote");
    assert!(dry_demote.dry_run);
    assert_eq!(dry_demote.node, 3);
    assert_eq!(dry_demote.expect, 30);
    assert_eq!(dry_demote.voter_replicas, vec![1, 2]);
    assert!(backend.recorded_admin_commands().is_empty());
    backend.clear_rehearse_commands();

    let real_demote = admin_client
        .demote_node(&NodeDemoteRequest {
            node: 3,
            expect: Some(30),
            dry_run: false,
        })
        .await
        .expect("real demote");
    assert!(!real_demote.dry_run);
    assert_eq!(real_demote.node, 3);
    assert_eq!(real_demote.expect, 30);
    assert_eq!(real_demote.voter_replicas, vec![1, 2]);
    backend.clear_admin_commands();

    // 6. CONFIG.SET: Concern::Replication + Concern::ShorterRetention, every one of
    //    the 20 settings, follow_interval_ms restart notice, and partial update.
    let default_retention = Settings::default().retention_ms;
    let all_20 = ConfigSetRequest {
        expect: None,
        force: false,
        dry_run: false,
        replication: Some(1),
        retention_ms: Some(3_600_000),
        dedup_window_ms: Some(60_000),
        liveness_interval_ms: Some(1_500),
        tick_interval_ms: Some(1_200),
        node_timeout_ms: Some(8_000),
        store_timeout_ms: Some(4_000),
        reseat_cooldown_ms: Some(45_000),
        follow_interval_ms: Some(250),
        max_tick_delta_ms: Some(30_000),
        placement_holddown_ms: Some(20_000),
        trickle_rebalance_rate: Some(4),
        recovery_takeover_timeout_ms: Some(25_000),
        fresh_dial_interval_ms: Some(90_000),
        lag_reply_budget_ms: Some(12_000),
        seal_clean_wait_ms: Some(750),
        max_planned_moves: Some(12),
        max_stalled_moves: Some(6),
        unrecovered_write_cap_bytes: Some(32 << 20),
        unrecovered_write_cap_age_ms: Some(300_000),
    };

    // Without force: both dry_run and real report Replication + ShorterRetention concerns.
    for dry_run in [true, false] {
        let mut req = all_20.clone();
        req.dry_run = dry_run;
        let err = admin_client
            .config_set(&req)
            .await
            .expect_err("config set without force must report concerns");
        let ClientError::Server(env) = err else {
            panic!("expected server error");
        };
        assert_eq!(env.error.code, 409);
        assert_eq!(env.error.reason, "unsafe");
        let concerns = env.error.concerns.as_ref().expect("concerns");
        assert_eq!(concerns.len(), 2);
        assert_eq!(concerns[0].kind, "replication");
        assert!(concerns[0].forceable);
        assert_eq!(concerns[0].current, Some(3));
        assert_eq!(concerns[1].kind, "shorter_retention");
        assert!(concerns[1].forceable);
        assert_eq!(concerns[1].current_ms, Some(default_retention));
        assert!(env.error.description.contains('3'));
        assert!(
            env.error
                .description
                .contains(&default_retention.to_string())
        );
    }
    backend.clear_rehearse_commands();
    backend.clear_admin_commands();

    // dry_run with force: true succeeds, reports follow_interval_ms restart notice,
    // omits changed_slot, and leaves INFO settings unchanged.
    let mut all_20_dry = all_20.clone();
    all_20_dry.force = true;
    all_20_dry.dry_run = true;
    let dry_cfg = admin_client
        .config_set(&all_20_dry)
        .await
        .expect("dry config set");
    assert!(dry_cfg.dry_run);
    assert_eq!(dry_cfg.expect, 40);
    assert_eq!(dry_cfg.changed_slot, None);
    assert!(dry_cfg.restart_required);
    assert!(
        dry_cfg
            .note
            .as_deref()
            .expect("note")
            .contains("next start")
    );
    assert!(backend.recorded_admin_commands().is_empty());
    assert_eq!(
        read_client
            .cluster_info()
            .await
            .expect("info")
            .settings
            .replication,
        3
    );
    backend.clear_rehearse_commands();

    // Real CONFIG.SET with force: true applies all 20 settings and updates INFO.
    let mut all_20_apply = all_20.clone();
    all_20_apply.force = true;
    all_20_apply.expect = Some(40);
    let applied_cfg = admin_client
        .config_set(&all_20_apply)
        .await
        .expect("real config set");
    assert!(!applied_cfg.dry_run);
    assert_eq!(applied_cfg.expect, 40);
    let cfg_slot = applied_cfg.changed_slot.expect("changed_slot");
    assert!(applied_cfg.restart_required);
    assert!(
        applied_cfg
            .note
            .as_deref()
            .expect("note")
            .contains("next start")
    );

    let after_all = read_client.cluster_info().await.expect("info after all 20");
    assert_eq!(after_all.configured_slot, cfg_slot);
    assert_eq!(after_all.settings.replication, 1);
    assert_eq!(after_all.settings.retention_ms, 3_600_000);
    assert_eq!(after_all.settings.dedup_window_ms, 60_000);
    assert_eq!(after_all.settings.liveness_interval_ms, 1_500);
    assert_eq!(after_all.settings.tick_interval_ms, 1_200);
    assert_eq!(after_all.settings.node_timeout_ms, 8_000);
    assert_eq!(after_all.settings.store_timeout_ms, 4_000);
    assert_eq!(after_all.settings.reseat_cooldown_ms, 45_000);
    assert_eq!(after_all.settings.follow_interval_ms, 250);
    assert_eq!(after_all.settings.max_tick_delta_ms, 30_000);
    assert_eq!(after_all.settings.placement_holddown_ms, 20_000);
    assert_eq!(after_all.settings.trickle_rebalance_rate, 4);
    assert_eq!(after_all.settings.recovery_takeover_timeout_ms, 25_000);
    assert_eq!(after_all.settings.fresh_dial_interval_ms, 90_000);
    assert_eq!(after_all.settings.lag_reply_budget_ms, 12_000);
    assert_eq!(after_all.settings.seal_clean_wait_ms, 750);
    assert_eq!(after_all.settings.max_planned_moves, 12);
    assert_eq!(after_all.settings.max_stalled_moves, 6);
    assert_eq!(after_all.settings.unrecovered_write_cap_bytes, 32 << 20);
    assert_eq!(after_all.settings.unrecovered_write_cap_age_ms, 300_000);

    // Partial update without follow_interval_ms changes only the named field and
    // omits restart_required / note.
    let partial_cfg = admin_client
        .config_set(&ConfigSetRequest {
            trickle_rebalance_rate: Some(9),
            ..ConfigSetRequest::default()
        })
        .await
        .expect("partial config set");
    assert!(!partial_cfg.dry_run);
    assert_eq!(partial_cfg.expect, cfg_slot);
    assert!(!partial_cfg.restart_required);
    assert_eq!(partial_cfg.note, None);
    let after_partial = read_client.cluster_info().await.expect("info partial");
    assert_eq!(after_partial.settings.trickle_rebalance_rate, 9);
    assert_eq!(after_partial.settings.follow_interval_ms, 250);
    assert_eq!(after_partial.settings.max_planned_moves, 12);

    // 7. When registry view is unavailable (None), omitted expect fails with 503
    //    ingress_not_ready, whereas a named expect still reaches Backend::admin.
    backend.set_registry_view(None);
    assert!(matches!(
        admin_client
            .config_set(&ConfigSetRequest {
                trickle_rebalance_rate: Some(1),
                ..ConfigSetRequest::default()
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 503
                && env.error.err_code == ERR_CODE_TEMPORARY_UNAVAILABLE
                && env.error.reason == "ingress_not_ready"
    ));
    backend.script_admin(Ok(Ok(Applied::SetConfig { changed: Slot(99) })));
    let named_no_view = admin_client
        .config_set(&ConfigSetRequest {
            expect: Some(88),
            trickle_rebalance_rate: Some(1),
            ..ConfigSetRequest::default()
        })
        .await
        .expect("named expect bypasses view read");
    assert_eq!(named_no_view.expect, 88);
    assert_eq!(named_no_view.changed_slot, Some(99));

    admin_client.close().await;
    read_client.close().await;
    pub_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn block_unblock_remove_endpoints_enforce_permissions_expect_dry_run_concerns_and_refusals() {
    let backend = StubBackend::new(CLUSTER, GEN2);
    backend.set_registry_view(Some(Arc::new(build_ops_view())));

    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let pub_seed = NKeySeed::generate_user();
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    grant_in_view(&backend, read_seed.client_key(), Permissions::READ);
    grant_in_view(&backend, pub_seed.client_key(), Permissions::PUBLISH);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let addr = handle.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let url = format!("ws://{addr}");
    let connect = |seed: NKeySeed| {
        let url = url.clone();
        async move {
            Client::connect(ClientConfig {
                servers: vec![url],
                seed,
                ca_pem: None,
                request_timeout: Duration::from_secs(3),
                verbose: false,
                dialer: None,
            })
            .await
            .expect("connect")
        }
    };
    let admin_client = connect(admin_seed.clone()).await;
    let read_client = connect(read_seed.clone()).await;
    let pub_client = connect(pub_seed.clone()).await;

    // 1. Non-admin keys are refused with 403 on NODE.{BLOCK,UNBLOCK,REMOVE}
    //    for both real and dry_run calls, without touching the backend.
    for client in [&read_client, &pub_client] {
        for dry_run in [false, true] {
            assert!(matches!(
                client
                    .block_node(&NodeBlockRequest {
                        node: 4,
                        expect: None,
                        force: false,
                        dry_run,
                    })
                    .await,
                Err(ClientError::Server(ref env))
                    if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
            ));
            assert!(matches!(
                client
                    .unblock_node(&NodeUnblockRequest {
                        node: 4,
                        expect: None,
                        dry_run,
                    })
                    .await,
                Err(ClientError::Server(ref env))
                    if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
            ));
            assert!(matches!(
                client
                    .remove_node(&NodeRemoveRequest {
                        node: 4,
                        expect: None,
                        force: false,
                        dry_run,
                    })
                    .await,
                Err(ClientError::Server(ref env))
                    if env.error.code == 403 && env.error.err_code == ERR_CODE_PERMISSION_DENIED
            ));
        }
    }
    assert!(backend.recorded_admin_commands().is_empty());
    assert!(backend.recorded_rehearse_commands().is_empty());

    // 2. Unknown fields (e.g. `force` on NODE.UNBLOCK) are rejected as 400.
    {
        let (mut ws, _) = connect_async(&url).await.expect("raw ws connect");
        let mut parser = ServerParser::new(64 * 1024, 1 << 20);
        let ServerOp::Info(wire_info) = next_op(&mut ws, &mut parser).await else {
            panic!("expected INFO");
        };
        let nonce = wire_info.nonce.expect("nonce");
        let conn = ConnectInfo {
            verbose: false,
            pedantic: false,
            nkey: Some(admin_seed.public_key()),
            sig: Some(admin_seed.sign_nonce(&nonce).expect("sig")),
            protocol: Some(1),
            headers: true,
            ..ConnectInfo::default()
        };
        ws.send(Message::Binary(encode_connect(&conn)))
            .await
            .expect("connect");
        ws.send(Message::Binary(encode_sub("_INBOX.unblock_bad", "1")))
            .await
            .expect("sub");
        ws.send(Message::Binary(encode_pub(
            "$AB.API.NODE.UNBLOCK",
            Some("_INBOX.unblock_bad"),
            br#"{"node":4,"force":true}"#,
        )))
        .await
        .expect("pub");
        let ServerOp::Msg { payload, .. } = next_op(&mut ws, &mut parser).await else {
            panic!("expected MSG");
        };
        let env: ErrorEnvelope = serde_json::from_slice(&payload).expect("error envelope");
        assert_eq!(env.error.code, 400);
        assert_eq!(env.error.err_code, ERR_CODE_INVALID_REQUEST);
        assert_eq!(env.error.reason, "invalid_request");
    }

    // 3. NODE.BLOCK: omitted expect resolves node 4's changed_slot (14),
    //    dry_run uses rehearse and leaves state Active, real updates state to Blocked.
    let dry_block = admin_client
        .block_node(&NodeBlockRequest {
            node: 4,
            expect: None,
            force: false,
            dry_run: true,
        })
        .await
        .expect("dry block");
    assert!(dry_block.dry_run);
    assert_eq!(dry_block.node, 4);
    assert_eq!(dry_block.expect, 14);
    assert_eq!(dry_block.changed_slot, None);
    assert!(backend.recorded_admin_commands().is_empty());
    assert_eq!(
        backend.recorded_rehearse_commands(),
        vec![(
            admin_seed.client_key(),
            Command::Block {
                by: admin_seed.client_key(),
                node: NodeId(4),
                expect: Slot(14),
                force: false,
            }
        )]
    );
    backend.clear_rehearse_commands();

    // Stale expect -> 409 changed with current_slot = 14.
    assert!(matches!(
        admin_client
            .block_node(&NodeBlockRequest {
                node: 4,
                expect: Some(9),
                force: false,
                dry_run: false,
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "changed"
                && env.error.current_slot == Some(14)
    ));
    backend.clear_admin_commands();

    // Scripted Block concerns (Unfinished + HidesLastCopy) both yield to force.
    backend.script_rehearse(Ok(Err(Rejected::Unsafe {
        concerns: vec![
            Concern::Unfinished { shards: 2 },
            Concern::HidesLastCopy { shards: 1 },
        ],
    })));
    let block_concerns = admin_client
        .block_node(&NodeBlockRequest {
            node: 4,
            expect: Some(14),
            force: false,
            dry_run: true,
        })
        .await
        .expect_err("block concerns");
    let ClientError::Server(env) = block_concerns else {
        panic!("expected server error");
    };
    assert_eq!(env.error.code, 409);
    assert_eq!(env.error.reason, "unsafe");
    let concerns = env.error.concerns.as_ref().expect("concerns");
    assert_eq!(concerns.len(), 2);
    assert_eq!(concerns[0].kind, "unfinished");
    assert!(concerns[0].forceable);
    assert_eq!(concerns[0].shards, Some(2));
    assert_eq!(concerns[1].kind, "hides_last_copy");
    assert!(concerns[1].forceable);
    assert_eq!(concerns[1].shards, Some(1));
    backend.clear_rehearse_commands();

    // Real NODE.BLOCK with force: true applies and transitions node 4 to Blocked.
    let real_block = admin_client
        .block_node(&NodeBlockRequest {
            node: 4,
            expect: Some(14),
            force: true,
            dry_run: false,
        })
        .await
        .expect("real block");
    assert!(!real_block.dry_run);
    assert_eq!(real_block.node, 4);
    assert_eq!(real_block.expect, 14);
    let block_slot = real_block.changed_slot.expect("changed_slot");
    assert_eq!(
        backend.recorded_admin_commands(),
        vec![(
            admin_seed.client_key(),
            Command::Block {
                by: admin_seed.client_key(),
                node: NodeId(4),
                expect: Slot(14),
                force: true,
            }
        )]
    );
    backend.clear_admin_commands();

    // 4. NODE.UNBLOCK: dry_run leaves Blocked, real restores Active.
    let dry_unblock = admin_client
        .unblock_node(&NodeUnblockRequest {
            node: 4,
            expect: None,
            dry_run: true,
        })
        .await
        .expect("dry unblock");
    assert!(dry_unblock.dry_run);
    assert_eq!(dry_unblock.node, 4);
    assert_eq!(dry_unblock.expect, block_slot);
    assert_eq!(dry_unblock.changed_slot, None);
    assert_eq!(
        backend.recorded_rehearse_commands(),
        vec![(
            admin_seed.client_key(),
            Command::Unblock {
                by: admin_seed.client_key(),
                node: NodeId(4),
                expect: Slot(block_slot),
            }
        )]
    );
    backend.clear_rehearse_commands();

    let real_unblock = admin_client
        .unblock_node(&NodeUnblockRequest {
            node: 4,
            expect: Some(block_slot),
            dry_run: false,
        })
        .await
        .expect("real unblock");
    assert!(!real_unblock.dry_run);
    assert_eq!(real_unblock.node, 4);
    assert_eq!(real_unblock.expect, block_slot);
    let unblock_slot = real_unblock.changed_slot.expect("unblock changed_slot");
    backend.clear_admin_commands();

    // 5. NODE.REMOVE refusals and concerns:
    //    - Active node -> Rejected::NodeIs { state: Active }
    let remove_active = admin_client
        .remove_node(&NodeRemoveRequest {
            node: 4,
            expect: None,
            force: false,
            dry_run: true,
        })
        .await
        .expect_err("remove active node must fail");
    let ClientError::Server(env) = remove_active else {
        panic!("expected server error");
    };
    assert_eq!(env.error.code, 409);
    assert_eq!(env.error.reason, "node_is");
    assert_eq!(env.error.node_state.as_deref(), Some("active"));
    assert!(env.error.description.contains("active"));
    assert!(env.error.description.contains("drained or blocked"));

    // Block node 4 again so remove proceeds past state check.
    let reblock = admin_client
        .block_node(&NodeBlockRequest {
            node: 4,
            expect: Some(unblock_slot),
            force: false,
            dry_run: false,
        })
        .await
        .expect("reblock 4");
    let reblock_slot = reblock.changed_slot.expect("reblock slot");

    //    - StillVotes (e.g., node 3 is a voter)
    backend.script_rehearse(Ok(Err(Rejected::StillVotes)));
    let still_votes = admin_client
        .remove_node(&NodeRemoveRequest {
            node: 3,
            expect: Some(13),
            force: true,
            dry_run: true,
        })
        .await
        .expect_err("still votes");
    let ClientError::Server(env) = still_votes else {
        panic!("expected server error");
    };
    assert_eq!(env.error.code, 409);
    assert_eq!(env.error.reason, "still_votes");
    assert!(env.error.description.contains("demote it first"));

    //    - StillAssigned { shards }
    backend.script_rehearse(Ok(Err(Rejected::StillAssigned { shards: 3 })));
    let still_assigned = admin_client
        .remove_node(&NodeRemoveRequest {
            node: 4,
            expect: Some(reblock_slot),
            force: true,
            dry_run: true,
        })
        .await
        .expect_err("still assigned");
    let ClientError::Server(env) = still_assigned else {
        panic!("expected server error");
    };
    assert_eq!(env.error.code, 409);
    assert_eq!(env.error.reason, "still_assigned");
    assert_eq!(env.error.shards, Some(3));
    assert!(env.error.description.contains("3 shards"));
    assert!(env.error.description.contains("drain or block it and wait"));

    //    - TakesLastCopy (forceable == false) + HasCopies (left 0, 1, 2; Some and None)
    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![
            Concern::TakesLastCopy { shards: 2 },
            Concern::HasCopies {
                shards: 5,
                left: 0,
                for_ms: Some(120_000),
            },
            Concern::HasCopies {
                shards: 2,
                left: 1,
                for_ms: Some(60_000),
            },
            Concern::HasCopies {
                shards: 1,
                left: 2,
                for_ms: None,
            },
        ],
    })));
    let remove_concerns = admin_client
        .remove_node(&NodeRemoveRequest {
            node: 4,
            expect: Some(reblock_slot),
            force: true,
            dry_run: false,
        })
        .await
        .expect_err("takes last copy cannot be forced");
    let ClientError::Server(env) = remove_concerns else {
        panic!("expected server error");
    };
    assert_eq!(env.error.code, 409);
    assert_eq!(env.error.reason, "unsafe");
    let concerns = env.error.concerns.as_ref().expect("concerns");
    assert_eq!(concerns.len(), 4);
    assert_eq!(concerns[0].kind, "takes_last_copy");
    assert!(!concerns[0].forceable);
    assert_eq!(concerns[0].shards, Some(2));
    assert!(concerns[0].description.contains("cannot be overridden"));
    assert_eq!(concerns[1].kind, "has_copies");
    assert!(concerns[1].forceable);
    assert_eq!(concerns[1].shards, Some(5));
    assert_eq!(concerns[1].left, Some(0));
    assert_eq!(concerns[1].for_ms, Some(120_000));
    assert!(concerns[1].description.contains("no copy left"));
    assert!(concerns[1].description.contains("120000 ms"));
    assert_eq!(concerns[2].kind, "has_copies");
    assert!(concerns[2].forceable);
    assert_eq!(concerns[2].shards, Some(2));
    assert_eq!(concerns[2].left, Some(1));
    assert_eq!(concerns[2].for_ms, Some(60_000));
    assert!(concerns[2].description.contains("only 1 copy"));
    assert!(
        concerns[2]
            .description
            .contains("one more failure loses it")
    );
    assert_eq!(concerns[3].kind, "has_copies");
    assert!(concerns[3].forceable);
    assert_eq!(concerns[3].shards, Some(1));
    assert_eq!(concerns[3].left, Some(2));
    assert_eq!(concerns[3].for_ms, None);
    assert!(concerns[3].description.contains("at least 2 copies"));
    assert!(concerns[3].description.contains("no time is known"));
    assert!(concerns[3].description.contains("no open epoch"));
    assert!(
        concerns[3]
            .description
            .contains("go only once the shard has one again")
    );
    backend.clear_admin_commands();
    backend.clear_rehearse_commands();

    // Real NODE.REMOVE on blocked non-voter node 4 succeeds (dry_run and real).
    let dry_remove = admin_client
        .remove_node(&NodeRemoveRequest {
            node: 4,
            expect: None,
            force: false,
            dry_run: true,
        })
        .await
        .expect("dry remove");
    assert!(dry_remove.dry_run);
    assert_eq!(dry_remove.node, 4);
    assert_eq!(dry_remove.expect, reblock_slot);
    assert_eq!(dry_remove.changed_slot, None);
    backend.clear_rehearse_commands();

    let real_remove = admin_client
        .remove_node(&NodeRemoveRequest {
            node: 4,
            expect: Some(reblock_slot),
            force: true,
            dry_run: false,
        })
        .await
        .expect("real remove");
    assert!(!real_remove.dry_run);
    assert_eq!(real_remove.node, 4);
    assert_eq!(real_remove.expect, reblock_slot);
    assert!(real_remove.changed_slot.is_some());
    assert_eq!(
        backend.recorded_admin_commands(),
        vec![(
            admin_seed.client_key(),
            Command::Remove {
                by: admin_seed.client_key(),
                node: NodeId(4),
                expect: Slot(reblock_slot),
                force: true,
            }
        )]
    );

    // Subsequent unblock on Removed node returns NodeIs { state: Removed }.
    let unblock_removed = admin_client
        .unblock_node(&NodeUnblockRequest {
            node: 4,
            expect: None,
            dry_run: true,
        })
        .await
        .expect_err("unblock removed node");
    let ClientError::Server(env) = unblock_removed else {
        panic!("expected server error");
    };
    assert_eq!(env.error.code, 409);
    assert_eq!(env.error.reason, "node_is");
    assert_eq!(env.error.node_state.as_deref(), Some("removed"));
    assert!(env.error.description.contains("joining as a new node"));

    // 6. Unavailable registry view: omitted expect returns 503 ingress_not_ready,
    //    named expect bypasses view lookup and reaches Backend::admin.
    backend.set_registry_view(None);
    for res in [
        admin_client
            .block_node(&NodeBlockRequest {
                node: 4,
                expect: None,
                force: false,
                dry_run: false,
            })
            .await
            .map(|_| ()),
        admin_client
            .unblock_node(&NodeUnblockRequest {
                node: 4,
                expect: None,
                dry_run: false,
            })
            .await
            .map(|_| ()),
        admin_client
            .remove_node(&NodeRemoveRequest {
                node: 4,
                expect: None,
                force: false,
                dry_run: false,
            })
            .await
            .map(|_| ()),
    ] {
        assert!(matches!(
            res,
            Err(ClientError::Server(ref env))
                if env.error.code == 503
                    && env.error.err_code == ERR_CODE_TEMPORARY_UNAVAILABLE
                    && env.error.reason == "ingress_not_ready"
        ));
    }
    backend.script_admin(Ok(Ok(Applied::Block { changed: Slot(90) })));
    let named = admin_client
        .block_node(&NodeBlockRequest {
            node: 4,
            expect: Some(80),
            force: false,
            dry_run: false,
        })
        .await
        .expect("named expect bypasses view read");
    assert_eq!(named.expect, 80);
    assert_eq!(named.changed_slot, Some(90));

    // 7. AdminError::NotReached { node } maps to retryable 503 naming the node
    //    (e.g. remove --force when another up node just died and does not answer).
    backend.script_admin(Err(AdminError::NotReached { node: NodeId(3) }));
    let not_reached = admin_client
        .remove_node(&NodeRemoveRequest {
            node: 4,
            expect: Some(90),
            force: true,
            dry_run: false,
        })
        .await
        .expect_err("not reached");
    let ClientError::Server(env) = not_reached else {
        panic!("expected server error for NotReached");
    };
    assert_eq!(env.error.code, 503);
    assert_eq!(env.error.err_code, ERR_CODE_TEMPORARY_UNAVAILABLE);
    assert!(env.error.retryable);
    assert_eq!(env.error.reason, "node_not_reached");
    assert_eq!(env.error.node, Some(3));
    assert!(env.error.description.contains("node 3"));
    assert!(env.error.description.contains("nothing was proposed"));

    // AdminError::NotReady on remove maps to retryable 503 (e.g. voters do not
    // yet hold all prior slots after a recent voter change).
    backend.script_admin(Err(AdminError::NotReady));
    let not_ready = admin_client
        .remove_node(&NodeRemoveRequest {
            node: 4,
            expect: Some(90),
            force: false,
            dry_run: false,
        })
        .await
        .expect_err("not ready");
    let ClientError::Server(env) = not_ready else {
        panic!("expected server error for NotReady");
    };
    assert_eq!(env.error.code, 503);
    assert_eq!(env.error.err_code, ERR_CODE_TEMPORARY_UNAVAILABLE);
    assert!(env.error.retryable);
    assert_eq!(env.error.reason, "not_ready");

    admin_client.close().await;
    read_client.close().await;
    pub_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn update_roles_keys_tokens_rebalance_and_multipage_lists_at_edge() {
    let backend = StubBackend::new(CLUSTER, GEN2);
    let mut view = build_ops_view();
    let admin_seed = NKeySeed::generate_user();
    let second_admin_seed = NKeySeed::generate_user();
    let worker_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    let pub_seed = NKeySeed::generate_user();

    // Give nodes 1, 2, 3 distinct zones (z1, z2, z3) and node 4 z3 (active, not full)
    // so moving node 1 into z2 drops active storage zones from 3 -> 2 (< R=3 -> FewerZones).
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
                ..stub::plain_node(5)
            },
        );
        let keys = Arc::make_mut(&mut view.keys);
        keys.insert(
            admin_seed.client_key(),
            KeyView {
                permissions: Permissions::ALL,
                name: Some("bootstrap-admin".into()),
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
                changed: Slot(2),
            },
        );
    }
    backend.set_registry_view(Some(Arc::new(view)));
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);
    backend.grant_key(pub_seed.client_key(), Permissions::PUBLISH);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let addr = handle.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let url = format!("ws://{addr}");
    let admin_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: admin_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("admin connect");
    let read_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: read_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("read connect");

    // 1. Non-admin (read-only) is refused with 403 on every new admin subject.
    assert!(matches!(
        read_client
            .update_node(&NodeUpdateRequest {
                node: 1,
                weight: Some(20),
                ..Default::default()
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    assert!(matches!(
        read_client
            .set_node_roles(&NodeRolesRequest {
                node: 1,
                roles: vec!["storage".into()],
                expect: None,
                force: false,
                dry_run: false,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    assert!(matches!(
        read_client
            .add_key(&KeyAddRequest {
                key: worker_seed.public_key(),
                permissions: vec!["read".into()],
                name: None,
                expect: None,
                dry_run: false,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    assert!(matches!(
        read_client
            .revoke_key(&KeyRevokeRequest {
                key: worker_seed.public_key(),
                expect: None,
                dry_run: false,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    assert!(matches!(
        read_client
            .revoke_token(&TokenRevokeRequest {
                token_id: "aa".repeat(16),
                dry_run: false,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));
    assert!(matches!(
        read_client
            .rebalance_shards(&ShardRebalanceRequest::default())
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 403
    ));

    // 2. NODE.UPDATE: FewerZones concern, force override, missing zone vs "zone": null,
    //    weight=0, URL change + NotReached text distinction, Removed/Unknown/Invalid/Changed,
    //    and lost-answer retry.
    let fewer_zones = admin_client
        .update_node(&NodeUpdateRequest {
            node: 1,
            zone: Some(Some("z2".into())),
            dry_run: true,
            ..Default::default()
        })
        .await
        .expect_err("fewer zones");
    match fewer_zones {
        ClientError::Server(env) => {
            assert_eq!(env.error.code, 409);
            assert_eq!(env.error.reason, "unsafe");
            let concerns = env.error.concerns.expect("concerns");
            assert_eq!(concerns.len(), 1);
            assert_eq!(concerns[0].kind, "fewer_zones");
            assert!(concerns[0].forceable);
            assert_eq!(concerns[0].left, Some(2));
            assert_eq!(concerns[0].need, Some(3));
        }
        other => panic!("expected unsafe FewerZones, got {other:?}"),
    }

    // Dry-run with force succeeds without mutating view.
    let dry_upd = admin_client
        .update_node(&NodeUpdateRequest {
            node: 1,
            zone: Some(Some("z2".into())),
            force: true,
            dry_run: true,
            ..Default::default()
        })
        .await
        .expect("dry update ok");
    assert!(dry_upd.dry_run);
    assert_eq!(dry_upd.changed_slot, None);
    assert_eq!(
        backend
            .registry_view_snapshot()
            .expect("v")
            .nodes
            .get(&NodeId(1))
            .expect("n1")
            .zone
            .as_deref(),
        Some("z1")
    );

    // Real NODE.UPDATE omitting "zone" leaves zone as "z1" and changes weight only.
    let upd_weight = admin_client
        .update_node(&NodeUpdateRequest {
            node: 1,
            expect: Some(11),
            weight: Some(25),
            ..Default::default()
        })
        .await
        .expect("weight update");
    let slot_w = upd_weight.changed_slot.expect("changed_slot");
    let n1_after_w = backend
        .registry_view_snapshot()
        .expect("v")
        .nodes
        .get(&NodeId(1))
        .expect("n1")
        .clone();
    assert_eq!(n1_after_w.zone.as_deref(), Some("z1"));
    assert_eq!(n1_after_w.weight, 25);

    // Lost-answer retry with the SAME old expect=11 succeeds (no-op idempotent, not Changed!).
    let retry_w = admin_client
        .update_node(&NodeUpdateRequest {
            node: 1,
            expect: Some(11),
            weight: Some(25),
            ..Default::default()
        })
        .await
        .expect("lost-answer retry ok");
    assert_eq!(retry_w.changed_slot, Some(slot_w));

    // Stale expect for a DIFFERENT change returns 409 Changed with current_slot = slot_w.
    assert!(matches!(
        admin_client
            .update_node(&NodeUpdateRequest {
                node: 1,
                expect: Some(11),
                weight: Some(30),
                ..Default::default()
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "changed"
                && env.error.current_slot == Some(slot_w)
    ));

    // "zone": null removes the zone (force needed since removing z1 from node 1 leaves z2, z3 + None -> 3 zones, so no FewerZones needed, wait: None is a distinct zone key in BTreeSet<Option<&String>>, so 3 zones remain!).
    let upd_clear_zone = admin_client
        .update_node(&NodeUpdateRequest {
            node: 1,
            expect: Some(slot_w),
            zone: Some(None),
            ..Default::default()
        })
        .await
        .expect("clear zone");
    let slot_cz = upd_clear_zone.changed_slot.expect("slot");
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

    // Setting zone back to "z1" succeeds.
    let upd_set_zone = admin_client
        .update_node(&NodeUpdateRequest {
            node: 1,
            expect: Some(slot_cz),
            zone: Some(Some("z1".into())),
            ..Default::default()
        })
        .await
        .expect("restore zone");
    let slot_sz = upd_set_zone.changed_slot.expect("slot");
    assert_eq!(
        backend
            .registry_view_snapshot()
            .expect("v")
            .nodes
            .get(&NodeId(1))
            .expect("n1")
            .zone
            .as_deref(),
        Some("z1")
    );

    // URL update dial-back failure (AdminError::NotReached) says nobody with node's key answered at new URL.
    backend.script_admin(Err(AdminError::NotReached { node: NodeId(1) }));
    let url_nr = admin_client
        .update_node(&NodeUpdateRequest {
            node: 1,
            expect: Some(slot_sz),
            url: Some("ws://127.0.0.1:9999".into()),
            ..Default::default()
        })
        .await
        .expect_err("url not reached");
    match url_nr {
        ClientError::Server(env) => {
            assert_eq!(env.error.code, 503);
            assert!(env.error.retryable);
            assert_eq!(env.error.reason, "node_not_reached");
            assert_eq!(env.error.node, Some(1));
            assert!(
                env.error.description.contains("new URL"),
                "desc={}",
                env.error.description
            );
            assert!(
                env.error.description.contains("key of node 1"),
                "desc={}",
                env.error.description
            );
        }
        other => panic!("expected node_not_reached, got {other:?}"),
    }

    // Contrast with NODE.REMOVE NotReached: says node counts as up and did not answer.
    backend.script_admin(Err(AdminError::NotReached { node: NodeId(1) }));
    let rem_nr = admin_client
        .remove_node(&NodeRemoveRequest {
            node: 4,
            expect: Some(14),
            force: true,
            dry_run: false,
        })
        .await
        .expect_err("remove not reached");
    match rem_nr {
        ClientError::Server(env) => {
            assert_eq!(env.error.reason, "node_not_reached");
            assert!(
                env.error.description.contains("counts as up"),
                "desc={}",
                env.error.description
            );
            assert!(
                !env.error.description.contains("new URL"),
                "desc={}",
                env.error.description
            );
        }
        other => panic!("expected remove not_reached, got {other:?}"),
    }

    // Refusals on NODE.UPDATE: UnknownNode (404), NodeIs(Removed) (409), Invalid (400: empty, weight>64, empty zone).
    assert!(matches!(
        admin_client
            .update_node(&NodeUpdateRequest {
                node: 99,
                weight: Some(10),
                ..Default::default()
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 404 && env.error.reason == "not_found"
    ));
    assert!(matches!(
        admin_client
            .update_node(&NodeUpdateRequest {
                node: 5,
                weight: Some(10),
                ..Default::default()
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "node_is"
                && env.error.node_state.as_deref() == Some("removed")
    ));
    assert!(matches!(
        admin_client
            .update_node(&NodeUpdateRequest {
                node: 1,
                ..Default::default()
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 400
    ));
    assert!(matches!(
        admin_client
            .update_node(&NodeUpdateRequest {
                node: 1,
                weight: Some(65),
                ..Default::default()
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 400
    ));
    assert!(matches!(
        admin_client
            .update_node(&NodeUpdateRequest {
                node: 1,
                zone: Some(Some(String::new())),
                ..Default::default()
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 400
    ));

    // 3. NODE.ROLES: dry_run, real update, lost-answer retry, Unsafe (TooFewStores/NoSequencer/FewerZones) + force.
    let dry_roles = admin_client
        .set_node_roles(&NodeRolesRequest {
            node: 4,
            roles: vec!["storage".into(), "sequencer".into()],
            expect: None,
            force: false,
            dry_run: true,
        })
        .await
        .expect("dry roles");
    assert!(dry_roles.dry_run);
    assert_eq!(dry_roles.roles, vec!["storage", "sequencer"]);
    assert_eq!(dry_roles.changed_slot, None);

    let set_roles = admin_client
        .set_node_roles(&NodeRolesRequest {
            node: 4,
            roles: vec!["storage".into(), "sequencer".into()],
            expect: Some(14),
            force: false,
            dry_run: false,
        })
        .await
        .expect("set roles");
    let roles_slot = set_roles.changed_slot.expect("roles slot");
    // Lost-answer retry with old expect=14 succeeds.
    let retry_roles = admin_client
        .set_node_roles(&NodeRolesRequest {
            node: 4,
            roles: vec!["storage".into(), "sequencer".into()],
            expect: Some(14),
            force: false,
            dry_run: false,
        })
        .await
        .expect("retry roles");
    assert_eq!(retry_roles.changed_slot, Some(roles_slot));

    // Dropping STORAGE from node 1 triggers FewerZones (since node 1 is sole holder of z1).
    let roles_unsafe = admin_client
        .set_node_roles(&NodeRolesRequest {
            node: 1,
            roles: vec!["sequencer".into()],
            expect: Some(slot_sz),
            force: false,
            dry_run: false,
        })
        .await
        .expect_err("roles unsafe");
    assert!(matches!(
        roles_unsafe,
        ClientError::Server(ref env)
            if env.error.code == 409
                && env.error.reason == "unsafe"
                && env.error.concerns.as_ref().is_some_and(|c| c.iter().any(|x| x.kind == "fewer_zones"))
    ));
    let roles_forced = admin_client
        .set_node_roles(&NodeRolesRequest {
            node: 1,
            roles: vec!["sequencer".into()],
            expect: Some(slot_sz),
            force: true,
            dry_run: false,
        })
        .await
        .expect("roles forced");
    assert!(roles_forced.changed_slot.is_some());

    // Setting weight=0 on node 2 while only 3 storage nodes remain (2, 3, 4) triggers
    // TooFewStores { left: 2, need: 3 } AND FewerZones { left: 1, need: 2 }.
    let weight_zero_unsafe = admin_client
        .update_node(&NodeUpdateRequest {
            node: 2,
            weight: Some(0),
            dry_run: true,
            ..Default::default()
        })
        .await
        .expect_err("weight 0 unsafe");
    match weight_zero_unsafe {
        ClientError::Server(env) => {
            assert_eq!(env.error.code, 409);
            assert_eq!(env.error.reason, "unsafe");
            let concerns = env.error.concerns.expect("concerns");
            assert!(
                concerns
                    .iter()
                    .any(|c| c.kind == "too_few_stores" && c.left == Some(2) && c.need == Some(3))
            );
            assert!(
                concerns
                    .iter()
                    .any(|c| c.kind == "fewer_zones" && c.left == Some(1) && c.need == Some(2))
            );
        }
        other => panic!("expected TooFewStores + FewerZones, got {other:?}"),
    }

    // Dry-run dropping SEQUENCER from the only remaining sequencer triggers NoSequencer.
    {
        let mut v = (*backend.registry_view_snapshot().expect("v")).clone();
        let nodes = Arc::make_mut(&mut v.nodes);
        nodes.get_mut(&NodeId(2)).expect("n2").roles = Roles::STORAGE;
        nodes.get_mut(&NodeId(3)).expect("n3").roles = Roles::STORAGE;
        nodes.get_mut(&NodeId(4)).expect("n4").roles = Roles::STORAGE;
        backend.set_registry_view(Some(Arc::new(v)));
    }
    let no_seq = admin_client
        .set_node_roles(&NodeRolesRequest {
            node: 1,
            roles: vec!["storage".into()],
            expect: None,
            force: false,
            dry_run: true,
        })
        .await
        .expect_err("no sequencer");
    assert!(matches!(
        no_seq,
        ClientError::Server(ref env)
            if env.error.code == 409
                && env.error.reason == "unsafe"
                && env.error.concerns.as_ref().is_some_and(|c| c.iter().any(|x| x.kind == "no_sequencer"))
    ));
    // Invalid empty roles / unknown role return 400.
    assert!(matches!(
        admin_client
            .set_node_roles(&NodeRolesRequest {
                node: 1,
                roles: Vec::new(),
                expect: None,
                force: false,
                dry_run: true,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 400
    ));
    assert!(matches!(
        admin_client
            .add_key(&KeyAddRequest {
                key: worker_seed.public_key(),
                permissions: vec!["read".into()],
                name: Some(String::new()),
                expect: None,
                dry_run: true,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 400
    ));
    assert!(matches!(
        admin_client
            .revoke_token(&TokenRevokeRequest {
                token_id: "not-hex".into(),
                dry_run: true,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 400
    ));

    // 4. KEY.ADD, KEY.REVOKE, KEY.LIST (active vs include_revoked), re-adding a revoked key, LastAdmin.
    // Revoking the sole active admin key fails with LastAdmin (409, non-retryable, never forceable).
    let last_admin_revoke = admin_client
        .revoke_key(&KeyRevokeRequest {
            key: admin_seed.public_key(),
            expect: Some(1),
            dry_run: false,
        })
        .await
        .expect_err("last admin revoke");
    assert!(matches!(
        last_admin_revoke,
        ClientError::Server(ref env)
            if env.error.code == 409 && !env.error.retryable && env.error.reason == "last_admin"
    ));

    // Demoting the sole active admin key via KEY.ADD (dropping admin) also fails with LastAdmin.
    let last_admin_add = admin_client
        .add_key(&KeyAddRequest {
            key: admin_seed.public_key(),
            permissions: vec!["publish".into(), "read".into()],
            name: None,
            expect: Some(1),
            dry_run: false,
        })
        .await
        .expect_err("last admin demote");
    assert!(matches!(
        last_admin_add,
        ClientError::Server(ref env) if env.error.code == 409 && env.error.reason == "last_admin"
    ));

    // Add worker key with [publish, read] and name "worker-1", then replace with [read] only (full set!).
    let added = admin_client
        .add_key(&KeyAddRequest {
            key: worker_seed.public_key(),
            permissions: vec!["publish".into(), "read".into()],
            name: Some("worker-1".into()),
            expect: Some(0),
            dry_run: false,
        })
        .await
        .expect("add worker");
    let add_slot = added.changed_slot.expect("add slot");
    // Lost-answer retry with expect=0 succeeds.
    let retry_add = admin_client
        .add_key(&KeyAddRequest {
            key: worker_seed.public_key(),
            permissions: vec!["publish".into(), "read".into()],
            name: Some("worker-1".into()),
            expect: Some(0),
            dry_run: false,
        })
        .await
        .expect("retry add");
    assert_eq!(retry_add.changed_slot, Some(add_slot));

    // Replace permissions with [read] only (omitting name preserves "worker-1").
    let narrowed = admin_client
        .add_key(&KeyAddRequest {
            key: worker_seed.public_key(),
            permissions: vec!["read".into()],
            name: None,
            expect: Some(add_slot),
            dry_run: false,
        })
        .await
        .expect("narrow perms");
    let narrow_slot = narrowed.changed_slot.expect("narrow slot");
    let active_keys = admin_client
        .key_list(&KeyListRequest::default())
        .await
        .expect("key list");
    let wk = active_keys
        .keys
        .iter()
        .find(|k| k.key == worker_seed.public_key())
        .expect("worker listed");
    assert_eq!(wk.permissions, vec!["read"]);
    assert_eq!(wk.name.as_deref(), Some("worker-1"));
    assert_eq!(wk.by.as_deref(), Some(admin_seed.public_key().as_str()));
    assert_eq!(wk.changed_slot, narrow_slot);

    // Revoke worker key: hidden from default KEY.LIST, visible with include_revoked: true.
    let revoked = admin_client
        .revoke_key(&KeyRevokeRequest {
            key: worker_seed.public_key(),
            expect: Some(narrow_slot),
            dry_run: false,
        })
        .await
        .expect("revoke worker");
    let revoke_slot = revoked.changed_slot.expect("revoke slot");
    // Lost-answer retry on KEY.REVOKE with old expect succeeds idempotently.
    let retry_rev = admin_client
        .revoke_key(&KeyRevokeRequest {
            key: worker_seed.public_key(),
            expect: Some(narrow_slot),
            dry_run: false,
        })
        .await
        .expect("retry revoke");
    assert_eq!(retry_rev.changed_slot, Some(revoke_slot));

    let default_list = admin_client
        .key_list(&KeyListRequest::default())
        .await
        .expect("default list");
    assert!(
        !default_list
            .keys
            .iter()
            .any(|k| k.key == worker_seed.public_key()),
        "revoked key must be hidden by default"
    );
    let all_list = admin_client
        .key_list(&KeyListRequest {
            after: None,
            limit: None,
            include_revoked: true,
        })
        .await
        .expect("all list");
    let rev_entry = all_list
        .keys
        .iter()
        .find(|k| k.key == worker_seed.public_key())
        .expect("revoked key visible with include_revoked");
    assert!(rev_entry.permissions.is_empty());
    assert_eq!(rev_entry.changed_slot, revoke_slot);

    // Re-adding the revoked key with expect=0 fails Changed(revoke_slot), while using
    // omitted expect OR expect=rev_entry.changed_slot succeeds cleanly!
    assert!(matches!(
        admin_client
            .add_key(&KeyAddRequest {
                key: worker_seed.public_key(),
                permissions: vec!["publish".into()],
                name: None,
                expect: Some(0),
                dry_run: false,
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "changed"
                && env.error.current_slot == Some(revoke_slot)
    ));
    let readded = admin_client
        .add_key(&KeyAddRequest {
            key: worker_seed.public_key(),
            permissions: vec!["publish".into()],
            name: None,
            expect: None,
            dry_run: false,
        })
        .await
        .expect("re-add revoked key with omitted expect");
    assert_eq!(readded.expect, revoke_slot);
    assert!(readded.changed_slot.expect("readd slot") > revoke_slot);

    // Add second admin, create a token with it, then revoke second admin -> token uses_left becomes 0.
    admin_client
        .add_key(&KeyAddRequest {
            key: second_admin_seed.public_key(),
            permissions: vec!["admin".into(), "read".into()],
            name: Some("ops-2".into()),
            expect: None,
            dry_run: false,
        })
        .await
        .expect("add second admin");
    let second_admin_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: second_admin_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("second admin connect");
    let tok_a = autobus_core::id::JoinToken {
        cluster: CLUSTER,
        token: TokenId([0xaa; 16]),
        secret: [0x11; 32],
    };
    second_admin_client
        .create_token(&TokenCreateRequest::from_join_token(
            &tok_a,
            900_000,
            4,
            Roles::ALL,
        ))
        .await
        .expect("create token by second admin");
    let tok_b = autobus_core::id::JoinToken {
        cluster: CLUSTER,
        token: TokenId([0xbb; 16]),
        secret: [0x22; 32],
    };
    admin_client
        .create_token(&TokenCreateRequest::from_join_token(
            &tok_b,
            900_000,
            3,
            Roles::STORAGE,
        ))
        .await
        .expect("create token by primary admin");
    let tok_c = autobus_core::id::JoinToken {
        cluster: CLUSTER,
        token: TokenId([0xcc; 16]),
        secret: [0x33; 32],
    };
    admin_client
        .create_token(&TokenCreateRequest::from_join_token(
            &tok_c,
            900_000,
            2,
            Roles::SEQUENCER,
        ))
        .await
        .expect("create third token");

    // 5. TOKEN.REVOKE: dry_run, real revoke, lost-answer retry, unknown token 404, TOKEN.LIST `by`.
    let dry_tr = admin_client
        .revoke_token(&TokenRevokeRequest {
            token_id: tok_b.token.to_string(),
            dry_run: true,
        })
        .await
        .expect("dry token revoke");
    assert!(dry_tr.dry_run);
    let real_tr = admin_client
        .revoke_token(&TokenRevokeRequest {
            token_id: tok_b.token.to_string(),
            dry_run: false,
        })
        .await
        .expect("real token revoke");
    assert!(!real_tr.dry_run);
    // Lost-answer retry on TOKEN.REVOKE succeeds idempotently.
    admin_client
        .revoke_token(&TokenRevokeRequest {
            token_id: tok_b.token.to_string(),
            dry_run: false,
        })
        .await
        .expect("retry token revoke");
    // Unknown token returns 404 not_found.
    assert!(matches!(
        admin_client
            .revoke_token(&TokenRevokeRequest {
                token_id: "ff".repeat(16),
                dry_run: false,
            })
            .await,
        Err(ClientError::Server(ref env)) if env.error.code == 404 && env.error.reason == "not_found"
    ));

    // Revoking second_admin zeroes uses_left on tok_a!
    admin_client
        .revoke_key(&KeyRevokeRequest {
            key: second_admin_seed.public_key(),
            expect: None,
            dry_run: false,
        })
        .await
        .expect("revoke second admin");
    let tokens_now = admin_client
        .token_list(&TokenListRequest::default())
        .await
        .expect("token list");
    let ta = tokens_now
        .tokens
        .iter()
        .find(|t| t.token_id == tok_a.token.to_string())
        .expect("ta");
    assert_eq!(ta.by, second_admin_seed.public_key());
    assert_eq!(ta.uses_left, 0);
    let tb = tokens_now
        .tokens
        .iter()
        .find(|t| t.token_id == tok_b.token.to_string())
        .expect("tb");
    assert_eq!(tb.by, admin_seed.public_key());
    assert_eq!(tb.uses_left, 0);
    let tc = tokens_now
        .tokens
        .iter()
        .find(|t| t.token_id == tok_c.token.to_string())
        .expect("tc");
    assert_eq!(tc.uses_left, 2);

    // 6. SHARD.REBALANCE + INFO progress + lost-answer retry + Changed refusal.
    assert_eq!(
        read_client.cluster_info().await.expect("info").rebalance,
        None
    );
    let dry_rb = admin_client
        .rebalance_shards(&ShardRebalanceRequest {
            expect: None,
            dry_run: true,
        })
        .await
        .expect("dry rebalance");
    assert!(dry_rb.dry_run);
    assert_eq!(dry_rb.expect, 0);
    assert_eq!(dry_rb.started_slot, None);

    let real_rb = admin_client
        .rebalance_shards(&ShardRebalanceRequest {
            expect: Some(0),
            dry_run: false,
        })
        .await
        .expect("real rebalance");
    let rb_slot = real_rb.started_slot.expect("started_slot");
    // Lost-answer retry with same caller + same expect=0 returns same started_slot!
    let retry_rb = admin_client
        .rebalance_shards(&ShardRebalanceRequest {
            expect: Some(0),
            dry_run: false,
        })
        .await
        .expect("retry rebalance");
    assert_eq!(retry_rb.started_slot, Some(rb_slot));

    let info_running = read_client.cluster_info().await.expect("info running");
    assert_eq!(
        info_running.rebalance,
        Some(RebalanceInfo {
            running: true,
            started_slot: rb_slot,
            next_shard: Some(0),
            checked_shards: 0,
            total_shards: 2,
        })
    );

    // Advance rebalance to shard 1, then finished.
    {
        let mut v = (*backend.registry_view_snapshot().expect("v")).clone();
        Arc::make_mut(&mut v.cluster).rebalance = Some(Rebalance {
            by: admin_seed.client_key(),
            expected: Slot(0),
            started: Slot(rb_slot),
            next: Some(ShardId(1)),
        });
        backend.set_registry_view(Some(Arc::new(v)));
    }
    let info_mid = read_client.cluster_info().await.expect("info mid");
    assert_eq!(
        info_mid.rebalance,
        Some(RebalanceInfo {
            running: true,
            started_slot: rb_slot,
            next_shard: Some(1),
            checked_shards: 1,
            total_shards: 2,
        })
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
    let info_done = read_client.cluster_info().await.expect("info done");
    assert_eq!(
        info_done.rebalance,
        Some(RebalanceInfo {
            running: false,
            started_slot: rb_slot,
            next_shard: None,
            checked_shards: 2,
            total_shards: 2,
        })
    );
    // Starting another rebalance with wrong expect (e.g. 999) returns Changed(rb_slot).
    assert!(matches!(
        admin_client
            .rebalance_shards(&ShardRebalanceRequest {
                expect: Some(999),
                dry_run: false,
            })
            .await,
        Err(ClientError::Server(ref env))
            if env.error.code == 409
                && env.error.reason == "changed"
                && env.error.current_slot == Some(rb_slot)
    ));

    // 7. Multi-page pagination (>1 page) for NODE.LIST, SHARD.LIST, TOKEN.LIST, KEY.LIST (active & all).
    let mut nodes_collected = Vec::new();
    let mut n_after = None;
    let mut n_pages = 0;
    loop {
        let p = read_client
            .node_list(&NodeListRequest {
                after: n_after,
                limit: Some(2),
            })
            .await
            .expect("node page");
        n_pages += 1;
        nodes_collected.extend(p.nodes.into_iter().map(|n| n.node_id));
        n_after = p.next_cursor;
        if n_after.is_none() {
            break;
        }
    }
    assert!(n_pages >= 3);
    assert_eq!(nodes_collected, vec![1, 2, 3, 4, 5]);

    let mut shards_collected = Vec::new();
    let mut s_after = None;
    let mut s_pages = 0;
    loop {
        let p = read_client
            .shard_list(&ShardListRequest {
                after: s_after,
                limit: Some(1),
                stalled: false,
            })
            .await
            .expect("shard page");
        s_pages += 1;
        shards_collected.extend(p.shards.into_iter().map(|s| s.shard));
        s_after = p.next_cursor;
        if s_after.is_none() {
            break;
        }
    }
    assert_eq!(s_pages, 2);
    assert_eq!(shards_collected, vec![0, 1]);

    let mut toks_collected = Vec::new();
    let mut t_after = None;
    let mut t_pages = 0;
    loop {
        let p = admin_client
            .token_list(&TokenListRequest {
                after: t_after,
                limit: Some(2),
            })
            .await
            .expect("token page");
        t_pages += 1;
        toks_collected.extend(p.tokens.into_iter().map(|t| t.token_id));
        t_after = p.next_cursor;
        if t_after.is_none() {
            break;
        }
    }
    assert_eq!(t_pages, 2);
    assert_eq!(toks_collected.len(), 3);

    let mut keys_all_collected = Vec::new();
    let mut k_after = None;
    let mut k_pages = 0;
    loop {
        let p = admin_client
            .key_list(&KeyListRequest {
                after: k_after,
                limit: Some(2),
                include_revoked: true,
            })
            .await
            .expect("key all page");
        k_pages += 1;
        keys_all_collected.extend(p.keys);
        k_after = p.next_cursor;
        if k_after.is_none() {
            break;
        }
    }
    assert_eq!(k_pages, 2);
    assert_eq!(keys_all_collected.len(), 4);
    assert!(
        keys_all_collected
            .iter()
            .any(|k| k.key == second_admin_seed.public_key() && k.permissions.is_empty())
    );

    second_admin_client.close().await;
    admin_client.close().await;
    read_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn revoked_key_cannot_read_admin_lists_from_fresh_view() {
    let backend = StubBackend::new(CLUSTER, GEN2);
    let admin_seed = NKeySeed::generate_user();
    let mut view = build_ops_view();
    Arc::make_mut(&mut view.keys).insert(
        admin_seed.client_key(),
        KeyView {
            permissions: Permissions::ALL,
            name: Some("admin".into()),
            by: None,
            changed: Slot(1),
        },
    );
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.set_registry_view(Some(Arc::new(view.clone())));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let addr = handle.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    let client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: admin_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("connect");

    // Simulate the race where the key is revoked in the fresh view returned by
    // the read barrier before the connection is dropped.
    let mut revoked_view = view;
    Arc::make_mut(&mut revoked_view.keys).remove(&admin_seed.client_key());
    backend.set_registry_view(Some(Arc::new(revoked_view)));

    assert!(matches!(
        client.key_list(&KeyListRequest::default()).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 403
                && env.error.err_code == ERR_CODE_PERMISSION_DENIED
                && env.error.reason == "permission_denied"
    ));
    assert!(matches!(
        client.token_list(&TokenListRequest::default()).await,
        Err(ClientError::Server(ref env))
            if env.error.code == 403
                && env.error.err_code == ERR_CODE_PERMISSION_DENIED
                && env.error.reason == "permission_denied"
    ));

    client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn fresh_view_permissions_govern_every_view_backed_api_subject() {
    use autobus_nats::ShardForceEndPlanRequest;

    let backend = StubBackend::new(CLUSTER, GEN2);
    let mut view = (*build_rich_view()).clone();
    let inc = |node: u64, slot: u64| Incarnation {
        generation: GEN2,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };
    let off = |v: u64| Offset::new(v).expect("offset");

    let admin_seed = NKeySeed::generate_user();
    let reader_seed = NKeySeed::generate_user();
    let revoked_seed = NKeySeed::generate_user();
    let demoted_read_seed = NKeySeed::generate_user();
    let lost_read_seed = NKeySeed::generate_user();
    let target_key_seed = NKeySeed::generate_user();

    let op_nkey = admin_seed.public_key();
    let stop_secret = "fresh-view-stop-secret";
    let forced_secret = "fresh-view-forced-secret";
    let abandon_secret = "fresh-view-abandon-secret";

    // Make node 4 down at boot 14 and give shard 0 epoch 1 both rich operator
    // evidence (so admin vs reader SHARD.INFO differs) and a fenced state that
    // admits both SHARD.FORCE_END plan and dry-run review.
    {
        let nm = Arc::make_mut(&mut view.nodes);
        let n4 = nm.get_mut(&NodeId(4)).expect("node 4");
        n4.boot = Some(Slot(14));
        n4.state = NodeState::Blocked;
        n4.up = false;
    }
    let s0_k1 = EpochKey {
        generation: GEN2,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    {
        let s0 = Arc::make_mut(&mut view.shards[0]);
        s0.current = None;
        s0.high_water = Some(Epoch::FIRST);
        s0.epochs = vec![Arc::new(EpochView {
            created: Slot(20),
            superseded: Some(Slot(25)),
            phase: Phase::Fenced,
            last_transition_ms: 10_000,
            fenced: vec![NodeId(1), NodeId(2)],
            committed_prefix: off(50),
            durable: vec![off(70), off(50), off(40)],
            stopped: true,
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s0_k1,
                            member: inc(1, 11),
                            answered_by: inc(1, 11),
                            applied: Slot(26),
                        }),
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(70),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(70),
                            retained_bytes: 7_000,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: s0_k1,
                            member: inc(2, 12),
                            answered_by: inc(2, 12),
                            applied: Slot(26),
                        }),
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(50),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(50),
                            retained_bytes: 5_000,
                            newest_ms: 0,
                        }),
                        ..MemberEvidence::default()
                    },
                    MemberEvidence::default(),
                ],
                reported_bytes: Some(12_000),
                stop: Some(StopEvidence::Operator {
                    key: admin_seed.client_key(),
                    reason: stop_secret.into(),
                }),
                final_commit: Some(off(70)),
                receipts: Vec::new(),
                forced: vec![ForcedLoss {
                    slot: Slot(27),
                    by: admin_seed.client_key(),
                    range: None,
                    gone: vec![inc(4, 14)],
                    reason: forced_secret.into(),
                }],
                abandoned: Some(Abandoned {
                    slot: Slot(28),
                    by: admin_seed.client_key(),
                    banned: vec![inc(4, 14)],
                    reason: abandon_secret.into(),
                }),
            }),
            ..stub::plain_epoch(s0_k1, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(4, 14)])
        })];
    }
    view.time_ms = 50_000;

    let initial_keys = [
        (admin_seed.client_key(), Permissions::ALL),
        (reader_seed.client_key(), Permissions::READ),
        (revoked_seed.client_key(), Permissions::ALL),
        (demoted_read_seed.client_key(), Permissions::ALL),
        (lost_read_seed.client_key(), Permissions::ALL),
    ];
    for (key, perms) in initial_keys {
        backend.grant_key(key, perms);
        Arc::make_mut(&mut view.keys).insert(
            key,
            KeyView {
                permissions: perms,
                name: None,
                by: None,
                changed: Slot(1),
            },
        );
    }
    backend.set_registry_view(Some(Arc::new(view.clone())));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let addr = handle.local_addr();
    let url = format!("ws://{addr}");
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    let connect = |seed: NKeySeed| {
        let url = url.clone();
        async move {
            Client::connect(ClientConfig {
                servers: vec![url],
                seed,
                ca_pem: None,
                request_timeout: Duration::from_secs(3),
                verbose: false,
                dialer: None,
            })
            .await
            .expect("connect")
        }
    };
    let connect_raw = |seed: NKeySeed| {
        let url = url.clone();
        async move {
            let (mut ws, _) = connect_async(&url).await.expect("raw ws connect");
            let mut parser = ServerParser::new(64 * 1024, 1 << 20);
            let ServerOp::Info(wire_info) = next_op(&mut ws, &mut parser).await else {
                panic!("expected INFO");
            };
            let nonce = wire_info.nonce.expect("nonce");
            let conn = ConnectInfo {
                verbose: false,
                pedantic: false,
                nkey: Some(seed.public_key()),
                sig: Some(seed.sign_nonce(&nonce).expect("sig")),
                protocol: Some(1),
                headers: true,
                ..ConnectInfo::default()
            };
            ws.send(Message::Binary(encode_connect(&conn)))
                .await
                .expect("connect");
            ws.send(Message::Binary(encode_sub("_INBOX.fv.*", "1")))
                .await
                .expect("sub");
            (ws, parser)
        }
    };

    let admin_client = connect(admin_seed.clone()).await;
    let reader_client = connect(reader_seed.clone()).await;
    let revoked_client = connect(revoked_seed.clone()).await;
    let demoted_read_client = connect(demoted_read_seed.clone()).await;
    let lost_read_client = connect(lost_read_seed.clone()).await;

    let (mut admin_ws, mut admin_parser) = connect_raw(admin_seed.clone()).await;
    let (mut reader_ws, mut reader_parser) = connect_raw(reader_seed.clone()).await;
    let (mut revoked_ws, mut revoked_parser) = connect_raw(revoked_seed.clone()).await;
    let (mut demoted_ws, mut demoted_parser) = connect_raw(demoted_read_seed.clone()).await;
    let (mut lost_read_ws, mut lost_read_parser) = connect_raw(lost_read_seed.clone()).await;

    // Now downgrade/revoke keys ONLY in the fresh RegistryView without closing
    // any live connections, simulating a read barrier that observes a newer
    // view before the edge closes or updates the connection.
    {
        let keys = Arc::make_mut(&mut view.keys);
        keys.remove(&revoked_seed.client_key());
        keys.get_mut(&demoted_read_seed.client_key())
            .expect("demoted")
            .permissions = Permissions::READ;
        keys.get_mut(&lost_read_seed.client_key())
            .expect("lost_read")
            .permissions = Permissions::ADMIN;
    }
    backend.set_registry_view(Some(Arc::new(view)));

    let plan_req = ShardForceEndPlanRequest {
        destroyed_node: format!("{GEN2}:4:14"),
        dry_run: true,
        after_shard: None,
    };
    let review_req = ShardForceEndRequest {
        shard: 0,
        generation: GEN2.to_string(),
        epoch: 1,
        expected_state: "fenced".into(),
        decision_version: None,
        loss_range: None,
        reviewed: None,
        gone: vec![format!("{GEN2}:4:14")],
        accept_loss: true,
        dry_run: true,
        reason: "fresh-view review check".into(),
        request_id: None,
    };

    fn assert_403<T: std::fmt::Debug>(res: Result<T, ClientError>, label: &str) {
        assert!(
            matches!(
                res,
                Err(ClientError::Server(ref env))
                    if env.error.code == 403
                        && env.error.err_code == ERR_CODE_PERMISSION_DENIED
                        && env.error.reason == "permission_denied"
            ),
            "expected 403 permission_denied for {label}, got {res:?}"
        );
    }

    // Helper to query the suffix form `$AB.API.SHARD.INFO.0` on a raw socket.
    async fn query_shard_info_suffix(
        ws: &mut tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        parser: &mut ServerParser,
        inbox: &str,
    ) -> Bytes {
        ws.send(Message::Binary(encode_pub(
            "$AB.API.SHARD.INFO.0",
            Some(inbox),
            b"",
        )))
        .await
        .expect("pub suffix");
        let ServerOp::Msg { payload, .. } = next_op(ws, parser).await else {
            panic!("expected MSG");
        };
        payload
    }

    // 1. Baselines: admin sees operator details; reader sees redacted SHARD.INFO.
    let admin_info = admin_client.shard_info(ShardId(0)).await.expect("admin s0");
    let reader_info = reader_client
        .shard_info(ShardId(0))
        .await
        .expect("reader s0");
    let admin_json = serde_json::to_string(&admin_info).expect("admin json");
    let reader_json = serde_json::to_string(&reader_info).expect("reader json");
    assert!(admin_json.contains(&op_nkey));
    assert!(admin_json.contains(stop_secret));
    assert!(admin_json.contains(forced_secret));
    assert!(admin_json.contains(abandon_secret));
    assert!(!reader_json.contains(&op_nkey));
    assert!(!reader_json.contains(stop_secret));
    assert!(!reader_json.contains(forced_secret));
    assert!(!reader_json.contains(abandon_secret));
    assert_ne!(admin_info, reader_info);

    let admin_suffix: ShardInfoResponse = serde_json::from_slice(
        &query_shard_info_suffix(&mut admin_ws, &mut admin_parser, "_INBOX.fv.a").await,
    )
    .expect("admin suffix");
    let reader_suffix: ShardInfoResponse = serde_json::from_slice(
        &query_shard_info_suffix(&mut reader_ws, &mut reader_parser, "_INBOX.fv.r").await,
    )
    .expect("reader suffix");
    assert_eq!(admin_suffix, admin_info);
    assert_eq!(reader_suffix, reader_info);

    // 2. Revoked key (NONE in fresh view): 403 on EVERY read view, admin view,
    //    and omitted-expect admin subject, touching neither admin() nor rehearse().
    assert_403(revoked_client.cluster_info().await, "revoked INFO");
    assert_403(
        revoked_client.node_list(&NodeListRequest::default()).await,
        "revoked NODE.LIST",
    );
    assert_403(
        revoked_client
            .shard_list(&ShardListRequest::default())
            .await,
        "revoked SHARD.LIST",
    );
    assert_403(
        revoked_client.shard_info(ShardId(0)).await,
        "revoked SHARD.INFO",
    );
    let revoked_suffix_err: ErrorEnvelope = serde_json::from_slice(
        &query_shard_info_suffix(&mut revoked_ws, &mut revoked_parser, "_INBOX.fv.rev").await,
    )
    .expect("revoked suffix err");
    assert_eq!(revoked_suffix_err.error.code, 403);
    assert_eq!(
        revoked_suffix_err.error.err_code,
        ERR_CODE_PERMISSION_DENIED
    );
    assert_eq!(revoked_suffix_err.error.reason, "permission_denied");

    let probe_queue = QueueName::new("orders.probe").expect("probe queue");
    assert_403(
        revoked_client
            .queue_info(&probe_queue, &QueueInfoRequest::default())
            .await,
        "revoked QUEUE.INFO",
    );
    assert_403(
        revoked_client
            .queue_list(&QueueListRequest::default())
            .await,
        "revoked QUEUE.LIST",
    );

    // 3. Key that lost ONLY ADMIN (READ in fresh view):
    //    - Read views succeed.
    //    - SHARD.INFO (both payload and suffix forms) matches the reader baseline
    //      exactly and omits all admin-only operator keys and reasons.
    demoted_read_client
        .cluster_info()
        .await
        .expect("demoted INFO");
    demoted_read_client
        .node_list(&NodeListRequest::default())
        .await
        .expect("demoted NODE.LIST");
    demoted_read_client
        .shard_list(&ShardListRequest::default())
        .await
        .expect("demoted SHARD.LIST");
    demoted_read_client
        .queue_info(&probe_queue, &QueueInfoRequest::default())
        .await
        .expect("demoted QUEUE.INFO");
    demoted_read_client
        .queue_list(&QueueListRequest::default())
        .await
        .expect("demoted QUEUE.LIST");
    let demoted_info = demoted_read_client
        .shard_info(ShardId(0))
        .await
        .expect("demoted SHARD.INFO");
    assert_eq!(demoted_info, reader_info);
    let demoted_suffix: ShardInfoResponse = serde_json::from_slice(
        &query_shard_info_suffix(&mut demoted_ws, &mut demoted_parser, "_INBOX.fv.dem").await,
    )
    .expect("demoted suffix");
    assert_eq!(demoted_suffix, reader_info);

    // 4. Both revoked (NONE) and demoted-to-READ (READ only) get 403 on every
    //    admin view and every omitted-expect admin subject, without invoking
    //    Backend::admin or Backend::rehearse.
    for (tag, client) in [
        ("revoked", &revoked_client),
        ("demoted_read", &demoted_read_client),
    ] {
        assert_403(
            client.token_list(&TokenListRequest::default()).await,
            &format!("{tag} TOKEN.LIST"),
        );
        assert_403(
            client.key_list(&KeyListRequest::default()).await,
            &format!("{tag} KEY.LIST"),
        );
        assert_403(
            client.force_end_plan(&plan_req).await,
            &format!("{tag} SHARD.FORCE_END plan"),
        );
        assert_403(
            client.force_end(&review_req).await,
            &format!("{tag} SHARD.FORCE_END review"),
        );
        assert_403(
            client
                .config_set(&ConfigSetRequest {
                    trickle_rebalance_rate: Some(2),
                    ..ConfigSetRequest::default()
                })
                .await,
            &format!("{tag} CONFIG.SET"),
        );
        assert_403(
            client
                .update_node(&NodeUpdateRequest {
                    node: 1,
                    weight: Some(20),
                    ..NodeUpdateRequest::default()
                })
                .await,
            &format!("{tag} NODE.UPDATE"),
        );
        assert_403(
            client
                .set_node_roles(&NodeRolesRequest {
                    node: 1,
                    roles: vec!["storage".into()],
                    expect: None,
                    force: false,
                    dry_run: false,
                })
                .await,
            &format!("{tag} NODE.ROLES"),
        );
        assert_403(
            client
                .drain_node(&NodeDrainRequest {
                    node: 1,
                    expect: None,
                    force: false,
                    dry_run: false,
                })
                .await,
            &format!("{tag} NODE.DRAIN"),
        );
        assert_403(
            client
                .undrain_node(&NodeUndrainRequest {
                    node: 1,
                    expect: None,
                    dry_run: false,
                })
                .await,
            &format!("{tag} NODE.UNDRAIN"),
        );
        assert_403(
            client
                .block_node(&NodeBlockRequest {
                    node: 1,
                    expect: None,
                    force: false,
                    dry_run: false,
                })
                .await,
            &format!("{tag} NODE.BLOCK"),
        );
        assert_403(
            client
                .unblock_node(&NodeUnblockRequest {
                    node: 1,
                    expect: None,
                    dry_run: false,
                })
                .await,
            &format!("{tag} NODE.UNBLOCK"),
        );
        assert_403(
            client
                .remove_node(&NodeRemoveRequest {
                    node: 4,
                    expect: None,
                    force: false,
                    dry_run: false,
                })
                .await,
            &format!("{tag} NODE.REMOVE"),
        );
        assert_403(
            client
                .add_key(&KeyAddRequest {
                    key: target_key_seed.public_key(),
                    permissions: vec!["read".into()],
                    name: Some("k".into()),
                    expect: None,
                    dry_run: false,
                })
                .await,
            &format!("{tag} KEY.ADD"),
        );
        assert_403(
            client
                .revoke_key(&KeyRevokeRequest {
                    key: target_key_seed.public_key(),
                    expect: None,
                    dry_run: false,
                })
                .await,
            &format!("{tag} KEY.REVOKE"),
        );
        assert_403(
            client
                .rebalance_shards(&ShardRebalanceRequest {
                    expect: None,
                    dry_run: false,
                })
                .await,
            &format!("{tag} SHARD.REBALANCE"),
        );
        assert_403(
            client
                .promote_nodes(&NodePromoteRequest {
                    nodes: vec![5],
                    expect: None,
                    dry_run: false,
                })
                .await,
            &format!("{tag} NODE.PROMOTE"),
        );
        assert_403(
            client
                .demote_node(&NodeDemoteRequest {
                    node: 3,
                    expect: None,
                    dry_run: false,
                })
                .await,
            &format!("{tag} NODE.DEMOTE"),
        );
        assert_403(
            client
                .cancel_voters(&ClusterCancelVotersRequest {
                    requested_slot: None,
                    dry_run: false,
                })
                .await,
            &format!("{tag} CLUSTER.CANCEL_VOTERS"),
        );
    }
    assert!(backend.recorded_admin_commands().is_empty());
    assert!(backend.recorded_rehearse_commands().is_empty());

    // 5. Key that lost ONLY READ (ADMIN in fresh view):
    //    - 403 on all five read view subjects (including both SHARD.INFO forms).
    //    - 200 on all admin view subjects.
    assert_403(lost_read_client.cluster_info().await, "lost_read INFO");
    assert_403(
        lost_read_client
            .node_list(&NodeListRequest::default())
            .await,
        "lost_read NODE.LIST",
    );
    assert_403(
        lost_read_client
            .shard_list(&ShardListRequest::default())
            .await,
        "lost_read SHARD.LIST",
    );
    assert_403(
        lost_read_client.shard_info(ShardId(0)).await,
        "lost_read SHARD.INFO",
    );
    assert_403(
        lost_read_client
            .queue_info(&probe_queue, &QueueInfoRequest::default())
            .await,
        "lost_read QUEUE.INFO",
    );
    assert_403(
        lost_read_client
            .queue_list(&QueueListRequest::default())
            .await,
        "lost_read QUEUE.LIST",
    );
    let lost_read_suffix_err: ErrorEnvelope = serde_json::from_slice(
        &query_shard_info_suffix(&mut lost_read_ws, &mut lost_read_parser, "_INBOX.fv.lr").await,
    )
    .expect("lost_read suffix err");
    assert_eq!(lost_read_suffix_err.error.code, 403);
    assert_eq!(
        lost_read_suffix_err.error.err_code,
        ERR_CODE_PERMISSION_DENIED
    );
    assert_eq!(lost_read_suffix_err.error.reason, "permission_denied");

    lost_read_client
        .token_list(&TokenListRequest::default())
        .await
        .expect("lost_read TOKEN.LIST");
    lost_read_client
        .key_list(&KeyListRequest::default())
        .await
        .expect("lost_read KEY.LIST");
    let plan = lost_read_client
        .force_end_plan(&plan_req)
        .await
        .expect("lost_read FORCE_END plan");
    assert_eq!(plan.entries.len(), 1);
    let review = lost_read_client
        .force_end(&review_req)
        .await
        .expect("lost_read FORCE_END review");
    assert!(review.dry_run);

    let _ = admin_ws.close(None).await;
    let _ = reader_ws.close(None).await;
    let _ = revoked_ws.close(None).await;
    let _ = demoted_ws.close(None).await;
    let _ = lost_read_ws.close(None).await;
    admin_client.close().await;
    reader_client.close().await;
    revoked_client.close().await;
    demoted_read_client.close().await;
    lost_read_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn queue_info_and_list_edge_covers_pages_empty_middle_cutting_permissions_cursors_uncounted_and_cancel()
 {
    use std::sync::atomic::Ordering;

    let backend = StubBackend::new(CLUSTER, GEN2);
    backend.set_registry_view(Some(build_rich_view()));

    let read_seed = NKeySeed::generate_user();
    let pub_seed = NKeySeed::generate_user();
    grant_in_view(&backend, read_seed.client_key(), Permissions::READ);
    grant_in_view(&backend, pub_seed.client_key(), Permissions::PUBLISH);

    let pos =
        |off: u64| Position::new(GEN2, Epoch::FIRST, Offset::new(off).expect("off")).expect("pos");
    let q_orders = QueueName::new("orders.a").expect("q");
    let q_empty = QueueName::new("orders.empty").expect("q");
    for (i, off) in [1u64, 2, 3].into_iter().enumerate() {
        backend.push_record_explicit(
            q_orders.clone(),
            pos(off),
            1_700_000_000_000 + i as u64,
            None,
            Bytes::new(),
            Bytes::from_static(b"payload"),
        );
    }

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    drop(listener);

    let (server, handle) = Server::bind(addr, Arc::clone(&backend), ServerConfig::default())
        .await
        .expect("server bind");
    let bound = handle.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let url = format!("ws://{bound}");

    let read_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: read_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("read client");

    let pub_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: pub_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("pub client");

    // 1. PUBLISH-only key is refused with 403 permission_denied on both endpoints
    //    and never reaches Backend::queue_info or Backend::queues.
    let err_info = pub_client
        .queue_info(&q_orders, &QueueInfoRequest::default())
        .await
        .expect_err("pub-only QUEUE.INFO");
    assert!(
        matches!(
            err_info,
            ClientError::Server(ref env)
                if env.error.code == 403
                    && env.error.err_code == ERR_CODE_PERMISSION_DENIED
                    && env.error.reason == "permission_denied"
        ),
        "got {err_info:?}"
    );
    let err_list = pub_client
        .queue_list(&QueueListRequest::default())
        .await
        .expect_err("pub-only QUEUE.LIST");
    assert!(
        matches!(
            err_list,
            ClientError::Server(ref env)
                if env.error.code == 403
                    && env.error.err_code == ERR_CODE_PERMISSION_DENIED
                    && env.error.reason == "permission_denied"
        ),
        "got {err_list:?}"
    );
    assert!(backend.queue_info_log().is_empty());
    assert!(backend.queues_log().is_empty());

    // 2. QUEUE.INFO: empty queue, populated queue, after cursor echo, uncounted.
    let empty = read_client
        .queue_info(&q_empty, &QueueInfoRequest::default())
        .await
        .expect("empty queue info");
    assert_eq!(empty.queue, "orders.empty");
    assert_eq!(empty.first, None);
    assert_eq!(empty.last, None);
    assert_eq!(empty.records, 0);
    assert_eq!(empty.uncounted, 0);
    assert_eq!(empty.after, None);

    let full = read_client
        .queue_info(&q_orders, &QueueInfoRequest::default())
        .await
        .expect("populated queue info");
    assert_eq!(full.queue, "orders.a");
    assert_eq!(full.first.as_deref(), Some(pos(1).to_string().as_str()));
    assert_eq!(full.last.as_deref(), Some(pos(3).to_string().as_str()));
    assert_eq!(full.records, 3);
    assert_eq!(full.uncounted, 0);
    assert_eq!(full.after, None);

    let after_first = pos(1).to_string();
    let after_resp = read_client
        .queue_info(
            &q_orders,
            &QueueInfoRequest {
                after: Some(after_first.clone()),
            },
        )
        .await
        .expect("after cursor queue info");
    assert_eq!(
        after_resp.first.as_deref(),
        Some(pos(1).to_string().as_str())
    );
    assert_eq!(
        after_resp.last.as_deref(),
        Some(pos(3).to_string().as_str())
    );
    assert_eq!(after_resp.records, 2);
    assert_eq!(after_resp.after.as_deref(), Some(after_first.as_str()));

    let gen_start = Cursor::GenerationStart(GEN2).to_string();
    let gen_start_resp = read_client
        .queue_info(
            &q_orders,
            &QueueInfoRequest {
                after: Some(gen_start.clone()),
            },
        )
        .await
        .expect("gen start queue info");
    assert_eq!(gen_start_resp.records, 3);
    assert_eq!(gen_start_resp.after.as_deref(), Some(gen_start.as_str()));

    backend.script_queue_info(Ok(QueueInfo {
        first: Some(pos(1)),
        last: Some(pos(3)),
        records: 3,
        uncounted: 9,
    }));
    let uncounted_info = read_client
        .queue_info(&q_orders, &QueueInfoRequest::default())
        .await
        .expect("uncounted queue info");
    assert_eq!(uncounted_info.uncounted, 9);

    // 3. QUEUE.INFO error mapping: malformed cursor, backend InvalidCursor,
    //    HistoryUnavailable, Unavailable, unknown JSON field, invalid queue name.
    let bad_cursor = read_client
        .queue_info(
            &q_orders,
            &QueueInfoRequest {
                after: Some("not-a-cursor".into()),
            },
        )
        .await
        .expect_err("malformed cursor");
    assert!(
        matches!(
            bad_cursor,
            ClientError::Server(ref env)
                if env.error.code == 400
                    && env.error.err_code == ERR_CODE_INVALID_CURSOR
                    && env.error.reason == "invalid_cursor"
                    && !env.error.retryable
        ),
        "got {bad_cursor:?}"
    );

    backend.script_queue_info(Err(ReadError::InvalidCursor));
    let backend_bad_cursor = read_client
        .queue_info(&q_orders, &QueueInfoRequest::default())
        .await
        .expect_err("backend invalid cursor");
    assert!(matches!(
        backend_bad_cursor,
        ClientError::Server(ref env)
            if env.error.code == 400
                && env.error.err_code == ERR_CODE_INVALID_CURSOR
                && env.error.reason == "invalid_cursor"
                && !env.error.retryable
    ));

    let unknown_gen = Cursor::GenerationStart(GenerationId([0xee; 16])).to_string();
    let hist_err = read_client
        .queue_info(
            &q_orders,
            &QueueInfoRequest {
                after: Some(unknown_gen),
            },
        )
        .await
        .expect_err("history unavailable");
    assert!(matches!(
        hist_err,
        ClientError::Server(ref env)
            if env.error.code == 410
                && env.error.err_code == ERR_CODE_HISTORY_UNAVAILABLE
                && env.error.reason == "history_unavailable"
                && !env.error.retryable
    ));

    backend.script_queue_info(Err(ReadError::Unavailable));
    let unavail = read_client
        .queue_info(&q_orders, &QueueInfoRequest::default())
        .await
        .expect_err("unavailable");
    assert!(matches!(
        unavail,
        ClientError::Server(ref env)
            if env.error.code == 503
                && env.error.err_code == ERR_CODE_TEMPORARY_UNAVAILABLE
                && env.error.reason == "unavailable"
                && env.error.retryable
    ));

    // Raw WS check for invalid queue name and unknown JSON field.
    let (mut ws, _) = connect_async(&url).await.expect("raw ws");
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
    ws.send(Message::Binary(encode_connect(&connect)))
        .await
        .expect("connect");
    ws.send(Message::Binary(encode_sub("_INBOX.qtest.*", "s1")))
        .await
        .expect("sub");

    ws.send(Message::Binary(encode_pub(
        "$AB.API.QUEUE.INFO.bad.*",
        Some("_INBOX.qtest.1"),
        b"",
    )))
    .await
    .expect("bad queue pub");
    let ServerOp::Msg { payload, .. } = next_op(&mut ws, &mut parser).await else {
        panic!("expected MSG");
    };
    let bad_q_env: ErrorEnvelope = serde_json::from_slice(&payload).expect("bad q env");
    assert_eq!(bad_q_env.error.code, 400);
    assert_eq!(bad_q_env.error.err_code, ERR_CODE_INVALID_REQUEST);
    assert_eq!(bad_q_env.error.reason, "invalid_request");

    ws.send(Message::Binary(encode_pub(
        "$AB.API.QUEUE.INFO.orders.a",
        Some("_INBOX.qtest.2"),
        br#"{"bogus":true}"#,
    )))
    .await
    .expect("unknown field pub");
    let ServerOp::Msg { payload, .. } = next_op(&mut ws, &mut parser).await else {
        panic!("expected MSG");
    };
    let bogus_env: ErrorEnvelope = serde_json::from_slice(&payload).expect("bogus env");
    assert_eq!(bogus_env.error.code, 400);
    assert_eq!(bogus_env.error.reason, "invalid_request");

    // 4. QUEUE.LIST validation, multi-page with empty middle page, partial page,
    //    and uncounted propagation.
    let bad_limit = read_client
        .queue_list(&QueueListRequest {
            after: None,
            limit: Some(0),
        })
        .await
        .expect_err("limit 0");
    assert!(matches!(
        bad_limit,
        ClientError::Server(ref env)
            if env.error.code == 400 && env.error.reason == "invalid_request"
    ));
    let bad_after = read_client
        .queue_list(&QueueListRequest {
            after: Some("bad.*".into()),
            limit: Some(10),
        })
        .await
        .expect_err("bad after");
    assert!(matches!(
        bad_after,
        ClientError::Server(ref env)
            if env.error.code == 400 && env.error.reason == "invalid_request"
    ));

    backend.script_queues(Ok(QueuePage {
        queues: vec![
            QueueEntry {
                queue: QueueName::new("a.one").expect("q"),
                first: pos(1),
                last: pos(2),
                records: 2,
            },
            QueueEntry {
                queue: QueueName::new("b.two").expect("q"),
                first: pos(1),
                last: pos(5),
                records: 5,
            },
        ],
        next_after: Some(QueueName::new("b.two").expect("q")),
        uncounted: 1,
    }));
    backend.script_queues(Ok(QueuePage {
        queues: Vec::new(),
        next_after: Some(QueueName::new("m.empty-middle").expect("q")),
        uncounted: 3,
    }));
    backend.script_queues(Ok(QueuePage {
        queues: vec![QueueEntry {
            queue: QueueName::new("z.last").expect("q"),
            first: pos(2),
            last: pos(9),
            records: 8,
        }],
        next_after: None,
        uncounted: 4,
    }));

    let p1 = read_client
        .queue_list(&QueueListRequest::default())
        .await
        .expect("page 1");
    assert_eq!(p1.queues.len(), 2);
    assert_eq!(p1.next_cursor.as_deref(), Some("b.two"));
    assert_eq!(p1.uncounted, 1);

    let p2 = read_client
        .queue_list(&QueueListRequest {
            after: p1.next_cursor.clone(),
            limit: Some(10),
        })
        .await
        .expect("page 2 empty middle");
    assert!(p2.queues.is_empty());
    assert_eq!(p2.next_cursor.as_deref(), Some("m.empty-middle"));
    assert_eq!(p2.uncounted, 3);

    let p3 = read_client
        .queue_list(&QueueListRequest {
            after: p2.next_cursor.clone(),
            limit: Some(10),
        })
        .await
        .expect("page 3 final");
    assert_eq!(p3.queues.len(), 1);
    assert_eq!(p3.queues[0].queue, "z.last");
    assert_eq!(p3.next_cursor, None);
    assert_eq!(p3.uncounted, 4);

    let log = backend.queues_log();
    assert_eq!(log[0], (None, DEFAULT_QUEUE_LIST_LIMIT));
    assert_eq!(log[1], (Some(QueueName::new("b.two").expect("q")), 10));
    assert_eq!(
        log[2],
        (Some(QueueName::new("m.empty-middle").expect("q")), 10)
    );

    // 5. Tight max_payload page cutting sets next_after to last kept queue and
    //    resumes cleanly without gaps or duplicates.
    for i in 0..6u64 {
        let q = QueueName::new(&format!("cut-{i:02}.{}", "q".repeat(45))).expect("q");
        backend.push_record_explicit(
            q,
            pos(10 + i),
            1_700_000_000_100 + i,
            None,
            Bytes::new(),
            Bytes::from_static(b"x"),
        );
    }
    backend.set_max_payload(600);
    let mut seen: Vec<String> = Vec::new();
    let mut after: Option<String> = None;
    let mut page_count = 0usize;
    loop {
        let page = read_client
            .queue_list(&QueueListRequest {
                after: after.clone(),
                limit: Some(100),
            })
            .await
            .expect("cut page");
        page_count += 1;
        assert!(!page.queues.is_empty());
        if let Some(ref next) = page.next_cursor {
            assert_eq!(
                next,
                &page.queues.last().expect("last").queue,
                "cut page must set next_cursor to last kept queue"
            );
        }
        seen.extend(page.queues.into_iter().map(|e| e.queue));
        after = page.next_cursor;
        if after.is_none() {
            break;
        }
    }
    assert!(page_count >= 3, "expected cut pages, got {page_count}");
    let expected_names: Vec<String> = (0..6u64)
        .map(|i| format!("cut-{i:02}.{}", "q".repeat(45)))
        .chain(std::iter::once("orders.a".to_owned()))
        .collect();
    assert_eq!(seen, expected_names);

    // Single entry exceeding max_payload returns 413 too_large with required_bytes.
    backend.set_max_payload(100);
    let too_large = read_client
        .queue_list(&QueueListRequest::default())
        .await
        .expect_err("too large");
    assert!(matches!(
        too_large,
        ClientError::Server(ref env)
            if env.error.code == 413
                && env.error.err_code == ERR_CODE_TOO_LARGE
                && env.error.reason == "too_large"
                && env.error.required_bytes.is_some_and(|r| r > 100)
    ));
    backend.set_max_payload(1 << 20);

    // 6. When fresh registry read fails with NotReady while ingress is ready,
    //    fresh_authorized_view_or maps it to retryable ReadError::Unavailable.
    let saved_view = backend.registry_view_snapshot();
    backend.set_registry_view(None);
    let not_ready_err = read_client
        .queue_list(&QueueListRequest::default())
        .await
        .expect_err("not ready");
    assert!(
        matches!(
            not_ready_err,
            ClientError::Server(ref env)
                if env.error.code == 503
                    && env.error.err_code == ERR_CODE_TEMPORARY_UNAVAILABLE
                    && env.error.reason == "unavailable"
                    && env.error.retryable
        ),
        "got {not_ready_err:?}"
    );
    backend.set_registry_view(saved_view);

    // 7. Client disconnect drops the in-flight Backend::queues future promptly.
    let (entered, dropped, drop_notify) = backend.arm_queues_cancel_hook();
    let cancel_client = Client::connect(ClientConfig {
        servers: vec![url.clone()],
        seed: read_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(30),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("cancel client");
    let req_task = tokio::spawn(async move {
        let _ = cancel_client.queue_list(&QueueListRequest::default()).await;
    });
    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("backend.queues entered");
    assert!(
        !dropped.load(Ordering::Acquire),
        "future must still be alive while client is connected"
    );
    // Aborting req_task drops `cancel_client`, closing the WS connection.
    req_task.abort();
    let _ = req_task.await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while !dropped.load(Ordering::Acquire) {
            drop_notify.notified().await;
        }
    })
    .await
    .expect("disconnect must drop in-flight Backend::queues future");

    let _ = ws.close(None).await;
    read_client.close().await;
    pub_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn config_set_explains_invalid_settings_without_blocking_the_registry() {
    let backend = StubBackend::new(CLUSTER, GEN2);
    backend.set_registry_view(Some(Arc::new(build_ops_view())));

    let admin_seed = NKeySeed::generate_user();
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let addr = handle.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let url = format!("ws://{addr}");
    let admin_client = Client::connect(ClientConfig {
        servers: vec![url],
        seed: admin_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("admin client");

    let info = admin_client.cluster_info().await.expect("info");
    let configured = info.configured_slot;

    // Out-of-range settings (both single-field and cross-field, with explicit
    // expect, omitted expect, and dry_run) reach the registry first and come
    // back naming the offending setting and its allowed range.
    let cases = [
        (
            ConfigSetRequest {
                expect: Some(configured),
                replication: Some(2),
                ..ConfigSetRequest::default()
            },
            "replication is either 1 or 3",
        ),
        (
            ConfigSetRequest {
                node_timeout_ms: Some(999),
                ..ConfigSetRequest::default()
            },
            "node_timeout_ms is from 1000 to 86400000",
        ),
        (
            ConfigSetRequest {
                expect: Some(configured),
                dry_run: true,
                node_timeout_ms: Some(2_000),
                ..ConfigSetRequest::default()
            },
            "liveness_interval_ms is from 100 to 666",
        ),
        (
            ConfigSetRequest {
                expect: Some(configured),
                store_timeout_ms: Some(5_000),
                ..ConfigSetRequest::default()
            },
            "store_timeout_ms is from 100 to 4999",
        ),
        (
            ConfigSetRequest {
                expect: Some(configured),
                tick_interval_ms: Some(60_001),
                ..ConfigSetRequest::default()
            },
            "max_tick_delta_ms is from 60001 to 86400000",
        ),
        (
            ConfigSetRequest {
                expect: Some(configured),
                retention_ms: Some(info.max_dedup_window_ms),
                ..ConfigSetRequest::default()
            },
            "retention_ms is at least 120001",
        ),
    ];
    for (req, expected_desc) in cases {
        let err = admin_client
            .config_set(&req)
            .await
            .expect_err("registry must reject invalid setting");
        assert!(
            matches!(
                err,
                ClientError::Server(ref env)
                    if env.error.code == 400
                        && env.error.err_code == ERR_CODE_INVALID_REQUEST
                        && env.error.reason == "invalid_request"
                        && env.error.description == expected_desc
            ),
            "req={req:?} err={err:?}"
        );
    }

    // The registry remains the judge: a newer cluster that accepts a value
    // outside this binary's bounds is never blocked up front.
    backend.clear_admin_commands();
    backend.script_admin(Ok(Ok(Applied::SetConfig { changed: Slot(99) })));
    let accepted = admin_client
        .config_set(&ConfigSetRequest {
            expect: Some(configured),
            node_timeout_ms: Some(500),
            ..ConfigSetRequest::default()
        })
        .await
        .expect("registry acceptance must pass through");
    assert_eq!(accepted.changed_slot, Some(99));
    assert_eq!(backend.recorded_admin_commands().len(), 1);

    // When the registry refuses a change that passes local `Settings::check`
    // (e.g. a newer cluster with tighter bounds), the bare refusal stays.
    backend.script_admin(Ok(Err(Rejected::Invalid)));
    let tighter = admin_client
        .config_set(&ConfigSetRequest {
            expect: Some(configured),
            tick_interval_ms: Some(2_000),
            ..ConfigSetRequest::default()
        })
        .await
        .expect_err("registry refusal must stand");
    assert!(
        matches!(
            tighter,
            ClientError::Server(ref env)
                if env.error.code == 400
                    && env.error.reason == "invalid_request"
                    && env.error.description == "registry rejected command as invalid"
        ),
        "err={tighter:?}"
    );

    admin_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn force_end_cut_off_epochs_and_non_member_declared_loss_end_to_end() {
    use autobus_core::registry::{ClusterView, EpochEvidence, MemberEvidence};
    use autobus_nats::ShardForceEndPlanRequest;

    let gen1 = GenerationId([0x81; 16]);
    let gen2 = GenerationId([0x82; 16]);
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
                url: format!("ws://127.0.0.1:{}", 18_000 + id),
                weight: 10,
                state,
                changed: Slot(50),
                up,
                boot: Some(Slot(boot_slot)),
                stopped: !up,
                ..stub::plain_node(id)
            },
        );
    }

    // Shard 0: cut-off gen1 Fenced epoch with clean survivor (tail=100, committed=60)
    // and Recovery stop evidence; destroyed node 2 is silent.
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
            ..stub::plain_epoch(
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

    // Shard 1: cut-off empty gen1 Fenced epoch; destroyed node 2 is silent.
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
            ..stub::plain_epoch(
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

    // Shard 2: earlier-generation Decided epoch on members [1, 2, 3] with
    // non-member node 5 (gen2:5:55) holding a repair copy of 21..=60.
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
            committed_prefix: off(20),
            durable: vec![off(20), off(40), off(20)],
            stopped: true,
            decision: Some(Decision {
                decided_at: Slot(32),
                version: 0,
                end: off(60),
                losses: Vec::new(),
                sources: vec![
                    Location {
                        node: NodeId(1),
                        range: range(1, 20),
                    },
                    Location {
                        node: NodeId(2),
                        range: range(1, 40),
                    },
                ],
                retained_bytes: Some(6_000),
            }),
            locations: vec![Location {
                node: NodeId(5),
                range: range(21, 60),
            }],
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: None,
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(20),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(20),
                            retained_bytes: 2_000,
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
                            tail: off(20),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(20),
                            retained_bytes: 2_000,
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
            ..stub::plain_epoch(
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

    let view = RegistryView {
        applied: Slot(60),
        time_ms: 30_000,
        tick_seq: 10,
        cluster: Arc::new(ClusterView {
            cluster_id: CLUSTER,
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
        keys: Arc::new(BTreeMap::new()),
        tokens: Arc::new(BTreeMap::new()),
        shards: vec![s0, s1, s2],
    };

    let backend = StubBackend::new(CLUSTER, gen2);
    backend.set_registry_view(Some(Arc::new(view)));
    let admin_seed = NKeySeed::generate_user();
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let addr = handle.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });
    let admin_client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: admin_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("admin client");

    let n2 = inc(gen1, 2, 12).to_string();
    let n5 = inc(gen2, 5, 55).to_string();

    // SHARD.INFO reports stop_evidence.kind == "recovery".
    let s0_info = admin_client.shard_info(ShardId(0)).await.expect("s0 info");
    assert_eq!(
        s0_info.epochs[0]
            .stop_evidence
            .as_ref()
            .map(|s| s.kind.as_str()),
        Some("recovery")
    );

    // Destroyed-node plan for node 2 includes BOTH cut-off fenced epochs (clean survivor
    // and empty) and excludes shard 2 with needs_other_holders citing non-member 5.
    let plan2 = admin_client
        .force_end_plan(&ShardForceEndPlanRequest {
            destroyed_node: n2.clone(),
            dry_run: true,
            after_shard: None,
        })
        .await
        .expect("plan2");
    assert_eq!(plan2.entries.len(), 2);
    assert_eq!(plan2.entries[0].shard, 0);
    assert_eq!(
        plan2.entries[0].reviewed,
        Some(ReviewedEndInfo {
            end: 60,
            losses: vec![LossRangeInfo {
                first: 61,
                last: None,
            }],
        })
    );
    assert_eq!(plan2.entries[1].shard, 1);
    assert_eq!(
        plan2.entries[1].reviewed,
        Some(ReviewedEndInfo {
            end: 0,
            losses: vec![LossRangeInfo {
                first: 1,
                last: None,
            }],
        })
    );
    assert_eq!(plan2.excluded.len(), 1);
    assert_eq!(plan2.excluded[0].shard, 2);
    assert_eq!(plan2.excluded[0].reason, "needs_other_holders");
    assert!(plan2.excluded[0].detail.contains(&n5));

    // Destroyed-node plan for non-member node 5 (booted in gen2) includes shard 2's gen1
    // stretch 41:60 that only node 5 holds.
    let plan5 = admin_client
        .force_end_plan(&ShardForceEndPlanRequest {
            destroyed_node: n5.clone(),
            dry_run: true,
            after_shard: None,
        })
        .await
        .expect("plan5");
    assert_eq!(plan5.entries.len(), 1);
    assert_eq!(plan5.entries[0].shard, 2);
    assert_eq!(plan5.entries[0].generation, gen1.to_string());
    assert_eq!(
        plan5.entries[0].loss_range,
        Some(OffsetRangeInfo {
            first: 41,
            last: 60,
        })
    );
    assert_eq!(plan5.entries[0].gone, vec![n5.clone()]);

    // Single-shard review and apply on BOTH cut-off epochs (clean survivor & empty).
    for (shard, expected_end, expected_loss_first, req_id) in
        [(0u32, 60u64, 61u64, [0xa1; 16]), (1, 0, 1, [0xa2; 16])]
    {
        let preview = admin_client
            .force_end(&ShardForceEndRequest {
                request_id: None,
                shard,
                generation: gen1.to_string(),
                epoch: 1,
                expected_state: "fenced".into(),
                decision_version: None,
                loss_range: None,
                reviewed: None,
                gone: vec![n2.clone()],
                accept_loss: true,
                reason: String::new(),
                dry_run: true,
            })
            .await
            .expect("cut-off preview");
        assert_eq!(preview.end, Some(expected_end));
        assert_eq!(
            preview.losses,
            vec![LossRangeInfo {
                first: expected_loss_first,
                last: None,
            }]
        );

        let applied = admin_client
            .force_end(&ShardForceEndRequest {
                request_id: Some(encode_lower_hex(&req_id)),
                shard,
                generation: gen1.to_string(),
                epoch: 1,
                expected_state: "fenced".into(),
                decision_version: None,
                loss_range: None,
                reviewed: Some(ReviewedEndInfo {
                    end: expected_end,
                    losses: preview.losses.clone(),
                }),
                gone: vec![n2.clone()],
                accept_loss: true,
                reason: String::new(),
                dry_run: false,
            })
            .await
            .expect("cut-off apply");
        assert_eq!(applied.phase, "decided");
        assert_eq!(applied.end, Some(expected_end));
        assert_eq!(applied.losses, preview.losses);
    }

    // Declared loss on earlier-generation shard 2: naming only member 2 omits non-member
    // holder 5 and is refused on BOTH dry-run and direct apply naming node 5's gen2 boot.
    let members_only_dry = ShardForceEndRequest {
        request_id: None,
        shard: 2,
        generation: gen1.to_string(),
        epoch: 1,
        expected_state: "decided".into(),
        decision_version: Some(0),
        loss_range: Some(OffsetRangeInfo {
            first: 21,
            last: 40,
        }),
        reviewed: None,
        gone: vec![n2.clone()],
        accept_loss: true,
        reason: String::new(),
        dry_run: true,
    };
    let dry_err = admin_client
        .force_end(&members_only_dry)
        .await
        .expect_err("dry-run must require non-member holder 5");
    assert!(
        matches!(
            dry_err,
            ClientError::Server(ref env)
                if env.error.code == 409
                    && env.error.reason == "incomplete_evidence"
                    && env.error.description.contains("range may still be held by nodes [5]")
                    && env.error.description.contains(&n5)
        ),
        "err={dry_err:?}"
    );

    let mut members_only_apply = members_only_dry.clone();
    members_only_apply.dry_run = false;
    members_only_apply.request_id = Some(encode_lower_hex(&[0xa3; 16]));
    let apply_err = admin_client
        .force_end(&members_only_apply)
        .await
        .expect_err("apply must require non-member holder 5");
    assert!(
        matches!(
            apply_err,
            ClientError::Server(ref env)
                if env.error.code == 409
                    && env.error.reason == "incomplete_evidence"
                    && env.error.description.contains("range may still be held by nodes [5]")
                    && env.error.description.contains(&n5)
        ),
        "err={apply_err:?}"
    );

    // Naming both member 2 (gen1) and non-member 5 (gen2) succeeds on review and apply.
    let mut both_apply = members_only_apply;
    both_apply.request_id = Some(encode_lower_hex(&[0xa4; 16]));
    both_apply.gone = vec![n2, n5];
    let applied_loss = admin_client
        .force_end(&both_apply)
        .await
        .expect("declared loss with member and non-member");
    assert_eq!(applied_loss.decision_version, Some(1));
    assert_eq!(
        applied_loss.losses,
        vec![LossRangeInfo {
            first: 21,
            last: Some(40),
        }]
    );

    admin_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn admit_clients_admins_only_edge_behavior_and_node_destroyed_flag() {
    use autobus_nats::{ClusterAdmitClientsRequest, NodeListRequest};
    use tokio_tungstenite::connect_async;
    use tokio_tungstenite::tungstenite::Message;

    let mut view = build_ops_view();
    {
        let cluster = Arc::make_mut(&mut view.cluster);
        cluster.admins_only = true;
        cluster.destroyed.insert(NodeId(2));
        let nodes = Arc::make_mut(&mut view.nodes);
        let n2 = nodes.get_mut(&NodeId(2)).expect("node 2");
        n2.state = NodeState::Blocked;
        n2.up = false;
    }

    let backend = StubBackend::new(CLUSTER, GEN2);
    backend.set_registry_view(Some(Arc::new(view)));

    let admin_seed = NKeySeed::generate_user();
    let client_seed = NKeySeed::generate_user();
    let unknown_seed = NKeySeed::generate_user();
    grant_in_view(&backend, admin_seed.client_key(), Permissions::ALL);
    grant_in_view(
        &backend,
        client_seed.client_key(),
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
    let ws_url = format!("ws://{addr}");

    // 1. Raw NATS WebSocket handshake while admins_only=true: a non-admin client
    //    gets an abrupt close WITHOUT `-ERR 'Authorization Violation'` so stock
    //    clients treat it as retryable rather than a permanent key refusal.
    {
        let (mut ws, _) = connect_async(&ws_url).await.expect("ws connect");
        let mut parser = autobus_nats::ServerParser::new(4096, 65_536);
        let info = match next_op(&mut ws, &mut parser).await {
            ServerOp::Info(info) => info,
            other => panic!("expected INFO, got {other:?}"),
        };
        let nonce = info.nonce.expect("nonce");
        let sig = client_seed.sign_nonce(&nonce).expect("sign");
        let connect = autobus_nats::proto::ConnectInfo {
            verbose: false,
            pedantic: false,
            nkey: Some(client_seed.public_key()),
            sig: Some(sig),
            headers: true,
            name: Some("stock-client".into()),
            lang: Some("test".into()),
            version: Some("1".into()),
            protocol: Some(1),
            echo: Some(false),
            no_responders: Some(true),
        };
        let mut wire = Vec::new();
        wire.extend_from_slice(&autobus_nats::proto::encode_connect(&connect));
        wire.extend_from_slice(&autobus_nats::proto::encode_ping());
        ws.send(Message::Binary(wire.into()))
            .await
            .expect("send connect");
        let closed_without_err = tokio::time::timeout(Duration::from_secs(3), async {
            while let Some(frame) = ws.next().await {
                match frame {
                    Ok(Message::Close(_)) | Err(_) => return true,
                    Ok(Message::Binary(data)) => {
                        panic!(
                            "admins_only non-admin must close without -ERR, got {:?}",
                            String::from_utf8_lossy(&data)
                        );
                    }
                    Ok(_) => {}
                }
            }
            true
        })
        .await
        .expect("close timeout");
        assert!(closed_without_err);
    }

    // 2. Client::connect sees Disconnected (retryable), NOT Auth, for both a
    //    valid non-admin key and an unknown key while admins_only=true.
    let non_admin_err = Client::connect(ClientConfig {
        servers: vec![ws_url.clone()],
        seed: client_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .err()
    .expect("non-admin blocked while admins_only");
    assert!(
        matches!(non_admin_err, ClientError::Disconnected(_)),
        "expected Disconnected (retryable), got {non_admin_err:?}"
    );
    let unknown_err = Client::connect(ClientConfig {
        servers: vec![ws_url.clone()],
        seed: unknown_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .err()
    .expect("unknown key waits while admins_only");
    assert!(
        matches!(unknown_err, ClientError::Disconnected(_)),
        "expected Disconnected (retryable) while admins_only, got {unknown_err:?}"
    );

    // 3. Admin connects cleanly, sees admins_only=true in INFO and destroyed=true
    //    on node 2 in NODE.LIST.
    let admin_client = Client::connect(ClientConfig {
        servers: vec![ws_url.clone()],
        seed: admin_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("admin connects during admins_only");

    let info_before = admin_client.cluster_info().await.expect("info");
    assert!(info_before.admins_only);

    let nodes = admin_client
        .node_list(&NodeListRequest::default())
        .await
        .expect("node list");
    let n2 = nodes.nodes.iter().find(|n| n.node_id == 2).expect("node 2");
    let n1 = nodes.nodes.iter().find(|n| n.node_id == 1).expect("node 1");
    assert!(n2.destroyed);
    assert!(!n1.destroyed);

    // 4. ADMIT_CLIENTS refuses a stale/wrong generation, rehearses dry_run
    //    without changing state, admits on active generation, and is idempotent.
    let wrong_gen_err = admin_client
        .admit_clients(&ClusterAdmitClientsRequest {
            generation: Some(GEN1.to_string()),
            dry_run: false,
        })
        .await
        .expect_err("wrong generation must be refused");
    assert!(
        matches!(
            wrong_gen_err,
            ClientError::Server(ref env)
                if env.error.code == 400 && env.error.reason == "invalid_request"
        ),
        "err={wrong_gen_err:?}"
    );

    let dry = admin_client
        .admit_clients(&ClusterAdmitClientsRequest {
            generation: Some(GEN2.to_string()),
            dry_run: true,
        })
        .await
        .expect("dry run admit");
    assert!(dry.dry_run);
    assert_eq!(dry.generation, GEN2.to_string());
    assert!(
        admin_client
            .cluster_info()
            .await
            .expect("info after dry")
            .admins_only
    );

    let admitted = admin_client
        .admit_clients(&ClusterAdmitClientsRequest {
            generation: Some(GEN2.to_string()),
            dry_run: false,
        })
        .await
        .expect("admit clients");
    assert!(!admitted.dry_run);
    assert_eq!(admitted.generation, GEN2.to_string());
    assert!(
        !admin_client
            .cluster_info()
            .await
            .expect("info after admit")
            .admins_only
    );

    // Second call is idempotent (done twice is done once).
    let admitted_again = admin_client
        .admit_clients(&ClusterAdmitClientsRequest {
            generation: None,
            dry_run: false,
        })
        .await
        .expect("idempotent second admit");
    assert_eq!(admitted_again.generation, GEN2.to_string());

    // 5. After admit-clients, the non-admin client connects cleanly while an
    //    unknown key now receives a permanent Auth refusal.
    let regular_client = Client::connect(ClientConfig {
        servers: vec![ws_url.clone()],
        seed: client_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("non-admin connects after admit-clients");
    assert!(
        !regular_client
            .cluster_info()
            .await
            .expect("regular info")
            .admins_only
    );
    regular_client.close().await;

    let unknown_after = Client::connect(ClientConfig {
        servers: vec![ws_url],
        seed: unknown_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .err()
    .expect("unknown key refused after admit-clients");
    assert!(
        matches!(unknown_after, ClientError::Auth(_)),
        "expected permanent Auth refusal after admit-clients, got {unknown_after:?}"
    );

    admin_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn cluster_upgrade_finalize_scenarios_and_node_list_binary_versions() {
    use std::collections::BTreeSet;

    use autobus_core::registry::{Applied, BinaryVersion, Command};
    use autobus_nats::{ClusterUpgradeFinalizeRequest, NodeListRequest, OldNodeInfo};
    use tokio_tungstenite::connect_async;
    use tokio_tungstenite::tungstenite::Message;

    type NodeSpec<'a> = (u64, NodeState, bool, Option<(&'a str, u32)>);

    const UPGRADE_CLUSTER: ClusterId = ClusterId([0x62; 16]);
    const GEN: GenerationId = GenerationId([0x61; 16]);

    let make_view = |cluster_version: u32,
                     admin_key: autobus_core::id::ClientKey,
                     read_key: autobus_core::id::ClientKey,
                     specs: &[NodeSpec<'_>]|
     -> Arc<RegistryView> {
        let mut nodes = BTreeMap::new();
        for &(id, state, up, bin) in specs {
            nodes.insert(
                NodeId(id),
                NodeView {
                    url: format!("ws://127.0.0.1:{}", 17_500 + id),
                    zone: Some("z1".into()),
                    weight: 10,
                    state,
                    up,
                    boot: bin.map(|_| Slot(10 + id)),
                    binary: bin.map(|(name, max_cluster)| BinaryVersion {
                        name: name.to_owned(),
                        max_cluster,
                    }),
                    ..stub::plain_node(id)
                },
            );
        }
        let mut keys = BTreeMap::new();
        keys.insert(
            admin_key,
            KeyView {
                permissions: Permissions::ALL,
                name: Some("admin".into()),
                by: None,
                changed: Slot(1),
            },
        );
        keys.insert(
            read_key,
            KeyView {
                permissions: Permissions::READ,
                name: Some("reader".into()),
                by: Some(KeyAuthor::Admin(admin_key)),
                changed: Slot(1),
            },
        );
        Arc::new(RegistryView {
            applied: Slot(20),
            time_ms: 10_000,
            tick_seq: 1,
            cluster: Arc::new(ClusterView {
                cluster_id: UPGRADE_CLUSTER,
                cluster_version,
                generations: vec![GEN],
                begins: vec![Slot(1)],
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
            keys: Arc::new(keys),
            tokens: Arc::default(),
            shards: Vec::new(),
        })
    };

    let backend = StubBackend::new(UPGRADE_CLUSTER, GEN);
    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);

    backend.set_registry_view(Some(make_view(
        1,
        admin_seed.client_key(),
        read_seed.client_key(),
        &[
            (1, NodeState::Active, true, Some(("0.1.0", 1))),
            (2, NodeState::Active, false, None),
        ],
    )));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let ws_url = format!("ws://{}", handle.local_addr());
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    let admin_client = Client::connect(ClientConfig {
        servers: vec![ws_url.clone()],
        seed: admin_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("admin connect");

    let read_client = Client::connect(ClientConfig {
        servers: vec![ws_url.clone()],
        seed: read_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(5),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("read connect");

    // 1. Read-only key is refused with 403 permission_denied.
    let perm_err = read_client
        .upgrade_finalize(&ClusterUpgradeFinalizeRequest::default())
        .await
        .expect_err("read key must be refused");
    assert!(
        matches!(
            perm_err,
            ClientError::Server(ref env)
                if env.error.code == 403 && env.error.reason == "permission_denied"
        ),
        "perm_err={perm_err:?}"
    );
    read_client.close().await;

    // 2. NODE.LIST exposes binary_version and max_cluster_version (None when unbooted).
    let list = admin_client
        .node_list(&NodeListRequest::default())
        .await
        .expect("node list");
    assert_eq!(list.nodes.len(), 2);
    assert_eq!(list.nodes[0].binary_version.as_deref(), Some("0.1.0"));
    assert_eq!(list.nodes[0].max_cluster_version, Some(1));
    assert_eq!(list.nodes[1].binary_version, None);
    assert_eq!(list.nodes[1].max_cluster_version, None);

    // 3. Unknown request field (such as an operator-supplied target) is rejected.
    {
        let (mut raw_ws, _) = connect_async(&ws_url).await.expect("raw ws connect");
        let mut parser = autobus_nats::ServerParser::new(4096, 65_536);
        let ServerOp::Info(info) = next_op(&mut raw_ws, &mut parser).await else {
            panic!("expected INFO");
        };
        let nonce = info.nonce.expect("nonce");
        let connect = ConnectInfo {
            verbose: false,
            pedantic: false,
            nkey: Some(admin_seed.public_key()),
            sig: Some(admin_seed.sign_nonce(&nonce).expect("sign")),
            headers: true,
            name: Some("upgrade-bad-field".into()),
            lang: Some("test".into()),
            version: Some("1".into()),
            protocol: Some(1),
            echo: Some(false),
            no_responders: Some(true),
        };
        let mut batch = Vec::new();
        batch.extend_from_slice(&encode_connect(&connect));
        batch.extend_from_slice(&encode_sub("_INBOX.upg.*", "1"));
        batch.extend_from_slice(&encode_pub(
            "$AB.API.CLUSTER.UPGRADE_FINALIZE",
            Some("_INBOX.upg.1"),
            br#"{"target":2}"#,
        ));
        raw_ws
            .send(Message::Binary(Bytes::from(batch)))
            .await
            .expect("send bad upgrade request");
        let ServerOp::Msg { payload, .. } = next_op(&mut raw_ws, &mut parser).await else {
            panic!("expected MSG");
        };
        let bad_env: ErrorEnvelope = serde_json::from_slice(&payload).expect("error envelope");
        assert_eq!(bad_env.error.code, 400);
        assert_eq!(bad_env.error.reason, "invalid_request");
        let _ = raw_ws.close(None).await;
    }

    // 4. Never-booted counting node blocks even when all booted nodes are at version 1.
    let unbooted_resp = admin_client
        .upgrade_finalize(&ClusterUpgradeFinalizeRequest::default())
        .await
        .expect("unbooted check");
    assert_eq!(unbooted_resp.current_version, 1);
    assert_eq!(unbooted_resp.target_version, 1);
    assert!(!unbooted_resp.changed);
    assert!(!unbooted_resp.nodes[0].blocking);
    assert!(unbooted_resp.nodes[1].counts && unbooted_resp.nodes[1].blocking);
    assert!(backend.recorded_admin_commands().is_empty());

    // 5. Nothing to do: all booted nodes can follow only version 1.
    backend.set_registry_view(Some(make_view(
        1,
        admin_seed.client_key(),
        read_seed.client_key(),
        &[
            (1, NodeState::Active, true, Some(("0.1.0", 1))),
            (2, NodeState::Active, true, Some(("0.1.0", 1))),
        ],
    )));
    let noop = admin_client
        .upgrade_finalize(&ClusterUpgradeFinalizeRequest::default())
        .await
        .expect("noop");
    assert_eq!(noop.current_version, 1);
    assert_eq!(noop.target_version, 1);
    assert!(!noop.changed);
    assert!(noop.nodes.iter().all(|n| !n.blocking));
    assert!(backend.recorded_admin_commands().is_empty());

    // 6. One active node cannot follow 2; one down active node cannot follow 2;
    //    one never-booted node while another supports 2.
    for (label, specs) in [
        (
            "active old",
            vec![
                (1, NodeState::Active, true, Some(("0.2.0", 2))),
                (2, NodeState::Active, true, Some(("0.1.0", 1))),
            ],
        ),
        (
            "down old",
            vec![
                (1, NodeState::Active, true, Some(("0.2.0", 2))),
                (2, NodeState::Active, false, Some(("0.1.0", 1))),
            ],
        ),
        (
            "never booted",
            vec![
                (1, NodeState::Active, true, Some(("0.2.0", 2))),
                (2, NodeState::Active, false, None),
            ],
        ),
    ] {
        backend.set_registry_view(Some(make_view(
            1,
            admin_seed.client_key(),
            read_seed.client_key(),
            &specs,
        )));
        let resp = admin_client
            .upgrade_finalize(&ClusterUpgradeFinalizeRequest::default())
            .await
            .expect(label);
        assert_eq!(resp.current_version, 1, "{label}");
        assert_eq!(resp.target_version, 1, "{label}");
        assert!(!resp.changed, "{label}");
        assert!(!resp.nodes[0].blocking, "{label}");
        assert!(resp.nodes[1].counts && resp.nodes[1].blocking, "{label}");
        assert!(backend.recorded_admin_commands().is_empty(), "{label}");
    }

    // 7. Old/unbooted nodes that are blocked or removed are excluded; dry_run
    //    rehearses without changing cluster_version, and real call advances to 2.
    backend.set_registry_view(Some(make_view(
        1,
        admin_seed.client_key(),
        read_seed.client_key(),
        &[
            (1, NodeState::Active, true, Some(("0.2.0", 2))),
            (2, NodeState::Draining, false, Some(("0.2.0", 2))),
            (3, NodeState::Blocked, false, Some(("0.1.0", 1))),
            (4, NodeState::Removed, false, None),
        ],
    )));
    let dry = admin_client
        .upgrade_finalize(&ClusterUpgradeFinalizeRequest { dry_run: true })
        .await
        .expect("dry run");
    assert!(dry.dry_run);
    assert_eq!(dry.current_version, 1);
    assert_eq!(dry.target_version, 2);
    assert!(!dry.changed);
    assert!(dry.nodes[0].counts && !dry.nodes[0].blocking);
    assert!(dry.nodes[1].counts && !dry.nodes[1].blocking);
    assert!(!dry.nodes[2].counts && !dry.nodes[2].blocking);
    assert!(!dry.nodes[3].counts && !dry.nodes[3].blocking);
    assert_eq!(
        backend.recorded_rehearse_commands(),
        vec![(
            admin_seed.client_key(),
            Command::UpgradeFinalize {
                by: admin_seed.client_key(),
                target: 2,
            }
        )]
    );
    assert!(backend.recorded_admin_commands().is_empty());
    assert_eq!(
        admin_client
            .cluster_info()
            .await
            .expect("info")
            .cluster_version,
        1
    );

    let real = admin_client
        .upgrade_finalize(&ClusterUpgradeFinalizeRequest { dry_run: false })
        .await
        .expect("real finalize");
    assert!(!real.dry_run);
    assert_eq!(real.current_version, 1);
    assert_eq!(real.target_version, 2);
    assert!(real.changed);
    assert_eq!(
        admin_client
            .cluster_info()
            .await
            .expect("info")
            .cluster_version,
        2
    );

    // 8. Reply lost after apply and command repeated: first call applies
    //    cluster_version=2 then loses its reply (UnknownOutcome); retry sees
    //    cluster_version=2 and returns 200 OK with changed=false.
    backend.clear_admin_commands();
    backend.set_registry_view(Some(make_view(
        1,
        admin_seed.client_key(),
        read_seed.client_key(),
        &[
            (1, NodeState::Active, true, Some(("0.2.0", 2))),
            (2, NodeState::Active, true, Some(("0.2.0", 2))),
        ],
    )));
    backend.script_admin_apply_then_err(AdminError::UnknownOutcome);
    let lost_err = admin_client
        .upgrade_finalize(&ClusterUpgradeFinalizeRequest::default())
        .await
        .expect_err("lost reply must return UnknownOutcome");
    assert!(
        matches!(
            lost_err,
            ClientError::Server(ref env)
                if env.error.code == 504 && env.error.reason == "unknown_outcome"
        ),
        "lost_err={lost_err:?}"
    );
    assert_eq!(
        admin_client
            .cluster_info()
            .await
            .expect("info")
            .cluster_version,
        2
    );

    let repeated = admin_client
        .upgrade_finalize(&ClusterUpgradeFinalizeRequest::default())
        .await
        .expect("safe repeat after lost reply");
    assert_eq!(repeated.current_version, 2);
    assert_eq!(repeated.target_version, 2);
    assert!(!repeated.changed);
    assert!(repeated.nodes.iter().all(|n| !n.blocking));
    assert_eq!(backend.recorded_admin_commands().len(), 1);

    // Racing idempotent repeat where registry itself replies is_new=false.
    backend.set_registry_view(Some(make_view(
        1,
        admin_seed.client_key(),
        read_seed.client_key(),
        &[(1, NodeState::Active, true, Some(("0.2.0", 2)))],
    )));
    backend.script_admin(Ok(Ok(Applied::UpgradeFinalize { is_new: false })));
    let idempotent = admin_client
        .upgrade_finalize(&ClusterUpgradeFinalizeRequest::default())
        .await
        .expect("is_new=false repeat");
    assert_eq!(idempotent.current_version, 2);
    assert_eq!(idempotent.target_version, 2);
    assert!(!idempotent.changed);

    // 9. Race rejections between view read and apply: NodesTooOld and VersionOver.
    backend.script_admin(Ok(Err(Rejected::NodesTooOld {
        nodes: vec![(NodeId(2), Some(1)), (NodeId(3), None)],
    })));
    let too_old_err = admin_client
        .upgrade_finalize(&ClusterUpgradeFinalizeRequest::default())
        .await
        .expect_err("NodesTooOld must fail");
    assert!(
        matches!(
            too_old_err,
            ClientError::Server(ref env)
                if env.error.code == 409
                    && env.error.reason == "nodes_too_old"
                    && env.error.description.contains("node 2 (max cluster version 1)")
                    && env.error.description.contains("node 3 (not booted)")
                    && env.error.old_nodes
                        == Some(vec![
                            OldNodeInfo {
                                node_id: 2,
                                max_cluster_version: Some(1),
                            },
                            OldNodeInfo {
                                node_id: 3,
                                max_cluster_version: None,
                            },
                        ])
        ),
        "too_old_err={too_old_err:?}"
    );

    backend.script_admin(Ok(Err(Rejected::VersionOver { now: 3 })));
    let version_over_err = admin_client
        .upgrade_finalize(&ClusterUpgradeFinalizeRequest::default())
        .await
        .expect_err("VersionOver must fail");
    assert!(
        matches!(
            version_over_err,
            ClientError::Server(ref env)
                if env.error.code == 409
                    && env.error.reason == "version_over"
                    && env.error.cluster_version == Some(3)
                    && env.error.description.contains("version 3")
        ),
        "version_over_err={version_over_err:?}"
    );

    admin_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn node_list_shard_info_and_uncompared_remove_block_refusals_at_edge() {
    use autobus_core::registry::Lacking;
    use autobus_nats::LackingInfo;

    let gen_id = GenerationId([0x95; 16]);
    let off = |v: u64| Offset::new(v).expect("offset");
    let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
    let inc = |node: u64| Incarnation {
        generation: gen_id,
        node: NodeId(node),
        boot_slot: Slot(1),
    };

    let backend = StubBackend::new(CLUSTER, gen_id);
    let admin_seed = NKeySeed::generate_user();
    let read_seed = NKeySeed::generate_user();
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);
    backend.grant_key(read_seed.client_key(), Permissions::READ);

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        NodeView {
            state: NodeState::Draining,
            compared: true,
            ..stub::plain_node(1)
        },
    );
    nodes.insert(
        NodeId(2),
        NodeView {
            up: true,
            compared: false,
            ..stub::plain_node(2)
        },
    );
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
            by: None,
            changed: Slot(1),
        },
    );
    let k0 = EpochKey {
        generation: gen_id,
        shard: ShardId(0),
        epoch: Epoch::FIRST,
    };
    let s0 = Arc::new(ShardView {
        shard: ShardId(0),
        current: None,
        epochs: vec![Arc::new(EpochView {
            phase: Phase::Recovered,
            superseded: Some(Slot(5)),
            recovered: Some(Slot(8)),
            stopped: true,
            committed_prefix: off(50),
            durable: vec![off(50), off(50)],
            decision: Some(Decision {
                decided_at: Slot(6),
                version: 0,
                end: off(50),
                losses: Vec::new(),
                sources: vec![
                    Location {
                        node: NodeId(1),
                        range: range(1, 50),
                    },
                    Location {
                        node: NodeId(2),
                        range: range(1, 50),
                    },
                ],
                retained_bytes: Some(500),
            }),
            locations: vec![
                Location {
                    node: NodeId(1),
                    range: range(1, 50),
                },
                Location {
                    node: NodeId(2),
                    range: range(1, 50),
                },
            ],
            lacking: vec![
                Lacking {
                    node: NodeId(1),
                    ranges: Vec::new(),
                    at: Slot(9),
                },
                Lacking {
                    node: NodeId(2),
                    ranges: vec![range(45, 50)],
                    at: Slot(10),
                },
            ],
            ..stub::plain_epoch(k0, inc(1), vec![inc(1), inc(2)])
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
    let mut view = RegistryView {
        applied: Slot(20),
        time_ms: 10_000,
        tick_seq: 1,
        cluster: Arc::new(ClusterView {
            cluster_id: CLUSTER,
            cluster_version: 1,
            generations: vec![gen_id],
            begins: vec![Slot(1)],
            destroyed: std::collections::BTreeSet::new(),
            admins_only: false,
            shard_count: 1,
            max_payload: 1 << 20,
            max_dedup_window_ms: 120_000,
            settings: Settings::default(),
            configured: Slot(1),
            voters: vec![ReplicaId(2)],
            elected: Slot(1),
            change: None,
            rebalance: None,
        }),
        nodes: Arc::new(nodes),
        keys: Arc::new(keys),
        tokens: Arc::default(),
        shards: vec![s0],
    };
    backend.set_registry_view(Some(Arc::new(view.clone())));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let addr = handle.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    let admin_client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: admin_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("admin connect");
    let read_client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: read_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("read connect");

    // 1. NODE.LIST reports compared and lacking_epochs (read permission works too).
    let list = read_client
        .node_list(&NodeListRequest::default())
        .await
        .expect("node list");
    assert_eq!(list.nodes.len(), 2);
    assert!(list.nodes[0].compared);
    assert_eq!(list.nodes[0].lacking_epochs, 0);
    assert!(!list.nodes[1].compared);
    assert_eq!(list.nodes[1].lacking_epochs, 1);

    // 2. SHARD.INFO reports lacking alongside locations and omits empty-range entries.
    let sinfo = read_client
        .shard_info(ShardId(0))
        .await
        .expect("shard info");
    assert_eq!(
        sinfo.epochs[0].lacking,
        vec![LackingInfo {
            node_id: 2,
            ranges: vec![OffsetRangeInfo {
                first: 45,
                last: 50,
            }],
            at_slot: 10,
        }]
    );

    // Clear node 2's lacking so node 2 covers all of shard 0 once it finishes comparing.
    Arc::make_mut(&mut Arc::make_mut(&mut view.shards[0]).epochs[0])
        .lacking
        .clear();
    backend.set_registry_view(Some(Arc::new(view.clone())));

    // 3. NODE.REMOVE (dry_run and real) refused with TakesLastCopy while up node 2
    //    has not compared yet -> keeps registry text, appends uncompared note,
    //    leaves has_copies untouched.
    for dry_run in [true, false] {
        let err_outcome = Ok(Err(Rejected::Unsafe {
            concerns: vec![
                Concern::TakesLastCopy { shards: 1 },
                Concern::HasCopies {
                    shards: 1,
                    left: 0,
                    for_ms: Some(30_000),
                },
            ],
        }));
        if dry_run {
            backend.script_rehearse(err_outcome);
        } else {
            backend.script_admin(err_outcome);
        }
        let err = admin_client
            .remove_node(&NodeRemoveRequest {
                node: 1,
                expect: Some(1),
                force: false,
                dry_run,
            })
            .await
            .expect_err("remove refused");
        let ClientError::Server(env) = err else {
            panic!("expected server error");
        };
        let concerns = env.error.concerns.as_ref().expect("concerns");
        assert_eq!(concerns[0].kind, "takes_last_copy");
        assert!(!concerns[0].forceable);
        assert_eq!(concerns[0].uncompared_nodes, vec![2]);
        assert!(concerns[0].description.contains("only copy"));
        assert!(concerns[0].description.contains(
            "node 2 has not compared what it holds since it started, which takes a few seconds; what it has counts after that, so try again then"
        ));
        assert_eq!(concerns[1].kind, "has_copies");
        assert!(concerns[1].uncompared_nodes.is_empty());
        assert!(concerns[1].description.contains("no copy left"));
    }

    // 4. NODE.BLOCK (dry_run and real) refused with HidesLastCopy while up node 2
    //    has not compared yet -> keeps registry text, appends uncompared note.
    for dry_run in [true, false] {
        let err_outcome = Ok(Err(Rejected::Unsafe {
            concerns: vec![Concern::HidesLastCopy { shards: 1 }],
        }));
        if dry_run {
            backend.script_rehearse(err_outcome);
        } else {
            backend.script_admin(err_outcome);
        }
        let err = admin_client
            .block_node(&NodeBlockRequest {
                node: 1,
                expect: Some(1),
                force: false,
                dry_run,
            })
            .await
            .expect_err("block refused");
        let ClientError::Server(env) = err else {
            panic!("expected server error");
        };
        let concerns = env.error.concerns.as_ref().expect("concerns");
        assert_eq!(concerns[0].kind, "hides_last_copy");
        assert!(concerns[0].forceable);
        assert_eq!(concerns[0].uncompared_nodes, vec![2]);
        assert!(concerns[0].description.contains("only copy"));
        assert!(concerns[0].description.contains(
            "node 2 has not compared what it holds since it started, which takes a few seconds; what it has counts after that, so try again then"
        ));
    }

    // 4b. Once node 2 has compared, it is still up and lacks offsets in shard 0 ->
    //     uncompared_nodes is empty, lacking_nodes names node 2, and description notes it.
    Arc::make_mut(&mut view.nodes)
        .get_mut(&NodeId(2))
        .expect("n2")
        .compared = true;
    Arc::make_mut(&mut Arc::make_mut(&mut view.shards[0]).epochs[0])
        .lacking
        .push(Lacking {
            node: NodeId(2),
            ranges: vec![range(45, 50)],
            at: Slot(12),
        });
    backend.set_registry_view(Some(Arc::new(view.clone())));
    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![Concern::TakesLastCopy { shards: 1 }],
    })));
    let lacking_remove = admin_client
        .remove_node(&NodeRemoveRequest {
            node: 1,
            expect: Some(1),
            force: false,
            dry_run: false,
        })
        .await
        .expect_err("lacking remove");
    let ClientError::Server(env) = lacking_remove else {
        panic!("expected server error");
    };
    let concerns = env.error.concerns.as_ref().expect("concerns");
    assert_eq!(concerns[0].kind, "takes_last_copy");
    assert!(concerns[0].uncompared_nodes.is_empty());
    assert_eq!(concerns[0].lacking_nodes, vec![2]);
    assert!(
        concerns[0]
            .description
            .contains("node 2 lacks some of it and is getting it again from others")
    );

    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![Concern::HidesLastCopy { shards: 1 }],
    })));
    let lacking_block = admin_client
        .block_node(&NodeBlockRequest {
            node: 1,
            expect: Some(1),
            force: false,
            dry_run: false,
        })
        .await
        .expect_err("lacking block");
    let ClientError::Server(env) = lacking_block else {
        panic!("expected server error");
    };
    let concerns = env.error.concerns.as_ref().expect("concerns");
    assert_eq!(concerns[0].kind, "hides_last_copy");
    assert!(concerns[0].uncompared_nodes.is_empty());
    assert_eq!(concerns[0].lacking_nodes, vec![2]);

    // 5. Once node 2 is down, remove refusal leaves both lists empty and adds no note.
    Arc::make_mut(&mut view.nodes)
        .get_mut(&NodeId(2))
        .expect("n2")
        .up = false;
    backend.set_registry_view(Some(Arc::new(view)));
    backend.script_admin(Ok(Err(Rejected::Unsafe {
        concerns: vec![Concern::TakesLastCopy { shards: 1 }],
    })));
    let genuine = admin_client
        .remove_node(&NodeRemoveRequest {
            node: 1,
            expect: Some(1),
            force: false,
            dry_run: false,
        })
        .await
        .expect_err("genuine last copy");
    let ClientError::Server(env) = genuine else {
        panic!("expected server error");
    };
    let concerns = env.error.concerns.as_ref().expect("concerns");
    assert_eq!(concerns[0].kind, "takes_last_copy");
    assert!(concerns[0].uncompared_nodes.is_empty());
    assert!(concerns[0].lacking_nodes.is_empty());
    assert!(concerns[0].description.contains("only copy"));
    assert!(!concerns[0].description.contains("not compared"));
    assert!(!concerns[0].description.contains("lacks some of it"));

    admin_client.close().await;
    read_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn shard_force_end_range_who_has_rules_one_to_four() {
    use autobus_core::ingress::{Holding, NotReady};
    use autobus_nats::DEFAULT_FORCE_END_RANGE_TIMEOUT;

    let gen_id = GenerationId([0x98; 16]);
    let off = |v: u64| Offset::new(v).expect("offset");
    let range = |a: u64, b: u64| OffsetRange::new(off(a), off(b)).expect("range");
    let inc = |node: u64, slot: u64| Incarnation {
        generation: gen_id,
        node: NodeId(node),
        boot_slot: Slot(slot),
    };

    let backend = StubBackend::new(CLUSTER, gen_id);
    let admin_seed = NKeySeed::generate_user();
    backend.grant_key(admin_seed.client_key(), Permissions::ALL);

    let mut nodes = BTreeMap::new();
    nodes.insert(
        NodeId(1),
        NodeView {
            up: true,
            boot: Some(Slot(11)),
            ..stub::plain_node(1)
        },
    );
    nodes.insert(
        NodeId(2),
        NodeView {
            up: true,
            boot: Some(Slot(12)),
            ..stub::plain_node(2)
        },
    );
    nodes.insert(
        NodeId(3),
        NodeView {
            up: false,
            boot: Some(Slot(13)),
            ..stub::plain_node(3)
        },
    );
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

    // Shard 0: Recovered epoch held by up nodes 1, 2 and down node 3.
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
            ..stub::plain_epoch(k0, inc(1, 11), vec![inc(1, 11), inc(2, 12), inc(3, 13)])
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

    // Shard 1: Decided epoch held by up node 1 and down node 3.
    let k1 = EpochKey {
        generation: gen_id,
        shard: ShardId(1),
        epoch: Epoch::FIRST,
    };
    let s1 = Arc::new(ShardView {
        shard: ShardId(1),
        current: None,
        epochs: vec![Arc::new(EpochView {
            phase: Phase::Decided,
            superseded: Some(Slot(15)),
            stopped: true,
            committed_prefix: off(40),
            durable: vec![off(40), off(40)],
            decision: Some(Decision {
                decided_at: Slot(18),
                version: 0,
                end: off(40),
                losses: Vec::new(),
                sources: vec![
                    Location {
                        node: NodeId(1),
                        range: range(1, 40),
                    },
                    Location {
                        node: NodeId(3),
                        range: range(1, 40),
                    },
                ],
                retained_bytes: Some(400),
            }),
            ..stub::plain_epoch(k1, inc(1, 11), vec![inc(1, 11), inc(3, 13)])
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

    // Shard 2: Fenced epoch (fenced form must NOT call who_has).
    let k2 = EpochKey {
        generation: gen_id,
        shard: ShardId(2),
        epoch: Epoch::FIRST,
    };
    let s2 = Arc::new(ShardView {
        shard: ShardId(2),
        current: None,
        epochs: vec![Arc::new(EpochView {
            phase: Phase::Fenced,
            superseded: Some(Slot(15)),
            fenced: vec![NodeId(1)],
            stopped: true,
            committed_prefix: off(20),
            durable: vec![off(20), Offset::ZERO],
            evidence: Arc::new(EpochEvidence {
                members: vec![
                    MemberEvidence {
                        fence: Some(FenceReceipt {
                            key: k2,
                            member: inc(1, 11),
                            answered_by: inc(1, 11),
                            applied: Slot(16),
                        }),
                        tail: Some(TailReport {
                            clean: false,
                            floor: Offset::ZERO,
                            tail: off(20),
                            beyond: Vec::new(),
                            unavailable: Vec::new(),
                            committed: off(20),
                            retained_bytes: 200,
                            newest_ms: 0,
                        }),
                        reported_by: Some(Slot(11)),
                    },
                    MemberEvidence::default(),
                ],
                ..EpochEvidence::default()
            }),
            ..stub::plain_epoch(k2, inc(1, 11), vec![inc(1, 11), inc(3, 13)])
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

    let view = RegistryView {
        applied: Slot(30),
        time_ms: 10_000,
        tick_seq: 1,
        cluster: Arc::new(ClusterView {
            cluster_id: CLUSTER,
            cluster_version: 1,
            generations: vec![gen_id],
            begins: vec![Slot(1)],
            destroyed: std::collections::BTreeSet::new(),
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
        keys: Arc::new(keys),
        tokens: Arc::default(),
        shards: vec![s0, s1, s2],
    };
    backend.set_registry_view(Some(Arc::new(view)));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let (server, handle) =
        Server::from_listener(listener, Arc::clone(&backend), ServerConfig::default())
            .expect("server");
    let addr = handle.local_addr();
    let server_task = tokio::spawn(async move {
        let _ = server.run().await;
    });

    let admin_client = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr}")],
        seed: admin_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("admin connect");

    let n1 = inc(1, 11).to_string();
    let n2 = inc(2, 12).to_string();
    let n3 = inc(3, 13).to_string();

    // 0. Fenced form stays as it is and never calls who_has.
    let fenced_preview = admin_client
        .force_end(&ShardForceEndRequest {
            request_id: None,
            shard: 2,
            generation: gen_id.to_string(),
            epoch: 1,
            expected_state: "fenced".into(),
            decision_version: None,
            loss_range: None,
            reviewed: None,
            gone: vec![n3.clone()],
            accept_loss: true,
            reason: "fenced check".into(),
            dry_run: true,
        })
        .await
        .expect("fenced preview");
    assert_eq!(fenced_preview.end, Some(20));
    let _fenced_apply = admin_client
        .force_end(&ShardForceEndRequest {
            request_id: Some(encode_lower_hex(&[0x11; 16])),
            shard: 2,
            generation: gen_id.to_string(),
            epoch: 1,
            expected_state: "fenced".into(),
            decision_version: None,
            loss_range: None,
            reviewed: Some(ReviewedEndInfo {
                end: 20,
                losses: fenced_preview.losses.clone(),
            }),
            gone: vec![n3.clone()],
            accept_loss: true,
            reason: "fenced apply".into(),
            dry_run: false,
        })
        .await
        .expect("fenced apply");
    assert!(
        backend.recorded_who_has().is_empty(),
        "fenced form must not call who_has"
    );
    backend.clear_admin_commands();

    let preview_req = ShardForceEndRequest {
        request_id: None,
        shard: 0,
        generation: gen_id.to_string(),
        epoch: 1,
        expected_state: "recovered".into(),
        decision_version: Some(0),
        loss_range: Some(OffsetRangeInfo {
            first: 20,
            last: 30,
        }),
        reviewed: None,
        gone: Vec::new(),
        accept_loss: true,
        reason: "damaged on all nodes".into(),
        dry_run: true,
    };

    // 1. Rule 1: preview without gone succeeds, shows each holder's status and liveness,
    //    names all incarnations to give, and warns plainly about down node 3.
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
    let preview = admin_client
        .force_end_with_timeout(&preview_req, DEFAULT_FORCE_END_RANGE_TIMEOUT)
        .await
        .expect("preview without gone");
    assert!(preview.dry_run);
    assert_eq!(preview.gone, vec![n1.clone(), n2.clone(), n3.clone()]);
    assert_eq!(preview.holders.len(), 3);
    assert_eq!(
        (
            preview.holders[0].node_id,
            preview.holders[0].up,
            preview.holders[0].status.as_str()
        ),
        (1, true, "none")
    );
    assert_eq!(
        (
            preview.holders[1].node_id,
            preview.holders[1].up,
            preview.holders[1].status.as_str()
        ),
        (2, true, "none")
    );
    assert_eq!(
        (
            preview.holders[2].node_id,
            preview.holders[2].up,
            preview.holders[2].status.as_str()
        ),
        (3, false, "no_answer")
    );
    assert_eq!(preview.warnings.len(), 1);
    assert!(preview.warnings[0].contains("nobody knows what it has"));
    assert!(preview.warnings[0].contains("given up with the rest if it comes back"));
    assert_eq!(backend.recorded_who_has(), vec![(k0, range(20, 30))]);

    // 2. Rule 2 (preview): holder has all -> refused with 409 still_held, no unheld parts.
    backend.script_who_has(Ok(vec![
        Holding {
            node: NodeId(1),
            has: Some(vec![range(20, 30)]),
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
    let err_all = admin_client
        .force_end(&preview_req)
        .await
        .expect_err("holder has all must refuse");
    let ClientError::Server(env_all) = err_all else {
        panic!("expected server error");
    };
    assert_eq!(env_all.error.code, 409);
    assert_eq!(env_all.error.reason, "still_held");
    assert!(
        env_all
            .error
            .description
            .contains("node 1 still has all of 20:30")
    );
    assert_eq!(env_all.error.unheld_ranges, None);
    let h_all = env_all.error.holders.as_ref().expect("holders");
    assert_eq!(h_all[0].status, "all");

    // 3. Rule 2 (preview): holder has a part -> refused naming node, its part, and unheld parts.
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
    let err_part = admin_client
        .force_end(&preview_req)
        .await
        .expect_err("holder has part must refuse");
    let ClientError::Server(env_part) = err_part else {
        panic!("expected server error");
    };
    assert_eq!(env_part.error.code, 409);
    assert_eq!(env_part.error.reason, "still_held");
    assert!(
        env_part
            .error
            .description
            .contains("node 1 still has 22:25")
    );
    assert!(env_part.error.description.contains("20:21, 26:30"));
    assert_eq!(
        env_part.error.unheld_ranges,
        Some(vec![
            OffsetRangeInfo {
                first: 20,
                last: 21,
            },
            OffsetRangeInfo {
                first: 26,
                last: 30,
            },
        ])
    );

    // 4. Rule 3 (preview & apply): up holder did not say -> refused with 503 holder_no_answer
    //    (non-retryable so CLI asks operator to try again later without sleeping 30s again),
    //    and apply proposes nothing.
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
    let err_silent = admin_client
        .force_end(&preview_req)
        .await
        .expect_err("up silent node must refuse preview");
    let ClientError::Server(env_silent) = err_silent else {
        panic!("expected server error");
    };
    assert_eq!(env_silent.error.code, 503);
    assert!(!env_silent.error.retryable);
    assert_eq!(env_silent.error.reason, "holder_no_answer");
    assert!(
        env_silent
            .error
            .description
            .contains("node 2 is up and did not say")
    );
    assert!(env_silent.error.description.contains("ask again later"));

    let apply_req = ShardForceEndRequest {
        request_id: Some(encode_lower_hex(&[0x22; 16])),
        gone: vec![n1.clone(), n2.clone(), n3.clone()],
        dry_run: false,
        ..preview_req.clone()
    };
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
    let err_silent_apply = admin_client
        .force_end(&apply_req)
        .await
        .expect_err("up silent node must refuse apply");
    assert!(matches!(
        err_silent_apply,
        ClientError::Server(ref env)
            if env.error.code == 503 && env.error.reason == "holder_no_answer"
    ));
    assert!(
        backend.recorded_admin_commands().is_empty(),
        "up silent refusal must propose nothing"
    );

    // 5. Rule 4 (answer changes between preview and apply): preview succeeded above when
    //    both up nodes had nothing, but now at apply time node 1 answers with 24..=26 ->
    //    apply re-asks who_has, refuses with 409 still_held, and proposes nothing.
    backend.clear_who_has();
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
    let err_changed = admin_client
        .force_end(&apply_req)
        .await
        .expect_err("changed who_has answer at apply must refuse");
    let ClientError::Server(env_changed) = err_changed else {
        panic!("expected server error");
    };
    assert_eq!(env_changed.error.code, 409);
    assert_eq!(env_changed.error.reason, "still_held");
    assert!(
        env_changed
            .error
            .description
            .contains("node 1 still has 24:26")
    );
    assert_eq!(
        env_changed.error.unheld_ranges,
        Some(vec![
            OffsetRangeInfo {
                first: 20,
                last: 23,
            },
            OffsetRangeInfo {
                first: 27,
                last: 30,
            },
        ])
    );
    assert_eq!(backend.recorded_who_has(), vec![(k0, range(20, 30))]);
    assert!(
        backend.recorded_admin_commands().is_empty(),
        "still_held apply refusal must propose nothing"
    );

    // 6. Rule 4 (NotReady): who_has returning Err(NotReady) refuses both preview and apply
    //    with 503 not_ready and proposes nothing.
    backend.script_who_has(Err(NotReady));
    let err_nr_preview = admin_client
        .force_end(&preview_req)
        .await
        .expect_err("NotReady on preview must refuse");
    assert!(matches!(
        err_nr_preview,
        ClientError::Server(ref env)
            if env.error.code == 503 && env.error.retryable && env.error.reason == "not_ready"
    ));

    backend.script_who_has(Err(NotReady));
    let err_nr_apply = admin_client
        .force_end(&apply_req)
        .await
        .expect_err("NotReady on apply must refuse");
    assert!(matches!(
        err_nr_apply,
        ClientError::Server(ref env)
            if env.error.code == 503 && env.error.retryable && env.error.reason == "not_ready"
    ));
    assert!(
        backend.recorded_admin_commands().is_empty(),
        "NotReady on apply must propose nothing"
    );

    // 6b. A holder (node 3, same boot) that was down before who_has and comes
    //     back UP while who_has runs must be seen in the post-who_has view and
    //     refused as 503 holder_no_answer on both preview and apply, proposing nothing.
    let base_view = backend.registry_view_snapshot().expect("view");
    let mut returned_view = (*base_view).clone();
    Arc::make_mut(&mut returned_view.nodes)
        .get_mut(&NodeId(3))
        .expect("node 3")
        .up = true;
    let returned_view = Arc::new(returned_view);

    for dry_run in [true, false] {
        backend.set_registry_view(Some(Arc::clone(&base_view)));
        backend.clear_admin_commands();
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
        backend.script_who_has_view_after(Arc::clone(&returned_view));
        let req = if dry_run {
            preview_req.clone()
        } else {
            apply_req.clone()
        };
        let err_returned = admin_client
            .force_end(&req)
            .await
            .expect_err("node returning during who_has must refuse");
        let ClientError::Server(env_ret) = err_returned else {
            panic!("expected server error for dry_run={dry_run}");
        };
        assert_eq!(env_ret.error.code, 503);
        assert_eq!(env_ret.error.reason, "holder_no_answer");
        assert!(
            env_ret
                .error
                .description
                .contains("node 3 is up and did not say"),
            "dry_run={dry_run} desc={}",
            env_ret.error.description
        );
        assert!(
            backend.recorded_admin_commands().is_empty(),
            "returning node refusal must propose nothing"
        );
    }
    backend.set_registry_view(Some(base_view));

    // 7. Apply succeeds once who_has confirms no up holder has any part (and down node 3 is in gone).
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
    let applied = admin_client
        .force_end_with_timeout(&apply_req, DEFAULT_FORCE_END_RANGE_TIMEOUT)
        .await
        .expect("apply succeeds after fresh who_has confirms empty");
    assert!(!applied.dry_run);
    assert_eq!(applied.decision_version, Some(1));
    assert_eq!(backend.recorded_admin_commands().len(), 1);
    backend.clear_admin_commands();

    // 8. Decided epoch (shard 1) enforces the exact same who_has rules.
    let decided_preview_req = ShardForceEndRequest {
        request_id: None,
        shard: 1,
        generation: gen_id.to_string(),
        epoch: 1,
        expected_state: "decided".into(),
        decision_version: Some(0),
        loss_range: Some(OffsetRangeInfo {
            first: 10,
            last: 15,
        }),
        reviewed: None,
        gone: Vec::new(),
        accept_loss: true,
        reason: "decided damaged".into(),
        dry_run: true,
    };
    backend.script_who_has(Ok(vec![
        Holding {
            node: NodeId(1),
            has: Some(vec![range(10, 12)]),
        },
        Holding {
            node: NodeId(3),
            has: None,
        },
    ]));
    let err_dec = admin_client
        .force_end(&decided_preview_req)
        .await
        .expect_err("decided epoch must also refuse still_held");
    let ClientError::Server(env_dec) = err_dec else {
        panic!("expected server error");
    };
    assert_eq!(env_dec.error.code, 409);
    assert_eq!(env_dec.error.reason, "still_held");
    assert_eq!(
        env_dec.error.unheld_ranges,
        Some(vec![OffsetRangeInfo {
            first: 13,
            last: 15,
        }])
    );

    backend.script_who_has(Ok(vec![
        Holding {
            node: NodeId(1),
            has: Some(Vec::new()),
        },
        Holding {
            node: NodeId(3),
            has: None,
        },
    ]));
    let dec_prev = admin_client
        .force_end(&decided_preview_req)
        .await
        .expect("decided empty-gone preview ok");
    assert_eq!(dec_prev.gone, vec![n1.clone(), n3.clone()]);
    assert_eq!(dec_prev.warnings.len(), 1);

    let dec_apply_req = ShardForceEndRequest {
        request_id: Some(encode_lower_hex(&[0x33; 16])),
        gone: vec![n1, n3],
        dry_run: false,
        ..decided_preview_req
    };
    backend.script_who_has(Ok(vec![
        Holding {
            node: NodeId(1),
            has: Some(Vec::new()),
        },
        Holding {
            node: NodeId(3),
            has: None,
        },
    ]));
    let dec_applied = admin_client
        .force_end(&dec_apply_req)
        .await
        .expect("decided apply ok");
    assert_eq!(dec_applied.decision_version, Some(1));
    assert_eq!(
        backend.recorded_who_has().last(),
        Some(&(k1, range(10, 15)))
    );

    admin_client.close().await;
    handle.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), server_task).await;
}

#[tokio::test]
async fn promote_and_demote_invalid_refusals_explain_why_against_real_registry() {
    use std::sync::Mutex;
    use std::task::Waker;

    use autobus_core::id::NodeKey;
    use autobus_core::ingress::{
        NotReady, Publish, PublishAck, PublishError, PublishInfo, ReadBatch, ReadRequest,
        ServerInfo,
    };
    use autobus_core::registry::{Bootstrap, Outcome, RegistryClient, RegistryEvent};
    use autobus_registry::{ScriptedClient, ScriptedRegistry, TestNode};

    struct RegistryBackend {
        cluster: ClusterId,
        inner: Mutex<RegistryBackendState>,
    }

    struct RegistryBackendState {
        registry: ScriptedRegistry,
        client: ScriptedClient,
        override_view_after_invalid: Option<Arc<RegistryView>>,
        active_view_override: Option<Arc<RegistryView>>,
    }

    impl RegistryBackend {
        fn new(bootstrap: Bootstrap, voters: Vec<TestNode>, others: Vec<TestNode>) -> Arc<Self> {
            let cluster = bootstrap.cluster_id;
            let generation = bootstrap.generation;
            let mut registry =
                ScriptedRegistry::new(bootstrap, voters, others).expect("valid registry");
            let mut client = registry.start(NodeId(1), Waker::noop().clone());
            registry.advance(NodeId(1), u64::MAX);
            client.submit(vec![Command::Boot {
                generation,
                node: NodeId(1),
                expected_prev: None,
                nonce: [1u8; 16],
                binary_version: "0.1.0".to_owned(),
                max_cluster_version: 1,
            }]);
            let boot = registry.flights().pop().expect("boot").id;
            registry.land(&[boot]);
            registry.advance(NodeId(1), u64::MAX);
            while client.poll().is_some() {}
            Arc::new(Self {
                cluster,
                inner: Mutex::new(RegistryBackendState {
                    registry,
                    client,
                    override_view_after_invalid: None,
                    active_view_override: None,
                }),
            })
        }

        fn set_view_after_invalid(&self, view: Option<Arc<RegistryView>>) {
            let mut g = self.inner.lock().expect("lock");
            g.override_view_after_invalid = view;
            g.active_view_override = None;
        }
    }

    impl Backend for RegistryBackend {
        fn server_info(&self) -> ServerInfo {
            ServerInfo {
                server_id: "node-1".into(),
                server_name: "node-1".into(),
                version: "0.1.0".into(),
                cluster_id: self.cluster,
                max_payload: 1024 * 1024,
                connect_urls: Vec::new(),
            }
        }

        fn is_ready(&self) -> bool {
            true
        }

        async fn authorize(&self, key: ClientKey) -> Result<Permissions, NotReady> {
            let g = self.inner.lock().expect("lock");
            Ok(g.client
                .view()
                .keys
                .get(&key)
                .map_or(Permissions::NONE, |k| k.permissions))
        }

        async fn publish(&self, _publish: Publish) -> Result<PublishAck, PublishError> {
            Err(PublishError::ShardUnavailable)
        }

        async fn publish_info(&self, _queue: QueueName) -> Result<PublishInfo, PublishError> {
            Err(PublishError::ShardUnavailable)
        }

        async fn read(&self, _request: ReadRequest) -> Result<ReadBatch, ReadError> {
            Err(ReadError::Unavailable)
        }

        async fn registry(&self) -> Result<Arc<RegistryView>, NotReady> {
            let g = self.inner.lock().expect("lock");
            if let Some(ref view) = g.active_view_override {
                return Ok(Arc::clone(view));
            }
            Ok(g.client.view())
        }

        async fn admin(&self, _caller: ClientKey, command: Command) -> Result<Outcome, AdminError> {
            let mut g = self.inner.lock().expect("lock");
            let req = g.client.submit(vec![command]);
            let ids: Vec<_> = g.registry.flights().iter().map(|f| f.id).collect();
            g.registry.land(&ids);
            g.registry.advance(NodeId(1), u64::MAX);
            while let Some(event) = g.client.poll() {
                if let RegistryEvent::Completed {
                    request, outcomes, ..
                } = event
                    && request == req
                {
                    let outcome = outcomes.into_iter().next().expect("one outcome");
                    if matches!(outcome, Err(Rejected::Invalid))
                        && let Some(next_view) = g.override_view_after_invalid.take()
                    {
                        g.active_view_override = Some(next_view);
                    }
                    return Ok(outcome);
                }
            }
            panic!("ScriptedRegistry did not settle admin request");
        }

        async fn rehearse(
            &self,
            _caller: ClientKey,
            command: Command,
        ) -> Result<Outcome, AdminError> {
            let mut g = self.inner.lock().expect("lock");
            let req = g.client.rehearse(command);
            g.registry.advance(NodeId(1), u64::MAX);
            while let Some(event) = g.client.poll() {
                if let RegistryEvent::Rehearsed {
                    request, outcome, ..
                } = event
                    && request == req
                {
                    if matches!(outcome, Err(Rejected::Invalid))
                        && let Some(next_view) = g.override_view_after_invalid.take()
                    {
                        g.active_view_override = Some(next_view);
                    }
                    return Ok(outcome);
                }
            }
            panic!("ScriptedRegistry did not settle rehearse request");
        }
    }

    let admin_seed = NKeySeed::generate_user();
    let mk_bootstrap = || Bootstrap {
        cluster_id: CLUSTER,
        generation: GEN1,
        cluster_version: 1,
        shard_count: 8,
        max_payload: 1024 * 1024,
        max_dedup_window_ms: 120_000,
        settings: Settings::default(),
        node_key: NodeKey([1u8; 32]),
        url: "https://node-1.test".into(),
        zone: Some("az-1".into()),
        roles: Roles::ALL,
        weight: 10,
        admin_key: admin_seed.client_key(),
    };
    let node = || TestNode {
        roles: Roles::ALL,
        weight: 10,
        zone: Some("az-2".into()),
    };

    let assert_invalid = |err: ClientError, expected_desc: &str, label: &str| {
        let ClientError::Server(env) = err else {
            panic!("{label}: expected Server error, got {err:?}");
        };
        assert_eq!(env.error.code, 400, "{label}: {env:?}");
        assert_eq!(
            env.error.err_code, ERR_CODE_INVALID_REQUEST,
            "{label}: {env:?}"
        );
        assert_eq!(env.error.reason, "invalid_request", "{label}: {env:?}");
        assert!(!env.error.retryable, "{label}: {env:?}");
        assert_eq!(env.error.description, expected_desc, "{label}");
    };

    // --- Part A: 1-voter cluster (node 1 votes; nodes 2, 3, 4 do not) ---
    let b1 = RegistryBackend::new(mk_bootstrap(), Vec::new(), vec![node(), node(), node()]);
    let (s1, h1) = Server::bind(
        "127.0.0.1:0".parse().expect("addr"),
        Arc::clone(&b1),
        ServerConfig::default(),
    )
    .await
    .expect("bind 1-voter");
    let addr1 = h1.local_addr();
    let t1 = tokio::spawn(async move {
        let _ = s1.run().await;
    });
    let c1 = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr1}")],
        seed: admin_seed.clone(),
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("connect 1-voter");

    for dry_run in [true, false] {
        for expect in [None, Some(0)] {
            let err = c1
                .promote_nodes(&NodePromoteRequest {
                    nodes: vec![2],
                    expect,
                    dry_run,
                })
                .await
                .expect_err("1 voter promote 1 must fail");
            assert_invalid(
                err,
                "this cluster has 1 voter: promote exactly two nodes at once (1 was named)",
                &format!("1v promote [2] dry_run={dry_run} expect={expect:?}"),
            );

            let err = c1
                .promote_nodes(&NodePromoteRequest {
                    nodes: vec![2, 3, 4],
                    expect,
                    dry_run,
                })
                .await
                .expect_err("1 voter promote 3 must fail");
            assert_invalid(
                err,
                "this cluster has 1 voter: promote exactly two nodes at once (3 were named)",
                &format!("1v promote [2,3,4] dry_run={dry_run} expect={expect:?}"),
            );

            let err = c1
                .promote_nodes(&NodePromoteRequest {
                    nodes: vec![1, 2],
                    expect,
                    dry_run,
                })
                .await
                .expect_err("1 voter promote existing voter must fail");
            assert_invalid(
                err,
                "node 1 already votes",
                &format!("1v promote [1,2] dry_run={dry_run} expect={expect:?}"),
            );

            let err = c1
                .demote_node(&NodeDemoteRequest {
                    node: 2,
                    expect,
                    dry_run,
                })
                .await
                .expect_err("1 voter demote non-voter must fail");
            assert_invalid(
                err,
                "node 2 does not vote",
                &format!("1v demote 2 dry_run={dry_run} expect={expect:?}"),
            );

            let err = c1
                .demote_node(&NodeDemoteRequest {
                    node: 1,
                    expect,
                    dry_run,
                })
                .await
                .expect_err("1 voter demote only voter must fail");
            assert_invalid(
                err,
                "node 1 is the only voter and cannot be demoted",
                &format!("1v demote 1 dry_run={dry_run} expect={expect:?}"),
            );
        }
    }

    c1.close().await;
    h1.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), t1).await;

    // --- Part B: 3-voter cluster (nodes 1, 2, 3 vote; nodes 4, 5 do not) ---
    let b3 = RegistryBackend::new(mk_bootstrap(), vec![node(), node()], vec![node(), node()]);
    let (s3, h3) = Server::bind(
        "127.0.0.1:0".parse().expect("addr"),
        Arc::clone(&b3),
        ServerConfig::default(),
    )
    .await
    .expect("bind 3-voter");
    let addr3 = h3.local_addr();
    let t3 = tokio::spawn(async move {
        let _ = s3.run().await;
    });
    let c3 = Client::connect(ClientConfig {
        servers: vec![format!("ws://{addr3}")],
        seed: admin_seed,
        ca_pem: None,
        request_timeout: Duration::from_secs(3),
        verbose: false,
        dialer: None,
    })
    .await
    .expect("connect 3-voter");

    for dry_run in [true, false] {
        for expect in [None, Some(0)] {
            let err = c3
                .promote_nodes(&NodePromoteRequest {
                    nodes: vec![4, 5],
                    expect,
                    dry_run,
                })
                .await
                .expect_err("3 voters promote 2 must fail");
            assert_invalid(
                err,
                "this cluster has 3 voters: promote exactly one node at a time (2 were named)",
                &format!("3v promote [4,5] dry_run={dry_run} expect={expect:?}"),
            );

            let err = c3
                .promote_nodes(&NodePromoteRequest {
                    nodes: vec![2],
                    expect,
                    dry_run,
                })
                .await
                .expect_err("3 voters promote existing voter must fail");
            assert_invalid(
                err,
                "node 2 already votes",
                &format!("3v promote [2] dry_run={dry_run} expect={expect:?}"),
            );

            let err = c3
                .demote_node(&NodeDemoteRequest {
                    node: 4,
                    expect,
                    dry_run,
                })
                .await
                .expect_err("3 voters demote non-voter must fail");
            assert_invalid(
                err,
                "node 4 does not vote",
                &format!("3v demote 4 dry_run={dry_run} expect={expect:?}"),
            );
        }
    }

    // --- Part C: if the view moved on after Invalid, the bare text stays ---
    let mut moved_view = (*b3.registry().await.expect("view")).clone();
    Arc::make_mut(&mut moved_view.cluster).elected = Slot(99);
    let moved_view = Arc::new(moved_view);

    for dry_run in [true, false] {
        b3.set_view_after_invalid(Some(Arc::clone(&moved_view)));
        let err = c3
            .promote_nodes(&NodePromoteRequest {
                nodes: vec![4, 5],
                expect: Some(0),
                dry_run,
            })
            .await
            .expect_err("moved-on view must still fail");
        assert_invalid(
            err,
            "registry rejected command as invalid",
            &format!("moved promote dry_run={dry_run}"),
        );

        b3.set_view_after_invalid(Some(Arc::clone(&moved_view)));
        let err = c3
            .demote_node(&NodeDemoteRequest {
                node: 4,
                expect: Some(0),
                dry_run,
            })
            .await
            .expect_err("moved-on view demote must still fail");
        assert_invalid(
            err,
            "registry rejected command as invalid",
            &format!("moved demote dry_run={dry_run}"),
        );
    }

    c3.close().await;
    h3.shutdown();
    let _ = tokio::time::timeout(Duration::from_secs(2), t3).await;
}
