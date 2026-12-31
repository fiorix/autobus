//! In-process WireGuard [`StreamDialer`] backed by [`chan_wireguard::Tunnel`].

use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};

use autobus_nats::{AsyncStream, DialFuture, StreamDialer};

/// Custom [`StreamDialer`] that tunnels outgoing TCP connections through an
/// in-process [`chan_wireguard::Tunnel`].
#[derive(Clone)]
pub struct WireguardDialer {
    tunnel: chan_wireguard::Tunnel,
    config_path: Option<PathBuf>,
}

impl fmt::Debug for WireguardDialer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WireguardDialer")
            .field("config_path", &self.config_path)
            .finish_non_exhaustive()
    }
}

impl WireguardDialer {
    /// Loads a `wg-quick` configuration file (`0600`) and starts an
    /// in-process WireGuard tunnel driver on the current Tokio runtime.
    pub fn from_file(path: &Path) -> Result<Self, String> {
        let wg_cfg = chan_wireguard::config::read_file(path)
            .map_err(|err| format!("invalid --wireguard config: {err}"))?;
        let tunnel = chan_wireguard::Tunnel::start(wg_cfg).map_err(|err| {
            format!(
                "failed to start WireGuard tunnel from {}: {err}",
                path.display()
            )
        })?;
        Ok(Self {
            tunnel,
            config_path: Some(path.to_path_buf()),
        })
    }

    /// Wraps an already-running [`chan_wireguard::Tunnel`].
    #[cfg(test)]
    pub fn from_tunnel(tunnel: chan_wireguard::Tunnel) -> Self {
        Self {
            tunnel,
            config_path: None,
        }
    }
}

impl StreamDialer for WireguardDialer {
    fn connect<'a>(&'a self, host: &'a str, port: u16) -> DialFuture<'a> {
        Box::pin(async move {
            let clean_host = host
                .strip_prefix('[')
                .and_then(|s| s.strip_suffix(']'))
                .unwrap_or(host);

            if let Ok(ip) = clean_host.parse::<IpAddr>() {
                let stream = self.tunnel.connect(SocketAddr::new(ip, port)).await?;
                return Ok(Box::new(stream) as Box<dyn AsyncStream>);
            }

            let addrs: Vec<SocketAddr> =
                tokio::net::lookup_host((clean_host, port)).await?.collect();
            if addrs.is_empty() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::AddrNotAvailable,
                    format!("DNS lookup for {clean_host}:{port} returned no addresses"),
                ));
            }

            let mut last_err = None;
            for addr in addrs {
                match self.tunnel.connect(addr).await {
                    Ok(stream) => return Ok(Box::new(stream) as Box<dyn AsyncStream>),
                    Err(err) => last_err = Some(err),
                }
            }

            Err(last_err.unwrap_or_else(|| {
                std::io::Error::new(
                    std::io::ErrorKind::AddrNotAvailable,
                    format!("failed to connect to {clean_host}:{port} over WireGuard"),
                )
            }))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::net::SocketAddr;
    use std::path::Path;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use autobus_core::id::GenerationId;
    use autobus_core::queue::QueueName;
    use autobus_nats::{
        Client, ClientConfig, ClientOp, ClientParser, ClientPublish, EdgeLimits, NKeySeed,
        PublishInfoResponse, PublishReply, StreamDialer, UserPublicKey, WireServerInfo,
        generate_nonce,
    };
    use bytes::Bytes;
    use chan_wireguard::config::{Cidr, Config, Endpoint, Peer, generate_keypair, write_file};
    use chan_wireguard::{HandshakeState, Tunnel};
    use futures_util::{SinkExt, StreamExt};
    use tempfile::TempDir;
    use tokio::net::UdpSocket;
    use tokio_tungstenite::tungstenite::Message as WsMessage;

    use super::WireguardDialer;

    #[test]
    fn rejects_missing_and_invalid_wg_quick_files() {
        let missing = Path::new("/nonexistent/autobus/wg0.conf");
        let missing_err = WireguardDialer::from_file(missing)
            .expect_err("missing wg-quick config must be rejected");
        assert!(
            missing_err.contains("invalid --wireguard config"),
            "unexpected error: {missing_err}"
        );

        let dir = TempDir::new().expect("tempdir");
        let invalid_path = dir.path().join("invalid-wg.conf");
        std::fs::write(&invalid_path, "[Interface]\nNotAValidKey = secret-value\n")
            .expect("write invalid wg config");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&invalid_path, std::fs::Permissions::from_mode(0o600))
                .expect("chmod 600");
        }
        let err = WireguardDialer::from_file(&invalid_path)
            .expect_err("invalid wg-quick config must fail");
        assert!(
            !err.contains("secret-value"),
            "error message must never leak config values: {err}"
        );

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let wide_path = dir.path().join("wide-wg.conf");
            std::fs::write(&wide_path, "[Interface]\n").expect("write wide wg config");
            std::fs::set_permissions(&wide_path, std::fs::Permissions::from_mode(0o644))
                .expect("chmod 644");
            let wide_err = WireguardDialer::from_file(&wide_path)
                .expect_err("group/world-readable wg-quick config must be rejected");
            assert!(
                wide_err.contains("chmod 600"),
                "expected permission guidance, got: {wide_err}"
            );
        }
    }

    /// Serves a minimal NATS-over-WebSocket Autobus edge over an accepted
    /// `chan_wireguard::Stream`: sends `INFO` with a nonce, verifies the
    /// client's NKey signature on `CONNECT`, answers `PING` with `PONG`, and
    /// replies to `PUB`/`HPUB` while recording published payloads.
    async fn serve_mock_nats_over_wg(
        stream: chan_wireguard::Stream,
        cluster: &'static str,
        recorded: Arc<Mutex<Vec<(String, Bytes)>>>,
    ) {
        let ws = tokio_tungstenite::accept_async(stream)
            .await
            .expect("accept WebSocket over WireGuard stream");
        let (mut ws_tx, mut ws_rx) = ws.split();

        let nonce = generate_nonce().expect("generate nonce");
        let info = WireServerInfo {
            server_id: "wg-test-node".to_string(),
            server_name: "wg-test-node".to_string(),
            version: "0.3.0".to_string(),
            proto: 1,
            max_payload: 1024 * 1024,
            headers: true,
            auth_required: true,
            nonce: Some(nonce.clone()),
            connect_urls: Vec::new(),
            cluster: Some(cluster.to_string()),
        };
        let info_line = format!(
            "INFO {}\r\n",
            serde_json::to_string(&info).expect("serialize INFO")
        );
        ws_tx
            .send(WsMessage::Binary(Bytes::from(info_line)))
            .await
            .expect("send INFO");

        let generation = GenerationId([0x77; 16]);
        let mut parser = ClientParser::new(EdgeLimits::default().max_control_line, 1024 * 1024);
        let mut authed = false;
        let mut next_offset: u64 = 1;

        while let Some(Ok(frame)) = ws_rx.next().await {
            match frame {
                WsMessage::Binary(data) => {
                    parser.feed(&data);
                    while let Some(op) = parser.next_op().expect("parse client NATS op") {
                        match op {
                            ClientOp::Connect(conn) => {
                                let nkey = conn.nkey.as_deref().expect("client nkey");
                                let sig = conn.sig.as_deref().expect("client sig");
                                let pubkey = UserPublicKey::parse(nkey).expect("valid user nkey");
                                pubkey
                                    .verify_nonce(&nonce, sig)
                                    .expect("valid NKey nonce signature");
                                authed = true;
                            }
                            ClientOp::Ping => {
                                assert!(authed, "client must authenticate before PING");
                                ws_tx
                                    .send(WsMessage::Binary(Bytes::from_static(b"PONG\r\n")))
                                    .await
                                    .expect("send PONG");
                            }
                            ClientOp::Pong | ClientOp::Sub { .. } | ClientOp::Unsub { .. } => {}
                            ClientOp::Pub {
                                subject,
                                reply,
                                payload,
                            }
                            | ClientOp::Hpub {
                                subject,
                                reply,
                                payload,
                                ..
                            } => {
                                assert!(authed, "client must authenticate before publish");
                                let Some(reply_to) = reply else {
                                    continue;
                                };
                                let reply_json = if subject.starts_with("$AB.API.PUB.INFO.") {
                                    serde_json::to_vec(&PublishInfoResponse {
                                        generation: generation.to_string(),
                                        shard: 0,
                                        epoch: Some(1),
                                        dedup_window_ms: 60_000,
                                        ready: true,
                                        id_ready: true,
                                        max_payload: 1024 * 1024,
                                        admission_budget_ms: 5_000,
                                    })
                                    .expect("serialize pub info")
                                } else {
                                    recorded
                                        .lock()
                                        .expect("recorded lock")
                                        .push((subject.clone(), payload));
                                    let offset = next_offset;
                                    next_offset += 1;
                                    let reply_body = PublishReply {
                                        stream: format!("shard-0-{generation}"),
                                        seq: (1u64 << 40) | offset,
                                        cursor: format!("{generation}:1:{offset}"),
                                        duplicate: false,
                                    };
                                    serde_json::to_vec(&reply_body)
                                        .expect("serialize publish reply")
                                };
                                let mut frame_bytes = Vec::new();
                                frame_bytes.extend_from_slice(
                                    format!("MSG {reply_to} 1 {}\r\n", reply_json.len()).as_bytes(),
                                );
                                frame_bytes.extend_from_slice(&reply_json);
                                frame_bytes.extend_from_slice(b"\r\n");
                                ws_tx
                                    .send(WsMessage::Binary(Bytes::from(frame_bytes)))
                                    .await
                                    .expect("send MSG reply");
                            }
                        }
                    }
                }
                WsMessage::Ping(p) => {
                    let _ = ws_tx.send(WsMessage::Pong(p)).await;
                }
                WsMessage::Close(_) => break,
                _ => {}
            }
        }
    }

    #[tokio::test]
    async fn encrypted_loopback_wireguard_tunnels_carry_autobus_nats_client_and_fail_closed() {
        let (a_priv, a_pub) = generate_keypair();
        let (b_priv, b_pub) = generate_keypair();

        let a_udp = UdpSocket::bind("127.0.0.1:0").await.expect("bind A udp");
        let b_udp = UdpSocket::bind("127.0.0.1:0").await.expect("bind B udp");
        let a_udp_addr = a_udp.local_addr().expect("A udp addr");
        let b_udp_addr = b_udp.local_addr().expect("B udp addr");

        let cfg_a = Config {
            private_key: a_priv,
            addresses: vec![Cidr::parse("10.7.0.1/32").expect("cidr")],
            mtu: None,
            peer: Peer {
                public_key: b_pub,
                preshared_key: None,
                endpoint: Endpoint {
                    host: b_udp_addr.ip().to_string(),
                    port: b_udp_addr.port(),
                },
                allowed_ips: vec![Cidr::parse("10.7.0.2/32").expect("cidr")],
                persistent_keepalive: None,
            },
        };
        let cfg_b = Config {
            private_key: b_priv,
            addresses: vec![Cidr::parse("10.7.0.2/32").expect("cidr")],
            mtu: None,
            peer: Peer {
                public_key: a_pub,
                preshared_key: None,
                endpoint: Endpoint {
                    host: a_udp_addr.ip().to_string(),
                    port: a_udp_addr.port(),
                },
                allowed_ips: vec![Cidr::parse("10.7.0.1/32").expect("cidr")],
                persistent_keepalive: None,
            },
        };

        let tunnel_a = Tunnel::start_on(cfg_a, a_udp, b_udp_addr).expect("start tunnel A");
        let tunnel_b = Tunnel::start_on(cfg_b, b_udp, a_udp_addr).expect("start tunnel B");

        let mut listener = tunnel_b.listen(7422).expect("listen on peer B");
        let recorded: Arc<Mutex<Vec<(String, Bytes)>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded_srv = Arc::clone(&recorded);
        let server_task = tokio::spawn(async move {
            let stream = listener.accept().await.expect("accept WG TCP stream");
            serve_mock_nats_over_wg(stream, "wg-loopback", recorded_srv).await;
        });

        let dialer = Arc::new(WireguardDialer::from_tunnel(tunnel_a.clone()));
        let debug_str = format!("{dialer:?}");
        assert!(debug_str.contains("WireguardDialer"));
        assert!(!debug_str.contains("PrivateKey"));

        // Fail-closed AllowedIPs enforcement: dialing outside 10.7.0.2/32 fails immediately.
        let denied_err = dialer
            .connect("10.7.0.99", 7422)
            .await
            .err()
            .expect("destination outside AllowedIPs must fail closed");
        assert_eq!(denied_err.kind(), std::io::ErrorKind::NetworkUnreachable);

        // Real autobus_nats::Client connects over the encrypted WireGuard tunnel.
        let seed = NKeySeed::generate_user();
        let client_cfg = ClientConfig {
            servers: vec!["ws://10.7.0.2:7422".to_string()],
            seed,
            ca_pem: None,
            request_timeout: Duration::from_secs(5),
            verbose: false,
            dialer: None,
        }
        .with_dialer(Arc::clone(&dialer) as Arc<dyn StreamDialer>);

        let client = Client::connect(client_cfg)
            .await
            .expect("connect autobus_nats::Client over WireGuard");
        assert_eq!(client.cluster_id(), Some("wg-loopback"));

        let queue = QueueName::new("orders.wg").expect("valid queue");
        let reply = client
            .publish(&ClientPublish {
                queue,
                msg_id: Some("wg-msg-1".to_string()),
                expected_generation: None,
                min_dedup_ms: None,
                headers: Vec::new(),
                payload: Bytes::from_static(b"hello over encrypted wireguard"),
            })
            .await
            .expect("publish over WireGuard");
        assert!(!reply.duplicate);
        assert!(!reply.cursor.is_empty());

        let status_a = tunnel_a.status();
        assert!(
            matches!(status_a.handshake, HandshakeState::Live(_)),
            "expected live WireGuard handshake, got {:?}",
            status_a.handshake
        );
        assert!(status_a.tx_bytes > 0, "expected encrypted tx_bytes > 0");
        assert!(status_a.rx_bytes > 0, "expected encrypted rx_bytes > 0");

        {
            let got = recorded.lock().expect("recorded lock");
            assert_eq!(got.len(), 1);
            assert_eq!(got[0].0, "orders.wg");
            assert_eq!(
                got[0].1,
                Bytes::from_static(b"hello over encrypted wireguard")
            );
        }

        client.close().await;
        let _ = tokio::time::timeout(Duration::from_secs(3), server_task).await;
    }

    #[tokio::test]
    async fn from_file_connects_client_over_wg_quick_config() {
        let (a_priv, a_pub) = generate_keypair();
        let (b_priv, b_pub) = generate_keypair();

        let b_udp = UdpSocket::bind("127.0.0.1:0").await.expect("bind B udp");
        let b_udp_addr = b_udp.local_addr().expect("B udp addr");
        let placeholder_a: SocketAddr = "127.0.0.1:1".parse().expect("placeholder addr");

        let cfg_a = Config {
            private_key: a_priv,
            addresses: vec![Cidr::parse("10.7.0.1/32").expect("cidr")],
            mtu: None,
            peer: Peer {
                public_key: b_pub,
                preshared_key: None,
                endpoint: Endpoint {
                    host: b_udp_addr.ip().to_string(),
                    port: b_udp_addr.port(),
                },
                allowed_ips: vec![Cidr::parse("10.7.0.2/32").expect("cidr")],
                persistent_keepalive: None,
            },
        };
        let cfg_b = Config {
            private_key: b_priv,
            addresses: vec![Cidr::parse("10.7.0.2/32").expect("cidr")],
            mtu: None,
            peer: Peer {
                public_key: a_pub,
                preshared_key: None,
                endpoint: Endpoint {
                    host: placeholder_a.ip().to_string(),
                    port: placeholder_a.port(),
                },
                allowed_ips: vec![Cidr::parse("10.7.0.1/32").expect("cidr")],
                persistent_keepalive: None,
            },
        };

        let dir = TempDir::new().expect("tempdir");
        let wg_path = dir.path().join("wg0.conf");
        write_file(&wg_path, &cfg_a).expect("write wg-quick file");

        let tunnel_b = Tunnel::start_on(cfg_b, b_udp, placeholder_a).expect("start tunnel B");
        let mut listener = tunnel_b.listen(7422).expect("listen on peer B");
        let recorded: Arc<Mutex<Vec<(String, Bytes)>>> = Arc::new(Mutex::new(Vec::new()));
        let recorded_srv = Arc::clone(&recorded);
        let server_task = tokio::spawn(async move {
            let stream = listener.accept().await.expect("accept WG TCP stream");
            serve_mock_nats_over_wg(stream, "wg-file-cluster", recorded_srv).await;
        });

        let dialer = Arc::new(WireguardDialer::from_file(&wg_path).expect("from_file"));
        let debug_str = format!("{dialer:?}");
        assert!(
            debug_str.contains("wg0.conf"),
            "Debug should show config_path: {debug_str}"
        );
        assert!(
            !debug_str.contains("PrivateKey"),
            "Debug must never expose key material: {debug_str}"
        );

        let seed = NKeySeed::generate_user();
        let client_cfg = ClientConfig {
            servers: vec!["ws://10.7.0.2:7422".to_string()],
            seed,
            ca_pem: None,
            request_timeout: Duration::from_secs(5),
            verbose: false,
            dialer: None,
        }
        .with_dialer(dialer as Arc<dyn StreamDialer>);

        let client = Client::connect(client_cfg)
            .await
            .expect("connect over wg-quick file");
        assert_eq!(client.cluster_id(), Some("wg-file-cluster"));

        let queue = QueueName::new("orders.wgfile").expect("valid queue");
        let reply = client
            .publish(&ClientPublish {
                queue,
                msg_id: Some("wg-file-msg-1".to_string()),
                expected_generation: None,
                min_dedup_ms: None,
                headers: Vec::new(),
                payload: Bytes::from_static(b"via wg-quick file"),
            })
            .await
            .expect("publish via wg-quick file");
        assert!(!reply.duplicate);

        {
            let got = recorded.lock().expect("recorded lock");
            assert_eq!(got.len(), 1);
            assert_eq!(got[0].0, "orders.wgfile");
            assert_eq!(got[0].1, Bytes::from_static(b"via wg-quick file"));
        }

        client.close().await;
        let _ = tokio::time::timeout(Duration::from_secs(3), server_task).await;
    }
}
