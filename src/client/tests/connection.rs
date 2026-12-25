//! Handshake, pre-init security, loopback connection, privilege key, and terminal packet tests.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::core::command::parse_command;
use crate::client::transport::PacketType;

use super::super::*;
use super::harness::{
    build_s2c_encrypted_datagram, build_s2c_init1_step3_datagram, decrypt_c2s_command_datagram,
    drain_until_client_silent,
};

#[tokio::test]
async fn banned_error_is_kept_as_disconnect_cause() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_disconnected(Arc::new(move |ev| {
        if let Event::Disconnected(d) = ev {
            let _ = tx.send(d);
        }
    }));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connected;
        inner.handle_error(
            &HashMap::from([
                ("id".to_string(), "3329".to_string()),
                (
                    "msg".to_string(),
                    "connection failed, you are banned".to_string(),
                ),
            ]),
            &sender,
        );
        assert_eq!(inner.status, ClientStatus::Disconnected);
    }
    let ev = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("disconnected timeout")
        .unwrap();
    match ev.error {
        Some(Error::ServerError { id, .. }) => assert_eq!(id, "3329"),
        other => panic!("expected ServerError cause, got {other:?}"),
    }
}

#[tokio::test]
async fn pre_init_commands_drop_forged_notifications_and_initserver_before_crypto_init() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.on_text_message(Arc::new(move |ev| {
        if let Event::TextMessage(m) = ev {
            let _ = tx.send(m.message);
        }
    }));
    let sender = client.handler.lock().unwrap().create_packet_sender();

    let (waker_id, connect_rx) = {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        assert!(!inner.crypt.crypto_init_complete);
        inner.handle_command_str(
            "notifytextmessage targetmode=2 msg=forged invokerid=5 invokername=Evil invokeruid=u=",
            &sender,
        );
        inner.handle_command_str("initserver aclid=7 acn=bot", &sender);
        inner.handle_command_str("channel_name=Forged", &sender);
        assert_eq!(inner.status, ClientStatus::Connecting);
        assert_eq!(inner.clid, 0);
        inner.register_connected_waker()
    };
    let _ = waker_id;

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(rx.try_recv().is_err());

    // `error` IS allowed pre-init and fails the connecting attempt immediately.
    {
        let mut inner = client.inner.lock().unwrap();
        inner.handle_command_str(
            "error id=3329 msg=connection\\sfailed,\\syou\\sare\\sbanned",
            &sender,
        );
        assert_eq!(inner.status, ClientStatus::Disconnected);
    }
    match connect_rx.await.unwrap() {
        Err(Error::ServerError { id, .. }) => assert_eq!(id, "3329"),
        other => panic!("expected ServerError 3329, got {other:?}"),
    }
}

#[tokio::test]
async fn connect_rejects_invalid_address_without_mutating_state_or_emitting_disconnected() {
    for bad in [
        "",
        "   ",
        "127.0.0.1:0",
        "127.0.0.1:70000",
        "[::1]:99999",
        "bad host:9987",
        "127.0.0.1:abc",
    ] {
        let mut client = Client::new(
            crate::client::crypto::generate_identity(0),
            bad.to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        );
        let disconnected = Arc::new(AtomicBool::new(false));
        let d = Arc::clone(&disconnected);
        client.on_disconnected(Arc::new(move |_| {
            d.store(true, Ordering::SeqCst);
        }));

        let err = client
            .connect()
            .await
            .expect_err("invalid address must fail");
        assert!(
            matches!(err, Error::InvalidAddress(_)),
            "expected InvalidAddress for {bad:?}, got {err:?}"
        );
        assert_eq!(client.status(), ClientStatus::Disconnected);
        assert_eq!(client.session(), 0);
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!disconnected.load(Ordering::SeqCst));
    }
}

#[tokio::test]
async fn connect_rejects_on_puzzle_too_hard_handshake_error_and_server_error_over_loopback_udp() {
    // 1. PuzzleTooHard when init1 step 3 level exceeds MAX_RSA_CHALLENGE_LEVEL.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let server_task = tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let (_, peer) = server.recv_from(&mut buf).await.unwrap();
            let step3 = build_s2c_init1_step3_datagram(crate::client::crypto::MAX_RSA_CHALLENGE_LEVEL + 1);
            let _ = server.send_to(&step3, peer).await;
        });

        let mut client = Client::new(
            crate::client::crypto::generate_identity(0),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        );
        let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
            .await
            .expect("connect timed out");
        server_task.await.unwrap();
        assert!(matches!(res, Err(Error::PuzzleTooHard(_))));
        assert_eq!(client.status(), ClientStatus::Disconnected);
        assert_eq!(client.session(), 0);
    }

    // 2. Malformed clientinitiv omega -> HandshakeError.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let server_task = tokio::spawn(async move {
            let mut server_crypt = Crypt::new(crate::client::crypto::generate_identity(0));
            let mut buf = [0u8; 2048];
            let (_, peer) = server.recv_from(&mut buf).await.unwrap();
            let step3 = build_s2c_init1_step3_datagram(1);
            server.send_to(&step3, peer).await.unwrap();
            // Receive step 4
            let _ = server.recv_from(&mut buf).await.unwrap();
            // Reply with bad clientinitiv (dummy-encrypted S2C Command)
            let bad_iv = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Command,
                0,
                0,
                b"clientinitiv alpha=AAAAAAAAAAAAAA== beta=AAAAAAAAAAAAAA== omega=not-valid!!!",
                true,
            );
            server.send_to(&bad_iv, peer).await.unwrap();
            drain_until_client_silent(&server, &mut buf).await;
        });

        let mut client = Client::new(
            crate::client::crypto::generate_identity(0),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        );
        let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
            .await
            .expect("connect timed out");
        server_task.await.unwrap();
        assert!(
            matches!(res, Err(Error::Handshake(_))),
            "expected Handshake error, got {res:?}"
        );
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }

    // 3. Server error during handshake (e.g., invalid server password) -> ServerError.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let server_task = tokio::spawn(async move {
            let mut server_crypt = Crypt::new(crate::client::crypto::generate_identity(0));
            let mut buf = [0u8; 2048];
            let (_, peer) = server.recv_from(&mut buf).await.unwrap();
            let step3 = build_s2c_init1_step3_datagram(1);
            server.send_to(&step3, peer).await.unwrap();
            let _ = server.recv_from(&mut buf).await.unwrap();
            let err_pkt = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Command,
                0,
                0,
                b"error id=1028 msg=invalid\\sserver\\spassword",
                true,
            );
            server.send_to(&err_pkt, peer).await.unwrap();
            drain_until_client_silent(&server, &mut buf).await;
        });

        let mut client = Client::new(
            crate::client::crypto::generate_identity(0),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        );
        let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
            .await
            .expect("connect timed out");
        server_task.await.unwrap();
        match res {
            Err(Error::ServerError { id, .. }) => assert_eq!(id, "1028"),
            other => panic!("expected ServerError 1028, got {other:?}"),
        }
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }

    // 4. Malformed initserver missing aclid -> HandshakeError.
    {
        use base64::Engine;

        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let server_task = tokio::spawn(async move {
            let server_id = crate::client::crypto::generate_identity(0);
            let server_omega = server_id.public_key_base64().to_string();
            let mut server_crypt = Crypt::new(server_id);
            let mut buf = [0u8; 2048];

            let (_, peer) = server.recv_from(&mut buf).await.unwrap();
            let step3 = build_s2c_init1_step3_datagram(1);
            server.send_to(&step3, peer).await.unwrap();

            let (n, _) = loop {
                let (n, p) = server.recv_from(&mut buf).await.unwrap();
                if n > 13 + 301 && buf[13 + 4] == 0x04 {
                    break (n, p);
                }
            };
            let cmd_str = std::str::from_utf8(&buf[13 + 301..n]).unwrap();
            let parsed = crate::core::command::parse_command(cmd_str).unwrap();
            let alpha_b64 = parsed.params["alpha"].clone();
            let client_omega_b64 = parsed.params["omega"].clone();
            let alpha_bytes = base64::engine::general_purpose::STANDARD
                .decode(&alpha_b64)
                .unwrap();
            let beta_b64 = base64::engine::general_purpose::STANDARD.encode([0x24u8; 10]);

            let iv_cmd =
                format!("clientinitiv alpha={alpha_b64} beta={beta_b64} omega={server_omega}");
            let iv_pkt = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Command,
                0,
                0,
                iv_cmd.as_bytes(),
                true,
            );
            server.send_to(&iv_pkt, peer).await.unwrap();

            server_crypt.alpha_tmp = alpha_bytes;
            server_crypt
                .init_crypto(&alpha_b64, &beta_b64, &client_omega_b64)
                .unwrap();

            // Wait for encrypted C2S clientinit
            loop {
                let (n, _) = server.recv_from(&mut buf).await.unwrap();
                if n >= 13 && (buf[12] & 0x0f) == PacketType::Command as u8 {
                    break;
                }
            }
            let bad_initserver = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Command,
                1,
                0,
                b"initserver virtualserver_version=6.0.0 acn=bot",
                false,
            );
            server.send_to(&bad_initserver, peer).await.unwrap();
            drain_until_client_silent(&server, &mut buf).await;
        });

        let mut client = Client::new(
            crate::client::crypto::generate_identity(0),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        );
        let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
            .await
            .expect("connect timed out");
        server_task.await.unwrap();
        assert!(matches!(res, Err(Error::Handshake(_))));
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }
}

#[tokio::test]
async fn connect_completes_ts6_handshake_parses_capabilities_sha256_uid_and_sends_no_auto_clientupdate()
 {
    use base64::Engine;

    let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap().to_string();
    let (client_init_tx, client_init_rx) = oneshot::channel::<String>();
    let (extra_cmd_tx, mut extra_cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();

    let server_task = tokio::spawn(async move {
        let server_id = crate::client::crypto::generate_identity(0);
        let server_omega = server_id.public_key_base64().to_string();
        let mut server_crypt = Crypt::new(server_id);
        let mut buf = [0u8; 2048];

        // Receive Init1 step 0 and reply with step 3 (level=1).
        let (_, peer) = server.recv_from(&mut buf).await.unwrap();
        let step3 = build_s2c_init1_step3_datagram(1);
        server.send_to(&step3, peer).await.unwrap();

        // Receive Init1 step 4 carrying clientinitiv alpha=... omega=...
        let (n, _) = loop {
            let (n, p) = server.recv_from(&mut buf).await.unwrap();
            if n > 13 + 301 && buf[13 + 4] == 0x04 {
                break (n, p);
            }
        };
        let cmd_str = std::str::from_utf8(&buf[13 + 301..n]).unwrap();
        let parsed = crate::core::command::parse_command(cmd_str).unwrap();
        let alpha_b64 = parsed.params["alpha"].clone();
        let client_omega_b64 = parsed.params["omega"].clone();
        let alpha_bytes = base64::engine::general_purpose::STANDARD
            .decode(&alpha_b64)
            .unwrap();
        let beta_bytes = [0x42u8; 10];
        let beta_b64 = base64::engine::general_purpose::STANDARD.encode(beta_bytes);

        // Send dummy-encrypted S2C clientinitiv (pid=0).
        let iv_cmd = format!("clientinitiv alpha={alpha_b64} beta={beta_b64} omega={server_omega}");
        let iv_pkt = build_s2c_encrypted_datagram(
            &mut server_crypt,
            PacketType::Command,
            0,
            0,
            iv_cmd.as_bytes(),
            true,
        );
        server.send_to(&iv_pkt, peer).await.unwrap();

        // Complete ECDH on server side to establish identical session keys.
        server_crypt.alpha_tmp = alpha_bytes;
        server_crypt
            .init_crypto(&alpha_b64, &beta_b64, &client_omega_b64)
            .unwrap();

        // Wait for encrypted C2S clientinit (reassembling fragmented packets if needed).
        let mut client_init_cmd = String::new();
        let mut ack_seq: u16 = 0;
        let mut in_fragment = false;
        loop {
            let (n, _) = server.recv_from(&mut buf).await.unwrap();
            if n < 13 {
                continue;
            }
            let ptype = buf[12] & 0x0f;
            if ptype != PacketType::Command as u8 {
                continue;
            }
            let is_fragmented = (buf[12] & crate::client::transport::PacketFlags::Fragmented) != 0;
            let (pid, chunk) = decrypt_c2s_command_datagram(&mut server_crypt, &buf[..n]);
            let ack_pkt = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Ack,
                ack_seq,
                0,
                &pid.to_be_bytes(),
                false,
            );
            ack_seq = ack_seq.wrapping_add(1);
            server.send_to(&ack_pkt, peer).await.unwrap();
            client_init_cmd.push_str(&chunk);
            if !is_fragmented && !in_fragment {
                break;
            } else if is_fragmented && !in_fragment {
                in_fragment = true;
            } else if is_fragmented && in_fragment {
                break;
            }
        }
        let _ = client_init_tx.send(client_init_cmd);

        // Send TS6 initserver (pid=1).
        let initserver = "initserver virtualserver_version=6.0.0-beta3\\s[Build:\\s1750000000] \
            virtualserver_unique_identifier=serverUidTs6= virtualserver_id=1 \
            virtualserver_welcomemessage=Welcome\\sTS6 \
            virtualserver_hostmessage=Notice \
            virtualserver_hostmessage_mode=2 \
            virtualserver_capability_extensions=STREAM_P2P,extra \
            aclid=7 acn=bot";
        let init_pkt = build_s2c_encrypted_datagram(
            &mut server_crypt,
            PacketType::Command,
            1,
            0,
            initserver.as_bytes(),
            false,
        );
        server.send_to(&init_pkt, peer).await.unwrap();

        // Observe any further C2S Command packets for 150ms to verify no auto clientupdate.
        let deadline = tokio::time::Instant::now() + Duration::from_millis(150);
        while let Ok(Ok((n, _))) =
            tokio::time::timeout_at(deadline, server.recv_from(&mut buf)).await
        {
            if n >= 13 && (buf[12] & 0x0f) == PacketType::Command as u8 {
                let (_, cmd) = decrypt_c2s_command_datagram(&mut server_crypt, &buf[..n]);
                let _ = extra_cmd_tx.send(cmd);
            }
        }
    });

    let identity = crate::client::crypto::generate_identity(0);
    let expected_sha1_uid = identity.uid(crate::client::crypto::UidAlgorithm::Sha1);
    let expected_sha256_uid = identity.uid(crate::client::crypto::UidAlgorithm::Sha256);
    assert_ne!(expected_sha1_uid, expected_sha256_uid);

    let mut client = Client::new(
        identity,
        addr,
        "bot".to_string(),
        ClientOptions {
            server_password: Some("secret".to_string()),
            default_channel_password: Some("chanpass".to_string()),
            ..ClientOptions::default()
        },
    );
    // Before connect: unknown capabilities and SHA-1 fallback UID.
    assert_eq!(
        client.server_capabilities().family,
        crate::client::capabilities::ServerFamily::Unknown
    );
    assert_eq!(client.uid(), expected_sha1_uid);

    // Ensure Client::connect() future is Send (can be spawned on multi-threaded runtime).
    fn assert_send<F: Future + Send>(f: F) -> F {
        f
    }
    tokio::time::timeout(Duration::from_secs(3), assert_send(client.connect()))
        .await
        .expect("connect timed out")
        .expect("TS6 handshake should succeed");

    // wait_connected returns immediately once connect() has resolved.
    client.wait_connected(None).await.unwrap();
    assert_eq!(client.status(), ClientStatus::Connected);
    assert_eq!(client.client_id(), 7);
    assert_eq!(client.session(), 1);

    let caps = client.server_capabilities();
    assert_eq!(caps.family, crate::client::capabilities::ServerFamily::Ts6);
    assert_eq!(caps.major, 6);
    assert_eq!(caps.uid_algorithm, crate::client::crypto::UidAlgorithm::Sha256);
    assert_eq!(caps.server_id, 1);
    assert_eq!(caps.server_uid, "serverUidTs6=");
    assert_eq!(caps.welcome_message, "Welcome TS6");
    assert_eq!(caps.host_message, "Notice");
    assert_eq!(caps.host_message_mode, 2);
    assert!(caps.has_extension(crate::client::capabilities::STREAM_P2P_EXTENSION));
    assert!(caps.supports_stream_p2p());
    assert_eq!(client.uid(), expected_sha256_uid);

    let sent_init = client_init_rx.await.unwrap();
    let parsed_init = crate::core::command::parse_command(&sent_init).unwrap();
    assert_eq!(parsed_init.name, "clientinit");
    assert_eq!(
        parsed_init
            .params
            .get("client_server_password")
            .map(String::as_str),
        Some(crate::core::helpers::hash_password("secret").as_str())
    );
    assert_eq!(
        parsed_init
            .params
            .get("client_default_channel_password")
            .map(String::as_str),
        Some(crate::core::helpers::hash_password("chanpass").as_str())
    );

    server_task.await.unwrap();
    assert_eq!(
        extra_cmd_rx.try_recv().ok(),
        None,
        "client must not auto-send clientupdate after initserver"
    );

    client.disconnect().await.unwrap();
}

#[tokio::test]
async fn client_options_custom_version_platform_meta_data_and_one_time_privilege_key() {
    let custom_sign = "A".repeat(86) + "==";
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "TS Bot".to_string(),
        ClientOptions {
            privilege_key: Some("abc DEF+/=".to_string()),
            meta_data: Some("{\"role\":\"bot\"}".to_string()),
            version: Some("3.6.3 [Build: 1701166057]".to_string()),
            platform: Some("Linux".to_string()),
            version_sign: Some(custom_sign.clone()),
            ..ClientOptions::default()
        },
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();

    // The first clientinit carries the full connection parameters and the one-shot privilege key, and does not clear privilege_key before initserver.
    let first_cmd = {
        let mut inner = client.inner.lock().unwrap();
        let cmd = crate::client::handshake::build_client_init_command(&inner);
        crate::client::handshake::send_client_init(&mut inner, &sender);
        assert_eq!(inner.client_init_options.privilege_key, "abc DEF+/=");
        cmd
    };
    let parsed_first = parse_command(&first_cmd).expect("valid first clientinit");
    assert_eq!(parsed_first.name, "clientinit");
    assert_eq!(
        parsed_first
            .params
            .get("client_default_token")
            .map(String::as_str),
        Some("abc DEF+/=")
    );
    assert_eq!(
        parsed_first
            .params
            .get("client_meta_data")
            .map(String::as_str),
        Some("{\"role\":\"bot\"}")
    );
    assert_eq!(
        parsed_first
            .params
            .get("client_version")
            .map(String::as_str),
        Some("3.6.3 [Build: 1701166057]")
    );
    assert_eq!(
        parsed_first
            .params
            .get("client_platform")
            .map(String::as_str),
        Some("Linux")
    );
    assert_eq!(
        parsed_first
            .params
            .get("client_version_sign")
            .map(String::as_str),
        Some(custom_sign.as_str())
    );

    // After initserver succeeds the privilege key is consumed and cleared; later reconnects carry no privilege key but keep meta_data / version / platform.
    {
        let mut inner = client.inner.lock().unwrap();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines("initserver aclid=7", &sender);
        assert_eq!(inner.status, ClientStatus::Connected);
        assert!(inner.client_init_options.privilege_key.is_empty());
    }
    let second_cmd = {
        let inner = client.inner.lock().unwrap();
        assert!(inner.client_init_options.privilege_key.is_empty());
        crate::client::handshake::build_client_init_command(&inner)
    };
    let parsed_second = parse_command(&second_cmd).expect("valid second clientinit");
    assert_eq!(
        parsed_second
            .params
            .get("client_default_token")
            .map(String::as_str),
        Some("")
    );
    assert_eq!(
        parsed_second
            .params
            .get("client_meta_data")
            .map(String::as_str),
        Some("{\"role\":\"bot\"}")
    );
    assert_eq!(
        parsed_second
            .params
            .get("client_version")
            .map(String::as_str),
        Some("3.6.3 [Build: 1701166057]")
    );
    assert_eq!(
        parsed_second
            .params
            .get("client_platform")
            .map(String::as_str),
        Some("Linux")
    );

    // Default options fall back to the built-in Windows version, an empty token, and empty meta_data.
    let default_client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions::default(),
    );
    let default_cmd =
        crate::client::handshake::build_client_init_command(&default_client.inner.lock().unwrap());
    let parsed_default = parse_command(&default_cmd).expect("valid default clientinit");
    assert_eq!(
        parsed_default
            .params
            .get("client_platform")
            .map(String::as_str),
        Some("Windows")
    );
    assert_eq!(
        parsed_default
            .params
            .get("client_version")
            .map(String::as_str),
        Some("3.?.? [Build: 5680278000]")
    );
    assert_eq!(
        parsed_default
            .params
            .get("client_default_token")
            .map(String::as_str),
        Some("")
    );
    assert_eq!(
        parsed_default
            .params
            .get("client_meta_data")
            .map(String::as_str),
        Some("")
    );
}

#[tokio::test]
async fn privilege_key_survives_pre_initserver_failure_and_timeout_until_initserver_succeeds() {
    use base64::Engine;

    async fn accept_handshake_to_client_init(
        server: &tokio::net::UdpSocket,
        previous_peer: Option<std::net::SocketAddr>,
    ) -> (std::net::SocketAddr, Crypt, String, u16) {
        let server_id = crate::client::crypto::generate_identity(0);
        let server_omega = server_id.public_key_base64().to_string();
        let mut server_crypt = Crypt::new(server_id);
        let mut buf = [0u8; 2048];

        let peer = loop {
            let (n, peer) = server.recv_from(&mut buf).await.unwrap();
            if previous_peer == Some(peer) {
                continue;
            }
            if n >= 18 && (buf[12] & 0x0f) == PacketType::Init1 as u8 && buf[17] == 0x00 {
                break peer;
            }
        };
        let step3 = build_s2c_init1_step3_datagram(1);
        server.send_to(&step3, peer).await.unwrap();

        let n = loop {
            let (n, p) = server.recv_from(&mut buf).await.unwrap();
            if p == peer
                && n > 13 + 301
                && (buf[12] & 0x0f) == PacketType::Init1 as u8
                && buf[17] == 0x04
            {
                break n;
            }
        };
        let cmd_str = std::str::from_utf8(&buf[13 + 301..n]).unwrap();
        let parsed = crate::core::command::parse_command(cmd_str).unwrap();
        let alpha_b64 = parsed.params["alpha"].clone();
        let client_omega_b64 = parsed.params["omega"].clone();
        let alpha_bytes = base64::engine::general_purpose::STANDARD
            .decode(&alpha_b64)
            .unwrap();
        let beta_b64 = base64::engine::general_purpose::STANDARD.encode([0x42u8; 10]);

        let iv_cmd = format!("clientinitiv alpha={alpha_b64} beta={beta_b64} omega={server_omega}");
        let iv_pkt = build_s2c_encrypted_datagram(
            &mut server_crypt,
            PacketType::Command,
            0,
            0,
            iv_cmd.as_bytes(),
            true,
        );
        server.send_to(&iv_pkt, peer).await.unwrap();

        server_crypt.alpha_tmp = alpha_bytes;
        server_crypt
            .init_crypto(&alpha_b64, &beta_b64, &client_omega_b64)
            .unwrap();

        let mut client_init_cmd = String::new();
        let mut ack_seq: u16 = 0;
        let mut in_fragment = false;
        loop {
            let (n, p) = server.recv_from(&mut buf).await.unwrap();
            if p != peer || n < 13 || (buf[12] & 0x0f) != PacketType::Command as u8 {
                continue;
            }
            let is_fragmented = (buf[12] & crate::client::transport::PacketFlags::Fragmented) != 0;
            let (pid, chunk) = decrypt_c2s_command_datagram(&mut server_crypt, &buf[..n]);
            let ack_pkt = build_s2c_encrypted_datagram(
                &mut server_crypt,
                PacketType::Ack,
                ack_seq,
                0,
                &pid.to_be_bytes(),
                false,
            );
            ack_seq = ack_seq.wrapping_add(1);
            server.send_to(&ack_pkt, peer).await.unwrap();
            client_init_cmd.push_str(&chunk);
            if !is_fragmented && !in_fragment {
                break;
            } else if is_fragmented && !in_fragment {
                in_fragment = true;
            } else if is_fragmented && in_fragment {
                break;
            }
        }
        (peer, server_crypt, client_init_cmd, 1)
    }

    let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap().to_string();
    let (attempt3_ready_tx, attempt3_ready_rx) = oneshot::channel::<()>();
    let (init_cmds_tx, init_cmds_rx) = oneshot::channel::<Vec<String>>();
    let (test_done_tx, test_done_rx) = oneshot::channel::<()>();

    let server_task = tokio::spawn(async move {
        let mut seen_init_cmds = Vec::new();

        // 1. Pre-initserver server error: clientinit #1 must carry privilege_key.
        let (peer1, mut crypt1, init1, seq1) = accept_handshake_to_client_init(&server, None).await;
        seen_init_cmds.push(init1);
        let err_pkt = build_s2c_encrypted_datagram(
            &mut crypt1,
            PacketType::Command,
            seq1,
            0,
            b"error id=1028 msg=invalid\\sserver\\spassword",
            false,
        );
        server.send_to(&err_pkt, peer1).await.unwrap();

        // 2. Pre-initserver timeout: clientinit #2 still carries privilege_key; withhold initserver.
        let (peer2, _crypt2, init2, _seq2) =
            accept_handshake_to_client_init(&server, Some(peer1)).await;
        seen_init_cmds.push(init2);

        // 3. Successful handshake: clientinit #3 still carries privilege_key; send initserver.
        let (peer3, mut crypt3, init3, seq3) =
            accept_handshake_to_client_init(&server, Some(peer2)).await;
        seen_init_cmds.push(init3);
        let init_pkt3 = build_s2c_encrypted_datagram(
            &mut crypt3,
            PacketType::Command,
            seq3,
            0,
            b"initserver aclid=7 virtualserver_version=3.13.7",
            false,
        );
        server.send_to(&init_pkt3, peer3).await.unwrap();

        // Wait until client finishes connect() and verifies Connected, then trigger server-stop reconnect.
        let _ = attempt3_ready_rx.await;
        let stop_pkt = build_s2c_encrypted_datagram(
            &mut crypt3,
            PacketType::Command,
            seq3 + 1,
            0,
            b"notifyclientleftview clid=7 cfid=0 ctid=0 reasonid=11 reasonmsg=stop",
            false,
        );
        server.send_to(&stop_pkt, peer3).await.unwrap();

        // 4. Automatic reconnect after initserver succeeded: clientinit #4 must have empty token.
        let (peer4, mut crypt4, init4, seq4) =
            accept_handshake_to_client_init(&server, Some(peer3)).await;
        seen_init_cmds.push(init4);
        let init_pkt4 = build_s2c_encrypted_datagram(
            &mut crypt4,
            PacketType::Command,
            seq4,
            0,
            b"initserver aclid=8 virtualserver_version=3.13.7",
            false,
        );
        server.send_to(&init_pkt4, peer4).await.unwrap();

        let _ = init_cmds_tx.send(seen_init_cmds);
        // Keep the server UDP socket bound until client verifies Connected and disconnects.
        let _ = test_done_rx.await;
    });

    let mut client = Client::new(
        crate::client::crypto::generate_identity(0),
        addr,
        "Bot".to_string(),
        ClientOptions {
            privilege_key: Some("tok-123+/=".to_string()),
            meta_data: Some("persist-meta".to_string()),
            reconnect: Some(ReconnectOptions {
                initial_delay_ms: 15,
                max_delay_ms: 15,
                factor: 1.0,
                jitter: 0.0,
                max_attempts: 2,
            backoff: None,
                should_retry: None,
            }),
            ..ClientOptions::default()
        },
    );

    // 1. First connect() fails before initserver -> privilege_key retained.
    let err1 = tokio::time::timeout(Duration::from_secs(3), client.connect())
        .await
        .expect("attempt 1 timed out")
        .expect_err("attempt 1 must fail with ServerError 1028");
    assert!(matches!(err1, Error::ServerError { ref id, .. } if id == "1028"));
    assert_eq!(
        client
            .inner
            .lock()
            .unwrap()
            .client_init_options
            .privilege_key,
        "tok-123+/="
    );

    // 2. Second connect attempt times out before initserver -> privilege_key still retained.
    let err2 = tokio::time::timeout(
        Duration::from_secs(3),
        client
            .connect_context()
            .connect_once(false, 1, Some(Duration::from_millis(120)), None, None),
    )
    .await
    .expect("attempt 2 outer timeout")
    .expect_err("attempt 2 must fail with ConnectionTimeout");
    assert!(matches!(err2, Error::ConnectionTimeout));
    assert_eq!(
        client
            .inner
            .lock()
            .unwrap()
            .client_init_options
            .privilege_key,
        "tok-123+/="
    );

    // 3. Third connect() receives initserver -> succeeds and consumes privilege_key.
    tokio::time::timeout(Duration::from_secs(3), client.connect())
        .await
        .expect("attempt 3 timed out")
        .expect("attempt 3 must succeed");
    assert_eq!(client.status(), ClientStatus::Connected);
    assert!(
        client
            .inner
            .lock()
            .unwrap()
            .client_init_options
            .privilege_key
            .is_empty()
    );

    // 4. Trigger drop -> automatic reconnect must send empty client_default_token.
    let _ = attempt3_ready_tx.send(());
    let seen = tokio::time::timeout(Duration::from_secs(3), init_cmds_rx)
        .await
        .expect("reconnect handshake timed out")
        .unwrap();

    for _ in 0..100 {
        if client.status() == ClientStatus::Connected && client.session() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(client.status(), ClientStatus::Connected);
    assert_eq!(client.session(), 2);

    assert_eq!(seen.len(), 4);
    for idx in 0..3 {
        let parsed = parse_command(&seen[idx]).expect("valid clientinit");
        assert_eq!(
            parsed
                .params
                .get("client_default_token")
                .map(String::as_str),
            Some("tok-123+/="),
            "attempt {} must still carry privilege_key",
            idx + 1
        );
    }
    let parsed4 = parse_command(&seen[3]).expect("valid reconnect clientinit");
    assert_eq!(
        parsed4
            .params
            .get("client_default_token")
            .map(String::as_str),
        Some("")
    );
    assert_eq!(
        parsed4.params.get("client_meta_data").map(String::as_str),
        Some("persist-meta")
    );

    client.disconnect().await.unwrap();
    let _ = test_done_tx.send(());
    server_task.await.unwrap();
}

#[tokio::test]
async fn inbound_loop_prioritizes_terminal_packet_over_close_signal() {
    // Repeat across many iterations: both packet_rx and close_rx are pre-loaded before polling;
    // `biased;` must deterministically process the terminal packet ahead of close_rx.
    for _ in 0..30 {
        let client = Client::new(
            crate::client::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions::default(),
        );
        let sender = client.handler.lock().unwrap().create_packet_sender();
        let (packet_tx, packet_rx) = mpsc::unbounded_channel();
        let (close_tx, close_rx) = mpsc::unbounded_channel();
        let connect_rx = {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connecting;
            inner.crypt.crypto_init_complete = true;
            inner.packet_rx = packet_rx;
            inner.close_rx = close_rx;
            inner.register_connected_waker().1
        };

        packet_tx
            .send(Packet {
                type_flagged: PacketType::Command as u8,
                id: 0,
                client_id: 0,
                generation_id: 0,
                data: b"error id=1028 msg=invalid\\sserver\\spassword".to_vec(),
                received_at: std::time::Instant::now(),
            })
            .unwrap();
        close_tx
            .send(Some(Error::Teamspeak(
                "socket recv error: econnrefused".into(),
            )))
            .unwrap();

        let handle = Client::spawn_inbound_loop_parts(
            Arc::clone(&client.inner),
            Arc::clone(&client.final_event_handler),
            sender,
        );
        handle.await.unwrap();

        assert!(matches!(
            connect_rx.await.unwrap(),
            Err(Error::ServerError { ref id, .. }) if id == "1028"
        ));
    }

    // Also verify Connected state: a terminal kick in packet_rx beats close_rx and delivers RemovedError + Kicked.
    for _ in 0..30 {
        let client = Client::new(
            crate::client::crypto::generate_identity(0),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions::default(),
        );
        let (kicked_tx, mut kicked_rx) = mpsc::unbounded_channel();
        let (disc_tx, mut disc_rx) = mpsc::unbounded_channel();
        client.on_kicked(Arc::new(move |ev| {
            if let Event::Kicked(k) = ev {
                let _ = kicked_tx.send(k);
            }
        }));
        client.on_disconnected(Arc::new(move |ev| {
            if let Event::Disconnected(d) = ev {
                let _ = disc_tx.send(d.error);
            }
        }));

        let sender = client.handler.lock().unwrap().create_packet_sender();
        let (packet_tx, packet_rx) = mpsc::unbounded_channel();
        let (close_tx, close_rx) = mpsc::unbounded_channel();
        {
            let mut inner = client.inner.lock().unwrap();
            inner.status = ClientStatus::Connected;
            inner.crypt.crypto_init_complete = true;
            inner.clid = 7;
            inner.packet_rx = packet_rx;
            inner.close_rx = close_rx;
        }

        packet_tx
            .send(Packet {
                type_flagged: PacketType::Command as u8,
                id: 1,
                client_id: 0,
                generation_id: 0,
                data: b"notifyclientleftview clid=7 cfid=1 ctid=0 reasonid=5 reasonmsg=kicked invokerid=2 invokername=Admin invokeruid=adm=".to_vec(),
                received_at: std::time::Instant::now(),
            })
            .unwrap();
        close_tx
            .send(Some(Error::Teamspeak(
                "socket recv error: econnreset".into(),
            )))
            .unwrap();

        let handle = Client::spawn_inbound_loop_parts(
            Arc::clone(&client.inner),
            Arc::clone(&client.final_event_handler),
            sender,
        );
        handle.await.unwrap();

        let kicked = tokio::time::timeout(Duration::from_secs(1), kicked_rx.recv())
            .await
            .expect("kicked event timeout")
            .unwrap();
        assert_eq!(kicked.reason_id, 5);
        let disc_err = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
            .await
            .expect("disconnected event timeout")
            .unwrap();
        assert!(matches!(
            disc_err,
            Some(Error::Removed(ref r)) if r.reason_id == 5 && r.reason_msg == "kicked"
        ));
    }
}

#[tokio::test]
async fn disconnect_sends_reasonid_8_bypasses_throttle_and_exits_early_on_leftview() {
    let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();

    let milestones = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let disc_ack = Arc::new(Mutex::new(None::<bool>));
    let mut trace = crate::client::trace::ClientTrace::default();
    {
        let m = Arc::clone(&milestones);
        trace.resolve_start = Some(Arc::new(move |_| m.lock().unwrap().push("resolve_start")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.resolve_done = Some(Arc::new(move |_| m.lock().unwrap().push("resolve_done")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.connect_start = Some(Arc::new(move |_| m.lock().unwrap().push("connect_start")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.connect_done = Some(Arc::new(move |_| m.lock().unwrap().push("connect_done")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.session_start = Some(Arc::new(move |_| m.lock().unwrap().push("session_start")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.welcome_done = Some(Arc::new(move |_| m.lock().unwrap().push("welcome_done")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.disconnect_start = Some(Arc::new(move |_| {
            m.lock().unwrap().push("disconnect_start")
        }));
    }
    {
        let m = Arc::clone(&milestones);
        let ack = Arc::clone(&disc_ack);
        trace.disconnect_done = Some(Arc::new(move |info| {
            m.lock().unwrap().push("disconnect_done");
            *ack.lock().unwrap() = Some(info.acknowledged);
        }));
    }
    {
        let m = Arc::clone(&milestones);
        trace.session_end = Some(Arc::new(move |_| m.lock().unwrap().push("session_end")));
    }

    let mut client = Client::new(
        crate::client::crypto::generate_identity(0),
        server_addr.to_string(),
        "bot".to_string(),
        ClientOptions {
            trace: Some(trace),
            ..ClientOptions::default()
        },
    );

    // Before connecting, commands fail fast with NotConnected and round_trip is None.
    assert!(matches!(
        client.exec_command("whoami", 1000).await,
        Err(Error::NotConnected)
    ));
    assert!(matches!(
        client.send_command_no_wait("whoami").await,
        Err(Error::NotConnected)
    ));
    assert!(client.round_trip().is_none());

    let inner = Arc::clone(&client.inner);
    let handler = Arc::clone(&client.handler);
    let (res, (peer, mut server_crypt)) = tokio::join!(client.connect(), async {
        let peer = super::harness::recv_init1_from_new_peer(&server, None).await;
        let crypt = super::harness::complete_loopback_handshake(
            &inner,
            &handler,
            &server,
            peer,
            " virtualserver_name=TraceSrv\nchannellist cid=1 pid=0 channel_name=Lobby\nchannellistfinished",
        )
        .await;
        (peer, crypt)
    });
    res.expect("connect must succeed");

    // ServerView holds virtual server properties and retains them across Stale.
    let view = client.view();
    view.when_ready(None).await.unwrap();
    assert_eq!(view.server().name, "TraceSrv");

    // Hold throttle for 5s — disconnect() must bypass throttle and complete early on notifyclientleftview.
    client.throttle.lock().await.hold(Duration::from_secs(5));

    let started = std::time::Instant::now();
    let (disc_res, sent_goodbye) = tokio::join!(
        client.disconnect_with_options(DisconnectOptions {
            reason_message: Some("Leaving now".to_string()),
            signal: None,
        }),
        async {
            let mut buf = [0u8; 2048];
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                let (n, from) = tokio::time::timeout_at(deadline, server.recv_from(&mut buf))
                    .await
                    .expect("expected clientdisconnect packet")
                    .unwrap();
                if from != peer {
                    continue;
                }
                let ptype = buf[12] & 0x0f;
                if ptype != PacketType::Command as u8 {
                    continue;
                }
                let (_, cmd) = decrypt_c2s_command_datagram(&mut server_crypt, &buf[..n]);
                if cmd.starts_with("clientdisconnect ") {
                    let left = build_s2c_encrypted_datagram(
                        &mut server_crypt,
                        PacketType::Command,
                        1,
                        0,
                        b"notifyclientleftview clid=7 reasonid=8 reasonmsg=Leaving\\snow",
                        false,
                    );
                    server.send_to(&left, peer).await.unwrap();
                    return cmd;
                }
            }
        }
    );
    disc_res.unwrap();
    let elapsed = started.elapsed();
    assert!(
        elapsed < Duration::from_millis(600),
        "disconnect should resolve immediately upon own notifyclientleftview, took {elapsed:?}"
    );
    assert!(sent_goodbye.contains("reasonid=8"));
    assert!(sent_goodbye.contains("reasonmsg=Leaving\\snow"));

    // View is now Stale and still preserves view.server()!
    assert_eq!(view.status(), ViewStatus::Stale);
    assert_eq!(view.server().name, "TraceSrv");
    assert_eq!(*disc_ack.lock().unwrap(), Some(true));
    assert_eq!(
        *milestones.lock().unwrap(),
        vec![
            "resolve_start",
            "resolve_done",
            "connect_start",
            "connect_done",
            "session_start",
            "welcome_done",
            "disconnect_start",
            "disconnect_done",
            "session_end",
        ]
    );
}

#[tokio::test]
async fn trace_hooks_read_client_getters_without_deadlock_and_session_start_precedes_connect_return()
{
    let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();

    let observed = Arc::new(Mutex::new(Vec::<String>::new()));
    let inner_slot: Arc<Mutex<Option<Arc<Mutex<ClientInner>>>>> = Arc::new(Mutex::new(None));

    let mut trace = crate::client::trace::ClientTrace::default();
    {
        let obs = Arc::clone(&observed);
        let slot = Arc::clone(&inner_slot);
        trace.connect_done = Some(Arc::new(move |_| {
            let status = slot
                .lock()
                .unwrap()
                .as_ref()
                .map(|inner| inner.lock().unwrap().status);
            obs.lock().unwrap().push(format!("connect_done:{status:?}"));
        }));
    }
    {
        let obs = Arc::clone(&observed);
        let slot = Arc::clone(&inner_slot);
        trace.handshake_done = Some(Arc::new(move |_| {
            let status = slot
                .lock()
                .unwrap()
                .as_ref()
                .map(|inner| inner.lock().unwrap().status);
            obs.lock()
                .unwrap()
                .push(format!("handshake_done:{status:?}"));
        }));
    }
    {
        let obs = Arc::clone(&observed);
        let slot = Arc::clone(&inner_slot);
        trace.session_start = Some(Arc::new(move |info| {
            let guard = slot.lock().unwrap();
            let inner = guard.as_ref().expect("client inner set").lock().unwrap();
            assert_eq!(inner.status, ClientStatus::Connected);
            assert_eq!(inner.clid, info.client_id);
            let _caps = &inner.capabilities;
            obs.lock()
                .unwrap()
                .push(format!("session_start:clid={}", inner.clid));
        }));
    }

    let mut client = Client::new(
        crate::client::crypto::generate_identity(0),
        server_addr.to_string(),
        "bot".to_string(),
        ClientOptions {
            trace: Some(trace),
            ..ClientOptions::default()
        },
    );
    *inner_slot.lock().unwrap() = Some(Arc::clone(&client.inner));

    let inner = Arc::clone(&client.inner);
    let handler = Arc::clone(&client.handler);
    let (res, _crypt) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(3), client.connect()),
        async {
            let peer = super::harness::recv_init1_from_new_peer(&server, None).await;
            super::harness::complete_loopback_handshake(
                &inner,
                &handler,
                &server,
                peer,
                "\nchannellistfinished",
            )
            .await
        }
    );
    res.expect("connect must not deadlock").expect("connect ok");

    // `session_start` must have already completed before `connect()` resolved.
    let snapshot = observed.lock().unwrap().clone();
    assert_eq!(
        snapshot,
        vec![
            "connect_done:Some(Connecting)".to_string(),
            "session_start:clid=7".to_string(),
        ]
    );

    client.disconnect().await.unwrap();
}
