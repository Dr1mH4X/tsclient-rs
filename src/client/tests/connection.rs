//! Handshake, pre-init security, loopback connection, privilege key, and terminal packet tests.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::client::transport::PacketType;
use crate::core::command::parse_command;
use crate::core::reconnect::PartialBackoffPolicy;

use super::super::*;
use super::harness::{
    build_s2c_encrypted_datagram, build_s2c_init1_step3_datagram, decrypt_c2s_command_datagram,
    drain_until_client_silent,
};

#[tokio::test]
async fn banned_error_is_kept_as_disconnect_cause() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _ = client.on(
        EventName::Disconnected,
        Arc::new(move |ev| {
            if let Event::Disconnected(d) = ev {
                let _ = tx.send(d);
            }
        }),
    );
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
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
        Some(Error::ServerError { code, .. }) => assert_eq!(code, 3329),
        other => panic!("expected ServerError cause, got {other:?}"),
    }
}

#[tokio::test]
async fn pre_init_commands_drop_forged_notifications_and_initserver_before_crypto_init() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let _ = client.on(
        EventName::TextMessage,
        Arc::new(move |ev| {
            if let Event::TextMessage(m) = ev {
                let _ = tx.send(m.message);
            }
        }),
    );
    let sender = client.handler.lock().create_packet_sender();

    let (waker_id, connect_rx) = {
        let mut inner = client.inner.lock();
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
        let mut inner = client.inner.lock();
        inner.handle_command_str(
            "error id=3329 msg=connection\\sfailed,\\syou\\sare\\sbanned",
            &sender,
        );
        assert_eq!(inner.status, ClientStatus::Disconnected);
    }
    match connect_rx.await.unwrap() {
        Err(Error::ServerError { code, .. }) => assert_eq!(code, 3329),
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
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            bad.to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let disconnected = Arc::new(AtomicBool::new(false));
        let d = Arc::clone(&disconnected);
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |_| {
                d.store(true, Ordering::SeqCst);
            }),
        );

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
            let step3 =
                build_s2c_init1_step3_datagram(crate::client::crypto::MAX_RSA_CHALLENGE_LEVEL + 1);
            let _ = server.send_to(&step3, peer).await;
        });

        let mut client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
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
            let mut server_crypt = Crypt::new(
                crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            );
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
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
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
            let mut server_crypt = Crypt::new(
                crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            );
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
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let res = tokio::time::timeout(Duration::from_secs(3), client.connect())
            .await
            .expect("connect timed out");
        server_task.await.unwrap();
        match res {
            Err(Error::ServerError { code, .. }) => assert_eq!(code, 1028),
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
            let server_id =
                crate::client::crypto::generate_identity_sync(0).expect("level 0 identity");
            let server_omega = server_id.public_key().to_string();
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
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            addr,
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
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
        let server_id = crate::client::crypto::generate_identity_sync(0).expect("level 0 identity");
        let server_omega = server_id.public_key().to_string();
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

    let identity = crate::client::crypto::generate_identity_sync(0).expect("level 0 identity");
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
    )
    .expect("valid client options");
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

    assert_eq!(client.status(), ClientStatus::Connected);
    assert_eq!(client.client_id(), 7);
    assert_eq!(client.session(), 1);

    let caps = client.server_capabilities();
    assert_eq!(caps.family, crate::client::capabilities::ServerFamily::Ts6);
    assert_eq!(caps.major, 6);
    assert_eq!(
        caps.uid_algorithm,
        crate::client::crypto::UidAlgorithm::Sha256
    );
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
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "TS Bot".to_string(),
        ClientOptions {
            privilege_key: Some("abc DEF+/=".to_string()),
            meta_data: Some("{\"role\":\"bot\"}".to_string()),
            client_version: Some(OwnedClientVersion {
                platform: "Linux".to_string(),
                version: "3.6.3 [Build: 1701166057]".to_string(),
                sign: custom_sign.clone(),
            }),
            ..ClientOptions::default()
        },
    )
    .expect("valid client options");
    let sender = client.handler.lock().create_packet_sender();

    // The first clientinit carries the full connection parameters and the one-shot privilege key, and does not clear privilege_key before initserver.
    let first_cmd = {
        let mut inner = client.inner.lock();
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
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines("initserver aclid=7", &sender);
        assert_eq!(inner.status, ClientStatus::Connected);
        assert!(inner.client_init_options.privilege_key.is_empty());
    }
    let second_cmd = {
        let inner = client.inner.lock();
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
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let default_cmd =
        crate::client::handshake::build_client_init_command(&default_client.inner.lock());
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
        let server_id = crate::client::crypto::generate_identity_sync(0).expect("level 0 identity");
        let server_omega = server_id.public_key().to_string();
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
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        addr,
        "Bot".to_string(),
        ClientOptions {
            privilege_key: Some("tok-123+/=".to_string()),
            meta_data: Some("persist-meta".to_string()),
            reconnect: Some(ReconnectOptions {
                backoff: Some(PartialBackoffPolicy {
                    initial_delay_ms: Some(15),
                    max_delay_ms: Some(15),
                    factor: Some(1.0),
                    jitter: Some(0.0),
                    max_attempts: Some(2),
                }),
                should_retry: None,
            }),
            ..ClientOptions::default()
        },
    )
    .expect("valid client options");

    // 1. First connect() fails before initserver -> privilege_key retained.
    let err1 = tokio::time::timeout(Duration::from_secs(3), client.connect())
        .await
        .expect("attempt 1 timed out")
        .expect_err("attempt 1 must fail with ServerError 1028");
    assert!(matches!(err1, Error::ServerError { code: 1028, .. }));
    assert_eq!(
        client.inner.lock().client_init_options.privilege_key,
        "tok-123+/="
    );

    // 2. Second connect attempt times out before initserver -> privilege_key still retained.
    let err2 = tokio::time::timeout(
        Duration::from_secs(3),
        client.connect_context().connect_once(
            false,
            1,
            Some(Duration::from_millis(120)),
            None,
            None,
        ),
    )
    .await
    .expect("attempt 2 outer timeout")
    .expect_err("attempt 2 must fail with ConnectionTimeout");
    assert!(matches!(err2, Error::ConnectionTimeout));
    assert_eq!(
        client.inner.lock().client_init_options.privilege_key,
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
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let sender = client.handler.lock().create_packet_sender();
        let (packet_tx, packet_rx) = mpsc::unbounded_channel();
        let (close_tx, close_rx) = mpsc::unbounded_channel();
        let connect_rx = {
            let mut inner = client.inner.lock();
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

        let handle = Client::spawn_inbound_loop_parts(Arc::clone(&client.inner), sender);
        handle.await.unwrap();

        assert!(matches!(
            connect_rx.await.unwrap(),
            Err(Error::ServerError { code: 1028, .. })
        ));
    }

    // Also verify Connected state: a terminal kick in packet_rx beats close_rx and delivers RemovedError + Kicked.
    for _ in 0..30 {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let (kicked_tx, mut kicked_rx) = mpsc::unbounded_channel();
        let (disc_tx, mut disc_rx) = mpsc::unbounded_channel();
        let _ = client.on(
            EventName::Kicked,
            Arc::new(move |ev| {
                if let Event::Kicked(k) = ev {
                    let _ = kicked_tx.send(k);
                }
            }),
        );
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |ev| {
                if let Event::Disconnected(d) = ev {
                    let _ = disc_tx.send(d.error);
                }
            }),
        );

        let sender = client.handler.lock().create_packet_sender();
        let (packet_tx, packet_rx) = mpsc::unbounded_channel();
        let (close_tx, close_rx) = mpsc::unbounded_channel();
        {
            let mut inner = client.inner.lock();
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

        let handle = Client::spawn_inbound_loop_parts(Arc::clone(&client.inner), sender);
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
async fn disconnect_sends_reasonid_8_and_exits_early_on_leftview() {
    let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let server_addr = server.local_addr().unwrap();

    let milestones = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let disc_ack = Arc::new(Mutex::new(None::<bool>));
    let mut trace = crate::client::trace::ClientTrace::default();
    {
        let m = Arc::clone(&milestones);
        trace.resolve_start = Some(Arc::new(move |_| m.lock().push("resolve_start")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.resolve_done = Some(Arc::new(move |_| m.lock().push("resolve_done")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.connect_start = Some(Arc::new(move |_| m.lock().push("connect_start")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.connect_done = Some(Arc::new(move |_| m.lock().push("connect_done")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.session_start = Some(Arc::new(move |_| m.lock().push("session_start")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.welcome_done = Some(Arc::new(move |_| m.lock().push("welcome_done")));
    }
    {
        let m = Arc::clone(&milestones);
        trace.disconnect_start = Some(Arc::new(move |_| m.lock().push("disconnect_start")));
    }
    {
        let m = Arc::clone(&milestones);
        let ack = Arc::clone(&disc_ack);
        trace.disconnect_done = Some(Arc::new(move |info| {
            m.lock().push("disconnect_done");
            *ack.lock() = Some(info.acknowledged);
        }));
    }
    {
        let m = Arc::clone(&milestones);
        trace.session_end = Some(Arc::new(move |_| m.lock().push("session_end")));
    }

    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        server_addr.to_string(),
        "bot".to_string(),
        ClientOptions {
            trace: Some(trace),
            ..ClientOptions::default()
        },
    )
    .expect("valid client options");

    // Before connecting, commands fail fast with NotConnected and round_trip is None.
    assert!(matches!(
        client
            .exec_with_options(
                "whoami",
                Some(crate::CommandOptions {
                    timeout_ms: Some(1000),
                    ..Default::default()
                }),
            )
            .await,
        Err(Error::NotConnected(_))
    ));
    assert!(matches!(
        client.exec_no_wait("whoami", None).await,
        Err(Error::NotConnected(_))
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
    assert_eq!(*disc_ack.lock(), Some(true));
    assert_eq!(
        *milestones.lock(),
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
            let status = slot.lock().as_ref().map(|inner| inner.lock().status);
            obs.lock().push(format!("connect_done:{status:?}"));
        }));
    }
    {
        let obs = Arc::clone(&observed);
        let slot = Arc::clone(&inner_slot);
        trace.handshake_done = Some(Arc::new(move |_| {
            let status = slot.lock().as_ref().map(|inner| inner.lock().status);
            obs.lock().push(format!("handshake_done:{status:?}"));
        }));
    }
    {
        let obs = Arc::clone(&observed);
        let slot = Arc::clone(&inner_slot);
        trace.session_start = Some(Arc::new(move |info| {
            let guard = slot.lock();
            let inner = guard.as_ref().expect("client inner set").lock();
            assert_eq!(inner.status, ClientStatus::Connected);
            assert_eq!(inner.clid, info.client_id);
            let _caps = &inner.capabilities;
            obs.lock()
                .push(format!("session_start:clid={}", inner.clid));
        }));
    }

    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        server_addr.to_string(),
        "bot".to_string(),
        ClientOptions {
            trace: Some(trace),
            ..ClientOptions::default()
        },
    )
    .expect("valid client options");
    *inner_slot.lock() = Some(Arc::clone(&client.inner));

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
    let snapshot = observed.lock().clone();
    assert_eq!(
        snapshot,
        vec![
            "connect_done:Some(Connecting)".to_string(),
            "session_start:clid=7".to_string(),
        ]
    );

    client.disconnect().await.unwrap();
}

struct RecordingLogger {
    debug_messages: Arc<Mutex<Vec<String>>>,
}

impl Logger for RecordingLogger {
    fn debug(&self, msg: &str, args: &[&dyn std::fmt::Display]) {
        let mut line = msg.to_string();
        for arg in args {
            line.push(' ');
            line.push_str(&arg.to_string());
        }
        self.debug_messages.lock().push(line);
    }
    fn info(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
    fn warn(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
    fn error(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
}

#[test]
fn new_validates_client_version_and_reconnect_policy_eagerly() {
    let voice_opts = VoiceOptions::default();
    assert_eq!(voice_opts, VoiceOptions {});

    // Invalid client_version fails synchronously in Client::new.
    let bad_version = OwnedClientVersion {
        platform: String::new(),
        version: "3.6.3".to_string(),
        sign: "A".repeat(86) + "==",
    };
    assert!(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions {
                client_version: Some(bad_version),
                ..ClientOptions::default()
            },
        )
        .is_err()
    );

    // Invalid reconnect backoff policy fails synchronously in Client::new.
    let bad_reconnect = ReconnectOptions {
        backoff: Some(PartialBackoffPolicy {
            initial_delay_ms: Some(0),
            ..PartialBackoffPolicy::default()
        }),
        should_retry: None,
    };
    assert!(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions {
                reconnect: Some(bad_reconnect),
                ..ClientOptions::default()
            },
        )
        .is_err()
    );

    // Valid client_version + valid reconnect succeed eagerly.
    let ok_client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions {
            client_version: Some(OwnedClientVersion::from(
                crate::versions::Windows_3_X_X_5680278000,
            )),
            reconnect: Some(ReconnectOptions::default()),
            ..ClientOptions::default()
        },
    )
    .expect("valid options must succeed");
    assert_eq!(ok_client.status(), ClientStatus::Disconnected);
}

#[test]
fn view_store_is_wired_to_client_options_logger() {
    let debug_messages = Arc::new(Mutex::new(Vec::<String>::new()));
    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions {
            logger: Arc::new(RecordingLogger {
                debug_messages: Arc::clone(&debug_messages),
            }),
            ..ClientOptions::default()
        },
    )
    .expect("valid client options");
    client.reset_for_connect();
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=7\n\
             channellist cid=1 pid=2 channel_order=0 channel_name=CycleA\n\
             channellist cid=2 pid=1 channel_order=0 channel_name=CycleB\n\
             channellistfinished",
            &sender,
        );
    }
    assert!(
        debug_messages
            .lock()
            .iter()
            .any(|msg| msg.contains("the channel list is not a tree")),
        "expected ViewStore inconsistency debug log via ClientOptions.logger, got {:?}",
        *debug_messages.lock()
    );
}

#[tokio::test]
async fn mark_connected_ignores_disconnected_and_already_settled_attempts() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let connected_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let cc = Arc::clone(&connected_count);
    let _ = client.on(
        EventName::Connected,
        Arc::new(move |_| {
            cc.fetch_add(1, Ordering::SeqCst);
        }),
    );

    // Disconnected -> Connected is forbidden.
    client.mark_connected();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(client.status(), ClientStatus::Disconnected);
    assert_eq!(client.session(), 0);
    assert_eq!(connected_count.load(Ordering::SeqCst), 0);

    // Connecting with attempt_settled=true is also ignored.
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.attempt_settled = true;
    }
    client.mark_connected();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(client.status(), ClientStatus::Connecting);
    assert_eq!(client.session(), 0);
    assert_eq!(connected_count.load(Ordering::SeqCst), 0);

    // Connecting with attempt_settled=false succeeds once; after disconnect it cannot re-enter Connected.
    client.enter_connecting_for_test();
    client.mark_connected();
    assert_eq!(client.status(), ClientStatus::Connected);
    assert_eq!(client.session(), 1);
    client.disconnect().await.expect("disconnect ok");
    assert_eq!(client.status(), ClientStatus::Disconnected);

    client.mark_connected();
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(client.status(), ClientStatus::Disconnected);
    assert_eq!(client.session(), 1);
    assert_eq!(connected_count.load(Ordering::SeqCst), 1);
}

#[test]
fn channellist_is_gated_on_connected_and_welcome_done_and_not_buffered_in_cmd_track() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.reset_for_connect();
    let sender = client.handler.lock().create_packet_sender();

    // 1. Before initserver (Connecting): channellist must NOT be collected into ViewStore.
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "channellist cid=99 pid=0 channel_order=0 channel_name=PreInit",
            &sender,
        );
    }

    // 2. After initserver (Connected, !welcome_done): channellist IS collected into ViewStore,
    //    and NEVER buffered into CommandTracker even if a command expects "channellist".
    let mut rx = {
        let mut inner = client.inner.lock();
        inner.handle_command_lines("initserver aclid=7", &sender);
        inner.cmd_track.signal_welcome_complete();
        let (rc, rx) = inner.cmd_track.register_with_spec(
            Some(crate::core::command::ResponseSpec::inline(&["channellist"])),
            None,
            None,
        );
        inner.handle_command_lines(
            "channellist cid=1 pid=0 channel_order=0 channel_name=Lobby",
            &sender,
        );
        inner.cmd_track.resolve(rc, None);
        inner.handle_command_lines("channellistfinished", &sender);
        rx
    };
    let result = rx.try_recv().expect("resolved command");
    assert!(
        result.data.is_empty(),
        "channellist must not be buffered into CommandTracker"
    );
    assert_eq!(
        client
            .view()
            .channels()
            .iter()
            .map(|c| c.id)
            .collect::<Vec<_>>(),
        vec![1],
        "only channellist rows received while Connected and !welcome_done belong in ViewStore"
    );

    // 3. After welcome_done: further channellist rows are neither collected nor buffered.
    let mut rx2 = {
        let mut inner = client.inner.lock();
        let (rc, rx) = inner.cmd_track.register_with_spec(
            Some(crate::core::command::ResponseSpec::inline(&["channellist"])),
            None,
            None,
        );
        inner.handle_command_lines(
            "channellist cid=2 pid=0 channel_order=1 channel_name=Late",
            &sender,
        );
        inner.cmd_track.resolve(rc, None);
        rx
    };
    assert!(rx2.try_recv().expect("resolved").data.is_empty());
    assert_eq!(
        client
            .view()
            .channels()
            .iter()
            .map(|c| c.id)
            .collect::<Vec<_>>(),
        vec![1]
    );
}

#[test]
fn channellistfinished_signals_welcome_complete_unconditionally() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.reset_for_connect();
    let sender = client.handler.lock().create_packet_sender();

    let mut rx = {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        // channellistfinished while Connecting must still unlock cmd_track buffering,
        // without finishing ViewStore.
        inner.handle_command_lines("channellistfinished", &sender);
        assert_eq!(inner.view.read().status(), ViewStatus::Loading);

        let (rc, rx) = inner.cmd_track.register();
        inner.handle_command_lines("k=v", &sender);
        inner.cmd_track.resolve(rc, None);
        rx
    };
    let res = rx.try_recv().expect("command resolved");
    assert_eq!(
        res.data,
        vec![HashMap::from([("k".to_string(), "v".to_string())])]
    );
}

#[tokio::test]
async fn mixed_pipe_lines_unknown_commands_and_non_utf8_packets_match_js() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let (poke_tx, mut poke_rx) = mpsc::unbounded_channel::<String>();
    let (msg_tx, mut msg_rx) = mpsc::unbounded_channel::<String>();
    let (notif_tx, mut notif_rx) = mpsc::unbounded_channel::<String>();
    let _ = client.on(
        EventName::Poked,
        Arc::new(move |ev| {
            if let Event::Poked(p) = ev {
                let _ = poke_tx.send(p.message);
            }
        }),
    );
    let _ = client.on(
        EventName::TextMessage,
        Arc::new(move |ev| {
            if let Event::TextMessage(m) = ev {
                let _ = msg_tx.send(m.message);
            }
        }),
    );
    let _ = client.on(
        EventName::Notification,
        Arc::new(move |ev| {
            if let Event::Notification(n) = ev {
                let _ = notif_tx.send(n.name);
            }
        }),
    );

    let sender = client.handler.lock().create_packet_sender();
    let (mut whoami_rx, mut group_rx, mut custom_rx) = {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();

        // 1. Mixed `|` line: nameless row + unknown named command + notification on one line.
        //    Nameless row answers the pending nameless command; `unknowncmd` does not leak into it.
        let (rc_whoami, whoami_rx) = inner.cmd_track.register();
        inner.handle_command_lines("cid=42|unknowncmd cid=42 foo=bar", &sender);
        inner.cmd_track.resolve(rc_whoami, None);

        // 2. Mixed `|` line combining a nameless row and a declared notification must still
        //    buffer the notification independently (no all-same-name guard).
        let (rc_group, group_rx) = inner.cmd_track.register_command("servergrouplist");
        inner.handle_command_lines(
            "cid=1|notifyservergrouplist cid=1 sgid=6 name=Admin",
            &sender,
        );
        inner.cmd_track.resolve(rc_group, None);

        // 3. Unknown named command buffers under its own name, answering only commands that declare it.
        let (rc_custom, custom_rx) = inner.cmd_track.register_with_spec(
            Some(crate::core::command::ResponseSpec::inline(&["unknowncmd"])),
            None,
            None,
        );
        inner.handle_command_lines("unknowncmd foo=bar", &sender);
        inner.cmd_track.resolve(rc_custom, None);

        // 4. Mixed `|` line with nameless row followed by poke notification delivers the event.
        inner.handle_command_lines("cid=1|notifyclientpoke cid=1 invokerid=2 msg=hi", &sender);

        // 5. Distinct unknown notifications emit separate catch-all Notification events.
        inner.handle_command_lines("notifyalpha a=1\nnotifybeta b=2", &sender);
        (whoami_rx, group_rx, custom_rx)
    };

    assert_eq!(
        whoami_rx.try_recv().expect("whoami").data,
        vec![HashMap::from([("cid".to_string(), "42".to_string())])]
    );
    let group_rows = group_rx.try_recv().expect("servergrouplist").data;
    assert!(
        group_rows
            .iter()
            .any(|row| row.get("sgid").map(String::as_str) == Some("6")),
        "expected notifyservergrouplist row on mixed `|` line, got {group_rows:?}"
    );
    assert_eq!(
        custom_rx.try_recv().expect("custom").data,
        vec![HashMap::from([("foo".to_string(), "bar".to_string())])]
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), poke_rx.recv())
            .await
            .expect("poke timeout")
            .expect("poke event"),
        "hi"
    );
    let mut seen_notifs = Vec::new();
    for _ in 0..4 {
        seen_notifs.push(
            tokio::time::timeout(Duration::from_secs(1), notif_rx.recv())
                .await
                .expect("notification timeout")
                .expect("notification event"),
        );
    }
    assert_eq!(
        seen_notifs,
        vec![
            "notifyservergrouplist",
            "notifyclientpoke",
            "notifyalpha",
            "notifybeta",
        ]
    );

    // 4. Non-UTF-8 Command and CommandLow packets decode lossily instead of being dropped.
    for ptype in [PacketType::Command, PacketType::CommandLow] {
        client.process_packet_for_test(
            &sender,
            Packet {
                type_flagged: ptype as u8,
                id: 1,
                client_id: 0,
                generation_id: 0,
                data: b"notifytextmessage targetmode=2 msg=hi\xff\xfethere invokerid=2 invokername=Peer invokeruid=u=".to_vec(),
                received_at: std::time::Instant::now(),
            },
        );
        let received = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
            .await
            .expect("lossy UTF-8 message must not be dropped")
            .expect("message event");
        assert_eq!(received, "hi\u{FFFD}\u{FFFD}there");
    }
}

#[tokio::test]
async fn handle_connection_closed_resets_cmd_track_with_not_connected_in_connected_and_connecting()
{
    // Case A: Connected state.
    {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let (disc_tx, mut disc_rx) = mpsc::unbounded_channel::<Option<Error>>();
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |ev| {
                if let Event::Disconnected(d) = ev {
                    let _ = disc_tx.send(d.error);
                }
            }),
        );
        let mut cmd_rx = {
            let mut inner = client.inner.lock();
            inner.status = ClientStatus::Connected;
            let (_, rx) = inner.cmd_track.register();
            inner.handle_connection_closed(Some(Error::ConnectionTimeout));
            assert!(inner.session_down.is_aborted());
            rx
        };
        assert!(matches!(
            cmd_rx.try_recv().expect("cmd_track reset").err,
            Some(Error::NotConnected(_))
        ));
        let disc_err = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
            .await
            .expect("disc timeout")
            .expect("disc event");
        assert!(matches!(disc_err, Some(Error::ConnectionTimeout)));
    }

    // Case B: Connecting state.
    {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let (disc_tx, mut disc_rx) = mpsc::unbounded_channel::<Option<Error>>();
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |ev| {
                if let Event::Disconnected(d) = ev {
                    let _ = disc_tx.send(d.error);
                }
            }),
        );
        let (mut cmd_rx, mut connect_rx) = {
            let mut inner = client.inner.lock();
            inner.status = ClientStatus::Connecting;
            let (_, cmd_rx) = inner.cmd_track.register();
            let (_, connect_rx) = inner.register_connected_waker();
            inner.handle_connection_closed(Some(Error::ConnectionTimeout));
            assert!(inner.session_down.is_aborted());
            (cmd_rx, connect_rx)
        };
        assert!(matches!(
            cmd_rx.try_recv().expect("cmd_track reset").err,
            Some(Error::NotConnected(_))
        ));
        assert!(matches!(
            connect_rx.try_recv().expect("connect waker rejected"),
            Err(Error::ConnectionTimeout)
        ));
        let disc_err = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
            .await
            .expect("disc timeout")
            .expect("disc event");
        assert!(matches!(disc_err, Some(Error::ConnectionTimeout)));
    }
}

#[tokio::test]
async fn receive_error_fails_connecting_attempt_and_drops_malformed_packet_when_connected() {
    let debug_messages = Arc::new(Mutex::new(Vec::<String>::new()));

    // 1. Connecting: non-handshake error wraps into HandshakeError and fails the attempt.
    {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let sender = client.handler.lock().create_packet_sender();
        let (recv_err_tx, recv_err_rx) = mpsc::unbounded_channel();
        let connect_rx = {
            let mut inner = client.inner.lock();
            inner.status = ClientStatus::Connecting;
            inner.receive_error_rx = recv_err_rx;
            inner.register_connected_waker().1
        };
        let handle = Client::spawn_inbound_loop_parts(Arc::clone(&client.inner), sender);
        recv_err_tx
            .send(Error::Teamspeak("bad framing".into()))
            .expect("send receive error");
        handle.await.expect("inbound loop exited");
        match connect_rx.await.expect("connect waker received") {
            Err(Error::Handshake(err)) => {
                assert!(err.to_string().contains("malformed packet"));
                assert!(err.to_string().contains("bad framing"));
            }
            other => panic!("expected HandshakeError, got {other:?}"),
        }
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }

    // 2. Connecting: PuzzleTooHard passes through unwrapped.
    {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let sender = client.handler.lock().create_packet_sender();
        let connect_rx = {
            let mut inner = client.inner.lock();
            inner.status = ClientStatus::Connecting;
            let (_, rx) = inner.register_connected_waker();
            inner.handle_receive_error(
                Error::PuzzleTooHard(crate::core::errors::PuzzleTooHardError::new(999, 100)),
                &sender,
            );
            rx
        };
        assert!(matches!(
            connect_rx.await.expect("connect waker received"),
            Err(Error::PuzzleTooHard(_))
        ));
    }

    // 3. Connected: logs debug "dropped a malformed packet" and keeps the session alive.
    {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions {
                logger: Arc::new(RecordingLogger {
                    debug_messages: Arc::clone(&debug_messages),
                }),
                ..ClientOptions::default()
            },
        )
        .expect("valid client options");
        let sender = client.handler.lock().create_packet_sender();
        let (recv_err_tx, recv_err_rx) = mpsc::unbounded_channel();
        let (close_tx, close_rx) = mpsc::unbounded_channel();
        {
            let mut inner = client.inner.lock();
            inner.status = ClientStatus::Connected;
            inner.receive_error_rx = recv_err_rx;
            inner.close_rx = close_rx;
        }
        let handle = Client::spawn_inbound_loop_parts(Arc::clone(&client.inner), sender);
        recv_err_tx
            .send(Error::Teamspeak("corrupt payload".into()))
            .expect("send receive error");
        for _ in 0..50 {
            if !debug_messages.lock().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(client.status(), ClientStatus::Connected);
        assert!(
            debug_messages
                .lock()
                .iter()
                .any(|m| m.contains("dropped a malformed packet") && m.contains("corrupt payload")),
            "expected malformed packet debug log, got {:?}",
            *debug_messages.lock()
        );
        drop(recv_err_tx);
        drop(close_tx);
        handle.await.expect("inbound loop exited");
    }
}

#[tokio::test]
async fn synchronous_trace_hooks_fire_in_order_before_events_and_without_deadlock() {
    use base64::Engine;

    let server = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = server.local_addr().expect("local addr").to_string();
    let order = Arc::new(Mutex::new(Vec::<String>::new()));
    let client_slot: Arc<Mutex<Option<Arc<Mutex<ClientInner>>>>> = Arc::new(Mutex::new(None));

    let mut trace = crate::client::trace::ClientTrace::default();
    {
        let o = Arc::clone(&order);
        let s = Arc::clone(&client_slot);
        trace.handshake_done = Some(Arc::new(move |_| {
            let status = s.lock().as_ref().map(|i| i.lock().status);
            o.lock().push(format!("handshake_done:{status:?}"));
        }));
    }
    {
        let o = Arc::clone(&order);
        let s = Arc::clone(&client_slot);
        trace.session_start = Some(Arc::new(move |info| {
            let status = s.lock().as_ref().map(|i| i.lock().status);
            o.lock()
                .push(format!("session_start:{status:?}:{}", info.client_id));
        }));
    }
    {
        let o = Arc::clone(&order);
        let s = Arc::clone(&client_slot);
        trace.welcome_done = Some(Arc::new(move |_| {
            let status = s.lock().as_ref().map(|i| i.lock().status);
            o.lock().push(format!("welcome_done:{status:?}"));
        }));
    }
    {
        let o = Arc::clone(&order);
        let s = Arc::clone(&client_slot);
        trace.session_end = Some(Arc::new(move |_| {
            let status = s.lock().as_ref().map(|i| i.lock().status);
            o.lock().push(format!("session_end:{status:?}"));
        }));
    }

    let server_task = tokio::spawn(async move {
        let server_id = crate::client::crypto::generate_identity_sync(0).expect("level 0 identity");
        let server_omega = server_id.public_key().to_string();
        let mut server_crypt = Crypt::new(server_id);
        let mut buf = [0u8; 2048];

        let (_, peer) = server.recv_from(&mut buf).await.expect("recv step 0");
        server
            .send_to(&build_s2c_init1_step3_datagram(1), peer)
            .await
            .expect("send step 3");
        let n = loop {
            let (n, _) = server.recv_from(&mut buf).await.expect("recv step 4");
            if n > 13 + 301 && buf[13 + 4] == 0x04 {
                break n;
            }
        };
        let parsed =
            parse_command(std::str::from_utf8(&buf[13 + 301..n]).expect("utf8")).expect("cmd");
        let alpha_b64 = parsed.params["alpha"].clone();
        let client_omega_b64 = parsed.params["omega"].clone();
        let alpha_bytes = base64::engine::general_purpose::STANDARD
            .decode(&alpha_b64)
            .expect("decode alpha");
        let beta_b64 = base64::engine::general_purpose::STANDARD.encode([0x55u8; 10]);

        let iv_cmd = format!("clientinitiv alpha={alpha_b64} beta={beta_b64} omega={server_omega}");
        let iv_pkt = build_s2c_encrypted_datagram(
            &mut server_crypt,
            PacketType::Command,
            0,
            0,
            iv_cmd.as_bytes(),
            true,
        );
        server.send_to(&iv_pkt, peer).await.expect("send iv");

        server_crypt.alpha_tmp = alpha_bytes;
        server_crypt
            .init_crypto(&alpha_b64, &beta_b64, &client_omega_b64)
            .expect("init crypto");

        loop {
            let (n, _) = server.recv_from(&mut buf).await.expect("recv clientinit");
            if n >= 13 && (buf[12] & 0x0f) == PacketType::Command as u8 {
                break;
            }
        }
        let init_pkt = build_s2c_encrypted_datagram(
            &mut server_crypt,
            PacketType::Command,
            1,
            0,
            b"initserver aclid=7 virtualserver_version=3.13.7\nchannellistfinished",
            false,
        );
        server
            .send_to(&init_pkt, peer)
            .await
            .expect("send initserver");
        drain_until_client_silent(&server, &mut buf).await;
    });

    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        addr,
        "bot".to_string(),
        ClientOptions {
            trace: Some(trace),
            ..ClientOptions::default()
        },
    )
    .expect("valid client options");
    *client_slot.lock() = Some(Arc::clone(&client.inner));
    {
        let o = Arc::clone(&order);
        let _ = client.on(
            EventName::Connected,
            Arc::new(move |_| o.lock().push("event:connected".into())),
        );
    }
    {
        let o = Arc::clone(&order);
        let _ = client.on(
            EventName::ViewReady,
            Arc::new(move |_| o.lock().push("event:view_ready".into())),
        );
    }
    {
        let o = Arc::clone(&order);
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |_| o.lock().push("event:disconnected".into())),
        );
    }

    tokio::time::timeout(Duration::from_secs(3), client.connect())
        .await
        .expect("connect timeout")
        .expect("connect ok");
    client.view().when_ready(None).await.expect("view ready");

    let abort = AbortSignal::new();
    abort.abort();
    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort),
        })
        .await
        .expect("disconnect ok");
    server_task.await.expect("server task");

    let log = order.lock().clone();
    let idx = |needle: &str| {
        log.iter()
            .position(|entry| entry == needle)
            .unwrap_or_else(|| panic!("missing {needle:?} in {log:?}"))
    };
    assert!(idx("handshake_done:Some(Connecting)") < idx("session_start:Some(Connected):7"));
    assert!(idx("session_start:Some(Connected):7") < idx("welcome_done:Some(Connected)"));
    assert!(idx("welcome_done:Some(Connected)") < idx("event:view_ready"));
    assert!(idx("session_end:Some(Disconnected)") < idx("event:disconnected"));
}

#[tokio::test]
async fn disconnect_publishes_command_channel_diagnostics_and_bypasses_line_middleware() {
    use crate::client::diagnostics::{CommandTrace, CommandTraceEvent, command_channel};
    use crate::core::command::{CommandLine, LineOptions};

    struct RecordLineMiddleware(Arc<Mutex<Vec<String>>>);
    impl LineMiddleware for RecordLineMiddleware {
        fn wrap(&self, next: LineSender) -> LineSender {
            let seen = Arc::clone(&self.0);
            Arc::new(move |line: CommandLine, opts: LineOptions| {
                seen.lock().push(line.name.clone());
                next(line, opts)
            })
        }
    }

    let server = tokio::net::UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = server.local_addr().expect("local addr").to_string();
    let middleware_seen = Arc::new(Mutex::new(Vec::<String>::new()));

    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        addr.clone(),
        "bot".to_string(),
        ClientOptions {
            line_middleware: vec![Box::new(RecordLineMiddleware(Arc::clone(&middleware_seen)))],
            ..ClientOptions::default()
        },
    )
    .expect("valid client options");

    let diag_events = Arc::new(Mutex::new(Vec::<CommandTraceEvent>::new()));
    let diag_events_cb = Arc::clone(&diag_events);
    let addr_filter = addr.clone();
    let _sub = command_channel().subscribe(move |ev| {
        let ev_addr = match ev {
            CommandTraceEvent::Start(t)
            | CommandTraceEvent::AsyncEnd(t)
            | CommandTraceEvent::Error { trace: t, .. } => &t.address,
        };
        if ev_addr == &addr_filter {
            diag_events_cb.lock().push(ev.clone());
        }
    });

    let inner = Arc::clone(&client.inner);
    let handler = Arc::clone(&client.handler);
    let (res, (peer, mut server_crypt)) = tokio::join!(client.connect(), async {
        let peer = super::harness::recv_init1_from_new_peer(&server, None).await;
        let crypt = super::harness::complete_loopback_handshake(
            &inner,
            &handler,
            &server,
            peer,
            "\nchannellistfinished",
        )
        .await;
        (peer, crypt)
    });
    res.expect("connect ok");

    let (disc_res, ()) = tokio::join!(
        client.disconnect_with_options(DisconnectOptions {
            reason_message: Some("secret-goodbye".to_string()),
            signal: None,
        }),
        async {
            let mut buf = [0u8; 2048];
            let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
            loop {
                let (n, from) = tokio::time::timeout_at(deadline, server.recv_from(&mut buf))
                    .await
                    .expect("expected clientdisconnect")
                    .expect("recv");
                if from != peer || n < 13 || (buf[12] & 0x0f) != PacketType::Command as u8 {
                    continue;
                }
                let (_, cmd) = decrypt_c2s_command_datagram(&mut server_crypt, &buf[..n]);
                if cmd.starts_with("clientdisconnect ") {
                    let left = build_s2c_encrypted_datagram(
                        &mut server_crypt,
                        PacketType::Command,
                        1,
                        0,
                        b"notifyclientleftview clid=7 reasonid=8 reasonmsg=secret-goodbye",
                        false,
                    );
                    server.send_to(&left, peer).await.expect("send leftview");
                    return;
                }
            }
        }
    );
    disc_res.expect("disconnect ok");

    let expected_trace = CommandTrace {
        command: "clientdisconnect".to_string(),
        client_id: 7,
        address: addr,
    };
    let events = diag_events.lock().clone();
    assert_eq!(
        events,
        vec![
            CommandTraceEvent::Start(expected_trace.clone()),
            CommandTraceEvent::AsyncEnd(expected_trace),
        ]
    );
    assert!(!format!("{events:?}").contains("secret-goodbye"));
    assert!(
        middleware_seen.lock().is_empty(),
        "disconnect must bypass line_middleware"
    );
}
