//! Automatic reconnect loop, backoff cancellation, and retry policy tests.

use std::time::Duration;

use crate::client::transport::PacketType;
use crate::core::reconnect::PartialBackoffPolicy;

use super::super::*;
use super::harness::{
    build_s2c_encrypted_datagram, complete_loopback_handshake, connect_over_loopback,
    recv_init1_from_new_peer,
};

#[tokio::test]
async fn reconnect_loop_reports_events_transitions_view_and_stops_on_disconnect() {
    let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let addr = server.local_addr().unwrap().to_string();

    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        addr,
        "Bot".to_string(),
        ClientOptions {
            reconnect: Some(ReconnectOptions {
                backoff: Some(PartialBackoffPolicy {
                    initial_delay_ms: Some(25),
                    max_delay_ms: Some(25),
                    factor: Some(1.0),
                    jitter: Some(0.0),
                    max_attempts: Some(0),
                }),
                should_retry: None,
            }),
            ..Default::default()
        },
    )
    .expect("valid client options");

    let (conn_tx, mut conn_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
    let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel::<(bool, bool)>();
    let _ = client.on(
        EventName::Connected,
        Arc::new(move |ev| {
            if let Event::Connected(c) = ev {
                let _ = conn_tx.send(c.reconnected);
            }
        }),
    );
    let _ = client.on(
        EventName::Disconnected,
        Arc::new(move |ev| {
            if let Event::Disconnected(d) = ev {
                let _ = disc_tx.send((d.error.is_some(), d.will_reconnect));
            }
        }),
    );

    // 1. Initial connect() -> ConnectedEvent { reconnected: false }, ViewStatus::Live.
    let peer1 = connect_over_loopback(
        &mut client,
        &server,
        None,
        "\nchannellist cid=1 pid=0 channel_order=0 channel_name=Lobby\nchannellistfinished",
    )
    .await;

    let first_reconnected = tokio::time::timeout(Duration::from_secs(1), conn_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(!first_reconnected);
    client.view().when_ready(None).await.unwrap();
    assert_eq!(client.view().status(), ViewStatus::Live);
    assert_eq!(client.view().channels().len(), 1);

    // 2. Simulate unexpected transport drop -> ViewStatus::Stale, Disconnected { error: Some, will_reconnect: true }.
    let close_tx = client.inner.lock().close_tx.clone();
    let _ = close_tx.send(Some(Error::ConnectionTimeout));

    let (had_err, will_reconnect) = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(had_err);
    assert!(will_reconnect);
    assert_eq!(client.view().status(), ViewStatus::Stale);

    // 3. Reconnect loop opens a new UDP socket, resets view to Loading, and completes handshake -> reconnected: true.
    let peer2 = recv_init1_from_new_peer(&server, Some(peer1)).await;
    assert_eq!(client.view().status(), ViewStatus::Loading);
    complete_loopback_handshake(
        &client.inner,
        &client.handler,
        &server,
        peer2,
        "\nchannellist cid=2 pid=0 channel_order=0 channel_name=AfterReconnect\nchannellistfinished",
    )
    .await;

    let second_reconnected = tokio::time::timeout(Duration::from_secs(2), conn_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(second_reconnected);
    client.view().when_ready(None).await.unwrap();
    assert_eq!(client.view().status(), ViewStatus::Live);
    assert_eq!(client.view().channels()[0].name, "AfterReconnect");

    // 4. Explicit disconnect() -> Disconnected { error: None, will_reconnect: false }, no reconnect follows.
    client.disconnect().await.unwrap();
    let (explicit_err, explicit_retry) =
        tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
            .await
            .unwrap()
            .unwrap();
    assert!(!explicit_err);
    assert!(!explicit_retry);
    assert_eq!(client.status(), ClientStatus::Disconnected);
}

#[tokio::test]
async fn reconnect_loop_cancels_backoff_immediately_on_disconnect_and_asks_should_retry_once() {
    // Part A: Explicit disconnect() during a 60s backoff sleep cancels immediately (< 500ms).
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let mut client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            addr,
            "Bot".to_string(),
            ClientOptions {
                reconnect: Some(ReconnectOptions {
                    backoff: Some(PartialBackoffPolicy {
                        initial_delay_ms: Some(60_000),
                        max_delay_ms: Some(60_000),
                        factor: Some(1.0),
                        jitter: Some(0.0),
                        max_attempts: Some(0),
                    }),
                    should_retry: None,
                }),
                ..Default::default()
            },
        )
        .expect("valid client options");
        let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |ev| {
                if let Event::Disconnected(d) = ev {
                    let _ = disc_tx.send(d.will_reconnect);
                }
            }),
        );

        let _peer = connect_over_loopback(&mut client, &server, None, "").await;

        let close_tx = client.inner.lock().close_tx.clone();
        let _ = close_tx.send(Some(Error::ConnectionStalled));
        assert!(
            tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
                .await
                .unwrap()
                .unwrap()
        );

        let started = std::time::Instant::now();
        tokio::time::timeout(Duration::from_millis(500), client.disconnect())
            .await
            .expect("disconnect() must cancel 60s backoff immediately")
            .unwrap();
        assert!(started.elapsed() < Duration::from_millis(500));
        assert!(!client.inner.lock().reconnecting);
    }

    // Part B: Custom should_retry returning false is invoked once and reports will_reconnect=false.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let asked = Arc::new(Mutex::new(Vec::<u32>::new()));
        let asked_cb = Arc::clone(&asked);
        let mut client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            addr,
            "Bot".to_string(),
            ClientOptions {
                reconnect: Some(ReconnectOptions {
                    backoff: Some(PartialBackoffPolicy {
                        initial_delay_ms: Some(15),
                        max_delay_ms: Some(15),
                        factor: Some(1.0),
                        jitter: Some(0.0),
                        max_attempts: Some(5),
                    }),
                    should_retry: Some(Arc::new(move |_err, attempt| {
                        asked_cb.lock().push(attempt);
                        false
                    })),
                }),
                ..Default::default()
            },
        )
        .expect("valid client options");
        let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |ev| {
                if let Event::Disconnected(d) = ev {
                    let _ = disc_tx.send(d.will_reconnect);
                }
            }),
        );

        let _peer = connect_over_loopback(&mut client, &server, None, "").await;

        let close_tx = client.inner.lock().close_tx.clone();
        let _ = close_tx.send(Some(Error::ConnectionTimeout));
        let will_reconnect = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert!(!will_reconnect);
        assert_eq!(*asked.lock(), vec![1]);
        assert!(!client.inner.lock().reconnecting);
    }
}

#[tokio::test]
async fn reconnect_loop_retries_immediate_drop_and_stops_on_manual_connect_or_max_attempts() {
    // Part A: Reconnect attempt connects and immediately drops in the same datagram (server shutdown reasonid=11) -> keeps retrying.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let mut client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            addr,
            "Bot".to_string(),
            ClientOptions {
                reconnect: Some(ReconnectOptions {
                    backoff: Some(PartialBackoffPolicy {
                        initial_delay_ms: Some(20),
                        max_delay_ms: Some(20),
                        factor: Some(1.0),
                        jitter: Some(0.0),
                        max_attempts: Some(0),
                    }),
                    should_retry: None,
                }),
                ..Default::default()
            },
        )
        .expect("valid client options");

        let peer1 = connect_over_loopback(&mut client, &server, None, "").await;

        let close_tx = client.inner.lock().close_tx.clone();
        let _ = close_tx.send(Some(Error::ConnectionTimeout));

        // Attempt 1 receives initserver + immediate server shutdown (reasonid=11) in one packet.
        let peer2 = recv_init1_from_new_peer(&server, Some(peer1)).await;
        complete_loopback_handshake(
            &client.inner,
            &client.handler,
            &server,
            peer2,
            "\nnotifyclientleftview clid=7 reasonid=11 reasonmsg=stop",
        )
        .await;

        // Loop must keep going and open a 3rd socket.
        let peer3 = recv_init1_from_new_peer(&server, Some(peer2)).await;
        complete_loopback_handshake(&client.inner, &client.handler, &server, peer3, "").await;
        for _ in 0..100 {
            if client.status() == ClientStatus::Connected && !client.inner.lock().reconnecting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(client.status(), ClientStatus::Connected);
        client.disconnect().await.unwrap();
    }

    // Part B: Manual connect() during backoff wait ends the reconnect loop cleanly without extra socket.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let mut client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            addr,
            "Bot".to_string(),
            ClientOptions {
                reconnect: Some(ReconnectOptions {
                    backoff: Some(PartialBackoffPolicy {
                        initial_delay_ms: Some(120),
                        max_delay_ms: Some(120),
                        factor: Some(1.0),
                        jitter: Some(0.0),
                        max_attempts: Some(0),
                    }),
                    should_retry: None,
                }),
                ..Default::default()
            },
        )
        .expect("valid client options");

        let peer1 = connect_over_loopback(&mut client, &server, None, "").await;

        let close_tx = client.inner.lock().close_tx.clone();
        let _ = close_tx.send(Some(Error::ConnectionTimeout));
        for _ in 0..50 {
            if client.status() == ClientStatus::Disconnected {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(client.status(), ClientStatus::Disconnected);

        // Manually connect while reconnect loop is sleeping.
        let _peer2 = connect_over_loopback(&mut client, &server, Some(peer1), "").await;

        // Wait past the 120ms backoff; loop must exit without creating a 3rd connection.
        tokio::time::sleep(Duration::from_millis(180)).await;
        assert_eq!(client.status(), ClientStatus::Connected);
        assert!(!client.inner.lock().reconnecting);
        client.disconnect().await.unwrap();
    }

    // Part C: Permanent refusal (RemovedError server kick reasonid=5) does NOT reconnect.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let mut client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            addr,
            "Bot".to_string(),
            ClientOptions {
                reconnect: Some(ReconnectOptions {
                    backoff: Some(PartialBackoffPolicy {
                        initial_delay_ms: Some(15),
                        max_delay_ms: Some(15),
                        factor: Some(1.0),
                        jitter: Some(0.0),
                        max_attempts: Some(3),
                    }),
                    should_retry: None,
                }),
                ..Default::default()
            },
        )
        .expect("valid client options");
        let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |ev| {
                if let Event::Disconnected(d) = ev {
                    let _ = disc_tx.send(d.will_reconnect);
                }
            }),
        );

        let _peer1 = connect_over_loopback(
            &mut client,
            &server,
            None,
            "\nnotifyclientleftview clid=7 reasonid=5 reasonmsg=kicked invokerid=1 invokername=Admin",
        )
        .await;

        let will_reconnect = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(!will_reconnect);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!client.inner.lock().reconnecting);
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }

    // Part D: Transient error (521) stops once max_attempts is exhausted and reports will_reconnect=false on the last failure.
    {
        let server = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap().to_string();
        let mut client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            addr,
            "Bot".to_string(),
            ClientOptions {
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
                ..Default::default()
            },
        )
        .expect("valid client options");
        let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel::<bool>();
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |ev| {
                if let Event::Disconnected(d) = ev {
                    let _ = disc_tx.send(d.will_reconnect);
                }
            }),
        );

        let peer1 = connect_over_loopback(&mut client, &server, None, "").await;
        let close_tx = client.inner.lock().close_tx.clone();
        let _ = close_tx.send(Some(Error::ConnectionTimeout));

        // Initial drop -> will_reconnect = true (attempt 1 scheduled).
        assert!(
            tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
                .await
                .unwrap()
                .unwrap()
        );

        let mut last_peer = peer1;
        for attempt_idx in 1..=2 {
            let peer = recv_init1_from_new_peer(&server, Some(last_peer)).await;
            last_peer = peer;
            let mut dummy_crypt = Crypt::new(
                crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            );
            let err_pkt = build_s2c_encrypted_datagram(
                &mut dummy_crypt,
                PacketType::Command,
                0,
                0,
                b"error id=521 msg=too\\smany\\sclones\\salready\\sconnected",
                true,
            );
            server.send_to(&err_pkt, peer).await.unwrap();
            let will_retry = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(will_retry, attempt_idx < 2);
        }

        for _ in 0..50 {
            if !client.inner.lock().reconnecting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(!client.inner.lock().reconnecting);
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }
}

#[test]
fn cached_retry_answer_uses_failure_identity_not_debug_string() {
    let calls = Arc::new(Mutex::new(Vec::<u32>::new()));
    let calls_cb = Arc::clone(&calls);
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions {
            reconnect: Some(ReconnectOptions {
                backoff: Some(PartialBackoffPolicy {
                    initial_delay_ms: Some(15),
                    max_delay_ms: Some(15),
                    factor: Some(1.0),
                    jitter: Some(0.0),
                    max_attempts: Some(5),
                }),
                should_retry: Some(Arc::new(move |_err, attempt| {
                    calls_cb.lock().push(attempt);
                    true
                })),
            }),
            ..Default::default()
        },
    )
    .expect("valid client options");

    let mut inner = client.inner.lock();
    let id1 = inner.next_failure_id();
    let id2 = inner.next_failure_id();
    assert_ne!(id1, id2);

    // Same failure identity + same attempt hits the cache and asks `should_retry` once.
    assert!(inner.evaluate_will_reconnect(&Error::ConnectionTimeout, 1, id1));
    assert!(inner.evaluate_will_reconnect(&Error::ConnectionTimeout, 1, id1));
    assert_eq!(*calls.lock(), vec![1]);

    // A distinct failure with the identical `Debug` string at the same attempt misses the cache.
    assert!(inner.evaluate_will_reconnect(&Error::ConnectionTimeout, 1, id2));
    assert_eq!(*calls.lock(), vec![1, 1]);
}
