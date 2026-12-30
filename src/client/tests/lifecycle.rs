//! Complete parity port of:
//! - `teamspeak-js/src/client/lifecycle.test.ts`
//! - `teamspeak-js/src/client/puzzle.test.ts`
//! - `teamspeak-js/src/client/reconnect.test.ts`
//! - `teamspeak-js/src/client/reconnect-loop.test.ts`

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use crate::client::crypto::MAX_RSA_CHALLENGE_LEVEL;
use crate::client::handshake::puzzle_of;
use crate::client::transport::{DatagramSocket, PacketFlags, PacketType, SocketFactory};
use crate::core::command::{CommandOptions, CommandRequest};
use crate::core::errors::{InvalidAddressError, ServerError};
use crate::core::reconnect::{PartialBackoffPolicy, default_client_should_retry};
use crate::core::types::{AddrResolver, Codec, CommandHandler, CommandMiddleware, ResolvedAddr};

use super::super::*;
use super::harness::{
    CaptureLogger, FakeSocket, abort_signal_aborted, abort_signal_timeout, complete_crypto_init,
    connected_fake_client, decrypt_sent_commands, init1_packet, make_fake_client, plain_packet,
    s2c_datagram, s2c_header, session_packet, settle, until,
};

fn make_packet(p_type: PacketType, data: Vec<u8>) -> Packet {
    Packet {
        type_flagged: p_type as u8,
        id: 1,
        client_id: 0,
        generation_id: 0,
        data,
        received_at: std::time::Instant::now(),
    }
}

fn voice_frame(seq: u16, clid: u16, data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + data.len());
    out.extend_from_slice(&seq.to_be_bytes());
    out.extend_from_slice(&clid.to_be_bytes());
    out.push(Codec::OpusVoice as u8);
    out.extend_from_slice(data);
    out
}

fn puzzle_step_packet(level: u32) -> Vec<u8> {
    let mut step = vec![0u8; 233];
    step[0] = 3;
    for b in &mut step[1..65] {
        *b = 0x7f;
    }
    for b in &mut step[65..129] {
        *b = 0xff;
    }
    step[128] = 0xfd;
    step[129..133].copy_from_slice(&level.to_be_bytes());
    init1_packet(&step)
}

struct HangingResolver {
    seen_signal: Arc<Mutex<Option<AbortSignal>>>,
}

#[async_trait::async_trait]
impl AddrResolver for HangingResolver {
    async fn resolve(
        &self,
        _addr: &str,
        signal: Option<&AbortSignal>,
    ) -> Result<Vec<ResolvedAddr>, Error> {
        *self.seen_signal.lock() = signal.cloned();
        std::future::pending().await
    }
}

// ---- connect() interrupted ----------------------------------------------------

#[tokio::test]
async fn connect_never_starts_a_socket_that_finishes_connecting_after_disconnect() {
    let slow_slot: Arc<Mutex<Option<Arc<FakeSocket>>>> = Arc::new(Mutex::new(None));
    let slot_c = Arc::clone(&slow_slot);
    let factory: SocketFactory = Arc::new(move |_| {
        let s = FakeSocket::slow();
        *slot_c.lock() = Some(Arc::clone(&s));
        Ok(s as Arc<dyn DatagramSocket>)
    });

    let (client, _) = make_fake_client(ClientOptions {
        socket_factory: Some(factory),
        ..Default::default()
    });
    let connected_events = Arc::new(AtomicUsize::new(0));
    let ce = Arc::clone(&connected_events);
    let _ = client.on(
        EventName::Connected,
        Arc::new(move |_| {
            ce.fetch_add(1, Ordering::SeqCst);
        }),
    );

    let c = Arc::clone(&client);
    let connecting = tokio::spawn(async move {
        c.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| slow_slot.lock().is_some()).await;
    client.disconnect().await.expect("disconnect ok");

    let socket = slow_slot.lock().clone().expect("slow socket");
    socket.finish_connecting();
    settle().await;

    assert!(matches!(
        connecting.await.expect("join"),
        Err(Error::NotConnected(_))
    ));
    assert!(socket.sent_snapshot().is_empty());
    assert!(!client.handler.lock().is_open());
    assert_eq!(connected_events.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn connect_abandons_a_resolver_that_ignores_the_signal() {
    let seen = Arc::new(Mutex::new(None));
    let (client, _) = make_fake_client(ClientOptions {
        resolver: Some(Box::new(HangingResolver {
            seen_signal: Arc::clone(&seen),
        })),
        ..Default::default()
    });

    let c = Arc::clone(&client);
    let connecting = tokio::spawn(async move {
        c.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| seen.lock().is_some()).await;
    client.disconnect().await.expect("disconnect ok");
    assert!(matches!(
        connecting.await.expect("join"),
        Err(Error::NotConnected(_))
    ));
}

#[tokio::test]
async fn connect_stops_at_caller_signal_while_socket_is_still_connecting() {
    let slow_slot: Arc<Mutex<Option<Arc<FakeSocket>>>> = Arc::new(Mutex::new(None));
    let slot_c = Arc::clone(&slow_slot);
    let factory: SocketFactory = Arc::new(move |_| {
        let s = FakeSocket::slow();
        *slot_c.lock() = Some(Arc::clone(&s));
        Ok(s as Arc<dyn DatagramSocket>)
    });

    let (client, _) = make_fake_client(ClientOptions {
        socket_factory: Some(factory),
        ..Default::default()
    });
    let controller = AbortSignal::new();
    let sig_c = controller.clone();
    let c = Arc::clone(&client);
    let connecting = tokio::spawn(async move {
        c.connect_context()
            .connect_once(false, 1, None, None, Some(&sig_c))
            .await
    });
    until(|| slow_slot.lock().is_some()).await;
    controller.abort_with_reason("gave up");

    let err = connecting
        .await
        .expect("join")
        .expect_err("connect must reject");
    assert_eq!(err.to_string(), "gave up");

    let socket = slow_slot.lock().clone().expect("slow socket");
    socket.finish_connecting();
    settle().await;
    assert!(socket.sent_snapshot().is_empty());
}

#[tokio::test]
async fn connect_does_not_announce_handshake_completing_after_disconnect() {
    let (client, _socket) = connected_fake_client(ClientOptions::default()).await;
    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(5)),
        })
        .await
        .expect("disconnect");

    let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let ev_c = Arc::clone(&events);
    let _ = client.on(
        EventName::Connected,
        Arc::new(move |_| ev_c.lock().push("connected")),
    );
    client.mark_connected();
    settle().await;
    assert!(events.lock().is_empty());
    assert_eq!(client.status(), ClientStatus::Disconnected);
}

// ---- connect() during disconnect() --------------------------------------------

#[tokio::test]
async fn connect_during_disconnect_waits_for_goodbye_then_connects_on_new_socket() {
    let (client, sockets) = make_fake_client(ClientOptions::default());

    let c1 = Arc::clone(&client);
    let first = tokio::spawn(async move {
        c1.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
    client.mark_connected();
    first.await.expect("join").expect("first connect");

    let events = Arc::new(Mutex::new(Vec::<String>::new()));
    let ev_c = Arc::clone(&events);
    let _ = client.on(
        EventName::Disconnected,
        Arc::new(move |ev| {
            if let Event::Disconnected(d) = ev {
                let tag = match d.error {
                    Some(_) => "err",
                    None => "-",
                };
                ev_c.lock().push(format!("disconnected:{tag}"));
            }
        }),
    );

    // Unacknowledged goodbye waits 1 second; connect() called during that wait queues behind it.
    let c_disc = Arc::clone(&client);
    let leaving = tokio::spawn(async move { c_disc.disconnect().await });
    settle().await;

    let c_rec = Arc::clone(&client);
    let reconnecting = tokio::spawn(async move {
        c_rec
            .connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    settle().await;
    assert_eq!(sockets.lock().len(), 1);

    leaving.await.expect("join").expect("disconnect ok");

    until(|| sockets.lock().len() == 2 && client.handler.lock().is_open()).await;
    assert_eq!(client.status(), ClientStatus::Connecting);
    client.mark_connected();
    reconnecting.await.expect("join").expect("second connect");
    settle().await;

    assert_eq!(*events.lock(), vec!["disconnected:-".to_string()]);
    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("cleanup disconnect");
}

#[tokio::test]
async fn connect_during_disconnect_rejects_when_disconnect_called_again() {
    let (client, _socket) = connected_fake_client(ClientOptions::default()).await;

    let c1 = Arc::clone(&client);
    let leaving = tokio::spawn(async move { c1.disconnect().await });
    settle().await;

    let c2 = Arc::clone(&client);
    let reconnecting = tokio::spawn(async move {
        c2.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    settle().await;

    let c3 = Arc::clone(&client);
    let again = tokio::spawn(async move { c3.disconnect().await });

    leaving.await.expect("join").expect("leaving ok");
    again.await.expect("join").expect("again ok");
    assert!(matches!(
        reconnecting.await.expect("join"),
        Err(Error::NotConnected(_))
    ));
    assert_eq!(client.status(), ClientStatus::Disconnected);
}

// ---- panicking listener isolation ---------------------------------------------

#[tokio::test]
async fn panicking_listener_does_not_stop_sibling_or_subsequent_events() {
    let (client, _socket) = connected_fake_client(ClientOptions::default()).await;
    let got = Arc::new(Mutex::new(Vec::<String>::new()));

    let _ = client.on(
        EventName::TextMessage,
        Arc::new(|_| panic!("listener boom")),
    );
    let g1 = Arc::clone(&got);
    let _ = client.on(
        EventName::TextMessage,
        Arc::new(move |ev| {
            if let Event::TextMessage(m) = ev {
                g1.lock().push(format!("second:{}", m.message));
            }
        }),
    );
    let g2 = Arc::clone(&got);
    let _ = client.on(
        EventName::Poked,
        Arc::new(move |ev| {
            if let Event::Poked(p) = ev {
                g2.lock().push(format!("poke:{}", p.message));
            }
        }),
    );

    let sender = client.handler.lock().create_packet_sender();
    let lines = [
        "notifytextmessage targetmode=1 msg=a invokerid=2",
        "notifyclientpoke msg=p invokerid=2",
        "notifytextmessage targetmode=1 msg=b invokerid=2",
    ]
    .join("\n");
    client.process_packet_for_test(
        &sender,
        make_packet(PacketType::Command, lines.into_bytes()),
    );

    until(|| got.lock().len() == 3).await;
    assert_eq!(*got.lock(), vec!["second:a", "poke:p", "second:b"]);

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("disconnect");
}

// ---- sending without a connection / during handshake --------------------------

#[tokio::test]
async fn sending_without_connection_or_during_handshake_refuses_and_sends_nothing() {
    // 1. Before connect
    let (client, _) = make_fake_client(ClientOptions::default());
    assert!(matches!(
        client.send_voice(vec![0; 4], Codec::OpusVoice as i32),
        Err(Error::NotConnected(_))
    ));
    assert!(matches!(
        client.send_whisper(&[0; 4], &WhisperTargets::default(), Codec::OpusVoice as i32),
        Err(Error::NotConnected(_))
    ));
    assert!(matches!(
        client.exec_no_wait("clientupdate", None).await,
        Err(Error::NotConnected(_))
    ));

    // 2. After disconnect
    let (up, _sock) = connected_fake_client(ClientOptions::default()).await;
    up.disconnect_with_options(DisconnectOptions {
        reason_message: None,
        signal: Some(abort_signal_aborted()),
    })
    .await
    .expect("disconnect");
    assert!(matches!(
        up.send_voice(vec![0; 4], Codec::OpusVoice as i32),
        Err(Error::NotConnected(_))
    ));
    assert!(matches!(
        up.exec("whoami").await,
        Err(Error::NotConnected(_))
    ));

    // 3. While Connecting (socket open, before crypto init): refuses everything and writes nothing.
    let (connecting_client, sockets) = make_fake_client(ClientOptions::default());
    let c = Arc::clone(&connecting_client);
    let task = tokio::spawn(async move {
        c.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| !sockets.lock().is_empty() && connecting_client.handler.lock().is_open()).await;
    let socket = Arc::clone(&sockets.lock()[0]);
    until(|| !socket.sent_snapshot().is_empty()).await;
    let before = socket.sent_snapshot().len();

    assert!(matches!(
        connecting_client
            .exec("clientmove clid=1 cid=2 cpw=SECRETHASH")
            .await,
        Err(Error::NotConnected(_))
    ));
    assert!(matches!(
        connecting_client
            .send(CommandRequest::new("whoami"), None)
            .await,
        Err(Error::NotConnected(_))
    ));
    assert!(matches!(
        connecting_client.exec_no_wait("clientupdate", None).await,
        Err(Error::NotConnected(_))
    ));
    assert!(matches!(
        connecting_client.send_voice(vec![0; 4], Codec::OpusVoice as i32),
        Err(Error::NotConnected(_))
    ));
    assert!(matches!(
        connecting_client.send_whisper(
            &[0; 4],
            &WhisperTargets::clients(vec![1]),
            Codec::OpusVoice as i32
        ),
        Err(Error::NotConnected(_))
    ));
    assert_eq!(socket.sent_snapshot().len(), before);

    connecting_client.disconnect().await.expect("disconnect");
    let _ = task.await;
}

// ---- disconnect() while connecting --------------------------------------------

#[tokio::test]
async fn disconnect_while_connecting_says_goodbye_only_once_crypto_init_complete() {
    for (crypto_init, expected_goodbyes) in [(true, 1usize), (false, 0usize)] {
        let (client, sockets) = make_fake_client(ClientOptions::default());
        let c = Arc::clone(&client);
        let task = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        let socket = Arc::clone(&sockets.lock()[0]);
        if crypto_init {
            let mut inner = client.inner.lock();
            complete_crypto_init(&mut inner.crypt);
            client
                .handler
                .lock()
                .create_packet_sender()
                .set_crypt(inner.crypt.clone());
        }
        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_timeout(20)),
            })
            .await
            .expect("disconnect");
        let _ = task.await;

        let goodbyes = decrypt_sent_commands(&client, &socket)
            .into_iter()
            .filter(|l| l.starts_with("clientdisconnect "))
            .count();
        assert_eq!(
            goodbyes, expected_goodbyes,
            "crypto_init={crypto_init} expected {expected_goodbyes} clientdisconnect"
        );
    }
}

// ---- events() and events() abort ----------------------------------------------

#[tokio::test]
async fn events_iterator_aborts_drops_buffer_and_rejects_pending_next_with_reason() {
    // Part A: Buffered events discarded once signal aborts after reading first.
    {
        let (client, _socket) = connected_fake_client(ClientOptions::default()).await;
        let controller = AbortSignal::new();
        let mut iter = client.events(EventName::Poked, Some(&controller));
        let sender = client.handler.lock().create_packet_sender();
        let poke = b"notifyclientpoke invokerid=1 msg=x".to_vec();
        client.process_packet_for_test(&sender, make_packet(PacketType::Command, poke.clone()));
        client.process_packet_for_test(&sender, make_packet(PacketType::Command, poke));
        settle().await;

        let first = tokio::time::timeout(Duration::from_secs(1), iter.next())
            .await
            .expect("first timeout")
            .expect("first ok");
        assert!(matches!(first, Some(Event::Poked(_))));

        controller.abort_with_reason("stop");
        let second_err = iter.next().await.expect_err("second must reject");
        assert_eq!(second_err.to_string(), "stop");
        let third_err = iter.next().await.expect_err("third must reject");
        assert_eq!(third_err.to_string(), "stop");

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }

    // Part B: Pending next() rejects with signal's reason when aborted mid-wait.
    {
        let (client, _socket) = connected_fake_client(ClientOptions::default()).await;
        let controller = AbortSignal::new();
        let mut iter = client.events(EventName::Poked, Some(&controller));
        let pending = tokio::spawn(async move {
            let first = iter.next().await;
            let second = iter.next().await;
            (first, second)
        });
        settle().await;
        controller.abort_with_reason("stop");
        let (first, second) = pending.await.expect("join");
        assert_eq!(first.expect_err("first abort").to_string(), "stop");
        assert_eq!(second.expect_err("second abort").to_string(), "stop");

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }
}

// ---- voice drop reporting & per-iterator dropped counts -----------------------

#[tokio::test]
async fn voice_drop_tracker_reports_interval_deltas_and_flushes_owed_drops_on_disconnect() {
    use super::super::events::VoiceDropTracker;

    let extract_counts = |logger: &CaptureLogger| -> Vec<u64> {
        logger
            .warns
            .lock()
            .iter()
            .filter(|(msg, _)| msg.starts_with("voice dropped"))
            .filter_map(|(_, args)| args.first().and_then(|s| s.parse::<u64>().ok()))
            .collect()
    };

    // Part A: Burst inside the report window emits [1] immediately, then owes the rest on timer expiry.
    {
        let logger = CaptureLogger::new();
        let (client, _socket) = connected_fake_client(ClientOptions {
            logger: logger.clone(),
            ..Default::default()
        })
        .await;
        client.inner.lock().voice_drop_tracker =
            VoiceDropTracker::with_interval(logger.clone(), Duration::from_millis(60));
        let mut iter = client.events(EventName::VoiceData, None);
        let sender = client.handler.lock().create_packet_sender();
        for seq in 0u16..300 {
            client.process_packet_for_test(
                &sender,
                make_packet(PacketType::Voice, voice_frame(seq, 9, &[1])),
            );
            if seq % 100 == 99 {
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
            }
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert_eq!(iter.dropped(), 44);
        assert_eq!(extract_counts(&logger), vec![1]);

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(extract_counts(&logger), vec![1, 43]);
        assert_eq!(extract_counts(&logger).iter().sum::<u64>(), 44);

        iter.close();
        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }

    // Part B: Drops owed at session end are flushed by disconnect(), and nothing is logged after.
    {
        let logger = CaptureLogger::new();
        let (client, _socket) = connected_fake_client(ClientOptions {
            logger: logger.clone(),
            ..Default::default()
        })
        .await;
        client.inner.lock().voice_drop_tracker =
            VoiceDropTracker::with_interval(logger.clone(), Duration::from_millis(80));
        let mut iter = client.events(EventName::VoiceData, None);
        let sender = client.handler.lock().create_packet_sender();
        for seq in 0u16..300 {
            client.process_packet_for_test(
                &sender,
                make_packet(PacketType::Voice, voice_frame(seq, 9, &[1])),
            );
            if seq % 100 == 99 {
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
            }
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert_eq!(extract_counts(&logger), vec![1]);

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
        assert_eq!(extract_counts(&logger), vec![1, 43]);

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(extract_counts(&logger), vec![1, 43]);
        iter.close();
    }

    // Part C: Second burst after >interval reports the drops since the last warning, not since start.
    {
        let logger = CaptureLogger::new();
        let (client, _socket) = connected_fake_client(ClientOptions {
            logger: logger.clone(),
            ..Default::default()
        })
        .await;
        client.inner.lock().voice_drop_tracker =
            VoiceDropTracker::with_interval(logger.clone(), Duration::from_millis(50));
        let mut iter = client.events(EventName::VoiceData, None);
        let sender = client.handler.lock().create_packet_sender();
        for seq in 0u16..270 {
            client.process_packet_for_test(
                &sender,
                make_packet(PacketType::Voice, voice_frame(seq, 9, &[1])),
            );
            if seq % 100 == 99 {
                for _ in 0..8 {
                    tokio::task::yield_now().await;
                }
            }
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert_eq!(extract_counts(&logger), vec![1]);

        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(extract_counts(&logger), vec![1, 13]);

        tokio::time::sleep(Duration::from_millis(80)).await;
        for seq in 270u16..280 {
            client.process_packet_for_test(
                &sender,
                make_packet(PacketType::Voice, voice_frame(seq, 9, &[1])),
            );
        }
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert_eq!(extract_counts(&logger), vec![1, 13, 1]);

        iter.close();
        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }
}

#[tokio::test]
async fn voice_iterator_dropped_counts_are_per_iterator_and_zero_for_unbounded_events() {
    let (client, _socket) = connected_fake_client(ClientOptions::default()).await;
    let mut slow = client.events(EventName::VoiceData, None);
    let sender = client.handler.lock().create_packet_sender();
    for seq in 0u16..256 {
        client.process_packet_for_test(
            &sender,
            make_packet(PacketType::Voice, voice_frame(seq, 9, &[1])),
        );
        if seq % 100 == 99 {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
        }
    }
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    let mut late = client.events(EventName::VoiceData, None);
    client.process_packet_for_test(
        &sender,
        make_packet(PacketType::Voice, voice_frame(256, 9, &[1])),
    );
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }

    assert_eq!(slow.dropped(), 1);
    assert_eq!(late.dropped(), 0);
    assert_eq!(client.events(EventName::TextMessage, None).dropped(), 0);

    slow.close();
    late.close();
    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("disconnect");
}

#[tokio::test]
async fn voice_received_at_is_stamped_when_datagram_is_read_from_socket() {
    let (client, socket) = connected_fake_client(ClientOptions::default()).await;
    let heard = Arc::new(Mutex::new(Vec::<VoiceData>::new()));
    let h = Arc::clone(&heard);
    let _ = client.on(
        EventName::VoiceData,
        Arc::new(move |ev| {
            if let Event::VoiceData(vd) = ev {
                h.lock().push(vd);
            }
        }),
    );

    let mut crypt = client.inner.lock().crypt.clone();
    let t_before = std::time::Instant::now();
    socket.deliver(session_packet(
        &mut crypt,
        PacketType::Voice as u8,
        0,
        1,
        &voice_frame(4, 9, &[1]),
        0,
    ));
    tokio::time::sleep(Duration::from_millis(5)).await;
    socket.deliver(session_packet(
        &mut crypt,
        PacketType::VoiceWhisper as u8,
        0,
        1,
        &voice_frame(0, 9, &[1]),
        0,
    ));

    until(|| heard.lock().len() == 2).await;
    let frames = heard.lock().clone();
    assert!(frames[0].received_at >= t_before);
    assert!(frames[1].received_at >= frames[0].received_at);
    assert!(!frames[0].whisper);
    assert!(frames[1].whisper);
    assert_eq!(frames[0].session, 1);
    assert_eq!(frames[1].session, 1);

    // Documented 16-bit sequence wrap difference helper.
    let diff = |a: u16, b: u16| -> i16 { a.wrapping_sub(b) as i16 };
    assert_eq!(diff(1, 0xffff), 2);

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("disconnect");
}

// ---- roundTrip ----------------------------------------------------------------

#[tokio::test]
async fn round_trip_is_none_before_pong_populated_on_pong_and_none_after_disconnect() {
    let (fresh, _) = make_fake_client(ClientOptions::default());
    assert!(fresh.round_trip().is_none());

    let (client, socket) = connected_fake_client(ClientOptions::default()).await;
    assert!(client.round_trip().is_none());

    // Wait for PacketHandler's 5s keepalive interval to emit a real Ping.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(7);
    loop {
        if socket
            .sent_snapshot()
            .iter()
            .any(|p| p.len() >= 13 && (p[12] & 0x0f) == PacketType::Ping as u8)
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for keepalive Ping"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let ping_pkt = socket
        .sent_snapshot()
        .into_iter()
        .find(|p| p.len() >= 13 && (p[12] & 0x0f) == PacketType::Ping as u8)
        .expect("ping packet");
    let ping_id = u16::from_be_bytes([ping_pkt[8], ping_pkt[9]]);
    let fake_sig = client.inner.lock().crypt.fake_signature().to_vec();
    socket.deliver(plain_packet(
        &fake_sig,
        PacketType::Pong as u8,
        0,
        1,
        &ping_id.to_be_bytes(),
    ));

    until(|| client.round_trip().is_some()).await;
    let rtt = client.round_trip().expect("rtt estimate");
    assert!(rtt.mean_ms >= 0.0);
    assert!(rtt.deviation_ms >= 0.0);

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("disconnect");
    assert!(client.round_trip().is_none());
}

// ---- reconnecting: shouldRetry panic + defaultClientShouldRetry ---------------

#[tokio::test]
async fn reconnecting_logs_error_and_stops_when_should_retry_panics() {
    let logger = CaptureLogger::new();
    let (client, _socket) = connected_fake_client(ClientOptions {
        logger: logger.clone(),
        reconnect: Some(ReconnectOptions {
            backoff: None,
            should_retry: Some(Arc::new(|_, _| panic!("buggy policy"))),
        }),
        ..Default::default()
    })
    .await;

    let sender = client.handler.lock().create_packet_sender();
    client.process_packet_for_test(
        &sender,
        make_packet(
            PacketType::Command,
            b"notifyclientleftview clid=5 reasonid=11".to_vec(),
        ),
    );
    until(|| !logger.errors.lock().is_empty()).await;
    assert!(
        logger.errors.lock()[0].contains("should_retry"),
        "expected should_retry error log, got {:?}",
        *logger.errors.lock()
    );
}

#[test]
fn default_client_should_retry_matches_js_reconnect_policy() {
    // Bans are permanent.
    assert!(!default_client_should_retry(&Error::from(
        ServerError::new(3329, "connection failed, you are banned",)
    )));
    assert!(!default_client_should_retry(&Error::from(
        ServerError::new(3331, "flood ban",)
    )));

    // Real password and permission refusals are permanent; 1029 is not.
    assert!(!default_client_should_retry(&Error::from(
        ServerError::new(1028, "invalid server password",)
    )));
    assert!(!default_client_should_retry(&Error::from(
        ServerError::new(781, "invalid channel password",)
    )));
    assert!(!default_client_should_retry(&Error::from(
        ServerError::new(2568, "insufficient client permissions",)
    )));
    assert!(default_client_should_retry(&Error::from(ServerError::new(
        1029,
        "deployment active",
    ))));

    // Transient / unrecognised server errors keep retrying.
    assert!(default_client_should_retry(&Error::from(ServerError::new(
        521,
        "too many clones already connected",
    ))));
    assert!(default_client_should_retry(&Error::from(ServerError::new(
        9999,
        "something else",
    ))));

    // Transport failures retry.
    assert!(default_client_should_retry(&Error::Teamspeak(
        "read ECONNRESET".into()
    )));
    assert!(default_client_should_retry(&Error::ConnectionTimeout));

    // AlreadyConnected and InvalidAddress stop.
    assert!(!default_client_should_retry(&Error::AlreadyConnected));
    assert!(!default_client_should_retry(&Error::InvalidAddress(
        InvalidAddressError::new("x:0", "bad port")
    )));

    // Plain TeamspeakError retries.
    assert!(default_client_should_retry(&Error::Teamspeak(
        "connection closed".into()
    )));
}

// ---- command middleware -------------------------------------------------------

#[tokio::test]
async fn command_middleware_sees_typed_requests_can_answer_and_never_sees_raw_lines() {
    struct InterceptWhoAmI {
        seen: Arc<Mutex<Vec<String>>>,
    }
    impl CommandMiddleware for InterceptWhoAmI {
        fn wrap(&self, next: CommandHandler) -> CommandHandler {
            let seen = Arc::clone(&self.seen);
            Arc::new(move |req: CommandRequest, opts: Option<CommandOptions>| {
                seen.lock().push(req.command.clone());
                if req.command == "whoami" {
                    return Box::pin(async {
                        Ok(vec![HashMap::from([(
                            "client_id".to_string(),
                            "42".to_string(),
                        )])])
                    });
                }
                next(req, opts)
            })
        }
    }

    let seen = Arc::new(Mutex::new(Vec::new()));
    let (client, _socket) = connected_fake_client(ClientOptions {
        command_middleware: vec![Box::new(InterceptWhoAmI {
            seen: Arc::clone(&seen),
        })],
        ..Default::default()
    })
    .await;

    let me = crate::core::api::who_am_i(&*client, None)
        .await
        .expect("who_am_i ok");
    assert_eq!(me.client_id, 42);
    client
        .exec_no_wait("clientupdate", None)
        .await
        .expect("exec_no_wait ok");
    assert_eq!(*seen.lock(), vec!["whoami".to_string()]);

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("disconnect");
}

// ---- undecryptable vs decryptable datagrams -----------------------------------

#[tokio::test]
async fn undecryptable_datagrams_do_not_count_and_plaintext_pings_keep_session_alive() {
    let (client, socket) = connected_fake_client(ClientOptions::default()).await;
    let before = client.traffic_snapshot();

    // Garbage datagrams that do not decrypt are ignored and never counted in received traffic.
    for id in 1u16..=5 {
        socket.deliver(s2c_datagram(
            &[1u8; 8],
            s2c_header(id, PacketType::Command as u8),
            &[2u8; 16],
        ));
    }
    settle().await;
    assert_eq!(client.traffic_snapshot().received, before.received);
    assert_eq!(client.status(), ClientStatus::Connected);

    // Valid plaintext Ping authenticates under fake_signature, updates received counters,
    // and elicits a Pong.
    let fake_sig = client.inner.lock().crypt.fake_signature().to_vec();
    socket.clear_sent();
    socket.deliver(plain_packet(&fake_sig, PacketType::Ping as u8, 0, 10, &[]));
    until(|| {
        socket
            .sent_snapshot()
            .iter()
            .any(|p| p.len() >= 13 && (p[12] & 0x0f) == PacketType::Pong as u8)
    })
    .await;
    assert!(
        client.traffic_snapshot().received.keepalive.packets > before.received.keepalive.packets
    );
    assert_eq!(client.status(), ClientStatus::Connected);

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("disconnect");
}

// ---- one session after another ------------------------------------------------

#[tokio::test]
async fn one_session_after_another_delivers_disconnected_before_resolve_and_keeps_new_iterator() {
    // 1. Disconnected is delivered before disconnect() resolves, so a listener added
    //    right after does not hear the old session's disconnect.
    {
        let (client, _socket) = connected_fake_client(ClientOptions::default()).await;
        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");

        let late = Arc::new(AtomicUsize::new(0));
        let late_c = Arc::clone(&late);
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |_| {
                late_c.fetch_add(1, Ordering::SeqCst);
            }),
        );

        let c = Arc::clone(&client);
        let next = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| client.status() == ClientStatus::Connecting).await;
        settle().await;
        assert_eq!(late.load(Ordering::SeqCst), 0);

        client.disconnect().await.expect("cleanup disconnect");
        let _ = next.await;
    }

    // 2. An events() iterator started for the new session is NOT ended by the old disconnect.
    {
        let (client, _socket) = connected_fake_client(ClientOptions::default()).await;
        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");

        let mut iter = client.events(EventName::TextMessage, None);
        let c = Arc::clone(&client);
        let next = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| client.status() == ClientStatus::Connecting).await;

        let still_open = tokio::time::timeout(Duration::from_millis(30), iter.next()).await;
        assert!(
            still_open.is_err(),
            "iterator for new session must remain open, got {still_open:?}"
        );

        client.disconnect().await.expect("cleanup disconnect");
        let _ = next.await;
    }

    // 3. connect() after an unexpected drop waits until the drop's disconnected event has been heard.
    {
        let (client, socket) = connected_fake_client(ClientOptions::default()).await;
        let status_when_heard = Arc::new(Mutex::new(Vec::<ClientStatus>::new()));
        let sw = Arc::clone(&status_when_heard);
        let c_obs = Arc::clone(&client);
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |_| {
                sw.lock().push(c_obs.status());
            }),
        );

        socket.close_with_error();
        until(|| client.status() == ClientStatus::Disconnected).await;

        let c = Arc::clone(&client);
        let next = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| client.status() == ClientStatus::Connecting).await;
        assert_eq!(*status_when_heard.lock(), vec![ClientStatus::Disconnected]);

        client.disconnect().await.expect("cleanup disconnect");
        let _ = next.await;
    }
}

/// Ports `teamspeak-js/src/client/lifecycle.test.ts` ("delivers connected after connect()
/// resolves, to a listener added then").
#[tokio::test]
async fn connected_event_is_delivered_after_connect_resolves_to_listener_added_then() {
    let (client, sockets) = make_fake_client(ClientOptions::default());
    let driver_client = Arc::clone(&client);
    let driver_sockets = Arc::clone(&sockets);
    let driver = tokio::spawn(async move {
        until(|| !driver_sockets.lock().is_empty() && driver_client.handler.lock().is_open()).await;
        {
            let mut inner = driver_client.inner.lock();
            inner.defer_events = true;
            complete_crypto_init(&mut inner.crypt);
            ClientInner::mark_connected_locked(&mut LockRef::Guarded(&mut inner));
        }
        Client::flush_deferred_events(&driver_client.inner);
    });
    client
        .connect_context()
        .connect_once(false, 1, None, None, None)
        .await
        .expect("connect ok");

    let heard = Arc::new(AtomicBool::new(false));
    let heard_c = Arc::clone(&heard);
    let _ = client.on(
        EventName::Connected,
        Arc::new(move |_| {
            heard_c.store(true, Ordering::SeqCst);
        }),
    );
    driver.await.expect("driver join");
    until(|| heard.load(Ordering::SeqCst)).await;
    assert!(heard.load(Ordering::SeqCst));

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("disconnect");
}

// ---- the goodbye & address resolution budget ----------------------------------

#[tokio::test]
async fn goodbye_waits_at_most_one_second_and_less_when_signal_aborts() {
    // 1. Waits 1 second at most even with a live (unaborted) caller signal.
    let (client, _socket) = connected_fake_client(ClientOptions::default()).await;
    let done = Arc::new(AtomicBool::new(false));
    let done_c = Arc::clone(&done);
    let c = Arc::clone(&client);
    let started1 = std::time::Instant::now();
    let leaving = tokio::spawn(async move {
        c.disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(AbortSignal::new()),
        })
        .await
        .expect("disconnect");
        done_c.store(true, Ordering::SeqCst);
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!done.load(Ordering::SeqCst));

    leaving.await.expect("join");
    assert!(done.load(Ordering::SeqCst));
    let elapsed1 = started1.elapsed();
    assert!(
        elapsed1 >= Duration::from_millis(900) && elapsed1 < Duration::from_millis(1_800),
        "expected ~1s goodbye cap, got {elapsed1:?}"
    );

    // 2. Waits less when caller signal aborts sooner.
    let (client2, _socket2) = connected_fake_client(ClientOptions::default()).await;
    let started2 = std::time::Instant::now();
    client2
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_timeout(20)),
        })
        .await
        .expect("disconnect");
    assert!(started2.elapsed() < Duration::from_millis(500));
}

#[tokio::test]
async fn custom_resolver_is_held_to_10s_budget_then_falls_back_to_address() {
    assert_eq!(
        crate::client::discovery::resolver::RESOLVE_BUDGET_MS,
        10_000
    );
    let seen = Arc::new(Mutex::new(None));
    let (client, sockets) = make_fake_client(ClientOptions {
        resolver: Some(Box::new(HangingResolver {
            seen_signal: Arc::clone(&seen),
        })),
        ..Default::default()
    });

    let started = std::time::Instant::now();
    let c = Arc::clone(&client);
    let connecting = tokio::spawn(async move {
        c.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| seen.lock().is_some()).await;
    assert!(
        !seen.lock().as_ref().expect("signal").is_aborted(),
        "resolver signal must start unaborted"
    );

    let deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    loop {
        if !sockets.lock().is_empty() && client.handler.lock().is_open() {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for 10s resolver budget fallback"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        seen.lock().as_ref().expect("signal").is_aborted(),
        "resolver signal must abort at 10s budget"
    );
    assert!(started.elapsed() >= Duration::from_secs(9));
    assert_eq!(client.status(), ClientStatus::Connecting);

    client.disconnect().await.expect("disconnect");
    assert!(matches!(
        connecting.await.expect("join"),
        Err(Error::NotConnected(_))
    ));
}

// ---- reconnect-loop.test.ts log-message & loop-lifecycle parity ---------------

#[tokio::test]
async fn reconnect_loop_logs_reconnected_and_ends_cleanly_on_manual_connect() {
    let logger = CaptureLogger::new();
    let (client, sockets) = make_fake_client(ClientOptions {
        logger: logger.clone(),
        reconnect: Some(ReconnectOptions {
            backoff: Some(PartialBackoffPolicy {
                initial_delay_ms: Some(150),
                max_delay_ms: Some(150),
                factor: Some(1.0),
                jitter: Some(0.0),
                max_attempts: Some(0),
            }),
            should_retry: None,
        }),
        ..Default::default()
    });

    let finish = |client: &Client, sock: &FakeSocket| {
        let mut crypt = {
            let mut inner = client.inner.lock();
            complete_crypto_init(&mut inner.crypt);
            client
                .handler
                .lock()
                .create_packet_sender()
                .set_crypt(inner.crypt.clone());
            inner.crypt.clone()
        };
        sock.deliver(session_packet(
            &mut crypt,
            PacketType::Command as u8,
            0x20,
            0,
            b"initserver aclid=7 virtualserver_version=3.13.7",
            0,
        ));
    };

    let c1 = Arc::clone(&client);
    let first = tokio::spawn(async move {
        c1.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| sockets.lock().len() == 1 && client.handler.lock().is_open()).await;
    finish(&client, &sockets.lock()[0].clone());
    first.await.expect("join").expect("first connect");

    // Unexpected drop -> reconnect loop sleeps 150ms.
    sockets.lock()[0].close_with_error();
    until(|| client.status() == ClientStatus::Disconnected).await;

    // Manual connect lands during the 150ms wait.
    let c2 = Arc::clone(&client);
    let by_hand = tokio::spawn(async move {
        c2.connect_context()
            .connect_once(false, 1, None, None, None)
            .await
    });
    until(|| sockets.lock().len() == 2 && client.handler.lock().is_open()).await;
    finish(&client, &sockets.lock()[1].clone());
    by_hand.await.expect("join").expect("manual connect");

    until(|| {
        logger
            .infos
            .lock()
            .iter()
            .any(|m| m.starts_with("reconnect loop ended"))
    })
    .await;
    settle().await;
    assert_eq!(sockets.lock().len(), 2);
    assert_eq!(client.status(), ClientStatus::Connected);

    client
        .disconnect_with_options(DisconnectOptions {
            reason_message: None,
            signal: Some(abort_signal_aborted()),
        })
        .await
        .expect("disconnect");
}

// ---- client/puzzle.test.ts ----------------------------------------------------

#[tokio::test]
async fn init1_puzzle_solves_asynchronously_cancels_on_abort_caps_level_and_deduplicates() {
    // 1. Solves a non-trivial RSA puzzle while the runtime continues ticking, recording level & duration.
    {
        let (client, sockets) = make_fake_client(ClientOptions::default());
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        let socket = Arc::clone(&sockets.lock()[0]);
        until(|| !socket.sent_snapshot().is_empty()).await;
        let before = socket.sent_snapshot().len();

        let ticks = Arc::new(AtomicUsize::new(0));
        let ticks_c = Arc::clone(&ticks);
        let ticker = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(2));
            loop {
                interval.tick().await;
                ticks_c.fetch_add(1, Ordering::SeqCst);
            }
        });

        socket.deliver(puzzle_step_packet(80_000));
        until(|| puzzle_of(&client.inner.lock().crypt).level != 0).await;
        ticker.abort();

        let info = puzzle_of(&client.inner.lock().crypt);
        assert_eq!(info.level, 80_000);
        assert!(info.duration_ms > 0.0);
        until(|| {
            socket.sent_snapshot()[before..]
                .iter()
                .any(|p| p.windows(12).any(|w| w == b"clientinitiv"))
        })
        .await;
        assert!(ticks.load(Ordering::SeqCst) >= 1);

        client.disconnect().await.expect("disconnect");
        let _ = connecting.await;
    }

    // 2. Stops solving promptly when caller signal aborts, and sends no answer afterwards.
    {
        let (client, sockets) = make_fake_client(ClientOptions::default());
        let controller = AbortSignal::new();
        let sig_c = controller.clone();
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, Some(&sig_c))
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        let socket = Arc::clone(&sockets.lock()[0]);
        until(|| !socket.sent_snapshot().is_empty()).await;
        let before = socket.sent_snapshot().len();

        socket.deliver(puzzle_step_packet(MAX_RSA_CHALLENGE_LEVEL));
        tokio::time::sleep(Duration::from_millis(10)).await;

        let cancelled_at = std::time::Instant::now();
        controller.abort_with_reason("caller gave up");
        let err = connecting.await.expect("join").expect_err("abort expected");
        assert_eq!(err.to_string(), "caller gave up");
        assert!(cancelled_at.elapsed() < Duration::from_millis(500));

        tokio::time::sleep(Duration::from_millis(40)).await;
        let answers = socket.sent_snapshot()[before..]
            .iter()
            .filter(|p| p.windows(12).any(|w| w == b"clientinitiv"))
            .count();
        assert_eq!(answers, 0);
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }

    // 3. Refuses a level above MAX_RSA_CHALLENGE_LEVEL with PuzzleTooHardError, solving nothing.
    {
        let (client, sockets) = make_fake_client(ClientOptions::default());
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        let socket = Arc::clone(&sockets.lock()[0]);
        until(|| !socket.sent_snapshot().is_empty()).await;
        let before = socket.sent_snapshot().len();

        socket.deliver(puzzle_step_packet(MAX_RSA_CHALLENGE_LEVEL + 1));
        let err = connecting
            .await
            .expect("join")
            .expect_err("PuzzleTooHard expected");
        assert!(matches!(
            err,
            Error::PuzzleTooHard(ref p) if p.level == MAX_RSA_CHALLENGE_LEVEL + 1
        ));
        let answers = socket.sent_snapshot()[before..]
            .iter()
            .filter(|p| p.windows(12).any(|w| w == b"clientinitiv"))
            .count();
        assert_eq!(answers, 0);
        assert_eq!(client.status(), ClientStatus::Disconnected);
    }

    // 4. Ignores duplicate and different challenges arriving while solving, emitting only one answer.
    {
        let (client, sockets) = make_fake_client(ClientOptions::default());
        let c = Arc::clone(&client);
        let connecting = tokio::spawn(async move {
            c.connect_context()
                .connect_once(false, 1, None, None, None)
                .await
        });
        until(|| !sockets.lock().is_empty() && client.handler.lock().is_open()).await;
        let socket = Arc::clone(&sockets.lock()[0]);
        until(|| !socket.sent_snapshot().is_empty()).await;
        let before = socket.sent_snapshot().len();

        socket.deliver(puzzle_step_packet(60_000));
        socket.deliver(puzzle_step_packet(60_000));
        socket.deliver(puzzle_step_packet(60_001));
        until(|| puzzle_of(&client.inner.lock().crypt).level != 0).await;
        tokio::time::sleep(Duration::from_millis(30)).await;

        let answers = socket.sent_snapshot()[before..]
            .iter()
            .filter(|p| p.windows(12).any(|w| w == b"clientinitiv"))
            .count();
        assert_eq!(answers, 1);

        client.disconnect().await.expect("disconnect");
        let _ = connecting.await;
    }
}

#[test]
fn packet_flags_unencrypted_constant_matches_wire() {
    assert_eq!(PacketFlags::Unencrypted, 0x80);
}
