//! Voice packet parsing, delivery backpressure, middleware, and whisper transmission tests.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::client::transport::PacketType;

use super::super::events::MAX_QUEUED_SERIAL_EVENTS;
use super::super::*;
use super::harness::make_voice_packet;

#[tokio::test]
async fn voice_packet_parses_seq_whisper_received_at_and_empty_tail_frame() {
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    let sender = client.handler.lock().create_packet_sender();
    client.inner.lock().clid = 99;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _ = client.on(
        EventName::VoiceData,
        Arc::new(move |ev| {
            if let Event::VoiceData(vd) = ev {
                let _ = tx.send(vd);
            }
        }),
    );

    let base = std::time::Instant::now();
    let t1 = base + Duration::from_millis(10);
    let t2 = base + Duration::from_millis(20);
    let t3 = base + Duration::from_millis(30);
    {
        let mut inner = client.inner.lock();
        // 1. Voice packet with audio payload
        inner.process_packet(
            &sender,
            make_voice_packet(PacketType::Voice, 0x1234, 7, 4, &[0xaa, 0xbb], t1),
        );
        // 2. VoiceWhisper packet
        inner.process_packet(
            &sender,
            make_voice_packet(PacketType::VoiceWhisper, 0xfffe, 8, 5, &[0xcc], t2),
        );
        // 3. 5-byte end-of-speech tail packet (0-byte audio data)
        inner.process_packet(
            &sender,
            make_voice_packet(PacketType::Voice, 0x1235, 7, 4, &[], t3),
        );
        // 4. Malformed (< 5 bytes) and self-echo (clid == 99) must be ignored
        inner.process_packet(
            &sender,
            Packet {
                type_flagged: (PacketType::Voice as u8)
                    | crate::client::transport::PacketFlags::Unencrypted,
                id: 0,
                client_id: 0,
                generation_id: 0,
                data: vec![0x12, 0x36, 0x00, 0x07],
                received_at: t3,
            },
        );
        inner.process_packet(
            &sender,
            make_voice_packet(PacketType::Voice, 0x1237, 99, 4, &[0xdd], t3),
        );
    }

    let mut got = Vec::new();
    for _ in 0..3 {
        let vd = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .expect("voice event timeout")
            .expect("voice channel open");
        got.push(vd);
    }
    tokio::task::yield_now().await;
    assert!(rx.try_recv().is_err());

    assert_eq!(got[0].seq, 0x1234);
    assert_eq!(got[0].client_id, 7);
    assert_eq!(got[0].codec, 4);
    assert!(!got[0].whisper);
    assert_eq!(got[0].data.as_ref(), &[0xaa, 0xbb]);
    assert_eq!(got[0].received_at, t1);

    assert_eq!(got[1].seq, 0xfffe);
    assert_eq!(got[1].client_id, 8);
    assert_eq!(got[1].codec, 5);
    assert!(got[1].whisper);
    assert_eq!(got[1].data.as_ref(), &[0xcc]);
    assert_eq!(got[1].received_at, t2);

    assert_eq!(got[2].seq, 0x1235);
    assert_eq!(got[2].client_id, 7);
    assert_eq!(got[2].codec, 4);
    assert!(!got[2].whisper);
    assert!(got[2].data.is_empty());
    assert_eq!(got[2].received_at, t3);
}

#[tokio::test]
async fn voice_data_bypasses_event_middleware_and_skips_when_unlistened() {
    struct RecordMiddleware {
        seen: Arc<Mutex<Vec<EventName>>>,
    }
    impl EventMiddleware for RecordMiddleware {
        fn wrap(&self, next: EventHandler) -> EventHandler {
            let seen = Arc::clone(&self.seen);
            Arc::new(move |ev| {
                seen.lock().push(ev.event_name());
                next(ev);
            })
        }
    }

    let mw_seen = Arc::new(Mutex::new(Vec::new()));
    let mut opts = ClientOptions::default();
    opts.event_middleware.push(Box::new(RecordMiddleware {
        seen: Arc::clone(&mw_seen),
    }));
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            opts,
        )
        .expect("valid client options"),
    );
    client.inner.lock().crypt.crypto_init_complete = true;
    let sender = client.handler.lock().create_packet_sender();
    let now = std::time::Instant::now();

    // 1. With no VoiceData listener or iterator, even with event_middleware installed, nothing runs.
    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 10, 7, 4, &[1], now),
    );
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(mw_seen.lock().is_empty());

    // 2. With both on(VoiceData) and events(VoiceData), VoiceData is delivered directly and
    //    completely bypasses event_middleware.
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _unsub = client.on(
        EventName::VoiceData,
        Arc::new(move |ev| {
            if let Event::VoiceData(vd) = ev {
                let _ = tx.send(vd);
            }
        }),
    );
    let mut iter = client.events(EventName::VoiceData, None);

    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 2, 7, 4, &[0xaa, 0xbb], now),
    );

    let delivered = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("voice listener timeout")
        .expect("channel open");
    assert_eq!(delivered.seq, 2);
    assert_eq!(delivered.codec, 4);
    assert_eq!(delivered.data.as_ref(), &[0xaa, 0xbb]);

    let iter_ev = tokio::time::timeout(Duration::from_secs(1), iter.next())
        .await
        .expect("voice iterator timeout")
        .expect("iterator ok")
        .expect("voice event");
    assert!(matches!(iter_ev, Event::VoiceData(vd) if vd.seq == 2));

    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        mw_seen.lock().is_empty(),
        "VoiceData must bypass event_middleware completely"
    );

    // 3. Server events still flow through event_middleware.
    let (poke_tx, mut poke_rx) = tokio::sync::mpsc::unbounded_channel();
    let _ = client.on(
        EventName::Poked,
        Arc::new(move |ev| {
            if let Event::Poked(p) = ev {
                let _ = poke_tx.send(p.message);
            }
        }),
    );
    client
        .inner
        .lock()
        .handle_command_lines("notifyclientpoke invokerid=3 msg=hi", &sender);
    let msg = tokio::time::timeout(Duration::from_secs(1), poke_rx.recv())
        .await
        .expect("poke timeout")
        .expect("poke open");
    assert_eq!(msg, "hi");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        *mw_seen.lock(),
        vec![EventName::Poked, EventName::Notification]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn voice_data_handlers_run_serially_in_arrival_order_and_drop_newest_above_256() {
    struct CountingWarnLogger {
        warnings: Arc<Mutex<Vec<String>>>,
    }
    impl Logger for CountingWarnLogger {
        fn debug(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
        fn info(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
        fn warn(&self, msg: &str, args: &[&dyn std::fmt::Display]) {
            let rendered = if args.is_empty() {
                msg.to_string()
            } else {
                format!("{msg}:{}", args[0])
            };
            self.warnings.lock().push(rendered);
        }
        fn error(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
    }

    let warnings = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions {
                logger: Arc::new(CountingWarnLogger {
                    warnings: Arc::clone(&warnings),
                }),
                ..ClientOptions::default()
            },
        )
        .expect("valid client options"),
    );
    let sender = client.handler.lock().create_packet_sender();
    let now = std::time::Instant::now();

    let seen = Arc::new(Mutex::new(Vec::<u16>::new()));
    let active = Arc::new(AtomicBool::new(false));
    let overlapped = Arc::new(AtomicBool::new(false));
    let (entered_tx, entered_rx) = oneshot::channel();
    let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));
    let gate = Arc::new((Mutex::new(false), parking_lot::Condvar::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    let seen_cb = Arc::clone(&seen);
    let active_cb = Arc::clone(&active);
    let overlapped_cb = Arc::clone(&overlapped);
    let entered_tx_cb = Arc::clone(&entered_tx);
    let gate_cb = Arc::clone(&gate);
    let done_tx_cb = Arc::clone(&done_tx);
    // Queue holds up to 257 waiting items (JS drops when `queue.length > 256`).
    let expected_queued = MAX_QUEUED_SERIAL_EVENTS + 1;
    let total = MAX_QUEUED_SERIAL_EVENTS as u16 + 44;

    let _ = client.on(
        EventName::VoiceData,
        Arc::new(move |ev| {
            if active_cb.swap(true, Ordering::SeqCst) {
                overlapped_cb.store(true, Ordering::SeqCst);
            }
            if let Event::VoiceData(vd) = ev {
                if vd.seq == 0 {
                    if let Some(tx) = entered_tx_cb.lock().take() {
                        let _ = tx.send(());
                    }
                    let (lock, cvar) = &*gate_cb;
                    let mut open = lock.lock();
                    while !*open {
                        cvar.wait(&mut open);
                    }
                }
                let mut guard = seen_cb.lock();
                guard.push(vd.seq);
                if guard.len() == 1 + expected_queued {
                    if let Some(tx) = done_tx_cb.lock().take() {
                        let _ = tx.send(());
                    }
                }
            }
            active_cb.store(false, Ordering::SeqCst);
        }),
    );

    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 0, 7, 4, &[1], now),
    );
    tokio::time::timeout(Duration::from_secs(1), entered_rx)
        .await
        .expect("first voice callback did not start")
        .unwrap();

    {
        let mut inner = client.inner.lock();
        for seq in 1..=total {
            inner.process_packet(
                &sender,
                make_voice_packet(PacketType::Voice, seq, 7, 4, &[1], now),
            );
        }
    }
    // Give another worker thread an opportunity to run concurrently if dispatch were not serial.
    tokio::time::sleep(Duration::from_millis(10)).await;
    {
        let (lock, cvar) = &*gate;
        *lock.lock() = true;
        cvar.notify_all();
    }

    tokio::time::timeout(Duration::from_secs(2), done_rx)
        .await
        .expect("voice serial queue did not drain")
        .ok();

    assert!(!overlapped.load(Ordering::SeqCst));
    let got = seen.lock();
    assert_eq!(got.len(), 1 + expected_queued);
    assert_eq!(got[0], 0);
    assert_eq!(got[1], 1);
    assert_eq!(*got.last().unwrap(), expected_queued as u16);
    assert!(got[1..].windows(2).all(|w| w[0] + 1 == w[1]));
    // First drop warned immediately (count 1); remaining drops buffered for the 10s flush timer.
    assert_eq!(
        *warnings.lock(),
        vec!["voice dropped: listeners are not keeping up:1".to_string()]
    );
}

#[tokio::test]
async fn send_voice_validates_connected_state_and_484_byte_frame_limit() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");

    assert!(matches!(
        client.send_voice(vec![1, 2, 3], 4),
        Err(Error::NotConnected(_))
    ));

    client.inner.lock().status = ClientStatus::Connecting;
    assert!(matches!(
        client.send_voice(vec![1, 2, 3], 4),
        Err(Error::NotConnected(_))
    ));

    // Bind a real loopback UDP socket so PacketHandler has a live send_tx.
    let sink = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink.local_addr().unwrap().to_string();
    let socket = PacketHandler::bind_socket(&sink_addr).await.unwrap();
    client.handler.lock().start_with_socket(socket);
    client.inner.lock().status = ClientStatus::Connected;

    let oversize = vec![0xabu8; crate::client::transport::MAX_VOICE_FRAME_SIZE + 1];
    assert!(matches!(
        client.send_voice(oversize, 4),
        Err(Error::VoiceFrameTooLarge {
            size: 485,
            max_size: 484
        })
    ));
    assert!(client.send_voice(Vec::new(), 4).is_ok());
    let max_frame = vec![0xcdu8; crate::client::transport::MAX_VOICE_FRAME_SIZE];
    assert!(
        client
            .send_voice_with_options(max_frame, 4, VoiceOptions::default())
            .is_ok()
    );

    client.handler.lock().close();
}

#[tokio::test]
async fn voice_data_session_increments_across_reconnects() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    assert_eq!(client.session(), 0);
    let sender = client.handler.lock().create_packet_sender();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _ = client.on(
        EventName::VoiceData,
        Arc::new(move |ev| {
            if let Event::VoiceData(vd) = ev {
                let _ = tx.send((vd.session, vd.client_id, vd.seq));
            }
        }),
    );

    client.enter_connecting_for_test();
    client.mark_connected();
    assert_eq!(client.session(), 1);
    client.process_packet_for_test(
        &sender,
        make_voice_packet(
            PacketType::Voice,
            10,
            7,
            4,
            &[1, 2],
            std::time::Instant::now(),
        ),
    );
    let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, (1, 7, 10));

    client.inner.lock().handle_connection_closed(None);
    client.enter_connecting_for_test();
    client.mark_connected();
    assert_eq!(client.session(), 2);
    client.process_packet_for_test(
        &sender,
        make_voice_packet(
            PacketType::Voice,
            10,
            7,
            4,
            &[3, 4],
            std::time::Instant::now(),
        ),
    );
    let second = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second, (2, 7, 10));
}

#[tokio::test]
async fn client_and_handle_send_whisper_and_group_whisper_enforce_state_and_targets() {
    let sink = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink.local_addr().unwrap().to_string();

    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        sink_addr.clone(),
        "Bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");

    // 1. Disconnected client/handle rejects whisper and group whisper with NotConnected (even for empty targets).
    assert!(matches!(
        client.send_whisper(&[1, 2, 3], &WhisperTargets::default(), 5),
        Err(Error::NotConnected(_))
    ));
    assert!(matches!(
        client.send_group_whisper(
            &[1, 2, 3],
            GroupWhisperTarget::all_clients(GroupWhisperScope::AllChannels),
            5
        ),
        Err(Error::NotConnected(_))
    ));
    assert!(matches!(
        client
            .handle
            .send_whisper(&[1], &WhisperTargets::clients(vec![7]), 5),
        Err(Error::NotConnected(_))
    ));

    // 2. Connect UDP socket and mark connected to inspect transmitted wire datagrams on loopback.
    let socket = PacketHandler::bind_socket(&sink_addr).await.unwrap();
    client.handler.lock().start_with_socket(socket);
    client.handler.lock().set_client_id(0x0042);
    client.enter_connecting_for_test();
    client.mark_connected();

    // Discard initial Init1 packet emitted by start_with_socket.
    let mut buf = [0u8; 4096];
    let _ = tokio::time::timeout(Duration::from_secs(1), sink.recv_from(&mut buf))
        .await
        .expect("init1 packet timeout")
        .unwrap();

    // Direct whisper via Client (channels + clients) with VoiceOptions.
    client
        .send_whisper_with_options(
            &[0xde, 0xad],
            &WhisperTargets {
                clients: vec![7],
                channels: vec![12],
            },
            4,
            VoiceOptions::default(),
        )
        .unwrap();
    let (n1, _) = tokio::time::timeout(Duration::from_secs(1), sink.recv_from(&mut buf))
        .await
        .expect("direct whisper recv timeout")
        .unwrap();
    assert_eq!(buf[8 + 4], 0x81); // VoiceWhisper (1) | Unencrypted (0x80)
    assert_eq!(u16::from_be_bytes([buf[10], buf[11]]), 0x0042);
    let payload1 = &buf[13..n1];
    assert_eq!(u16::from_be_bytes([payload1[0], payload1[1]]), 0);
    assert_eq!(payload1[2], 4);
    assert_eq!(payload1[3], 1);
    assert_eq!(payload1[4], 1);
    assert_eq!(u64::from_be_bytes(payload1[5..13].try_into().unwrap()), 12);
    assert_eq!(u16::from_be_bytes([payload1[13], payload1[14]]), 7);
    assert_eq!(&payload1[15..], &[0xde, 0xad]);

    // Group whisper validation: ServerGroup requires target_id, AllClients rejects non-zero target_id.
    assert!(
        client
            .send_group_whisper(
                &[1],
                GroupWhisperTarget {
                    target_type: GroupWhisperType::ServerGroup,
                    scope: GroupWhisperScope::AllChannels,
                    target_id: None,
                },
                5,
            )
            .is_err()
    );
    assert!(
        client
            .send_group_whisper_with_options(
                &[1],
                GroupWhisperTarget {
                    target_type: GroupWhisperType::AllClients,
                    scope: GroupWhisperScope::AllChannels,
                    target_id: Some(9),
                },
                5,
                VoiceOptions::default(),
            )
            .is_err()
    );

    // Group whisper via ClientHandle takes id=1 (previous invalid calls did not consume an id).
    client
        .handle
        .send_group_whisper(
            &[0xbe, 0xef],
            GroupWhisperTarget::server_group(GroupWhisperScope::ChannelFamily, 6),
            5,
        )
        .unwrap();
    let (n2, _) = tokio::time::timeout(Duration::from_secs(1), sink.recv_from(&mut buf))
        .await
        .expect("group whisper recv timeout")
        .unwrap();
    assert_eq!(buf[8 + 4], 0xa1); // VoiceWhisper (1) | Unencrypted (0x80) | NewProtocol (0x20)
    let payload2 = &buf[13..n2];
    assert_eq!(u16::from_be_bytes([payload2[0], payload2[1]]), 1);
    assert_eq!(payload2[2], 5);
    assert_eq!(payload2[3], GroupWhisperType::ServerGroup as u8);
    assert_eq!(payload2[4], GroupWhisperScope::ChannelFamily as u8);
    assert_eq!(u64::from_be_bytes(payload2[5..13].try_into().unwrap()), 6);
    assert_eq!(&payload2[13..], &[0xbe, 0xef]);

    client.handler.lock().close();
}
