//! Voice packet parsing, delivery backpressure, middleware, and whisper transmission tests.

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use crate::client::transport::PacketType;

use super::super::events::MAX_QUEUED_SERIAL_EVENTS;
use super::super::*;
use super::harness::make_voice_packet;

#[tokio::test]
async fn voice_packet_parses_seq_whisper_received_at_and_empty_tail_frame() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    client.inner.lock().unwrap().clid = 99;

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_voice_data(Arc::new(move |ev| {
        if let Event::VoiceData(vd) = ev {
            let _ = tx.send(vd);
        }
    }));

    let base = std::time::Instant::now();
    let t1 = base + Duration::from_millis(10);
    let t2 = base + Duration::from_millis(20);
    let t3 = base + Duration::from_millis(30);
    {
        let mut inner = client.inner.lock().unwrap();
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
async fn voice_data_passes_through_event_middleware() {
    struct VoiceFilterMiddleware {
        seen: Arc<Mutex<Vec<u16>>>,
        client_probe: Arc<Mutex<Option<ClientStatus>>>,
        client_ref: Arc<Mutex<Option<Arc<Client>>>>,
    }
    impl EventMiddleware for VoiceFilterMiddleware {
        fn wrap(&self, next: EventHandler) -> EventHandler {
            let seen = Arc::clone(&self.seen);
            let client_probe = Arc::clone(&self.client_probe);
            let client_ref = Arc::clone(&self.client_ref);
            Arc::new(move |ev| match ev {
                Event::VoiceData(mut vd) => {
                    if let Some(client) = client_ref.lock().unwrap().as_ref() {
                        // Synchronous client APIs lock ClientInner; this must not deadlock.
                        let _ = client.client_id();
                        let _ = client.channel_id();
                        let _ = client.clients();
                        let _ = client.channels();
                        *client_probe.lock().unwrap() = Some(client.status());
                    }
                    seen.lock().unwrap().push(vd.seq);
                    if vd.seq == 1 {
                        return;
                    }
                    vd.codec = 99;
                    next(Event::VoiceData(vd));
                }
                other => next(other),
            })
        }
    }

    let mw_seen = Arc::new(Mutex::new(Vec::new()));
    let client_probe = Arc::new(Mutex::new(None));
    let client_ref = Arc::new(Mutex::new(None));
    let mut opts = ClientOptions::default();
    opts.event_middleware.push(Box::new(VoiceFilterMiddleware {
        seen: Arc::clone(&mw_seen),
        client_probe: Arc::clone(&client_probe),
        client_ref: Arc::clone(&client_ref),
    }));
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        opts,
    ));
    *client_ref.lock().unwrap() = Some(Arc::clone(&client));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    let now = std::time::Instant::now();

    // Even before any on_voice_data listener is registered, middleware observes voiceData.
    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 10, 7, 4, &[1], now),
    );
    assert_eq!(*mw_seen.lock().unwrap(), vec![10]);
    assert_eq!(
        *client_probe.lock().unwrap(),
        Some(ClientStatus::Disconnected)
    );

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_voice_data(Arc::new(move |ev| {
        if let Event::VoiceData(vd) = ev {
            let _ = tx.send(vd);
        }
    }));

    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 1, 7, 4, &[1], now),
    );
    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 2, 7, 4, &[2], now),
    );

    let delivered = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("middleware voice event timeout")
        .expect("channel open");
    tokio::task::yield_now().await;
    assert!(rx.try_recv().is_err());
    assert_eq!(delivered.seq, 2);
    assert_eq!(delivered.codec, 99);
    assert_eq!(*mw_seen.lock().unwrap(), vec![10, 1, 2]);
    *client_ref.lock().unwrap() = None;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn voice_data_handlers_run_serially_in_arrival_order_and_drop_oldest_above_256() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    let now = std::time::Instant::now();

    let seen = Arc::new(Mutex::new(Vec::<u16>::new()));
    let active = Arc::new(AtomicBool::new(false));
    let overlapped = Arc::new(AtomicBool::new(false));
    let (entered_tx, entered_rx) = oneshot::channel();
    let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    let seen_cb = Arc::clone(&seen);
    let active_cb = Arc::clone(&active);
    let overlapped_cb = Arc::clone(&overlapped);
    let entered_tx_cb = Arc::clone(&entered_tx);
    let gate_cb = Arc::clone(&gate);
    let done_tx_cb = Arc::clone(&done_tx);
    let total = MAX_QUEUED_SERIAL_EVENTS as u16 + 44;

    client.on_voice_data(Arc::new(move |ev| {
        if active_cb.swap(true, Ordering::SeqCst) {
            overlapped_cb.store(true, Ordering::SeqCst);
        }
        if let Event::VoiceData(vd) = ev {
            if vd.seq == 0 {
                if let Some(tx) = entered_tx_cb.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                let (lock, cvar) = &*gate_cb;
                let mut open = lock.lock().unwrap();
                while !*open {
                    open = cvar.wait(open).unwrap();
                }
            }
            let mut guard = seen_cb.lock().unwrap();
            guard.push(vd.seq);
            if guard.len() == 1 + MAX_QUEUED_SERIAL_EVENTS {
                if let Some(tx) = done_tx_cb.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            }
        }
        active_cb.store(false, Ordering::SeqCst);
    }));

    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 0, 7, 4, &[1], now),
    );
    tokio::time::timeout(Duration::from_secs(1), entered_rx)
        .await
        .expect("first voice callback did not start")
        .unwrap();

    {
        let mut inner = client.inner.lock().unwrap();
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
        *lock.lock().unwrap() = true;
        cvar.notify_all();
    }

    tokio::time::timeout(Duration::from_secs(2), done_rx)
        .await
        .expect("voice serial queue did not drain")
        .ok();

    assert!(!overlapped.load(Ordering::SeqCst));
    let got = seen.lock().unwrap();
    assert_eq!(got.len(), 1 + MAX_QUEUED_SERIAL_EVENTS);
    assert_eq!(got[0], 0);
    assert_eq!(got[1], 45);
    assert_eq!(*got.last().unwrap(), total);
    assert!(got[1..].windows(2).all(|w| w[0] + 1 == w[1]));
}

#[tokio::test]
async fn send_voice_validates_connected_state_and_484_byte_frame_limit() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );

    assert!(matches!(
        client.send_voice(vec![1, 2, 3], 4),
        Err(Error::NotConnected)
    ));

    client.inner.lock().unwrap().status = ClientStatus::Connecting;
    assert!(matches!(
        client.send_voice(vec![1, 2, 3], 4),
        Err(Error::NotConnected)
    ));

    // Bind a real loopback UDP socket so PacketHandler has a live send_tx.
    let sink = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink.local_addr().unwrap().to_string();
    let socket = PacketHandler::bind_socket(&sink_addr).await.unwrap();
    client.handler.lock().unwrap().start_with_socket(socket);
    client.inner.lock().unwrap().status = ClientStatus::Connected;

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
    assert!(client.send_voice(max_frame, 4).is_ok());

    client.handler.lock().unwrap().close();
}

#[tokio::test]
async fn voice_data_session_increments_across_reconnects() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    assert_eq!(client.session(), 0);
    let sender = client.handler.lock().unwrap().create_packet_sender();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_voice_data(Arc::new(move |ev| {
        if let Event::VoiceData(vd) = ev {
            let _ = tx.send((vd.session, vd.client_id, vd.seq));
        }
    }));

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

    client.inner.lock().unwrap().handle_connection_closed(None);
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
        crate::client::crypto::generate_identity(0),
        sink_addr.clone(),
        "Bot".to_string(),
        ClientOptions::default(),
    );

    // 1. Disconnected client/handle rejects whisper and group whisper with NotConnected (even for empty targets).
    assert!(matches!(
        client.send_whisper(&[1, 2, 3], &WhisperTargets::default(), 5),
        Err(Error::NotConnected)
    ));
    assert!(matches!(
        client.send_group_whisper(
            &[1, 2, 3],
            GroupWhisperTarget::all_clients(GroupWhisperScope::AllChannels),
            5
        ),
        Err(Error::NotConnected)
    ));
    assert!(matches!(
        client
            .handle
            .send_whisper(&[1], &WhisperTargets::clients(vec![7]), 5),
        Err(Error::NotConnected)
    ));

    // 2. Connect UDP socket and mark connected to inspect transmitted wire datagrams on loopback.
    let socket = PacketHandler::bind_socket(&sink_addr).await.unwrap();
    client.handler.lock().unwrap().start_with_socket(socket);
    client.handler.lock().unwrap().set_client_id(0x0042);
    client.mark_connected();

    // Discard initial Init1 packet emitted by start_with_socket.
    let mut buf = [0u8; 4096];
    let _ = tokio::time::timeout(Duration::from_secs(1), sink.recv_from(&mut buf))
        .await
        .expect("init1 packet timeout")
        .unwrap();

    // Direct whisper via Client (channels + clients).
    client
        .send_whisper(
            &[0xde, 0xad],
            &WhisperTargets {
                clients: vec![7],
                channels: vec![12],
            },
            4,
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
            .send_group_whisper(
                &[1],
                GroupWhisperTarget {
                    target_type: GroupWhisperType::AllClients,
                    scope: GroupWhisperScope::AllChannels,
                    target_id: Some(9),
                },
                5,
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

    client.handler.lock().unwrap().close();
}
