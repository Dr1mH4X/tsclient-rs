//! Event delivery ordering, backpressure, raw notifications, and lifecycle handler tests.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use crate::client::transport::{Packet, PacketType};
use crate::core::command::parse_command;

use super::super::events::{MAX_QUEUED_SERIAL_EVENTS, VOICE_DROP_WARN_INTERVAL, VoiceDropTracker};
use super::super::*;
use super::harness::make_voice_packet;

async fn settle_event_queue() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

fn make_cmd_packet(line: &str) -> Packet {
    Packet {
        id: 0,
        client_id: 0,
        generation_id: 0,
        type_flagged: PacketType::Command as u8,
        data: line.as_bytes().to_vec(),
        received_at: std::time::Instant::now(),
    }
}

#[tokio::test]
async fn voice_and_server_events_share_single_ordered_queue_and_drop_above_256() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "bot".into(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.inner.lock().crypt.crypto_init_complete = true;
    let sender = client.handler.lock().create_packet_sender();

    let order = Arc::new(Mutex::new(Vec::<String>::new()));
    let order_v = Arc::clone(&order);
    let _u1 = client.on(
        EventName::VoiceData,
        Arc::new(move |ev| {
            if let Event::VoiceData(vd) = ev {
                order_v.lock().push(format!("v{}", vd.seq));
            }
        }),
    );
    let order_t = Arc::clone(&order);
    let _u2 = client.on(
        EventName::TextMessage,
        Arc::new(move |ev| {
            if let Event::TextMessage(msg) = ev {
                order_t.lock().push(format!("t:{}", msg.message));
            }
        }),
    );

    let now = std::time::Instant::now();
    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 1, 7, 4, &[1], now),
    );
    client.process_packet_for_test(
        &sender,
        make_cmd_packet(
            "notifytextmessage targetmode=2 msg=mid invokerid=7 invokername=A invokeruid=u",
        ),
    );
    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 2, 7, 4, &[2], now),
    );

    settle_event_queue().await;
    assert_eq!(*order.lock(), vec!["v1", "t:mid", "v2"]);

    // Fill the shared queue above MAX_QUEUED_SERIAL_EVENTS without yielding: newest voice frames drop.
    order.lock().clear();
    let total = MAX_QUEUED_SERIAL_EVENTS as u16 + 44;
    for seq in 0..total {
        client.process_packet_for_test(
            &sender,
            make_voice_packet(PacketType::Voice, seq, 7, 4, &[1], now),
        );
    }
    settle_event_queue().await;
    let recorded = order.lock().clone();
    assert_eq!(recorded.len(), MAX_QUEUED_SERIAL_EVENTS + 1);
    assert_eq!(recorded.first().map(String::as_str), Some("v0"));
    assert_eq!(
        recorded.last().map(String::as_str),
        Some(format!("v{MAX_QUEUED_SERIAL_EVENTS}").as_str())
    );
}

#[tokio::test]
async fn incoming_channel_subscriber_reads_client_state_without_deadlock() {
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".into(),
            "bot".into(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.clid = 42;
    }
    let sender = client.handler.lock().create_packet_sender();

    let seen = Arc::new(Mutex::new(Vec::<(String, ClientStatus, i32)>::new()));
    let client_cb = Arc::clone(&client);
    let seen_cb = Arc::clone(&seen);
    let _sub = crate::incoming_channel().subscribe(move |trace: &crate::IncomingTrace| {
        seen_cb.lock().push((
            trace.command.clone(),
            client_cb.status(),
            client_cb.client_id(),
        ));
    });

    client.process_packet_for_test(
        &sender,
        make_cmd_packet(
            "notifytextmessage targetmode=2 msg=hi invokerid=7 invokername=A invokeruid=u",
        ),
    );

    let recorded = seen.lock().clone();
    assert_eq!(
        recorded,
        vec![("notifytextmessage".to_string(), ClientStatus::Connected, 42)]
    );
}

#[tokio::test]
async fn event_listener_and_middleware_panics_rethrow_asynchronously() {
    struct DropProbe(Arc<AtomicBool>);
    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let listener_dropped = Arc::new(AtomicBool::new(false));
    let mw_dropped = Arc::new(AtomicBool::new(false));
    let after_listener = Arc::new(AtomicBool::new(false));

    struct PanicOnMsgMiddleware(Arc<AtomicBool>);
    impl EventMiddleware for PanicOnMsgMiddleware {
        fn wrap(&self, next: EventHandler) -> EventHandler {
            let dropped = Arc::clone(&self.0);
            Arc::new(move |event| {
                if matches!(&event, Event::TextMessage(m) if m.message == "mw_boom") {
                    std::panic::panic_any(DropProbe(Arc::clone(&dropped)));
                }
                next(event);
            })
        }
    }

    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "bot".into(),
        ClientOptions {
            event_middleware: vec![Box::new(PanicOnMsgMiddleware(Arc::clone(&mw_dropped)))],
            ..Default::default()
        },
    )
    .expect("valid client options");
    client.inner.lock().crypt.crypto_init_complete = true;
    let sender = client.handler.lock().create_packet_sender();

    let listener_dropped_cb = Arc::clone(&listener_dropped);
    let _u1 = client.on(
        EventName::TextMessage,
        Arc::new(move |ev| {
            if matches!(&ev, Event::TextMessage(m) if m.message == "listener_boom") {
                std::panic::panic_any(DropProbe(Arc::clone(&listener_dropped_cb)));
            }
        }),
    );
    let after_cb = Arc::clone(&after_listener);
    let _u2 = client.on(
        EventName::TextMessage,
        Arc::new(move |ev| {
            if matches!(&ev, Event::TextMessage(m) if m.message == "listener_boom") {
                after_cb.store(true, Ordering::SeqCst);
            }
        }),
    );

    client.process_packet_for_test(
        &sender,
        make_cmd_packet(
            "notifytextmessage targetmode=2 msg=listener_boom invokerid=7 invokername=A invokeruid=u",
        ),
    );
    client.process_packet_for_test(
        &sender,
        make_cmd_packet(
            "notifytextmessage targetmode=2 msg=mw_boom invokerid=7 invokername=A invokeruid=u",
        ),
    );

    settle_event_queue().await;
    assert!(
        after_listener.load(Ordering::SeqCst),
        "subsequent listener must still receive event after prior listener panics"
    );
    assert!(
        listener_dropped.load(Ordering::SeqCst),
        "listener panic payload must be rethrown on a spawned task"
    );
    assert!(
        mw_dropped.load(Ordering::SeqCst),
        "middleware panic payload must be rethrown on a spawned task"
    );
}

#[tokio::test]
async fn ordered_events_preserve_cross_type_fifo_survive_panic_and_avoid_deadlock() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.clid = 1;
        inner.view.write().set_self_id(1);
        inner.view.write().collect_channel(ChannelInfo {
            id: 1,
            name: "Lobby".into(),
            ..ChannelInfo::default()
        });
        inner.view.write().finish();
    }

    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let panic_once = Arc::new(AtomicUsize::new(0));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    // Each callback calls client.view().clients() / client.view().channels() / client.view().status() synchronously to prove there is no deadlock.
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        let panic_once = Arc::clone(&panic_once);
        let _ = client.on(
            EventName::ChannelCreated,
            Arc::new(move |ev| {
                if let Event::ChannelCreated(c) = ev {
                    let count = probe.view().channels().len();
                    log.lock()
                        .push(format!("ch_created:{}:{count}", c.channel_id));
                    if panic_once.fetch_add(1, Ordering::SeqCst) == 0 {
                        panic!("intentional panic inside ordered dispatcher");
                    }
                }
            }),
        );
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        let _ = client.on(
            EventName::ClientEnter,
            Arc::new(move |ev| {
                if let Event::ClientEnter(e) = ev {
                    let present = probe.view().client(e.client.id).is_some();
                    log.lock().push(format!("enter:{}:{present}", e.client.id));
                }
            }),
        );
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        let _ = client.on(
            EventName::ClientMoved,
            Arc::new(move |ev| {
                if let Event::ClientMoved(m) = ev {
                    let _ = probe.view().clients();
                    log.lock().push(format!(
                        "move:{}:{}->{}",
                        m.id,
                        m.from_channel_id.unwrap_or(0),
                        m.target_channel_id
                    ));
                }
            }),
        );
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        let _ = client.on(
            EventName::ClientUpdated,
            Arc::new(move |ev| {
                if let Event::ClientUpdated(u) = ev {
                    let _ = probe.view().self_client();
                    let _ = probe.view().status();
                    log.lock().push(format!("update:{}", u.id));
                }
            }),
        );
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        let _ = client.on(
            EventName::ClientLeave,
            Arc::new(move |ev| {
                if let Event::ClientLeave(l) = ev {
                    let present = probe.view().client(l.id).is_some();
                    log.lock().push(format!("leave:{}:{present}", l.id));
                }
            }),
        );
    }
    {
        let log = Arc::clone(&log);
        let done_tx = Arc::clone(&done_tx);
        let _ = client.on(
            EventName::ViewChanged,
            Arc::new(move |ev| {
                if let Event::ViewChanged(v) = ev {
                    log.lock().push(format!("view_changed:{}", v.revision));
                    if let Some(tx) = done_tx.lock().take() {
                        let _ = tx.send(());
                    }
                }
            }),
        );
    }

    // Interleave channel and client events inside one receive batch.
    client.inner.lock().handle_command_lines(
        "notifychannelcreated cid=2 cpid=0 channel_order=1 channel_name=Room\\s2 invokerid=1\n\
         notifycliententerview cfid=0 ctid=1 reasonid=0 clid=30 client_nickname=Bob\n\
         notifyclientmoved clid=30 ctid=2 reasonid=0\n\
         notifyclientupdated clid=30 client_nickname=Bobby\n\
         notifyclientleftview clid=30 cfid=2 ctid=0 reasonid=8",
        &sender,
    );

    tokio::time::timeout(Duration::from_secs(2), done_rx)
        .await
        .expect("ordered queue did not finish after panic")
        .expect("done channel");

    let entries = log.lock().clone();
    assert_eq!(entries.len(), 6);
    assert_eq!(entries[0], "ch_created:2:2");
    assert!(entries[1].starts_with("enter:30:"));
    assert_eq!(entries[2], "move:30:1->2");
    assert_eq!(entries[3], "update:30");
    assert_eq!(entries[4], "leave:30:false");
    assert!(entries[5].starts_with("view_changed:"));
}

#[tokio::test]
async fn plugin_command_dispatches_event() {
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
    client.inner.lock().crypt.crypto_init_complete = true;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _ = client.on(
        EventName::PluginCommand,
        Arc::new(move |event| {
            if let Event::PluginCommand(ref ev) = event {
                let _ = tx.send(ev.clone());
            }
        }),
    );

    client.inner.lock().handle_command_str(
        "notifyplugincmd name=my_plugin data=hello\\sworld invokerid=42 invokername=Alice invokeruid=abc123=",
        &sender,
    );

    let received = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timeout waiting for plugin command event")
        .expect("event received");

    assert_eq!(received.name, "my_plugin");
    assert_eq!(received.data, "hello world");
    assert_eq!(received.invoker_id, 42);
    assert_eq!(received.invoker_name, "Alice");
    assert_eq!(received.invoker_uid, "abc123=");
}

#[tokio::test]
async fn channel_notifications_dispatch_typed_events() {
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
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        let mut view = inner.view.write();
        view.reset();
        view.finish();
    }
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let (notif_tx, mut notif_rx) = tokio::sync::mpsc::unbounded_channel();
    for name in [
        EventName::ChannelCreated,
        EventName::ChannelEdited,
        EventName::ChannelMoved,
        EventName::ChannelDeleted,
        EventName::ChannelDescriptionChanged,
        EventName::ChannelPasswordChanged,
    ] {
        let tx = tx.clone();
        let _ = client.on(
            name,
            Arc::new(move |event| {
                let _ = tx.send(event);
            }),
        );
    }
    let _ = client.on(
        EventName::Notification,
        Arc::new(move |event| {
            if let Event::Notification(n) = event {
                let _ = notif_tx.send(n);
            }
        }),
    );

    let lines = [
        "notifychannelcreated cid=5 cpid=0 channel_order=0 channel_name=Room\\sA channel_flag_password=1 invokerid=3 invokername=Alice invokeruid=u1=",
        "notifychanneledited cid=5 reasonid=10 invokerid=3 invokername=Alice invokeruid=u1= channel_name=Room\\sB",
        "notifychanneledited cid=5 reasonid=9 channel_description=answer",
        "notifychannelmoved cid=5 cpid=0 order=0 reasonid=1 invokerid=3 invokername=Alice invokeruid=u1=",
        "notifychanneldescriptionchanged cid=5",
        "notifychannelpasswordchanged cid=5",
        "notifychanneldeleted cid=5 invokerid=0 invokername=Server invokeruid",
    ];
    let mut events = Vec::new();
    for (idx, line) in lines.iter().enumerate() {
        client.inner.lock().handle_command_str(line, &sender);
        if idx == 0 {
            let created_ch = client.view().channel(5).expect("channel 5 in live view");
            assert_eq!(created_ch.name, "Room A");
            assert!(created_ch.has_password);
        } else if idx == 1 {
            let edited_ch = client
                .view()
                .channel(5)
                .expect("edited channel 5 in live view");
            assert_eq!(edited_ch.name, "Room B");
            assert!(edited_ch.has_password);
        }
        // Each kind has its own serial queue; wait per line to keep the order.
        if !line.contains("reasonid=9") {
            let event = tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("timeout waiting for channel event")
                .expect("event received");
            events.push(event);
        }
    }

    match &events[0] {
        Event::ChannelCreated(ev) => {
            assert_eq!(ev.channel_id, 5);
            assert_eq!(ev.parent_id, 0);
            assert_eq!(ev.changes.name.as_deref(), Some("Room A"));
            assert_eq!(ev.changes.has_password, Some(true));
            assert_eq!(ev.changes.parent_id, Some(0));
            assert_eq!(ev.invoker_id, 3);
            assert_eq!(ev.invoker_name, "Alice");
            assert_eq!(ev.invoker_uid, "u1=");
        }
        other => panic!("expected ChannelCreated, got {other:?}"),
    }
    match &events[1] {
        Event::ChannelEdited(ev) => {
            assert_eq!(ev.channel_id, 5);
            assert_eq!(ev.reason_id, 10);
            assert_eq!(ev.changes.name.as_deref(), Some("Room B"));
            assert_eq!(ev.changes.topic, None);
        }
        other => panic!("expected ChannelEdited, got {other:?}"),
    }
    match &events[2] {
        Event::ChannelMoved(ev) => {
            assert_eq!((ev.channel_id, ev.parent_id, ev.order), (5, 0, 0));
            assert_eq!(ev.reason_id, 1);
        }
        other => panic!("expected ChannelMoved, got {other:?}"),
    }
    assert!(matches!(
        &events[3],
        Event::ChannelDescriptionChanged(ev) if ev.channel_id == 5
    ));
    assert!(matches!(
        &events[4],
        Event::ChannelPasswordChanged(ev) if ev.channel_id == 5
    ));
    match &events[5] {
        Event::ChannelDeleted(ev) => {
            assert_eq!(ev.channel_id, 5);
            assert_eq!(ev.invoker_id, 0);
            assert_eq!(ev.invoker_name, "Server");
            let previous = ev.previous.as_ref().expect("record before deletion");
            assert_eq!(previous.name, "Room B");
        }
        other => panic!("expected ChannelDeleted, got {other:?}"),
    }
    assert!(client.view().channels().is_empty());

    // Catch-all Notification receives every notify* row, including the channelgetdescription answer (reasonid=9).
    let mut notifs = Vec::new();
    for _ in 0..lines.len() {
        notifs.push(
            tokio::time::timeout(Duration::from_secs(1), notif_rx.recv())
                .await
                .expect("timeout waiting for catch-all notification")
                .expect("notification received"),
        );
    }
    assert_eq!(notifs[2].name, "notifychanneledited");
    assert_eq!(
        notifs[2].params.get("reasonid").map(String::as_str),
        Some("9")
    );
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(notif_rx.try_recv().is_err());
}

#[tokio::test]
async fn stream_signaling_and_multi_item_notifications_dispatch_catch_all_notification() {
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
    client.inner.lock().crypt.crypto_init_complete = true;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let _ = client.on(
        EventName::Notification,
        Arc::new(move |event| {
            if let Event::Notification(n) = event {
                let _ = tx.send(n);
            }
        }),
    );

    let sdp = "v=0\r\no=- 98765 2 IN IP4 127.0.0.1\r\ns=-\r\nm=video 9 UDP/TLS/RTP/SAVPF 96\r\na=mid:0\r\n";
    let json_payload = format!(
        r#"{{"cmd":"joinResponse","args":{{"decision":1,"offer":"{}"}}}}"#,
        sdp
    );
    let wire_line = crate::core::command::build_command_ordered(
        "notifystreamsignaling",
        &[("id", "stream-42"), ("clid", "7"), ("json", &json_payload)],
    );

    client
        .inner
        .lock()
        .handle_command_lines(&wire_line, &sender);

    let notif = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timeout waiting for notification")
        .expect("notification received");

    assert_eq!(notif.name, "notifystreamsignaling");
    assert_eq!(
        notif.params.get("id").map(String::as_str),
        Some("stream-42")
    );
    assert_eq!(notif.params.get("clid").map(String::as_str), Some("7"));
    assert_eq!(
        notif.params.get("json").map(String::as_str),
        Some(json_payload.as_str())
    );

    // Multi-item notification separated by `|` delivers one Notification per row.
    client.inner.lock().handle_command_lines(
        "notifystreaminfo id=s1 clid=10 name=Desktop\\sOne audio=1|id=s2 clid=11 name=Desktop\\sTwo audio=0",
        &sender,
    );

    let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timeout waiting for first row notification")
        .expect("first row received");
    let second = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timeout waiting for second row notification")
        .expect("second row received");

    assert_eq!(first.name, "notifystreaminfo");
    assert_eq!(first.params.get("id").map(String::as_str), Some("s1"));
    assert_eq!(first.params.get("clid").map(String::as_str), Some("10"));
    assert_eq!(
        first.params.get("name").map(String::as_str),
        Some("Desktop One")
    );
    assert_eq!(first.params.get("audio").map(String::as_str), Some("1"));
    assert_eq!(second.name, "notifystreaminfo");
    assert_eq!(second.params.get("id").map(String::as_str), Some("s2"));
    assert_eq!(second.params.get("clid").map(String::as_str), Some("11"));
    assert_eq!(
        second.params.get("name").map(String::as_str),
        Some("Desktop Two")
    );
    assert_eq!(second.params.get("audio").map(String::as_str), Some("0"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_event_dispatcher_is_unbounded_above_8192_and_preserves_done_order() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");

    let (entered_tx, entered_rx) = oneshot::channel();
    let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));
    let gate = Arc::new((Mutex::new(false), parking_lot::Condvar::new()));
    let disconnected_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen_msgs = Arc::new(Mutex::new(Vec::<usize>::new()));
    let (all_done_tx, all_done_rx) = oneshot::channel();
    let all_done_tx = Arc::new(Mutex::new(Some(all_done_tx)));
    let total_msgs: usize = 9_000;

    {
        let entered_tx = Arc::clone(&entered_tx);
        let gate = Arc::clone(&gate);
        let _ = client.on(
            EventName::Poked,
            Arc::new(move |_| {
                if let Some(tx) = entered_tx.lock().take() {
                    let _ = tx.send(());
                }
                let (lock, cvar) = &*gate;
                let mut open = lock.lock();
                while !*open {
                    cvar.wait(&mut open);
                }
            }),
        );
    }
    {
        let disconnected_ran = Arc::clone(&disconnected_ran);
        let seen_msgs = Arc::clone(&seen_msgs);
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |_| {
                assert!(
                    seen_msgs.lock().is_empty(),
                    "Disconnected must run before the 9000 trailing TextMessages"
                );
                disconnected_ran.store(true, Ordering::SeqCst);
            }),
        );
    }
    {
        let seen_msgs = Arc::clone(&seen_msgs);
        let all_done_tx = Arc::clone(&all_done_tx);
        let _ = client.on(
            EventName::TextMessage,
            Arc::new(move |ev| {
                if let Event::TextMessage(m) = ev {
                    let idx: usize = m.message.parse().expect("numeric message index");
                    let mut guard = seen_msgs.lock();
                    guard.push(idx);
                    if guard.len() == total_msgs {
                        if let Some(tx) = all_done_tx.lock().take() {
                            let _ = tx.send(());
                        }
                    }
                }
            }),
        );
    }

    // Block the drain task on delivery #0 (Poked).
    client.inner.lock().dispatch_event(Event::Poked(PokeEvent {
        invoker_name: "A".into(),
        invoker_uid: "u".into(),
        invoker_id: 1,
        message: "gate".into(),
    }));
    tokio::time::timeout(Duration::from_secs(1), entered_rx)
        .await
        .expect("gate poke did not start")
        .unwrap();

    // Enqueue Disconnected (with done waiter) followed by 9,000 TextMessages (> old 8192 cap).
    let mut done_rx = {
        let mut inner = client.inner.lock();
        let rx = inner
            .emit_disconnected(DisconnectedEvent {
                error: None,
                will_reconnect: false,
            })
            .expect("async done_rx");
        for i in 0..total_msgs {
            inner.dispatch_event(Event::TextMessage(TextMessage {
                invoker_name: "A".into(),
                invoker_uid: "u".into(),
                message: i.to_string(),
                invoker_groups: None,
                target_mode: 2,
                target_id: 0,
                invoker_id: 1,
            }));
        }
        rx
    };

    // With an unbounded queue, Disconnected was NOT evicted and done_rx has NOT fired early.
    assert!(
        !*done_rx.borrow(),
        "done waiter must not fire early while Disconnected is still queued behind >8192 items"
    );
    assert!(!disconnected_ran.load(Ordering::SeqCst));

    // Release the gate and confirm every single event is delivered in order.
    {
        let (lock, cvar) = &*gate;
        *lock.lock() = true;
        cvar.notify_all();
    }

    tokio::time::timeout(Duration::from_secs(5), all_done_rx)
        .await
        .expect("9000 messages did not drain")
        .unwrap();
    while !*done_rx.borrow() {
        if done_rx.changed().await.is_err() {
            break;
        }
    }
    assert!(disconnected_ran.load(Ordering::SeqCst));
    assert!(*done_rx.borrow());
    let msgs = seen_msgs.lock();
    assert_eq!(msgs.len(), total_msgs);
    assert!(msgs.iter().enumerate().all(|(idx, &val)| idx == val));
}

#[tokio::test]
async fn event_middleware_chain_is_prebuilt_and_double_next_dispatches_both() {
    struct DuplicateTextMiddleware {
        wrap_calls: Arc<AtomicUsize>,
        client_ref: Arc<Mutex<Option<Arc<Client>>>>,
        status_seen: Arc<Mutex<Vec<ClientStatus>>>,
    }
    impl EventMiddleware for DuplicateTextMiddleware {
        fn wrap(&self, next: EventHandler) -> EventHandler {
            self.wrap_calls.fetch_add(1, Ordering::SeqCst);
            let client_ref = Arc::clone(&self.client_ref);
            let status_seen = Arc::clone(&self.status_seen);
            Arc::new(move |ev| {
                if let Some(client) = client_ref.lock().as_ref() {
                    // Middleware runs without holding ClientInner lock, so client queries never deadlock.
                    let _ = client.client_id();
                    status_seen.lock().push(client.status());
                }
                match ev {
                    Event::TextMessage(mut msg) => {
                        let mut second = msg.clone();
                        msg.message = format!("{}:first", msg.message);
                        second.message = format!("{}:second", second.message);
                        next(Event::TextMessage(msg));
                        next(Event::TextMessage(second));
                    }
                    other => next(other),
                }
            })
        }
    }

    let wrap_calls = Arc::new(AtomicUsize::new(0));
    let client_ref = Arc::new(Mutex::new(None));
    let status_seen = Arc::new(Mutex::new(Vec::new()));
    let mut opts = ClientOptions::default();
    opts.event_middleware
        .push(Box::new(DuplicateTextMiddleware {
            wrap_calls: Arc::clone(&wrap_calls),
            client_ref: Arc::clone(&client_ref),
            status_seen: Arc::clone(&status_seen),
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
    assert_eq!(
        wrap_calls.load(Ordering::SeqCst),
        1,
        "event middleware chain must be built once at construction"
    );
    *client_ref.lock() = Some(Arc::clone(&client));
    client.inner.lock().crypt.crypto_init_complete = true;
    client.inner.lock().status = ClientStatus::Connected;
    let sender = client.handler.lock().create_packet_sender();

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let _ = client.on(
        EventName::TextMessage,
        Arc::new(move |ev| {
            if let Event::TextMessage(m) = ev {
                let _ = tx.send(m.message);
            }
        }),
    );

    client.inner.lock().handle_command_lines(
        "notifytextmessage targetmode=2 msg=alpha invokerid=1 invokername=A invokeruid=u1=\n\
         notifytextmessage targetmode=2 msg=beta invokerid=1 invokername=A invokeruid=u1=",
        &sender,
    );

    let mut received = Vec::new();
    for _ in 0..4 {
        received.push(
            tokio::time::timeout(Duration::from_secs(1), rx.recv())
                .await
                .expect("duplicated text message timeout")
                .expect("channel open"),
        );
    }
    assert_eq!(
        received,
        vec!["alpha:first", "alpha:second", "beta:first", "beta:second"]
    );
    assert_eq!(
        wrap_calls.load(Ordering::SeqCst),
        1,
        "dispatching multiple events must reuse the pre-built chain"
    );
    assert!(
        status_seen
            .lock()
            .iter()
            .all(|&s| s == ClientStatus::Connected)
    );
    *client_ref.lock() = None;
}

#[tokio::test]
async fn voice_drop_tracker_flushes_buffered_drops_after_timer_and_on_session_end() {
    struct DropCountLogger {
        counts: Arc<Mutex<Vec<u64>>>,
    }
    impl Logger for DropCountLogger {
        fn debug(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
        fn info(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
        fn warn(&self, msg: &str, args: &[&dyn std::fmt::Display]) {
            if msg.starts_with("voice dropped")
                && let Some(arg) = args.first()
                && let Ok(n) = arg.to_string().parse::<u64>()
            {
                self.counts.lock().push(n);
            }
        }
        fn error(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
    }

    assert_eq!(VOICE_DROP_WARN_INTERVAL, Duration::from_secs(10));

    // Part A: Burst inside the summary window flushes automatically when the timer expires,
    // even if no further voice drops arrive.
    {
        let counts = Arc::new(Mutex::new(Vec::new()));
        let logger: Arc<dyn Logger> = Arc::new(DropCountLogger {
            counts: Arc::clone(&counts),
        });
        let tracker = VoiceDropTracker::with_interval(logger, Duration::from_millis(80));

        for _ in 0..5 {
            tracker.record();
        }
        assert_eq!(*counts.lock(), vec![1]);

        tokio::time::sleep(Duration::from_millis(30)).await;
        assert_eq!(*counts.lock(), vec![1]);

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(*counts.lock(), vec![1, 4]);
    }

    // Part B: Flushing on session end emits remaining drops immediately and cancels the pending timer.
    {
        let counts = Arc::new(Mutex::new(Vec::new()));
        let logger: Arc<dyn Logger> = Arc::new(DropCountLogger {
            counts: Arc::clone(&counts),
        });
        let tracker = VoiceDropTracker::with_interval(logger, Duration::from_millis(80));

        for _ in 0..4 {
            tracker.record();
        }
        assert_eq!(*counts.lock(), vec![1]);

        tracker.flush();
        assert_eq!(*counts.lock(), vec![1, 3]);

        tokio::time::sleep(Duration::from_millis(120)).await;
        assert_eq!(*counts.lock(), vec![1, 3]);
    }

    // Part C: Dropping the tracker cancels the pending timer without logging after drop.
    {
        let counts = Arc::new(Mutex::new(Vec::new()));
        let logger: Arc<dyn Logger> = Arc::new(DropCountLogger {
            counts: Arc::clone(&counts),
        });
        let tracker = VoiceDropTracker::with_interval(logger, Duration::from_millis(60));
        tracker.record();
        tracker.record();
        assert_eq!(*counts.lock(), vec![1]);
        drop(tracker);

        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(*counts.lock(), vec![1]);
    }
}

#[tokio::test]
async fn connection_info_request_sends_setconnectioninfo_and_emits_notification() {
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.set_test_line_sink(move |line: String| {
        let _ = cmd_tx.send(line);
        Box::pin(async { Ok(()) })
    });
    let (notif_tx, mut notif_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let _ = client.on(
        EventName::Notification,
        Arc::new(move |event| {
            if let Event::Notification(n) = event {
                let _ = notif_tx.send(n.name);
            }
        }),
    );

    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.mock_transport = true;
        inner.handle_command_str("notifyconnectioninforequest", &sender);
    }

    let sent = tokio::time::timeout(Duration::from_secs(1), cmd_rx.recv())
        .await
        .expect("timeout waiting for setconnectioninfo")
        .expect("setconnectioninfo sent");
    let parsed = parse_command(&sent).expect("valid setconnectioninfo command");
    assert_eq!(parsed.name, "setconnectioninfo");
    assert_eq!(parsed.params["connection_packets_sent_control"], "0");
    assert_eq!(parsed.params["connection_bytes_received_speech"], "0");
    assert!(!parsed.params.contains_key("connection_ping"));
    assert!(!sent.contains("packetloss"));

    let notif_name = tokio::time::timeout(Duration::from_secs(1), notif_rx.recv())
        .await
        .expect("timeout waiting for notification")
        .expect("notification received");
    assert_eq!(notif_name, "notifyconnectioninforequest");
}

#[tokio::test]
async fn connection_info_request_is_ignored_when_not_connected() {
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.set_test_line_sink(move |line: String| {
        let _ = cmd_tx.send(line);
        Box::pin(async { Ok(()) })
    });

    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_str("notifyconnectioninforequest", &sender);
    }

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(cmd_rx.try_recv().is_err());
}

#[tokio::test]
async fn serial_event_handler_drops_captured_resources_when_client_drops() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let sender = client.handler.lock().create_packet_sender();
    let resource = Arc::new(());
    let weak_resource = Arc::downgrade(&resource);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

    let _ = client.on(
        EventName::VoiceData,
        Arc::new(move |ev| {
            let _keep = &resource;
            if let Event::VoiceData(vd) = ev {
                let _ = tx.send(vd.seq);
            }
        }),
    );

    client.process_packet_for_test(
        &sender,
        make_voice_packet(PacketType::Voice, 1, 7, 4, &[1], std::time::Instant::now()),
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap(),
        Some(1)
    );
    assert!(weak_resource.upgrade().is_some());

    drop(client);
    for _ in 0..20 {
        if weak_resource.upgrade().is_none() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(weak_resource.upgrade().is_none());
}

#[tokio::test]
async fn lifecycle_handlers_persist_across_reconnects_in_causal_order() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();

    let log_conn = Arc::clone(&log);
    let tx_conn = done_tx.clone();
    let _ = client.on(
        EventName::Connected,
        Arc::new(move |_| {
            log_conn.lock().push("connected");
            let _ = tx_conn.send(());
        }),
    );
    let log_disc = Arc::clone(&log);
    let _ = client.on(
        EventName::Disconnected,
        Arc::new(move |_| {
            log_disc.lock().push("disconnected");
            let _ = done_tx.send(());
        }),
    );

    client.enter_connecting_for_test();
    client.mark_connected();
    client.inner.lock().handle_connection_closed(None);
    client.enter_connecting_for_test();
    client.mark_connected();
    client.inner.lock().handle_connection_closed(None);

    for _ in 0..4 {
        tokio::time::timeout(Duration::from_secs(1), done_rx.recv())
            .await
            .expect("lifecycle timeout")
            .expect("channel open");
    }
    assert_eq!(
        *log.lock(),
        vec!["connected", "disconnected", "connected", "disconnected"]
    );
}

#[tokio::test]
async fn client_chat_composing_and_closed_dispatch_in_order_and_fallback_on_clid_zero() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.inner.lock().crypt.crypto_init_complete = true;
    let sender = client.handler.lock().create_packet_sender();

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let tx_comp = tx.clone();
    let _ = client.on(
        EventName::ClientChatComposing,
        Arc::new(move |ev| {
            if let Event::ClientChatComposing(e) = ev {
                let _ = tx_comp.send(format!("composing:{}:{}", e.client_id, e.uid));
            }
        }),
    );
    let tx_closed = tx.clone();
    let _ = client.on(
        EventName::ClientChatClosed,
        Arc::new(move |ev| {
            if let Event::ClientChatClosed(e) = ev {
                let _ = tx_closed.send(format!("closed:{}:{}", e.client_id, e.uid));
            }
        }),
    );
    let (notif_tx, mut notif_rx) = tokio::sync::mpsc::unbounded_channel::<(String, String)>();
    let _ = client.on(
        EventName::Notification,
        Arc::new(move |ev| {
            if let Event::Notification(n) = ev {
                let clid = n.params.get("clid").cloned().unwrap_or_default();
                let _ = notif_tx.send((n.name, clid));
            }
        }),
    );

    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifyclientchatcomposing clid=12 cluid=uid12=\n\
             notifyclientchatclosed clid=12 cluid=uid12=\n\
             notifyclientchatcomposing clid=0 cluid=bad=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner);

    let first = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first, "composing:12:uid12=");
    assert_eq!(second, "closed:12:uid12=");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(rx.try_recv().is_err(), "clid=0 must not emit typed event");

    let mut notifs = Vec::new();
    for _ in 0..3 {
        notifs.push(
            tokio::time::timeout(Duration::from_secs(1), notif_rx.recv())
                .await
                .unwrap()
                .unwrap(),
        );
    }
    assert_eq!(
        notifs,
        vec![
            ("notifyclientchatcomposing".to_string(), "12".to_string()),
            ("notifyclientchatclosed".to_string(), "12".to_string()),
            ("notifyclientchatcomposing".to_string(), "0".to_string()),
        ]
    );
}

#[tokio::test]
async fn on_once_unsubscribe_events_iterator_and_catch_all_notification() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "bot".into(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let sender = client.handler.lock().create_packet_sender();
    client.inner.lock().crypt.crypto_init_complete = true;
    client.inner.lock().status = ClientStatus::Connected;

    let order = Arc::new(Mutex::new(Vec::<String>::new()));
    let order_msg = Arc::clone(&order);
    let unsub_msg = client.on(
        EventName::TextMessage,
        Arc::new(move |ev| {
            if let Event::TextMessage(m) = ev {
                order_msg.lock().push(format!("typed:{}", m.message));
            }
        }),
    );
    let order_notif = Arc::clone(&order);
    let _unsub_notif = client.on(
        EventName::Notification,
        Arc::new(move |ev| {
            if let Event::Notification(n) = ev {
                order_notif.lock().push(format!("notif:{}", n.name));
            }
        }),
    );

    let once_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let once_count_c = Arc::clone(&once_count);
    let _once_unsub = client.once(
        EventName::TextMessage,
        Arc::new(move |_| {
            once_count_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }),
    );

    let mut iter = client.events(EventName::TextMessage, None);

    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifytextmessage targetmode=2 msg=first invokerid=1 invokername=A invokeruid=u1=\n\
             notifytextmessage targetmode=2 msg=second invokerid=1 invokername=A invokeruid=u1=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner);

    let first = tokio::time::timeout(Duration::from_secs(1), iter.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let second = tokio::time::timeout(Duration::from_secs(1), iter.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(first, Event::TextMessage(ref m) if m.message == "first"));
    assert!(matches!(second, Event::TextMessage(ref m) if m.message == "second"));
    assert_eq!(once_count.load(std::sync::atomic::Ordering::SeqCst), 1);

    // Typed event precedes catch-all Notification in strict FIFO order.
    assert_eq!(
        *order.lock(),
        vec![
            "typed:first",
            "notif:notifytextmessage",
            "typed:second",
            "notif:notifytextmessage",
        ]
    );

    // Unsubscribe stops further textMessage deliveries.
    unsub_msg.unsubscribe();
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifytextmessage targetmode=2 msg=third invokerid=1 invokername=A invokeruid=u1=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner);

    let third = tokio::time::timeout(Duration::from_secs(1), iter.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(third, Event::TextMessage(ref m) if m.message == "third"));
    assert_eq!(
        *order.lock(),
        vec![
            "typed:first",
            "notif:notifytextmessage",
            "typed:second",
            "notif:notifytextmessage",
            "notif:notifytextmessage",
        ]
    );

    // Disconnecting ends the non-disconnected EventIterator cleanly with Ok(None).
    {
        let mut inner = client.inner.lock();
        inner.handle_connection_closed(None);
    }
    let ended = tokio::time::timeout(Duration::from_secs(1), iter.next())
        .await
        .unwrap()
        .unwrap();
    assert!(ended.is_none());
}

#[tokio::test]
async fn self_kick_delivers_kicked_and_leave_before_disconnected_and_to_event_iterator() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "bot".into(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.clid = 7;
    }

    let order = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let (disc_done_tx, disc_done_rx) = oneshot::channel();
    let disc_done_tx = Arc::new(Mutex::new(Some(disc_done_tx)));
    {
        let o = Arc::clone(&order);
        client.on(
            EventName::Kicked,
            Arc::new(move |_| o.lock().push("kicked")),
        );
    }
    {
        let o = Arc::clone(&order);
        client.on(
            EventName::ClientLeave,
            Arc::new(move |_| o.lock().push("leave")),
        );
    }
    {
        let o = Arc::clone(&order);
        let done = Arc::clone(&disc_done_tx);
        client.on(
            EventName::Disconnected,
            Arc::new(move |_| {
                o.lock().push("disconnected");
                if let Some(tx) = done.lock().take() {
                    let _ = tx.send(());
                }
            }),
        );
    }

    let mut kick_iter = client.events(EventName::Kicked, None);

    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifyclientleftview clid=7 cfid=1 ctid=0 reasonid=5 reasonmsg=kicked invokerid=2 invokername=Admin invokeruid=adm=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner);

    tokio::time::timeout(Duration::from_secs(1), disc_done_rx)
        .await
        .expect("disconnected timeout")
        .unwrap();

    assert_eq!(*order.lock(), vec!["leave", "kicked", "disconnected"]);

    let ev = tokio::time::timeout(Duration::from_secs(1), kick_iter.next())
        .await
        .expect("kick_iter event timeout")
        .unwrap();
    assert!(matches!(ev, Some(Event::Kicked(k)) if k.reason_id == 5 && k.reason_msg == "kicked"));

    let end = tokio::time::timeout(Duration::from_secs(1), kick_iter.next())
        .await
        .expect("kick_iter end timeout")
        .unwrap();
    assert!(end.is_none());
}

#[tokio::test]
async fn voice_event_iterator_caps_buffer_at_256_and_counts_exact_drops() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "bot".into(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let sender = client.handler.lock().create_packet_sender();
    let mut iter = client.events(EventName::VoiceData, None);

    for seq in 1u16..=300 {
        client.process_packet_for_test(
            &sender,
            make_voice_packet(
                PacketType::Voice,
                seq,
                7,
                4,
                &[1],
                std::time::Instant::now(),
            ),
        );
        if seq % 100 == 0 {
            settle_event_queue().await;
        }
    }
    settle_event_queue().await;

    assert_eq!(iter.dropped(), 44);
    let first = tokio::time::timeout(Duration::from_secs(1), iter.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(first, Event::VoiceData(vd) if vd.seq == 45));

    let mut last_seq = 45u16;
    for _ in 1..256 {
        let ev = tokio::time::timeout(Duration::from_secs(1), iter.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        if let Event::VoiceData(vd) = ev {
            last_seq = vd.seq;
        }
    }
    assert_eq!(last_seq, 300);
}

#[tokio::test]
async fn client_leave_carries_previous_and_plugin_and_text_events_match_js_rules() {
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".into(),
            "bot".into(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        let mut view = inner.view.write();
        view.reset();
        view.finish();
    }

    let (leave_tx, mut leave_rx) = tokio::sync::mpsc::unbounded_channel();
    client.on(
        EventName::ClientLeave,
        Arc::new(move |ev| {
            if let Event::ClientLeave(e) = ev {
                let _ = leave_tx.send(e);
            }
        }),
    );
    let (plugin_tx, mut plugin_rx) = tokio::sync::mpsc::unbounded_channel();
    client.on(
        EventName::PluginCommand,
        Arc::new(move |ev| {
            if let Event::PluginCommand(e) = ev {
                let _ = plugin_tx.send(e);
            }
        }),
    );
    let (msg_tx, mut msg_rx) = tokio::sync::mpsc::unbounded_channel();
    client.on(
        EventName::TextMessage,
        Arc::new(move |ev| {
            if let Event::TextMessage(m) = ev {
                let _ = msg_tx.send(m);
            }
        }),
    );

    client.inner.lock().handle_command_lines(
        "notifycliententerview cfid=0 ctid=1 reasonid=0 clid=12 client_nickname=Alice client_unique_identifier=uid12=\n\
         notifyplugincmd name=demo data=ping invokerid=12\n\
         notifyplugincommand name=ignored data=bad invokerid=12\n\
         notifytextmessage targetmode=1 target=70000 invokerid=12 invokername=Alice msg=overflow\n\
         notifytextmessage targetmode=1 target=65535 invokerid=12 invokername=Alice msg=max\n\
         notifyclientleftview clid=12 cfid=1 ctid=0 reasonid=8",
        &sender,
    );

    let plugin = tokio::time::timeout(Duration::from_secs(1), plugin_rx.recv())
        .await
        .expect("plugin timeout")
        .expect("plugin event");
    assert_eq!(plugin.name, "demo");
    assert_eq!(plugin.invoker_id, 12);
    assert_eq!(plugin.invoker_name, "");
    assert_eq!(plugin.invoker_uid, "");
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(
        plugin_rx.try_recv().is_err(),
        "notifyplugincommand alias must not dispatch PluginCommand"
    );

    let msg1 = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
        .await
        .expect("msg1 timeout")
        .expect("msg1");
    let msg2 = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
        .await
        .expect("msg2 timeout")
        .expect("msg2");
    assert_eq!(msg1.target_id, 0u16);
    assert_eq!(msg2.target_id, 65535u16);

    let leave = tokio::time::timeout(Duration::from_secs(1), leave_rx.recv())
        .await
        .expect("leave timeout")
        .expect("leave event");
    assert_eq!(leave.id, 12);
    assert_eq!(
        leave.previous.as_ref().map(|c| c.nickname.as_str()),
        Some("Alice")
    );
    assert!(client.view().client(12).is_none());
}

#[tokio::test]
async fn events_iterator_unsubscribes_immediately_on_abort_before_next() {
    use super::harness::{CaptureLogger, abort_signal_aborted, connected_fake_client};

    // 1. Voice iterator unsubscribes synchronously on abort, stopping buffering, drop
    //    counting, and VoiceDropTracker warnings even before `.next()` or yielding.
    {
        let logger = CaptureLogger::new();
        let (client, _socket) = connected_fake_client(ClientOptions {
            logger: logger.clone(),
            ..Default::default()
        })
        .await;
        let sender = client.handler.lock().create_packet_sender();
        let signal = AbortSignal::new();
        let mut iter = client.events(EventName::VoiceData, Some(&signal));
        assert_eq!(client.inner.lock().event_handlers.voice_data.len(), 1);
        assert_eq!(client.inner.lock().event_handlers.disconnected.len(), 1);
        assert_eq!(signal.listener_count(), 1);

        // Buffer a few frames before aborting.
        for seq in 0u16..10 {
            client.process_packet_for_test(
                &sender,
                make_voice_packet(
                    PacketType::Voice,
                    seq,
                    9,
                    4,
                    &[1],
                    std::time::Instant::now(),
                ),
            );
        }
        assert_eq!(iter.dropped(), 0);

        // Abort WITHOUT calling `.next()` or yielding to the runtime.
        signal.abort_with_reason("stop voice");
        assert_eq!(client.inner.lock().event_handlers.voice_data.len(), 0);
        assert_eq!(client.inner.lock().event_handlers.disconnected.len(), 0);
        assert_eq!(signal.listener_count(), 0);

        // Deliver more than MAX_QUEUED_SERIAL_EVENTS frames after abort: none may buffer or drop.
        for seq in 10u16..350 {
            client.process_packet_for_test(
                &sender,
                make_voice_packet(
                    PacketType::Voice,
                    seq,
                    9,
                    4,
                    &[1],
                    std::time::Instant::now(),
                ),
            );
        }
        assert_eq!(iter.dropped(), 0);
        assert!(
            logger
                .warns
                .lock()
                .iter()
                .all(|(msg, _)| !msg.starts_with("voice dropped")),
            "aborted voice iterator must not record voice drops, got {:?}",
            *logger.warns.lock()
        );

        let err = iter.next().await.expect_err("next must return abort error");
        assert_eq!(err.to_string(), "stop voice");

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }

    // 2. Non-voice iterator unsubscribes immediately on abort, and close() detaches from AbortSignal.
    {
        let (client, _socket) = connected_fake_client(ClientOptions::default()).await;
        let signal = AbortSignal::new();
        let mut iter = client.events(EventName::TextMessage, Some(&signal));
        assert_eq!(client.inner.lock().event_handlers.text_message.len(), 1);
        assert_eq!(client.inner.lock().event_handlers.disconnected.len(), 1);
        assert_eq!(signal.listener_count(), 1);

        signal.abort_with_reason("stop text");
        assert_eq!(client.inner.lock().event_handlers.text_message.len(), 0);
        assert_eq!(client.inner.lock().event_handlers.disconnected.len(), 0);
        assert_eq!(signal.listener_count(), 0);
        assert_eq!(
            iter.next()
                .await
                .expect_err("aborted text iterator")
                .to_string(),
            "stop text"
        );

        // Closing an active iterator detaches its callback from a long-lived AbortSignal.
        let shared_signal = AbortSignal::new();
        let mut closeable = client.events(EventName::TextMessage, Some(&shared_signal));
        assert_eq!(shared_signal.listener_count(), 1);
        closeable.close();
        assert_eq!(shared_signal.listener_count(), 0);
        assert_eq!(client.inner.lock().event_handlers.text_message.len(), 0);
        shared_signal.abort_with_reason("late abort");
        assert!(closeable.next().await.expect("closed iterator").is_none());

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }
}

#[tokio::test(flavor = "current_thread")]
async fn connected_event_is_delivered_after_connect_resolves_on_current_thread() {
    use super::harness::{
        abort_signal_aborted, complete_crypto_init, drive_fake_handshake, make_fake_client, until,
    };

    for iter in 0..25 {
        let (client, sockets) = make_fake_client(ClientOptions::default());
        let driver_client = Arc::clone(&client);
        let driver_sockets = Arc::clone(&sockets);
        let driver = tokio::spawn(async move {
            if iter % 2 == 0 {
                until(|| {
                    !driver_sockets.lock().is_empty() && driver_client.handler.lock().is_open()
                })
                .await;
                {
                    let mut inner = driver_client.inner.lock();
                    inner.defer_events = true;
                    complete_crypto_init(&mut inner.crypt);
                    ClientInner::mark_connected_locked(&mut LockRef::Guarded(&mut inner));
                }
                Client::flush_deferred_events(&driver_client.inner);
            } else {
                drive_fake_handshake(
                    &driver_client,
                    &driver_sockets,
                    0,
                    "initserver aclid=7 virtualserver_version=3.13.7",
                )
                .await;
            }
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
        assert!(
            heard.load(Ordering::SeqCst),
            "iteration {iter}: listener added after connect() resolved missed Connected"
        );

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connected_event_observes_connected_state_on_multi_thread() {
    use super::harness::{
        abort_signal_aborted, complete_crypto_init, drive_fake_handshake, make_fake_client, until,
    };

    for iter in 0..25 {
        let (client, sockets) = make_fake_client(ClientOptions::default());
        let observed = Arc::new(Mutex::new(Vec::<(ClientStatus, u64, bool)>::new()));
        let observed_c = Arc::clone(&observed);
        let client_cb = Arc::clone(&client);
        let _ = client.on(
            EventName::Connected,
            Arc::new(move |ev| {
                if let Event::Connected(c) = ev {
                    observed_c.lock().push((
                        client_cb.status(),
                        client_cb.session(),
                        c.reconnected,
                    ));
                }
            }),
        );

        let driver_client = Arc::clone(&client);
        let driver_sockets = Arc::clone(&sockets);
        let driver = tokio::spawn(async move {
            if iter % 2 == 0 {
                until(|| {
                    !driver_sockets.lock().is_empty() && driver_client.handler.lock().is_open()
                })
                .await;
                {
                    let mut inner = driver_client.inner.lock();
                    inner.defer_events = true;
                    complete_crypto_init(&mut inner.crypt);
                    ClientInner::mark_connected_locked(&mut LockRef::Guarded(&mut inner));
                }
                Client::flush_deferred_events(&driver_client.inner);
            } else {
                drive_fake_handshake(
                    &driver_client,
                    &driver_sockets,
                    0,
                    "initserver aclid=7 virtualserver_version=3.13.7",
                )
                .await;
            }
        });

        client
            .connect_context()
            .connect_once(false, 1, None, None, None)
            .await
            .expect("connect ok");

        driver.await.expect("driver join");
        until(|| !observed.lock().is_empty()).await;
        assert_eq!(
            *observed.lock(),
            vec![(ClientStatus::Connected, 1, false)],
            "iteration {iter}: Connected listener must observe Connected state once"
        );

        client
            .disconnect_with_options(DisconnectOptions {
                reason_message: None,
                signal: Some(abort_signal_aborted()),
            })
            .await
            .expect("disconnect");
    }
}
