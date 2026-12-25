//! Event delivery ordering, backpressure, raw notifications, and lifecycle handler tests.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use crate::core::command::parse_command;
use crate::client::transport::PacketType;

use super::super::events::{
    MAX_QUEUED_RAW_NOTIFICATIONS, MAX_QUEUED_SERIAL_EVENTS, SerialEventHandler,
    SerialRawNotificationHandler,
};
use super::super::*;
use super::harness::{client_updated_event, make_voice_packet};

#[tokio::test]
async fn serial_event_handlers_run_in_dispatch_order() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    let handler: EventHandler = {
        let seen = Arc::clone(&seen);
        let done_tx = Arc::clone(&done_tx);
        Arc::new(move |event| {
            let Event::ClientUpdated(ev) = event else {
                return;
            };
            std::thread::sleep(Duration::from_millis(2));
            seen.lock().unwrap().push(ev.id);
            if seen.lock().unwrap().len() == 3 {
                if let Some(done) = done_tx.lock().unwrap().take() {
                    let _ = done.send(());
                }
            }
        })
    };

    let mut serial = SerialEventHandler::new(handler);
    for id in 1..=3 {
        serial.enqueue(Event::ClientUpdated(Box::new(client_updated_event(id))));
    }

    tokio::time::timeout(Duration::from_secs(1), done_rx)
        .await
        .expect("serial handlers did not finish")
        .ok();
    assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3]);
}

#[tokio::test]
async fn slow_serial_handlers_drop_the_oldest_queued_updates() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    let handler: EventHandler = {
        let seen = Arc::clone(&seen);
        let done_tx = Arc::clone(&done_tx);
        Arc::new(move |event| {
            let Event::ClientUpdated(ev) = event else {
                return;
            };
            std::thread::sleep(Duration::from_millis(1));
            seen.lock().unwrap().push(ev.id);
            if seen.lock().unwrap().len() == MAX_QUEUED_SERIAL_EVENTS {
                if let Some(done) = done_tx.lock().unwrap().take() {
                    let _ = done.send(());
                }
            }
        })
    };

    let mut serial = SerialEventHandler::new(handler);
    for id in 0..(MAX_QUEUED_SERIAL_EVENTS as i32 + 44) {
        serial.enqueue(Event::ClientUpdated(Box::new(client_updated_event(id))));
    }

    tokio::time::timeout(Duration::from_secs(10), done_rx)
        .await
        .expect("bounded queue did not drain")
        .ok();
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), MAX_QUEUED_SERIAL_EVENTS);
    assert_eq!(seen[0], 44);
    assert_eq!(*seen.last().unwrap(), MAX_QUEUED_SERIAL_EVENTS as i32 + 43);
}

#[tokio::test]
async fn ordered_events_preserve_cross_type_fifo_survive_panic_and_avoid_deadlock() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.clid = 1;
        inner.view.write().unwrap().set_self_id(1);
        inner.view.write().unwrap().collect_channel(ChannelInfo {
            id: 1,
            name: "Lobby".into(),
            ..ChannelInfo::default()
        });
        inner.view.write().unwrap().finish();
    }

    let log = Arc::new(Mutex::new(Vec::<String>::new()));
    let panic_once = Arc::new(AtomicUsize::new(0));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    // Each callback calls client.clients() / client.channels() / client.view_status() synchronously to prove there is no deadlock.
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        let panic_once = Arc::clone(&panic_once);
        client.on_channel_created(Arc::new(move |ev| {
            if let Event::ChannelCreated(c) = ev {
                let count = probe.channels().len();
                log.lock()
                    .unwrap()
                    .push(format!("ch_created:{}:{count}", c.channel_id));
                if panic_once.fetch_add(1, Ordering::SeqCst) == 0 {
                    panic!("intentional panic inside ordered dispatcher");
                }
            }
        }));
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        client.on_client_enter(Arc::new(move |ev| {
            if let Event::ClientEnter(e) = ev {
                let present = probe.client(e.client.id).is_some();
                log.lock()
                    .unwrap()
                    .push(format!("enter:{}:{present}", e.client.id));
            }
        }));
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        client.on_client_moved(Arc::new(move |ev| {
            if let Event::ClientMoved(m) = ev {
                let _ = probe.clients();
                log.lock().unwrap().push(format!(
                    "move:{}:{}->{}",
                    m.id,
                    m.from_channel_id.unwrap_or(0),
                    m.target_channel_id
                ));
            }
        }));
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        client.on_client_updated(Arc::new(move |ev| {
            if let Event::ClientUpdated(u) = ev {
                let _ = probe.self_client();
                let _ = probe.view_status();
                log.lock().unwrap().push(format!("update:{}", u.id));
            }
        }));
    }
    {
        let log = Arc::clone(&log);
        let probe = Arc::clone(&client);
        client.on_client_leave(Arc::new(move |ev| {
            if let Event::ClientLeave(l) = ev {
                let present = probe.client(l.id).is_some();
                log.lock()
                    .unwrap()
                    .push(format!("leave:{}:{present}", l.id));
            }
        }));
    }
    {
        let log = Arc::clone(&log);
        let done_tx = Arc::clone(&done_tx);
        client.on_view_changed(Arc::new(move |ev| {
            if let Event::ViewChanged(v) = ev {
                log.lock()
                    .unwrap()
                    .push(format!("view_changed:{}", v.revision));
                if let Some(tx) = done_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            }
        }));
    }

    // Interleave channel and client events inside one receive batch.
    client.inner.lock().unwrap().handle_command_lines(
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

    let entries = log.lock().unwrap().clone();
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
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    client.inner.lock().unwrap().crypt.crypto_init_complete = true;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_plugin_command(Arc::new(move |event| {
        if let Event::PluginCommand(ref ev) = event {
            let _ = tx.send(ev.clone());
        }
    }));

    client.inner.lock().unwrap().handle_command_str(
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
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        let mut view = inner.view.write().unwrap();
        view.reset();
        view.finish();
    }
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel();
    for register in [
        Client::on_channel_created,
        Client::on_channel_edited,
        Client::on_channel_moved,
        Client::on_channel_deleted,
        Client::on_channel_description_changed,
        Client::on_channel_password_changed,
    ] {
        let tx = tx.clone();
        register(
            &client,
            Arc::new(move |event| {
                let _ = tx.send(event);
            }),
        );
    }
    client.on_raw_notification(Arc::new(move |event| {
        if let Event::RawNotification { name, .. } = event {
            let _ = raw_tx.send(name);
        }
    }));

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
    for line in lines {
        client
            .inner
            .lock()
            .unwrap()
            .handle_command_str(line, &sender);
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
            assert_eq!(ev.channel.name, "Room A");
            assert_eq!(ev.channel.password_protected, Some(true));
            assert_eq!(ev.changes.name.as_deref(), Some("Room A"));
            assert_eq!(ev.changes.password_protected, Patch::Set(true));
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
            assert_eq!(ev.changes.topic, Patch::Unchanged);
            let current = ev.current.as_ref().expect("merged live channel");
            assert_eq!(current.name, "Room B");
            assert_eq!(current.password_protected, Some(true));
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
    assert!(client.channels().is_empty());

    // Only the channelgetdescription answer stays on the raw catch-all.
    let raw = tokio::time::timeout(Duration::from_secs(1), raw_rx.recv())
        .await
        .expect("timeout waiting for raw notification")
        .expect("raw received");
    assert_eq!(raw, "notifychanneledited");
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(raw_rx.try_recv().is_err());
}

#[tokio::test]
async fn stream_signaling_and_multi_item_notifications_dispatch_raw_notification() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().unwrap().create_packet_sender();
    client.inner.lock().unwrap().crypt.crypto_init_complete = true;
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_raw_notification(Arc::new(move |event| {
        if let Event::RawNotification { name, items } = event {
            let _ = tx.send((name, items));
        }
    }));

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
        .unwrap()
        .handle_command_lines(&wire_line, &sender);

    let (name, items) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timeout waiting for raw notification")
        .expect("raw notification received");

    assert_eq!(name, "notifystreamsignaling");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].get("id").map(String::as_str), Some("stream-42"));
    assert_eq!(items[0].get("clid").map(String::as_str), Some("7"));
    assert_eq!(
        items[0].get("json").map(String::as_str),
        Some(json_payload.as_str())
    );

    // Multi-item notification separated by `|`
    client.inner.lock().unwrap().handle_command_lines(
        "notifystreaminfo id=s1 clid=10 name=Desktop\\sOne audio=1|id=s2 clid=11 name=Desktop\\sTwo audio=0",
        &sender,
    );

    let (name, items) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timeout waiting for multi-item raw notification")
        .expect("multi-item raw notification received");

    assert_eq!(name, "notifystreaminfo");
    assert_eq!(items.len(), 2);
    assert_eq!(items[0].get("id").map(String::as_str), Some("s1"));
    assert_eq!(items[0].get("clid").map(String::as_str), Some("10"));
    assert_eq!(
        items[0].get("name").map(String::as_str),
        Some("Desktop One")
    );
    assert_eq!(items[0].get("audio").map(String::as_str), Some("1"));
    assert_eq!(items[1].get("id").map(String::as_str), Some("s2"));
    assert_eq!(items[1].get("clid").map(String::as_str), Some("11"));
    assert_eq!(
        items[1].get("name").map(String::as_str),
        Some("Desktop Two")
    );
    assert_eq!(items[1].get("audio").map(String::as_str), Some("0"));
}

#[tokio::test]
async fn raw_notifications_maintain_strict_fifo_order() {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    let handler: EventHandler = {
        let seen = Arc::clone(&seen);
        let done_tx = Arc::clone(&done_tx);
        Arc::new(move |event| {
            if let Event::RawNotification { items, .. } = event {
                let seq = items[0].get("seq").unwrap().parse::<i32>().unwrap();
                seen.lock().unwrap().push(seq);
                if seen.lock().unwrap().len() == 20 {
                    if let Some(done) = done_tx.lock().unwrap().take() {
                        let _ = done.send(());
                    }
                }
            }
        })
    };

    let mut serial = SerialRawNotificationHandler::new(
        1,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        handler,
        Arc::new(crate::core::types::NoopLogger),
    );
    for i in 1..=20 {
        serial.enqueue(Event::RawNotification {
            name: "notifystreamsignaling".to_string(),
            items: vec![HashMap::from([("seq".to_string(), i.to_string())])],
        });
    }

    tokio::time::timeout(Duration::from_secs(2), done_rx)
        .await
        .expect("raw notification FIFO did not finish")
        .ok();

    let expected: Vec<i32> = (1..=20).collect();
    assert_eq!(*seen.lock().unwrap(), expected);
}

#[tokio::test]
async fn raw_notification_queue_overflow_resets_and_emits_notification_overflow() {
    let events = Arc::new(Mutex::new(Vec::new()));
    let (done_tx, done_rx) = oneshot::channel();
    let done_tx = Arc::new(Mutex::new(Some(done_tx)));

    let handler: EventHandler = {
        let events = Arc::clone(&events);
        let done_tx = Arc::clone(&done_tx);
        Arc::new(move |event| {
            // Introduce slight delay to allow backlog to form
            std::thread::sleep(Duration::from_millis(1));
            let is_overflow = matches!(event, Event::NotificationOverflow { .. });
            events.lock().unwrap().push(event);
            if is_overflow {
                if let Some(done) = done_tx.lock().unwrap().take() {
                    let _ = done.send(());
                }
            }
        })
    };

    let mut serial = SerialRawNotificationHandler::new(
        1,
        Arc::new(std::sync::atomic::AtomicBool::new(false)),
        handler,
        Arc::new(crate::core::types::NoopLogger),
    );
    for i in 0..(MAX_QUEUED_RAW_NOTIFICATIONS + 10) {
        serial.enqueue(Event::RawNotification {
            name: "notifystream".to_string(),
            items: vec![HashMap::from([("idx".to_string(), i.to_string())])],
        });
    }

    tokio::time::timeout(Duration::from_secs(5), done_rx)
        .await
        .expect("overflow event received")
        .ok();

    let received = events.lock().unwrap();
    assert!(received.iter().any(
        |ev| matches!(ev, Event::NotificationOverflow { queue } if queue == "raw_notification")
    ));
}

#[tokio::test]
async fn connection_info_request_sends_setconnectioninfo_and_emits_raw_notification() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        let _ = cmd_tx.send(line);
        Box::pin(async { Ok(()) })
    });
    let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.on_raw_notification(Arc::new(move |event| {
        if let Event::RawNotification { name, .. } = event {
            let _ = raw_tx.send(name);
        }
    }));

    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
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

    let raw_name = tokio::time::timeout(Duration::from_secs(1), raw_rx.recv())
        .await
        .expect("timeout waiting for raw notification")
        .expect("raw notification received");
    assert_eq!(raw_name, "notifyconnectioninforequest");
}

#[tokio::test]
async fn connection_info_request_is_ignored_when_not_connected() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let (cmd_tx, mut cmd_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |line: String| {
        let _ = cmd_tx.send(line);
        Box::pin(async { Ok(()) })
    });

    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_str("notifyconnectioninforequest", &sender);
    }

    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(cmd_rx.try_recv().is_err());
}

#[tokio::test]
async fn serial_event_handler_drops_captured_resources_when_client_drops() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();
    let resource = Arc::new(());
    let weak_resource = Arc::downgrade(&resource);
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();

    client.on_voice_data(Arc::new(move |ev| {
        let _keep = &resource;
        if let Event::VoiceData(vd) = ev {
            let _ = tx.send(vd.seq);
        }
    }));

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
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let log = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let (done_tx, mut done_rx) = tokio::sync::mpsc::unbounded_channel();

    let log_conn = Arc::clone(&log);
    let tx_conn = done_tx.clone();
    client.on_connected(Arc::new(move |_| {
        log_conn.lock().unwrap().push("connected");
        let _ = tx_conn.send(());
    }));
    let log_disc = Arc::clone(&log);
    client.on_disconnected(Arc::new(move |_| {
        log_disc.lock().unwrap().push("disconnected");
        let _ = done_tx.send(());
    }));

    client.mark_connected();
    client.inner.lock().unwrap().handle_connection_closed(None);
    client.mark_connected();
    client.inner.lock().unwrap().handle_connection_closed(None);

    for _ in 0..4 {
        tokio::time::timeout(Duration::from_secs(1), done_rx.recv())
            .await
            .expect("lifecycle timeout")
            .expect("channel open");
    }
    assert_eq!(
        *log.lock().unwrap(),
        vec!["connected", "disconnected", "connected", "disconnected"]
    );
}

#[tokio::test]
async fn client_chat_composing_and_closed_dispatch_in_order_and_fallback_on_clid_zero() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.inner.lock().unwrap().crypt.crypto_init_complete = true;
    let sender = client.handler.lock().unwrap().create_packet_sender();

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let tx_comp = tx.clone();
    client.on_client_chat_composing(Arc::new(move |ev| {
        if let Event::ClientChatComposing(e) = ev {
            let _ = tx_comp.send(format!("composing:{}:{}", e.client_id, e.uid));
        }
    }));
    let tx_closed = tx.clone();
    client.on_client_chat_closed(Arc::new(move |ev| {
        if let Event::ClientChatClosed(e) = ev {
            let _ = tx_closed.send(format!("closed:{}:{}", e.client_id, e.uid));
        }
    }));
    let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.on_raw_notification(Arc::new(move |ev| {
        if let Event::RawNotification { name, .. } = ev {
            let _ = raw_tx.send(name);
        }
    }));

    {
        let mut inner = client.inner.lock().unwrap();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifyclientchatcomposing clid=12 cluid=uid12=\n\
             notifyclientchatclosed clid=12 cluid=uid12=\n\
             notifyclientchatcomposing clid=0 cluid=bad=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);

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

    let raw = tokio::time::timeout(Duration::from_secs(1), raw_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw, "notifyclientchatcomposing");
}

#[tokio::test]
async fn on_once_unsubscribe_events_iterator_and_catch_all_notification() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "bot".into(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();
    client.inner.lock().unwrap().crypt.crypto_init_complete = true;
    client.inner.lock().unwrap().status = ClientStatus::Connected;

    let order = Arc::new(Mutex::new(Vec::<String>::new()));
    let order_msg = Arc::clone(&order);
    let unsub_msg = client.on(
        EventName::TextMessage,
        Arc::new(move |ev| {
            if let Event::TextMessage(m) = ev {
                order_msg.lock().unwrap().push(format!("typed:{}", m.message));
            }
        }),
    );
    let order_notif = Arc::clone(&order);
    let _unsub_notif = client.on(
        EventName::Notification,
        Arc::new(move |ev| {
            if let Event::Notification(n) = ev {
                order_notif.lock().unwrap().push(format!("notif:{}", n.name));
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
        let mut inner = client.inner.lock().unwrap();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifytextmessage targetmode=2 msg=first invokerid=1 invokername=A invokeruid=u1=\n\
             notifytextmessage targetmode=2 msg=second invokerid=1 invokername=A invokeruid=u1=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);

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
        *order.lock().unwrap(),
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
        let mut inner = client.inner.lock().unwrap();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifytextmessage targetmode=2 msg=third invokerid=1 invokername=A invokeruid=u1=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);

    let third = tokio::time::timeout(Duration::from_secs(1), iter.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(matches!(third, Event::TextMessage(ref m) if m.message == "third"));
    assert_eq!(
        *order.lock().unwrap(),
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
        let mut inner = client.inner.lock().unwrap();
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
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "bot".into(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();
    {
        let mut inner = client.inner.lock().unwrap();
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
            Arc::new(move |_| o.lock().unwrap().push("kicked")),
        );
    }
    {
        let o = Arc::clone(&order);
        client.on(
            EventName::ClientLeave,
            Arc::new(move |_| o.lock().unwrap().push("leave")),
        );
    }
    {
        let o = Arc::clone(&order);
        let done = Arc::clone(&disc_done_tx);
        client.on(
            EventName::Disconnected,
            Arc::new(move |_| {
                o.lock().unwrap().push("disconnected");
                if let Some(tx) = done.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            }),
        );
    }

    let mut kick_iter = client.events(EventName::Kicked, None);

    {
        let mut inner = client.inner.lock().unwrap();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifyclientleftview clid=7 cfid=1 ctid=0 reasonid=5 reasonmsg=kicked invokerid=2 invokername=Admin invokeruid=adm=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);

    tokio::time::timeout(Duration::from_secs(1), disc_done_rx)
        .await
        .expect("disconnected timeout")
        .unwrap();

    assert_eq!(*order.lock().unwrap(), vec!["leave", "kicked", "disconnected"]);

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
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "bot".into(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().unwrap().create_packet_sender();
    let mut iter = client.events(EventName::VoiceData, None);

    for seq in 1u16..=300 {
        client.process_packet_for_test(
            &sender,
            make_voice_packet(PacketType::Voice, seq, 7, 4, &[1], std::time::Instant::now()),
        );
    }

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
