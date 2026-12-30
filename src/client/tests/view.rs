//! View store lifecycle, roster updates, channel tree, and group cache tests.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use super::super::*;
use super::harness::poll_once;

#[test]
fn live_view_ignores_channellist_and_tracks_enter_and_update() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        let mut view = inner.view.write();
        view.reset();
        view.collect_channel(ChannelInfo {
            id: 7,
            name: "Live".to_string(),
            ..ChannelInfo::default()
        });
        view.finish();
    }

    let rev_after_live = client.view().revision();
    client.inner.lock().handle_command_str(
        "notifycliententerview cfid=0 ctid=42 reasonid=0 clid=7 client_nickname=Alice \
         client_unique_identifier=uid client_type=0",
        &sender,
    );
    assert_eq!(client.view().client(7).expect("client").nickname, "Alice");
    let rev_after_enter = client.view().revision();
    assert!(rev_after_enter > rev_after_live);

    client
        .inner
        .lock()
        .handle_command_str("notifyclientupdated clid=7 client_nickname=Alicia", &sender);
    assert_eq!(client.view().client(7).expect("client").nickname, "Alicia");
    let rev_after_update = client.view().revision();
    assert!(rev_after_update > rev_after_enter);

    // A channellist row arriving in Live must be ignored: it must not touch the tree or advance the revision.
    client.inner.lock().handle_command_str(
        "channellist cid=7 pid=0 channel_order=0 channel_name=Stale",
        &sender,
    );
    assert_eq!(client.view().channel(7).expect("channel").name, "Live");
    assert_eq!(client.view().revision(), rev_after_update);
}

#[tokio::test]
async fn view_waits_for_the_welcome_to_finish() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    assert_eq!(client.view().status(), ViewStatus::Empty);
    assert!(client.view().channels().is_empty());

    client.reset_for_connect();
    assert_eq!(client.view().status(), ViewStatus::Loading);
    let client = Arc::new(client);
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
    }

    let waiter_client = Arc::clone(&client);
    let waiter = tokio::spawn(async move { waiter_client.view().when_ready(None).await });
    tokio::task::yield_now().await;

    client.inner.lock().handle_command_lines(
        "channellist cid=1 pid=0 channel_order=0 channel_name=Lobby",
        &sender,
    );
    // The channel tree is not exposed before the welcome stream finishes and the state is still Loading.
    assert_eq!(client.view().status(), ViewStatus::Loading);
    assert!(client.view().channels().is_empty());

    client
        .inner
        .lock()
        .handle_command_lines("channellistfinished", &sender);
    waiter.await.expect("waiter task").expect("view ready");

    assert_eq!(client.view().status(), ViewStatus::Live);
    assert_eq!(client.view().channels().len(), 1);
    assert_eq!(client.view().channels()[0].name, "Lobby");
}

#[tokio::test]
async fn cancelled_waits_take_their_wakers_back() {
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    client.inner.lock().status = ClientStatus::Connecting;
    let view_waiters = || client.view.read().waiter_count();

    let signal = AbortSignal::new();
    let view = client.view();
    let mut fut = Box::pin(view.when_ready(Some(&signal)));
    poll_once(fut.as_mut()).await;
    assert_eq!(view_waiters(), 1);
    signal.abort();
    fut.await.expect_err("aborted");
    assert_eq!(view_waiters(), 0);
    // An already cancelled signal rejects immediately and does not change Empty.
    view.when_ready(Some(&signal))
        .await
        .expect_err("already aborted");
    assert_eq!(view.status(), ViewStatus::Empty);

    let mut fut = Box::pin(view.when_ready(None));
    poll_once(fut.as_mut()).await;
    assert_eq!(view_waiters(), 1);
    drop(fut);
    assert_eq!(view_waiters(), 0);

    // Dropping an armed ConnectAttemptGuard cleans up its connected_waker and fails Connecting.
    let sender = client.handler.lock().create_packet_sender();
    let (waker_id, mut waker_rx) = client.inner.lock().register_connected_waker();
    assert_eq!(client.inner.lock().connected_wakers.len(), 1);
    let guard = ConnectAttemptGuard {
        inner: Arc::clone(&client.inner),
        sender: sender.clone(),
        waker_id,
        armed: true,
    };
    drop(guard);
    assert_eq!(client.inner.lock().connected_wakers.len(), 0);
    assert_eq!(client.status(), ClientStatus::Disconnected);
    assert!(waker_rx.try_recv().is_err());

    // Disarming a ConnectAttemptGuard leaves status and other wakers intact on drop.
    client.inner.lock().status = ClientStatus::Connected;
    let (kept_id, _kept_rx) = client.inner.lock().register_connected_waker();
    let mut disarmed = ConnectAttemptGuard {
        inner: Arc::clone(&client.inner),
        sender,
        waker_id: kept_id,
        armed: true,
    };
    disarmed.disarm();
    drop(disarmed);
    assert_eq!(client.status(), ClientStatus::Connected);
    assert_eq!(client.inner.lock().connected_wakers.len(), 1);
}

#[tokio::test]
async fn client_updates_and_group_events_follow_view_store_rules() {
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
        inner.view.write().finish();
    }
    client.inner.lock().handle_command_lines(
        "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=7 client_nickname=Alice client_servergroups=6",
        &sender,
    );

    let (updated_tx, mut updated_rx) = tokio::sync::mpsc::unbounded_channel();
    let (sg_tx, mut sg_rx) = tokio::sync::mpsc::unbounded_channel();
    let _ = client.on(
        EventName::ClientUpdated,
        Arc::new(move |event| {
            if let Event::ClientUpdated(ev) = event {
                let _ = updated_tx.send(ev);
            }
        }),
    );
    let _ = client.on(
        EventName::ClientServerGroupAdded,
        Arc::new(move |event| {
            if let Event::ClientServerGroupAdded(ev) = event {
                let _ = sg_tx.send(ev);
            }
        }),
    );

    // 1. A known client update refreshes the roster and dispatches the typed changes.
    client
        .inner
        .lock()
        .handle_command_lines("notifyclientupdated clid=7 client_input_muted=1", &sender);
    let ev1 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("client updated event")
        .unwrap();
    assert_eq!(ev1.id, 7);
    assert_eq!(ev1.changes.input_muted, Patch::Set(true));
    let cur = client.view().client(7).expect("merged client in view");
    assert_eq!(cur.nickname, "Alice");
    assert_eq!(cur.input_muted, Some(true));

    // 2. notifyservergroupclientadded only dispatches the typed event and does not rewrite roster server_groups.
    let rev_before_sg = client.view().revision();
    client.inner.lock().handle_command_lines(
        "notifyservergroupclientadded clid=7 sgid=8 name=Alice cluid=u7=",
        &sender,
    );
    let sg = tokio::time::timeout(Duration::from_secs(1), sg_rx.recv())
        .await
        .expect("server group event")
        .unwrap();
    assert_eq!(sg.client_id, 7);
    assert_eq!(sg.group_id, 8);
    assert_eq!(
        client.view().client(7).unwrap().server_groups.as_deref(),
        Some(&[6][..])
    );
    assert_eq!(client.view().revision(), rev_before_sg);

    // 3. An unknown client update does not insert or advance the revision, but still dispatches.
    let rev_before_unknown = client.view().revision();
    client
        .inner
        .lock()
        .handle_command_lines("notifyclientupdated clid=99 client_input_muted=1", &sender);
    let ev_unknown = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("unknown client updated event")
        .unwrap();
    assert_eq!(ev_unknown.id, 99);
    assert_eq!(ev_unknown.changes.input_muted, Patch::Set(true));
    assert!(client.view().client(99).is_none());
    assert_eq!(client.view().revision(), rev_before_unknown);
}

#[tokio::test]
async fn notifyclientupdated_updates_avatar_hash_and_emits_notification() {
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
        inner.view.write().finish();
    }
    client.inner.lock().handle_command_lines(
        "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=7 client_nickname=Alice client_flag_avatar=",
        &sender,
    );
    assert_eq!(
        client.view().client(7).unwrap().avatar_hash.as_deref(),
        Some("")
    );

    let (updated_tx, mut updated_rx) = tokio::sync::mpsc::unbounded_channel();
    let (notif_tx, mut notif_rx) = tokio::sync::mpsc::unbounded_channel();
    let _ = client.on(
        EventName::ClientUpdated,
        Arc::new(move |event| {
            if let Event::ClientUpdated(ev) = event {
                let _ = updated_tx.send(ev);
            }
        }),
    );
    let _ = client.on(
        EventName::Notification,
        Arc::new(move |event| {
            if let Event::Notification(n) = event {
                let _ = notif_tx.send(n.name);
            }
        }),
    );

    // 1. avatar_hash is added.
    client.inner.lock().handle_command_lines(
        "notifyclientupdated clid=7 client_flag_avatar=hash_one",
        &sender,
    );
    let ev1 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("avatar added event timeout")
        .unwrap();
    assert_eq!(ev1.changes.avatar_hash, Patch::Set("hash_one".to_string()));
    assert_eq!(
        client.view().client(7).unwrap().avatar_hash.as_deref(),
        Some("hash_one")
    );

    // 2. A nickname-only update without client_flag_avatar -> Patch::Unchanged, keeping the old avatar_hash.
    client
        .inner
        .lock()
        .handle_command_lines("notifyclientupdated clid=7 client_nickname=Alice2", &sender);
    let ev2 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("nickname update event timeout")
        .unwrap();
    assert_eq!(ev2.changes.avatar_hash, Patch::Unchanged);
    let cur2 = client.view().client(7).unwrap();
    assert_eq!(cur2.nickname, "Alice2");
    assert_eq!(cur2.avatar_hash.as_deref(), Some("hash_one"));

    // 3. avatar_hash changes.
    client.inner.lock().handle_command_lines(
        "notifyclientupdated clid=7 client_flag_avatar=hash_two",
        &sender,
    );
    let ev3 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("avatar changed event timeout")
        .unwrap();
    assert_eq!(ev3.changes.avatar_hash, Patch::Set("hash_two".to_string()));
    assert_eq!(
        client.view().client(7).unwrap().avatar_hash.as_deref(),
        Some("hash_two")
    );

    // 4. An empty client_flag_avatar= preserves Patch::Set("") and Some("").
    client
        .inner
        .lock()
        .handle_command_lines("notifyclientupdated clid=7 client_flag_avatar=", &sender);
    let ev4 = tokio::time::timeout(Duration::from_secs(1), updated_rx.recv())
        .await
        .expect("avatar cleared event timeout")
        .unwrap();
    assert_eq!(ev4.changes.avatar_hash, Patch::Set(String::new()));
    assert_eq!(
        client.view().client(7).unwrap().avatar_hash.as_deref(),
        Some("")
    );

    for _ in 0..4 {
        let name = tokio::time::timeout(Duration::from_secs(1), notif_rx.recv())
            .await
            .expect("notification timeout")
            .unwrap();
        assert_eq!(name, "notifyclientupdated");
    }
}

#[tokio::test]
async fn server_group_notifications_in_either_order_agree_with_invoker_groups() {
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
        inner.view.write().finish();
    }

    let (msg_tx, mut msg_rx) = tokio::sync::mpsc::unbounded_channel();
    let (sg_tx, mut sg_rx) = tokio::sync::mpsc::unbounded_channel();
    let _ = client.on(
        EventName::TextMessage,
        Arc::new(move |ev| {
            if let Event::TextMessage(msg) = ev {
                let _ = msg_tx.send(msg.invoker_groups);
            }
        }),
    );
    let sg_tx2 = sg_tx.clone();
    let _ = client.on(
        EventName::ClientServerGroupAdded,
        Arc::new(move |ev| {
            if let Event::ClientServerGroupAdded(g) = ev {
                let _ = sg_tx.send(("add", g.group_id));
            }
        }),
    );
    let _ = client.on(
        EventName::ClientServerGroupRemoved,
        Arc::new(move |ev| {
            if let Event::ClientServerGroupRemoved(g) = ev {
                let _ = sg_tx2.send(("del", g.group_id));
            }
        }),
    );

    let text =
        "notifytextmessage targetmode=2 msg=hi invokerid=30 invokername=n30 invokeruid=uid30";
    client.inner.lock().handle_command_lines(
        &format!(
            "notifycliententerview cfid=0 ctid=2 reasonid=0 clid=30 client_unique_identifier=uid30 client_nickname=n30 client_servergroups=8\n{text}"
        ),
        &sender,
    );
    let g0 = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g0.as_deref(), Some(&[8][..]));

    // Order A: notifyservergroupclientadded, then notifyclientupdated.
    client.inner.lock().handle_command_lines(
        &format!(
            "notifyservergroupclientadded sgid=6 clid=30 name=n30 cluid=uid30\n\
             notifyclientupdated clid=30 client_servergroups=6,8\n{text}"
        ),
        &sender,
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), sg_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        ("add", 6)
    );
    let g1 = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g1.as_deref(), Some(&[6, 8][..]));
    assert_eq!(
        client.view().client(30).unwrap().server_groups.as_deref(),
        Some(&[6, 8][..])
    );

    // Order B: notifyclientupdated, then notifyservergroupclientdeleted.
    client.inner.lock().handle_command_lines(
        &format!(
            "notifyclientupdated clid=30 client_servergroups=8\n\
             notifyservergroupclientdeleted sgid=6 clid=30 name=n30 cluid=uid30\n{text}"
        ),
        &sender,
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(1), sg_rx.recv())
            .await
            .unwrap()
            .unwrap(),
        ("del", 6)
    );
    let g2 = tokio::time::timeout(Duration::from_secs(1), msg_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(g2.as_deref(), Some(&[8][..]));
    assert_eq!(
        client.view().client(30).unwrap().server_groups.as_deref(),
        Some(&[8][..])
    );
}

#[tokio::test]
async fn multi_row_enter_view_carries_target_channel_to_all_clients() {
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
    }

    client.inner.lock().handle_command_lines(
        "notifycliententerview cfid=0 ctid=20 reasonid=2 clid=110 client_nickname=Alice|clid=111 client_nickname=Bob|clid=112 client_nickname=Carol",
        &sender,
    );

    assert_eq!(client.view().client(110).expect("110").channel_id, 20);
    assert_eq!(client.view().client(111).expect("111").channel_id, 20);
    assert_eq!(client.view().client(112).expect("112").channel_id, 20);
}

#[tokio::test]
async fn view_welcome_lifecycle_silent_loading_stale_and_reconnect() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "watcher".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    assert_eq!(client.view().status(), ViewStatus::Empty);
    assert_eq!(client.view().revision(), 0);
    assert!(client.view().self_client().is_none());

    client.reset_for_connect();
    assert_eq!(client.view().status(), ViewStatus::Loading);

    let (events_tx, mut events_rx) = tokio::sync::mpsc::unbounded_channel();
    let tx_ready = events_tx.clone();
    let _ = client.on(
        EventName::ViewReady,
        Arc::new(move |ev| {
            if let Event::ViewReady(v) = ev {
                let _ = tx_ready.send(("ready", v.revision));
            }
        }),
    );
    let _ = client.on(
        EventName::ViewChanged,
        Arc::new(move |ev| {
            if let Event::ViewChanged(v) = ev {
                let _ = events_tx.send(("changed", v.revision));
            }
        }),
    );

    let sender = client.handler.lock().create_packet_sender();
    // initserver -> Connected, establishing aclid=12.
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=12 acn=watcher virtualserver_name=Demo",
            &sender,
        );
    }
    assert_eq!(client.status(), ClientStatus::Connected);
    assert_eq!(client.client_id(), 12);

    // Out-of-order channels and enterview during the welcome stream: the tree stays hidden and ViewChanged stays silent.
    client.inner.lock().handle_command_lines(
        "channellist cid=2 pid=0 channel_order=1 channel_name=Alpha\n\
         channellist cid=1 pid=0 channel_order=0 channel_name=Lobby\n\
         channellist cid=6 pid=2 channel_order=5 channel_name=Alpha-2\n\
         channellist cid=5 pid=2 channel_order=0 channel_name=Alpha-1\n\
         notifycliententerview cfid=0 ctid=2 reasonid=0 clid=12 client_unique_identifier=selfuid client_nickname=watcher\n\
         notifycliententerview cfid=0 ctid=2 reasonid=0 clid=13 client_unique_identifier=peeruid client_nickname=peer",
        &sender,
    );
    assert_eq!(client.view().status(), ViewStatus::Loading);
    assert!(client.view().channels().is_empty());
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        events_rx.try_recv().is_err(),
        "ViewChanged must stay silent during Loading"
    );

    // channellistfinished -> finish() -> ViewReady -> welcome_complete.
    client
        .inner
        .lock()
        .handle_command_lines("channellistfinished", &sender);

    let (kind, ready_rev) = tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
        .await
        .expect("ViewReady timeout")
        .unwrap();
    assert_eq!(kind, "ready");
    assert_eq!(client.view().status(), ViewStatus::Live);
    assert_eq!(client.view().revision(), ready_rev);
    assert_eq!(
        client
            .view()
            .channels()
            .iter()
            .map(|c| c.id)
            .collect::<Vec<_>>(),
        vec![1, 2, 5, 6]
    );
    assert_eq!(
        client
            .view()
            .children(0)
            .iter()
            .map(|c| c.id)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(
        client
            .view()
            .children(2)
            .iter()
            .map(|c| c.id)
            .collect::<Vec<_>>(),
        vec![5, 6]
    );
    assert_eq!(
        client
            .view()
            .path(6)
            .iter()
            .map(|c| c.id)
            .collect::<Vec<_>>(),
        vec![2, 6]
    );
    assert_eq!(client.view().self_client().unwrap().id, 12);
    assert_eq!(client.channel_id(), 2);
    assert_eq!(client.view().clients_in(2).len(), 2);

    // Changes in Live dispatch ViewChanged and the revision increases monotonically.
    client
        .inner
        .lock()
        .handle_command_lines("notifyclientupdated clid=13 client_nickname=peer2", &sender);
    let (kind, live_rev) = tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
        .await
        .expect("live ViewChanged timeout")
        .unwrap();
    assert_eq!(kind, "changed");
    assert!(live_rev > ready_rev);

    // A disconnect switches to Stale, keeps the last data, and when_ready returns NotConnected.
    client.inner.lock().handle_connection_closed(None);
    let (kind, stale_rev) = tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
        .await
        .expect("stale ViewChanged timeout")
        .unwrap();
    assert_eq!(kind, "changed");
    assert!(stale_rev > live_rev);
    assert_eq!(client.view().status(), ViewStatus::Stale);
    assert_eq!(client.view().channels().len(), 4);
    assert_eq!(client.view().clients().len(), 2);
    assert_eq!(client.view().self_client().unwrap().id, 12);
    assert!(matches!(
        client.view().when_ready(None).await,
        Err(Error::NotConnected(_))
    ));

    // Reconnect triggers reset_for_connect: old data clears, state returns to Loading, and the revision keeps increasing.
    client.reset_for_connect();
    assert_eq!(client.view().status(), ViewStatus::Loading);
    assert!(client.view().revision() > stale_rev);
    assert!(client.view().channels().is_empty());
    assert!(client.view().clients().is_empty());
    assert!(client.view().self_client().is_none());

    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=25 acn=watcher virtualserver_name=Demo2\n\
             channellist cid=1 pid=0 channel_order=0 channel_name=NewLobby\n\
             notifycliententerview cfid=0 ctid=1 reasonid=0 clid=25 client_nickname=watcher\n\
             channellistfinished",
            &sender,
        );
    }
    let (kind, second_ready_rev) = tokio::time::timeout(Duration::from_secs(1), events_rx.recv())
        .await
        .expect("second ViewReady timeout")
        .unwrap();
    assert_eq!(kind, "ready");
    assert!(second_ready_rev > stale_rev);
    assert_eq!(client.view().self_client().unwrap().id, 25);
    assert_eq!(client.view().channels()[0].name, "NewLobby");
}

#[tokio::test]
async fn channellistfinished_is_ignored_before_connected_and_duplicate_is_noop() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "watcher".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
    }

    let ready_count = Arc::new(AtomicUsize::new(0));
    let ready_count_cb = Arc::clone(&ready_count);
    let _ = client.on(
        EventName::ViewReady,
        Arc::new(move |_| {
            ready_count_cb.fetch_add(1, Ordering::SeqCst);
        }),
    );

    // channellistfinished during Connecting (before initserver) must be ignored.
    client
        .inner
        .lock()
        .handle_command_lines("channellistfinished", &sender);
    assert_eq!(client.view().status(), ViewStatus::Loading);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(ready_count.load(Ordering::SeqCst), 0);

    // The first channellistfinished after connect fires ViewReady once; the second is ignored.
    client.inner.lock().handle_command_lines(
        "initserver aclid=3 acn=watcher\nchannellistfinished\nchannellistfinished",
        &sender,
    );
    assert_eq!(client.view().status(), ViewStatus::Live);
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert_eq!(ready_count.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn self_identification_uses_only_aclid_and_syncs_nickname_on_enter_and_update() {
    // 1. A missing or invalid aclid must not fall back to the clid field.
    let no_aclid = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let sender0 = no_aclid.handler.lock().create_packet_sender();
    {
        let mut inner = no_aclid.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines("initserver clid=99 virtualserver_name=NoAclid", &sender0);
    }
    assert_eq!(no_aclid.client_id(), 0);
    assert_eq!(no_aclid.status(), ClientStatus::Disconnected);

    // 2. Valid aclid=7: another client using the bot1 nickname must never overwrite the local clid; local enter/update sync the nickname.
    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.reset_for_connect();
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines("initserver aclid=7 virtualserver_name=Srv", &sender);
    }
    assert_eq!(client.client_id(), 7);
    assert_eq!(client.inner.lock().nickname, "bot");

    client.inner.lock().handle_command_lines(
        "notifycliententerview cfid=0 ctid=2 reasonid=0 clid=8 client_nickname=bot1",
        &sender,
    );
    assert_eq!(client.client_id(), 7);
    assert_eq!(client.inner.lock().nickname, "bot");

    client.inner.lock().handle_command_lines(
        "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=7 client_nickname=bot2",
        &sender,
    );
    assert_eq!(client.client_id(), 7);
    assert_eq!(client.channel_id(), 3);
    assert_eq!(client.inner.lock().nickname, "bot2");

    client.inner.lock().handle_command_lines(
        "notifyclientupdated clid=7 client_nickname=bot_renamed",
        &sender,
    );
    assert_eq!(client.inner.lock().nickname, "bot_renamed");
    assert_eq!(client.view().self_client().unwrap().nickname, "bot_renamed");
}

#[tokio::test]
async fn self_channel_kick_server_kick_and_server_ban_events_and_disconnect() {
    // A. A channel kick (reasonid=4) fires Kicked on ClientMoved without disconnecting; a later server kick (reasonid=5) fires Kicked on ClientLeave and disconnects.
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

    let (kicked_tx, mut kicked_rx) = tokio::sync::mpsc::unbounded_channel();
    let (disc_tx, mut disc_rx) = tokio::sync::mpsc::unbounded_channel();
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
            if let Event::Disconnected(disc) = ev {
                let _ = disc_tx.send(disc.error);
            }
        }),
    );

    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=7\n\
             notifycliententerview cfid=0 ctid=2 reasonid=0 clid=7 client_nickname=bot\n\
             channellistfinished",
            &sender,
        );
    }

    // Channel kick (reasonid=4)
    client.inner.lock().handle_command_lines(
        "notifyclientmoved clid=7 cfid=2 ctid=1 reasonid=4 reasonmsg=moved\\sout invokerid=2 invokername=Mod invokeruid=mod=",
        &sender,
    );
    let ch_kick = tokio::time::timeout(Duration::from_secs(1), kicked_rx.recv())
        .await
        .expect("channel kick timeout")
        .unwrap();
    assert_eq!(ch_kick.reason_id, 4);
    assert_eq!(ch_kick.reason_msg, "moved out");
    assert_eq!(ch_kick.invoker_id, 2);
    assert_eq!(ch_kick.invoker_name, "Mod");
    assert_eq!(ch_kick.invoker_uid, "mod=");
    assert_eq!(ch_kick.ban_duration_ms, None);
    assert_eq!(client.status(), ClientStatus::Connected);
    assert_eq!(client.channel_id(), 1);
    assert!(disc_rx.try_recv().is_err());

    // Server kick (reasonid=5)
    client.inner.lock().handle_command_lines(
        "notifyclientleftview clid=7 cfid=1 ctid=0 reasonid=5 reasonmsg=kicked\\sout invokerid=2 invokername=Mod invokeruid=mod=",
        &sender,
    );
    let srv_kick = tokio::time::timeout(Duration::from_secs(1), kicked_rx.recv())
        .await
        .expect("server kick timeout")
        .unwrap();
    assert_eq!(srv_kick.reason_id, 5);
    assert_eq!(srv_kick.reason_msg, "kicked out");
    assert_eq!(srv_kick.ban_duration_ms, None);
    let disc_err = tokio::time::timeout(Duration::from_secs(1), disc_rx.recv())
        .await
        .expect("server kick disconnect timeout")
        .unwrap();
    assert!(matches!(
        disc_err,
        Some(Error::Removed(ref r)) if r.reason_id == 5 && r.reason_msg == "kicked out"
    ));
    assert_eq!(client.status(), ClientStatus::Disconnected);
    assert_eq!(client.view().status(), ViewStatus::Stale);

    // B. A ban (reasonid=6) with bantime fires Kicked and disconnects, and rejects a pending view.when_ready.
    let mut banned_client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    banned_client.reset_for_connect();
    let banned_client = Arc::new(banned_client);
    let ban_sender = banned_client.handler.lock().create_packet_sender();
    let (ban_kicked_tx, mut ban_kicked_rx) = tokio::sync::mpsc::unbounded_channel();
    let _ = banned_client.on(
        EventName::Kicked,
        Arc::new(move |ev| {
            if let Event::Kicked(k) = ev {
                let _ = ban_kicked_tx.send(k);
            }
        }),
    );
    {
        let mut inner = banned_client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=9\nnotifycliententerview cfid=0 ctid=1 reasonid=0 clid=9 client_nickname=bot",
            &ban_sender,
        );
    }
    let waiter_client = Arc::clone(&banned_client);
    let waiter = tokio::spawn(async move { waiter_client.view().when_ready(None).await });
    tokio::task::yield_now().await;

    banned_client.inner.lock().handle_command_lines(
        "notifyclientleftview clid=9 cfid=1 ctid=0 reasonid=6 reasonmsg=banned bantime=600 invokerid=2 invokername=Admin invokeruid=adm=",
        &ban_sender,
    );
    let ban_ev = tokio::time::timeout(Duration::from_secs(1), ban_kicked_rx.recv())
        .await
        .expect("ban kicked timeout")
        .unwrap();
    assert_eq!(ban_ev.reason_id, 6);
    assert_eq!(ban_ev.ban_duration_ms, Some(600_000));

    let wait_err = waiter.await.unwrap().expect_err("when_ready rejected");
    assert!(matches!(
        wait_err,
        Error::Removed(ref r) if r.reason_id == 6 && r.ban_duration_ms == Some(600_000)
    ));
    assert_eq!(banned_client.status(), ClientStatus::Disconnected);
    assert_eq!(banned_client.view().status(), ViewStatus::Stale);
}

#[tokio::test]
async fn clid_zero_icon_clear_and_channel_group_changed_semantics() {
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
        inner.view.write().finish();
    }

    let (notif_tx, mut notif_rx) = tokio::sync::mpsc::unbounded_channel();
    let (upd_tx, mut upd_rx) = tokio::sync::mpsc::unbounded_channel();
    let (cg_tx, mut cg_rx) = tokio::sync::mpsc::unbounded_channel();
    let _ = client.on(
        EventName::Notification,
        Arc::new(move |ev| {
            if let Event::Notification(n) = ev {
                let _ = notif_tx.send(n.name);
            }
        }),
    );
    let _ = client.on(
        EventName::ClientUpdated,
        Arc::new(move |ev| {
            if let Event::ClientUpdated(u) = ev {
                let _ = upd_tx.send(u);
            }
        }),
    );
    let _ = client.on(
        EventName::ClientChannelGroupChanged,
        Arc::new(move |ev| {
            if let Event::ClientChannelGroupChanged(c) = ev {
                let _ = cg_tx.send(c);
            }
        }),
    );

    // 1. clid=0 is ignored by typed handlers (stays on catch-all Notification) and never pollutes the roster.
    let rev0 = client.view().revision();
    for line in [
        "notifycliententerview clid=0 ctid=1 client_nickname=zero",
        "notifyclientleftview clid=0 ctid=0 reasonid=8",
        "notifyclientmoved clid=0 ctid=2 reasonid=0",
        "notifyclientupdated clid=0 client_nickname=zero2",
    ] {
        client.inner.lock().handle_command_lines(line, &sender);
    }
    for expected in [
        "notifycliententerview",
        "notifyclientleftview",
        "notifyclientmoved",
        "notifyclientupdated",
    ] {
        let got = tokio::time::timeout(Duration::from_secs(1), notif_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(got, expected);
    }
    assert!(upd_rx.try_recv().is_err());
    assert!(client.view().clients().is_empty());
    assert_eq!(client.view().revision(), rev0);

    // 2. icon_id is set and cleared by 0 (Patch::Clear).
    client.inner.lock().handle_command_lines(
        "notifycliententerview cfid=0 ctid=3 reasonid=0 clid=40 client_nickname=n40 client_icon_id=123",
        &sender,
    );
    assert_eq!(client.view().client(40).unwrap().icon_id, Some(123));

    client
        .inner
        .lock()
        .handle_command_lines("notifyclientupdated clid=40 client_icon_id=0", &sender);
    let u1 = tokio::time::timeout(Duration::from_secs(1), upd_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(u1.changes.icon_id, Patch::Clear);
    assert_eq!(client.view().client(40).unwrap().icon_id, None);

    // 3. notifyclientchannelgroupchanged rewrites the roster only when cid matches the current channel.
    client.inner.lock().handle_command_lines(
        "notifyclientchannelgroupchanged cgid=8 cid=99 clid=40 invokerid=1 invokername=Admin invokeruid=adm=",
        &sender,
    );
    let cg1 = tokio::time::timeout(Duration::from_secs(1), cg_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (cg1.client_id, cg1.channel_id, cg1.channel_group_id),
        (40, 99, 8)
    );
    assert_eq!(client.view().client(40).unwrap().channel_group_id, None);

    client.inner.lock().handle_command_lines(
        "notifyclientchannelgroupchanged cgid=8 cid=3 clid=40 invokerid=1 invokername=Admin invokeruid=adm=",
        &sender,
    );
    let cg2 = tokio::time::timeout(Duration::from_secs(1), cg_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (cg2.client_id, cg2.channel_id, cg2.channel_group_id),
        (40, 3, 8)
    );
    assert_eq!(client.view().client(40).unwrap().channel_group_id, Some(8));
}

#[tokio::test]
async fn channel_unsubscribe_drops_its_clients_before_the_event() {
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
        inner.clid = 1;
        {
            let mut view = inner.view.write();
            view.reset();
            view.set_self_id(1);
            view.finish();
        }
        for (id, cid) in [(1, 5), (2, 5), (3, 6)] {
            inner.handle_command_str(
                &format!(
                    "notifycliententerview cfid=0 ctid={cid} reasonid=0 clid={id} client_nickname=n{id} \
                     client_unique_identifier=u{id} client_type=0"
                ),
                &sender,
            );
        }
    }
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let probe = Arc::clone(&client);
    let _ = client.on(
        EventName::ChannelUnsubscribed,
        Arc::new(move |event| {
            let ids: Vec<i32> = probe.view().clients().iter().map(|c| c.id).collect();
            let _ = tx.send((event, ids));
        }),
    );
    client
        .inner
        .lock()
        .handle_command_str("notifychannelunsubscribed cid=5", &sender);
    let (event, ids) = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("timeout waiting for unsubscribe event")
        .expect("event received");
    assert!(matches!(event, Event::ChannelUnsubscribed(ev) if ev.channel_id == 5));
    assert_eq!(ids, [1, 3]);
}

#[tokio::test]
async fn view_groups_absorption_coalescing_and_list_apis() {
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
        inner.clid = 1;
        {
            let mut view = inner.view.write();
            view.reset();
            view.set_self_id(1);
            view.finish();
        }
        inner.cmd_track.signal_welcome_complete();
    }

    assert!(!client.view().groups_loaded());
    assert!(client.view().server_groups().is_empty());
    assert!(client.view().channel_groups().is_empty());

    let (vc_tx, mut vc_rx) = tokio::sync::mpsc::unbounded_channel::<u64>();
    let _ = client.on(
        EventName::ViewChanged,
        Arc::new(move |ev| {
            if let Event::ViewChanged(v) = ev {
                let _ = vc_tx.send(v.revision);
            }
        }),
    );

    // Channel group list, client enter, and server group list arrive in one packet: ViewChanged fires once.
    let packet_text = concat!(
        "notifychannelgrouplist cgid=5 name=Channel\\sAdmin type=1 iconid=100 savedb=1 sortid=0 namemode=0 n_modifyp=75 n_member_addp=50 n_member_removep=50",
        "|cgid=8 name=Guest type=1 iconid=0 savedb=0 sortid=0 namemode=0 n_modifyp=75 n_member_addp=0 n_member_removep=0\n",
        "notifycliententerview cfid=0 ctid=1 reasonid=0 clid=40 client_nickname=Bob client_unique_identifier=u40 client_type=0\n",
        "notifyservergrouplist sgid=6 name=Server\\sAdmin type=1 iconid=-1285107717 savedb=1 sortid=1 namemode=1 n_modifyp=75 n_member_addp=75 n_member_removep=75",
        "|sgid=8 name=Guest type=1 iconid=0 savedb=0 sortid=2 namemode=0 n_modifyp=75 n_member_addp=0 n_member_removep=0"
    );
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_lines(packet_text, &sender);
    }
    Client::flush_deferred_events(&client.inner);

    let rev = tokio::time::timeout(Duration::from_secs(1), vc_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rev, client.view().revision());
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(
        vc_rx.try_recv().is_err(),
        "same-packet updates coalesce into one ViewChanged"
    );

    assert!(client.view().groups_loaded());
    assert_eq!(client.view().server_groups().len(), 2);
    assert_eq!(client.view().channel_groups().len(), 2);

    let sg6 = client
        .view()
        .server_groups()
        .into_iter()
        .find(|g| g.id == 6)
        .expect("sg6");
    assert_eq!(sg6.name, "Server Admin");
    assert_eq!(sg6.group_type, 1);
    assert_eq!(sg6.icon_id, Some(3_009_859_579));
    assert!(sg6.save_db);
    assert_eq!(sg6.sort_id, 1);
    assert_eq!(sg6.name_mode, 1);
    assert_eq!(sg6.modify_power, 75);
    assert_eq!(
        client
            .view()
            .server_groups()
            .into_iter()
            .find(|g| g.id == 8)
            .unwrap()
            .icon_id,
        None
    );
    assert_eq!(
        client
            .view()
            .channel_groups()
            .into_iter()
            .find(|g| g.id == 5)
            .unwrap()
            .name,
        "Channel Admin"
    );

    // Receiving an identical list again neither advances the revision nor fires ViewChanged.
    let before_rev = client.view().revision();
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifyservergrouplist sgid=6 name=Server\\sAdmin type=1 iconid=-1285107717 savedb=1 sortid=1 namemode=1 n_modifyp=75 n_member_addp=75 n_member_removep=75|sgid=8 name=Guest type=1 iconid=0 savedb=0 sortid=2 namemode=0 n_modifyp=75 n_member_addp=0 n_member_removep=0",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner);
    assert_eq!(client.view().revision(), before_rev);
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(vc_rx.try_recv().is_err());

    // list_channels / list_server_groups / list_channel_groups parse rows and tolerate an empty 1281 result.
    let inner_arc = Arc::clone(&client.inner);
    let sender_cmd = client.handler.lock().create_packet_sender();
    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
        let rc: i32 = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner_arc.lock();
        if line.starts_with("channellist ") {
            inner.handle_command_str(
                "cid=1 cpid=0 channel_order=0 channel_name=Main channel_topic=Welcome channel_flag_default=1 channel_flag_permanent=1 channel_maxclients=-1 channel_flag_maxclients_unlimited=1 total_clients=3 seconds_empty=-1",
                &sender_cmd,
            );
            inner.cmd_track.resolve(rc, None);
        } else if line.starts_with("servergrouplist ") {
            inner.handle_command_str(
                "notifyservergrouplist sgid=10 name=Mod type=1 iconid=55 savedb=1 sortid=3 namemode=0 n_modifyp=75 n_member_addp=60 n_member_removep=60",
                &sender_cmd,
            );
            inner.cmd_track.resolve(rc, None);
        } else if line.starts_with("channelgrouplist ") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    code: 1281,
                    server_message: "database empty result set".into(),
                    extra_message: None,
                    failed_permission_id: None,
                    failed_permission: None,
                }),
            );
        }
        Box::pin(async { Ok(()) })
    });

    let channels = crate::core::api::list_channels(&*client, None)
        .await
        .unwrap();
    assert_eq!(channels.len(), 1);
    assert_eq!(channels[0].topic, "Welcome");
    assert_eq!(channels[0].description, None);
    assert!(channels[0].is_default);
    assert_eq!(channels[0].total_clients, Some(3));
    assert_eq!(channels[0].empty_for_ms, None);

    let sgs = crate::core::api::list_server_groups(&*client, None)
        .await
        .unwrap();
    assert_eq!(sgs.len(), 1);
    assert_eq!(sgs[0].id, 10);
    assert_eq!(sgs[0].name, "Mod");
    assert_eq!(sgs[0].icon_id, Some(55));
    // The response also refreshes the ViewStore cache.
    assert_eq!(
        client
            .view()
            .server_groups()
            .into_iter()
            .find(|g| g.id == 10)
            .unwrap()
            .name,
        "Mod"
    );

    // 1281 empty result returns an empty list.
    let cgs = crate::core::api::list_channel_groups(&*client, None)
        .await
        .unwrap();
    assert!(cgs.is_empty());
}

#[tokio::test]
async fn view_changed_coalesces_across_packets_in_one_turn_and_fires_after_disconnected() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.reset_for_connect();
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.clid = 1;
        inner.view.write().set_self_id(1);
        inner.view.write().finish();
    }

    let order = Arc::new(Mutex::new(Vec::<String>::new()));
    let (vc_tx, mut vc_rx) = tokio::sync::mpsc::unbounded_channel::<u64>();
    {
        let order = Arc::clone(&order);
        let _ = client.on(
            EventName::ChannelCreated,
            Arc::new(move |ev| {
                if let Event::ChannelCreated(c) = ev {
                    order
                        .lock()
                        .push(format!("channelCreated:{}", c.channel_id));
                }
            }),
        );
    }
    {
        let order = Arc::clone(&order);
        let _ = client.on(
            EventName::Disconnected,
            Arc::new(move |_| {
                order.lock().push("disconnected".to_string());
            }),
        );
    }
    {
        let order = Arc::clone(&order);
        let _ = client.on(
            EventName::ViewChanged,
            Arc::new(move |ev| {
                if let Event::ViewChanged(v) = ev {
                    order.lock().push(format!("viewChanged:{}", v.revision));
                    let _ = vc_tx.send(v.revision);
                }
            }),
        );
    }

    // 1. Multiple separate packet lines arriving before the drain turn coalesce into one ViewChanged.
    {
        let mut inner = client.inner.lock();
        inner.handle_command_lines(
            "notifychannelcreated cid=2 cpid=0 channel_order=0 channel_name=Two invokerid=1",
            &sender,
        );
        inner.handle_command_lines(
            "notifychannelcreated cid=3 cpid=0 channel_order=2 channel_name=Three invokerid=1",
            &sender,
        );
        inner.handle_command_lines(
            "notifychannelcreated cid=4 cpid=0 channel_order=3 channel_name=Four invokerid=1",
            &sender,
        );
    }

    let rev = tokio::time::timeout(Duration::from_secs(1), vc_rx.recv())
        .await
        .expect("coalesced viewChanged timeout")
        .expect("channel open");
    assert_eq!(rev, client.view().revision());
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        vc_rx.try_recv().is_err(),
        "multiple packets in one turn must emit only one ViewChanged"
    );
    assert_eq!(
        *order.lock(),
        vec![
            "channelCreated:2".to_string(),
            "channelCreated:3".to_string(),
            "channelCreated:4".to_string(),
            format!("viewChanged:{rev}"),
        ]
    );

    // 2. Unexpected disconnect emits Disconnected BEFORE the Stale ViewChanged.
    order.lock().clear();
    client.inner.lock().handle_connection_closed(None);
    let stale_rev = tokio::time::timeout(Duration::from_secs(1), vc_rx.recv())
        .await
        .expect("stale viewChanged timeout")
        .expect("channel open");
    assert_eq!(stale_rev, client.view().revision());
    assert_eq!(
        *order.lock(),
        vec![
            "disconnected".to_string(),
            format!("viewChanged:{stale_rev}")
        ]
    );

    // 3. Explicit disconnect() also emits Disconnected BEFORE the Stale ViewChanged,
    //    and both have run by the time disconnect().await resolves.
    order.lock().clear();
    client.reset_for_connect();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.view.write().finish();
    }
    client.disconnect().await.expect("disconnect ok");
    let explicit_stale_rev = client.view().revision();
    assert_eq!(
        *order.lock(),
        vec![
            "disconnected".to_string(),
            format!("viewChanged:{explicit_stale_rev}"),
        ]
    );
}
