//! Command execution, throttling, flood retry, cancellation, and query correlation tests.

use std::time::Duration;

use super::super::commands::exec_command_parts;
use super::super::*;

#[tokio::test]
async fn subscription_and_client_query_apis_and_no_auto_subscribe() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_rec = Arc::clone(&sent);
    let inner = Arc::clone(&client.inner);
    let sender_for_mock = client.handler.lock().create_packet_sender();

    client.inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        sent_rec.lock().push(line.clone());
        let rc: i32 = line
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .unwrap()
            .parse()
            .unwrap();
        let mut inner = inner.lock();
        if line.starts_with("channelsubscribe cid=99") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    id: "2568".into(),
                    server_message: "insufficient client permissions".into(),
                    extra_message: None,
                    failed_permission_id: None,
                    failed_permission: None,
                }),
            );
        } else if line.starts_with("clientlist ") {
            inner.handle_command_lines(
                "clid=7 cid=3 client_database_id=12 client_nickname=Foo\\\\sBar\\sBaz client_type=0 client_unique_identifier=uid7 client_servergroups=6,8 client_icon_id=0 client_flag_avatar=",
                &sender_for_mock,
            );
            inner.cmd_track.resolve(rc, None);
        } else if line.starts_with("clientfind pattern=missing") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    id: "512".into(),
                    server_message: "invalid clientID".into(),
                    extra_message: None,
                    failed_permission_id: None,
                    failed_permission: None,
                }),
            );
        } else if line.starts_with("clientfind pattern=empty") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    id: "1281".into(),
                    server_message: "database empty result set".into(),
                    extra_message: None,
                    failed_permission_id: None,
                    failed_permission: None,
                }),
            );
        } else if line.starts_with("clientfind pattern=denied") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    id: "2568".into(),
                    server_message: "insufficient client permissions".into(),
                    extra_message: None,
                    failed_permission_id: None,
                    failed_permission: None,
                }),
            );
        } else if line.starts_with("clientfind ") {
            inner.handle_command_lines(
                "clid=7 client_nickname=Alice\\sOne cid=3|clid=8 client_nickname=Alice\\sTwo",
                &sender_for_mock,
            );
            inner.cmd_track.resolve(rc, None);
        } else if line.starts_with("clientgetuidfromclid ") {
            inner.handle_command_lines("cluid=uid7= clid=7 nickname=Alice\\sOne", &sender_for_mock);
            inner.cmd_track.resolve(rc, None);
        } else if line.starts_with("clientgetids cluid=none") {
            inner.cmd_track.resolve(
                rc,
                Some(Error::ServerError {
                    id: "1281".into(),
                    server_message: "database empty result set".into(),
                    extra_message: None,
                    failed_permission_id: None,
                    failed_permission: None,
                }),
            );
        } else if line.starts_with("clientgetids ") {
            inner.handle_command_lines(
                "cluid=uid7= clid=7 name=Alice\\sOne|cluid=uid7= clid=19 name=Alice\\sAlt",
                &sender_for_mock,
            );
            inner.cmd_track.resolve(rc, None);
        } else {
            inner.cmd_track.resolve(rc, None);
        }
        Box::pin(async { Ok(()) })
    });

    // 1. Finishing the welcome stream sends no subscribe command automatically.
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=1\nchannellist cid=1 pid=0 channel_order=0 channel_name=Lobby\nchannellistfinished",
            &sender,
        );
    }
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(sent.lock().is_empty());

    // 2. Channel subscribe/unsubscribe commands and their errors pass through unchanged.
    client.subscribe_channel(5).await.unwrap();
    assert!(
        sent.lock()
            .last()
            .unwrap()
            .starts_with("channelsubscribe cid=5 ")
    );
    client.unsubscribe_channel(5).await.unwrap();
    assert!(
        sent.lock()
            .last()
            .unwrap()
            .starts_with("channelunsubscribe cid=5 ")
    );
    client.subscribe_all_channels().await.unwrap();
    assert!(
        sent.lock()
            .last()
            .unwrap()
            .starts_with("channelsubscribeall ")
    );
    client.unsubscribe_all_channels().await.unwrap();
    assert!(
        sent.lock()
            .last()
            .unwrap()
            .starts_with("channelunsubscribeall ")
    );
    let sub_err = client.subscribe_channel(99).await.unwrap_err();
    assert!(matches!(sub_err, Error::ServerError { id, .. } if id == "2568"));

    // 3. list_clients honors ClientListOptions and no longer unescapes client_nickname twice.
    let listed = client
        .list_clients(ClientListOptions {
            uid: true,
            away: true,
            groups: true,
            icon: true,
            ..ClientListOptions::default()
        })
        .await
        .unwrap();
    let list_cmd = sent.lock().last().unwrap().clone();
    assert!(list_cmd.starts_with("clientlist -uid -away -groups -icon "));
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].id, 7);
    assert_eq!(listed[0].nickname, "Foo\\sBar Baz");
    assert_eq!(listed[0].uid.as_deref(), Some("uid7"));
    assert_eq!(listed[0].server_groups.as_deref(), Some(&[6, 8][..]));
    assert_eq!(listed[0].icon_id, None);
    assert_eq!(listed[0].avatar_hash, None);

    // 4. find_clients honors optional -cid / -chuid, returns an empty list for 512 / 1281, and passes other errors through.
    let found = client
        .find_clients(
            "Alice",
            ClientFindOptions {
                channel_id: true,
                channel_uid: true,
            },
        )
        .await
        .unwrap();
    assert!(
        sent.lock()
            .last()
            .unwrap()
            .starts_with("clientfind pattern=Alice -cid -chuid ")
    );
    assert_eq!(
        found,
        vec![
            ClientMatch {
                id: 7,
                nickname: "Alice One".into(),
                channel_id: Some(3),
                channel_uid: None,
            },
            ClientMatch {
                id: 8,
                nickname: "Alice Two".into(),
                channel_id: Some(3),
                channel_uid: None,
            },
        ]
    );
    assert!(
        client
            .find_clients("missing", ClientFindOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .find_clients("empty", ClientFindOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        client
            .find_clients("denied", ClientFindOptions::default())
            .await,
        Err(Error::ServerError { id, .. }) if id == "2568"
    ));

    // 5. get_client_uid_info_by_id and get_client_ids (including 1281 returning empty).
    let uid_info = client.get_client_uid_info_by_id(7).await.unwrap();
    assert_eq!(
        uid_info,
        ClientUidInfo {
            client_id: 7,
            uid: "uid7=".into(),
            nickname: "Alice One".into(),
            mytsid: String::new(),
        }
    );
    let matches = client.get_client_ids("uid7=").await.unwrap();
    assert_eq!(matches.len(), 2);
    assert_eq!(matches[0].id, 7);
    assert_eq!(matches[0].nickname, "Alice One");
    assert_eq!(matches[1].id, 19);
    assert_eq!(matches[1].nickname, "Alice Alt");
    assert!(client.get_client_ids("none").await.unwrap().is_empty());
}

#[test]
fn effective_permissions_update_and_revoke_without_polluting_commands() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
        let (rc, mut result) = inner.cmd_track.register_command("servergrouplist");
        inner.handle_command_str(
            "notifyclientneededpermissions permid=42 permvalue=75",
            &sender,
        );
        inner.handle_command_str("notifyservergrouplist sgid=6 name=Admin type=1", &sender);
        inner.cmd_track.resolve(rc, None);
        let rows = result.try_recv().unwrap().data;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0]["sgid"], "6");
    }
    assert_eq!(client.permission_value(42), Some(75));
    client
        .inner
        .lock()
        .handle_command_str("notifyclientneededpermissions permid=42", &sender);
    assert_eq!(client.permission_value(42), None);
}

#[tokio::test]
async fn explicit_flood_refusal_retries_with_a_new_return_code() {
    for (id, extra, expected) in [
        ("524", Some("retry in 1ms"), 2),
        ("1024", Some("retry in 1ms"), 1),
        ("524", None, 1),
        ("524", Some("please wait 600 seconds"), 1),
    ] {
        let client = Client::new(
            crate::client::crypto::generate_identity(0),
            "127.0.0.1:9987".into(),
            "test".into(),
            ClientOptions::default(),
        );
        let sent = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&sent);
        let inner = Arc::clone(&client.inner);
        inner.lock().mock_transport = true;
        *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
            let rc = line
                .split("return_code=")
                .last()
                .unwrap()
                .parse::<i32>()
                .unwrap();
            let mut sent = recorded.lock();
            sent.push(rc);
            let error = (sent.len() == 1).then(|| Error::ServerError {
                id: id.into(),
                server_message: "refused".into(),
                extra_message: extra.map(str::to_string),
                failed_permission_id: None,
                failed_permission: None,
            });
            inner.lock().cmd_track.resolve(rc, error);
            Box::pin(async { Ok(()) })
        });
        let result = client
            .exec_command("setclientchannelgroup cgid=1 cid=2 cldbid=3", 1000)
            .await;
        assert_eq!(sent.lock().len(), expected);
        assert_eq!(result.is_ok(), expected == 2);
        if expected == 2 {
            let sent = sent.lock();
            assert_ne!(sent[0], sent[1]);
        }
    }
}

#[tokio::test]
async fn command_deadline_includes_waiting_for_the_throttle() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    client.throttle.lock().await.hold(Duration::from_secs(1));
    client.inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(|_| panic!("timed out command must not be sent"));
    assert!(matches!(
        client.exec_command("clientinfo clid=1", 10).await,
        Err(Error::CommandTimeout { .. })
    ));
}

#[tokio::test]
async fn failed_send_does_not_block_the_next_notification_query() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    client.inner.lock().cmd_track.signal_welcome_complete();
    client.inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() =
        Arc::new(|_| Box::pin(async { Err(Error::Teamspeak("send failed".into())) }));
    assert!(client.exec_command("servergrouplist", 1000).await.is_err());
    *client.final_cmd_handler.lock() = Arc::new(|_| Box::pin(std::future::pending()));
    assert!(matches!(
        client.exec_command("servergrouplist", 10).await,
        Err(Error::CommandTimeout { .. })
    ));
    let inner = Arc::clone(&client.inner);
    inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock();
        inner.cmd_track.buffer_notification(
            "notifyfilelist",
            [("name".into(), "fixture".into())].into_iter().collect(),
        );
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });
    assert_eq!(
        client
            .exec_command_with_response("ftgetfilelist cid=1 path=/", 1000)
            .await
            .unwrap()[0]["name"],
        "fixture"
    );
    assert!(
        client
            .exec_command("sendtextmessage msg=hi\\sreturn_code=1", 1000)
            .await
            .is_ok()
    );
    assert!(
        client
            .exec_command("servergrouplist return_code=123", 1000)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn disconnected_permissions_stay_empty_and_clearing_notifies_subscribers() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    client.on_own_permissions_changed(Arc::new(move |_| {
        let _ = tx.send(());
    }));
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.own_permissions.insert(42, 75);
        inner.status = ClientStatus::Disconnected;
        inner.reset_session_metadata();
        inner.handle_command_str(
            "notifyclientneededpermissions permid=42 permvalue=75",
            &sender,
        );
    }
    tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(client.permission_value(42), None);
    client.inner.lock().own_permissions.insert(42, 75);
    client.reset_for_connect();
    tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(client.permission_value(42), None);
}

#[tokio::test]
async fn own_permissions_batch_events_accessors_and_channel_move_preservation() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.clid = 7;
        inner.view.write().set_self_id(7);
        inner.view.write().finish();
        inner.handle_command_str(
            "notifycliententerview cfid=0 ctid=1 reasonid=0 clid=7 client_nickname=test",
            &sender,
        );
    }

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let probe = Arc::clone(&client);
    client.on_own_permissions_changed(Arc::new(move |_| {
        let _ = tx.send(probe.own_permissions());
    }));

    // 1. Multi-row notifyclientneededpermissions emits OwnPermissionsChanged once.
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_str(
            "notifyclientneededpermissions permid=10 permvalue=50|permid=20 permvalue=75|permid=30 permvalue=1",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);

    let snap = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("batched event")
        .unwrap();
    assert_eq!(snap, HashMap::from([(10, 50), (20, 75), (30, 1)]));
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        rx.try_recv().is_err(),
        "multi-row update must emit OwnPermissionsChanged only once"
    );

    // 2. Identical values emit 0 events.
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_str(
            "notifyclientneededpermissions permid=10 permvalue=50|permid=20 permvalue=75",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        rx.try_recv().is_err(),
        "unchanged values must not emit OwnPermissionsChanged"
    );

    // 3. Removing an absent permission emits 0 events; empty permvalue removes an existing key and emits 1 event.
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_str(
            "notifyclientneededpermissions permid=999 permvalue=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(rx.try_recv().is_err());

    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        // Put absent permvalue first so split_command_rows does not inherit permvalue= onto it.
        inner.handle_command_str(
            "notifyclientneededpermissions permid=30|permid=20 permvalue=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);
    let after_revoke = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("revoke event")
        .unwrap();
    assert_eq!(after_revoke, HashMap::from([(10, 50)]));
    assert_eq!(client.permission_value(20), None);
    assert_eq!(client.permission_value(30), None);
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(rx.try_recv().is_err());

    // 4. Cross-channel move does NOT wipe own_permissions.
    client
        .inner
        .lock()
        .handle_command_str("notifyclientmoved clid=7 cfid=1 ctid=2 reasonid=0", &sender);
    assert_eq!(client.own_permissions(), HashMap::from([(10, 50)]));
    assert_eq!(client.permission_value(10), Some(50));

    // 5. clear_own_permissions emits once when non-empty and never when already empty.
    client.clear_own_permissions();
    assert!(!client.inner.lock().defer_events);
    let cleared = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("clear event")
        .unwrap();
    assert!(cleared.is_empty());
    assert!(client.own_permissions().is_empty());

    client.clear_own_permissions();
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(rx.try_recv().is_err());
}

#[tokio::test]
async fn own_permissions_ordering_net_zero_and_no_post_disconnect_duplicate() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.clid = 7;
        inner.view.write().set_self_id(7);
        inner.view.write().finish();
        inner.handle_command_str(
            "notifycliententerview cfid=0 ctid=1 reasonid=0 clid=7 client_nickname=test",
            &sender,
        );
    }

    let (ev_tx, mut ev_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let tx_perm = ev_tx.clone();
    client.on_own_permissions_changed(Arc::new(move |_| {
        let _ = tx_perm.send("own_permissions_changed".to_string());
    }));
    let tx_notif = ev_tx.clone();
    client.on(
        EventName::Notification,
        Arc::new(move |ev| {
            if let Event::Notification(n) = ev {
                let permid = n.params.get("permid").cloned().unwrap_or_default();
                let _ = tx_notif.send(format!("notification:{}:{permid}", n.name));
            }
        }),
    );
    let tx_disc = ev_tx.clone();
    client.on_disconnected(Arc::new(move |_| {
        let _ = tx_disc.send("disconnected".to_string());
    }));

    // (a) OwnPermissionsChanged fires BEFORE catch-all Event::Notification for the multi-row batch.
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_str(
            "notifyclientneededpermissions permid=10 permvalue=50|permid=20 permvalue=75",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);
    let mut seq = Vec::new();
    for _ in 0..3 {
        seq.push(
            tokio::time::timeout(Duration::from_secs(1), ev_rx.recv())
                .await
                .expect("ordered event")
                .unwrap(),
        );
    }
    assert_eq!(
        seq,
        vec![
            "own_permissions_changed",
            "notification:notifyclientneededpermissions:10",
            "notification:notifyclientneededpermissions:20",
        ]
    );

    // (b) Net-zero 50 -> 99 -> 50 emits 0 OwnPermissionsChanged (still emits Notification rows).
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_str(
            "notifyclientneededpermissions permid=10 permvalue=99|permid=10 permvalue=50",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);
    let mut net_zero_seq = Vec::new();
    for _ in 0..2 {
        net_zero_seq.push(
            tokio::time::timeout(Duration::from_secs(1), ev_rx.recv())
                .await
                .expect("net-zero notification")
                .unwrap(),
        );
    }
    assert_eq!(
        net_zero_seq,
        vec![
            "notification:notifyclientneededpermissions:10",
            "notification:notifyclientneededpermissions:10",
        ]
    );
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        ev_rx.try_recv().is_err(),
        "net-zero permission change must emit 0 OwnPermissionsChanged"
    );

    // (c) Self-disconnect alongside notifyclientneededpermissions does not emit
    // OwnPermissionsChanged after Disconnected.
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifyclientneededpermissions permid=30 permvalue=1\n\
             notifyclientleftview clid=7 reasonid=5\n\
             notifyclientneededpermissions permid=40 permvalue=2",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);
    let mut disconnect_seq = Vec::new();
    while let Ok(Some(item)) = tokio::time::timeout(Duration::from_millis(50), ev_rx.recv()).await {
        disconnect_seq.push(item);
    }
    let disc_pos = disconnect_seq
        .iter()
        .position(|e| e == "disconnected")
        .expect("disconnected event emitted");
    assert!(
        !disconnect_seq[disc_pos + 1..]
            .iter()
            .any(|e| e == "own_permissions_changed"),
        "OwnPermissionsChanged must never fire after Disconnected: {disconnect_seq:?}"
    );
    assert!(client.own_permissions().is_empty());
}

#[test]
fn clear_own_permissions_releases_lock_before_synchronous_listener() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    ));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_cb = Arc::clone(&seen);
    let probe = Arc::clone(&client);
    client.on_own_permissions_changed(Arc::new(move |_| {
        seen_cb.lock().push(probe.own_permissions());
    }));

    client.clear_own_permissions();
    assert!(seen.lock().is_empty());

    client.inner.lock().own_permissions.insert(7, 100);
    client.clear_own_permissions();
    assert_eq!(seen.lock().len(), 1);
    assert!(seen.lock()[0].is_empty());
    assert!(client.own_permissions().is_empty());
    assert!(!client.inner.lock().defer_events);
}

#[tokio::test]
async fn own_permissions_strict_permid_and_malformed_permvalue_guard() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    client.reset_for_connect();
    let client = Arc::new(client);
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
    }

    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let probe = Arc::clone(&client);
    client.on_own_permissions_changed(Arc::new(move |_| {
        let _ = tx.send(probe.own_permissions());
    }));

    // Seed valid positive, negative, and zero permission values.
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_str(
            "notifyclientneededpermissions permid=10 permvalue=50|permid=20 permvalue=-1|permid=30 permvalue=0",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);
    let seeded = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("seed event")
        .unwrap();
    assert_eq!(seeded, HashMap::from([(10, 50), (20, -1), (30, 0)]));

    // Malformed non-empty permvalue (abc, +5, whitespace-padded, whitespace-only, --1, bare -, i32 overflow/underflow) must NOT delete existing cached values.
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_str(
            "notifyclientneededpermissions permid=10 permvalue=abc|permid=10 permvalue=+5|permid=20 permvalue=\\s75\\s|permid=20 permvalue=\\s|permid=30 permvalue=--1|permid=30 permvalue=-|permid=10 permvalue=2147483648|permid=20 permvalue=-2147483649",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        rx.try_recv().is_err(),
        "malformed permvalue must not emit OwnPermissionsChanged"
    );
    assert_eq!(
        client.own_permissions(),
        HashMap::from([(10, 50), (20, -1), (30, 0)])
    );

    // Invalid permid (0, -1, +10, u32 overflow, whitespace-padded, non-digit) must be ignored without inserting 0 or mutating cached values.
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_str(
            "notifyclientneededpermissions permid=0 permvalue=99|permid=-1 permvalue=99|permid=+10 permvalue=99|permid=4294967296 permvalue=99|permid=\\s10\\s permvalue=99|permid=abc permvalue=99",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        rx.try_recv().is_err(),
        "invalid permid rows must not emit OwnPermissionsChanged"
    );
    assert_eq!(client.permission_value(0), None);
    assert_eq!(
        client.own_permissions(),
        HashMap::from([(10, 50), (20, -1), (30, 0)])
    );

    // Absent permvalue and empty permvalue="" DO remove existing cached permissions.
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_str(
            "notifyclientneededpermissions permid=10|permid=20 permvalue=",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner, &client.final_event_handler);
    let after_revoke = tokio::time::timeout(Duration::from_secs(1), rx.recv())
        .await
        .expect("revoke event")
        .unwrap();
    assert_eq!(after_revoke, HashMap::from([(30, 0)]));
    assert_eq!(client.permission_value(10), None);
    assert_eq!(client.permission_value(20), None);
    assert_eq!(client.permission_value(30), Some(0));
}

#[tokio::test]
async fn get_channel_info_parses_nameless_row_and_fills_channel_id() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }
    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        *recorded.lock() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock();
        inner.handle_command_str(
            "channel_name=Lobby\\s1 pid=2 channel_order=5 channel_topic=Topic \
             channel_description=Rules\\sand\\sinfo channel_flag_password=1 \
             channel_maxclients=16 channel_flag_maxclients_unlimited=0 \
             channel_codec=4 channel_icon_id=-1",
            &sender,
        );
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    let info = client.get_channel_info(42).await.unwrap();
    assert!(
        seen_cmd
            .lock()
            .starts_with("channelinfo cid=42 return_code=")
    );
    assert_eq!(info.id, 42);
    assert_eq!(info.parent_id, 2);
    assert_eq!(info.order, 5);
    assert_eq!(info.name, "Lobby 1");
    assert_eq!(info.topic.as_deref(), Some("Topic"));
    assert_eq!(info.description.as_deref(), Some("Rules and info"));
    assert_eq!(info.password_protected, Some(true));
    assert_eq!(info.max_clients, Some(16));
    assert_eq!(info.is_max_clients_unlimited, Some(false));
    assert_eq!(info.codec, Some(4));
    assert_eq!(info.icon_id, Some(u32::MAX));
}

#[tokio::test]
async fn get_channel_description_matches_target_channel_and_preserves_directory() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    );
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
        let mut view = inner.view.write();
        view.reset();
        view.collect_channel(ChannelInfo {
            id: 7,
            name: "Lobby".into(),
            topic: Some("Cached Topic".into()),
            ..ChannelInfo::default()
        });
        view.finish();
    }

    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    let sender_for_cmd = client.handler.lock().create_packet_sender();
    client.inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        *recorded.lock() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock();
        inner.handle_command_str(
            "notifychanneledited cid=7 reasonid=10 invokerid=2 channel_topic=Updated\\sTopic",
            &sender_for_cmd,
        );
        inner.handle_command_str(
            "notifychanneledited cid=8 reasonid=9 channel_description=Other\\schannel",
            &sender_for_cmd,
        );
        inner.handle_command_str(
            "notifychanneledited cid=7 reasonid=9 channel_description=Channel\\srules\\nhere",
            &sender_for_cmd,
        );
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    let desc = client.get_channel_description(7).await.unwrap();
    assert!(
        seen_cmd
            .lock()
            .starts_with("channelgetdescription cid=7 return_code=")
    );
    assert_eq!(desc, "Channel rules\nhere");
    let channels = client.channels();
    assert_eq!(channels[0].topic.as_deref(), Some("Updated Topic"));
    assert_eq!(channels[0].description, None);

    let inner = Arc::clone(&client.inner);
    inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock();
        inner.handle_command_str(
            "notifychanneledited cid=7 reasonid=10 invokerid=2 channel_topic=Only\\sTopic",
            &sender,
        );
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });
    assert!(client.get_channel_description(7).await.is_err());
}

#[tokio::test]
async fn send_plugin_command_executes_correct_command() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        *recorded.lock() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock();
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    // 1. Client target with id (targetmode=2 target=15)
    crate::core::api::send_plugin_command(
        &client,
        "test_cmd",
        "val 1",
        crate::core::types::PluginCommandTarget::Client,
        Some(15),
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().clone();
    assert!(executed.starts_with("plugincmd name=test_cmd data=val\\s1 targetmode=2 target=15"));

    // 2. Channel target (targetmode=0)
    crate::core::api::send_plugin_command(
        &client,
        "test_cmd",
        "hello",
        crate::core::types::PluginCommandTarget::CurrentChannel,
        None,
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().clone();
    assert!(executed.starts_with("plugincmd name=test_cmd data=hello targetmode=0"));

    // 3. Server target (targetmode=1)
    crate::core::api::send_plugin_command(
        &client,
        "test_cmd",
        "hello",
        crate::core::types::PluginCommandTarget::Server,
        None,
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().clone();
    assert!(executed.starts_with("plugincmd name=test_cmd data=hello targetmode=1"));

    // 4. Escaping and empty payload
    crate::core::api::send_plugin_command(
        &client,
        "b2 plug",
        "a b|c/d",
        crate::core::types::PluginCommandTarget::CurrentChannel,
        None,
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().clone();
    assert!(executed.starts_with("plugincmd name=b2\\splug data=a\\sb\\pc\\/d targetmode=0"));

    crate::core::api::send_plugin_command(
        &client,
        "plug",
        "",
        crate::core::types::PluginCommandTarget::CurrentChannel,
        None,
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().clone();
    assert!(executed.starts_with("plugincmd name=plug data= targetmode=0"));

    // 5. Client target missing id -> error
    let err = crate::core::api::send_plugin_command(
        &client,
        "test_cmd",
        "val",
        crate::core::types::PluginCommandTarget::Client,
        None,
    )
    .await;
    assert!(err.is_err());

    // 6. Non-Client target with unexpected target_id -> error
    let err = crate::core::api::send_plugin_command(
        &client,
        "test_cmd",
        "val",
        crate::core::types::PluginCommandTarget::CurrentChannel,
        Some(10),
    )
    .await;
    assert!(err.is_err());

    let err = crate::core::api::send_plugin_command(
        &client,
        "test_cmd",
        "val",
        crate::core::types::PluginCommandTarget::Server,
        Some(10),
    )
    .await;
    assert!(err.is_err());
}

#[tokio::test]
async fn send_raw_command_escapes_parameters_and_executes() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        *recorded.lock() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock();
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    let json_payload = "{\"cmd\":\"answer\",\"args\":{\"answer\":\"v=0\r\na=mid:0|1\r\n\"}}";
    client
        .send_raw_command(
            "streamsignaling",
            &[("id", "stream-1"), ("clid", "7"), ("json", json_payload)],
        )
        .await
        .expect("send_raw_command succeeded");

    let executed = seen_cmd.lock().clone();
    assert!(executed.starts_with(
        "streamsignaling id=stream-1 clid=7 json={\"cmd\":\"answer\",\"args\":{\"answer\":\"v=0\\r\\na=mid:0\\p1\\r\\n\"}} return_code="
    ));
}

#[tokio::test]
async fn send_raw_command_validates_cmd_key_and_nul() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));

    // 1. Invalid command name
    assert!(client.send_raw_command("", &[("k", "v")]).await.is_err());
    assert!(
        client
            .send_raw_command("cmd with space", &[("k", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("cmd=1", &[("k", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("cmd|pipe", &[("k", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("cmd\0nul", &[("k", "v")])
            .await
            .is_err()
    );

    // 2. Invalid parameter key
    assert!(
        client
            .send_raw_command("testcmd", &[("", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("testcmd", &[("key with space", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("testcmd", &[("key=bad", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("testcmd", &[("key|bad", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("testcmd", &[("key\nbad", "v")])
            .await
            .is_err()
    );
    assert!(
        client
            .send_raw_command("testcmd", &[("key\0bad", "v")])
            .await
            .is_err()
    );

    // 3. NUL in parameter value
    assert!(
        client
            .send_raw_command("testcmd", &[("key", "val\0with_nul")])
            .await
            .is_err()
    );
}

#[tokio::test]
async fn server_info_tracks_initserver_edits_queries_and_disconnect() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    assert!(client.server_info().is_none());

    let (info_tx, mut info_rx) = tokio::sync::mpsc::unbounded_channel();
    let (edited_tx, mut edited_rx) = tokio::sync::mpsc::unbounded_channel();
    let (raw_tx, mut raw_rx) = tokio::sync::mpsc::unbounded_channel();
    let (connected_seen_info_tx, mut connected_seen_info_rx) =
        tokio::sync::mpsc::unbounded_channel();

    let client_for_conn = Arc::clone(&client);
    client.on_connected(Arc::new(move |_| {
        let _ = connected_seen_info_tx.send(client_for_conn.server_info());
    }));
    client.on_server_info_updated(Arc::new(move |event| {
        if let Event::ServerInfoUpdated(info) = event {
            let _ = info_tx.send(*info);
        }
    }));
    client.on_server_edited(Arc::new(move |event| {
        if let Event::ServerEdited(evt) = event {
            let _ = edited_tx.send(evt);
        }
    }));
    client.on_raw_notification(Arc::new(move |event| {
        if let Event::RawNotification { name, .. } = event {
            let _ = raw_tx.send(name);
        }
    }));

    let sender = client.handler.lock().create_packet_sender();

    // 1. initserver writes the initial snapshot (without unique_identifier) and it is readable before on_connected.
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_str(
            "initserver aclid=7 client_nickname=bot virtualserver_name=Alpha\\sServer \
             virtualserver_welcomemessage=Hello\\nWorld virtualserver_icon_id=-1528016466 \
             virtualserver_maxclients=32 virtualserver_hostbanner_gfx_url=\\shttps:\\/\\/example.com\\/b.png\\s \
             virtualserver_platform=Linux virtualserver_version=3.13.8\\s[Build:\\s1]",
            &sender,
        );
    }

    let connected_info =
        tokio::time::timeout(Duration::from_secs(1), connected_seen_info_rx.recv())
            .await
            .expect("connected handler timeout")
            .expect("connected handler payload")
            .expect("server_info available in on_connected");
    assert_eq!(connected_info.name, "Alpha Server");
    assert_eq!(connected_info.unique_identifier, "");
    assert_eq!(connected_info.welcome_message, "Hello\nWorld");
    assert_eq!(connected_info.icon_id, Some(2766950830));
    assert_eq!(connected_info.max_clients, Some(32));
    assert_eq!(
        connected_info.banner_image_url.as_deref(),
        Some("https://example.com/b.png")
    );
    assert_eq!(connected_info.platform, "Linux");
    assert_eq!(connected_info.version, "3.13.8 [Build: 1]");
    assert_eq!(connected_info.get_raw("aclid"), None);
    assert_eq!(connected_info.get_raw("client_nickname"), None);
    assert_eq!(
        crate::icon_file_name(connected_info.icon_id.unwrap()),
        "icon_2766950830"
    );
    assert_eq!(
        crate::classic_icon_path(connected_info.icon_id.unwrap()),
        "/icon_2766950830"
    );

    let first_evt = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
        .await
        .expect("initserver ServerInfoUpdated timeout")
        .unwrap();
    assert_eq!(first_evt, connected_info);

    // 2. notifyserveredited partial update plus empty change (TS6 welcome-message edit).
    client.inner.lock().handle_command_str(
        "notifyserveredited invokerid=5 invokername=Admin\\sOne invokeruid=uid5= \
         virtualserver_name=Beta\\sServer virtualserver_icon_id=18446744072424443899",
        &sender,
    );
    let edited = tokio::time::timeout(Duration::from_secs(1), edited_rx.recv())
        .await
        .expect("ServerEdited timeout")
        .unwrap();
    assert_eq!(edited.invoker_id, 5);
    assert_eq!(edited.invoker_name, "Admin One");
    assert_eq!(edited.invoker_uid, "uid5=");
    assert_eq!(
        edited.changes.get("virtualserver_name").map(String::as_str),
        Some("Beta Server")
    );

    let updated = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
        .await
        .expect("edited ServerInfoUpdated timeout")
        .unwrap();
    assert_eq!(updated.name, "Beta Server");
    assert_eq!(updated.icon_id, Some(3009859579));
    assert_eq!(updated.welcome_message, "Hello\nWorld");

    // Repeated identical content no longer fires ServerInfoUpdated; empty changes still fire ServerEdited.
    client.inner.lock().handle_command_str(
        "notifyserveredited invokerid=5 invokername=Admin\\sOne invokeruid=uid5=",
        &sender,
    );
    let empty_edited = tokio::time::timeout(Duration::from_secs(1), edited_rx.recv())
        .await
        .expect("empty ServerEdited timeout")
        .unwrap();
    assert!(empty_edited.changes.is_empty());
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(info_rx.try_recv().is_err());

    // 3. notifyserverupdated merges non-counter fields and filters counters.
    client.inner.lock().handle_command_str(
        "notifyserverupdated virtualserver_welcomemessage=New\\sWelcome \
         virtualserver_maxclients=64 virtualserver_clientsonline=9 virtualserver_uptime=420",
        &sender,
    );
    let after_vars = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
        .await
        .expect("notifyserverupdated ServerInfoUpdated timeout")
        .unwrap();
    assert_eq!(after_vars.name, "Beta Server");
    assert_eq!(after_vars.welcome_message, "New Welcome");
    assert_eq!(after_vars.max_clients, Some(64));
    assert_eq!(after_vars.get_raw("virtualserver_clientsonline"), None);
    assert_eq!(after_vars.get_raw("virtualserver_uptime"), None);

    // Counter-only changes do not dispatch ServerInfoUpdated.
    client.inner.lock().handle_command_str(
        "notifyserverupdated virtualserver_clientsonline=10 virtualserver_uptime=425",
        &sender,
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    assert!(info_rx.try_recv().is_err());

    // 4. get_server_info (serverinfo) fills in unique_identifier; the return value keeps counters, the cache filters them.
    client.inner.lock().cmd_track.signal_welcome_complete();
    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    let sender_for_cmd = client.handler.lock().create_packet_sender();
    client.inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        *recorded.lock() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock();
        if line.starts_with("serverinfo ") {
            inner.handle_command_str(
                "virtualserver_unique_identifier=srvUID123= virtualserver_name=Beta\\sServer \
                 virtualserver_welcomemessage=New\\sWelcome virtualserver_icon_id=0 \
                 virtualserver_maxclients=64 virtualserver_clientsonline=11 \
                 virtualserver_uptime=500",
                &sender_for_cmd,
            );
        } else if line.starts_with("servergetvariables ") {
            inner.handle_command_str(
                "notifyserverupdated virtualserver_welcomemessage=From\\sVars \
                 virtualserver_clientsonline=12",
                &sender_for_cmd,
            );
        }
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    let queried = client.get_server_info().await.unwrap();
    assert!(seen_cmd.lock().starts_with("serverinfo return_code="));
    assert_eq!(queried.unique_identifier, "srvUID123=");
    assert_eq!(queried.icon_id, None);
    assert_eq!(queried.get_raw("virtualserver_uptime"), Some("500"));

    let after_query = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
        .await
        .expect("serverinfo writeback ServerInfoUpdated timeout")
        .unwrap();
    assert_eq!(after_query.unique_identifier, "srvUID123=");
    assert_eq!(after_query.icon_id, None);
    assert_eq!(after_query.get_raw("virtualserver_uptime"), None);

    // 5. get_server_variables (servergetvariables) keeps the cached name/unique_identifier.
    let vars_info = client.get_server_variables().await.unwrap();
    assert!(
        seen_cmd
            .lock()
            .starts_with("servergetvariables return_code=")
    );
    assert_eq!(vars_info.name, "Beta Server");
    assert_eq!(vars_info.unique_identifier, "srvUID123=");
    assert_eq!(vars_info.welcome_message, "From Vars");
    let after_get_vars = tokio::time::timeout(Duration::from_secs(1), info_rx.recv())
        .await
        .expect("get_server_variables ServerInfoUpdated timeout")
        .unwrap();
    assert_eq!(after_get_vars, vars_info);

    // Neither notifyserveredited nor notifyserverupdated falls through to RawNotification.
    assert!(raw_rx.try_recv().is_err());

    // 6. Disconnect clears the cache, and a late notifyserveredited cannot revive server_info().
    client.inner.lock().handle_connection_closed(None);
    assert!(client.server_info().is_none());
    client
        .inner
        .lock()
        .handle_command_str("notifyserveredited virtualserver_name=Late", &sender);
    assert!(client.server_info().is_none());
}

#[tokio::test]
async fn cancelling_exec_command_via_select_unregisters_rc_and_keeps_next_query_clean() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let (unsent_gate_tx, unsent_gate_rx) = tokio::sync::oneshot::channel::<()>();
    let unsent_gate_rx = Arc::new(tokio::sync::Mutex::new(Some(unsent_gate_rx)));
    client.inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        let sent_tx = sent_tx.clone();
        let unsent_gate_rx = Arc::clone(&unsent_gate_rx);
        Box::pin(async move {
            let _ = sent_tx.send(line.clone());
            if line.starts_with("clientdblist ")
                && let Some(rx) = unsent_gate_rx.lock().await.take()
            {
                let _ = rx.await;
            }
            Ok(())
        })
    });

    // 1. Sent command cancelled via select! while awaiting server response: must unregister(rc).
    let exec_fut = client.exec_command_with_response("banlist", 5_000);
    let rc_sent: i32 = tokio::select! {
        _ = exec_fut => panic!("first command unexpectedly completed"),
        line = sent_rx.recv() => line
            .expect("sent line")
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .unwrap()
            .parse()
            .unwrap(),
    };
    {
        let inner = client.inner.lock();
        assert!(!inner.cmd_track.is_pending(rc_sent));
        assert!(inner.cmd_track.is_abandoned(rc_sent));
    }
    // Late server reply for the cancelled sent command is drained cleanly without leaking into later queries.
    {
        let sender = client.handler.lock().create_packet_sender();
        let mut inner = client.inner.lock();
        inner.handle_command_str("notifybanlist banid=99", &sender);
        inner.handle_command_str(&format!("error id=0 msg=ok return_code={rc_sent}"), &sender);
        assert!(!inner.cmd_track.is_in_order(rc_sent));
        assert!(!inner.cmd_track.is_abandoned(rc_sent));
    }

    // 2. Unsent command cancelled during handler send: must discard_unsent(rc) from order.
    let unsent_fut = client.exec_command_with_response("clientdblist", 5_000);
    let rc_unsent: i32 = tokio::select! {
        _ = unsent_fut => panic!("unsent command unexpectedly completed"),
        line = sent_rx.recv() => line
            .expect("line")
            .split_whitespace()
            .find_map(|p| p.strip_prefix("return_code="))
            .unwrap()
            .parse()
            .unwrap(),
    };
    {
        let inner = client.inner.lock();
        assert!(!inner.cmd_track.is_pending(rc_unsent));
        assert!(!inner.cmd_track.is_in_order(rc_unsent));
    }
    drop(unsent_gate_tx);

    // 3. Subsequent command still receives its own rows without interference from skipped/abandoned slots.
    let next_client = Arc::new(client);
    let c2 = Arc::clone(&next_client);
    let next_task = tokio::spawn(async move {
        c2.exec_command_with_response("servergrouplist", 5_000)
            .await
    });
    let next_line = sent_rx.recv().await.expect("next line");
    let rc_next: i32 = next_line
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();
    let sender = next_client.handler.lock().create_packet_sender();
    {
        let mut inner = next_client.inner.lock();
        inner.handle_command_str("notifyservergrouplist sgid=9 name=Admin", &sender);
        inner.handle_command_str(&format!("error id=0 msg=ok return_code={rc_next}"), &sender);
    }
    let rows = next_task.await.unwrap().expect("next command succeeded");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("sgid").map(String::as_str), Some("9"));
}

#[tokio::test]
async fn cancelling_correlated_setupstream_via_select_clears_correlated_spec() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    client.inner.lock().cmd_track.signal_welcome_complete();
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    let fut = exec_command_parts(
        &client.inner,
        &client.handler,
        &client.throttle,
        &client.final_cmd_handler,
        &*client.logger,
        "setupstream name=Test",
        5_000,
        None,
        None,
        None,
        None,
        None,
    );
    let rc: i32 = tokio::select! {
        _ = fut => panic!("setupstream unexpectedly completed"),
        line = sent_rx.recv() => {
            line.expect("sent line")
                .split_whitespace()
                .find_map(|p| p.strip_prefix("return_code="))
                .unwrap()
                .parse()
                .unwrap()
        }
    };
    let inner = client.inner.lock();
    assert!(!inner.cmd_track.is_pending(rc));
    assert!(!inner.cmd_track.has_correlated_spec(rc));
}

#[tokio::test]
async fn send_text_message_waits_for_server_error_acknowledgement() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    let c1 = Arc::clone(&client);
    let ok_task =
        tokio::spawn(
            async move { crate::core::api::send_text_message(&c1, 1, 0, "hello world").await },
        );
    let line1 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(line1.starts_with("sendtextmessage targetmode=1 target=0 msg=hello\\sworld "));
    let rc1: i32 = line1
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .expect("send_text_message must attach return_code")
        .parse()
        .unwrap();
    let sender = client.handler.lock().create_packet_sender();
    client
        .inner
        .lock()
        .handle_command_str(&format!("error id=0 msg=ok return_code={rc1}"), &sender);
    ok_task.await.unwrap().expect("ok ack resolves Ok");

    let c2 = Arc::clone(&client);
    let err_task =
        tokio::spawn(async move { crate::core::api::send_text_message(&c2, 2, 5, "denied").await });
    let line2 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let rc2: i32 = line2
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();
    client.inner.lock().handle_command_str(
        &format!("error id=2568 msg=insufficient\\sclient\\spermissions return_code={rc2}"),
        &sender,
    );
    match err_task.await.unwrap() {
        Err(Error::ServerError { id, .. }) => assert_eq!(id, "2568"),
        other => panic!("expected ServerError 2568, got {other:?}"),
    }
}

#[tokio::test]
async fn disconnect_and_stalled_close_wake_pending_commands_with_real_error() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    ));
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.inner.lock().mock_transport = true;
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    let c1 = Arc::clone(&client);
    let pending =
        tokio::spawn(async move { c1.exec_command_with_response("banlist", 5_000).await });
    let sent_line = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let rc1: i32 = sent_line
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();

    client
        .inner
        .lock()
        .handle_connection_closed(Some(Error::ConnectionStalled));

    let err = tokio::time::timeout(Duration::from_secs(1), pending)
        .await
        .expect("pending command must wake immediately on disconnect")
        .unwrap()
        .expect_err("expected ConnectionStalled error");
    assert!(matches!(err, Error::ConnectionStalled));

    // Re-open command tracker and session signal, and verify return_code remains strictly monotonic.
    {
        let mut inner = client.inner.lock();
        inner.session_down = crate::AbortSignal::new();
        inner.last_disconnect_error = None;
        inner.cmd_track.signal_welcome_complete();
    }
    let c2 = Arc::clone(&client);
    let next_task = tokio::spawn(async move {
        c2.exec_command_with_response("servergrouplist", 5_000)
            .await
    });
    let sent_line2 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let rc2: i32 = sent_line2
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();
    assert!(
        rc2 > rc1,
        "return_code must stay strictly monotonic after reset"
    );
    client.inner.lock().cmd_track.resolve(rc2, None);
    assert!(next_task.await.unwrap().is_ok());
}

#[tokio::test]
async fn client_inbound_syncs_own_clid_and_correlates_channelcreate_description_and_ft_status() {
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions::default(),
    ));
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines("initserver aclid=11\nchannellistfinished", &sender);
    }
    assert_eq!(client.client_id(), 11);

    // 1. channelcreate filters notifychannelcreated by own invokerid (11).
    let (rc_create, mut rx_create) = client
        .inner
        .lock()
        .cmd_track
        .register_command("channelcreate channel_name=Mine");
    {
        let mut inner = client.inner.lock();
        inner.handle_command_lines(
            &format!(
                "notifychannelcreated cid=40 cpid=0 channel_name=Other invokerid=99 invokername=Other\n\
                 notifychannelcreated cid=41 cpid=0 channel_name=Mine invokerid=11 invokername=Bot\n\
                 error id=0 msg=ok return_code={rc_create}"
            ),
            &sender,
        );
    }
    let created = rx_create.try_recv().unwrap();
    assert_eq!(created.data.len(), 1);
    assert_eq!(created.data[0]["cid"], "41");

    // 2. channelgetdescription filters notifychanneledited by echoed cid.
    let (rc_desc, mut rx_desc) = client
        .inner
        .lock()
        .cmd_track
        .register_command("channelgetdescription cid=41");
    {
        let mut inner = client.inner.lock();
        inner.handle_command_lines(
            &format!(
                "notifychanneledited cid=40 reasonid=9 channel_description=wrong\n\
                 notifychanneledited cid=41 reasonid=9 channel_description=right\n\
                 error id=0 msg=ok return_code={rc_desc}"
            ),
            &sender,
        );
    }
    let desc = rx_desc.try_recv().unwrap();
    assert_eq!(desc.data.len(), 1);
    assert_eq!(desc.data[0]["channel_description"], "right");

    // 3. ftinitupload turns delayed notifystatusfiletransfer (with extra_msg) into ServerError.
    let (rc_ft, mut rx_ft) = client
        .inner
        .lock()
        .cmd_track
        .register_command("ftinitupload clientftfid=7 name=/a.bin cid=0 size=16");
    {
        let mut inner = client.inner.lock();
        inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc_ft}"), &sender);
        assert!(rx_ft.try_recv().is_err());
        inner.handle_command_lines(
            "notifystatusfiletransfer clientftfid=7 status=2568 msg=insufficient\\sclient\\spermissions extra_msg=/a.bin",
            &sender,
        );
    }
    let ft = rx_ft.try_recv().unwrap();
    match ft.err {
        Some(Error::ServerError {
            id, extra_message, ..
        }) => {
            assert_eq!(id, "2568");
            assert_eq!(extra_message.as_deref(), Some("/a.bin"));
        }
        other => panic!("expected ServerError, got {other:?}"),
    }
}

#[tokio::test]
async fn send_supports_with_voice_response_and_on_sent_fires_once_immediately() {
    use crate::core::command::{CommandOptions, CommandRequest, ResponseSpec, with_voice_response};

    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions::default(),
    ));
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
        inner.mock_transport = true;
    }

    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    *client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    // 1. Custom `with_voice_response` correlated spec + `on_sent` fires before server reply.
    let on_sent_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let on_sent_flag = Arc::clone(&on_sent_count);
    let req = with_voice_response(
        CommandRequest::new("customquery").param("tag", "abc"),
        ResponseSpec::correlated(&["notifycustomanswer"], "tag", None, false),
    );
    let c1 = Arc::clone(&client);
    let query_task = tokio::spawn(async move {
        c1.send(
            req,
            Some(CommandOptions {
                timeout_ms: Some(2_000),
                on_sent: Some(Arc::new(move || {
                    on_sent_flag.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                })),
                ..Default::default()
            }),
        )
        .await
    });

    let wire = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let rc: i32 = wire
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();
    // `on_sent` must have fired immediately on transport handoff before any server response.
    for _ in 0..20 {
        if on_sent_count.load(std::sync::atomic::Ordering::SeqCst) == 1 {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert_eq!(on_sent_count.load(std::sync::atomic::Ordering::SeqCst), 1);

    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        // Send `error id=0` FIRST, then the correlated notification AFTER.
        inner.handle_command_lines(
            &format!(
                "error id=0 msg=ok return_code={rc}\n\
                 notifycustomanswer tag=abc value=42"
            ),
            &sender,
        );
    }
    let rows = query_task
        .await
        .unwrap()
        .expect("custom correlated query ok");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("value").map(String::as_str), Some("42"));
    assert_eq!(on_sent_count.load(std::sync::atomic::Ordering::SeqCst), 1);

    // 2. Flood retry (524) must NOT fire `on_sent` a second time.
    let retry_sent_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let retry_flag = Arc::clone(&retry_sent_count);
    let c2 = Arc::clone(&client);
    let retry_task = tokio::spawn(async move {
        c2.send(
            CommandRequest::new("whoami"),
            Some(CommandOptions {
                timeout_ms: Some(2_000),
                on_sent: Some(Arc::new(move || {
                    retry_flag.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                })),
                ..Default::default()
            }),
        )
        .await
    });

    let wire1 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let rc1: i32 = wire1
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();
    {
        let mut inner = client.inner.lock();
        inner.handle_command_str(
            &format!(
                "error id=524 msg=flood extra_msg=please\\swait\\s0\\sseconds return_code={rc1}"
            ),
            &sender,
        );
    }
    let wire2 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let rc2: i32 = wire2
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();
    {
        let mut inner = client.inner.lock();
        inner.handle_command_lines(
            &format!("clid=7\nerror id=0 msg=ok return_code={rc2}"),
            &sender,
        );
    }
    let rows2 = retry_task.await.unwrap().expect("flood retry succeeded");
    assert_eq!(rows2[0].get("clid").map(String::as_str), Some("7"));
    assert_eq!(
        retry_sent_count.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
}

#[tokio::test]
async fn line_middleware_intercepts_exec_command_and_core_api_helpers_in_order() {
    use crate::core::command::{CommandLine, CommandOptions, CommandRequest, LineOptions};
    use crate::core::types::{
        ChannelListOptions, ClientListOptions, ClientUpdateProperties, LineMiddleware, LineSender,
        TextMessageTarget,
    };

    struct TagMiddleware {
        tag: &'static str,
        order: Arc<Mutex<Vec<String>>>,
    }
    impl LineMiddleware for TagMiddleware {
        fn wrap(&self, next: LineSender) -> LineSender {
            let tag = self.tag;
            let order = Arc::clone(&self.order);
            Arc::new(move |line: CommandLine, opts: LineOptions| {
                order.lock().push(format!("{tag}:{}", line.name));
                next(line, opts)
            })
        }
    }

    struct StubMiddleware {
        seen: Arc<Mutex<Vec<CommandLine>>>,
    }
    impl LineMiddleware for StubMiddleware {
        fn wrap(&self, _next: LineSender) -> LineSender {
            let seen = Arc::clone(&self.seen);
            Arc::new(move |line: CommandLine, _opts: LineOptions| {
                seen.lock().push(line.clone());
                Box::pin(async move {
                    let rows = match line.name.as_str() {
                        "channellist" => vec![HashMap::from([
                            ("cid".to_string(), "1".to_string()),
                            ("pid".to_string(), "0".to_string()),
                            ("channel_order".to_string(), "0".to_string()),
                            ("channel_name".to_string(), "Lobby".to_string()),
                        ])],
                        "clientlist" => vec![HashMap::from([
                            ("clid".to_string(), "5".to_string()),
                            ("cid".to_string(), "1".to_string()),
                            ("client_database_id".to_string(), "9".to_string()),
                            ("client_nickname".to_string(), "Bot".to_string()),
                            ("client_type".to_string(), "0".to_string()),
                        ])],
                        "whoami" => vec![HashMap::from([
                            ("virtualserver_id".to_string(), "1".to_string()),
                            ("client_id".to_string(), "5".to_string()),
                            ("client_channel_id".to_string(), "1".to_string()),
                            ("client_nickname".to_string(), "Bot".to_string()),
                            ("client_database_id".to_string(), "9".to_string()),
                            ("client_unique_identifier".to_string(), "uid=".to_string()),
                        ])],
                        _ => Vec::new(),
                    };
                    Ok(rows)
                })
            })
        }
    }

    let order = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions {
            line_middleware: vec![
                Box::new(TagMiddleware {
                    tag: "outer",
                    order: Arc::clone(&order),
                }),
                Box::new(TagMiddleware {
                    tag: "inner",
                    order: Arc::clone(&order),
                }),
                Box::new(StubMiddleware {
                    seen: Arc::clone(&seen),
                }),
            ],
            ..Default::default()
        },
    );

    // Typed send, raw exec, no-wait, legacy exec_command / exec_command_with_response,
    // and core/api/* helpers must all flow through `line_middleware` outermost-first.
    let _ = client
        .send(CommandRequest::new("whoami"), None)
        .await
        .unwrap();
    let _ = client
        .exec_with_options("serverinfo", Some(CommandOptions::default()))
        .await
        .unwrap();
    client
        .exec_no_wait("clientupdate client_away=1", None)
        .await
        .unwrap();
    let _ = client
        .exec_command_with_response("version", 1_000)
        .await
        .unwrap();
    client.exec_command("ping", 1_000).await.unwrap();

    let channels = client
        .list_channels(ChannelListOptions::default())
        .await
        .unwrap();
    assert_eq!(channels.len(), 1);
    assert_eq!(channels[0].name, "Lobby");

    let clients = client
        .list_clients(ClientListOptions::default())
        .await
        .unwrap();
    assert_eq!(clients.len(), 1);
    assert_eq!(clients[0].nickname, "Bot");

    let me = client.who_am_i().await.unwrap();
    assert_eq!(me.client_id, 5);
    assert_eq!(me.channel_id, 1);

    client
        .update_client(&ClientUpdateProperties {
            away: Some(true),
            ..Default::default()
        })
        .await
        .unwrap();
    crate::core::api::client_move(&client, 5, 1, "")
        .await
        .unwrap();
    crate::core::api::send_text_message(&client, TextMessageTarget::Channel as i32, 1, "hello")
        .await
        .unwrap();

    let names: Vec<String> = seen.lock().iter().map(|l| l.name.clone()).collect();
    assert_eq!(
        names,
        vec![
            "whoami",
            "serverinfo",
            "clientupdate",
            "version",
            "ping",
            "channellist",
            "clientlist",
            "whoami",
            "clientupdate",
            "clientmove",
            "sendtextmessage",
        ]
    );
    let recorded_order = order.lock().clone();
    assert_eq!(recorded_order[0], "outer:whoami");
    assert_eq!(recorded_order[1], "inner:whoami");
    assert_eq!(recorded_order[10], "outer:channellist");
    assert_eq!(recorded_order[11], "inner:channellist");
}

#[tokio::test]
async fn line_middleware_bounds_timeout_abort_disconnect_and_supports_retry_with_single_on_sent() {
    use crate::core::command::{
        CommandLine, CommandOptions, CommandRequest, LineOptions, ResponseSpec, with_voice_response,
    };
    use crate::core::types::{LineMiddleware, LineSender};

    // 1. Timeout and caller abort bound a hung middleware and abort its LineOptions.signal.
    struct HoldMiddleware {
        signals: Arc<Mutex<Vec<crate::AbortSignal>>>,
    }
    impl LineMiddleware for HoldMiddleware {
        fn wrap(&self, _next: LineSender) -> LineSender {
            let signals = Arc::clone(&self.signals);
            Arc::new(move |_line: CommandLine, opts: LineOptions| {
                if let Some(sig) = opts.signal {
                    signals.lock().push(sig);
                }
                Box::pin(std::future::pending())
            })
        }
    }

    let signals = Arc::new(Mutex::new(Vec::new()));
    let client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions {
            line_middleware: vec![Box::new(HoldMiddleware {
                signals: Arc::clone(&signals),
            })],
            ..Default::default()
        },
    ));
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.mock_transport = true;
    }

    let err_timeout = client
        .exec_command_with_response("whoami", 25)
        .await
        .expect_err("hung middleware must time out");
    assert!(matches!(err_timeout, Error::CommandTimeout { .. }));

    let caller = crate::AbortSignal::new();
    let c_abort = Arc::clone(&client);
    let sig_clone = caller.clone();
    let abort_task = tokio::spawn(async move {
        c_abort
            .exec_with_options(
                "whoami",
                Some(CommandOptions {
                    signal: Some(sig_clone),
                    timeout_ms: Some(5_000),
                    ..Default::default()
                }),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    caller.abort_with_reason("stop");
    let err_abort = abort_task.await.unwrap().expect_err("caller abort");
    assert!(err_abort.to_string().contains("stop"));

    let c_disc = Arc::clone(&client);
    let disc_task =
        tokio::spawn(async move { c_disc.exec_command_with_response("whoami", 5_000).await });
    tokio::time::sleep(Duration::from_millis(10)).await;
    client.inner.lock().handle_connection_closed(None);
    let err_disc = disc_task
        .await
        .unwrap()
        .expect_err("disconnect must abort held middleware");
    assert!(matches!(err_disc, Error::NotConnected));

    {
        let captured = signals.lock();
        assert_eq!(captured.len(), 3);
        assert!(captured.iter().all(|s| s.is_aborted()));
    }

    // 2. Retry inside line_middleware assigns distinct return_codes, keeps voice_response,
    //    and fires on_sent once.
    struct RetryOnceMiddleware;
    impl LineMiddleware for RetryOnceMiddleware {
        fn wrap(&self, next: LineSender) -> LineSender {
            Arc::new(move |line: CommandLine, opts: LineOptions| {
                let next = Arc::clone(&next);
                Box::pin(async move {
                    match next(line.clone(), opts.clone()).await {
                        Ok(rows) => Ok(rows),
                        Err(_) => next(line, opts).await,
                    }
                })
            })
        }
    }

    let retry_client = Arc::new(Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions {
            line_middleware: vec![Box::new(RetryOnceMiddleware)],
            ..Default::default()
        },
    ));
    {
        let mut inner = retry_client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
        inner.mock_transport = true;
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    *retry_client.final_cmd_handler.lock() = Arc::new(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    let on_sent_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let on_sent_flag = Arc::clone(&on_sent_count);
    let req = with_voice_response(
        CommandRequest::new("customretry").param("tag", "r1"),
        ResponseSpec::correlated(&["notifycustomretry"], "tag", None, false),
    );
    let c_retry = Arc::clone(&retry_client);
    let retry_task = tokio::spawn(async move {
        c_retry
            .send(
                req,
                Some(CommandOptions {
                    timeout_ms: Some(2_000),
                    on_sent: Some(Arc::new(move || {
                        on_sent_flag.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    })),
                    ..Default::default()
                }),
            )
            .await
    });

    let wire1 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let rc1: i32 = wire1
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();
    let sender = retry_client.handler.lock().create_packet_sender();
    retry_client.inner.lock().handle_command_str(
        &format!("error id=1024 msg=fail return_code={rc1}"),
        &sender,
    );

    let wire2 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let rc2: i32 = wire2
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .unwrap()
        .parse()
        .unwrap();
    assert_ne!(rc1, rc2);
    retry_client.inner.lock().handle_command_lines(
        &format!(
            "error id=0 msg=ok return_code={rc2}\n\
             notifycustomretry tag=r1 ok=yes"
        ),
        &sender,
    );

    let rows = retry_task.await.unwrap().expect("retry succeeded");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("ok").map(String::as_str), Some("yes"));
    assert_eq!(on_sent_count.load(std::sync::atomic::Ordering::SeqCst), 1);
}

#[cfg(feature = "stream")]
#[tokio::test]
async fn line_middleware_intercepts_stream_commands() {
    use crate::core::command::{CommandLine, LineOptions};
    use crate::core::types::{LineMiddleware, LineSender};

    struct StreamRecorder {
        seen: Arc<Mutex<Vec<String>>>,
    }
    impl LineMiddleware for StreamRecorder {
        fn wrap(&self, _next: LineSender) -> LineSender {
            let seen = Arc::clone(&self.seen);
            Arc::new(move |line: CommandLine, _opts: LineOptions| {
                seen.lock().push(line.name);
                Box::pin(async { Ok(Vec::new()) })
            })
        }
    }

    let seen = Arc::new(Mutex::new(Vec::new()));
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions {
            line_middleware: vec![Box::new(StreamRecorder {
                seen: Arc::clone(&seen),
            })],
            ..Default::default()
        },
    );
    let _ = client
        .handle
        .exec_command_for_stream("streaminfo clid=5", 1_000, None, None)
        .await
        .unwrap();
    assert_eq!(*seen.lock(), vec!["streaminfo".to_string()]);
}
