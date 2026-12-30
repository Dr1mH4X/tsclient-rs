//! Command execution, cancellation, and query correlation tests.

use std::time::Duration;

use super::super::*;

#[tokio::test]
async fn subscription_and_client_query_apis_and_no_auto_subscribe() {
    use crate::core::api;

    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.reset_for_connect();
    let client = Arc::new(client);
    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_rec = Arc::clone(&sent);
    let inner = Arc::clone(&client.inner);
    let sender_for_mock = client.handler.lock().create_packet_sender();

    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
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
                    code: 2568,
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
                    code: 512,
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
                    code: 1281,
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
                    code: 2568,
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
                    code: 1281,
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
    crate::client::api::voice::subscribe_channel(&*client, 5, None)
        .await
        .unwrap();
    assert!(
        sent.lock()
            .last()
            .unwrap()
            .starts_with("channelsubscribe cid=5 ")
    );
    crate::client::api::voice::unsubscribe_channel(&*client, 5, None)
        .await
        .unwrap();
    assert!(
        sent.lock()
            .last()
            .unwrap()
            .starts_with("channelunsubscribe cid=5 ")
    );
    crate::client::api::voice::subscribe_all_channels(&*client, None)
        .await
        .unwrap();
    assert!(
        sent.lock()
            .last()
            .unwrap()
            .starts_with("channelsubscribeall ")
    );
    crate::client::api::voice::unsubscribe_all_channels(&*client, None)
        .await
        .unwrap();
    assert!(
        sent.lock()
            .last()
            .unwrap()
            .starts_with("channelunsubscribeall ")
    );
    let sub_err = crate::client::api::voice::subscribe_channel(&*client, 99, None)
        .await
        .unwrap_err();
    assert!(matches!(sub_err, Error::ServerError { code: 2568, .. }));

    // 3. list_clients honors ClientListOptions and no longer unescapes client_nickname twice.
    let listed = api::list_clients(
        &*client,
        ClientListOptions {
            uid: true,
            away: true,
            groups: true,
            icon: true,
            ..ClientListOptions::default()
        },
        None,
    )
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
    assert_eq!(listed[0].avatar_hash.as_deref(), Some(""));

    // 4. find_clients honors optional -cid / -chuid, returns an empty list for 512 / 1281, and passes other errors through.
    let found = api::find_clients(
        &*client,
        "Alice",
        ClientFindOptions {
            channel_id: true,
            channel_uid: true,
        },
        None,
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
        api::find_clients(&*client, "missing", ClientFindOptions::default(), None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        api::find_clients(&*client, "empty", ClientFindOptions::default(), None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(
        api::find_clients(&*client, "denied", ClientFindOptions::default(), None).await,
        Err(Error::ServerError { code: 2568, .. })
    ));

    // 5. get_client_uid_info_by_id and get_client_ids (including 1281 returning empty).
    let uid_info = api::get_client_uid_info_by_id(&*client, 7, None)
        .await
        .unwrap();
    assert_eq!(
        uid_info,
        ClientUidInfo {
            client_id: 7,
            uid: "uid7=".into(),
            nickname: "Alice One".into(),
            mytsid: String::new(),
        }
    );
    let matches = api::get_client_ids(&*client, "uid7=", None).await.unwrap();
    assert_eq!(matches.len(), 2);
    assert_eq!(matches[0].id, 7);
    assert_eq!(matches[0].nickname, "Alice One");
    assert_eq!(matches[1].id, 19);
    assert_eq!(matches[1].nickname, "Alice Alt");
    assert!(
        api::get_client_ids(&*client, "none", None)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn client_needed_permissions_passes_through_to_notification_without_mutating_view() {
    let mut client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "watcher".into(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.reset_for_connect();
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.clid = 22;
        inner.view.write().set_self_id(22);
        inner.view.write().collect_channel(ChannelInfo {
            id: 2,
            name: "Alpha".into(),
            ..ChannelInfo::default()
        });
        inner.view.write().finish();
        inner.cmd_track.signal_welcome_complete();
    }

    let (notif_tx, mut notif_rx) = tokio::sync::mpsc::unbounded_channel();
    client.on(
        EventName::Notification,
        Arc::new(move |ev| {
            if let Event::Notification(n) = ev {
                let _ = notif_tx.send(n);
            }
        }),
    );
    let (view_tx, mut view_rx) = tokio::sync::mpsc::unbounded_channel();
    client.on(
        EventName::ViewChanged,
        Arc::new(move |_| {
            let _ = view_tx.send(());
        }),
    );

    let view = client.view();
    let rev_before = view.revision();
    let channels_before = view.channels();
    let clients_before = view.clients();
    let server_groups_before = view.server_groups();
    let channel_groups_before = view.channel_groups();

    // Feed TS3 and TS6 welcome-style `notifyclientneededpermissions` lines.
    {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        inner.handle_command_lines(
            "notifyclientneededpermissions permid=178 permvalue=200000\n\
             notifyclientneededpermissions permid=182 permvalue=200000|permid=178 permvalue=0",
            &sender,
        );
    }
    Client::flush_deferred_events(&client.inner);

    // Every `notifyclientneededpermissions` row arrives on catch-all `Event::Notification`.
    let mut received = Vec::new();
    for _ in 0..3 {
        received.push(
            tokio::time::timeout(Duration::from_secs(1), notif_rx.recv())
                .await
                .expect("notification timeout")
                .unwrap(),
        );
    }
    let expected_name = crate::NotificationName::ClientNeededPermissions.as_str();
    assert!(received.iter().all(|n| n.name == expected_name));
    assert_eq!(
        received[0].params.get("permid").map(String::as_str),
        Some("178")
    );
    assert_eq!(
        received[0].params.get("permvalue").map(String::as_str),
        Some("200000")
    );
    assert_eq!(
        received[1].params.get("permid").map(String::as_str),
        Some("182")
    );
    assert_eq!(
        received[1].params.get("permvalue").map(String::as_str),
        Some("200000")
    );
    assert_eq!(
        received[2].params.get("permid").map(String::as_str),
        Some("178")
    );
    assert_eq!(
        received[2].params.get("permvalue").map(String::as_str),
        Some("0")
    );

    // `ViewStore` is completely untouched and no `ViewChanged` event is emitted.
    assert_eq!(view.revision(), rev_before);
    assert_eq!(view.channels(), channels_before);
    assert_eq!(view.clients(), clients_before);
    assert_eq!(view.server_groups(), server_groups_before);
    assert_eq!(view.channel_groups(), channel_groups_before);
    tokio::time::sleep(Duration::from_millis(25)).await;
    assert!(
        view_rx.try_recv().is_err(),
        "notifyclientneededpermissions must not emit ViewChanged"
    );

    // Unrelated `notifyclientneededpermissions` lines do not pollute an in-flight query.
    let mut result = {
        let mut inner = client.inner.lock();
        inner.defer_events = true;
        let (rc, result) = inner.cmd_track.register_command("servergrouplist");
        inner.handle_command_lines(
            "notifyclientneededpermissions permid=178 permvalue=200000\n\
             notifyservergrouplist sgid=6 name=Admin type=1",
            &sender,
        );
        inner.cmd_track.resolve(rc, None);
        result
    };
    Client::flush_deferred_events(&client.inner);

    let rows = result.try_recv().unwrap().data;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["sgid"], "6");
}

#[tokio::test]
async fn flood_refusal_524_rejects_immediately_without_retry() {
    for (code, extra) in [
        (524u32, Some("retry in 1ms")),
        (1024, Some("retry in 1ms")),
        (524, None),
        (524, Some("please wait 600 seconds")),
    ] {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".into(),
            "test".into(),
            ClientOptions::default(),
        )
        .expect("valid client options");
        let sent = Arc::new(Mutex::new(Vec::new()));
        let recorded = Arc::clone(&sent);
        let inner = Arc::clone(&client.inner);
        inner.lock().mock_transport = true;
        client.set_test_line_sink(move |line: String| {
            let rc = line
                .split("return_code=")
                .last()
                .expect("return_code")
                .parse::<i32>()
                .expect("rc integer");
            recorded.lock().push(rc);
            let error = Error::ServerError {
                code,
                server_message: "refused".into(),
                extra_message: extra.map(str::to_string),
                failed_permission_id: None,
                failed_permission: None,
            };
            inner.lock().cmd_track.resolve(rc, Some(error));
            Box::pin(async { Ok(()) })
        });
        let err = client
            .exec_with_options(
                "setclientchannelgroup cgid=1 cid=2 cldbid=3",
                Some(crate::CommandOptions {
                    timeout_ms: Some(1000),
                    ..Default::default()
                }),
            )
            .await
            .expect_err("server error must reject immediately");
        assert!(matches!(err, Error::ServerError { code: got, .. } if got == code));
        tokio::time::sleep(Duration::from_millis(25)).await;
        assert_eq!(
            sent.lock().len(),
            1,
            "flood refusal must not be retried automatically"
        );
    }
}

#[tokio::test]
async fn failed_send_does_not_block_the_next_notification_query() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.inner.lock().cmd_track.signal_welcome_complete();
    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(|_| Box::pin(async { Err(Error::Teamspeak("send failed".into())) }));
    assert!(
        client
            .exec_with_options(
                "servergrouplist",
                Some(crate::CommandOptions {
                    timeout_ms: Some(1000),
                    ..Default::default()
                }),
            )
            .await
            .is_err()
    );
    client.set_test_line_sink(|_| Box::pin(std::future::pending()));
    assert!(matches!(
        client
            .exec_with_options(
                "servergrouplist",
                Some(crate::CommandOptions {
                    timeout_ms: Some(10),
                    ..Default::default()
                }),
            )
            .await,
        Err(Error::CommandTimeout { .. })
    ));
    let inner = Arc::clone(&client.inner);
    inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock();
        inner.cmd_track.buffer_named(
            "notifyfilelist",
            [("name".into(), "fixture".into())].into_iter().collect(),
        );
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });
    assert_eq!(
        client
            .exec_with_options(
                "ftgetfilelist cid=1 path=/",
                Some(crate::CommandOptions {
                    timeout_ms: Some(1000),
                    ..Default::default()
                }),
            )
            .await
            .unwrap()[0]["name"],
        "fixture"
    );
    assert!(
        client
            .exec_with_options(
                "sendtextmessage msg=hi\\sreturn_code=1",
                Some(crate::CommandOptions {
                    timeout_ms: Some(1000),
                    ..Default::default()
                }),
            )
            .await
            .is_ok()
    );
    assert!(
        client
            .exec_with_options(
                "servergrouplist return_code=123",
                Some(crate::CommandOptions {
                    timeout_ms: Some(1000),
                    ..Default::default()
                }),
            )
            .await
            .is_err()
    );
}

#[tokio::test]
async fn get_channel_info_parses_nameless_row_and_fills_channel_id() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    )
    .expect("valid client options");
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
    client.set_test_line_sink(move |line: String| {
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

    let info = crate::core::api::get_channel_info(&client, 42, None)
        .await
        .unwrap();
    assert!(
        seen_cmd
            .lock()
            .starts_with("channelinfo cid=42 return_code=")
    );
    assert_eq!(info.id, 42);
    assert_eq!(info.parent_id, 2);
    assert_eq!(info.order, 5);
    assert_eq!(info.name, "Lobby 1");
    assert_eq!(info.topic, "Topic");
    assert_eq!(info.description.as_deref(), Some("Rules and info"));
    assert!(info.has_password);
    assert_eq!(info.max_clients, 16);
    assert_eq!(info.is_max_clients_unlimited, Some(false));
    assert_eq!(info.codec, 4);
    assert_eq!(info.icon_id, Some(u32::MAX));
}

#[tokio::test]
async fn get_channel_description_matches_target_channel_and_preserves_directory() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    )
    .expect("valid client options");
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
            topic: "Cached Topic".into(),
            ..ChannelInfo::default()
        });
        view.finish();
    }

    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    let sender_for_cmd = client.handler.lock().create_packet_sender();
    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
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

    let desc = crate::client::api::voice::get_channel_description(&client, 7, None)
        .await
        .unwrap();
    assert!(
        seen_cmd
            .lock()
            .starts_with("channelgetdescription cid=7 return_code=")
    );
    assert_eq!(desc, "Channel rules\nhere");
    let channels = client.view().channels();
    assert_eq!(channels[0].topic, "Updated Topic");
    assert_eq!(channels[0].description, None);

    let inner = Arc::clone(&client.inner);
    inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock();
        inner.handle_command_str(
            "notifychanneledited cid=7 reasonid=10 invokerid=2 channel_topic=Only\\sTopic",
            &sender,
        );
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });
    assert!(
        crate::client::api::voice::get_channel_description(&client, 7, None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn send_plugin_command_executes_correct_command() {
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
        *recorded.lock() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock();
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    // 1. Client target with id (targetmode=2 target=15)
    crate::core::api::send_plugin_command(
        &*client,
        "test_cmd",
        "val 1",
        crate::core::types::PluginCommandTarget::Client(15),
        None,
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().clone();
    assert!(executed.starts_with("plugincmd name=test_cmd data=val\\s1 targetmode=2 target=15"));

    // 2. Channel target (targetmode=0)
    crate::core::api::send_plugin_command(
        &*client,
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
        &*client,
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
        &*client,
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
        &*client,
        "plug",
        "",
        crate::core::types::PluginCommandTarget::CurrentChannel,
        None,
    )
    .await
    .expect("send_plugin_command succeeded");
    let executed = seen_cmd.lock().clone();
    assert!(executed.starts_with("plugincmd name=plug data= targetmode=0"));
}

#[tokio::test]
async fn client_send_escapes_parameters_and_validates_param_keys() {
    use crate::core::command::CommandRequest;

    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
        *recorded.lock() = line.clone();
        let rc = line.split("return_code=").last().unwrap().parse().unwrap();
        let mut inner = inner.lock();
        inner.cmd_track.resolve(rc, None);
        Box::pin(async { Ok(()) })
    });

    let json_payload = "{\"cmd\":\"answer\",\"args\":{\"answer\":\"v=0\r\na=mid:0|1\r\n\"}}";
    client
        .send(
            CommandRequest::new("streamsignaling")
                .param("id", "stream-1")
                .param("clid", "7")
                .param("json", json_payload),
            None,
        )
        .await
        .expect("client.send succeeded");

    let executed = seen_cmd.lock().clone();
    assert!(executed.starts_with(
        "streamsignaling id=stream-1 clid=7 json={\"cmd\":\"answer\",\"args\":{\"answer\":\"v=0\\r\\na=mid:0\\p1\\r\\n\"}} return_code="
    ));

    // Invalid parameter keys are rejected before sending (matches JS encodeRequest VALID_KEY).
    for bad_key in [
        "",
        "-",
        "key with space",
        "key=bad",
        "key|bad",
        "key\nbad",
        "key\0bad",
    ] {
        assert!(
            client
                .send(CommandRequest::new("testcmd").param(bad_key, "v"), None)
                .await
                .is_err(),
            "invalid param key {bad_key:?} should be rejected"
        );
    }
}

#[tokio::test]
async fn server_info_tracks_initserver_edits_queries_and_disconnect() {
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    assert!(client.view().server().raw.is_empty());

    let (edited_tx, mut edited_rx) = tokio::sync::mpsc::unbounded_channel();
    let (notif_tx, mut notif_rx) = tokio::sync::mpsc::unbounded_channel();
    let (connected_seen_info_tx, mut connected_seen_info_rx) =
        tokio::sync::mpsc::unbounded_channel();

    let client_for_conn = Arc::clone(&client);
    let _ = client.on(
        EventName::Connected,
        Arc::new(move |_| {
            let _ = connected_seen_info_tx.send(client_for_conn.view().server());
        }),
    );
    let _ = client.on(
        EventName::ServerEdited,
        Arc::new(move |event| {
            if let Event::ServerEdited(evt) = event {
                let _ = edited_tx.send(evt);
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

    let sender = client.handler.lock().create_packet_sender();

    // 1. initserver writes the initial ViewServer snapshot and it is readable before Connected.
    {
        let mut inner = client.inner.lock();
        inner.view.write().reset();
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
            .expect("connected handler payload");
    assert_eq!(connected_info.name, "Alpha Server");
    assert_eq!(connected_info.welcome_message, "Hello\nWorld");
    assert_eq!(connected_info.icon_id, Some(2766950830));
    assert_eq!(connected_info.max_clients, Some(32));
    assert_eq!(
        connected_info.banner_image_url.as_deref(),
        Some("https://example.com/b.png")
    );
    assert_eq!(
        connected_info
            .raw
            .get("virtualserver_platform")
            .map(String::as_str),
        Some("Linux")
    );
    assert_eq!(
        connected_info
            .raw
            .get("virtualserver_version")
            .map(String::as_str),
        Some("3.13.8 [Build: 1]")
    );
    assert_eq!(connected_info.raw.get("aclid"), None);
    assert_eq!(connected_info.raw.get("client_nickname"), None);
    assert_eq!(
        crate::icon_file_name(connected_info.icon_id.unwrap()),
        "icon_2766950830"
    );
    assert_eq!(
        crate::classic_icon_path(connected_info.icon_id.unwrap()),
        "/icon_2766950830"
    );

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

    let updated = client.view().server();
    assert_eq!(updated.name, "Beta Server");
    assert_eq!(updated.icon_id, Some(3009859579));
    assert_eq!(updated.welcome_message, "Hello\nWorld");

    // Empty changes still fire ServerEdited.
    client.inner.lock().handle_command_str(
        "notifyserveredited invokerid=5 invokername=Admin\\sOne invokeruid=uid5=",
        &sender,
    );
    let empty_edited = tokio::time::timeout(Duration::from_secs(1), edited_rx.recv())
        .await
        .expect("empty ServerEdited timeout")
        .unwrap();
    assert!(empty_edited.changes.is_empty());

    // 3. notifyserverupdated merges non-counter fields and filters counters.
    client.inner.lock().handle_command_str(
        "notifyserverupdated virtualserver_welcomemessage=New\\sWelcome \
         virtualserver_maxclients=64 virtualserver_clientsonline=9 virtualserver_uptime=420",
        &sender,
    );
    let after_vars = client.view().server();
    assert_eq!(after_vars.name, "Beta Server");
    assert_eq!(after_vars.welcome_message, "New Welcome");
    assert_eq!(after_vars.max_clients, Some(64));
    assert_eq!(after_vars.raw.get("virtualserver_clientsonline"), None);
    assert_eq!(after_vars.raw.get("virtualserver_uptime"), None);

    // Counter-only changes leave snapshot unchanged.
    client.inner.lock().handle_command_str(
        "notifyserverupdated virtualserver_clientsonline=10 virtualserver_uptime=425",
        &sender,
    );
    assert_eq!(client.view().server(), after_vars);

    // 4. get_server_info (serverinfo) fills in unique_identifier; the return value keeps counters, ViewServer filters them.
    client.inner.lock().cmd_track.signal_welcome_complete();
    let seen_cmd = Arc::new(Mutex::new(String::new()));
    let recorded = Arc::clone(&seen_cmd);
    let inner = Arc::clone(&client.inner);
    let sender_for_cmd = client.handler.lock().create_packet_sender();
    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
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

    let queried = crate::core::api::get_server_info(&*client, None)
        .await
        .unwrap();
    assert!(seen_cmd.lock().starts_with("serverinfo return_code="));
    assert_eq!(
        queried
            .get("virtualserver_unique_identifier")
            .map(String::as_str),
        Some("srvUID123=")
    );
    assert_eq!(
        queried.get("virtualserver_icon_id").map(String::as_str),
        Some("0")
    );
    assert_eq!(
        queried.get("virtualserver_uptime").map(String::as_str),
        Some("500")
    );

    // 5. get_server_variables (servergetvariables) returns the raw virtualserver_* row
    //    and notifyserverupdated merges non-counter fields into ViewServer.
    let vars_info = crate::client::api::voice::get_server_variables(&*client, None)
        .await
        .unwrap();
    assert!(
        seen_cmd
            .lock()
            .starts_with("servergetvariables return_code=")
    );
    assert_eq!(
        vars_info
            .get("virtualserver_welcomemessage")
            .map(String::as_str),
        Some("From Vars")
    );
    assert_eq!(
        vars_info
            .get("virtualserver_clientsonline")
            .map(String::as_str),
        Some("12")
    );
    assert_eq!(client.view().server().welcome_message, "From Vars");
    assert_eq!(
        client
            .view()
            .server()
            .raw
            .get("virtualserver_clientsonline"),
        None
    );

    // Catch-all Notification observes every notifyserveredited / notifyserverupdated row.
    let mut notifs = Vec::new();
    for _ in 0..5 {
        notifs.push(
            tokio::time::timeout(Duration::from_secs(1), notif_rx.recv())
                .await
                .expect("notification timeout")
                .unwrap(),
        );
    }
    assert_eq!(
        notifs,
        vec![
            "notifyserveredited",
            "notifyserveredited",
            "notifyserverupdated",
            "notifyserverupdated",
            "notifyserverupdated",
        ]
    );

    // 6. Disconnect transitions ViewServer to Stale and rejects late mutations.
    client.inner.lock().handle_connection_closed(None);
    assert_eq!(client.view().status(), ViewStatus::Stale);
    let stale_snapshot = client.view().server();
    assert_eq!(stale_snapshot.name, "Beta Server");
    client
        .inner
        .lock()
        .handle_command_str("notifyserveredited virtualserver_name=Late", &sender);
    assert_eq!(client.view().server(), stale_snapshot);
}

#[tokio::test]
async fn cancelling_exec_command_via_select_unregisters_rc_and_keeps_next_query_clean() {
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    let (unsent_gate_tx, unsent_gate_rx) = tokio::sync::oneshot::channel::<()>();
    let unsent_gate_rx = Arc::new(tokio::sync::Mutex::new(Some(unsent_gate_rx)));
    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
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
    let exec_fut = client.exec_with_options(
        "banlist",
        Some(crate::CommandOptions {
            timeout_ms: Some(5_000),
            ..Default::default()
        }),
    );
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
    }
    // Late server reply for the cancelled sent command is drained cleanly without leaking into later queries.
    {
        let sender = client.handler.lock().create_packet_sender();
        let mut inner = client.inner.lock();
        inner.handle_command_str("notifybanlist banid=99", &sender);
        inner.handle_command_str(&format!("error id=0 msg=ok return_code={rc_sent}"), &sender);
    }

    // 2. Unsent command cancelled during handler send: must unregister(rc).
    let unsent_fut = client.exec_with_options(
        "clientdblist",
        Some(crate::CommandOptions {
            timeout_ms: Some(5_000),
            ..Default::default()
        }),
    );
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
    }
    drop(unsent_gate_tx);

    // 3. Subsequent command still receives its own rows without interference from skipped/abandoned slots.
    let next_client = Arc::new(client);
    let c2 = Arc::clone(&next_client);
    let next_task = tokio::spawn(async move {
        c2.exec_with_options(
            "servergrouplist",
            Some(crate::CommandOptions {
                timeout_ms: Some(5_000),
                ..Default::default()
            }),
        )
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
    use crate::core::command::{CommandOptions, CommandRequest, ResponseSpec, with_voice_response};

    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    client.inner.lock().cmd_track.signal_welcome_complete();
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    let setup_spec = ResponseSpec::correlated(&["notifystreamstarted"], "return_code", None, false);
    let req = with_voice_response(
        CommandRequest::new("setupstream").param("name", "Test"),
        setup_spec,
    );
    let fut = client.send(
        req,
        Some(CommandOptions {
            timeout_ms: Some(5_000),
            ..Default::default()
        }),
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
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    let c1 = Arc::clone(&client);
    let ok_task = tokio::spawn(async move {
        crate::core::api::send_private_message(&*c1, 0, "hello world", None).await
    });
    let line1 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(line1.starts_with("sendtextmessage targetmode=1 target=0 msg=hello\\sworld "));
    let rc1: i32 = line1
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .expect("send_private_message must attach return_code")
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
        tokio::spawn(
            async move { crate::core::api::send_channel_message(&*c2, "denied", None).await },
        );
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
        Err(Error::ServerError { code, .. }) => assert_eq!(code, 2568),
        other => panic!("expected ServerError 2568, got {other:?}"),
    }
}

#[tokio::test]
async fn disconnect_and_stalled_close_wake_pending_commands_with_real_error() {
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    let c1 = Arc::clone(&client);
    let pending = tokio::spawn(async move {
        c1.exec_with_options(
            "banlist",
            Some(crate::CommandOptions {
                timeout_ms: Some(5_000),
                ..Default::default()
            }),
        )
        .await
    });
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
        .expect_err("expected NotConnected error");
    assert!(matches!(err, Error::NotConnected(_)));

    // Re-open command tracker and session signal, and verify return_code remains strictly monotonic.
    {
        let mut inner = client.inner.lock();
        inner.session_down = crate::AbortSignal::new();
        inner.last_disconnect_error = None;
        inner.cmd_track.signal_welcome_complete();
    }
    let c2 = Arc::clone(&client);
    let next_task = tokio::spawn(async move {
        c2.exec_with_options(
            "servergrouplist",
            Some(crate::CommandOptions {
                timeout_ms: Some(5_000),
                ..Default::default()
            }),
        )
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
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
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
            code,
            extra_message,
            ..
        }) => {
            assert_eq!(code, 2568);
            assert_eq!(extra_message.as_deref(), Some("/a.bin"));
        }
        other => panic!("expected ServerError, got {other:?}"),
    }
}

#[tokio::test]
async fn send_supports_with_voice_response_and_on_sent_fires_once_immediately() {
    use crate::core::command::{CommandOptions, CommandRequest, ResponseSpec, with_voice_response};

    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions::default(),
        )
        .expect("valid client options"),
    );
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
        inner.mock_transport = true;
    }

    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.set_test_line_sink(move |line: String| {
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

    // 2. Flood refusal (524) rejects immediately with ServerError, fires `on_sent` once, and does not retry.
    let flood_sent_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let flood_flag = Arc::clone(&flood_sent_count);
    let c2 = Arc::clone(&client);
    let flood_task = tokio::spawn(async move {
        c2.send(
            CommandRequest::new("whoami"),
            Some(CommandOptions {
                timeout_ms: Some(2_000),
                on_sent: Some(Arc::new(move || {
                    flood_flag.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                })),
                ..Default::default()
            }),
        )
        .await
    });

    let wire1 = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .expect("wire1 timeout")
        .expect("wire1");
    let rc1: i32 = wire1
        .split_whitespace()
        .find_map(|p| p.strip_prefix("return_code="))
        .expect("return_code")
        .parse()
        .expect("rc integer");
    {
        let mut inner = client.inner.lock();
        inner.handle_command_str(
            &format!(
                "error id=524 msg=flood extra_msg=please\\swait\\s0\\sseconds return_code={rc1}"
            ),
            &sender,
        );
    }
    let err = flood_task
        .await
        .expect("task join")
        .expect_err("524 must reject immediately");
    assert!(matches!(err, Error::ServerError { code: 524, .. }));
    assert_eq!(
        flood_sent_count.load(std::sync::atomic::Ordering::SeqCst),
        1
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(50), sent_rx.recv())
            .await
            .is_err(),
        "524 must not send a retry"
    );
}

#[tokio::test]
async fn line_middleware_intercepts_exec_and_core_api_helpers_in_order() {
    use crate::core::command::{CommandLine, CommandOptions, CommandRequest, LineOptions};
    use crate::core::types::{
        ClientListOptions, ClientUpdateProperties, LineMiddleware, LineSender,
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
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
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
    )
    .expect("valid client options");
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.mock_transport = true;
    }

    // Typed send, raw exec, no-wait, and core/api/* helpers must all flow through
    // `line_middleware` outermost-first.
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
        .exec_with_options(
            "version",
            Some(CommandOptions {
                timeout_ms: Some(1_000),
                ..Default::default()
            }),
        )
        .await
        .unwrap();
    let _ = client.exec("ping").await.unwrap();

    let channels = crate::core::api::list_channels(&client, None)
        .await
        .unwrap();
    assert_eq!(channels.len(), 1);
    assert_eq!(channels[0].name, "Lobby");

    let clients = crate::core::api::list_clients(&client, ClientListOptions::default(), None)
        .await
        .unwrap();
    assert_eq!(clients.len(), 1);
    assert_eq!(clients[0].nickname, "Bot");

    let me = crate::core::api::who_am_i(&client, None).await.unwrap();
    assert_eq!(me.client_id, 5);
    assert_eq!(me.channel_id, 1);

    crate::core::api::update_client(
        &client,
        &ClientUpdateProperties {
            away: Some(true),
            ..Default::default()
        },
        None,
    )
    .await
    .unwrap();
    crate::core::api::move_client(&client, 5, 1, &crate::ClientMoveOptions::default(), None)
        .await
        .unwrap();
    crate::core::api::send_channel_message(&client, "hello", None)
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
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions {
                line_middleware: vec![Box::new(HoldMiddleware {
                    signals: Arc::clone(&signals),
                })],
                ..Default::default()
            },
        )
        .expect("valid client options"),
    );
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.mock_transport = true;
    }

    let err_timeout = client
        .exec_with_options(
            "whoami",
            Some(CommandOptions {
                timeout_ms: Some(25),
                ..Default::default()
            }),
        )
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
    let disc_task = tokio::spawn(async move {
        c_disc
            .exec_with_options(
                "whoami",
                Some(CommandOptions {
                    timeout_ms: Some(5_000),
                    ..Default::default()
                }),
            )
            .await
    });
    tokio::time::sleep(Duration::from_millis(10)).await;
    client.inner.lock().handle_connection_closed(None);
    let err_disc = disc_task
        .await
        .unwrap()
        .expect_err("disconnect must abort held middleware");
    assert!(matches!(err_disc, Error::NotConnected(_)));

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

    let retry_client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions {
                line_middleware: vec![Box::new(RetryOnceMiddleware)],
                ..Default::default()
            },
        )
        .expect("valid client options"),
    );
    {
        let mut inner = retry_client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
        inner.mock_transport = true;
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    retry_client.set_test_line_sink(move |line: String| {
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
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions {
            line_middleware: vec![Box::new(StreamRecorder {
                seen: Arc::clone(&seen),
            })],
            ..Default::default()
        },
    )
    .expect("valid client options");
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.mock_transport = true;
    }
    let _ = client
        .handle
        .exec_command_for_stream("streaminfo clid=5", 1_000, None, None, None)
        .await
        .unwrap();
    assert_eq!(*seen.lock(), vec!["streaminfo".to_string()]);
}

#[tokio::test]
async fn command_middleware_runs_before_rc_allocation_and_preserves_voice_response_on_clone() {
    use crate::core::command::{CommandOptions, CommandRequest, ResponseSpec, with_voice_response};
    use crate::core::types::{CommandHandler, CommandMiddleware};

    // 1. Short-circuiting CommandMiddleware runs before can_send, rc allocation, and CommandTracker.
    struct ShortCircuit;
    impl CommandMiddleware for ShortCircuit {
        fn wrap(&self, _next: CommandHandler) -> CommandHandler {
            Arc::new(move |_req: CommandRequest, _opts: Option<CommandOptions>| {
                Box::pin(async move { Ok(vec![HashMap::from([("stub".into(), "1".into())])]) })
            })
        }
    }

    let disconnected = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".to_string(),
        "Bot".to_string(),
        ClientOptions {
            command_middleware: vec![Box::new(ShortCircuit)],
            ..Default::default()
        },
    )
    .expect("valid client options");
    let rows = disconnected
        .send(CommandRequest::new("whoami"), None)
        .await
        .expect("short-circuit command middleware runs before can_send/tracker");
    assert_eq!(rows[0].get("stub").map(String::as_str), Some("1"));
    assert!(!disconnected.inner.lock().cmd_track.is_pending(1));

    // 2. Async CommandMiddleware cloning request without voice_response preserves captured spec,
    //    and does not allocate rc until `next` runs.
    struct CloningCommandMiddleware {
        started: Arc<std::sync::atomic::AtomicBool>,
        gate: Arc<tokio::sync::Notify>,
    }
    impl CommandMiddleware for CloningCommandMiddleware {
        fn wrap(&self, next: CommandHandler) -> CommandHandler {
            let started = Arc::clone(&self.started);
            let gate = Arc::clone(&self.gate);
            Arc::new(move |req: CommandRequest, opts: Option<CommandOptions>| {
                let next = Arc::clone(&next);
                let started = Arc::clone(&started);
                let gate = Arc::clone(&gate);
                Box::pin(async move {
                    started.store(true, std::sync::atomic::Ordering::SeqCst);
                    gate.notified().await;
                    // Rebuild a fresh CommandRequest without `voice_response`.
                    let mut cloned = CommandRequest::new(req.command);
                    cloned.params = req.params;
                    cloned.rows = req.rows;
                    cloned.passwords = req.passwords;
                    next(cloned, opts).await
                })
            })
        }
    }

    let started = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let gate = Arc::new(tokio::sync::Notify::new());
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions {
                command_middleware: vec![Box::new(CloningCommandMiddleware {
                    started: Arc::clone(&started),
                    gate: Arc::clone(&gate),
                })],
                ..Default::default()
            },
        )
        .expect("valid client options"),
    );
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
        inner.mock_transport = true;
    }
    let (sent_tx, mut sent_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    client.set_test_line_sink(move |line: String| {
        let sent_tx = sent_tx.clone();
        Box::pin(async move {
            let _ = sent_tx.send(line);
            Ok(())
        })
    });

    let req = with_voice_response(
        CommandRequest::new("customclone").param("tag", "k1"),
        ResponseSpec::correlated(&["notifycustomclone"], "tag", None, false),
    );
    let c = Arc::clone(&client);
    let task = tokio::spawn(async move { c.send(req, None).await });

    // Wait until CommandMiddleware is suspended before `next`.
    for _ in 0..50 {
        if started.load(std::sync::atomic::Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(started.load(std::sync::atomic::Ordering::SeqCst));
    assert!(
        !client.inner.lock().cmd_track.is_pending(1),
        "rc must NOT be allocated while CommandMiddleware is still running"
    );
    assert!(sent_rx.try_recv().is_err());

    // Release middleware -> now rc=1 is allocated, line is sent, and captured voice_response still matches.
    gate.notify_one();
    let wire = tokio::time::timeout(Duration::from_secs(1), sent_rx.recv())
        .await
        .expect("wire timeout")
        .expect("wire line");
    assert!(wire.contains("return_code=1"));
    let sender = client.handler.lock().create_packet_sender();
    client.inner.lock().handle_command_lines(
        "error id=0 msg=ok return_code=1\nnotifycustomclone tag=k1 ans=ok",
        &sender,
    );
    let out = task.await.unwrap().expect("cloned command resolved");
    assert_eq!(out[0].get("ans").map(String::as_str), Some("ok"));
}

#[tokio::test]
async fn separate_line_and_line_no_wait_chains_preserve_no_wait_when_middleware_replaces_args() {
    use crate::core::command::{CommandLine, LineOptions};
    use crate::core::types::{LineMiddleware, LineSender};

    // Mirrors teamspeak-js/src/client/line-middleware.test.ts:
    // LineMiddleware wraps BOTH `#line` and `#lineNoWait` at construction (wrap_count == 2),
    // and replacing line + signal still writes exec_no_wait without return_code and resolves at once.
    struct ReplacingMiddleware {
        wrap_count: Arc<std::sync::atomic::AtomicUsize>,
    }
    impl LineMiddleware for ReplacingMiddleware {
        fn wrap(&self, next: LineSender) -> LineSender {
            self.wrap_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Arc::new(move |line: CommandLine, _opts: LineOptions| {
                let fresh_line = CommandLine {
                    name: line.name,
                    text: line.text,
                };
                let fresh_opts = LineOptions {
                    signal: Some(AbortSignal::new()),
                    timeout_ms: Some(1_000),
                };
                next(fresh_line, fresh_opts)
            })
        }
    }

    let wrap_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let client = Arc::new(
        Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
            "127.0.0.1:9987".to_string(),
            "Bot".to_string(),
            ClientOptions {
                line_middleware: vec![Box::new(ReplacingMiddleware {
                    wrap_count: Arc::clone(&wrap_count),
                })],
                ..Default::default()
            },
        )
        .expect("valid client options"),
    );
    assert_eq!(
        wrap_count.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "Client::new must build separate #line and #lineNoWait chains from line_middleware"
    );
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
        inner.mock_transport = true;
    }
    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_c = Arc::clone(&sent);
    client.set_test_line_sink(move |line: String| {
        sent_c.lock().push(line);
        Box::pin(async { Ok(()) })
    });

    // 1. exec_no_wait writes without return_code and resolves immediately without waiting for server error.
    client
        .exec_no_wait("clientupdate client_away=1", None)
        .await
        .expect("exec_no_wait resolves immediately");
    assert_eq!(*sent.lock(), vec!["clientupdate client_away=1".to_string()]);
    assert!(!sent.lock()[0].contains("return_code="));

    // 2. exec attaches return_code and waits for the server reply.
    let c = Arc::clone(&client);
    let exec_task = tokio::spawn(async move { c.exec("whoami").await });
    for _ in 0..50 {
        if sent.lock().len() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let second = sent.lock()[1].clone();
    assert!(second.starts_with("whoami return_code="));
    let rc: i32 = second
        .split("return_code=")
        .last()
        .unwrap()
        .parse()
        .unwrap();
    client.inner.lock().cmd_track.resolve(rc, None);
    exec_task.await.unwrap().expect("exec resolved");
}

#[tokio::test]
async fn on_sent_fires_synchronously_on_first_poll_right_after_wire_write() {
    use super::harness::poll_once;
    use crate::core::command::CommandOptions;

    let sink = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let sink_addr = sink.local_addr().unwrap().to_string();
    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        sink_addr.clone(),
        "Bot".to_string(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let socket = PacketHandler::bind_socket(&sink_addr).await.unwrap();
    client.handler.lock().start_with_socket(socket);
    {
        let mut inner = client.inner.lock();
        inner.status = ClientStatus::Connected;
        inner.crypt.crypto_init_complete = true;
        inner.cmd_track.signal_welcome_complete();
    }

    let fired = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let fired_c = Arc::clone(&fired);
    let mut fut = Box::pin(client.exec_with_options(
        "whoami",
        Some(CommandOptions {
            timeout_ms: Some(5_000),
            on_sent: Some(Arc::new(move || {
                fired_c.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            })),
            ..Default::default()
        }),
    ));
    poll_once(fut.as_mut()).await;
    // On the very first poll (before any server reply arrives), the packet is written and on_sent has fired synchronously.
    assert_eq!(fired.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert!(client.inner.lock().cmd_track.is_pending(1));
    drop(fut);
    assert!(!client.inner.lock().cmd_track.is_pending(1));
    client.handler.lock().close();
}
