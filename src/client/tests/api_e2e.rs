//! High-level API end-to-end tests (moderation, client DB, credentials, logs, and fallbacks).

use super::super::*;

#[tokio::test]
async fn batch_2_apis_error_fallbacks_group_recovery_view_coexistence_and_correlated_conn_info() {
    use crate::ErrorCode;
    use crate::core::api;
    use crate::core::types::{
        BanAddOptions, BanClientOptions, BanClientsOptions, BanCriteria, BanListOptions,
        BatchOptions, ChannelCreateProperties, ChannelGroupClientListOptions, ClientsKickOptions,
        ClientsMoveOptions, GroupType,
    };

    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "test".into(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    let sent: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let sent_ref = Arc::clone(&sent);
    let inner_ref = Arc::clone(&client.inner);
    let handler_ref = Arc::clone(&client.handler);

    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(move |cmd: String| {
        sent_ref.lock().push(cmd.clone());
        let rc = crate::core::command::parse_command(&cmd)
            .and_then(|c| c.params.get("return_code").cloned())
            .unwrap_or_default();
        let inner_ref = Arc::clone(&inner_ref);
        let handler_ref = Arc::clone(&handler_ref);
        tokio::spawn(async move {
            let sender = handler_ref.lock().create_packet_sender();
            let mut inner = inner_ref.lock();
            if cmd.starts_with("verifyserverpassword ") {
                if cmd.contains("5en6G6MezRroT3XKqkdPOmY") {
                    inner.handle_command_lines(
                        &format!("error id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                } else if cmd.contains("badperm") {
                    inner.handle_command_lines(
                        &format!("error id=2568 msg=denied return_code={rc}"),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!("error id=1028 msg=invalid\\sserver\\spassword return_code={rc}"),
                        &sender,
                    );
                }
            } else if cmd.starts_with("verifychannelpassword ") {
                if cmd.contains("cid=9 ") {
                    inner.handle_command_lines(
                        &format!("error id=768 msg=invalid\\schannelID return_code={rc}"),
                        &sender,
                    );
                } else if cmd.contains("5en6G6MezRroT3XKqkdPOmY") {
                    inner.handle_command_lines(
                        &format!("error id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!("error id=781 msg=invalid\\schannel\\spassword return_code={rc}"),
                        &sender,
                    );
                }
            } else if cmd.starts_with("serverrequestconnectioninfo ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyserverconnectioninfo connection_connected_time=120 connection_ping=15.5 connection_packetloss_total=0.01 connection_packets_sent_total=99\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("channelfind ") {
                if cmd.contains("pattern=none768 ") {
                    inner.handle_command_lines(
                        &format!("error id=768 msg=invalid\\schannelID return_code={rc}"),
                        &sender,
                    );
                } else if cmd.contains("pattern=empty1281 ") {
                    inner.handle_command_lines(
                        &format!("error id=1281 msg=database\\sempty return_code={rc}"),
                        &sender,
                    );
                } else if cmd.contains("pattern=denied ") {
                    inner.handle_command_lines(
                        &format!("error id=2568 msg=denied return_code={rc}"),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "cid=12 channel_name=Music\\sRoom|cid=15 channel_name=Music\\s2\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                }
            } else if cmd.starts_with("channelcreate ") {
                if cmd.contains("channel_name=Direct ") {
                    inner.handle_command_lines(
                        &format!(
                            "notifychannelcreated cid=41 cpid=0 channel_name=Other invokerid=99\n\
                             notifychannelcreated cid=42 cpid=0 channel_name=Direct invokerid=1\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    // Omit notifychannelcreated to exercise list_channels fallback recovery.
                    inner.handle_command_lines(
                        &format!("error id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                }
            } else if cmd.starts_with("channellist ") {
                inner.handle_command_lines(
                    &format!(
                        "cid=55 pid=0 channel_order=0 channel_name=Recovered\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("getconnectioninfo ") {
                // Deliver error BEFORE notifyconnectioninfo (TS6 concurrent ordering).
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
                inner.handle_command_lines(
                    "notifyconnectioninfo clid=99 connection_ping=99.0\n\
                     notifyconnectioninfo clid=7 connection_ping=22.5 connection_connected_time=5000 connection_idle_time=300 connection_client_ip=127.0.0.1 connection_client_port=40000",
                    &sender,
                );
            } else if cmd.starts_with("clientgetdbidfromuid ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientdbidfromuid cluid=u7= cldbid=77\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("clientgetnamefromdbid ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientnamefromdbid cldbid=77 cluid=u7= name=Alice\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("clientgetnamefromuid ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientnamefromuid cldbid=77 cluid=u7= name=Alice\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("servergroupadd ") {
                if cmd.contains("name=VoiceList ") {
                    // Full voice list: both CommandTracker AND ViewStore must receive all rows.
                    inner.handle_command_lines(
                        &format!(
                            "notifyservergrouplist sgid=6 name=Admin type=1 iconid=0 savedb=1 sortid=0 namemode=0 n_modifyp=75 n_member_addp=75 n_member_removep=75|sgid=14 name=VoiceList type=1 iconid=0 savedb=1 sortid=0 namemode=0 n_modifyp=75 n_member_addp=75 n_member_removep=75\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    // Empty answer -> triggers list_server_groups fallback recovery.
                    inner.handle_command_lines(
                        &format!("error id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                }
            } else if cmd.starts_with("servergrouplist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyservergrouplist sgid=1 name=Fallback type=0 savedb=1|sgid=19 name=Fallback type=1 savedb=1|sgid=20 name=Fallback type=2 savedb=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("servergroupcopy ") {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            } else if cmd.starts_with("channelgroupadd ") {
                inner.handle_command_lines(
                    &format!(
                        "notifychannelgrouplist cgid=5 name=Channel\\sAdmin type=1 savedb=1|cgid=21 name=Mods type=1 savedb=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("servergroupclientlist ")
                || cmd.starts_with("servergroupsbyclientid ")
                || cmd.starts_with("channelgroupclientlist ")
                || cmd.starts_with("banlist ")
                || cmd.starts_with("banfind ")
            {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty return_code={rc}"),
                    &sender,
                );
            } else if cmd.starts_with("banadd ") {
                if cmd.contains("uid=withid ") {
                    inner.handle_command_lines(
                        &format!("banid=88\nerror id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                } else {
                    // Voice protocol: no banid row on success.
                    inner.handle_command_lines(
                        &format!("error id=0 msg=ok return_code={rc}"),
                        &sender,
                    );
                }
            } else if cmd.starts_with("banclient ") {
                inner.handle_command_lines(
                    &format!("banid=31|banid=32\nerror id=0 msg=ok return_code={rc}"),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
        });
        Box::pin(async { Ok(()) })
    });

    // Complete handshake + welcome so cmd_track buffers inline responses and view is Live.
    let sender = client.handler.lock().create_packet_sender();
    {
        let mut inner = client.inner.lock();
        inner.view.write().reset();
        inner.status = ClientStatus::Connecting;
        inner.crypt.crypto_init_complete = true;
        inner.handle_command_lines(
            "initserver aclid=1\nchannellist cid=1 pid=0 channel_order=0 channel_name=Lobby\nchannellistfinished",
            &sender,
        );
    }
    assert_eq!(client.view().status(), ViewStatus::Live);

    // 1. Password verifications (1028 / 781 -> false, other errors propagated).
    assert!(
        crate::client::api::voice::verify_server_password(&client, "secret", None)
            .await
            .unwrap()
    );
    assert!(
        !crate::client::api::voice::verify_server_password(&client, "wrong", None)
            .await
            .unwrap()
    );
    assert!(
        crate::client::api::voice::verify_channel_password(&client, 3, "secret", None)
            .await
            .unwrap()
    );
    assert!(
        !crate::client::api::voice::verify_channel_password(&client, 3, "wrong", None)
            .await
            .unwrap()
    );
    assert!(
        crate::client::api::voice::verify_channel_password(&client, 9, "wrong", None)
            .await
            .unwrap_err()
            .is_server_error_code(ErrorCode::ChannelInvalidID)
    );

    // 2. Server connection info (seconds -> ms).
    let srv_conn = api::get_connection_info(&client, None).await.unwrap();
    assert_eq!(srv_conn.connected_time_ms, 120_000);
    assert_eq!(srv_conn.packets_sent, 99);
    assert!((srv_conn.ping_ms - 15.5).abs() < 1e-9);

    // 3. Channel find (768 & 1281 -> empty, 2568 -> Err) & create_channel (direct + fallback).
    assert_eq!(
        api::find_channels(&client, "Music", None)
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(
        api::find_channels(&client, "none768", None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        api::find_channels(&client, "empty1281", None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        api::find_channels(&client, "denied", None)
            .await
            .unwrap_err()
            .is_server_error_code(ErrorCode::PermissionsClientInsufficient)
    );
    assert_eq!(
        api::create_channel(&client, &ChannelCreateProperties::new("Direct"), None)
            .await
            .unwrap(),
        42
    );
    assert_eq!(
        api::create_channel(&client, &ChannelCreateProperties::new("Recovered"), None)
            .await
            .unwrap(),
        55
    );

    // 4. Correlated get_client_connection_info (error arrived before notifyconnectioninfo) + lookups.
    let cli_conn = api::get_client_connection_info(&client, 7, None)
        .await
        .unwrap();
    assert_eq!(cli_conn.id, 7);
    assert!((cli_conn.ping_ms - 22.5).abs() < 1e-9);
    assert_eq!(cli_conn.connected_time_ms, 5000);
    assert_eq!(cli_conn.port, Some(40000));
    assert_eq!(
        api::get_client_dbid_by_uid(&client, "u7=", None)
            .await
            .unwrap(),
        77
    );
    assert_eq!(
        api::get_client_name_by_dbid(&client, 77, None)
            .await
            .unwrap()
            .name,
        "Alice"
    );
    assert_eq!(
        api::get_client_name_by_uid(&client, "u7=", None)
            .await
            .unwrap()
            .database_id,
        77
    );

    // 5. Server/channel group creation: full notifyservergrouplist feeds BOTH command caller AND ViewStore!
    let created_sg = api::create_server_group(&client, "VoiceList", GroupType::Regular, None)
        .await
        .unwrap();
    assert_eq!(created_sg, 14);
    assert!(client.view().server_groups().iter().any(|g| g.id == 14));
    assert!(client.view().server_groups().iter().any(|g| g.id == 6));

    // Empty reply recovery picks exact type (Regular -> 19, not Template 1 or Query 20).
    let recovered_sg = api::create_server_group(&client, "Fallback", GroupType::Regular, None)
        .await
        .unwrap();
    assert_eq!(recovered_sg, 19);

    // copy_server_group onto existing target != 0 returns target directly without list fallback.
    let sent_before_copy = sent.lock().len();
    assert_eq!(
        api::copy_server_group(&client, 6, 7, "Existing", GroupType::Regular, None)
            .await
            .unwrap(),
        7
    );
    assert_eq!(sent.lock().len(), sent_before_copy + 1);

    let created_cg = api::create_channel_group(&client, "Mods", GroupType::Regular, None)
        .await
        .unwrap();
    assert_eq!(created_cg, 21);
    assert!(client.view().channel_groups().iter().any(|g| g.id == 21));

    // 6. 1281 empty fallbacks on group memberships and bans.
    assert!(
        api::list_server_group_clients(
            &client,
            6,
            crate::ServerGroupClientListOptions {
                names: Some(true),
                ..Default::default()
            },
        )
        .await
        .unwrap()
        .is_empty()
    );
    assert!(
        api::get_server_groups_by_client(&client, 77, None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        api::list_channel_group_clients(&client, ChannelGroupClientListOptions::default(), None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        api::list_bans(&client, BanListOptions::default(), None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        api::find_bans(
            &client,
            &BanCriteria {
                ip: Some("1.2.3.4".into()),
                ..BanCriteria::default()
            },
            None,
        )
        .await
        .unwrap()
        .is_empty()
    );

    // 7. Bans: add_ban returns None on voice & Some(id) when reported; ban_client / ban_clients parse multiple ids.
    assert_eq!(
        api::add_ban(
            &client,
            &BanAddOptions {
                uid: Some("voice".into()),
                ..BanAddOptions::default()
            },
            None,
        )
        .await
        .unwrap(),
        None
    );
    assert_eq!(
        api::add_ban(
            &client,
            &BanAddOptions {
                uid: Some("withid".into()),
                ..BanAddOptions::default()
            },
            None,
        )
        .await
        .unwrap(),
        Some(88)
    );
    assert_eq!(
        api::ban_client(&client, 5, &BanClientOptions::default(), None)
            .await
            .unwrap(),
        vec![31, 32]
    );
    assert_eq!(
        api::ban_clients(&client, &[5, 6], &BanClientsOptions::default(), None)
            .await
            .unwrap(),
        vec![31, 32]
    );

    // 8. Empty batch slices send zero commands.
    let count_before_empty = sent.lock().len();
    api::move_clients(&client, &[], 1, &ClientsMoveOptions::default(), None)
        .await
        .unwrap();
    api::kick_clients(
        &client,
        &[],
        KickReason::Channel,
        &ClientsKickOptions::default(),
        None,
    )
    .await
    .unwrap();
    crate::client::api::voice::mute_clients(&client, &[], None)
        .await
        .unwrap();
    crate::client::api::voice::unmute_clients(&client, &[], None)
        .await
        .unwrap();
    api::add_clients_to_server_group(&client, 6, &[], BatchOptions::default(), None)
        .await
        .unwrap();
    api::remove_clients_from_server_group(&client, 6, &[], BatchOptions::default(), None)
        .await
        .unwrap();
    assert!(
        api::ban_clients(&client, &[], &BanClientsOptions::default(), None)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(sent.lock().len(), count_before_empty);
}

#[tokio::test]
async fn batch4_client_db_paging_custom_properties_and_whoami_end_to_end() {
    use crate::core::api;

    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "db-bot".into(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
    }

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let db_mode = Arc::new(Mutex::new(String::from("1281_end")));
    let sent_ref = Arc::clone(&sent);
    let db_mode_ref = Arc::clone(&db_mode);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().create_packet_sender());

    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(move |cmd: String| {
        let sent_ref = Arc::clone(&sent_ref);
        let db_mode_ref = Arc::clone(&db_mode_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        Box::pin(async move {
            let clean = cmd
                .rsplit_once(" return_code=")
                .map(|(head, _)| head.to_string())
                .unwrap_or_else(|| cmd.clone());
            let rc = crate::core::command::parse_command(&cmd)
                .and_then(|c| c.params.get("return_code").cloned())
                .unwrap_or_default();
            sent_ref.lock().push(clean.clone());
            let mut inner = inner_ref.lock();

            if clean.starts_with("clientdblist") {
                let mode = db_mode_ref.lock().clone();
                match mode.as_str() {
                    "1281_end" => match clean.as_str() {
                        "clientdblist start=0 duration=2" => {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=1 client_nickname=c1|cldbid=2 client_nickname=c2\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        }
                        "clientdblist start=2 duration=2" => {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=3 client_nickname=c3|cldbid=4 client_nickname=c4\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        }
                        _ => {
                            inner.handle_command_lines(
                                &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                                &sender,
                            );
                        }
                    },
                    "short_cap" => match clean.as_str() {
                        "clientdblist start=0 duration=100" => {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=1 client_nickname=c1|cldbid=2 client_nickname=c2\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        }
                        "clientdblist start=2 duration=100" => {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=3 client_nickname=c3|cldbid=4 client_nickname=c4\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        }
                        _ => {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=5 client_nickname=c5\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        }
                    },
                    "stagnant" => {
                        inner.handle_command_lines(
                            &format!(
                                "notifyclientdblist cldbid=1 client_nickname=c1|cldbid=2 client_nickname=c2\n\
                                 error id=0 msg=ok return_code={rc}"
                            ),
                            &sender,
                        );
                    }
                    "err_page2" => {
                        if clean.contains("start=0") {
                            inner.handle_command_lines(
                                &format!(
                                    "notifyclientdblist cldbid=1 client_nickname=c1|cldbid=2 client_nickname=c2\n\
                                     error id=0 msg=ok return_code={rc}"
                                ),
                                &sender,
                            );
                        } else {
                            inner.handle_command_lines(
                                &format!("error id=2568 msg=insufficient\\sclient\\spermissions return_code={rc}"),
                                &sender,
                            );
                        }
                    }
                    _ => {
                        inner.handle_command_lines(
                            &format!(
                                "notifyclientdblist cldbid=3 client_nickname=admin client_login_name=svc count=42\n\
                                 error id=0 msg=ok return_code={rc}"
                            ),
                            &sender,
                        );
                    }
                }
            } else if clean == "clientdbfind pattern=Alice%" {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientdbfind cldbid=9|cldbid=12\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "clientdbfind pattern=nobody -uid" {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                    &sender,
                );
            } else if clean == "clientdbinfo cldbid=14" {
                inner.handle_command_lines(
                    &format!(
                        "client_unique_identifier=u14= client_nickname=Bob client_flag_avatar=abc client_total_bytes_uploaded=10\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "custominfo cldbid=1" {
                inner.handle_command_lines(
                    &format!(
                        "cldbid=1 ident=zz_a value=hello\\sworld|ident=zz_pipe value=a\\pb\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "custominfo cldbid=2" {
                inner.handle_command_lines(
                    &format!("error id=512 msg=invalid\\sclientID return_code={rc}"),
                    &sender,
                );
            } else if clean == "custominfo cldbid=3" {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                    &sender,
                );
            } else if clean == "customsearch ident=q pattern=%" {
                inner.handle_command_lines(
                    &format!(
                        "cldbid=13 ident=q value=a|cldbid=14 ident=q value=b\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "customsearch ident=none pattern=%" {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                    &sender,
                );
            } else if clean == "whoami" {
                inner.handle_command_lines(
                    &format!(
                        "virtualserver_status=online virtualserver_id=1 virtualserver_port=9987 client_id=42 client_channel_id=3 client_nickname=Bot client_database_id=9 virtualserver_uuid=ef59 client_origin_server_id=2\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "version" {
                inner.handle_command_lines(
                    &format!(
                        "version=6.0.0-beta13.1 build=12345 platform=Linux\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    // Reject page_size == 0 before sending.
    assert!(
        api::iterate_client_database(&client, crate::PagingOptions { page_size: 0 }, None).is_err()
    );
    assert!(sent.lock().is_empty());

    // 1. Paging walks until 1281.
    let mut pager =
        api::iterate_client_database(&client, crate::PagingOptions { page_size: 2 }, None).unwrap();
    let mut ids = Vec::new();
    while let Some(entry) = pager.next().await.unwrap() {
        ids.push(entry.database_id);
    }
    assert_eq!(ids, vec![1, 2, 3, 4]);

    // 2. Short first page (server capped to 2 despite page_size=100) keeps going and stops on page of len 1.
    *db_mode.lock() = "short_cap".into();
    let mut short_pager =
        api::iterate_client_database(&client, crate::PagingOptions::default(), None).unwrap();
    let mut all_ids = Vec::new();
    while let Some(entry) = short_pager.next().await.unwrap() {
        all_ids.push(entry.database_id);
    }
    assert_eq!(all_ids, vec![1, 2, 3, 4, 5]);

    // 3. Stagnant server ignoring `start` stops after 2 requests instead of infinite looping.
    *db_mode.lock() = "stagnant".into();
    let before = sent.lock().len();
    let mut stag_pager =
        api::iterate_client_database(&client, crate::PagingOptions { page_size: 2 }, None).unwrap();
    let mut stagnant_ids = Vec::new();
    while let Some(entry) = stag_pager.next().await.unwrap() {
        stagnant_ids.push(entry.database_id);
    }
    assert_eq!(stagnant_ids, vec![1, 2]);
    assert_eq!(sent.lock().len() - before, 2);

    // 4. Non-1281 error propagates mid-walk.
    *db_mode.lock() = "err_page2".into();
    let mut err_pager =
        api::iterate_client_database(&client, crate::PagingOptions { page_size: 2 }, None).unwrap();
    assert_eq!(err_pager.next_page().await.unwrap().unwrap().len(), 2);
    assert!(
        err_pager
            .next_page()
            .await
            .unwrap_err()
            .is_server_error_code(crate::ErrorCode::PermissionsClientInsufficient)
    );

    // 5. list_client_database (never sends -count) + find / info / edit / delete.
    *db_mode.lock() = "count".into();
    let listed = api::list_client_database(
        &client,
        crate::ClientDatabasePageOptions {
            start: Some(0),
            limit: Some(10),
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(listed[0].login_name.as_deref(), Some("svc"));

    assert_eq!(
        api::find_client_database(&client, "Alice%", None)
            .await
            .unwrap(),
        vec![9, 12]
    );
    assert!(
        api::find_client_database_by_uid(&client, "nobody", None)
            .await
            .unwrap()
            .is_empty()
    );
    let info = api::get_client_database_info(&client, 14, None)
        .await
        .unwrap();
    assert_eq!(info.database_id, 14);
    assert_eq!(info.avatar_hash.as_deref(), Some("abc"));
    assert_eq!(info.total_bytes_uploaded, Some(10));
    api::edit_client_database(
        &client,
        14,
        &crate::ClientDatabaseEditOptions {
            description: Some("note".into()),
        },
        None,
    )
    .await
    .unwrap();
    api::delete_client_database(&client, 14, None)
        .await
        .unwrap();

    // 6. Custom properties (including 512 and 1281 empty fallbacks).
    api::set_custom_property(&client, 1, "zz_a", "hello world", None)
        .await
        .unwrap();
    api::delete_custom_property(&client, 1, "zz_a", None)
        .await
        .unwrap();
    assert_eq!(
        api::list_custom_properties(&client, 1, None).await.unwrap(),
        vec![
            crate::CustomProperty {
                ident: "zz_a".into(),
                value: "hello world".into(),
            },
            crate::CustomProperty {
                ident: "zz_pipe".into(),
                value: "a|b".into(),
            },
        ]
    );
    assert!(
        api::list_custom_properties(&client, 2, None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        api::list_custom_properties(&client, 3, None)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        api::find_custom_property(&client, "q", "%", None)
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(
        api::find_custom_property(&client, "none", "%", None)
            .await
            .unwrap()
            .is_empty()
    );

    // 7. who_am_i & get_version.
    let me = api::who_am_i(&client, None).await.unwrap();
    assert_eq!(me.client_id, 42);
    assert_eq!(me.channel_id, 3);
    assert_eq!(me.database_id, 9);
    assert_eq!(me.server_uuid.as_deref(), Some("ef59"));
    assert_eq!(me.origin_server_id, 2);

    let ver = api::get_version(&client, None).await.unwrap();
    assert_eq!(ver.version, "6.0.0-beta13.1");
    assert_eq!(ver.build, 12345);
    assert_eq!(ver.platform, "Linux");
}

#[tokio::test]
async fn batch4_credentials_temp_passwords_messages_complaints_and_log_end_to_end() {
    use crate::core::api;

    let client = Client::new(
        crate::client::crypto::generate_identity_sync(0).expect("level 0 identity"),
        "127.0.0.1:9987".into(),
        "cred-bot".into(),
        ClientOptions::default(),
    )
    .expect("valid client options");
    {
        let mut inner = client.inner.lock();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
    }

    let empty_mode = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let empty_ref = Arc::clone(&empty_mode);
    let sent_ref = Arc::clone(&sent);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().create_packet_sender());

    client.inner.lock().mock_transport = true;
    client.set_test_line_sink(move |cmd: String| {
        let empty_ref = Arc::clone(&empty_ref);
        let sent_ref = Arc::clone(&sent_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        Box::pin(async move {
            let clean = cmd
                .rsplit_once(" return_code=")
                .map(|(head, _)| head.to_string())
                .unwrap_or_else(|| cmd.clone());
            let rc = crate::core::command::parse_command(&cmd)
                .and_then(|c| c.params.get("return_code").cloned())
                .unwrap_or_default();
            sent_ref.lock().push(clean.clone());
            let mut inner = inner_ref.lock();

            if empty_ref.load(std::sync::atomic::Ordering::Acquire)
                && (clean == "privilegekeylist"
                    || clean == "servertemppasswordlist"
                    || clean.starts_with("apikeylist")
                    || clean == "messagelist"
                    || clean.starts_with("complainlist")
                    || clean.starts_with("logview"))
            {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                    &sender,
                );
                return Ok(());
            }

            if clean.starts_with("privilegekeyadd ") {
                inner.handle_command_lines(
                    &format!(
                        "notifytokenadd token=TOK-123\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "privilegekeylist" {
                inner.handle_command_lines(
                    &format!(
                        "notifytokenlist token=TOK-123 token_type=0 token_id1=6 token_id2=0 token_description=admin token_created=1700000000 token_customset=ident=a\\svalue=Sven\\\\sPaulsen\\\\p\\pident=b\\svalue=\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "servertemppasswordlist" {
                inner.handle_command_lines(
                    &format!(
                        "notifyservertemppasswordlist pw_clear=temp123 desc=guest nickname=Admin uid=adm= start=1700000000 end=1700003600 tcid=2 tcpw=chanpw\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("apikeyadd ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyapikeyadd apikey=SECRET-KEY id=3 sid=1 cldbid=8 scope=manage created_at=1792224713 expires_at=1792224713 time_left=unlimited custom_id=cid\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("apikeylist") {
                inner.handle_command_lines(
                    &format!(
                        "notifyapikeylist id=3 sid=1 cldbid=8 scope=read created_at=1792224713 expires_at=1792311113 time_left=86399|id=4 sid=1 cldbid=8 scope=manage created_at=1792224713 expires_at=1792224713 time_left=unlimited\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("clientsetserverquerylogin ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientserverqueryloginpassword client_login_password=+3ESzOM3\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "messagelist" {
                inner.handle_command_lines(
                    &format!(
                        "notifymessagelist msgid=5 cluid=u1= subject=Hi timestamp=1700000000 flag_read=0\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "messageget msgid=5" {
                inner.handle_command_lines(
                    &format!(
                        "notifymessage msgid=5 cluid=u1= subject=Hi message=Hello\\sworld timestamp=1700000000 flag_read=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("complainlist") {
                inner.handle_command_lines(
                    &format!(
                        "notifycomplainlist tcldbid=7 tname=Target fcldbid=3 fname=Reporter message=spam timestamp=1700000000\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("logview ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyserverlog last_pos=14982 file_size=15302 l=line\\sone|l=line\\stwo\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    // Privilege keys
    let custom_set = vec![
        crate::CustomProperty {
            ident: "a".into(),
            value: "Sven Paulsen|".into(),
        },
        crate::CustomProperty {
            ident: "b".into(),
            value: String::new(),
        },
    ];
    let tok = api::add_privilege_key(
        &client,
        &crate::PrivilegeKeyOptions::server_group(6)
            .with_description("admin")
            .with_custom_set(custom_set.clone()),
        None,
    )
    .await
    .unwrap();
    assert_eq!(tok, "TOK-123");
    let keys = api::list_privilege_keys(&client, None).await.unwrap();
    assert_eq!(keys.len(), 1);
    assert_eq!(keys[0].server_group_id, Some(6));
    assert_eq!(keys[0].custom_set, custom_set);
    api::use_privilege_key(&client, &tok, None).await.unwrap();
    api::delete_privilege_key(&client, &tok, None)
        .await
        .unwrap();

    // Temp passwords
    api::add_temp_password(
        &client,
        &crate::TempPasswordOptions {
            password: "temp123".into(),
            description: "guest".into(),
            duration_ms: 500,
            target_channel_id: Some(2),
            target_channel_password: Some("secret".into()),
        },
        None,
    )
    .await
    .unwrap();
    assert!(
        sent.lock().last().unwrap().contains(
            "pw=temp123 desc=guest duration=1 tcid=2 tcpw=5en6G6MezRroT3XKqkdPOmY\\/BfQ="
        )
    );
    let tps = api::list_temp_passwords(&client, None).await.unwrap();
    assert_eq!(tps.len(), 1);
    assert_eq!(tps[0].password, "temp123");
    assert_eq!(tps[0].target_channel_password, "chanpw");
    api::delete_temp_password(&client, "temp123", None)
        .await
        .unwrap();

    // API keys & query login
    let created = api::add_api_key(
        &client,
        crate::ApiKeyScope::Manage,
        crate::ApiKeyOptions {
            lifetime_days: Some(0),
            owner_database_id: Some(8),
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(created.key, "SECRET-KEY");
    assert_eq!(created.expires_at_ms, None);
    assert_eq!(created.remaining_ms, None);
    let listed_keys = api::list_api_keys(
        &client,
        crate::ApiKeyListOptions {
            owner: Some(crate::ApiKeyOwner::All),
            start: Some(0),
            limit: Some(10),
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(listed_keys.len(), 2);
    assert_eq!(listed_keys[0].id, 3);
    assert_eq!(listed_keys[1].id, 4);
    api::delete_api_key(&client, 4, None).await.unwrap();
    assert_eq!(
        crate::client::api::voice::set_query_login(&client, "my bot", None)
            .await
            .unwrap(),
        "+3ESzOM3"
    );

    // Offline messages
    let msgs = api::list_messages(&client, None).await.unwrap();
    assert_eq!(msgs.len(), 1);
    assert!(!msgs[0].is_read);
    let full_msg = api::get_message(&client, 5, None).await.unwrap();
    assert_eq!(full_msg.message, "Hello world");
    assert!(full_msg.is_read);
    api::send_offline_message(&client, "u1=", "Re: Hi", "Back soon", None)
        .await
        .unwrap();
    api::update_message_flag(&client, 5, crate::MessageFlags { read: true }, None)
        .await
        .unwrap();
    api::delete_message(&client, 5, None).await.unwrap();

    // Complaints
    let comps = api::list_complaints(
        &client,
        crate::ComplaintListOptions {
            target_client_db_id: Some(7),
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(comps.len(), 1);
    assert_eq!(comps[0].message, "spam");
    api::add_complaint(&client, 7, "spam", None).await.unwrap();
    api::delete_complaint(&client, 7, 3, None).await.unwrap();
    api::delete_all_complaints(&client, 7, None).await.unwrap();

    // Server log
    let log = api::view_log(
        &client,
        crate::LogViewOptions {
            lines: Some(2),
            reverse: true,
            instance: false,
            begin_pos: Some(0),
        },
        None,
    )
    .await
    .unwrap();
    assert_eq!(log.lines, vec!["line one", "line two"]);
    assert_eq!(log.last_position, 14_982);
    assert_eq!(log.file_size, 15_302);
    api::add_log(&client, crate::LogLevel::Info, "bot started", None)
        .await
        .unwrap();

    // 1281 empty fallbacks across credentials, messages, complaints; view_log rethrows 1281 (JS parity).
    empty_mode.store(true, std::sync::atomic::Ordering::Release);
    assert!(
        api::list_privilege_keys(&client, None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        api::list_temp_passwords(&client, None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        api::list_api_keys(&client, crate::ApiKeyListOptions::default(), None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(api::list_messages(&client, None).await.unwrap().is_empty());
    assert!(
        api::list_complaints(&client, crate::ComplaintListOptions::default(), None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        api::view_log(&client, crate::LogViewOptions::default(), None)
            .await
            .unwrap_err()
            .is_server_error_code(crate::ErrorCode::DatabaseEmptyResult)
    );
}
