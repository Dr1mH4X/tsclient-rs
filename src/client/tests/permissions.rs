//! Permissions API end-to-end tests across all permission scopes.

use super::super::*;

#[tokio::test]
async fn batch4_permissions_end_to_end() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "perm-bot".into(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
    }

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let empty_mode = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let reset_via_notify = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let sent_ref = Arc::clone(&sent);
    let empty_ref = Arc::clone(&empty_mode);
    let reset_ref = Arc::clone(&reset_via_notify);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().unwrap().create_packet_sender());

    client.inner.lock().unwrap().mock_transport = true;
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        let sent_ref = Arc::clone(&sent_ref);
        let empty_ref = Arc::clone(&empty_ref);
        let reset_ref = Arc::clone(&reset_ref);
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
            sent_ref.lock().unwrap().push(clean.clone());
            let mut inner = inner_ref.lock().unwrap();

            let is_empty = empty_ref.load(std::sync::atomic::Ordering::Acquire);
            if is_empty
                && (clean == "permissionlist"
                    || clean.starts_with("permfind ")
                    || clean.starts_with("permoverview ")
                    || clean.starts_with("servergrouppermlist ")
                    || clean.starts_with("channelgrouppermlist ")
                    || clean.starts_with("channelpermlist ")
                    || clean.starts_with("clientpermlist ")
                    || clean.starts_with("channelclientpermlist "))
            {
                inner.handle_command_lines(
                    &format!("error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"),
                    &sender,
                );
                return Ok(());
            }

            if clean == "permissionlist" {
                inner.handle_command_lines(
                    &format!(
                        "notifypermissionlist group_id_end=0|permname=b_first permdesc=First|permname=i_second permdesc=Second\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permidgetbyname permsid=i_client_talk_power" {
                inner.handle_command_lines(
                    &format!(
                        "permsid=i_client_talk_power permid=204\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permidgetbyname permsid=missing_ok" {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            } else if clean == "permidgetbyname permsid=unknown_err" {
                inner.handle_command_lines(
                    &format!("error id=2562 msg=invalid\\spermission\\sID return_code={rc}"),
                    &sender,
                );
            } else if clean.starts_with("permidgetbyname permsid=a|permsid=b") {
                inner.handle_command_lines(
                    &format!(
                        "permsid=a permid=10|permsid=b permid=20\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("permfind ") {
                inner.handle_command_lines(
                    &format!(
                        "notifypermfind t=0 id1=6 id2=0 p=204|t=3 id1=2 id2=5 p=204\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permget permsid=i_client_move_power" {
                inner.handle_command_lines(
                    &format!(
                        "notifypermget permsid=i_client_move_power permid=204 permvalue=75\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permget permid=204" {
                // TS3 voice protocol sends nameless row.
                inner.handle_command_lines(
                    &format!(
                        "permsid=i_client_move_power permid=204 permvalue=75\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permget permsid=a_name|permsid=c_name" {
                inner.handle_command_lines(
                    &format!(
                        "notifypermget permsid=a_name permid=1 permvalue=10|permsid=c_name permid=3 permvalue=30\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permget permid=2|permid=4|permid=2" {
                inner.handle_command_lines(
                    &format!(
                        "notifypermget permsid=b_id permid=2 permvalue=20|permsid=d_id permid=4 permvalue=40|permsid=b_id permid=2 permvalue=20\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permget permsid=short_a|permsid=short_b" {
                inner.handle_command_lines(
                    &format!(
                        "notifypermget permsid=short_a permid=1 permvalue=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("permoverview ") {
                inner.handle_command_lines(
                    &format!(
                        "notifypermoverview t=0 id1=6 id2=0 p=25 v=75 n=0 s=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean == "permreset" {
                if reset_ref.load(std::sync::atomic::Ordering::Acquire) {
                    inner.handle_command_lines(
                        &format!(
                            "notifytokenadd token=reset-via-notify\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "token=reset-plain-token\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                }
            } else if clean.starts_with("servergrouppermlist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyservergrouppermlist sgid=99 permsid=wrong permvalue=1|\
                         sgid=6 permsid=i_icon_id permvalue=42 permnegated=1 permskip=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("channelgrouppermlist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifychannelgrouppermlist cgid=4 permid=86 permvalue=50 permnegated=0 permskip=0\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("channelpermlist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifychannelpermlist cid=2 permsid=i_channel_needed_join_power permvalue=25\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("clientpermlist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyclientpermlist cldbid=3 permid=12 permvalue=5 permskip=1\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if clean.starts_with("channelclientpermlist ") {
                inner.handle_command_lines(
                    &format!(
                        "notifychannelclientpermlist cid=2 cldbid=3 permsid=b_channel_join_permanent permvalue=1\n\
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

    // Global queries & reset
    let cat = client.list_permissions().await.unwrap();
    assert_eq!(cat.len(), 2);
    assert_eq!(cat[0].id, 1);
    assert_eq!(cat[0].name, "b_first");
    assert_eq!(cat[1].id, 2);

    assert_eq!(
        client
            .get_permission_id_by_name("i_client_talk_power")
            .await
            .unwrap(),
        Some(204)
    );
    assert_eq!(
        client
            .get_permission_id_by_name("missing_ok")
            .await
            .unwrap(),
        None
    );
    assert!(
        client
            .get_permission_id_by_name("unknown_err")
            .await
            .unwrap_err()
            .is_server_error_code(crate::ErrorCode::PermissionInvalidPermID)
    );
    assert_eq!(
        client
            .get_permission_ids_by_name(&["a", "b"])
            .await
            .unwrap(),
        vec![
            crate::PermissionIdMapping {
                name: "a".into(),
                id: 10,
            },
            crate::PermissionIdMapping {
                name: "b".into(),
                id: 20,
            },
        ]
    );
    assert!(
        client
            .get_permission_ids_by_name::<&str>(&[])
            .await
            .unwrap()
            .is_empty()
    );

    let locs = client.find_permission(204u32).await.unwrap();
    assert_eq!(
        locs,
        vec![
            crate::PermissionLocation::ServerGroup {
                server_group_id: 6,
                permission_id: 204,
            },
            crate::PermissionLocation::ChannelGroup {
                channel_id: 2,
                channel_group_id: 5,
                permission_id: 204,
            },
        ]
    );

    let own_by_name = client
        .get_own_permission("i_client_move_power")
        .await
        .unwrap();
    assert_eq!(own_by_name.id, 204);
    assert_eq!(own_by_name.value, 75);
    let own_by_id = client.get_own_permission(204u32).await.unwrap();
    assert_eq!(own_by_id.name, "i_client_move_power");

    // Mixed get_own_permissions splits into 2 commands and restores caller order.
    let mixed = client
        .get_own_permissions(&[
            2u32.into(),
            "a_name".into(),
            4u32.into(),
            "c_name".into(),
            2u32.into(),
        ])
        .await
        .unwrap();
    assert_eq!(
        mixed.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
        vec!["b_id", "a_name", "d_id", "c_name", "b_id"]
    );
    assert!(
        client
            .get_own_permissions(&["short_a".into(), "short_b".into()])
            .await
            .is_err()
    );

    let ov = client.get_permission_overview(1, 3).await.unwrap();
    assert_eq!(ov.len(), 1);
    assert_eq!(ov[0].value, 75);
    assert!(ov[0].skip);

    assert_eq!(
        client.reset_permissions().await.unwrap(),
        "reset-plain-token"
    );
    reset_via_notify.store(true, std::sync::atomic::Ordering::Release);
    assert_eq!(
        client.reset_permissions().await.unwrap(),
        "reset-via-notify"
    );

    // All 5 entity permlists (with echo filtering verified on servergrouppermlist).
    let sg_perms = client
        .list_server_group_permissions(6, crate::PermissionListOptions { permsid: true })
        .await
        .unwrap();
    assert_eq!(sg_perms.len(), 1);
    assert_eq!(
        sg_perms[0].permission,
        crate::PermissionKey::from("i_icon_id")
    );
    assert!(sg_perms[0].negated && sg_perms[0].skip);

    assert_eq!(
        client
            .list_channel_group_permissions(4, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        client
            .list_channel_permissions(2, crate::PermissionListOptions { permsid: true })
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        client
            .list_client_permissions(3, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        client
            .list_channel_client_permissions(2, 3, crate::PermissionListOptions { permsid: true })
            .await
            .unwrap()
            .len(),
        1
    );

    // Single & batch add/delete across all 6 entity/ByType kinds.
    client
        .add_server_group_permission(
            6,
            "i_client_talk_power",
            75,
            crate::ServerGroupPermissionOptions {
                negated: true,
                skip: false,
            },
        )
        .await
        .unwrap();
    client
        .add_server_group_permissions(
            6,
            &[crate::ServerGroupPermissionValue::new(
                "i_client_talk_power",
                75,
                false,
                true,
            )],
            BatchOptions {
                continue_on_error: true,
            },
        )
        .await
        .unwrap();
    client
        .delete_server_group_permission(6, "i_client_talk_power")
        .await
        .unwrap();
    client
        .delete_server_group_permissions(
            6,
            &["i_client_talk_power".into()],
            BatchOptions {
                continue_on_error: true,
            },
        )
        .await
        .unwrap();
    client
        .add_server_group_permission_by_type(
            crate::GroupAutoUpdateType::ServerAdmin,
            "i_client_talk_power",
            75,
            crate::ServerGroupPermissionOptions::default(),
        )
        .await
        .unwrap();
    client
        .add_server_group_permissions_by_type(
            crate::GroupAutoUpdateType::QueryGuest,
            &[crate::ServerGroupPermissionValue::new(
                7u32, 1, false, false,
            )],
        )
        .await
        .unwrap();
    client
        .delete_server_group_permission_by_type(crate::GroupAutoUpdateType::ServerAdmin, 7u32)
        .await
        .unwrap();
    client
        .delete_server_group_permissions_by_type(
            crate::GroupAutoUpdateType::QueryGuest,
            &[7u32.into()],
        )
        .await
        .unwrap();
    client
        .add_channel_group_permission(4, "i_client_talk_power", 50)
        .await
        .unwrap();
    client
        .add_channel_group_permissions(
            4,
            &[crate::PermissionValue::new("i_client_talk_power", 50)],
            BatchOptions::default(),
        )
        .await
        .unwrap();
    client
        .delete_channel_group_permission(4, "i_client_talk_power")
        .await
        .unwrap();
    client
        .delete_channel_group_permissions(
            4,
            &["i_client_talk_power".into()],
            BatchOptions {
                continue_on_error: true,
            },
        )
        .await
        .unwrap();
    client.add_channel_permission(2, 86u32, 10).await.unwrap();
    client
        .add_channel_permissions(
            2,
            &[crate::PermissionValue::new(86u32, 10)],
            BatchOptions::default(),
        )
        .await
        .unwrap();
    client.delete_channel_permission(2, 86u32).await.unwrap();
    client
        .delete_channel_permissions(2, &[86u32.into()])
        .await
        .unwrap();
    client
        .add_client_permission(
            3,
            "i_client_talk_power",
            20,
            crate::ClientPermissionOptions { skip: true },
        )
        .await
        .unwrap();
    client
        .add_client_permissions(
            3,
            &[crate::ClientPermissionValue::new(
                "i_client_talk_power",
                20,
                true,
            )],
            BatchOptions {
                continue_on_error: true,
            },
        )
        .await
        .unwrap();
    client
        .delete_client_permission(3, "i_client_talk_power")
        .await
        .unwrap();
    client
        .delete_client_permissions(3, &["i_client_talk_power".into()])
        .await
        .unwrap();
    client
        .add_channel_client_permission(2, 3, "i_client_talk_power", 30)
        .await
        .unwrap();
    client
        .add_channel_client_permissions(
            2,
            3,
            &[crate::PermissionValue::new("i_client_talk_power", 30)],
            BatchOptions {
                continue_on_error: true,
            },
        )
        .await
        .unwrap();
    client
        .delete_channel_client_permission(2, 3, "i_client_talk_power")
        .await
        .unwrap();
    client
        .delete_channel_client_permissions(2, 3, &["i_client_talk_power".into()])
        .await
        .unwrap();

    // 1281 empty fallbacks across every permission list / find / overview.
    empty_mode.store(true, std::sync::atomic::Ordering::Release);
    assert!(client.list_permissions().await.unwrap().is_empty());
    assert!(client.find_permission(204u32).await.unwrap().is_empty());
    assert!(
        client
            .get_permission_overview(1, 3)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_server_group_permissions(6, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_channel_group_permissions(4, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_channel_permissions(2, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_client_permissions(3, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        client
            .list_channel_client_permissions(2, 3, crate::PermissionListOptions::default())
            .await
            .unwrap()
            .is_empty()
    );
}
