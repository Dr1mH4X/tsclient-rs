//! Classic file transfer, file browser, icons, and avatars end-to-end tests.

use std::time::Duration;

use crate::file::classic::transfer::FtNotification;

use super::super::*;

#[tokio::test]
async fn timed_out_transfer_wait_unregisters_its_sender() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".to_string(),
        "bot".to_string(),
        ClientOptions::default(),
    );
    let (cftid, mut receiver) = client.inner.lock().unwrap().ft_track.register();
    assert!(matches!(
        client
            .wait_file_transfer(cftid, &mut receiver, Duration::ZERO)
            .await,
        Err(Error::FileTransferTimeout)
    ));
    assert_eq!(
        receiver.try_recv().unwrap_err(),
        oneshot::error::TryRecvError::Closed
    );

    let (next_id, mut next_receiver) = client.inner.lock().unwrap().ft_track.register();
    client.inner.lock().unwrap().ft_track.notify(
        cftid,
        FtNotification::Status(FileTransferStatusInfo {
            client_file_transfer_id: cftid,
            status: 1,
            message: String::new(),
            extra_message: None,
        }),
    );
    assert_eq!(
        next_receiver.try_recv().unwrap_err(),
        oneshot::error::TryRecvError::Empty
    );
    client.inner.lock().unwrap().ft_track.notify(
        next_id,
        FtNotification::Status(FileTransferStatusInfo {
            client_file_transfer_id: next_id,
            status: 2,
            message: String::new(),
            extra_message: None,
        }),
    );
    let notification = client
        .wait_file_transfer(next_id, &mut next_receiver, Duration::from_secs(1))
        .await
        .unwrap();
    assert!(matches!(notification, FtNotification::Status(info) if info.status == 2));
}

#[tokio::test]
async fn transfer_status_preserves_the_server_error_code() {
    for status in [781, 2568] {
        let client = Client::new(
            crate::client::crypto::generate_identity(0),
            "127.0.0.1:9987".into(),
            "test".into(),
            ClientOptions::default(),
        );
        let inner = Arc::clone(&client.inner);
        inner.lock().unwrap().mock_transport = true;
        *client.final_cmd_handler.lock().unwrap() = Arc::new(move |_| {
            let inner = Arc::clone(&inner);
            Box::pin(async move {
                let mut inner = inner.lock().unwrap();
                inner.cmd_track.resolve(1, None);
                inner.ft_track.notify(
                    1,
                    FtNotification::Status(FileTransferStatusInfo {
                        message: "fixture refusal".into(),
                        extra_message: None,
                        status,
                        client_file_transfer_id: 1,
                    }),
                );
                Ok(())
            })
        });
        let error = client
            .file_transfer_init_download(1, "/fixture", "")
            .await
            .unwrap_err();
        assert!(matches!(error,Error::ServerError{id,..} if id==status.to_string()));
    }
}

#[tokio::test]
async fn batch3_file_browser_and_control_commands_end_to_end() {
    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "files-bot".into(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.cmd_track.signal_welcome_complete();
    }

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_ref = Arc::clone(&sent);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().unwrap().create_packet_sender());
    client.inner.lock().unwrap().mock_transport = true;
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        let sent_ref = Arc::clone(&sent_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        Box::pin(async move {
            sent_ref.lock().unwrap().push(cmd.clone());
            let parsed = crate::core::command::parse_command(&cmd).unwrap();
            let rc = parsed
                .params
                .get("return_code")
                .cloned()
                .unwrap_or_default();
            let mut inner = inner_ref.lock().unwrap();
            if cmd.starts_with("ftgetfilelist ") {
                let cid = parsed.params.get("cid").map(String::as_str).unwrap_or("");
                let path = parsed.params.get("path").map(String::as_str).unwrap_or("");
                if cid == "99" {
                    inner.handle_command_lines(
                        &format!(
                            "error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"
                        ),
                        &sender,
                    );
                } else if path == "/" {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfilelist cid=999 path=\\/ name=wrong.txt size=1 datetime=1 type=1\n\
                             notifyfilelist cid=5 path=\\/ name=docs size=0 datetime=1700000000 type=0|name=root.txt size=12 datetime=1700000000123 type=1\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else if path == "/docs" {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfilelist cid=5 path=\\/docs name=sub size=0 datetime=0 type=0|name=a.md size=20 datetime=1700000001 type=1\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else if path == "/docs/sub" {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfilelist cid=5 path=\\/docs\\/sub name=deep.bin size=99 datetime=1700000002000 type=1\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"
                        ),
                        &sender,
                    );
                }
            } else if cmd.starts_with("ftgetfileinfo ") {
                if cmd.contains("|") {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfileinfo cid=5 name=\\/a.txt size=10 datetime=1700000000000000000|name=\\/b.txt size=20 datetime=1700000005\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfileinfo cid=5 name=\\/root.txt size=12 datetime=1700000000123000000\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                }
            } else if cmd.starts_with("ftlist ") {
                if sent_ref
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|c| c.starts_with("ftlist "))
                    .count()
                    == 1
                {
                    inner.handle_command_lines(
                        &format!(
                            "notifyfiletransferlist clid=3 path=\\/ name=up.bin size=100 sizedone=40 clientftfid=1 serverftfid=8 sender=1 status=1 current_speed=50 average_speed=40 runtime=3\n\
                             error id=0 msg=ok return_code={rc}"
                        ),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "error id=1281 msg=database\\sempty\\sresult\\sset return_code={rc}"
                        ),
                        &sender,
                    );
                }
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    // 1. list_files filters mismatched cid and falls back to [] on 1281.
    let entries = client
        .list_files(
            5,
            "/",
            &FileOptions {
                password: Some("pw".into()),
                timeout_ms: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(entries.len(), 2);
    assert!(entries[0].is_directory);
    assert_eq!(entries[0].name, "docs");
    assert!(!entries[1].is_directory);
    assert_eq!(entries[1].size, 12);
    assert_eq!(entries[1].modified_at_ms, Some(1_700_000_000_123));
    assert!(
        client
            .list_files(99, "/", &FileOptions::default())
            .await
            .unwrap()
            .is_empty()
    );

    // 2. list_files_recursive respects DFS order, path joining, max_depth=2, and rejects 0.
    let shallow = client
        .list_files_recursive(
            5,
            "/",
            &FileTreeOptions {
                max_depth: Some(2),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    let shallow_paths: Vec<&str> = shallow.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(
        shallow_paths,
        vec!["/docs", "/docs/sub", "/docs/a.md", "/root.txt"]
    );

    let deep = client
        .list_files_recursive(5, "/", &FileTreeOptions::default())
        .await
        .unwrap();
    let deep_paths: Vec<&str> = deep.iter().map(|e| e.path.as_str()).collect();
    assert_eq!(
        deep_paths,
        vec![
            "/docs",
            "/docs/sub",
            "/docs/sub/deep.bin",
            "/docs/a.md",
            "/root.txt"
        ]
    );
    assert!(
        client
            .list_files_recursive(
                5,
                "/",
                &FileTreeOptions {
                    max_depth: Some(0),
                    ..Default::default()
                },
            )
            .await
            .is_err()
    );

    // 3. get_file_info & batch get_file_infos.
    let single = client
        .get_file_info(5, "root.txt", &FileOptions::default())
        .await
        .unwrap();
    assert_eq!(single.size, 12);
    assert_eq!(single.modified_at_ms, Some(1_700_000_000_123));

    let batch = client
        .get_file_infos(
            5,
            &["a.txt".into(), "/b.txt".into()],
            &FileOptions::default(),
        )
        .await
        .unwrap();
    assert_eq!(batch.len(), 2);
    assert_eq!(batch[0].size, 10);
    assert_eq!(batch[1].size, 20);
    assert!(
        client
            .get_file_infos(5, &[], &FileOptions::default())
            .await
            .unwrap()
            .is_empty()
    );

    // 4. create_directory, rename_file (cross-channel), delete_file, stop_file_transfer, list_active_transfers.
    client
        .create_directory(
            5,
            "dir",
            &FileOptions {
                password: Some("pw".into()),
                timeout_ms: None,
            },
        )
        .await
        .unwrap();
    client
        .rename_file(
            5,
            "a.txt",
            "b.txt",
            &FileRenameOptions {
                password: Some("srcpw".into()),
                target_channel_id: Some(7),
                target_channel_password: Some("dstpw".into()),
                timeout_ms: None,
            },
        )
        .await
        .unwrap();
    client
        .delete_file(
            5,
            &["a.txt".into(), "/b.txt".into()],
            &FileOptions {
                password: Some("pw".into()),
                timeout_ms: None,
            },
        )
        .await
        .unwrap();
    client
        .stop_file_transfer(
            8,
            &FileTransferStopOptions {
                remove_partial_file: true,
                timeout_ms: None,
            },
        )
        .await
        .unwrap();
    let active = client.list_active_transfers().await.unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].server_file_transfer_id, 8);
    assert_eq!(active[0].runtime_ms, 3000);
    assert!(client.list_active_transfers().await.unwrap().is_empty());

    let log = sent.lock().unwrap();
    assert!(
        log.iter()
            .any(|c| c.starts_with("ftrenamefile ") && c.contains("tcid=7") && c.contains("tcpw="))
    );
    assert!(
        log.iter()
            .any(|c| c.starts_with("ftstop serverftfid=8 delete=1"))
    );
}

#[tokio::test]
async fn batch3_one_stop_upload_download_resume_cleanup_and_host_backfill() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "ft-bot".into(),
        ClientOptions::default(),
    );
    assert_eq!(client.address(), "127.0.0.1:9987");
    assert_eq!(client.remote_host(), None);
    // Disconnected client must not fall back to raw address() for file transfers.
    assert!(matches!(
        crate::file::classic::transfer::resolve_transfer_host(&client, None, Some("0.0.0.0")),
        Err(Error::FileTransfer(_))
    ));
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.connected_host = Some("127.0.0.1".into());
        inner.cmd_track.signal_welcome_complete();
    }
    assert_eq!(client.remote_host().as_deref(), Some("127.0.0.1"));

    // Spawn a local TCP mock transfer server accepting upload (resume seekpos=5) and download (seekpos=4).
    let up_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let up_port = up_listener.local_addr().unwrap().port();
    let up_server = tokio::spawn(async move {
        let (mut sock, _) = up_listener.accept().await.unwrap();
        let mut buf = vec![0u8; 8 + 6]; // "up-key00" (8) + " world" (6)
        sock.read_exact(&mut buf).await.unwrap();
        buf
    });

    let dn_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let dn_port = dn_listener.local_addr().unwrap().port();
    let dn_server = tokio::spawn(async move {
        let (mut sock, _) = dn_listener.accept().await.unwrap();
        let mut key = [0u8; 8];
        sock.read_exact(&mut key).await.unwrap();
        assert_eq!(&key, b"dn-key00");
        sock.write_all(b"o world").await.unwrap();
    });

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_ref = Arc::clone(&sent);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().unwrap().create_packet_sender());
    client.inner.lock().unwrap().mock_transport = true;
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        let sent_ref = Arc::clone(&sent_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        Box::pin(async move {
            sent_ref.lock().unwrap().push(cmd.clone());
            let parsed = crate::core::command::parse_command(&cmd).unwrap();
            let rc = parsed
                .params
                .get("return_code")
                .cloned()
                .unwrap_or_default();
            let mut inner = inner_ref.lock().unwrap();
            if cmd.starts_with("ftinitupload ") {
                let cftid = parsed
                    .params
                    .get("clientftfid")
                    .cloned()
                    .unwrap_or_default();
                let name = parsed.params.get("name").cloned().unwrap_or_default();
                let port = if name == "/unreachable.bin" {
                    1
                } else {
                    up_port
                };
                // Server reports wildcard ip=0.0.0.0 -> client must auto-fill client.remote_host() ("127.0.0.1").
                inner.handle_command_lines(
                    &format!(
                        "error id=0 msg=ok return_code={rc}\n\
                         notifystartupload clientftfid={cftid} serverftfid=15 ftkey=up-key00 port={port} seekpos=5 ip=0.0.0.0"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("ftgetfileinfo ") {
                inner.handle_command_lines(
                    &format!(
                        "notifyfileinfo cid=2 name=\\/resume.txt size=11 datetime=1700000000\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("ftinitdownload ") {
                let cftid = parsed
                    .params
                    .get("clientftfid")
                    .cloned()
                    .unwrap_or_default();
                let name = parsed.params.get("name").cloned().unwrap_or_default();
                let size = if name == "/huge.bin" { 10_000 } else { 11 };
                // Server reports wildcard ip=:: -> client must auto-fill client.remote_host() ("127.0.0.1").
                inner.handle_command_lines(
                    &format!(
                        "error id=0 msg=ok return_code={rc}\n\
                         notifystartdownload clientftfid={cftid} serverftfid=22 ftkey=dn-key00 port={dn_port} size={size} ip=::"
                    ),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    // 1. One-stop resumed upload with auto-filled host & size verification.
    client
        .upload_file(
            2,
            "resume.txt",
            b"hello world",
            &crate::UploadFileOptions {
                resume: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(up_server.await.unwrap(), b"up-key00 world");

    // 2. One-stop resumed download with auto-filled host.
    let downloaded = client
        .download_file(
            2,
            "resume.txt",
            &crate::DownloadFileOptions {
                seek_position: 4,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(downloaded, b"o world");
    dn_server.await.unwrap();

    // 3. Oversized download is rejected before dialing and sends ftstop cleanup (also verified via FileTransfer handle).
    let ft = crate::FileTransfer::new(
        &client,
        crate::FileTransferDefaults {
            max_size: Some(64),
            ..Default::default()
        },
    );
    let err = ft
        .download(2, "huge.bin", &crate::DownloadFileOptions::default())
        .await
        .expect_err("oversized download must fail");
    assert!(matches!(err, Error::FileTransfer(_)));

    // 4. Dial failure triggers best-effort ftstop cleanup.
    let dial_err = client
        .upload_file(
            2,
            "unreachable.bin",
            b"hello world",
            &crate::UploadFileOptions::default(),
        )
        .await
        .expect_err("closed port must fail");
    assert!(matches!(dial_err, Error::FileTransfer(_)));

    let cmds = sent.lock().unwrap();
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("ftstop serverftfid=22 delete=0"))
    );
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("ftstop serverftfid=15 delete=0"))
    );
}

#[tokio::test]
async fn batch3_icons_and_avatars_end_to_end_with_optional_host() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "media-bot".into(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.connected_host = Some("127.0.0.1".into());
        inner.cmd_track.signal_welcome_complete();
    }

    let icon_bytes = b"\x89PNG-icon-payload";
    let expected_icon_id = crate::icon_id_of(icon_bytes);
    let expected_icon_name = crate::classic_icon_path(expected_icon_id);

    let avatar_bytes = b"avatar-img-bytes";
    let expected_avatar_stored = crate::classic_avatar_path(&client.uid()).unwrap();

    let up_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let up_port = up_listener.local_addr().unwrap().port();
    let up_task = tokio::spawn(async move {
        // Accept two uploads: icon then avatar.
        let mut received = Vec::new();
        for expected_len in [8 + icon_bytes.len(), 8 + avatar_bytes.len()] {
            let (mut sock, _) = up_listener.accept().await.unwrap();
            let mut buf = vec![0u8; expected_len];
            sock.read_exact(&mut buf).await.unwrap();
            received.push(buf);
        }
        received
    });

    let dn_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let dn_port = dn_listener.local_addr().unwrap().port();
    let dn_task = tokio::spawn(async move {
        let (mut sock, _) = dn_listener.accept().await.unwrap();
        let mut key = [0u8; 8];
        sock.read_exact(&mut key).await.unwrap();
        sock.write_all(icon_bytes).await.unwrap();
    });

    let sent = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_ref = Arc::clone(&sent);
    let inner_ref = Arc::clone(&client.inner);
    let sender = Arc::new(client.handler.lock().unwrap().create_packet_sender());
    let icon_name_for_mock = expected_icon_name.clone();
    let avatar_name_for_mock = expected_avatar_stored.clone();
    client.inner.lock().unwrap().mock_transport = true;
    *client.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        let sent_ref = Arc::clone(&sent_ref);
        let inner_ref = Arc::clone(&inner_ref);
        let sender = Arc::clone(&sender);
        let icon_name_for_mock = icon_name_for_mock.clone();
        let avatar_name_for_mock = avatar_name_for_mock.clone();
        Box::pin(async move {
            sent_ref.lock().unwrap().push(cmd.clone());
            let parsed = crate::core::command::parse_command(&cmd).unwrap();
            let rc = parsed
                .params
                .get("return_code")
                .cloned()
                .unwrap_or_default();
            let mut inner = inner_ref.lock().unwrap();
            if cmd.starts_with("ftinitupload ") {
                let cftid = parsed
                    .params
                    .get("clientftfid")
                    .cloned()
                    .unwrap_or_default();
                inner.handle_command_lines(
                    &format!(
                        "error id=0 msg=ok return_code={rc}\n\
                         notifystartupload clientftfid={cftid} serverftfid=31 ftkey=medkey01 port={up_port} seekpos=0"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("ftgetfileinfo ") {
                let name = parsed.params.get("name").cloned().unwrap_or_default();
                let size = if name == icon_name_for_mock {
                    icon_bytes.len()
                } else {
                    assert_eq!(name, avatar_name_for_mock);
                    avatar_bytes.len()
                };
                let esc_name = crate::core::command::escape(&name).0;
                inner.handle_command_lines(
                    &format!(
                        "notifyfileinfo cid=0 name={esc_name} size={size} datetime=1700000000\n\
                         error id=0 msg=ok return_code={rc}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("ftinitdownload ") {
                let cftid = parsed
                    .params
                    .get("clientftfid")
                    .cloned()
                    .unwrap_or_default();
                let name = parsed.params.get("name").cloned().unwrap_or_default();
                if name == "/icon_777" {
                    inner.handle_command_lines(
                        &format!(
                            "error id=0 msg=ok return_code={rc}\n\
                             notifystatusfiletransfer clientftfid={cftid} status=2051 msg=file\\snot\\sfound"
                        ),
                        &sender,
                    );
                } else {
                    inner.handle_command_lines(
                        &format!(
                            "error id=0 msg=ok return_code={rc}\n\
                             notifystartdownload clientftfid={cftid} serverftfid=32 ftkey=medkey02 port={dn_port} size={}",
                            icon_bytes.len()
                        ),
                        &sender,
                    );
                }
            } else if cmd.starts_with("ftdeletefile ") && cmd.contains("name=\\/avatar_") {
                inner.handle_command_lines(
                    &format!("error id=2054 msg=invalid\\sfile\\spath return_code={rc}"),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    // 1. upload_icon (auto-host) + size cap refusal + download_icon (found & missing 2051 -> None) + remove_icon.
    let too_big = client
        .upload_icon(
            icon_bytes,
            &crate::AvatarTransferOptions {
                max_size: Some(4),
                ..Default::default()
            },
        )
        .await
        .expect_err("over max_size icon must be refused locally");
    assert!(matches!(too_big, Error::FileTransfer(_)));

    let uploaded_id = client
        .upload_icon(icon_bytes, &crate::AvatarTransferOptions::default())
        .await
        .unwrap();
    assert_eq!(uploaded_id, expected_icon_id);

    let fetched_icon = client
        .download_icon(expected_icon_id, &crate::AvatarTransferOptions::default())
        .await
        .unwrap();
    assert_eq!(fetched_icon.as_deref(), Some(icon_bytes.as_slice()));
    dn_task.await.unwrap();

    assert_eq!(
        client
            .download_icon(777, &crate::AvatarTransferOptions::default())
            .await
            .unwrap(),
        None
    );
    client.remove_icon(expected_icon_id).await.unwrap();

    // 2. All 5 icon binding commands (set + clear).
    client.set_server_icon(Some(3_009_859_579)).await.unwrap();
    client
        .set_channel_icon(2, Some(3_009_859_579))
        .await
        .unwrap();
    client.set_channel_icon(2, None).await.unwrap();
    client
        .set_server_group_icon(6, Some(3_009_859_579))
        .await
        .unwrap();
    client.set_channel_group_icon(8, Some(42)).await.unwrap();
    client
        .set_client_icon(19, Some(3_009_859_579))
        .await
        .unwrap();
    client.set_client_icon(19, Some(0)).await.unwrap();

    // 3. upload_avatar (auto-host + auto-uid) & remove_avatar (2054 -> false).
    let md5 = client
        .upload_avatar(avatar_bytes, &crate::AvatarTransferOptions::default())
        .await
        .unwrap();
    assert_eq!(md5.len(), 32);
    assert!(!client.remove_avatar().await.unwrap());

    let uploaded_payloads = up_task.await.unwrap();
    assert_eq!(&uploaded_payloads[0][8..], icon_bytes);
    assert_eq!(&uploaded_payloads[1][8..], avatar_bytes);

    let cmds = sent.lock().unwrap();
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("serveredit virtualserver_icon_id=3009859579"))
    );
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("channeladdperm cid=2 permsid=i_icon_id permvalue=-1285107717"))
    );
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("channeldelperm cid=2 permsid=i_icon_id"))
    );
    assert!(cmds.iter().any(|c| c.starts_with(
        "servergroupaddperm sgid=6 permsid=i_icon_id permvalue=-1285107717 permnegated=0 permskip=0"
    )));
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("channelgroupaddperm cgid=8 permsid=i_icon_id permvalue=42"))
    );
    assert!(cmds.iter().any(|c| c.starts_with(
        "clientaddperm cldbid=19 permsid=i_icon_id permvalue=-1285107717 permskip=0"
    )));
    assert!(
        cmds.iter()
            .any(|c| c.starts_with("clientdelperm cldbid=19 permsid=i_icon_id"))
    );
    assert!(
        cmds.iter()
            .any(|c| c.starts_with(&format!("clientupdate client_flag_avatar={md5}")))
    );
}
