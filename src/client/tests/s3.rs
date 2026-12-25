//! TeamSpeak 6 S3 presigned file, avatar, and icon end-to-end tests.

use super::super::*;

#[tokio::test]
async fn batch3_s3_presigned_suite_end_to_end_against_loopback_http() {
    use base64::Engine as _;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    // 1. Server without "s3" capability rejects every S3 call before sending any command.
    let no_s3 = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "no-s3".into(),
        ClientOptions::default(),
    );
    let sent_no_s3 = Arc::new(Mutex::new(Vec::<String>::new()));
    let sent_no_s3_ref = Arc::clone(&sent_no_s3);
    no_s3.inner.lock().unwrap().mock_transport = true;
    *no_s3.final_cmd_handler.lock().unwrap() = Arc::new(move |cmd: String| {
        sent_no_s3_ref.lock().unwrap().push(cmd);
        Box::pin(async { Ok(()) })
    });
    assert!(matches!(
        no_s3.list_s3_files(1, &S3FileOptions::default()).await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .init_s3_file_upload(1, "/a", 1, &S3FileOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .init_s3_file_download(1, "/a", &S3FileOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .delete_s3_file(1, &["/a".into()], &S3FileOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .rename_s3_file(1, "/a", "/b", &S3FileOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .upload_s3_avatar(b"img", &crate::S3AvatarOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(matches!(
        no_s3
            .download_s3_icon(1, &crate::S3AvatarOptions::default())
            .await,
        Err(Error::S3Unsupported(_))
    ));
    assert!(sent_no_s3.lock().unwrap().is_empty());

    // 2. Full TS6 S3 mock + loopback HTTP storage server.
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let http_port = listener.local_addr().unwrap().port();
    let storage_map = Arc::new(Mutex::new(HashMap::<String, Vec<u8>>::new()));
    let storage_for_http = Arc::clone(&storage_map);
    let http_task = tokio::spawn(async move {
        loop {
            let Ok((mut sock, _)) = listener.accept().await else {
                break;
            };
            let store = Arc::clone(&storage_for_http);
            tokio::spawn(async move {
                let mut req_buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let mut content_len = 0usize;
                let mut header_end = None;
                loop {
                    let n = match sock.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => n,
                    };
                    req_buf.extend_from_slice(&tmp[..n]);
                    if header_end.is_none()
                        && let Some(pos) = req_buf.windows(4).position(|w| w == b"\r\n\r\n")
                    {
                        header_end = Some(pos + 4);
                        let headers = String::from_utf8_lossy(&req_buf[..pos]);
                        for line in headers.lines() {
                            if let Some((k, v)) = line.split_once(':')
                                && k.eq_ignore_ascii_case("content-length")
                            {
                                content_len = v.trim().parse::<usize>().unwrap_or(0);
                            }
                        }
                    }
                    if let Some(end) = header_end
                        && req_buf.len() >= end + content_len
                    {
                        break;
                    }
                }
                let Some(end) = header_end else { return };
                let head = String::from_utf8_lossy(&req_buf[..end]);
                let first_line = head.lines().next().unwrap_or("");
                let mut parts = first_line.split_whitespace();
                let method = parts.next().unwrap_or("");
                let raw_target = parts.next().unwrap_or("/");
                let path_only = raw_target
                    .split('?')
                    .next()
                    .unwrap_or(raw_target)
                    .to_string();
                let body = req_buf[end..end + content_len].to_vec();

                if method == "PUT" {
                    store.lock().unwrap().insert(path_only, body);
                    let _ = sock
                        .write_all(
                            b"HTTP/1.1 200 OK\r\nETag: \"etag-ok\"\r\nContent-Length: 0\r\n\r\n",
                        )
                        .await;
                } else if method == "GET" {
                    let maybe = store.lock().unwrap().get(&path_only).cloned();
                    match maybe {
                        Some(data) => {
                            let resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n",
                                data.len()
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                            let _ = sock.write_all(&data).await;
                        }
                        None => {
                            let xml = "<Error><Code>NoSuchKey</Code></Error>";
                            let resp = format!(
                                "HTTP/1.1 404 Not Found\r\nContent-Length: {}\r\n\r\n{xml}",
                                xml.len()
                            );
                            let _ = sock.write_all(resp.as_bytes()).await;
                        }
                    }
                }
                let _ = sock.shutdown().await;
            });
        }
    });

    let client = Client::new(
        crate::client::crypto::generate_identity(0),
        "127.0.0.1:9987".into(),
        "s3-bot".into(),
        ClientOptions::default(),
    );
    {
        let mut inner = client.inner.lock().unwrap();
        inner.crypt.crypto_init_complete = true;
        inner.status = ClientStatus::Connected;
        inner.capabilities = crate::parse_server_capabilities(&HashMap::from([
            ("virtualserver_version".into(), "6.0.0-beta13.1".into()),
            (
                "virtualserver_capability_extensions".into(),
                "FILETIME, s3".into(),
            ),
        ]));
        inner.cmd_track.signal_welcome_complete();
    }
    assert!(client.server_capabilities().supports_s3());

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
            let rows = crate::core::helpers::split_command_rows(&cmd);
            let parsed_last = crate::core::command::parse_command(rows.last().unwrap()).unwrap();
            let rc = parsed_last
                .params
                .get("return_code")
                .cloned()
                .unwrap_or_default();
            let mut inner = inner_ref.lock().unwrap();
            if cmd.starts_with("s3ft_getpresignedurl ") {
                let key = parsed_last.params.get("key").cloned().unwrap_or_default();
                let url = format!("http://127.0.0.1:{http_port}{key}?sig=secret");
                let esc_key = crate::core::command::escape(&key).0;
                let esc_url = crate::core::command::escape(&url).0;
                inner.handle_command_lines(
                    &format!(
                        "error id=0 msg=ok return_code={rc}\n\
                         notify_presigned_urls return_code={rc}|key={esc_key} url={esc_url}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("s3ft_upload_done_notification ") {
                inner.handle_command_lines(
                    &format!("notify_s3ft_upload_done return_code={rc} success=1"),
                    &sender,
                );
            } else if cmd.starts_with("s3ft_list_files ") {
                let json = r#"{"contents":[{"key":"docs/a.txt","last_modified":"2026-06-01T00:00:00Z","size":11}]}"#;
                let b64 = base64::engine::general_purpose::STANDARD.encode(json.as_bytes());
                let esc_b64 = crate::core::command::escape(&b64).0;
                inner.handle_command_lines(
                    &format!(
                        "error id=0 msg=ok return_code={rc}\n\
                         notify_s3ft_file_list return_code={rc} b64_json={esc_b64}"
                    ),
                    &sender,
                );
            } else if cmd.starts_with("s3ft_deletefile ") || cmd.starts_with("s3ft_deletefiles ") {
                let success = if cmd.contains("fail.txt") { "0" } else { "1" };
                inner.handle_command_lines(
                    &format!("notify_s3ft_delete return_code={rc} success={success}"),
                    &sender,
                );
            } else if cmd.starts_with("s3ft_renamefile ") || cmd.starts_with("s3ft_renamefiles ") {
                let success = if cmd.contains("bad.txt") { "0" } else { "1" };
                inner.handle_command_lines(
                    &format!("notify_s3ft_rename return_code={rc} success={success}"),
                    &sender,
                );
            } else {
                inner.handle_command_lines(&format!("error id=0 msg=ok return_code={rc}"), &sender);
            }
            Ok(())
        })
    });

    let allow_http_transfer = crate::S3TransferOptions {
        allow_insecure_http: Some(true),
        ..Default::default()
    };
    let allow_http_upload = crate::UploadS3FileOptions {
        transfer: allow_http_transfer.clone(),
        ..Default::default()
    };
    let allow_http_download = crate::DownloadS3FileOptions {
        transfer: allow_http_transfer.clone(),
        ..Default::default()
    };
    let allow_http_avatar = crate::S3AvatarOptions {
        transfer: allow_http_transfer.clone(),
        ..Default::default()
    };

    // Default options refuse http: presigned URLs from the mock server.
    assert!(matches!(
        client
            .upload_s3_file(
                1,
                "docs/a.txt",
                b"hello world",
                &crate::UploadS3FileOptions::default(),
            )
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Upload,
            status: None,
            ..
        }))
    ));

    // Upload + list + download + seek download + writer download.
    client
        .upload_s3_file(1, "docs/a.txt", b"hello world", &allow_http_upload)
        .await
        .unwrap();

    let listed = client
        .list_s3_files(1, &S3FileOptions::default())
        .await
        .unwrap();
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].path, "/docs/a.txt");
    assert_eq!(listed[0].size, 11);

    let full_dl = client
        .download_s3_file(1, "docs/a.txt", &allow_http_download)
        .await
        .unwrap();
    assert_eq!(full_dl, b"hello world");

    // 200 OK fallback skipping first 6 bytes when seek_position=6.
    let tail_dl = client
        .download_s3_file(
            1,
            "docs/a.txt",
            &crate::DownloadS3FileOptions {
                seek_position: 6,
                transfer: allow_http_transfer.clone(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(tail_dl, b"world");

    // max_size cap refuses before buffering full body with Error::S3Transfer(Download).
    assert!(matches!(
        client
            .download_s3_file(
                1,
                "docs/a.txt",
                &crate::DownloadS3FileOptions {
                    max_size: Some(4),
                    transfer: allow_http_transfer.clone(),
                    ..Default::default()
                },
            )
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Download,
            status: None,
            ..
        }))
    ));

    // Delete single + batch + failure.
    client
        .delete_s3_file(1, &["docs/a.txt".into()], &S3FileOptions::default())
        .await
        .unwrap();
    client
        .delete_s3_file(
            1,
            &["docs/a.txt".into(), "docs/b.txt".into()],
            &S3FileOptions::default(),
        )
        .await
        .unwrap();
    assert!(matches!(
        client
            .delete_s3_file(1, &["fail.txt".into()], &S3FileOptions::default())
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Delete,
            ..
        }))
    ));

    // Rename single + batch + failure.
    client
        .rename_s3_file(1, "a.txt", "b.txt", &S3FileOptions::default())
        .await
        .unwrap();
    client
        .rename_s3_files(
            1,
            &[S3FileRename {
                old_path: "a.txt".into(),
                new_path: "b.txt".into(),
            }],
            &S3FileOptions::default(),
        )
        .await
        .unwrap();
    assert!(matches!(
        client
            .rename_s3_file(1, "bad.txt", "b.txt", &S3FileOptions::default())
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Rename,
            ..
        }))
    ));

    // All 6 S3 avatar & icon functions (including TS6 /icons/icon_<id> object path).
    let av_md5 = client
        .upload_s3_avatar(b"s3-avatar", &allow_http_avatar)
        .await
        .unwrap();
    assert_eq!(av_md5.len(), 32);
    let av_bytes = client
        .download_s3_avatar(&client.uid(), &allow_http_avatar)
        .await
        .unwrap();
    assert_eq!(av_bytes.as_deref(), Some(b"s3-avatar".as_slice()));
    client.remove_s3_avatar(&allow_http_avatar).await.unwrap();

    let ico_id = client
        .upload_s3_icon(b"s3-icon", &allow_http_avatar)
        .await
        .unwrap();
    assert_eq!(ico_id, crate::icon_id_of(b"s3-icon"));
    let expected_s3_icon = crate::s3_icon_path(ico_id);
    assert_eq!(expected_s3_icon, format!("/icons/icon_{ico_id}"));
    assert!(
        storage_map.lock().unwrap().contains_key(&expected_s3_icon),
        "S3 icon must be uploaded to /icons/icon_<id>"
    );
    assert_eq!(
        client
            .download_s3_icon(ico_id, &allow_http_avatar)
            .await
            .unwrap()
            .as_deref(),
        Some(b"s3-icon".as_slice())
    );
    // 404 turns into Ok(None) for download_s3_icon (including icon_id 0).
    assert_eq!(
        client
            .download_s3_icon(999_999, &allow_http_avatar)
            .await
            .unwrap(),
        None
    );
    assert_eq!(
        client
            .download_s3_icon(0, &allow_http_avatar)
            .await
            .unwrap(),
        None
    );

    // S3Files bound handle inherits allow_insecure_http + max_size defaults and allows per-call override.
    let s3_handle = crate::S3Files::new(
        &client,
        crate::S3Defaults {
            allow_insecure_http: Some(true),
            max_size: Some(4),
            ..Default::default()
        },
    );
    // Per-call allow_insecure_http: Some(false) tightens a Some(true) handle default.
    assert!(matches!(
        s3_handle
            .download(
                1,
                "docs/a.txt",
                &crate::DownloadS3FileOptions {
                    transfer: crate::S3TransferOptions {
                        allow_insecure_http: Some(false),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Download,
            status: None,
            ..
        }))
    ));
    // defaults.max_size applies to S3Files::download_icon and S3Files::download_avatar.
    assert!(matches!(
        s3_handle
            .download_icon(ico_id, &crate::S3AvatarOptions::default())
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Download,
            status: None,
            ..
        }))
    ));
    assert!(matches!(
        s3_handle
            .download_avatar(&client.uid(), &crate::S3AvatarOptions::default())
            .await,
        Err(Error::S3Transfer(crate::S3TransferError {
            stage: crate::S3TransferStage::Download,
            status: None,
            ..
        }))
    ));

    client
        .remove_s3_icon(ico_id, &S3FileOptions::default())
        .await
        .unwrap();
    let esc_s3_icon = crate::core::command::escape(&expected_s3_icon).0;
    assert!(
        sent.lock()
            .unwrap()
            .iter()
            .any(|c| c.starts_with("s3ft_deletefile ") && c.contains(&format!("key={esc_s3_icon}")))
    );

    http_task.abort();
}
