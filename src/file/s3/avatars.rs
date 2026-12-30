//! TeamSpeak 6 S3 presigned avatar and icon APIs
//! — mirrors `teamspeak-js/src/file/s3/avatars.ts`.

use std::fmt;

use crate::Client;
use crate::Error;
use crate::core::bytes::ByteSource;
use crate::core::command::{CommandOptions, CommandRequest, OnSentCallback};
use crate::core::command_name::CommandName;
use crate::core::errors::S3TransferError;
use crate::core::types::S3FileOptions;

use super::transfer::{
    DownloadS3FileOptions, S3TransferOptions, UploadS3FileOptions, delete_s3_file,
    download_s3_file, upload_s3_file,
};
use crate::core::api::{avatar_file_name, icon_file_name, icon_id_of, md5_hex};

/// Options for TeamSpeak 6 S3 avatar and icon transfers.
#[derive(Clone, Default)]
pub struct S3AvatarOptions {
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when each control command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
    /// Underlying S3 HTTP transfer options (including `signal`, which applies to both commands and HTTP).
    pub transfer: S3TransferOptions,
}

impl fmt::Debug for S3AvatarOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3AvatarOptions")
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .field("transfer", &self.transfer)
            .finish()
    }
}

/// Channel-0 S3 object path for a client's avatar, with leading slash:
/// `/<avatar_file_name(uid)>`.
pub fn s3_avatar_path(uid: &str) -> Result<String, Error> {
    Ok(format!("/{}", avatar_file_name(uid)?))
}

/// Channel-0 S3 object path for an icon, with leading slash:
/// `/icons/<icon_file_name(id)>` (`/icons/icon_<id>`).
///
/// Matches the object layout used by the official TeamSpeak 6 client and the `path`
/// reported by [`super::transfer::list_s3_files`] for channel 0.
pub fn s3_icon_path(icon_id: u32) -> String {
    format!("/icons/{}", icon_file_name(icon_id))
}

pub(crate) async fn download_channel_zero_s3(
    client: &Client,
    path: &str,
    max_size: Option<usize>,
    options: &S3AvatarOptions,
) -> Result<Option<Vec<u8>>, Error> {
    let dl_opts = DownloadS3FileOptions {
        password: None,
        seek_position: 0,
        dest: None,
        max_size,
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
        transfer: options.transfer.clone(),
    };
    match download_s3_file(client, 0, path, dl_opts).await {
        Ok(bytes) => Ok(Some(bytes)),
        Err(Error::S3Transfer(S3TransferError {
            status: Some(404), ..
        })) => Ok(None),
        Err(err) => Err(err),
    }
}

/// Upload `data` as this client's avatar in channel 0's S3 file area (`/<avatar_file_name(uid)>`),
/// confirm the upload, and update `client_flag_avatar` to the lowercase hex MD5.
///
/// Size limits are enforced server-side by `i_client_max_avatar_filesize` (error `2049`).
pub async fn upload_s3_avatar(
    client: &Client,
    data: &[u8],
    options: &S3AvatarOptions,
) -> Result<String, Error> {
    let md5 = md5_hex(data);
    let path = s3_avatar_path(&client.uid())?;
    let up_opts = UploadS3FileOptions {
        password: None,
        size: None,
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
        transfer: options.transfer.clone(),
    };
    upload_s3_file(client, 0, &path, ByteSource::from_slice(data), &up_opts).await?;
    let req =
        CommandRequest::named(CommandName::ClientUpdate).param("client_flag_avatar", md5.as_str());
    client
        .send(
            req,
            Some(CommandOptions {
                signal: options.transfer.signal.clone(),
                timeout_ms: options.timeout_ms,
                on_sent: options.on_sent.clone(),
            }),
        )
        .await?;
    Ok(md5)
}

/// Download the S3 avatar for `uid` from channel 0 (`/<avatar_file_name(uid)>`);
/// returns `Ok(None)` when the storage answers HTTP 404.
pub async fn download_s3_avatar(
    client: &Client,
    uid: &str,
    options: &S3AvatarOptions,
) -> Result<Option<Vec<u8>>, Error> {
    let path = s3_avatar_path(uid)?;
    download_channel_zero_s3(client, &path, None, options).await
}

/// Delete this client's S3 avatar in channel 0 (`/<avatar_file_name(uid)>`) and clear `client_flag_avatar`.
pub async fn remove_s3_avatar(
    client: &Client,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let path = s3_avatar_path(&client.uid())?;
    let file_opts = S3FileOptions {
        password: None,
        signal: options.and_then(|o| o.signal.clone()),
        timeout_ms: options.and_then(|o| o.timeout_ms),
        on_sent: options.and_then(|o| o.on_sent.clone()),
    };
    delete_s3_file(client, 0, &[path], &file_opts).await?;
    let req = CommandRequest::named(CommandName::ClientUpdate).param("client_flag_avatar", "");
    client.send(req, options.cloned()).await.map(|_| ())
}

/// Upload `data` as an icon in channel 0's S3 file area (`/icons/icon_<crc32>`), confirm the upload,
/// and return the unsigned CRC-32 icon ID.
///
/// Requires `b_icon_manage` and enforces `i_max_icon_filesize` server-side (`2049`). When channel 0
/// already lists other files (such as an avatar) and has no `/icons/` entry yet, TeamSpeak 6 also
/// checks `i_ft_directory_create_power` and refuses with `2049` without it.
pub async fn upload_s3_icon(
    client: &Client,
    data: &[u8],
    options: &S3AvatarOptions,
) -> Result<u32, Error> {
    let id = icon_id_of(data);
    let path = s3_icon_path(id);
    let up_opts = UploadS3FileOptions {
        password: None,
        size: None,
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
        transfer: options.transfer.clone(),
    };
    upload_s3_file(client, 0, &path, ByteSource::from_slice(data), &up_opts).await?;
    Ok(id)
}

/// Download an S3 icon from channel 0 (`/icons/icon_<id>`); returns `Ok(None)` on HTTP 404.
pub async fn download_s3_icon(
    client: &Client,
    icon_id: u32,
    options: &S3AvatarOptions,
) -> Result<Option<Vec<u8>>, Error> {
    let path = s3_icon_path(icon_id);
    download_channel_zero_s3(client, &path, None, options).await
}

/// Delete an S3 icon from channel 0 (`/icons/icon_<id>`).
pub async fn remove_s3_icon(
    client: &Client,
    icon_id: u32,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let file_opts = S3FileOptions {
        password: None,
        signal: options.and_then(|o| o.signal.clone()),
        timeout_ms: options.and_then(|o| o.timeout_ms),
        on_sent: options.and_then(|o| o.on_sent.clone()),
    };
    delete_s3_file(client, 0, &[s3_icon_path(icon_id)], &file_opts).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_icon_and_avatar_paths_match_ts6_channel_zero_layout() {
        assert_eq!(s3_icon_path(3_009_859_579), "/icons/icon_3009859579");
        assert_eq!(s3_icon_path(u32::MAX), "/icons/icon_4294967295");
        assert_eq!(
            s3_avatar_path("KqXRNkJgnzjGFbp0GTCPJN1ODJY=").expect("TS3 UID"),
            "/avatar_ckkfnbdgecgajpdimgbflkhebjdaipcenneoamjg"
        );
        assert_eq!(
            s3_avatar_path("HYqkXu981igdjfxleVv2aYOmdkdumh2pFrkTSLRHG5k=").expect("TS6 UID"),
            "/avatar_bnikkefoophmngcibninpmgfhjflpggjidkghgehgojkbnkjbgljbdeileehbljj"
        );
        assert!(s3_avatar_path("").is_err());
        assert!(s3_avatar_path("not base64!").is_err());
    }

    #[tokio::test]
    async fn avatar_and_icon_operations_reject_non_s3_server_before_sending() {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("test identity"),
            "127.0.0.1:9987".into(),
            "no-s3".into(),
            crate::ClientOptions::default(),
        )
        .expect("valid client options");
        let sig = crate::AbortSignal::new();
        sig.abort_with_reason("pre-aborted");
        let opts = S3AvatarOptions {
            transfer: S3TransferOptions {
                signal: Some(sig.clone()),
                ..Default::default()
            },
            ..Default::default()
        };
        let cmd_opts = CommandOptions {
            signal: Some(sig),
            ..Default::default()
        };
        assert!(matches!(
            upload_s3_avatar(&client, b"x", &opts).await,
            Err(Error::S3Unsupported(_))
        ));
        assert!(matches!(
            remove_s3_avatar(&client, Some(&cmd_opts)).await,
            Err(Error::S3Unsupported(_))
        ));
        assert!(matches!(
            upload_s3_icon(&client, b"x", &opts).await,
            Err(Error::S3Unsupported(_))
        ));
        assert!(matches!(
            remove_s3_icon(&client, 1, Some(&cmd_opts)).await,
            Err(Error::S3Unsupported(_))
        ));
    }

    mod avatar_signal_forwarding {
        use super::*;
        use std::collections::{HashMap, VecDeque};
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        use parking_lot::Mutex;

        use crate::core::command::ParamValue;
        use crate::core::types::{AbortSignal, ClientOptions, CommandHandler, CommandMiddleware};
        use crate::file::s3::protocol::S3CommandName;

        type ReplyQueue = Arc<Mutex<VecDeque<Result<Vec<HashMap<String, String>>, Error>>>>;
        type RecordedCalls = Arc<Mutex<Vec<(CommandRequest, Option<u64>, bool)>>>;
        type SendFuture =
            Pin<Box<dyn Future<Output = Result<Vec<HashMap<String, String>>, Error>> + Send>>;

        struct MockS3Middleware {
            replies: ReplyQueue,
            recorded: RecordedCalls,
        }

        impl CommandMiddleware for MockS3Middleware {
            fn wrap(&self, _next: CommandHandler) -> CommandHandler {
                let replies = Arc::clone(&self.replies);
                let recorded = Arc::clone(&self.recorded);
                Arc::new(
                    move |request: CommandRequest, options: Option<CommandOptions>| -> SendFuture {
                        let replies = Arc::clone(&replies);
                        let recorded = Arc::clone(&recorded);
                        Box::pin(async move {
                            if let Some(ref opts) = options
                                && let Some(ref sig) = opts.signal
                                && sig.is_aborted()
                            {
                                return Err(Error::Teamspeak(
                                    sig.reason().unwrap_or_else(|| "aborted".to_string()),
                                ));
                            }
                            let timeout_ms = options.as_ref().and_then(|o| o.timeout_ms);
                            let has_signal = options.as_ref().is_some_and(|o| o.signal.is_some());
                            recorded.lock().push((request, timeout_ms, has_signal));
                            if let Some(ref opts) = options
                                && let Some(ref on_sent) = opts.on_sent
                            {
                                on_sent();
                            }
                            replies.lock().pop_front().unwrap_or_else(|| Ok(Vec::new()))
                        })
                    },
                )
            }
        }

        fn mock_s3_client(
            replies: Vec<Result<Vec<HashMap<String, String>>, Error>>,
        ) -> (Client, RecordedCalls) {
            let recorded: RecordedCalls = Arc::new(Mutex::new(Vec::new()));
            let mw = MockS3Middleware {
                replies: Arc::new(Mutex::new(VecDeque::from(replies))),
                recorded: Arc::clone(&recorded),
            };
            let client = Client::new(
                crate::client::crypto::generate_identity_sync(0).expect("test identity"),
                "127.0.0.1:9987".into(),
                "s3-avatar-test".into(),
                ClientOptions {
                    command_middleware: vec![Box::new(mw)],
                    ..Default::default()
                },
            )
            .expect("valid client options");
            let init_line = "initserver virtualserver_version=6.0.0-beta14 virtualserver_capability_extensions=FILETIME,\\ss3 aclid=1";
            client.inject_test_command_line(1, init_line);
            (client, recorded)
        }

        #[tokio::test]
        async fn remove_s3_avatar_forwards_signal_timeout_and_on_sent_to_both_commands() {
            // 1. Happy path forwards signal, timeout_ms, and on_sent to both delete_s3_file and clientupdate.
            let sent_count = Arc::new(AtomicUsize::new(0));
            let sent_cb = Arc::clone(&sent_count);
            let sig = AbortSignal::new();
            let (client, recorded) = mock_s3_client(vec![
                Ok(vec![HashMap::from([("success".into(), "1".into())])]),
                Ok(vec![]),
            ]);
            let expected_path = s3_avatar_path(&client.uid()).expect("client avatar path");
            let opts = CommandOptions {
                signal: Some(sig),
                timeout_ms: Some(5555),
                on_sent: Some(Arc::new(move || {
                    sent_cb.fetch_add(1, Ordering::SeqCst);
                })),
            };
            remove_s3_avatar(&client, Some(&opts))
                .await
                .expect("remove_s3_avatar ok");

            assert_eq!(sent_count.load(Ordering::SeqCst), 2);
            {
                let calls = recorded.lock();
                assert_eq!(calls.len(), 2);
                assert_eq!(calls[0].0.command, S3CommandName::DeleteFile.as_str());
                assert_eq!(calls[0].1, Some(5555));
                assert!(calls[0].2);
                assert!(
                    calls[0]
                        .0
                        .params
                        .contains(&("key".into(), ParamValue::String(expected_path)))
                );
                assert_eq!(calls[1].0.command, "clientupdate");
                assert_eq!(calls[1].1, Some(5555));
                assert!(calls[1].2);
                assert!(calls[1].0.params.contains(&(
                    "client_flag_avatar".into(),
                    ParamValue::String(String::new())
                )));
            }

            // 2. Pre-aborted signal stops BEFORE delete_s3_file is sent (zero commands sent).
            let aborted = AbortSignal::new();
            aborted.abort_with_reason("stop-before-delete");
            let (client2, recorded2) = mock_s3_client(vec![]);
            let err = remove_s3_avatar(
                &client2,
                Some(&CommandOptions {
                    signal: Some(aborted),
                    ..Default::default()
                }),
            )
            .await
            .expect_err("pre-aborted remove_s3_avatar must fail");
            assert_eq!(err.to_string(), "stop-before-delete");
            assert!(recorded2.lock().is_empty());

            // 3. Aborting right after delete_s3_file stops BEFORE clientupdate is sent.
            let mid_sig = AbortSignal::new();
            let mid_sig_cb = mid_sig.clone();
            let (client3, recorded3) = mock_s3_client(vec![Ok(vec![HashMap::from([(
                "success".into(),
                "1".into(),
            )])])]);
            let err_mid = remove_s3_avatar(
                &client3,
                Some(&CommandOptions {
                    signal: Some(mid_sig),
                    on_sent: Some(Arc::new(move || {
                        mid_sig_cb.abort_with_reason("stop-before-clientupdate");
                    })),
                    ..Default::default()
                }),
            )
            .await
            .expect_err("mid-aborted remove_s3_avatar must fail before clientupdate");
            assert_eq!(err_mid.to_string(), "stop-before-clientupdate");
            assert_eq!(recorded3.lock().len(), 1);
            assert_eq!(
                recorded3.lock()[0].0.command,
                S3CommandName::DeleteFile.as_str()
            );
        }
    }
}
