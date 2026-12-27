//! Avatar file naming, upload, download, and removal APIs
//! — mirrors `teamspeak-js/src/core/api/avatars.ts` and `teamspeak-js/src/client/api/avatars.ts`.

use std::time::Instant;

use base64::Engine as _;
use md5::{Digest, Md5};

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::core::command::{CommandOptions, build_command_ordered};
use crate::core::types::{FileDownloadOptions, FileOptions, FileUploadOptions};
use crate::file::classic::transfer::{
    DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES, FileTransferOptions, bytes_to_move, check_aborted,
    download_file_data_internal, resolve_transfer_host, upload_file_data_internal,
};

use crate::file::classic::commands::{
    DIAL_CLEANUP_WINDOW, best_effort_stop_transfer, delete_file, init_file_download_with_signal,
    init_file_upload_with_signal, verify_stored_file,
};

/// Options for classic TCP avatar and icon transfers.
#[derive(Debug, Clone, Default)]
pub struct AvatarTransferOptions {
    /// Optional explicit transfer host; when `None` (or empty/wildcard), automatically
    /// falls back to server-advertised `ip` or `client.remote_host()`.
    pub host: Option<String>,
    /// Maximum bytes allowed in memory for downloads (defaults to 256 MiB), or optional
    /// client-side size cap when uploading an icon.
    pub max_size: Option<usize>,
    /// Optional explicit UID override for [`upload_avatar`] verification; defaults to `client.uid()`.
    pub uid: Option<String>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Underlying TCP transfer options (idle timeout, abort signal, progress callback, custom connector).
    pub transfer: FileTransferOptions,
}

/// Lowercase hex MD5 digest helper shared by classic and S3 avatar uploads.
pub(crate) fn md5_hex(data: &[u8]) -> String {
    let mut hasher = Md5::new();
    hasher.update(data);
    format!("{:x}", hasher.finalize())
}

/// Bare avatar file name mapping decoded client UID bytes to `avatar_<a-p>` (no leading `/`),
/// matching `teamspeak-js` `avatarFileName`.
pub fn avatar_file_name(uid: &str) -> Result<String, Error> {
    if uid.is_empty() {
        return Err(Error::FileTransfer("a unique id is base64 text".into()));
    }
    let eq_count = uid.bytes().rev().take_while(|&b| b == b'=').count();
    let body = &uid[..uid.len() - eq_count];
    if body.is_empty()
        || eq_count > 2
        || !body
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'+' || b == b'/')
    {
        return Err(Error::FileTransfer("a unique id is base64 text".into()));
    }
    let bytes = if eq_count == 0 {
        base64::engine::general_purpose::STANDARD_NO_PAD.decode(body)
    } else {
        base64::engine::general_purpose::STANDARD.decode(uid)
    }
    .map_err(|_| Error::FileTransfer("a unique id is base64 text".into()))?;
    let mut name = String::with_capacity("avatar_".len() + bytes.len() * 2);
    name.push_str("avatar_");
    for byte in bytes {
        name.push((b'a' + (byte >> 4)) as char);
        name.push((b'a' + (byte & 0x0f)) as char);
    }
    Ok(name)
}

/// Channel-0 classic file transfer path for a client avatar: `/<avatar_file_name(uid)>`.
pub fn classic_avatar_path(uid: &str) -> Result<String, Error> {
    Ok(format!("/{}", avatar_file_name(uid)?))
}

pub(crate) fn is_missing_file_error(err: &Error) -> bool {
    err.is_server_error_code(ErrorCode::FileNotFound)
        || err.is_server_error_code(ErrorCode::FileInvalidPath)
}

/// Shared channel-0 optional download helper used by both avatars and icons.
///
/// Turns `2051` (`FileNotFound`, TS6) and `2054` (`FileInvalidPath`, TS3) into `Ok(None)`.
pub(crate) async fn download_channel_zero_optional(
    client: &Client,
    file_name: &str,
    options: &AvatarTransferOptions,
) -> Result<Option<Vec<u8>>, Error> {
    check_aborted(options.transfer.signal.as_ref())?;
    let pre_host = resolve_transfer_host(client, options.host.as_deref(), None)?;
    let max_size = options
        .max_size
        .unwrap_or(DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES);
    let init_opts = FileDownloadOptions {
        password: None,
        seek_position: 0,
        timeout_ms: options.timeout_ms,
    };
    let info = match init_file_download_with_signal(
        client,
        0,
        file_name,
        &init_opts,
        options.transfer.signal.as_ref(),
    )
    .await
    {
        Ok(info) => info,
        Err(err) if is_missing_file_error(&err) => return Ok(None),
        Err(err) => return Err(err),
    };
    let negotiated_at = Instant::now();

    let wanted = match bytes_to_move(info.size, info.seek_position) {
        Ok(w) => w,
        Err(err) => {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
            return Err(err);
        }
    };
    if wanted > max_size as u64 {
        best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
        return Err(Error::FileTransfer(format!(
            "the download is {wanted} bytes, over the {max_size} bytes max_size allows in memory"
        )));
    }

    let host = resolve_transfer_host(client, options.host.as_deref(), info.ip.as_deref())
        .unwrap_or(pre_host);

    let mut data = Vec::with_capacity(wanted as usize);
    if let Err(failure) =
        download_file_data_internal(&host, &info, &mut data, &options.transfer).await
    {
        if failure.should_stop_on_server(options.transfer.signal.as_ref())
            && negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW
        {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
        }
        return Err(failure.into_error());
    }
    Ok(Some(data))
}

/// Upload and set the local avatar; returns the lowercase hex MD5 of the uploaded bytes.
///
/// The upload name is always `/avatar_<md5>` (`cid=0, overwrite=1`); the server renames it to `/avatar_<uid>`.
/// An empty `options.host` uses the current connection host; an empty `options.uid` uses `client.uid()`.
pub async fn upload_avatar(
    client: &Client,
    data: &[u8],
    options: &AvatarTransferOptions,
) -> Result<String, Error> {
    check_aborted(options.transfer.signal.as_ref())?;
    if let Some(limit) = options.max_size
        && data.len() > limit
    {
        return Err(Error::FileTransfer(format!(
            "avatar size {} exceeds max_size {limit}",
            data.len()
        )));
    }
    let pre_host = resolve_transfer_host(client, options.host.as_deref(), None)?;
    let uid = options.uid.clone().unwrap_or_else(|| client.uid());
    let stored_name = classic_avatar_path(&uid)?;
    let md5 = md5_hex(data);
    let upload_name = format!("/avatar_{md5}");

    let init_opts = FileUploadOptions {
        password: None,
        overwrite: true,
        resume: false,
        timeout_ms: options.timeout_ms,
    };
    let info = init_file_upload_with_signal(
        client,
        0,
        &upload_name,
        data.len() as u64,
        &init_opts,
        options.transfer.signal.as_ref(),
    )
    .await?;
    let negotiated_at = Instant::now();
    let host = resolve_transfer_host(client, options.host.as_deref(), info.ip.as_deref())
        .unwrap_or(pre_host);

    if let Err(failure) = upload_file_data_internal(&host, &info, data, &options.transfer).await {
        if failure.should_stop_on_server(options.transfer.signal.as_ref())
            && negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW
        {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
        }
        return Err(failure.into_error());
    }

    verify_stored_file(
        client,
        0,
        &stored_name,
        data.len() as u64,
        None,
        options.timeout_ms,
        options.transfer.signal.as_ref(),
    )
    .await?;
    let update_cmd = build_command_ordered("clientupdate", &[("client_flag_avatar", md5.as_str())]);
    client
        .exec_with_options(
            &update_cmd,
            Some(CommandOptions {
                timeout_ms: options.timeout_ms,
                signal: options.transfer.signal.clone(),
                ..Default::default()
            }),
        )
        .await?;
    Ok(md5)
}

/// Download the avatar bytes for a client UID; returns `Ok(None)` when the server has none (errors 2051/2054).
///
/// An empty `options.host` uses the server-reported `ip` or `client.remote_host()`.
pub async fn download_avatar(
    client: &Client,
    uid: &str,
    options: &AvatarTransferOptions,
) -> Result<Option<Vec<u8>>, Error> {
    let file_name = classic_avatar_path(uid)?;
    download_channel_zero_optional(client, &file_name, options).await
}

/// Delete the local avatar (`ftdeletefile cid=0 name=/avatar_`); returns `Ok(false)` when there was none (`2054`).
pub async fn remove_avatar(client: &Client) -> Result<bool, Error> {
    remove_avatar_with_options(client, None).await
}

/// Delete the local avatar with optional [`crate::CommandOptions`].
pub async fn remove_avatar_with_options(
    client: &Client,
    options: Option<&crate::core::command::CommandOptions>,
) -> Result<bool, Error> {
    let res = if let Some(opts) = options {
        let cmd = crate::file::classic::transfer::build_ft_delete_file_with_password(
            0,
            &["/avatar_".to_string()],
            "",
        )
        .expect("single path is non-empty");
        client
            .exec_with_options(&cmd, Some(opts.clone()))
            .await
            .map(|_| ())
    } else {
        delete_file(
            client,
            0,
            &["/avatar_".to_string()],
            &FileOptions::default(),
        )
        .await
    };
    match res {
        Ok(()) => Ok(true),
        Err(err) if err.is_server_error_code(ErrorCode::FileInvalidPath) => Ok(false),
        Err(err) => Err(err),
    }
}

/// Compatibility alias for [`remove_avatar`].
pub async fn delete_avatar(client: &Client) -> Result<bool, Error> {
    remove_avatar(client).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn avatar_file_names_support_ts3_20_bytes_and_ts6_32_bytes() {
        assert_eq!(
            avatar_file_name("KqXRNkJgnzjGFbp0GTCPJN1ODJY=").expect("TS3 UID"),
            "avatar_ckkfnbdgecgajpdimgbflkhebjdaipcenneoamjg"
        );
        assert_eq!(
            avatar_file_name("HYqkXu981igdjfxleVv2aYOmdkdumh2pFrkTSLRHG5k=").expect("TS6 UID"),
            "avatar_bnikkefoophmngcibninpmgfhjflpggjidkghgehgojkbnkjbgljbdeileehbljj"
        );
        assert_eq!(
            classic_avatar_path("KqXRNkJgnzjGFbp0GTCPJN1ODJY=").expect("TS3 UID"),
            "/avatar_ckkfnbdgecgajpdimgbflkhebjdaipcenneoamjg"
        );
        assert_eq!(
            classic_avatar_path("HYqkXu981igdjfxleVv2aYOmdkdumh2pFrkTSLRHG5k=").expect("TS6 UID"),
            "/avatar_bnikkefoophmngcibninpmgfhjflpggjidkghgehgojkbnkjbgljbdeileehbljj"
        );
    }

    #[test]
    fn avatar_md5_is_lowercase_hex() {
        assert_eq!(md5_hex(b"hello"), "5d41402abc4b2a76b9719d911017c592");
    }

    #[test]
    fn missing_avatar_errors_match_2051_and_2054() {
        let error = |id: &str| Error::ServerError {
            id: id.to_string(),
            server_message: "refused".to_string(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        };
        assert!(is_missing_file_error(&error("2054")));
        assert!(is_missing_file_error(&error("2051")));
        assert!(!is_missing_file_error(&error("2568")));
    }

    #[test]
    fn avatar_file_names_reject_invalid_base64_and_support_arbitrary_valid_base64() {
        for invalid_b64 in [
            "",
            "not base64!",
            "=",
            "==",
            "====",
            "abc=d",
            "YQ=",
            "YWI==",
            "YWJj=",
            "YWJj==",
        ] {
            let err = avatar_file_name(invalid_b64).expect_err("invalid base64 should fail");
            assert!(
                matches!(err, Error::FileTransfer(_)),
                "unexpected error for {invalid_b64:?}: {err:?}"
            );
        }

        // Matches JS `avatarFileName`: valid non-empty base64 of any byte length encodes to a-p nibbles.
        assert_eq!(avatar_file_name("YWJjZA==").unwrap(), "avatar_gbgcgdge");
        assert_eq!(
            avatar_file_name("KqXRNkJgnzjGFbp0GTCPJN1ODJY").unwrap(),
            avatar_file_name("KqXRNkJgnzjGFbp0GTCPJN1ODJY=").unwrap()
        );
    }
}
