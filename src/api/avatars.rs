//! Avatar file naming, upload, download, and removal APIs
//! — mirrors `teamspeak-js/src/core/api/avatars.ts` and `teamspeak-js/src/client/api/avatars.ts`.

use std::time::Instant;

use base64::Engine as _;
use md5::{Digest, Md5};

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::transfer::{
    DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES, FileTransferOptions, bytes_to_move,
    download_file_data_internal, resolve_transfer_host, upload_file_data_internal,
};
use crate::types::{ClientUpdateProperties, FileDownloadOptions, FileOptions, FileUploadOptions};

use super::clients::update_client;
use super::files::{
    DIAL_CLEANUP_WINDOW, best_effort_stop_transfer, delete_file, init_file_download,
    init_file_upload, verify_stored_file,
};

/// Options for classic TCP avatar and icon transfers.
#[derive(Debug, Clone, Default)]
pub struct AvatarTransferOptions {
    /// Optional explicit transfer host; when `None` (or empty/wildcard), automatically
    /// falls back to server-advertised `ip` or `client.host()`.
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

/// 头像文件位于频道 0，文件名根据客户端 UID 解码字节映射为 `/avatar_<a-p>`。
///
/// 支持 base64 解码后为 20 字节（TS3 SHA-1）或 32 字节（TS6 SHA-256）的 UID。
pub fn avatar_file_name(uid: &str) -> Result<String, Error> {
    if uid.is_empty() {
        return Err(Error::FileTransfer("invalid base64 UID".into()));
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(uid)
        .map_err(|_| Error::FileTransfer("invalid base64 UID".into()))?;
    if bytes.len() != 20 && bytes.len() != 32 {
        return Err(Error::FileTransfer(format!(
            "invalid avatar UID decoded length {} (expected 20 or 32 bytes)",
            bytes.len()
        )));
    }
    let mut name = String::with_capacity("/avatar_".len() + bytes.len() * 2);
    name.push_str("/avatar_");
    for byte in bytes {
        name.push((b'a' + (byte >> 4)) as char);
        name.push((b'a' + (byte & 0x0f)) as char);
    }
    Ok(name)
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
    let max_size = options.max_size.unwrap_or(DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES);
    let init_opts = FileDownloadOptions {
        password: None,
        seek_position: 0,
        timeout_ms: options.timeout_ms,
    };
    let info = match init_file_download(client, 0, file_name, &init_opts).await {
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

    let host = match resolve_transfer_host(client, options.host.as_deref(), info.ip.as_deref()) {
        Ok(host) => host,
        Err(err) => {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
            return Err(err);
        }
    };

    let mut data = Vec::with_capacity(wanted as usize);
    if let Err(failure) = download_file_data_internal(&host, &info, &mut data, &options.transfer).await
    {
        if failure.should_stop_on_server() && negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
        }
        return Err(failure.into_error());
    }
    Ok(Some(data))
}

/// 上传并设置本端头像，返回上传字节的小写十六进制 MD5。
///
/// 上传名固定为 `/avatar_<md5>`（`cid=0, overwrite=1`），服务器会重命名为 `/avatar_<uid>`；
/// `options.host` 为空时自动使用当前连接主机；`options.uid` 为空时自动使用 `client.uid()`。
pub async fn upload_avatar(
    client: &Client,
    data: &[u8],
    options: &AvatarTransferOptions,
) -> Result<String, Error> {
    if data.is_empty() {
        return Err(Error::FileTransfer("avatar data must not be empty".into()));
    }
    if let Some(limit) = options.max_size
        && data.len() > limit
    {
        return Err(Error::FileTransfer(format!(
            "avatar size {} exceeds max_size {limit}",
            data.len()
        )));
    }
    let uid = options.uid.clone().unwrap_or_else(|| client.uid());
    let stored_name = avatar_file_name(&uid)?;
    let md5 = md5_hex(data);
    let upload_name = format!("/avatar_{md5}");

    let init_opts = FileUploadOptions {
        password: None,
        overwrite: true,
        resume: false,
        timeout_ms: options.timeout_ms,
    };
    let info = init_file_upload(client, 0, &upload_name, data.len() as u64, &init_opts).await?;
    let negotiated_at = Instant::now();

    let host = match resolve_transfer_host(client, options.host.as_deref(), info.ip.as_deref()) {
        Ok(host) => host,
        Err(err) => {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
            return Err(err);
        }
    };

    if let Err(failure) = upload_file_data_internal(&host, &info, data, &options.transfer).await {
        if failure.should_stop_on_server() && negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW {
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
    )
    .await?;
    update_client(
        client,
        &ClientUpdateProperties {
            avatar: Some(md5.clone()),
            ..Default::default()
        },
    )
    .await?;
    Ok(md5)
}

/// 下载指定客户端 UID 的头像字节；若服务端无该头像（错误 2051/2054）返回 `Ok(None)`。
///
/// `options.host` 为空时自动使用服务端上报 `ip` 或 `client.host()`。
pub async fn download_avatar(
    client: &Client,
    uid: &str,
    options: &AvatarTransferOptions,
) -> Result<Option<Vec<u8>>, Error> {
    let file_name = avatar_file_name(uid)?;
    download_channel_zero_optional(client, &file_name, options).await
}

/// 删除本端头像（`ftdeletefile cid=0 name=/avatar_`）；服务器上本来没有头像时返回 `Ok(false)`。
pub async fn remove_avatar(client: &Client) -> Result<bool, Error> {
    match delete_file(
        client,
        0,
        &["/avatar_".to_string()],
        &FileOptions::default(),
    )
    .await
    {
        Ok(()) => Ok(true),
        Err(err) if is_missing_file_error(&err) => Ok(false),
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
            "/avatar_ckkfnbdgecgajpdimgbflkhebjdaipcenneoamjg"
        );
        assert_eq!(
            avatar_file_name("HYqkXu981igdjfxleVv2aYOmdkdumh2pFrkTSLRHG5k=").expect("TS6 UID"),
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
        };
        assert!(is_missing_file_error(&error("2054")));
        assert!(is_missing_file_error(&error("2051")));
        assert!(!is_missing_file_error(&error("2568")));
    }

    #[test]
    fn avatar_file_names_reject_invalid_base64_and_invalid_lengths() {
        for invalid_b64 in ["", "not base64!", "====", "KqXRNkJgnzjGFbp0GTCPJN1ODJY"] {
            let err = avatar_file_name(invalid_b64).expect_err("invalid base64 should fail");
            assert!(
                matches!(err, Error::FileTransfer(_)),
                "unexpected error for {invalid_b64:?}: {err}"
            );
        }

        // Valid base64 decoding to 4 bytes and 16 bytes (neither 20 nor 32).
        for wrong_len in ["YWJjZA==", "AAAAAAAAAAAAAAAAAAAAAA=="] {
            let err = avatar_file_name(wrong_len).expect_err("wrong byte length should fail");
            assert!(
                matches!(err, Error::FileTransfer(ref msg) if msg.contains("decoded length")),
                "unexpected error for {wrong_len:?}: {err}"
            );
        }
    }
}
