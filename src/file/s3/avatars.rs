//! TeamSpeak 6 S3 presigned avatar and icon APIs
//! — mirrors `teamspeak-js/src/file/s3/avatars.ts`.

use crate::Client;
use crate::Error;
use crate::core::command::{CommandOptions, build_command_ordered};
use crate::core::errors::S3TransferError;
use crate::core::types::S3FileOptions;

use super::transfer::{
    DownloadS3FileOptions, S3TransferOptions, UploadS3FileOptions, assert_s3, delete_s3_file,
    download_s3_file, upload_s3_file,
};
use crate::core::api::{avatar_file_name, icon_file_name, icon_id_of, md5_hex};

/// Options for TeamSpeak 6 S3 avatar and icon transfers.
#[derive(Debug, Clone, Default)]
pub struct S3AvatarOptions {
    /// Optional explicit UID override for [`upload_s3_avatar`] / [`remove_s3_avatar`];
    /// defaults to `client.uid()`.
    pub uid: Option<String>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Underlying S3 HTTP transfer options.
    pub transfer: S3TransferOptions,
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
        max_size,
        timeout_ms: options.timeout_ms,
        transfer: options.transfer.clone(),
    };
    match download_s3_file(client, 0, path, &dl_opts).await {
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
    let uid = options.uid.clone().unwrap_or_else(|| client.uid());
    let path = s3_avatar_path(&uid)?;
    assert_s3(client)?;
    let md5 = md5_hex(data);
    let up_opts = UploadS3FileOptions {
        password: None,
        timeout_ms: options.timeout_ms,
        transfer: options.transfer.clone(),
    };
    upload_s3_file(client, 0, &path, data, &up_opts).await?;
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

/// Download the S3 avatar for `uid` from channel 0 (`/<avatar_file_name(uid)>`);
/// returns `Ok(None)` when the storage answers HTTP 404.
pub async fn download_s3_avatar(
    client: &Client,
    uid: &str,
    options: &S3AvatarOptions,
) -> Result<Option<Vec<u8>>, Error> {
    let path = s3_avatar_path(uid)?;
    assert_s3(client)?;
    download_channel_zero_s3(client, &path, None, options).await
}

/// Delete this client's S3 avatar in channel 0 (`/<avatar_file_name(uid)>`) and clear `client_flag_avatar`.
pub async fn remove_s3_avatar(client: &Client, options: &S3AvatarOptions) -> Result<(), Error> {
    let uid = options.uid.clone().unwrap_or_else(|| client.uid());
    let path = s3_avatar_path(&uid)?;
    assert_s3(client)?;
    let cmd_opts = S3FileOptions {
        password: None,
        timeout_ms: options.timeout_ms,
    };
    delete_s3_file(client, 0, &[path], &cmd_opts).await?;
    let update_cmd = build_command_ordered("clientupdate", &[("client_flag_avatar", "")]);
    client
        .exec_with_options(
            &update_cmd,
            Some(CommandOptions {
                timeout_ms: options.timeout_ms,
                signal: options.transfer.signal.clone(),
                ..Default::default()
            }),
        )
        .await
        .map(|_| ())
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
    assert_s3(client)?;
    let id = icon_id_of(data);
    let path = s3_icon_path(id);
    let up_opts = UploadS3FileOptions {
        password: None,
        timeout_ms: options.timeout_ms,
        transfer: options.transfer.clone(),
    };
    upload_s3_file(client, 0, &path, data, &up_opts).await?;
    Ok(id)
}

/// Download an S3 icon from channel 0 (`/icons/icon_<id>`); returns `Ok(None)` on HTTP 404.
pub async fn download_s3_icon(
    client: &Client,
    icon_id: u32,
    options: &S3AvatarOptions,
) -> Result<Option<Vec<u8>>, Error> {
    assert_s3(client)?;
    let path = s3_icon_path(icon_id);
    download_channel_zero_s3(client, &path, None, options).await
}

/// Delete an S3 icon from channel 0 (`/icons/icon_<id>`).
pub async fn remove_s3_icon(
    client: &Client,
    icon_id: u32,
    options: &S3FileOptions,
) -> Result<(), Error> {
    delete_s3_file(client, 0, &[s3_icon_path(icon_id)], options).await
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
    }
}
