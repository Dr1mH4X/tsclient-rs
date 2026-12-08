//! TeamSpeak 6 S3 presigned avatar and icon APIs
//! — mirrors `teamspeak-js/src/client/api/s3-avatars.ts`.

use crate::Client;
use crate::Error;
use crate::errors::S3TransferError;
use crate::types::{ClientUpdateProperties, S3FileOptions};

use super::avatars::{avatar_file_name, md5_hex};
use super::clients::update_client;
use super::icons::{icon_file_name, icon_id_of};
use super::s3::{
    DownloadS3FileOptions, S3TransferOptions, UploadS3FileOptions, assert_s3, delete_s3_file,
    download_s3_file, upload_s3_file,
};

/// Options for TeamSpeak 6 S3 avatar and icon transfers.
#[derive(Debug, Clone, Default)]
pub struct S3AvatarOptions {
    /// Maximum bytes allowed in memory for downloads (defaults to 256 MiB), or optional
    /// client-side size cap for icon/avatar uploads.
    pub max_size: Option<usize>,
    /// Optional explicit UID override for [`upload_s3_avatar`] / [`remove_s3_avatar`];
    /// defaults to `client.uid()`.
    pub uid: Option<String>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Underlying S3 HTTP transfer options.
    pub transfer: S3TransferOptions,
}

async fn download_channel_zero_s3(
    client: &Client,
    path: &str,
    options: &S3AvatarOptions,
) -> Result<Option<Vec<u8>>, Error> {
    let dl_opts = DownloadS3FileOptions {
        password: None,
        seek_position: 0,
        max_size: options.max_size,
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

/// Upload `data` as this client's avatar in channel 0's S3 file area (`/<avatarFileName(uid)>`),
/// confirm the upload, and update `client_flag_avatar` to the lowercase hex MD5.
pub async fn upload_s3_avatar(
    client: &Client,
    data: &[u8],
    options: &S3AvatarOptions,
) -> Result<String, Error> {
    assert_s3(client)?;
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
    let path = avatar_file_name(&uid)?;
    let md5 = md5_hex(data);
    let up_opts = UploadS3FileOptions {
        password: None,
        timeout_ms: options.timeout_ms,
        transfer: options.transfer.clone(),
    };
    upload_s3_file(client, 0, &path, data, &up_opts).await?;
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

/// Download the S3 avatar for `uid` from channel 0; returns `Ok(None)` when the storage answers HTTP 404.
pub async fn download_s3_avatar(
    client: &Client,
    uid: &str,
    options: &S3AvatarOptions,
) -> Result<Option<Vec<u8>>, Error> {
    assert_s3(client)?;
    let path = avatar_file_name(uid)?;
    download_channel_zero_s3(client, &path, options).await
}

/// Delete this client's S3 avatar in channel 0 (`/<avatarFileName(uid)>`) and clear `client_flag_avatar`.
pub async fn remove_s3_avatar(client: &Client, options: &S3AvatarOptions) -> Result<(), Error> {
    assert_s3(client)?;
    let uid = options.uid.clone().unwrap_or_else(|| client.uid());
    let path = avatar_file_name(&uid)?;
    let cmd_opts = S3FileOptions {
        password: None,
        timeout_ms: options.timeout_ms,
    };
    delete_s3_file(client, 0, &[path], &cmd_opts).await?;
    update_client(
        client,
        &ClientUpdateProperties {
            avatar: Some(String::new()),
            ..Default::default()
        },
    )
    .await
}

/// Upload `data` as an icon in channel 0's S3 file area (`/icon_<crc32>`), confirm the upload,
/// and return the unsigned CRC-32 icon ID.
pub async fn upload_s3_icon(
    client: &Client,
    data: &[u8],
    options: &S3AvatarOptions,
) -> Result<u32, Error> {
    assert_s3(client)?;
    if data.is_empty() {
        return Err(Error::FileTransfer("icon data must not be empty".into()));
    }
    if let Some(limit) = options.max_size
        && data.len() > limit
    {
        return Err(Error::FileTransfer(format!(
            "icon size {} exceeds max_size {limit}",
            data.len()
        )));
    }
    let id = icon_id_of(data);
    let path = icon_file_name(id);
    let up_opts = UploadS3FileOptions {
        password: None,
        timeout_ms: options.timeout_ms,
        transfer: options.transfer.clone(),
    };
    upload_s3_file(client, 0, &path, data, &up_opts).await?;
    Ok(id)
}

/// Download an S3 icon from channel 0 (`/icon_<id>`); returns `Ok(None)` on HTTP 404.
pub async fn download_s3_icon(
    client: &Client,
    icon_id: u32,
    options: &S3AvatarOptions,
) -> Result<Option<Vec<u8>>, Error> {
    assert_s3(client)?;
    if icon_id == 0 {
        return Err(Error::FileTransfer("icon ID must be non-zero".into()));
    }
    let path = icon_file_name(icon_id);
    download_channel_zero_s3(client, &path, options).await
}

/// Delete an S3 icon from channel 0 (`/icon_<id>`).
pub async fn remove_s3_icon(
    client: &Client,
    icon_id: u32,
    options: &S3FileOptions,
) -> Result<(), Error> {
    delete_s3_file(client, 0, &[icon_file_name(icon_id)], options).await
}
