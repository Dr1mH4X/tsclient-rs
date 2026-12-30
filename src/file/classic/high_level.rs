//! One-call classic file transfers, channel-0 avatar/icon transfers, and the
//! bound [`FileTransfer`] session handle — mirrors `teamspeak-js/src/file/classic/high-level.ts`.

use std::fmt;
use std::future::Future;
use std::time::{Duration, Instant};

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::core::api::{icon_id_of, md5_hex};
use crate::core::bytes::{ByteSink, ByteSource};
use crate::core::command::{
    CommandExecutor, CommandOptions, CommandRequest, IconID, OnSentCallback,
};
use crate::core::command_name::CommandName;
use crate::core::errors::FileTransferError;
use crate::core::types::{
    ActiveTransfer, FileDownloadOptions, FileEntry, FileOptions, FileRenameOptions,
    FileTransferStopOptions, FileTreeEntry, FileTreeOptions, FileUploadOptions,
};
use crate::file::classic::commands::{
    AvatarOwnerClient, FileClient, classic_avatar_path, classic_icon_path, command_options_of,
    create_directory, delete_file, get_file_info, init_file_download, init_file_upload,
    list_active_transfers, list_files, list_files_recursive, remove_avatar, remove_icon,
    rename_file, stop_file_transfer,
};
use crate::file::classic::ids::ServerFileTransferID;
use crate::file::classic::transfer::{
    DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES, FileTransferOptions, FileTransferTrace, TransferConnector,
    TransferFailure, download_file_data_internal, resolve_transfer_host, upload_file_data_internal,
    upload_file_data_internal_with_skip,
};

const CHANNEL_ZERO: u64 = 0;

/// Window during which a pre-connect dial failure still has a server-side pending slot
/// safe to cancel with `ftstop` without triggering TeamSpeak 6's expired-slot crash.
pub(crate) const DIAL_CLEANUP_WINDOW: Duration = Duration::from_secs(5);

/// Options for high-level one-stop [`upload_file`] (mirrors JS `UploadFileOptions`).
#[derive(Clone, Default)]
pub struct UploadFileOptions {
    /// Explicit file transfer host, overriding `client.remote_host()`.
    pub host: Option<String>,
    /// Channel password in cleartext (encoded by the executor as `cpw`).
    pub password: Option<String>,
    /// Replace an existing file (`overwrite=1`); defaults to `false`.
    pub overwrite: bool,
    /// Resume an interrupted upload (`resume=1`); defaults to `false`.
    pub resume: bool,
    /// Total byte length of `data`; required for streaming [`ByteSource::Stream`] sources,
    /// optional for in-memory [`ByteSource::Bytes`] (a differing value is rejected).
    pub size: Option<u64>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when each control command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
    /// Underlying TCP transfer options (idle timeout, abort signal, trace, custom connector).
    pub transfer: FileTransferOptions,
}

impl fmt::Debug for UploadFileOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UploadFileOptions")
            .field("host", &self.host)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("overwrite", &self.overwrite)
            .field("resume", &self.resume)
            .field("size", &self.size)
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .field("transfer", &self.transfer)
            .finish()
    }
}

/// Options for high-level one-stop [`download_file`] (mirrors JS `DownloadFileOptions`).
#[derive(Default)]
pub struct DownloadFileOptions<'a> {
    /// Explicit file transfer host, overriding `client.remote_host()`.
    pub host: Option<String>,
    /// Channel password in cleartext (encoded by the executor as `cpw`).
    pub password: Option<String>,
    /// Byte offset to start reading from (`seekpos`); defaults to `0`.
    pub seek_position: u64,
    /// Optional streaming destination; when set, bytes are written directly into `dest`
    /// without shutting it down, `max_size` is ignored, and [`download_file`] returns `Ok(Vec::new())`.
    pub dest: Option<&'a mut ByteSink>,
    /// Maximum bytes allowed in memory when `dest` is `None` (defaults to 256 MiB).
    pub max_size: Option<usize>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when the negotiation command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
    /// Underlying TCP transfer options (idle timeout, abort signal, trace, custom connector).
    pub transfer: FileTransferOptions,
}

impl fmt::Debug for DownloadFileOptions<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DownloadFileOptions")
            .field("host", &self.host)
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("seek_position", &self.seek_position)
            .field("dest", &self.dest.as_ref().map(|_| "<ByteSink>"))
            .field("max_size", &self.max_size)
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .field("transfer", &self.transfer)
            .finish()
    }
}

/// Options for classic channel-0 avatar and icon transfers (mirrors JS `AvatarTransferOptions`).
#[derive(Clone, Default)]
pub struct AvatarTransferOptions {
    /// Explicit file transfer host, overriding `client.remote_host()`.
    pub host: Option<String>,
    /// Maximum bytes allowed in memory when downloading an avatar or icon (defaults to 256 MiB).
    /// Ignored on upload (`upload_avatar` / `upload_icon`).
    pub max_size: Option<usize>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when each control command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
    /// Underlying TCP transfer options (idle timeout, abort signal, trace, custom connector).
    pub transfer: FileTransferOptions,
}

impl fmt::Debug for AvatarTransferOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AvatarTransferOptions")
            .field("host", &self.host)
            .field("max_size", &self.max_size)
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .field("transfer", &self.transfer)
            .finish()
    }
}

// ---- Shared validation, cleanup, and verification helpers -------------------

fn size_of(source: &ByteSource, declared: Option<u64>) -> Result<u64, Error> {
    match source.known_len() {
        Some(actual) => {
            if let Some(size) = declared
                && size != actual
            {
                return Err(Error::Teamspeak(format!(
                    "size says {size} bytes and the data is {actual}"
                )));
            }
            Ok(actual)
        }
        None => declared.ok_or_else(|| {
            Error::Teamspeak("a stream has no known length: pass options.size, in bytes".into())
        }),
    }
}

/// Run the data phase of a negotiated transfer and send best-effort `ftstop` strictly
/// on pre-connect `Dial` failures when not aborted and within `window`.
async fn with_dial_cleanup_window<C, F, Fut>(
    client: &C,
    server_file_transfer_id: ServerFileTransferID,
    signal: Option<&crate::AbortSignal>,
    window: Duration,
    move_fn: F,
) -> Result<(), Error>
where
    C: CommandExecutor + ?Sized,
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(), TransferFailure>>,
{
    let negotiated_at = Instant::now();
    match move_fn().await {
        Ok(()) => Ok(()),
        Err(failure) => {
            if failure.should_stop_on_server(signal) && negotiated_at.elapsed() < window {
                let _ = stop_file_transfer(
                    client,
                    server_file_transfer_id,
                    &FileTransferStopOptions::default(),
                )
                .await;
            }
            Err(failure.into_error())
        }
    }
}

async fn with_dial_cleanup<C, F, Fut>(
    client: &C,
    server_file_transfer_id: ServerFileTransferID,
    signal: Option<&crate::AbortSignal>,
    move_fn: F,
) -> Result<(), Error>
where
    C: CommandExecutor + ?Sized,
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<(), TransferFailure>>,
{
    with_dial_cleanup_window(
        client,
        server_file_transfer_id,
        signal,
        DIAL_CLEANUP_WINDOW,
        move_fn,
    )
    .await
}

/// Verify via `ftgetfileinfo` that the server holds `expected_size` bytes at `path`.
///
/// Mirrors JS `verifyStored`:
/// - `2568` (`PermissionsClientInsufficient`) passes without error.
/// - `2051` (`FileNotFound`) and `2052` (`FileIOError`) are wrapped in [`Error::FileTransfer`].
/// - All other errors (including `2054` / `2055`) are returned untouched.
async fn verify_stored_file<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: u64,
    path: &str,
    expected_size: u64,
    options: &FileOptions,
) -> Result<(), Error> {
    let stored = match get_file_info(client, channel_id, path, options).await {
        Ok(entry) => entry.size,
        Err(err) if err.is_server_error_code(ErrorCode::PermissionsClientInsufficient) => {
            return Ok(());
        }
        Err(err)
            if err.is_server_error_code(ErrorCode::FileNotFound)
                || err.is_server_error_code(ErrorCode::FileIOError) =>
        {
            return Err(Error::FileTransfer(FileTransferError::with_cause(
                format!("the server closed the upload but has no file {path}"),
                err.to_string(),
            )));
        }
        Err(err) => return Err(err),
    };
    if stored != expected_size {
        return Err(Error::FileTransfer(FileTransferError::new(format!(
            "the server closed the upload but holds {stored} of the {expected_size} bytes of {path}"
        ))));
    }
    Ok(())
}

// ---- High-level one-call transfers ------------------------------------------

/// Upload a file into a channel's file area in one call:
/// negotiate (`init_file_upload`), send bytes (`upload_file_data`), and verify (`get_file_info`).
///
/// Accepts any [`ByteSource`] (in-memory slices/buffers or streaming [`tokio::io::AsyncRead`]
/// readers with `options.size`). Mirrors `teamspeak-js` `uploadFile`.
pub async fn upload_file<C: FileClient + ?Sized>(
    client: &C,
    channel_id: u64,
    path: &str,
    data: impl Into<ByteSource>,
    options: &UploadFileOptions,
) -> Result<(), Error> {
    let mut source = data.into();
    let size = size_of(&source, options.size)?;
    let host = resolve_transfer_host(client, options.host.as_deref())?;
    let init_opts = FileUploadOptions {
        password: options.password.clone(),
        overwrite: options.overwrite,
        resume: options.resume,
        signal: options.transfer.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    };
    let info = init_file_upload(client, channel_id, path, size, &init_opts).await?;

    let skip_leading_bytes = if info.seek_position > 0 && info.seek_position <= size {
        match &mut source {
            ByteSource::Bytes(cursor) => {
                cursor.set_position(cursor.position().saturating_add(info.seek_position));
                0
            }
            ByteSource::Stream(_) => info.seek_position,
        }
    } else {
        0
    };

    with_dial_cleanup(
        client,
        info.server_file_transfer_id,
        options.transfer.signal.as_ref(),
        || {
            upload_file_data_internal_with_skip(
                &host,
                &info,
                source,
                skip_leading_bytes,
                &options.transfer,
            )
        },
    )
    .await?;

    let verify_opts = FileOptions {
        password: options.password.clone(),
        signal: options.transfer.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    };
    verify_stored_file(client, channel_id, path, size, &verify_opts).await
}

/// Download a file from a channel's file area in one call:
/// negotiate (`init_file_download`) and receive bytes (`download_file_data`).
///
/// With `options.dest = Some(sink)`, bytes are streamed into `sink` without shutting it down,
/// `options.max_size` is ignored, and `Ok(Vec::new())` is returned. Without `options.dest`,
/// bytes are buffered up to `options.max_size` (256 MiB by default); a larger file is rejected
/// before dialing and unconditionally stopped with `ftstop`. Mirrors `teamspeak-js` `downloadFile`.
pub async fn download_file<C: FileClient + ?Sized>(
    client: &C,
    channel_id: u64,
    path: &str,
    options: DownloadFileOptions<'_>,
) -> Result<Vec<u8>, Error> {
    let max_size = options
        .max_size
        .unwrap_or(DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES);
    let host = resolve_transfer_host(client, options.host.as_deref())?;
    let init_opts = FileDownloadOptions {
        password: options.password.clone(),
        seek_position: options.seek_position,
        signal: options.transfer.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    };
    let info = init_file_download(client, channel_id, path, &init_opts).await?;

    if let Some(dest) = options.dest {
        with_dial_cleanup(
            client,
            info.server_file_transfer_id,
            options.transfer.signal.as_ref(),
            || download_file_data_internal(&host, &info, dest, &options.transfer),
        )
        .await?;
        return Ok(Vec::new());
    }

    if let Some(wanted) = info.size.checked_sub(info.seek_position)
        && wanted > max_size as u64
    {
        let _ = stop_file_transfer(
            client,
            info.server_file_transfer_id,
            &FileTransferStopOptions::default(),
        )
        .await;
        return Err(Error::FileTransfer(FileTransferError::new(format!(
            "the download is {wanted} bytes, over the {max_size} bytes maxSize allows in memory"
        ))));
    }

    let capacity = info
        .size
        .checked_sub(info.seek_position)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(0);
    let mut out = Vec::with_capacity(capacity);
    with_dial_cleanup(
        client,
        info.server_file_transfer_id,
        options.transfer.signal.as_ref(),
        || download_file_data_internal(&host, &info, &mut out, &options.transfer),
    )
    .await?;
    Ok(out)
}

fn is_missing_file_error(err: &Error) -> bool {
    err.is_server_error_code(ErrorCode::FileNotFound)
        || err.is_server_error_code(ErrorCode::FileInvalidPath)
}

async fn download_channel_zero_asset<C: FileClient + ?Sized>(
    client: &C,
    path: &str,
    options: &AvatarTransferOptions,
) -> Result<Option<Vec<u8>>, Error> {
    let max_size = options
        .max_size
        .unwrap_or(DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES);
    let host = resolve_transfer_host(client, options.host.as_deref())?;
    let init_opts = FileDownloadOptions {
        password: None,
        seek_position: 0,
        signal: options.transfer.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    };
    let info = match init_file_download(client, CHANNEL_ZERO, path, &init_opts).await {
        Ok(info) => info,
        Err(err) if is_missing_file_error(&err) => return Ok(None),
        Err(err) => return Err(err),
    };

    if let Some(wanted) = info.size.checked_sub(info.seek_position)
        && wanted > max_size as u64
    {
        let _ = stop_file_transfer(
            client,
            info.server_file_transfer_id,
            &FileTransferStopOptions::default(),
        )
        .await;
        return Err(Error::FileTransfer(FileTransferError::new(format!(
            "the download is {wanted} bytes, over the {max_size} bytes maxSize allows in memory"
        ))));
    }

    let capacity = info
        .size
        .checked_sub(info.seek_position)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(0);
    let mut out = Vec::with_capacity(capacity);
    with_dial_cleanup(
        client,
        info.server_file_transfer_id,
        options.transfer.signal.as_ref(),
        || download_file_data_internal(&host, &info, &mut out, &options.transfer),
    )
    .await?;
    Ok(Some(out))
}

/// Upload `data` as this client's avatar and set `client_flag_avatar` to its
/// lowercase hex MD5 digest. Mirrors `teamspeak-js` `uploadAvatar`.
///
/// `options.max_size` applies only to downloads and is ignored here.
pub async fn upload_avatar<C: AvatarOwnerClient + ?Sized>(
    client: &C,
    data: &[u8],
    options: &AvatarTransferOptions,
) -> Result<String, Error> {
    let host = resolve_transfer_host(client, options.host.as_deref())?;
    let hash = md5_hex(data);
    let init_opts = FileUploadOptions {
        password: None,
        overwrite: true,
        resume: false,
        signal: options.transfer.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    };
    let info = init_file_upload(
        client,
        CHANNEL_ZERO,
        &format!("/avatar_{hash}"),
        data.len() as u64,
        &init_opts,
    )
    .await?;

    with_dial_cleanup(
        client,
        info.server_file_transfer_id,
        options.transfer.signal.as_ref(),
        || upload_file_data_internal(&host, &info, data, &options.transfer),
    )
    .await?;

    let stored_path = classic_avatar_path(&client.uid())?;
    let verify_opts = FileOptions {
        password: None,
        signal: options.transfer.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    };
    verify_stored_file(
        client,
        CHANNEL_ZERO,
        &stored_path,
        data.len() as u64,
        &verify_opts,
    )
    .await?;

    let update_req =
        CommandRequest::named(CommandName::ClientUpdate).param("client_flag_avatar", hash.as_str());
    let cmd_opts = command_options_of(
        options.transfer.signal.as_ref(),
        options.timeout_ms,
        options.on_sent.as_ref(),
    );
    client.send(update_req, cmd_opts).await?;
    Ok(hash)
}

/// Download the avatar of `uid`, or `Ok(None)` when the server has none (`2051`/`2054`).
/// Mirrors `teamspeak-js` `downloadAvatar`.
pub async fn download_avatar<C: FileClient + ?Sized>(
    client: &C,
    uid: &str,
    options: &AvatarTransferOptions,
) -> Result<Option<Vec<u8>>, Error> {
    let path = classic_avatar_path(uid)?;
    download_channel_zero_asset(client, &path, options).await
}

/// Upload `data` as a channel-0 custom icon and return its unsigned CRC-32 [`IconID`].
/// Mirrors `teamspeak-js` `uploadIcon`.
///
/// `options.max_size` applies only to downloads and is ignored here.
pub async fn upload_icon<C: FileClient + ?Sized>(
    client: &C,
    data: &[u8],
    options: &AvatarTransferOptions,
) -> Result<IconID, Error> {
    let host = resolve_transfer_host(client, options.host.as_deref())?;
    let id = icon_id_of(data);
    let path = classic_icon_path(id);
    let init_opts = FileUploadOptions {
        password: None,
        overwrite: true,
        resume: false,
        signal: options.transfer.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    };
    let info = init_file_upload(client, CHANNEL_ZERO, &path, data.len() as u64, &init_opts).await?;

    with_dial_cleanup(
        client,
        info.server_file_transfer_id,
        options.transfer.signal.as_ref(),
        || upload_file_data_internal(&host, &info, data, &options.transfer),
    )
    .await?;

    let verify_opts = FileOptions {
        password: None,
        signal: options.transfer.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    };
    verify_stored_file(client, CHANNEL_ZERO, &path, data.len() as u64, &verify_opts).await?;
    Ok(id)
}

/// Download a channel-0 custom icon by [`IconID`], or `Ok(None)` when absent (`2051`/`2054`).
/// Mirrors `teamspeak-js` `downloadIcon`.
pub async fn download_icon<C: FileClient + ?Sized>(
    client: &C,
    icon_id: IconID,
    options: &AvatarTransferOptions,
) -> Result<Option<Vec<u8>>, Error> {
    download_channel_zero_asset(client, &classic_icon_path(icon_id), options).await
}

// ---- Bound classic file transfer handle -------------------------------------

/// Reusable defaults for a [`FileTransfer`] handle bound to a [`FileClient`]
/// — mirrors `teamspeak-js`'s `FileTransferDefaults`.
#[derive(Clone, Default)]
pub struct FileTransferDefaults {
    /// Default custom TCP stream connector hook.
    pub connector: Option<TransferConnector>,
    /// Default explicit file transfer host.
    pub host: Option<String>,
    /// Default idle timeout in milliseconds (`0` disables idle timeout; dial still enforces 10s).
    pub idle_timeout_ms: Option<u64>,
    /// Default in-memory download size cap in bytes (defaults to 256 MiB when `None`).
    pub max_size: Option<usize>,
    /// Default lifecycle trace hooks observed on every transfer invoked through the handle.
    pub trace: Option<FileTransferTrace>,
}

impl fmt::Debug for FileTransferDefaults {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileTransferDefaults")
            .field("connector", &self.connector.as_ref().map(|_| "<connector>"))
            .field("host", &self.host)
            .field("idle_timeout_ms", &self.idle_timeout_ms)
            .field("max_size", &self.max_size)
            .field("trace", &self.trace)
            .finish()
    }
}

/// Classic TCP file, directory, avatar, and icon transfer handle bound to a [`FileClient`]
/// with reusable defaults — mirrors `teamspeak-js`'s `FileTransfer`.
pub struct FileTransfer<'a, C: FileClient + ?Sized = Client> {
    client: &'a C,
    defaults: FileTransferDefaults,
}

impl<C: FileClient + ?Sized> Clone for FileTransfer<'_, C> {
    fn clone(&self) -> Self {
        Self {
            client: self.client,
            defaults: self.defaults.clone(),
        }
    }
}

impl<C: FileClient + ?Sized> fmt::Debug for FileTransfer<'_, C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileTransfer")
            .field("defaults", &self.defaults)
            .finish()
    }
}

impl<'a, C: FileClient + ?Sized> FileTransfer<'a, C> {
    /// Bind a classic file transfer handle to `client` with optional reusable `defaults`.
    pub fn new(client: &'a C, defaults: FileTransferDefaults) -> Self {
        Self { client, defaults }
    }

    fn merge_transfer(&self, transfer: &FileTransferOptions) -> FileTransferOptions {
        FileTransferOptions {
            idle_timeout_ms: transfer.idle_timeout_ms.or(self.defaults.idle_timeout_ms),
            signal: transfer.signal.clone(),
            trace: transfer
                .trace
                .clone()
                .or_else(|| self.defaults.trace.clone()),
            connector: transfer
                .connector
                .clone()
                .or_else(|| self.defaults.connector.clone()),
        }
    }

    fn merge_upload(&self, options: &UploadFileOptions) -> UploadFileOptions {
        UploadFileOptions {
            host: options.host.clone().or_else(|| self.defaults.host.clone()),
            password: options.password.clone(),
            overwrite: options.overwrite,
            resume: options.resume,
            size: options.size,
            timeout_ms: options.timeout_ms,
            on_sent: options.on_sent.clone(),
            transfer: self.merge_transfer(&options.transfer),
        }
    }

    fn merge_download<'b>(&self, options: DownloadFileOptions<'b>) -> DownloadFileOptions<'b> {
        DownloadFileOptions {
            host: options.host.or_else(|| self.defaults.host.clone()),
            password: options.password,
            seek_position: options.seek_position,
            dest: options.dest,
            max_size: options.max_size.or(self.defaults.max_size),
            timeout_ms: options.timeout_ms,
            on_sent: options.on_sent,
            transfer: self.merge_transfer(&options.transfer),
        }
    }

    fn merge_avatar(&self, options: &AvatarTransferOptions) -> AvatarTransferOptions {
        AvatarTransferOptions {
            host: options.host.clone().or_else(|| self.defaults.host.clone()),
            max_size: options.max_size.or(self.defaults.max_size),
            timeout_ms: options.timeout_ms,
            on_sent: options.on_sent.clone(),
            transfer: self.merge_transfer(&options.transfer),
        }
    }

    /// Upload `data` into `channel_id` at `path`. See [`upload_file`].
    pub async fn upload(
        &self,
        channel_id: u64,
        path: &str,
        data: impl Into<ByteSource>,
        options: &UploadFileOptions,
    ) -> Result<(), Error> {
        let merged = self.merge_upload(options);
        upload_file(self.client, channel_id, path, data, &merged).await
    }

    /// Download a file from `channel_id` at `path` into memory or `options.dest`. See [`download_file`].
    pub async fn download(
        &self,
        channel_id: u64,
        path: &str,
        options: DownloadFileOptions<'_>,
    ) -> Result<Vec<u8>, Error> {
        let merged = self.merge_download(options);
        download_file(self.client, channel_id, path, merged).await
    }

    /// Upload `data` as a channel-0 custom icon and return its CRC-32 [`IconID`]. See [`upload_icon`].
    pub async fn upload_icon(
        &self,
        data: &[u8],
        options: &AvatarTransferOptions,
    ) -> Result<IconID, Error> {
        let merged = self.merge_avatar(options);
        upload_icon(self.client, data, &merged).await
    }

    /// Download a channel-0 custom icon by [`IconID`], or `Ok(None)` when absent. See [`download_icon`].
    pub async fn download_icon(
        &self,
        icon_id: IconID,
        options: &AvatarTransferOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        let merged = self.merge_avatar(options);
        download_icon(self.client, icon_id, &merged).await
    }

    /// Download a client's avatar by UID, or `Ok(None)` when absent. See [`download_avatar`].
    pub async fn download_avatar(
        &self,
        uid: &str,
        options: &AvatarTransferOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        let merged = self.merge_avatar(options);
        download_avatar(self.client, uid, &merged).await
    }

    /// List entries in one directory of `channel_id`. See [`list_files`].
    pub async fn list(
        &self,
        channel_id: u64,
        path: &str,
        options: &FileOptions,
    ) -> Result<Vec<FileEntry>, Error> {
        list_files(self.client, channel_id, path, options).await
    }

    /// Recursively list files and directories under `path` in `channel_id`. See [`list_files_recursive`].
    pub async fn list_recursive(
        &self,
        channel_id: u64,
        path: &str,
        options: &FileTreeOptions,
    ) -> Result<Vec<FileTreeEntry>, Error> {
        list_files_recursive(self.client, channel_id, path, options).await
    }

    /// Inspect metadata of one file in `channel_id`. See [`get_file_info`].
    pub async fn get_info(
        &self,
        channel_id: u64,
        path: &str,
        options: &FileOptions,
    ) -> Result<FileEntry, Error> {
        get_file_info(self.client, channel_id, path, options).await
    }

    /// Create a directory in `channel_id`. See [`create_directory`].
    pub async fn create_directory(
        &self,
        channel_id: u64,
        dirname: &str,
        options: &FileOptions,
    ) -> Result<(), Error> {
        create_directory(self.client, channel_id, dirname, options).await
    }

    /// Delete one or more files in `channel_id`. See [`delete_file`].
    pub async fn delete(
        &self,
        channel_id: u64,
        paths: &[String],
        options: &FileOptions,
    ) -> Result<(), Error> {
        delete_file(self.client, channel_id, paths, options).await
    }

    /// Rename or move a file in `channel_id`. See [`rename_file`].
    pub async fn rename(
        &self,
        channel_id: u64,
        old_name: &str,
        new_name: &str,
        options: &FileRenameOptions,
    ) -> Result<(), Error> {
        rename_file(self.client, channel_id, old_name, new_name, options).await
    }

    /// List active transfers on the server. See [`list_active_transfers`].
    pub async fn list_active(
        &self,
        options: Option<&CommandOptions>,
    ) -> Result<Vec<ActiveTransfer>, Error> {
        list_active_transfers(self.client, options).await
    }

    /// Stop a server-side transfer by its server transfer ID. See [`stop_file_transfer`].
    pub async fn stop(
        &self,
        server_file_transfer_id: ServerFileTransferID,
        options: &FileTransferStopOptions,
    ) -> Result<(), Error> {
        stop_file_transfer(self.client, server_file_transfer_id, options).await
    }

    /// Remove this client's own avatar in channel 0. See [`remove_avatar`].
    pub async fn remove_avatar(&self, options: Option<&CommandOptions>) -> Result<bool, Error> {
        remove_avatar(self.client, options).await
    }

    /// Delete a channel-0 custom icon file. See [`remove_icon`].
    pub async fn remove_icon(
        &self,
        icon_id: IconID,
        options: Option<&CommandOptions>,
    ) -> Result<(), Error> {
        remove_icon(self.client, icon_id, options).await
    }
}

impl<C: AvatarOwnerClient + ?Sized> FileTransfer<'_, C> {
    /// Upload `data` as this client's avatar and update `client_flag_avatar`.
    /// Available only when bound to an [`AvatarOwnerClient`]. See [`upload_avatar`].
    pub async fn upload_avatar(
        &self,
        data: &[u8],
        options: &AvatarTransferOptions,
    ) -> Result<String, Error> {
        let merged = self.merge_avatar(options);
        upload_avatar(self.client, data, &merged).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, VecDeque};
    use std::io;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll};

    use parking_lot::Mutex;
    use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

    use crate::AbortSignal;
    use crate::core::command::ParamValue;
    use crate::file::classic::transfer::BoxedTransferStream;

    use super::*;

    type Row = HashMap<String, String>;

    const KEY: &str = "KEY-0123456789abcdef";
    const TEST_UID: &str = "KqXRNkJgnzjGFbp0GTCPJN1ODJY=";

    fn row(pairs: &[(&str, &str)]) -> Row {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    fn negotiated(port: u16, extra: &[(&str, &str)]) -> Result<Vec<Row>, Error> {
        let port_s = port.to_string();
        let mut r = row(&[
            ("clientftfid", "1"),
            ("serverftfid", "9"),
            ("ftkey", KEY),
            ("port", &port_s),
        ]);
        for (k, v) in extra {
            r.insert((*k).to_string(), (*v).to_string());
        }
        Ok(vec![r])
    }

    fn held(size: u64) -> Result<Vec<Row>, Error> {
        Ok(vec![row(&[
            ("name", "f"),
            ("size", &size.to_string()),
            ("datetime", "0"),
            ("type", "1"),
        ])])
    }

    fn server_err(code: ErrorCode) -> Error {
        Error::ServerError {
            code: code.code(),
            server_message: "refused".into(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        }
    }

    struct MockFileClient {
        remote_host: Option<String>,
        replies: Mutex<VecDeque<Result<Vec<Row>, Error>>>,
        sent: Mutex<Vec<CommandRequest>>,
        sent_options: Mutex<Vec<Option<CommandOptions>>>,
    }

    impl MockFileClient {
        fn new(replies: Vec<Result<Vec<Row>, Error>>, remote_host: Option<&str>) -> Self {
            Self {
                remote_host: remote_host.map(str::to_string),
                replies: Mutex::new(replies.into()),
                sent: Mutex::new(Vec::new()),
                sent_options: Mutex::new(Vec::new()),
            }
        }

        fn commands(&self) -> Vec<String> {
            self.sent.lock().iter().map(|r| r.command.clone()).collect()
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for MockFileClient {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<Row>, Error> {
            self.sent.lock().push(request);
            if let Some(ref cb) = options.as_ref().and_then(|o| o.on_sent.as_ref()) {
                cb();
            }
            self.sent_options.lock().push(options);
            self.replies
                .lock()
                .pop_front()
                .unwrap_or_else(|| Ok(Vec::new()))
        }
    }

    impl FileClient for MockFileClient {
        fn remote_host(&self) -> Option<String> {
            self.remote_host.clone()
        }
    }

    struct MockAvatarOwner {
        inner: MockFileClient,
        uid: String,
    }

    impl MockAvatarOwner {
        fn new(replies: Vec<Result<Vec<Row>, Error>>, remote_host: Option<&str>) -> Self {
            Self {
                inner: MockFileClient::new(replies, remote_host),
                uid: TEST_UID.to_string(),
            }
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for MockAvatarOwner {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<Row>, Error> {
            self.inner.send(request, options).await
        }
    }

    impl FileClient for MockAvatarOwner {
        fn remote_host(&self) -> Option<String> {
            self.inner.remote_host()
        }
    }

    impl AvatarOwnerClient for MockAvatarOwner {
        fn uid(&self) -> String {
            self.uid.clone()
        }
    }

    struct MockDialer {
        connector: TransferConnector,
        dialed: Arc<Mutex<Vec<(String, u16)>>>,
        received: Arc<Mutex<Vec<Vec<u8>>>>,
    }

    fn upload_mock_dialer(expected_data_bytes: usize) -> MockDialer {
        let dialed = Arc::new(Mutex::new(Vec::new()));
        let received = Arc::new(Mutex::new(Vec::new()));
        let d = Arc::clone(&dialed);
        let r = Arc::clone(&received);
        let connector: TransferConnector = Arc::new(move |host, port, _| {
            d.lock().push((host, port));
            let r = Arc::clone(&r);
            let want = KEY.len() + expected_data_bytes;
            Box::pin(async move {
                let (client_end, mut server_end) = tokio::io::duplex(256 * 1024);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; want];
                    if server_end.read_exact(&mut buf).await.is_ok() {
                        r.lock().push(buf);
                    }
                    drop(server_end);
                });
                Ok(Box::new(client_end) as BoxedTransferStream)
            })
        });
        MockDialer {
            connector,
            dialed,
            received,
        }
    }

    fn download_mock_dialer(payload: Vec<u8>) -> MockDialer {
        let dialed = Arc::new(Mutex::new(Vec::new()));
        let received = Arc::new(Mutex::new(Vec::new()));
        let d = Arc::clone(&dialed);
        let connector: TransferConnector = Arc::new(move |host, port, _| {
            d.lock().push((host, port));
            let body = payload.clone();
            Box::pin(async move {
                let (client_end, mut server_end) = tokio::io::duplex(256 * 1024);
                tokio::spawn(async move {
                    let mut key = vec![0u8; KEY.len()];
                    if server_end.read_exact(&mut key).await.is_ok() {
                        let _ = server_end.write_all(&body).await;
                    }
                    drop(server_end);
                });
                Ok(Box::new(client_end) as BoxedTransferStream)
            })
        });
        MockDialer {
            connector,
            dialed,
            received,
        }
    }

    struct FailingWriteStream;
    impl AsyncRead for FailingWriteStream {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }
    impl AsyncWrite for FailingWriteStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, "EPIPE")))
        }
        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn upload_resolves_strictly_from_options_or_remote_host_ignoring_server_ip() {
        let mock = upload_mock_dialer(3);
        // Server includes `ip=198.51.100.99`, which MUST be ignored in favor of `client.remote_host()`.
        let client = MockFileClient::new(
            vec![negotiated(30033, &[("ip", "198.51.100.99")]), held(3)],
            Some("voice.example"),
        );
        upload_file(
            &client,
            3,
            "dir/a.bin",
            b"abc".as_slice(),
            &UploadFileOptions {
                overwrite: true,
                transfer: FileTransferOptions {
                    connector: Some(mock.connector),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("upload");
        assert_eq!(
            *mock.dialed.lock(),
            vec![("voice.example".to_string(), 30033)]
        );
        assert_eq!(client.commands(), vec!["ftinitupload", "ftgetfileinfo"]);

        // Explicit options.host beats client.remote_host().
        let override_mock = upload_mock_dialer(1);
        let overridden = MockFileClient::new(vec![negotiated(30033, &[]), held(1)], Some("::1"));
        upload_file(
            &overridden,
            3,
            "/x",
            b"a".as_slice(),
            &UploadFileOptions {
                host: Some("override.example".into()),
                transfer: FileTransferOptions {
                    connector: Some(override_mock.connector),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("override upload");
        assert_eq!(
            *override_mock.dialed.lock(),
            vec![("override.example".to_string(), 30033)]
        );

        // Missing host fails BEFORE negotiating anything.
        let no_host = MockFileClient::new(vec![], None);
        assert!(
            upload_file(
                &no_host,
                3,
                "/a",
                b"abc".as_slice(),
                &UploadFileOptions::default()
            )
            .await
            .is_err()
        );
        assert!(no_host.commands().is_empty());
    }

    #[tokio::test]
    async fn upload_validates_size_supports_streaming_and_resume_without_ftstop_on_bad_seek() {
        // Missing size on streaming ByteSource rejects before negotiation.
        let bare = MockFileClient::new(vec![], Some("127.0.0.1"));
        let (_, reader) = tokio::io::duplex(64);
        assert!(
            upload_file(
                &bare,
                3,
                "/s",
                ByteSource::from_reader(reader),
                &UploadFileOptions::default(),
            )
            .await
            .is_err()
        );
        // Mismatched declared size on in-memory ByteSource rejects before negotiation.
        assert!(
            upload_file(
                &bare,
                3,
                "/s",
                b"abc".as_slice(),
                &UploadFileOptions {
                    size: Some(4),
                    ..Default::default()
                },
            )
            .await
            .is_err()
        );
        assert!(bare.commands().is_empty());

        // Resumed streaming upload skips seek_position bytes and sends only the tail.
        let mock = upload_mock_dialer(2);
        let client = MockFileClient::new(
            vec![negotiated(30033, &[("seekpos", "3")]), held(5)],
            Some("127.0.0.1"),
        );
        let (mut writer, reader) = tokio::io::duplex(64);
        tokio::spawn(async move {
            let _ = writer.write_all(b"hello").await;
            drop(writer);
        });
        upload_file(
            &client,
            3,
            "/resumed",
            ByteSource::from_reader(reader),
            &UploadFileOptions {
                resume: true,
                size: Some(5),
                transfer: FileTransferOptions {
                    connector: Some(mock.connector),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("resumed stream upload");
        assert_eq!(mock.received.lock()[0], format!("{KEY}lo").into_bytes());

        // seek_position > size MUST NOT send ftstop!
        let bad_seek = MockFileClient::new(
            vec![negotiated(30033, &[("seekpos", "99")])],
            Some("127.0.0.1"),
        );
        let err = upload_file(
            &bad_seek,
            3,
            "/badseek",
            b"hello".as_slice(),
            &UploadFileOptions {
                resume: true,
                ..Default::default()
            },
        )
        .await
        .expect_err("seek > size must reject");
        assert!(matches!(err, Error::FileTransfer(_)));
        assert_eq!(bad_seek.commands(), vec!["ftinitupload"]);
    }

    #[tokio::test]
    async fn verify_stored_file_wraps_only_2051_and_2052_and_rethrows_2054_and_2055_raw() {
        for code in [ErrorCode::FileNotFound, ErrorCode::FileIOError] {
            let mock = upload_mock_dialer(5);
            let client = MockFileClient::new(
                vec![negotiated(30033, &[]), Err(server_err(code))],
                Some("127.0.0.1"),
            );
            let err = upload_file(
                &client,
                3,
                "/a",
                b"hello".as_slice(),
                &UploadFileOptions {
                    transfer: FileTransferOptions {
                        connector: Some(mock.connector),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await
            .expect_err("2051/2052 must become FileTransferError");
            assert!(matches!(err, Error::FileTransfer(_)));
        }

        // 2054 and 2055 MUST be rethrown as raw ServerError (NOT wrapped as FileTransferError)!
        for code in [
            ErrorCode::FileInvalidPath,
            ErrorCode::FileNoFilesAvailable,
            ErrorCode::ClientIsFlooding,
        ] {
            let mock = upload_mock_dialer(5);
            let client = MockFileClient::new(
                vec![negotiated(30033, &[]), Err(server_err(code))],
                Some("127.0.0.1"),
            );
            let err = upload_file(
                &client,
                3,
                "/a",
                b"hello".as_slice(),
                &UploadFileOptions {
                    transfer: FileTransferOptions {
                        connector: Some(mock.connector),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await
            .expect_err("2054/2055/524 must rethrow raw");
            assert!(
                err.is_server_error_code(code),
                "expected raw ServerError({code:?}), got {err:?}"
            );
        }

        // 2568 (no browse permission) resolves cleanly.
        let mock = upload_mock_dialer(5);
        let no_browse = MockFileClient::new(
            vec![
                negotiated(30033, &[]),
                Err(server_err(ErrorCode::PermissionsClientInsufficient)),
            ],
            Some("127.0.0.1"),
        );
        upload_file(
            &no_browse,
            3,
            "/a",
            b"hello".as_slice(),
            &UploadFileOptions {
                transfer: FileTransferOptions {
                    connector: Some(mock.connector),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("2568 passes");

        // Size mismatch fails with FileTransferError.
        let mock = upload_mock_dialer(5);
        let mismatch =
            MockFileClient::new(vec![negotiated(30033, &[]), held(2)], Some("127.0.0.1"));
        let err = upload_file(
            &mismatch,
            3,
            "/a",
            b"hello".as_slice(),
            &UploadFileOptions {
                transfer: FileTransferOptions {
                    connector: Some(mock.connector),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect_err("size mismatch");
        assert!(matches!(
            err,
            Error::FileTransfer(ref e) if e.message.contains("holds 2 of the 5 bytes")
        ));
    }

    #[tokio::test]
    async fn dial_cleanup_ftstop_only_on_non_aborted_pre_connect_dial_within_5s() {
        // 1. Pre-connect dial failure < 5s -> sends ftstop and keeps dial error.
        let fail_dial: TransferConnector = Arc::new(|_, _, _| {
            Box::pin(async {
                Err(Error::FileTransfer(FileTransferError::new(
                    "file transfer connection failed: ECONNREFUSED",
                )))
            })
        });
        let client = MockFileClient::new(
            vec![
                negotiated(30033, &[("size", "1")]),
                Err(Error::Teamspeak("stop fail".into())),
            ],
            Some("127.0.0.1"),
        );
        let err = upload_file(
            &client,
            3,
            "/a",
            b"x".as_slice(),
            &UploadFileOptions {
                transfer: FileTransferOptions {
                    connector: Some(Arc::clone(&fail_dial)),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect_err("dial failure");
        assert!(
            matches!(err, Error::FileTransfer(ref e) if e.message.contains("connection failed"))
        );
        assert_eq!(client.commands(), vec!["ftinitupload", "ftstop"]);

        // 2. Dial took >= window -> NEVER sends ftstop.
        let expired = MockFileClient::new(vec![], Some("127.0.0.1"));
        let err = with_dial_cleanup_window(&expired, 9, None, Duration::ZERO, || async {
            Err(TransferFailure::BeforeConnect(Error::FileTransfer(
                FileTransferError::new("timed out"),
            )))
        })
        .await
        .expect_err("expired dial");
        assert!(matches!(err, Error::FileTransfer(_)));
        assert!(expired.commands().is_empty());

        // 3. Key-write failure (post-connect Transfer stage) -> NEVER sends ftstop.
        let key_fail_client = MockFileClient::new(vec![negotiated(30033, &[])], Some("127.0.0.1"));
        let err = upload_file(
            &key_fail_client,
            3,
            "/a",
            b"x".as_slice(),
            &UploadFileOptions {
                transfer: FileTransferOptions {
                    connector: Some(Arc::new(|_, _, _| {
                        Box::pin(async { Ok(Box::new(FailingWriteStream) as BoxedTransferStream) })
                    })),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect_err("key write failure");
        assert!(matches!(
            err,
            Error::FileTransfer(ref e) if e.message.contains("failed to send transfer key")
        ));
        assert_eq!(key_fail_client.commands(), vec!["ftinitupload"]);

        // 4. Caller AbortSignal -> NEVER sends ftstop.
        let aborted_client = MockFileClient::new(vec![negotiated(30033, &[])], Some("127.0.0.1"));
        let sig = AbortSignal::new();
        sig.abort_with_reason("caller");
        let err = upload_file(
            &aborted_client,
            3,
            "/a",
            b"x".as_slice(),
            &UploadFileOptions {
                transfer: FileTransferOptions {
                    signal: Some(sig),
                    connector: Some(fail_dial),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect_err("aborted");
        assert!(matches!(err, Error::FileTransfer(ref e) if e.message == "caller"));
        assert_eq!(aborted_client.commands(), vec!["ftinitupload"]);
    }

    #[tokio::test]
    async fn download_supports_byte_sink_ignores_max_size_with_dest_and_stops_unconditionally_on_max_size()
     {
        // 1. In-memory download + seekPosition.
        let mock = download_mock_dialer(b"456789".to_vec());
        let client = MockFileClient::new(
            vec![negotiated(30033, &[("size", "10")])],
            Some("127.0.0.1"),
        );
        let bytes = download_file(
            &client,
            3,
            "/a",
            DownloadFileOptions {
                seek_position: 4,
                transfer: FileTransferOptions {
                    connector: Some(mock.connector),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("download");
        assert_eq!(bytes, b"456789");

        // 2. Streaming ByteSink ignores max_size and stays open across multiple sequential calls.
        let multi_mock = download_mock_dialer(b"0123456789".to_vec());
        let multi_client = MockFileClient::new(
            vec![
                negotiated(30033, &[("size", "10")]),
                negotiated(30033, &[("size", "10")]),
            ],
            Some("127.0.0.1"),
        );
        let mut sink = ByteSink::buffer();
        let r1 = download_file(
            &multi_client,
            3,
            "/a",
            DownloadFileOptions {
                dest: Some(&mut sink),
                max_size: Some(1),
                transfer: FileTransferOptions {
                    connector: Some(Arc::clone(&multi_mock.connector)),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("first dest download");
        assert!(r1.is_empty());
        download_file(
            &multi_client,
            3,
            "/a",
            DownloadFileOptions {
                dest: Some(&mut sink),
                transfer: FileTransferOptions {
                    connector: Some(multi_mock.connector),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("second dest download");
        assert_eq!(sink.as_bytes(), Some(b"01234567890123456789".as_slice()));

        // 3. Oversized in-memory download sends ftstop unconditionally before dialing.
        let never_dial = download_mock_dialer(vec![]);
        let too_big = MockFileClient::new(
            vec![negotiated(30033, &[("size", "11")]), Ok(vec![])],
            Some("127.0.0.1"),
        );
        let err = download_file(
            &too_big,
            3,
            "/big",
            DownloadFileOptions {
                max_size: Some(10),
                transfer: FileTransferOptions {
                    connector: Some(never_dial.connector),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect_err("over max_size");
        assert!(matches!(err, Error::FileTransfer(_)));
        assert!(never_dial.dialed.lock().is_empty());
        assert_eq!(too_big.commands(), vec!["ftinitdownload", "ftstop"]);
    }

    #[tokio::test]
    async fn avatars_and_icons_do_not_enforce_max_size_on_upload_and_enforce_on_download() {
        // upload_avatar ignores max_size (even max_size: Some(1)), uses client.uid(), and fires on_sent 3x.
        let avatar_data = vec![7u8; 1024];
        let expected_md5 = md5_hex(&avatar_data);
        let av_mock = upload_mock_dialer(avatar_data.len());
        let owner = MockAvatarOwner::new(
            vec![
                negotiated(30033, &[]),
                held(avatar_data.len() as u64),
                Ok(vec![]),
            ],
            Some("voice.example"),
        );
        let on_sent_hits = Arc::new(AtomicUsize::new(0));
        let hits_ref = Arc::clone(&on_sent_hits);
        let hash = upload_avatar(
            &owner,
            &avatar_data,
            &AvatarTransferOptions {
                max_size: Some(1),
                timeout_ms: Some(3210),
                on_sent: Some(Arc::new(move || {
                    hits_ref.fetch_add(1, Ordering::SeqCst);
                })),
                transfer: FileTransferOptions {
                    connector: Some(av_mock.connector),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("upload_avatar must ignore max_size");
        assert_eq!(hash, expected_md5);
        assert_eq!(on_sent_hits.load(Ordering::SeqCst), 3);
        assert_eq!(
            owner.inner.commands(),
            vec!["ftinitupload", "ftgetfileinfo", "clientupdate"]
        );
        assert_eq!(
            owner.inner.sent.lock()[1]
                .params
                .iter()
                .find(|(k, _)| k == "name")
                .map(|(_, v)| v.clone()),
            Some(ParamValue::String(
                classic_avatar_path(TEST_UID).expect("path")
            ))
        );

        // upload_icon ignores max_size (even max_size: Some(1)) and fires on_sent 2x.
        let icon_data = vec![3u8; 1024];
        let ic_mock = upload_mock_dialer(icon_data.len());
        let ic_client = MockFileClient::new(
            vec![negotiated(30033, &[]), held(icon_data.len() as u64)],
            Some("voice.example"),
        );
        let ic_hits = Arc::new(AtomicUsize::new(0));
        let ic_hits_ref = Arc::clone(&ic_hits);
        let id = upload_icon(
            &ic_client,
            &icon_data,
            &AvatarTransferOptions {
                max_size: Some(1),
                on_sent: Some(Arc::new(move || {
                    ic_hits_ref.fetch_add(1, Ordering::SeqCst);
                })),
                transfer: FileTransferOptions {
                    connector: Some(ic_mock.connector),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("upload_icon must ignore max_size");
        assert_eq!(id, icon_id_of(&icon_data));
        assert_eq!(ic_hits.load(Ordering::SeqCst), 2);
        assert_eq!(ic_client.commands(), vec!["ftinitupload", "ftgetfileinfo"]);

        // download_avatar / download_icon return None on 2051/2054 and enforce max_size with ftstop.
        let ts6_missing = MockFileClient::new(
            vec![Err(server_err(ErrorCode::FileNotFound))],
            Some("voice.example"),
        );
        assert_eq!(
            download_avatar(&ts6_missing, TEST_UID, &AvatarTransferOptions::default())
                .await
                .expect("2051 -> None"),
            None
        );

        let ts3_missing = MockFileClient::new(
            vec![Err(server_err(ErrorCode::FileInvalidPath))],
            Some("voice.example"),
        );
        assert_eq!(
            download_icon(&ts3_missing, 9, &AvatarTransferOptions::default())
                .await
                .expect("2054 -> None"),
            None
        );

        let too_big = MockFileClient::new(
            vec![negotiated(30033, &[("size", "11")]), Ok(vec![])],
            Some("voice.example"),
        );
        assert!(matches!(
            download_avatar(
                &too_big,
                TEST_UID,
                &AvatarTransferOptions {
                    max_size: Some(10),
                    ..Default::default()
                }
            )
            .await,
            Err(Error::FileTransfer(_))
        ));
        assert_eq!(too_big.commands(), vec!["ftinitdownload", "ftstop"]);
    }

    #[tokio::test]
    async fn file_transfer_bound_handle_merges_defaults_and_delegates_all_methods() {
        let default_mock = upload_mock_dialer(3);
        let override_mock = upload_mock_dialer(3);
        let dl_mock = download_mock_dialer(b"hi".to_vec());
        let events = Arc::new(Mutex::new(Vec::<String>::new()));
        let ev_default = Arc::clone(&events);
        let ev_override = Arc::clone(&events);

        let owner = MockAvatarOwner::new(
            vec![
                negotiated(30033, &[]),
                held(3),
                negotiated(30033, &[]),
                held(3),
                negotiated(30033, &[("size", "2")]),
                negotiated(30033, &[("size", "11")]),
                Ok(vec![]),
                negotiated(30033, &[]),
                held(3),
                Ok(vec![]),
                negotiated(30033, &[]),
                held(3),
                negotiated(30033, &[("size", "2")]),
                negotiated(30033, &[("size", "2")]),
                Ok(vec![]),
                Ok(vec![]),
                Ok(vec![]),
            ],
            Some("client-host.local"),
        );

        let ft = FileTransfer::new(
            &owner,
            FileTransferDefaults {
                connector: Some(Arc::clone(&default_mock.connector)),
                host: Some("proxy.local".into()),
                idle_timeout_ms: Some(5000),
                max_size: Some(10),
                trace: Some(FileTransferTrace {
                    done: Some(Arc::new(move |_| {
                        ev_default.lock().push("default-done".into());
                    })),
                    ..Default::default()
                }),
            },
        );

        // 1. Inherits defaults.
        ft.upload(
            3,
            "/a.bin",
            b"abc".as_slice(),
            &UploadFileOptions::default(),
        )
        .await
        .expect("upload with defaults");
        assert_eq!(
            *default_mock.dialed.lock(),
            vec![("proxy.local".to_string(), 30033)]
        );
        assert_eq!(*events.lock(), vec!["default-done"]);

        // 2. Per-call overrides beat bound defaults.
        ft.upload(
            3,
            "/b.bin",
            b"xyz".as_slice(),
            &UploadFileOptions {
                host: Some("custom.local".into()),
                transfer: FileTransferOptions {
                    connector: Some(override_mock.connector),
                    trace: Some(FileTransferTrace {
                        done: Some(Arc::new(move |_| {
                            ev_override.lock().push("override-done".into());
                        })),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ..Default::default()
            },
        )
        .await
        .expect("upload override");
        assert_eq!(
            *override_mock.dialed.lock(),
            vec![("custom.local".to_string(), 30033)]
        );
        assert_eq!(*events.lock(), vec!["default-done", "override-done"]);

        // 3. download inherits default max_size.
        let got = ft
            .download(
                3,
                "/c.bin",
                DownloadFileOptions {
                    transfer: FileTransferOptions {
                        connector: Some(Arc::clone(&dl_mock.connector)),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )
            .await
            .expect("download");
        assert_eq!(got, b"hi");
        assert!(matches!(
            ft.download(3, "/huge.bin", DownloadFileOptions::default())
                .await,
            Err(Error::FileTransfer(_))
        ));

        // 4. Avatar/icon methods work on AvatarOwnerClient handle; max_size default does NOT block uploads.
        let hash = ft
            .upload_avatar(b"img", &AvatarTransferOptions::default())
            .await
            .expect("upload_avatar");
        assert_eq!(hash, md5_hex(b"img"));
        let icon_id = ft
            .upload_icon(b"ico", &AvatarTransferOptions::default())
            .await
            .expect("upload_icon");
        assert_eq!(icon_id, icon_id_of(b"ico"));
        assert_eq!(
            ft.download_avatar(
                TEST_UID,
                &AvatarTransferOptions {
                    transfer: FileTransferOptions {
                        connector: Some(Arc::clone(&dl_mock.connector)),
                        ..Default::default()
                    },
                    ..Default::default()
                }
            )
            .await
            .expect("download_avatar")
            .as_deref(),
            Some(b"hi".as_slice())
        );
        assert_eq!(
            ft.download_icon(
                icon_id,
                &AvatarTransferOptions {
                    transfer: FileTransferOptions {
                        connector: Some(dl_mock.connector),
                        ..Default::default()
                    },
                    ..Default::default()
                }
            )
            .await
            .expect("download_icon")
            .as_deref(),
            Some(b"hi".as_slice())
        );

        // 5. list_active, remove_avatar, remove_icon accept Option<&CommandOptions>.
        let cmd_opts = CommandOptions {
            timeout_ms: Some(1500),
            ..Default::default()
        };
        assert!(
            ft.list_active(Some(&cmd_opts))
                .await
                .expect("list_active")
                .is_empty()
        );
        assert!(
            ft.remove_avatar(Some(&cmd_opts))
                .await
                .expect("remove_avatar")
        );
        ft.remove_icon(icon_id, Some(&cmd_opts))
            .await
            .expect("remove_icon");
    }
}
