//! Channel file browser, transfer control commands, and one-stop TCP upload/download APIs
//! — mirrors `teamspeak-js/src/core/api/files.ts` and `teamspeak-js/src/client/api/files.ts`.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncWrite};

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::core::command::{
    CommandExecutor, CommandOptions, build_command_ordered, build_command_rows,
};
use crate::core::errors::NoDataError;
use crate::core::helpers::{hash_password, parse_f64, parse_i10, parse_u16, parse_u64};
use crate::file::classic::transfer::{
    DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES, FileTransferOptions, FileTransferTrace, TransferConnector,
    as_ts_path, build_ft_delete_file_with_password, bytes_to_move, check_aborted,
    download_file_data_internal, resolve_transfer_host, upload_file_data_internal,
    upload_file_data_internal_with_skip,
};

/// Narrow client trait accepted by classic file transfer helpers (mirrors JS `FileClient`).
pub trait FileClient: CommandExecutor {
    fn remote_host(&self) -> Option<String>;
}

/// A [`FileClient`] exposing its own UID for avatar storage verification (mirrors JS `AvatarOwnerClient`).
pub trait AvatarOwnerClient: FileClient {
    fn uid(&self) -> String;
}

impl FileClient for Client {
    fn remote_host(&self) -> Option<String> {
        Client::remote_host(self)
    }
}

impl AvatarOwnerClient for Client {
    fn uid(&self) -> String {
        Client::uid(self)
    }
}
use crate::core::types::{
    ActiveTransfer, FileDownloadInfo, FileDownloadOptions, FileEntry, FileOptions,
    FileRenameOptions, FileTransferStopOptions, FileTreeEntry, FileTreeOptions, FileUploadInfo,
    FileUploadOptions,
};

use crate::core::api::{
    AvatarTransferOptions, CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS, download_avatar, download_icon,
    remove_avatar, remove_icon, upload_avatar, upload_icon,
};

/// Default recursion depth for [`list_files_recursive`].
pub const DEFAULT_FILE_TREE_MAX_DEPTH: usize = 16;

/// Window during which a dial failure still has a server-side pending slot safe to `ftstop`.
pub(crate) const DIAL_CLEANUP_WINDOW: Duration = Duration::from_secs(5);

/// Options for high-level one-stop [`upload_file`] / [`upload_file_stream`].
#[derive(Debug, Clone, Default)]
pub struct UploadFileOptions {
    /// Optional explicit file transfer host; defaults to server-reported `ip` or `client.remote_host()`.
    pub host: Option<String>,
    /// Channel password in cleartext (hashed via `hash_password` as `cpw`).
    pub password: Option<String>,
    /// Replace an existing file (`overwrite=1`); defaults to `false`.
    pub overwrite: bool,
    /// Resume an interrupted upload (`resume=1`); defaults to `false`. Mutually exclusive with `overwrite`.
    pub resume: bool,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Underlying TCP transfer options (idle timeout, abort signal, progress callback, custom connector).
    pub transfer: FileTransferOptions,
}

/// Options for high-level one-stop [`download_file`] / [`download_file_to_writer`].
#[derive(Debug, Clone, Default)]
pub struct DownloadFileOptions {
    /// Optional explicit file transfer host; defaults to server-reported `ip` or `client.remote_host()`.
    pub host: Option<String>,
    /// Channel password in cleartext (hashed via `hash_password` as `cpw`).
    pub password: Option<String>,
    /// Byte offset to start reading from (`seekpos`); defaults to `0`.
    pub seek_position: u64,
    /// Maximum bytes allowed in memory for [`download_file`] (defaults to 256 MiB).
    /// Ignored by [`download_file_to_writer`].
    pub max_size: Option<usize>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Underlying TCP transfer options (idle timeout, abort signal, progress callback, custom connector).
    pub transfer: FileTransferOptions,
}

// ---- Timestamp & row parsers ------------------------------------------------

const MAX_UNIX_SECONDS: u128 = 100_000_000_000;
const MAX_UNIX_MILLIS: u128 = 100_000_000_000_000;
const MAX_UNIX_MICROS: u128 = 100_000_000_000_000_000;

/// Normalize a TeamSpeak file timestamp (`datetime`) into Unix epoch milliseconds.
///
/// TS3 sends Unix seconds, TS6 `ftgetfilelist` sends milliseconds, and TS6 `ftgetfileinfo`
/// sends nanoseconds. `0`, negative, absent, or invalid values return `None`.
pub(crate) fn parse_file_timestamp_ms(raw: Option<&str>) -> Option<u64> {
    let text = raw?.trim();
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let val = text.parse::<u128>().ok()?;
    if val == 0 {
        return None;
    }
    let ms = if val < MAX_UNIX_SECONDS {
        val * 1_000
    } else if val < MAX_UNIX_MILLIS {
        val
    } else if val < MAX_UNIX_MICROS {
        val / 1_000
    } else {
        val / 1_000_000
    };
    u64::try_from(ms).ok()
}

pub(crate) fn parse_file_entry(row: &HashMap<String, String>) -> FileEntry {
    FileEntry {
        name: row.get("name").cloned().unwrap_or_default(),
        size: parse_u64(row.get("size").map(String::as_str).unwrap_or("")),
        modified_at_ms: parse_file_timestamp_ms(row.get("datetime").map(String::as_str)),
        is_directory: row.get("type").map(String::as_str) == Some("0"),
    }
}

fn parse_active_transfer(row: &HashMap<String, String>) -> ActiveTransfer {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    let runtime_secs = parse_f64(get("runtime"));
    let runtime_ms = if runtime_secs > 0.0 {
        (runtime_secs * 1000.0).round() as u64
    } else {
        0
    };
    ActiveTransfer {
        client_id: parse_u16(get("clid")),
        path: get("path").to_string(),
        name: get("name").to_string(),
        size: parse_u64(get("size")),
        size_done: parse_u64(get("sizedone")),
        client_file_transfer_id: parse_u16(get("clientftfid")),
        server_file_transfer_id: parse_u16(get("serverftfid")),
        sender: get("sender").to_string(),
        status: parse_i10(get("status")),
        current_speed: parse_f64(get("current_speed")),
        average_speed: parse_f64(get("average_speed")),
        runtime_ms,
    }
}

fn without_trailing_slashes(path: &str) -> &str {
    path.trim_end_matches('/')
}

// ---- Wire command builders (tested directly) --------------------------------

pub(crate) fn build_ft_get_file_list(channel_id: u64, path: &str, password: &str) -> String {
    let cid = channel_id.to_string();
    let target_path = as_ts_path(path);
    let cpw = hash_password(password);
    build_command_ordered(
        "ftgetfilelist",
        &[
            ("cid", cid.as_str()),
            ("path", target_path.as_str()),
            ("cpw", cpw.as_str()),
        ],
    )
}

pub(crate) fn build_ft_get_file_info(channel_id: u64, path: &str, password: &str) -> String {
    let cid = channel_id.to_string();
    let target_path = as_ts_path(path);
    let cpw = hash_password(password);
    build_command_ordered(
        "ftgetfileinfo",
        &[
            ("cid", cid.as_str()),
            ("name", target_path.as_str()),
            ("cpw", cpw.as_str()),
        ],
    )
}

pub(crate) fn build_ft_get_file_infos(
    channel_id: u64,
    paths: &[String],
    password: &str,
) -> Option<String> {
    if paths.is_empty() {
        return None;
    }
    let common = vec![
        ("cid".to_string(), channel_id.to_string()),
        ("cpw".to_string(), hash_password(password)),
    ];
    let rows: Vec<Vec<(String, String)>> = paths
        .iter()
        .map(|p| vec![("name".to_string(), as_ts_path(p))])
        .collect();
    build_command_rows("ftgetfileinfo", &common, &rows)
}

pub(crate) fn build_ft_create_dir(channel_id: u64, dirname: &str, password: &str) -> String {
    let cid = channel_id.to_string();
    let target = as_ts_path(dirname);
    let cpw = hash_password(password);
    build_command_ordered(
        "ftcreatedir",
        &[
            ("cid", cid.as_str()),
            ("dirname", target.as_str()),
            ("cpw", cpw.as_str()),
        ],
    )
}

pub(crate) fn build_ft_rename_file(
    channel_id: u64,
    old_name: &str,
    new_name: &str,
    options: &FileRenameOptions,
) -> String {
    let cid = channel_id.to_string();
    let old = as_ts_path(old_name);
    let new = as_ts_path(new_name);
    let cpw = hash_password(options.password.as_deref().unwrap_or(""));
    let mut params: Vec<(&str, String)> = vec![
        ("cid", cid),
        ("oldname", old),
        ("newname", new),
        ("cpw", cpw),
    ];
    if let Some(tcid) = options.target_channel_id
        && tcid != 0
    {
        params.push(("tcid", tcid.to_string()));
        params.push((
            "tcpw",
            hash_password(options.target_channel_password.as_deref().unwrap_or("")),
        ));
    }
    let refs: Vec<(&str, &str)> = params.iter().map(|(k, v)| (*k, v.as_str())).collect();
    build_command_ordered("ftrenamefile", &refs)
}

pub(crate) fn build_ft_stop(server_file_transfer_id: i32, remove_partial_file: bool) -> String {
    let id = server_file_transfer_id.to_string();
    let delete = if remove_partial_file { "1" } else { "0" };
    build_command_ordered(
        "ftstop",
        &[("serverftfid", id.as_str()), ("delete", delete)],
    )
}

// ---- Directory & transfer control APIs --------------------------------------

/// List files and subdirectories inside `path` of a channel's file area (`ftgetfilelist`).
///
/// Server error `1281` (`DatabaseEmptyResult`) is converted to `Ok(vec![])`.
pub async fn list_files(
    client: &Client,
    channel_id: u64,
    path: &str,
    options: &FileOptions,
) -> Result<Vec<FileEntry>, Error> {
    let cmd = build_ft_get_file_list(channel_id, path, options.password.as_deref().unwrap_or(""));
    let timeout = options.timeout_ms.unwrap_or(QUERY_TIMEOUT_MS);
    match client.exec_command_with_response(&cmd, timeout).await {
        Ok(rows) => Ok(rows.iter().map(parse_file_entry).collect()),
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

/// Recursively list every file and subdirectory under `path` (`list_files` depth-first).
///
/// `options.max_depth` defaults to [`DEFAULT_FILE_TREE_MAX_DEPTH`] (`16`); `0` is rejected.
/// A directory at the depth bound is included in the result without descending into it.
pub async fn list_files_recursive(
    client: &Client,
    channel_id: u64,
    path: &str,
    options: &FileTreeOptions,
) -> Result<Vec<FileTreeEntry>, Error> {
    let max_depth = options.max_depth.unwrap_or(DEFAULT_FILE_TREE_MAX_DEPTH);
    if max_depth == 0 {
        return Err(Error::Teamspeak(
            "max_depth must be a positive integer (>= 1)".into(),
        ));
    }
    let list_opts = FileOptions {
        password: options.password.clone(),
        timeout_ms: options.timeout_ms,
    };
    let mut found = Vec::new();
    walk_directory(
        client,
        channel_id,
        as_ts_path(path),
        1,
        max_depth,
        &list_opts,
        &mut found,
    )
    .await?;
    Ok(found)
}

fn walk_directory<'a>(
    client: &'a Client,
    channel_id: u64,
    directory: String,
    depth: usize,
    max_depth: usize,
    options: &'a FileOptions,
    found: &'a mut Vec<FileTreeEntry>,
) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send + 'a>> {
    Box::pin(async move {
        let entries = list_files(client, channel_id, &directory, options).await?;
        let prefix = without_trailing_slashes(&directory);
        for entry in entries {
            let entry_path = format!("{prefix}/{}", entry.name);
            let is_dir = entry.is_directory;
            found.push(FileTreeEntry {
                name: entry.name,
                path: entry_path.clone(),
                size: entry.size,
                modified_at_ms: entry.modified_at_ms,
                is_directory: is_dir,
            });
            if is_dir && depth < max_depth {
                walk_directory(
                    client,
                    channel_id,
                    entry_path,
                    depth + 1,
                    max_depth,
                    options,
                    found,
                )
                .await?;
            }
        }
        Ok(())
    })
}

/// Query size and modification timestamp of a single file (`ftgetfileinfo`).
pub async fn get_file_info(
    client: &Client,
    channel_id: u64,
    path: &str,
    options: &FileOptions,
) -> Result<FileEntry, Error> {
    let target_path = as_ts_path(path);
    let cmd = build_ft_get_file_info(
        channel_id,
        &target_path,
        options.password.as_deref().unwrap_or(""),
    );
    let timeout = options.timeout_ms.unwrap_or(QUERY_TIMEOUT_MS);
    let rows = client.exec_command_with_response(&cmd, timeout).await?;
    let row = rows
        .iter()
        .find(|r| r.get("name").is_some_and(|n| n == &target_path))
        .or_else(|| rows.first())
        .ok_or_else(|| Error::NoData(NoDataError::new("ftgetfileinfo")))?;
    Ok(parse_file_entry(row))
}

/// Query file metadata for multiple paths in one `|`-batched `ftgetfileinfo` command.
///
/// Empty `paths` returns `Ok(vec![])` without sending a command.
pub async fn get_file_infos(
    client: &Client,
    channel_id: u64,
    paths: &[String],
    options: &FileOptions,
) -> Result<Vec<FileEntry>, Error> {
    let Some(cmd) =
        build_ft_get_file_infos(channel_id, paths, options.password.as_deref().unwrap_or(""))
    else {
        return Ok(Vec::new());
    };
    let timeout = options.timeout_ms.unwrap_or(QUERY_TIMEOUT_MS);
    let rows = client.exec_command_with_response(&cmd, timeout).await?;
    Ok(rows.iter().map(parse_file_entry).collect())
}

/// Create a directory inside a channel's file area (`ftcreatedir`).
pub async fn create_directory(
    client: &Client,
    channel_id: u64,
    dirname: &str,
    options: &FileOptions,
) -> Result<(), Error> {
    let cmd = build_ft_create_dir(
        channel_id,
        dirname,
        options.password.as_deref().unwrap_or(""),
    );
    let timeout = options.timeout_ms.unwrap_or(CMD_TIMEOUT_MS);
    client.exec_command(&cmd, timeout).await
}

/// Rename a file within a channel or move it into another channel (`ftrenamefile`).
pub async fn rename_file(
    client: &Client,
    channel_id: u64,
    old_name: &str,
    new_name: &str,
    options: &FileRenameOptions,
) -> Result<(), Error> {
    let cmd = build_ft_rename_file(channel_id, old_name, new_name, options);
    let timeout = options.timeout_ms.unwrap_or(CMD_TIMEOUT_MS);
    client.exec_command(&cmd, timeout).await
}

/// Delete one or more files in a channel's file area (`ftdeletefile`).
///
/// Multiple paths are encoded in a single `|`-batched command; empty `paths` is a no-op.
pub async fn delete_file(
    client: &Client,
    channel_id: u64,
    paths: &[String],
    options: &FileOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_ft_delete_file_with_password(
        channel_id,
        paths,
        options.password.as_deref().unwrap_or(""),
    ) else {
        return Ok(());
    };
    let timeout = options.timeout_ms.unwrap_or(CMD_TIMEOUT_MS);
    client.exec_command(&cmd, timeout).await
}

/// Legacy compatibility helper for [`delete_file`] with default (empty password) options.
pub async fn file_transfer_delete_file(
    client: &Client,
    channel_id: u64,
    paths: &[String],
) -> Result<(), Error> {
    delete_file(client, channel_id, paths, &FileOptions::default()).await
}

/// Stop an active or negotiated file transfer on the server (`ftstop`).
pub async fn stop_file_transfer(
    client: &Client,
    server_file_transfer_id: i32,
    options: &FileTransferStopOptions,
) -> Result<(), Error> {
    let cmd = build_ft_stop(server_file_transfer_id, options.remove_partial_file);
    let timeout = options.timeout_ms.unwrap_or(CMD_TIMEOUT_MS);
    client.exec_command(&cmd, timeout).await
}

/// List currently active file transfers on the server (`ftlist`).
///
/// Server error `1281` (`DatabaseEmptyResult`) is converted to `Ok(vec![])`.
pub async fn list_active_transfers(client: &Client) -> Result<Vec<ActiveTransfer>, Error> {
    list_active_transfers_with_options(client, None).await
}

/// List currently active file transfers on the server (`ftlist`) with optional [`CommandOptions`].
pub async fn list_active_transfers_with_options(
    client: &Client,
    options: Option<&CommandOptions>,
) -> Result<Vec<ActiveTransfer>, Error> {
    match client
        .exec_with_options(
            "ftlist",
            Some(CommandOptions {
                signal: options.and_then(|o| o.signal.clone()),
                timeout_ms: Some(
                    options
                        .and_then(|o| o.timeout_ms)
                        .unwrap_or(QUERY_TIMEOUT_MS),
                ),
                on_sent: options.and_then(|o| o.on_sent.clone()),
            }),
        )
        .await
    {
        Ok(rows) => Ok(rows.iter().map(parse_active_transfer).collect()),
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

/// Negotiate a TCP file upload (`ftinitupload`) with overwrite and resume options.
pub async fn init_file_upload(
    client: &Client,
    channel_id: u64,
    path: &str,
    size: u64,
    options: &FileUploadOptions,
) -> Result<FileUploadInfo, Error> {
    client
        .file_transfer_init_upload_with_options(channel_id, path, size, options)
        .await
}

pub(crate) async fn init_file_upload_with_signal(
    client: &Client,
    channel_id: u64,
    path: &str,
    size: u64,
    options: &FileUploadOptions,
    signal: Option<&crate::AbortSignal>,
) -> Result<FileUploadInfo, Error> {
    client
        .file_transfer_init_upload_with_signal(channel_id, path, size, options, signal)
        .await
}

/// Negotiate a TCP file download (`ftinitdownload`) with optional `seek_position` resume offset.
pub async fn init_file_download(
    client: &Client,
    channel_id: u64,
    path: &str,
    options: &FileDownloadOptions,
) -> Result<FileDownloadInfo, Error> {
    client
        .file_transfer_init_download_with_options(channel_id, path, options)
        .await
}

pub(crate) async fn init_file_download_with_signal(
    client: &Client,
    channel_id: u64,
    path: &str,
    options: &FileDownloadOptions,
    signal: Option<&crate::AbortSignal>,
) -> Result<FileDownloadInfo, Error> {
    client
        .file_transfer_init_download_with_signal(channel_id, path, options, signal)
        .await
}

// ---- Shared verification & cleanup helpers ----------------------------------

pub(crate) async fn best_effort_stop_transfer(
    client: &Client,
    server_file_transfer_id: i32,
    remove_partial_file: bool,
) {
    let _ = tokio::time::timeout(
        DIAL_CLEANUP_WINDOW,
        stop_file_transfer(
            client,
            server_file_transfer_id,
            &FileTransferStopOptions {
                remove_partial_file,
                timeout_ms: Some(DIAL_CLEANUP_WINDOW.as_millis() as u64),
            },
        ),
    )
    .await;
}

/// Verify via `ftgetfileinfo` that the server stored exactly `expected_size` bytes at `path`.
///
/// Tolerates `2568` (`PermissionsClientInsufficient`) when the caller lacks browse power.
pub(crate) async fn verify_stored_file(
    client: &Client,
    channel_id: u64,
    path: &str,
    expected_size: u64,
    password: Option<&str>,
    timeout_ms: Option<u64>,
    signal: Option<&crate::AbortSignal>,
) -> Result<(), Error> {
    check_aborted(signal)?;
    let target_path = as_ts_path(path);
    let cmd = build_ft_get_file_info(channel_id, &target_path, password.unwrap_or(""));
    let timeout = timeout_ms.unwrap_or(QUERY_TIMEOUT_MS);
    let rows = match client
        .exec_with_options(
            &cmd,
            Some(CommandOptions {
                timeout_ms: Some(timeout),
                signal: signal.cloned(),
                ..Default::default()
            }),
        )
        .await
    {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::PermissionsClientInsufficient) => {
            return Ok(());
        }
        Err(err)
            if err.is_server_error_code(ErrorCode::FileNotFound)
                || err.is_server_error_code(ErrorCode::FileIOError)
                || err.is_server_error_code(ErrorCode::FileInvalidPath)
                || err.is_server_error_code(ErrorCode::FileNoFilesAvailable) =>
        {
            return Err(Error::FileTransfer(format!(
                "the server closed the upload but has no file {target_path}"
            )));
        }
        Err(err) => return Err(err),
    };
    let stored = rows
        .iter()
        .find(|row| row.get("name").is_some_and(|name| name == &target_path))
        .or_else(|| rows.first())
        .and_then(|row| row.get("size"))
        .and_then(|size| size.parse::<u64>().ok());
    match stored {
        Some(size) if size == expected_size => Ok(()),
        Some(size) => Err(Error::FileTransfer(format!(
            "the server closed the upload but holds {size} of the {expected_size} bytes of {target_path}"
        ))),
        None => Err(Error::FileTransfer(format!(
            "the server did not report the stored size of {target_path}"
        ))),
    }
}

// ---- High-level one-stop upload & download ----------------------------------

/// Upload an in-memory byte slice to a channel's file area in one call:
/// negotiates `ftinitupload` (honoring `overwrite`/`resume`), skips `info.seek_position` bytes
/// when resuming, streams over TCP with auto-resolved host, verifies stored file size via
/// `ftgetfileinfo`, and best-effort sends `ftstop` if dialing fails before TCP connects.
pub async fn upload_file(
    client: &Client,
    channel_id: u64,
    path: &str,
    data: &[u8],
    options: &UploadFileOptions,
) -> Result<(), Error> {
    check_aborted(options.transfer.signal.as_ref())?;
    // Validate host before negotiating so missing host never leaks an unclosed server slot.
    let pre_host = resolve_transfer_host(client, options.host.as_deref(), None)?;
    let size = data.len() as u64;
    let init_opts = FileUploadOptions {
        password: options.password.clone(),
        overwrite: options.overwrite,
        resume: options.resume,
        timeout_ms: options.timeout_ms,
    };
    let info = init_file_upload_with_signal(
        client,
        channel_id,
        path,
        size,
        &init_opts,
        options.transfer.signal.as_ref(),
    )
    .await?;
    let negotiated_at = Instant::now();
    let host = resolve_transfer_host(client, options.host.as_deref(), info.ip.as_deref())
        .unwrap_or(pre_host);

    let skip = usize::try_from(info.seek_position).map_err(|_| {
        Error::FileTransfer(format!(
            "seek position {} exceeds buffer length {}",
            info.seek_position,
            data.len()
        ))
    });
    let slice = match skip.and_then(|offset| {
        data.get(offset..).ok_or_else(|| {
            Error::FileTransfer(format!(
                "seek position {} exceeds file size {}",
                info.seek_position, size
            ))
        })
    }) {
        Ok(slice) => slice,
        Err(err) => {
            if negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW {
                best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
            }
            return Err(err);
        }
    };

    if let Err(failure) = upload_file_data_internal(&host, &info, slice, &options.transfer).await {
        if failure.should_stop_on_server(options.transfer.signal.as_ref())
            && negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW
        {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
        }
        return Err(failure.into_error());
    }

    verify_stored_file(
        client,
        channel_id,
        path,
        size,
        options.password.as_deref(),
        options.timeout_ms,
        options.transfer.signal.as_ref(),
    )
    .await
}

/// Stream a file from an [`AsyncRead`] source with known total `size` into a channel's file area.
///
/// When resuming (`options.resume = true`), the first `info.seek_position` bytes are discarded
/// from `data` after dialing (under `idle_timeout_ms` and `signal`) before sending the remainder over TCP.
pub async fn upload_file_stream<R: AsyncRead + Unpin>(
    client: &Client,
    channel_id: u64,
    path: &str,
    size: u64,
    data: R,
    options: &UploadFileOptions,
) -> Result<(), Error> {
    check_aborted(options.transfer.signal.as_ref())?;
    let pre_host = resolve_transfer_host(client, options.host.as_deref(), None)?;
    let init_opts = FileUploadOptions {
        password: options.password.clone(),
        overwrite: options.overwrite,
        resume: options.resume,
        timeout_ms: options.timeout_ms,
    };
    let info = init_file_upload_with_signal(
        client,
        channel_id,
        path,
        size,
        &init_opts,
        options.transfer.signal.as_ref(),
    )
    .await?;
    let negotiated_at = Instant::now();
    let host = resolve_transfer_host(client, options.host.as_deref(), info.ip.as_deref())
        .unwrap_or(pre_host);

    if info.seek_position > size {
        if negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
        }
        return Err(Error::FileTransfer(format!(
            "seek position {} exceeds file size {size}",
            info.seek_position
        )));
    }

    if let Err(failure) = upload_file_data_internal_with_skip(
        &host,
        &info,
        data,
        info.seek_position,
        &options.transfer,
    )
    .await
    {
        if failure.should_stop_on_server(options.transfer.signal.as_ref())
            && negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW
        {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
        }
        return Err(failure.into_error());
    }

    verify_stored_file(
        client,
        channel_id,
        path,
        size,
        options.password.as_deref(),
        options.timeout_ms,
        options.transfer.signal.as_ref(),
    )
    .await
}

/// Download a file from a channel's file area into memory in one call.
///
/// Honors `options.seek_position` for resuming, auto-fills the transfer host from `client.remote_host()`,
/// enforces `options.max_size` (default 256 MiB, stopping the server slot before dialing if exceeded),
/// and best-effort sends `ftstop` strictly on non-aborted dial failure within 5 seconds.
pub async fn download_file(
    client: &Client,
    channel_id: u64,
    path: &str,
    options: &DownloadFileOptions,
) -> Result<Vec<u8>, Error> {
    check_aborted(options.transfer.signal.as_ref())?;
    let pre_host = resolve_transfer_host(client, options.host.as_deref(), None)?;
    let max_size = options
        .max_size
        .unwrap_or(DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES);
    let init_opts = FileDownloadOptions {
        password: options.password.clone(),
        seek_position: options.seek_position,
        timeout_ms: options.timeout_ms,
    };
    let info = init_file_download_with_signal(
        client,
        channel_id,
        path,
        &init_opts,
        options.transfer.signal.as_ref(),
    )
    .await?;
    let negotiated_at = Instant::now();

    let wanted = match bytes_to_move(info.size, info.seek_position) {
        Ok(w) => w,
        Err(err) => {
            if negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW {
                best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
            }
            return Err(err);
        }
    };
    if wanted > max_size as u64 {
        if negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
        }
        return Err(Error::FileTransfer(format!(
            "the download is {wanted} bytes, over the {max_size} bytes max_size allows in memory"
        )));
    }

    let host = resolve_transfer_host(client, options.host.as_deref(), info.ip.as_deref())
        .unwrap_or(pre_host);

    let mut out = Vec::with_capacity(wanted as usize);
    if let Err(failure) =
        download_file_data_internal(&host, &info, &mut out, &options.transfer).await
    {
        if failure.should_stop_on_server(options.transfer.signal.as_ref())
            && negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW
        {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
        }
        return Err(failure.into_error());
    }
    Ok(out)
}

/// Stream a file from a channel's file area directly into an [`AsyncWrite`] destination without
/// buffering the entire file in memory.
pub async fn download_file_to_writer<W: AsyncWrite + Unpin>(
    client: &Client,
    channel_id: u64,
    path: &str,
    dest: W,
    options: &DownloadFileOptions,
) -> Result<(), Error> {
    check_aborted(options.transfer.signal.as_ref())?;
    let pre_host = resolve_transfer_host(client, options.host.as_deref(), None)?;
    let init_opts = FileDownloadOptions {
        password: options.password.clone(),
        seek_position: options.seek_position,
        timeout_ms: options.timeout_ms,
    };
    let info = init_file_download_with_signal(
        client,
        channel_id,
        path,
        &init_opts,
        options.transfer.signal.as_ref(),
    )
    .await?;
    let negotiated_at = Instant::now();
    let host = resolve_transfer_host(client, options.host.as_deref(), info.ip.as_deref())
        .unwrap_or(pre_host);

    if let Err(failure) = download_file_data_internal(&host, &info, dest, &options.transfer).await {
        if failure.should_stop_on_server(options.transfer.signal.as_ref())
            && negotiated_at.elapsed() < DIAL_CLEANUP_WINDOW
        {
            best_effort_stop_transfer(client, info.server_file_transfer_id, false).await;
        }
        return Err(failure.into_error());
    }
    Ok(())
}

// ---- Bound classic file transfer handle -------------------------------------

/// Reusable defaults for a [`FileTransfer`] handle bound to a [`Client`]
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

/// Classic TCP file, directory, avatar, and icon transfer handle bound to a [`Client`]
/// with reusable defaults — mirrors `teamspeak-js`'s `FileTransfer`.
#[derive(Clone)]
pub struct FileTransfer<'a> {
    client: &'a Client,
    defaults: FileTransferDefaults,
}

impl fmt::Debug for FileTransfer<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileTransfer")
            .field("defaults", &self.defaults)
            .finish()
    }
}

impl<'a> FileTransfer<'a> {
    /// Bind a classic file transfer handle to `client` with optional reusable `defaults`.
    pub fn new(client: &'a Client, defaults: FileTransferDefaults) -> Self {
        Self { client, defaults }
    }

    /// Borrow the bound [`Client`].
    pub fn client(&self) -> &'a Client {
        self.client
    }

    /// Inspect the handle's defaults.
    pub fn defaults(&self) -> &FileTransferDefaults {
        &self.defaults
    }

    fn merge_transfer(&self, transfer: &FileTransferOptions) -> FileTransferOptions {
        FileTransferOptions {
            idle_timeout_ms: transfer.idle_timeout_ms.or(self.defaults.idle_timeout_ms),
            signal: transfer.signal.clone(),
            on_progress: transfer.on_progress.clone(),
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
            timeout_ms: options.timeout_ms,
            transfer: self.merge_transfer(&options.transfer),
        }
    }

    fn merge_download(&self, options: &DownloadFileOptions) -> DownloadFileOptions {
        DownloadFileOptions {
            host: options.host.clone().or_else(|| self.defaults.host.clone()),
            password: options.password.clone(),
            seek_position: options.seek_position,
            max_size: options.max_size.or(self.defaults.max_size),
            timeout_ms: options.timeout_ms,
            transfer: self.merge_transfer(&options.transfer),
        }
    }

    fn merge_avatar_upload(&self, options: &AvatarTransferOptions) -> AvatarTransferOptions {
        AvatarTransferOptions {
            host: options.host.clone().or_else(|| self.defaults.host.clone()),
            max_size: options.max_size,
            uid: options.uid.clone(),
            timeout_ms: options.timeout_ms,
            transfer: self.merge_transfer(&options.transfer),
        }
    }

    fn merge_avatar_download(&self, options: &AvatarTransferOptions) -> AvatarTransferOptions {
        AvatarTransferOptions {
            host: options.host.clone().or_else(|| self.defaults.host.clone()),
            max_size: options.max_size.or(self.defaults.max_size),
            uid: options.uid.clone(),
            timeout_ms: options.timeout_ms,
            transfer: self.merge_transfer(&options.transfer),
        }
    }

    /// Upload an in-memory byte slice into `channel_id` at `path`. See [`upload_file`].
    pub async fn upload(
        &self,
        channel_id: u64,
        path: &str,
        data: &[u8],
        options: &UploadFileOptions,
    ) -> Result<(), Error> {
        let merged = self.merge_upload(options);
        upload_file(self.client, channel_id, path, data, &merged).await
    }

    /// Stream an [`AsyncRead`] source with known total `size` into `channel_id` at `path`. See [`upload_file_stream`].
    pub async fn upload_stream<R: AsyncRead + Unpin>(
        &self,
        channel_id: u64,
        path: &str,
        size: u64,
        data: R,
        options: &UploadFileOptions,
    ) -> Result<(), Error> {
        let merged = self.merge_upload(options);
        upload_file_stream(self.client, channel_id, path, size, data, &merged).await
    }

    /// Download a file from `channel_id` at `path` into memory. See [`download_file`].
    pub async fn download(
        &self,
        channel_id: u64,
        path: &str,
        options: &DownloadFileOptions,
    ) -> Result<Vec<u8>, Error> {
        let merged = self.merge_download(options);
        download_file(self.client, channel_id, path, &merged).await
    }

    /// Stream a file from `channel_id` at `path` into an [`AsyncWrite`] destination. See [`download_file_to_writer`].
    pub async fn download_to_writer<W: AsyncWrite + Unpin>(
        &self,
        channel_id: u64,
        path: &str,
        dest: W,
        options: &DownloadFileOptions,
    ) -> Result<(), Error> {
        let merged = self.merge_download(options);
        download_file_to_writer(self.client, channel_id, path, dest, &merged).await
    }

    /// Upload `data` as a channel-0 custom icon and return its CRC-32 icon ID. See [`upload_icon`].
    pub async fn upload_icon(
        &self,
        data: &[u8],
        options: &AvatarTransferOptions,
    ) -> Result<u32, Error> {
        let merged = self.merge_avatar_upload(options);
        upload_icon(self.client, data, &merged).await
    }

    /// Download a channel-0 custom icon by ID, or `Ok(None)` when absent. See [`download_icon`].
    pub async fn download_icon(
        &self,
        icon_id: u32,
        options: &AvatarTransferOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        let merged = self.merge_avatar_download(options);
        download_icon(self.client, icon_id, &merged).await
    }

    /// Delete a channel-0 custom icon file. See [`remove_icon`].
    pub async fn remove_icon(&self, icon_id: u32) -> Result<(), Error> {
        remove_icon(self.client, icon_id).await
    }

    /// Upload `data` as this client's avatar and update `client_flag_avatar`. See [`upload_avatar`].
    pub async fn upload_avatar(
        &self,
        data: &[u8],
        options: &AvatarTransferOptions,
    ) -> Result<String, Error> {
        let merged = self.merge_avatar_upload(options);
        upload_avatar(self.client, data, &merged).await
    }

    /// Download a client's avatar by UID, or `Ok(None)` when absent. See [`download_avatar`].
    pub async fn download_avatar(
        &self,
        uid: &str,
        options: &AvatarTransferOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        let merged = self.merge_avatar_download(options);
        download_avatar(self.client, uid, &merged).await
    }

    /// Delete this client's own avatar in channel 0. See [`remove_avatar`].
    pub async fn remove_avatar(&self) -> Result<bool, Error> {
        remove_avatar(self.client).await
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

    /// Inspect metadata for multiple files in `channel_id`. See [`get_file_infos`].
    pub async fn get_infos(
        &self,
        channel_id: u64,
        paths: &[String],
        options: &FileOptions,
    ) -> Result<Vec<FileEntry>, Error> {
        get_file_infos(self.client, channel_id, paths, options).await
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
    pub async fn list_active(&self) -> Result<Vec<ActiveTransfer>, Error> {
        list_active_transfers(self.client).await
    }

    /// Stop a server-side transfer by its server transfer ID. See [`stop_file_transfer`].
    pub async fn stop(
        &self,
        server_file_transfer_id: i32,
        options: &FileTransferStopOptions,
    ) -> Result<(), Error> {
        stop_file_transfer(self.client, server_file_transfer_id, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn timestamp_normalization_handles_seconds_millis_micros_and_nanos() {
        assert_eq!(parse_file_timestamp_ms(None), None);
        assert_eq!(parse_file_timestamp_ms(Some("")), None);
        assert_eq!(parse_file_timestamp_ms(Some("0")), None);
        assert_eq!(parse_file_timestamp_ms(Some("-1")), None);
        assert_eq!(parse_file_timestamp_ms(Some("not-a-number")), None);

        // TS3 seconds: 1700000000 -> 1700000000000 ms
        assert_eq!(
            parse_file_timestamp_ms(Some("1700000000")),
            Some(1_700_000_000_000)
        );
        // TS6 ftgetfilelist millis
        assert_eq!(
            parse_file_timestamp_ms(Some("1700000000123")),
            Some(1_700_000_000_123)
        );
        // Microseconds
        assert_eq!(
            parse_file_timestamp_ms(Some("1700000000123456")),
            Some(1_700_000_000_123)
        );
        // TS6 ftgetfileinfo nanoseconds
        assert_eq!(
            parse_file_timestamp_ms(Some("1700000000123456789")),
            Some(1_700_000_000_123)
        );
    }

    #[test]
    fn command_builders_hash_passwords_and_normalize_paths() {
        let pw_hash = hash_password("secret");
        let list_cmd = build_ft_get_file_list(5, "docs/sub", "secret");
        assert_eq!(
            list_cmd,
            format!(
                "ftgetfilelist cid=5 path=\\/docs\\/sub cpw={}",
                crate::core::command::escape(&pw_hash).0
            )
        );

        let info_cmd = build_ft_get_file_info(5, "docs/a.txt", "");
        assert_eq!(info_cmd, "ftgetfileinfo cid=5 name=\\/docs\\/a.txt cpw=");

        let batch_info =
            build_ft_get_file_infos(5, &["a.txt".into(), "/b.txt".into()], "secret").unwrap();
        assert_eq!(
            batch_info,
            format!(
                "ftgetfileinfo cid=5 cpw={} name=\\/a.txt|name=\\/b.txt",
                crate::core::command::escape(&pw_hash).0
            )
        );
        assert!(build_ft_get_file_infos(5, &[], "").is_none());

        let mkdir_cmd = build_ft_create_dir(5, "new dir", "secret");
        assert_eq!(
            mkdir_cmd,
            format!(
                "ftcreatedir cid=5 dirname=\\/new\\sdir cpw={}",
                crate::core::command::escape(&pw_hash).0
            )
        );

        // Same-channel rename omits tcid/tcpw even when target_channel_id is Some(0).
        let same_ch = build_ft_rename_file(
            5,
            "old.txt",
            "new.txt",
            &FileRenameOptions {
                password: Some("secret".into()),
                target_channel_id: Some(0),
                target_channel_password: Some("other".into()),
                timeout_ms: None,
            },
        );
        assert!(!same_ch.contains("tcid="));
        assert!(!same_ch.contains("tcpw="));

        // Cross-channel move sends both tcid and hashed tcpw.
        let cross_ch = build_ft_rename_file(
            5,
            "old.txt",
            "new.txt",
            &FileRenameOptions {
                password: Some("secret".into()),
                target_channel_id: Some(9),
                target_channel_password: Some("destpw".into()),
                timeout_ms: None,
            },
        );
        let dest_hash = hash_password("destpw");
        assert!(cross_ch.contains("tcid=9"));
        assert!(cross_ch.contains(&format!(
            "tcpw={}",
            crate::core::command::escape(&dest_hash).0
        )));

        assert_eq!(build_ft_stop(12, false), "ftstop serverftfid=12 delete=0");
        assert_eq!(build_ft_stop(12, true), "ftstop serverftfid=12 delete=1");
    }

    #[test]
    fn parse_file_entry_distinguishes_directories_and_files() {
        let dir = parse_file_entry(&HashMap::from([
            ("name".into(), "sub".into()),
            ("size".into(), "0".into()),
            ("datetime".into(), "1700000000".into()),
            ("type".into(), "0".into()),
        ]));
        assert!(dir.is_directory);
        assert_eq!(dir.name, "sub");
        assert_eq!(dir.size, 0);
        assert_eq!(dir.modified_at_ms, Some(1_700_000_000_000));

        let file = parse_file_entry(&HashMap::from([
            ("name".into(), "readme.txt".into()),
            ("size".into(), "128".into()),
            ("datetime".into(), "1700000000500".into()),
            ("type".into(), "1".into()),
        ]));
        assert!(!file.is_directory);
        assert_eq!(file.size, 128);
        assert_eq!(file.modified_at_ms, Some(1_700_000_000_500));

        // ftgetfileinfo rows omit `type`, which reads as is_directory = false.
        let info_row = parse_file_entry(&HashMap::from([
            ("name".into(), "/readme.txt".into()),
            ("size".into(), "128".into()),
            ("datetime".into(), "1700000000500000000".into()),
        ]));
        assert!(!info_row.is_directory);
        assert_eq!(info_row.modified_at_ms, Some(1_700_000_000_500));
    }

    #[test]
    fn parse_active_transfer_converts_runtime_to_ms() {
        let row = HashMap::from([
            ("clid".into(), "7".into()),
            ("path".into(), "/".into()),
            ("name".into(), "demo.bin".into()),
            ("size".into(), "1024".into()),
            ("sizedone".into(), "512".into()),
            ("clientftfid".into(), "3".into()),
            ("serverftfid".into(), "9".into()),
            ("sender".into(), "1".into()),
            ("status".into(), "1".into()),
            ("current_speed".into(), "256.5".into()),
            ("average_speed".into(), "200.0".into()),
            ("runtime".into(), "4".into()),
        ]);
        let active = parse_active_transfer(&row);
        assert_eq!(active.client_id, 7);
        assert_eq!(active.path, "/");
        assert_eq!(active.name, "demo.bin");
        assert_eq!(active.size, 1024);
        assert_eq!(active.size_done, 512);
        assert_eq!(active.client_file_transfer_id, 3);
        assert_eq!(active.server_file_transfer_id, 9);
        assert_eq!(active.sender, "1");
        assert_eq!(active.status, 1);
        assert_eq!(active.current_speed, 256.5);
        assert_eq!(active.average_speed, 200.0);
        assert_eq!(active.runtime_ms, 4000);
    }
}
