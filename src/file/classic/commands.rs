//! Classic file transfer control-plane commands and channel-0 asset paths
//! — mirrors `teamspeak-js/src/file/classic/commands.ts` and narrow client ports
//! from `teamspeak-js/src/file/classic/types.ts`.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU16, Ordering};

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::core::api::{avatar_file_name, icon_file_name, send_list};
use crate::core::command::{
    CommandExecutor, CommandOptions, CommandRequest, IconID, OnSentCallback, ParamValue,
};
use crate::core::command_name::CommandName;
use crate::core::errors::NoDataError;
use crate::core::helpers::{
    parse_js_duration_secs_ms, parse_js_i32, parse_js_num, parse_js_u16, parse_u64,
};
use crate::core::types::{
    AbortSignal, ActiveTransfer, FileDownloadInfo, FileDownloadOptions, FileEntry, FileOptions,
    FileRenameOptions, FileTransferStopOptions, FileTreeEntry, FileTreeOptions, FileUploadInfo,
    FileUploadOptions,
};
use crate::file::classic::ids::{ClientFileTransferID, ServerFileTransferID};
use crate::file::classic::transfer::as_ts_path;

/// Default recursion depth for [`list_files_recursive`].
const DEFAULT_FILE_TREE_MAX_DEPTH: usize = 16;

const CHANNEL_ZERO: u64 = 0;

/// Narrow client trait accepted by classic file transfer helpers (mirrors JS `FileClient`).
pub trait FileClient: CommandExecutor {
    /// The resolved peer host for the file transfer TCP port, with no port and no
    /// IPv6 brackets (for example `"127.0.0.1"` or `"::1"`).
    fn remote_host(&self) -> Option<String>;
}

/// A [`FileClient`] exposing its own UID for avatar storage verification (mirrors JS `AvatarOwnerClient`).
pub trait AvatarOwnerClient: FileClient {
    /// This client's unique identifier (`client_unique_identifier`).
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

// ---- Command option forwarding & row parsers --------------------------------

pub(crate) fn command_options_of(
    signal: Option<&AbortSignal>,
    timeout_ms: Option<u64>,
    on_sent: Option<&OnSentCallback>,
) -> Option<CommandOptions> {
    if signal.is_none() && timeout_ms.is_none() && on_sent.is_none() {
        return None;
    }
    Some(CommandOptions {
        signal: signal.cloned(),
        timeout_ms,
        on_sent: on_sent.cloned(),
    })
}

pub(crate) fn first_row<'a>(
    rows: &'a [HashMap<String, String>],
    command: &str,
    required_key: Option<&str>,
) -> Result<&'a HashMap<String, String>, Error> {
    let Some(row) = rows.first() else {
        return Err(Error::NoData(NoDataError::new(command)));
    };
    if let Some(key) = required_key
        && row.get(key).map(String::as_str).unwrap_or("").is_empty()
    {
        return Err(Error::NoData(NoDataError::new(command)));
    }
    Ok(row)
}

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

/// Parse an unsigned 16-bit integer matching JS `uint(row, key, 0xffff)`.
pub(crate) fn parse_uint16(raw: Option<&str>) -> u16 {
    parse_js_u16(raw.unwrap_or(""))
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
    let get = |k: &str| row.get(k).map(String::as_str);
    ActiveTransfer {
        client_id: parse_uint16(get("clid")),
        path: get("path").unwrap_or("").to_string(),
        name: get("name").unwrap_or("").to_string(),
        size: parse_u64(get("size").unwrap_or("")),
        size_done: parse_u64(get("sizedone").unwrap_or("")),
        client_file_transfer_id: parse_uint16(get("clientftfid")),
        server_file_transfer_id: parse_uint16(get("serverftfid")),
        sender: get("sender").unwrap_or("").to_string(),
        status: parse_js_i32(get("status").unwrap_or("")),
        current_speed: parse_js_num(get("current_speed").unwrap_or("")),
        average_speed: parse_js_num(get("average_speed").unwrap_or("")),
        runtime_ms: parse_js_duration_secs_ms(get("runtime").unwrap_or("")),
    }
}

fn without_trailing_slashes(path: &str) -> &str {
    path.trim_end_matches('/')
}

/// Monotonic 1..=65535 `clientftfid` generator matching JS `nextClientFileTransferID`.
static LAST_CLIENT_FILE_TRANSFER_ID: AtomicU16 = AtomicU16::new(0);

fn next_client_file_transfer_id() -> ClientFileTransferID {
    loop {
        let current = LAST_CLIENT_FILE_TRANSFER_ID.load(Ordering::Relaxed);
        let next = if current == u16::MAX { 1 } else { current + 1 };
        if LAST_CLIENT_FILE_TRANSFER_ID
            .compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
        {
            return next;
        }
    }
}

// ---- Directory & transfer control APIs --------------------------------------

/// List files and subdirectories inside `path` of a channel's file area (`ftgetfilelist`).
///
/// Server error `1281` (`DatabaseEmptyResult`) is converted to `Ok(vec![])`.
pub async fn list_files<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: u64,
    path: &str,
    options: &FileOptions,
) -> Result<Vec<FileEntry>, Error> {
    let req = CommandRequest::named(CommandName::FTGetFileList)
        .param("cid", channel_id)
        .param("path", as_ts_path(path))
        .param("cpw", options.password.as_deref().unwrap_or(""))
        .with_passwords(["cpw"]);
    let cmd_opts = command_options_of(
        options.signal.as_ref(),
        options.timeout_ms,
        options.on_sent.as_ref(),
    );
    let rows = send_list(client, req, cmd_opts).await?;
    Ok(rows.iter().map(parse_file_entry).collect())
}

/// Recursively list every file and subdirectory under `path` (`list_files` depth-first).
///
/// `options.max_depth` defaults to [`DEFAULT_FILE_TREE_MAX_DEPTH`] (`16`); `0` is rejected.
/// A directory at the depth bound is included in the result without descending into it.
pub async fn list_files_recursive<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: u64,
    path: &str,
    options: &FileTreeOptions,
) -> Result<Vec<FileTreeEntry>, Error> {
    let max_depth = options.max_depth.unwrap_or(DEFAULT_FILE_TREE_MAX_DEPTH);
    if max_depth == 0 {
        return Err(Error::Teamspeak(
            "maxDepth is a positive integer, not 0".into(),
        ));
    }
    let list_opts = FileOptions {
        password: options.password.clone(),
        signal: options.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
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

fn walk_directory<'a, C: CommandExecutor + ?Sized>(
    client: &'a C,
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

/// Query size and modification timestamp of a single file (`ftgetfileinfo`), strictly reading `rows[0]`.
pub async fn get_file_info<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: u64,
    path: &str,
    options: &FileOptions,
) -> Result<FileEntry, Error> {
    let req = CommandRequest::named(CommandName::FTGetFileInfo)
        .param("cid", channel_id)
        .param("name", as_ts_path(path))
        .param("cpw", options.password.as_deref().unwrap_or(""))
        .with_passwords(["cpw"]);
    let cmd_opts = command_options_of(
        options.signal.as_ref(),
        options.timeout_ms,
        options.on_sent.as_ref(),
    );
    let rows = client.send(req, cmd_opts).await?;
    let row = first_row(&rows, "ftgetfileinfo", None)?;
    Ok(parse_file_entry(row))
}

/// Delete one or more files in a channel's file area (`ftdeletefile`).
///
/// Multiple paths are encoded in a single `|`-batched command; empty `paths` is a no-op.
pub async fn delete_file<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: u64,
    paths: &[String],
    options: &FileOptions,
) -> Result<(), Error> {
    if paths.is_empty() {
        return Ok(());
    }
    let rows: Vec<Vec<(String, ParamValue)>> = paths
        .iter()
        .map(|p| vec![("name".to_string(), ParamValue::from(as_ts_path(p)))])
        .collect();
    let req = CommandRequest::named(CommandName::FTDeleteFile)
        .param("cid", channel_id)
        .param("cpw", options.password.as_deref().unwrap_or(""))
        .with_rows(rows)
        .with_passwords(["cpw"]);
    let cmd_opts = command_options_of(
        options.signal.as_ref(),
        options.timeout_ms,
        options.on_sent.as_ref(),
    );
    client.send(req, cmd_opts).await?;
    Ok(())
}

/// Create a directory inside a channel's file area (`ftcreatedir`).
pub async fn create_directory<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: u64,
    dirname: &str,
    options: &FileOptions,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::FTCreateDir)
        .param("cid", channel_id)
        .param("dirname", as_ts_path(dirname))
        .param("cpw", options.password.as_deref().unwrap_or(""))
        .with_passwords(["cpw"]);
    let cmd_opts = command_options_of(
        options.signal.as_ref(),
        options.timeout_ms,
        options.on_sent.as_ref(),
    );
    client.send(req, cmd_opts).await?;
    Ok(())
}

/// Rename a file within a channel or move it into another channel (`ftrenamefile`).
pub async fn rename_file<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: u64,
    old_name: &str,
    new_name: &str,
    options: &FileRenameOptions,
) -> Result<(), Error> {
    let mut req = CommandRequest::named(CommandName::FTRenameFile)
        .param("cid", channel_id)
        .param("oldname", as_ts_path(old_name))
        .param("newname", as_ts_path(new_name))
        .param("cpw", options.password.as_deref().unwrap_or(""))
        .with_passwords(["cpw", "tcpw"]);
    if let Some(tcid) = options.target_channel_id
        && tcid != 0
    {
        req = req.param("tcid", tcid).param(
            "tcpw",
            options.target_channel_password.as_deref().unwrap_or(""),
        );
    }
    let cmd_opts = command_options_of(
        options.signal.as_ref(),
        options.timeout_ms,
        options.on_sent.as_ref(),
    );
    client.send(req, cmd_opts).await?;
    Ok(())
}

/// Stop an active or negotiated file transfer on the server (`ftstop`).
pub async fn stop_file_transfer<C: CommandExecutor + ?Sized>(
    client: &C,
    server_file_transfer_id: ServerFileTransferID,
    options: &FileTransferStopOptions,
) -> Result<(), Error> {
    let req = CommandRequest::named(CommandName::FTStop)
        .param("serverftfid", server_file_transfer_id)
        .param("delete", options.remove_partial_file);
    let cmd_opts = command_options_of(
        options.signal.as_ref(),
        options.timeout_ms,
        options.on_sent.as_ref(),
    );
    client.send(req, cmd_opts).await?;
    Ok(())
}

/// List currently active file transfers on the server (`ftlist`).
///
/// Server error `1281` (`DatabaseEmptyResult`) is converted to `Ok(vec![])`.
pub async fn list_active_transfers<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<Vec<ActiveTransfer>, Error> {
    let req = CommandRequest::named(CommandName::FTList);
    let cmd_opts = options
        .and_then(|o| command_options_of(o.signal.as_ref(), o.timeout_ms, o.on_sent.as_ref()));
    let rows = send_list(client, req, cmd_opts).await?;
    Ok(rows.iter().map(parse_active_transfer).collect())
}

/// Negotiate a TCP file upload (`ftinitupload`) with overwrite and resume options.
pub async fn init_file_upload<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: u64,
    path: &str,
    size: u64,
    options: &FileUploadOptions,
) -> Result<FileUploadInfo, Error> {
    let req = CommandRequest::named(CommandName::FTInitUpload)
        .param("clientftfid", next_client_file_transfer_id())
        .param("name", as_ts_path(path))
        .param("cid", channel_id)
        .param("cpw", options.password.as_deref().unwrap_or(""))
        .param("size", size)
        .param("overwrite", options.overwrite)
        .param("resume", options.resume)
        // `proto` is required: omitting it fails the call with 1539.
        .param("proto", 0u16)
        .with_passwords(["cpw"]);
    let cmd_opts = command_options_of(
        options.signal.as_ref(),
        options.timeout_ms,
        options.on_sent.as_ref(),
    );
    let rows = client.send(req, cmd_opts).await?;
    let row = first_row(&rows, "ftinitupload", Some("ftkey"))?;
    Ok(FileUploadInfo {
        file_transfer_key: row.get("ftkey").cloned().unwrap_or_default(),
        port: parse_uint16(row.get("port").map(String::as_str)),
        size,
        seek_position: parse_u64(row.get("seekpos").map(String::as_str).unwrap_or("")),
        client_file_transfer_id: parse_uint16(row.get("clientftfid").map(String::as_str)),
        server_file_transfer_id: parse_uint16(row.get("serverftfid").map(String::as_str)),
    })
}

/// Negotiate a TCP file download (`ftinitdownload`) with optional `seek_position` resume offset.
pub async fn init_file_download<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: u64,
    path: &str,
    options: &FileDownloadOptions,
) -> Result<FileDownloadInfo, Error> {
    let req = CommandRequest::named(CommandName::FTInitDownload)
        .param("clientftfid", next_client_file_transfer_id())
        .param("name", as_ts_path(path))
        .param("cid", channel_id)
        .param("cpw", options.password.as_deref().unwrap_or(""))
        .param("seekpos", options.seek_position)
        .param("proto", 0u16)
        .with_passwords(["cpw"]);
    let cmd_opts = command_options_of(
        options.signal.as_ref(),
        options.timeout_ms,
        options.on_sent.as_ref(),
    );
    let rows = client.send(req, cmd_opts).await?;
    let row = first_row(&rows, "ftinitdownload", Some("ftkey"))?;
    Ok(FileDownloadInfo {
        file_transfer_key: row.get("ftkey").cloned().unwrap_or_default(),
        port: parse_uint16(row.get("port").map(String::as_str)),
        size: parse_u64(row.get("size").map(String::as_str).unwrap_or("")),
        seek_position: options.seek_position,
        client_file_transfer_id: parse_uint16(row.get("clientftfid").map(String::as_str)),
        server_file_transfer_id: parse_uint16(row.get("serverftfid").map(String::as_str)),
    })
}

// ---- Classic channel-0 avatar & icon paths and deletion ---------------------

/// Channel-0 classic file transfer path for a client avatar: `/<avatar_file_name(uid)>`.
pub fn classic_avatar_path(uid: &str) -> Result<String, Error> {
    Ok(format!("/{}", avatar_file_name(uid)?))
}

/// Channel-0 classic file transfer path for an icon: `/<icon_file_name(id)>` (`/icon_<id>`).
///
/// The classic server maps this path into channel 0's `icons` directory.
pub fn classic_icon_path(icon_id: IconID) -> String {
    format!("/{}", icon_file_name(icon_id))
}

/// Remove this client's own avatar (`ftdeletefile cid=0 cpw= name=/avatar_`).
///
/// Returns `Ok(true)` when an avatar was removed, `Ok(false)` when there was none (`2054`).
pub async fn remove_avatar<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<bool, Error> {
    let opts = FileOptions {
        password: None,
        signal: options.and_then(|o| o.signal.clone()),
        timeout_ms: options.and_then(|o| o.timeout_ms),
        on_sent: options.and_then(|o| o.on_sent.clone()),
    };
    match delete_file(client, CHANNEL_ZERO, &["/avatar_".to_string()], &opts).await {
        Ok(()) => Ok(true),
        Err(err) if err.is_server_error_code(ErrorCode::FileInvalidPath) => Ok(false),
        Err(err) => Err(err),
    }
}

/// Delete a custom icon file in channel 0 (`ftdeletefile cid=0 cpw= name=/icon_<id>`).
pub async fn remove_icon<C: CommandExecutor + ?Sized>(
    client: &C,
    icon_id: IconID,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let opts = FileOptions {
        password: None,
        signal: options.and_then(|o| o.signal.clone()),
        timeout_ms: options.and_then(|o| o.timeout_ms),
        on_sent: options.and_then(|o| o.on_sent.clone()),
    };
    delete_file(client, CHANNEL_ZERO, &[classic_icon_path(icon_id)], &opts).await
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use parking_lot::Mutex;

    use crate::core::command::encode_request;

    use super::*;

    type Row = HashMap<String, String>;

    fn row(pairs: &[(&str, &str)]) -> Row {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect()
    }

    fn dir(name: &str) -> Row {
        row(&[
            ("name", name),
            ("size", "0"),
            ("datetime", "1700000000"),
            ("type", "0"),
        ])
    }

    fn file(name: &str, size: u64, datetime: &str) -> Row {
        row(&[
            ("name", name),
            ("size", &size.to_string()),
            ("datetime", datetime),
            ("type", "1"),
        ])
    }

    fn server_err(code: ErrorCode) -> Error {
        Error::ServerError {
            code: code.code(),
            server_message: "refused".to_string(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        }
    }

    struct RecordingExecutor {
        replies: Mutex<VecDeque<Result<Vec<Row>, Error>>>,
        lines: Mutex<Vec<String>>,
        requests: Mutex<Vec<CommandRequest>>,
        options: Mutex<Vec<Option<CommandOptions>>>,
    }

    impl RecordingExecutor {
        fn new(replies: Vec<Result<Vec<Row>, Error>>) -> Self {
            Self {
                replies: Mutex::new(replies.into()),
                lines: Mutex::new(Vec::new()),
                requests: Mutex::new(Vec::new()),
                options: Mutex::new(Vec::new()),
            }
        }

        fn lines(&self) -> Vec<String> {
            self.lines.lock().clone()
        }

        fn requests(&self) -> Vec<CommandRequest> {
            self.requests.lock().clone()
        }

        fn seen_options(&self) -> Vec<Option<CommandOptions>> {
            self.options.lock().clone()
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for RecordingExecutor {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<Row>, Error> {
            let line = encode_request(&request, |p| format!("HASH({p})"))?;
            self.lines.lock().push(line);
            self.requests.lock().push(request);
            if let Some(ref cb) = options.as_ref().and_then(|o| o.on_sent.as_ref()) {
                cb();
            }
            self.options.lock().push(options);
            self.replies
                .lock()
                .pop_front()
                .unwrap_or_else(|| Ok(Vec::new()))
        }
    }

    struct TreeExecutor {
        tree: HashMap<String, Vec<Row>>,
        asked: Mutex<Vec<(String, String, Option<CommandOptions>)>>,
    }

    impl TreeExecutor {
        fn new(entries: Vec<(&str, Vec<Row>)>) -> Self {
            Self {
                tree: entries
                    .into_iter()
                    .map(|(k, v)| (k.to_string(), v))
                    .collect(),
                asked: Mutex::new(Vec::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for TreeExecutor {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<Row>, Error> {
            let mut path = String::new();
            let mut cpw = String::new();
            for (k, v) in &request.params {
                if k == "path"
                    && let ParamValue::String(s) = v
                {
                    path = s.clone();
                } else if k == "cpw"
                    && let ParamValue::String(s) = v
                {
                    cpw = s.clone();
                }
            }
            self.asked.lock().push((path.clone(), cpw, options));
            let normalized = if path.len() > 1 {
                path.trim_end_matches('/').to_string()
            } else {
                path
            };
            match self.tree.get(&normalized) {
                None => Err(server_err(ErrorCode::FileNotFound)),
                Some(rows) if rows.is_empty() => Err(server_err(ErrorCode::DatabaseEmptyResult)),
                Some(rows) => Ok(rows.clone()),
            }
        }
    }

    #[test]
    fn timestamp_normalization_handles_seconds_millis_micros_and_nanos() {
        assert_eq!(parse_file_timestamp_ms(None), None);
        assert_eq!(parse_file_timestamp_ms(Some("")), None);
        assert_eq!(parse_file_timestamp_ms(Some("0")), None);
        assert_eq!(parse_file_timestamp_ms(Some("-1")), None);
        assert_eq!(parse_file_timestamp_ms(Some("not-a-number")), None);

        assert_eq!(
            parse_file_timestamp_ms(Some("1700000000")),
            Some(1_700_000_000_000)
        );
        assert_eq!(
            parse_file_timestamp_ms(Some("1700000000123")),
            Some(1_700_000_000_123)
        );
        assert_eq!(
            parse_file_timestamp_ms(Some("1700000000123456")),
            Some(1_700_000_000_123)
        );
        assert_eq!(
            parse_file_timestamp_ms(Some("1700000000123456789")),
            Some(1_700_000_000_123)
        );
    }

    #[tokio::test]
    async fn list_files_and_get_file_info_pass_passwords_and_read_strictly_first_row() {
        let exec = RecordingExecutor::new(vec![
            Ok(vec![
                dir("sub"),
                file("ts3.txt", 12, "1700000000"),
                file("ts6-ms.txt", 34, "1700000000000"),
                file("ts6-ns.txt", 56, "1700000000000000000"),
                file("zero.txt", 0, "0"),
            ]),
            Err(server_err(ErrorCode::DatabaseEmptyResult)),
            // Two rows where rows[0] has a different name than target: strictly reads rows[0]!
            Ok(vec![
                row(&[
                    ("name", "/first.bin"),
                    ("size", "42"),
                    ("datetime", "1700000000000000000"),
                ]),
                row(&[
                    ("name", "/a.bin"),
                    ("size", "99"),
                    ("datetime", "1700000000000000000"),
                ]),
            ]),
            Ok(vec![]),
        ]);

        let entries = list_files(
            &exec,
            2,
            "docs",
            &FileOptions {
                password: Some("pw".into()),
                ..Default::default()
            },
        )
        .await
        .expect("list_files");
        assert_eq!(
            exec.lines()[0],
            "ftgetfilelist cid=2 path=\\/docs cpw=HASH(pw)"
        );
        assert_eq!(exec.requests()[0].passwords, vec!["cpw"]);
        assert_eq!(entries.len(), 5);
        assert!(entries[0].is_directory);
        assert_eq!(entries[1].modified_at_ms, Some(1_700_000_000_000));
        assert_eq!(entries[2].modified_at_ms, Some(1_700_000_000_000));
        assert_eq!(entries[3].modified_at_ms, Some(1_700_000_000_000));
        assert_eq!(entries[4].modified_at_ms, None);

        assert!(
            list_files(&exec, 2, "/empty", &FileOptions::default())
                .await
                .expect("empty dir")
                .is_empty()
        );

        let info = get_file_info(
            &exec,
            2,
            "a.bin",
            &FileOptions {
                password: Some("secret".into()),
                ..Default::default()
            },
        )
        .await
        .expect("get_file_info");
        assert_eq!(
            exec.lines()[2],
            "ftgetfileinfo cid=2 name=\\/a.bin cpw=HASH(secret)"
        );
        assert_eq!(info.name, "/first.bin");
        assert_eq!(info.size, 42);
        assert!(!info.is_directory);

        let missing = get_file_info(&exec, 2, "missing", &FileOptions::default())
            .await
            .expect_err("empty rows must fail with NoData");
        assert!(matches!(missing, Error::NoData(_)));
    }

    #[tokio::test]
    async fn list_files_recursive_traverses_depth_first_forwards_options_and_rejects_zero_depth() {
        let tree = TreeExecutor::new(vec![
            (
                "/",
                vec![dir("docs"), file("root.txt", 5, "1700000000"), dir("empty")],
            ),
            ("/docs", vec![file("a.txt", 10, "1700000000"), dir("deep")]),
            ("/docs/deep", vec![file("b.txt", 20, "1700000000")]),
            ("/empty", vec![]),
        ]);

        let entries = list_files_recursive(&tree, 2, "/", &FileTreeOptions::default())
            .await
            .expect("recursive");
        let summary: Vec<(&str, bool, u64)> = entries
            .iter()
            .map(|e| (e.path.as_str(), e.is_directory, e.size))
            .collect();
        assert_eq!(
            summary,
            vec![
                ("/docs", true, 0),
                ("/docs/a.txt", false, 10),
                ("/docs/deep", true, 0),
                ("/docs/deep/b.txt", false, 20),
                ("/root.txt", false, 5),
                ("/empty", true, 0),
            ]
        );

        for start in ["/docs", "docs", "/docs/"] {
            let sub = list_files_recursive(&tree, 2, start, &FileTreeOptions::default())
                .await
                .expect("sub");
            let paths: Vec<&str> = sub.iter().map(|e| e.path.as_str()).collect();
            assert_eq!(paths, vec!["/docs/a.txt", "/docs/deep", "/docs/deep/b.txt"]);
        }

        tree.asked.lock().clear();
        let depth1 = list_files_recursive(
            &tree,
            2,
            "/",
            &FileTreeOptions {
                max_depth: Some(1),
                ..Default::default()
            },
        )
        .await
        .expect("max_depth 1");
        let d1_paths: Vec<&str> = depth1.iter().map(|e| e.path.as_str()).collect();
        assert_eq!(d1_paths, vec!["/docs", "/root.txt", "/empty"]);
        assert_eq!(tree.asked.lock().len(), 1);

        tree.asked.lock().clear();
        let sig = AbortSignal::new();
        list_files_recursive(
            &tree,
            2,
            "/",
            &FileTreeOptions {
                password: Some("pw".into()),
                max_depth: Some(6),
                signal: Some(sig),
                timeout_ms: Some(9),
                on_sent: None,
            },
        )
        .await
        .expect("forward options");
        {
            let asked = tree.asked.lock();
            assert_eq!(asked.len(), 4);
            for (_, cpw, opts) in asked.iter() {
                assert_eq!(cpw, "pw");
                assert_eq!(opts.as_ref().and_then(|o| o.timeout_ms), Some(9));
                assert!(opts.as_ref().and_then(|o| o.signal.as_ref()).is_some());
            }
        }

        assert!(
            list_files_recursive(
                &tree,
                2,
                "/",
                &FileTreeOptions {
                    max_depth: Some(0),
                    ..Default::default()
                }
            )
            .await
            .is_err()
        );
        let missing = list_files_recursive(&tree, 2, "/missing", &FileTreeOptions::default())
            .await
            .expect_err("missing dir");
        assert!(missing.is_server_error_code(ErrorCode::FileNotFound));
    }

    #[tokio::test]
    async fn directory_delete_rename_stop_list_active_and_init_commands() {
        let on_sent_hits = Arc::new(AtomicUsize::new(0));
        let hits_ref = Arc::clone(&on_sent_hits);
        let exec = RecordingExecutor::new(vec![
            Ok(vec![]),
            Ok(vec![]),
            Ok(vec![]),
            Ok(vec![]),
            Ok(vec![]),
            Ok(vec![]),
            Ok(vec![]),
            Ok(vec![]),
            Ok(vec![]),
            Ok(vec![]),
            Ok(vec![row(&[
                ("clid", "7"),
                ("path", "/docs"),
                ("name", "big.bin"),
                ("size", "1000"),
                ("sizedone", "400"),
                ("clientftfid", "12"),
                ("serverftfid", "34"),
                ("sender", "1"),
                ("status", "2"),
                ("current_speed", "500.5"),
                ("average_speed", "250.25"),
                ("runtime", "3"),
            ])]),
            Err(server_err(ErrorCode::DatabaseEmptyResult)),
        ]);

        create_directory(
            &exec,
            2,
            "nested",
            &FileOptions {
                password: Some("p1".into()),
                ..Default::default()
            },
        )
        .await
        .expect("mkdir pw");
        create_directory(&exec, 2, "plain", &FileOptions::default())
            .await
            .expect("mkdir plain");
        delete_file(&exec, 2, &[], &FileOptions::default())
            .await
            .expect("empty delete is no-op");
        delete_file(&exec, 2, &["one.txt".into()], &FileOptions::default())
            .await
            .expect("delete single");
        delete_file(
            &exec,
            2,
            &["/a.txt".into(), "b.txt".into()],
            &FileOptions {
                password: Some("p2".into()),
                ..Default::default()
            },
        )
        .await
        .expect("delete batch");
        rename_file(
            &exec,
            2,
            "old.txt",
            "new.txt",
            &FileRenameOptions::default(),
        )
        .await
        .expect("rename");
        rename_file(
            &exec,
            2,
            "old.txt",
            "new.txt",
            &FileRenameOptions {
                password: Some("p3".into()),
                target_channel_id: Some(0),
                target_channel_password: Some("ignored".into()),
                ..Default::default()
            },
        )
        .await
        .expect("rename tcid=0");
        rename_file(
            &exec,
            2,
            "old.txt",
            "/moved.txt",
            &FileRenameOptions {
                password: Some("p3".into()),
                target_channel_id: Some(5),
                target_channel_password: Some("p4".into()),
                ..Default::default()
            },
        )
        .await
        .expect("rename cross channel");
        rename_file(
            &exec,
            2,
            "old.txt",
            "/moved2.txt",
            &FileRenameOptions {
                target_channel_id: Some(5),
                on_sent: Some(Arc::new(move || {
                    hits_ref.fetch_add(1, Ordering::SeqCst);
                })),
                ..Default::default()
            },
        )
        .await
        .expect("rename with on_sent");

        stop_file_transfer(&exec, 9, &FileTransferStopOptions::default())
            .await
            .expect("stop default");
        stop_file_transfer(
            &exec,
            9,
            &FileTransferStopOptions {
                remove_partial_file: true,
                ..Default::default()
            },
        )
        .await
        .expect("stop delete");

        let active = list_active_transfers(&exec, None).await.expect("ftlist");
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].client_id, 7);
        assert_eq!(active[0].client_file_transfer_id, 12);
        assert_eq!(active[0].server_file_transfer_id, 34);
        assert_eq!(active[0].runtime_ms, 3000);
        assert!(
            list_active_transfers(&exec, None)
                .await
                .expect("empty ftlist")
                .is_empty()
        );
        assert_eq!(on_sent_hits.load(Ordering::SeqCst), 1);

        assert_eq!(
            exec.lines()[..10],
            vec![
                "ftcreatedir cid=2 dirname=\\/nested cpw=HASH(p1)",
                "ftcreatedir cid=2 dirname=\\/plain cpw=",
                "ftdeletefile cid=2 cpw= name=\\/one.txt",
                "ftdeletefile cid=2 cpw=HASH(p2) name=\\/a.txt|name=\\/b.txt",
                "ftrenamefile cid=2 oldname=\\/old.txt newname=\\/new.txt cpw=",
                "ftrenamefile cid=2 oldname=\\/old.txt newname=\\/new.txt cpw=HASH(p3)",
                "ftrenamefile cid=2 oldname=\\/old.txt newname=\\/moved.txt cpw=HASH(p3) tcid=5 tcpw=HASH(p4)",
                "ftrenamefile cid=2 oldname=\\/old.txt newname=\\/moved2.txt cpw= tcid=5 tcpw=",
                "ftstop serverftfid=9 delete=0",
                "ftstop serverftfid=9 delete=1",
            ]
        );
    }

    #[tokio::test]
    async fn init_upload_and_download_assign_unique_clientftfid_and_reject_missing_ftkey() {
        let exec = RecordingExecutor::new(vec![
            Ok(vec![row(&[
                ("ftkey", "K1"),
                ("port", "30033"),
                ("seekpos", "10"),
                ("clientftfid", "1"),
                ("serverftfid", "5"),
            ])]),
            Ok(vec![row(&[
                ("ftkey", "K2"),
                ("port", "30033"),
                ("size", "99"),
                ("clientftfid", "2"),
                ("serverftfid", "6"),
            ])]),
            Ok(vec![row(&[("port", "30033")])]),
            Ok(vec![]),
        ]);

        let up = init_file_upload(
            &exec,
            2,
            "a.bin",
            100,
            &FileUploadOptions {
                password: Some("pw".into()),
                resume: true,
                ..Default::default()
            },
        )
        .await
        .expect("init upload");
        assert_eq!(
            up,
            FileUploadInfo {
                file_transfer_key: "K1".into(),
                port: 30033,
                size: 100,
                seek_position: 10,
                client_file_transfer_id: 1,
                server_file_transfer_id: 5,
            }
        );

        let dn = init_file_download(
            &exec,
            2,
            "a.bin",
            &FileDownloadOptions {
                seek_position: 20,
                ..Default::default()
            },
        )
        .await
        .expect("init download");
        assert_eq!(
            dn,
            FileDownloadInfo {
                file_transfer_key: "K2".into(),
                port: 30033,
                size: 99,
                seek_position: 20,
                client_file_transfer_id: 2,
                server_file_transfer_id: 6,
            }
        );

        let reqs = exec.requests();
        assert_eq!(reqs[0].passwords, vec!["cpw"]);
        assert_eq!(reqs[1].passwords, vec!["cpw"]);
        let param = |req: &CommandRequest, key: &str| {
            req.params
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.clone())
        };
        assert_ne!(
            param(&reqs[0], "clientftfid"),
            param(&reqs[1], "clientftfid")
        );
        assert_eq!(param(&reqs[0], "proto"), Some(ParamValue::Uint(0)));
        assert_eq!(param(&reqs[1], "proto"), Some(ParamValue::Uint(0)));

        assert!(matches!(
            init_file_upload(&exec, 2, "b.bin", 1, &FileUploadOptions::default()).await,
            Err(Error::NoData(_))
        ));
        assert!(matches!(
            init_file_download(&exec, 2, "b.bin", &FileDownloadOptions::default()).await,
            Err(Error::NoData(_))
        ));
    }

    #[tokio::test]
    async fn classic_channel_zero_paths_and_removals() {
        assert_eq!(
            classic_avatar_path("KqXRNkJgnzjGFbp0GTCPJN1ODJY=").expect("ts3"),
            "/avatar_ckkfnbdgecgajpdimgbflkhebjdaipcenneoamjg"
        );
        assert_eq!(
            classic_avatar_path("HYqkXu981igdjfxleVv2aYOmdkdumh2pFrkTSLRHG5k=").expect("ts6"),
            "/avatar_bnikkefoophmngcibninpmgfhjflpggjidkghgehgojkbnkjbgljbdeileehbljj"
        );
        assert!(classic_avatar_path("").is_err());
        assert_eq!(classic_icon_path(3_009_859_579), "/icon_3009859579");

        let sig = AbortSignal::new();
        let on_sent_hits = Arc::new(AtomicUsize::new(0));
        let hits_ref = Arc::clone(&on_sent_hits);
        let exec = RecordingExecutor::new(vec![
            Ok(vec![]),
            Err(server_err(ErrorCode::FileInvalidPath)),
            Err(server_err(ErrorCode::PermissionsClientInsufficient)),
            Ok(vec![]),
        ]);

        let opts = CommandOptions {
            signal: Some(sig),
            timeout_ms: Some(2500),
            on_sent: Some(Arc::new(move || {
                hits_ref.fetch_add(1, Ordering::SeqCst);
            })),
        };
        assert!(remove_avatar(&exec, Some(&opts)).await.expect("remove"));
        assert_eq!(exec.lines()[0], "ftdeletefile cid=0 cpw= name=\\/avatar_");
        assert_eq!(
            exec.seen_options()[0].as_ref().and_then(|o| o.timeout_ms),
            Some(2500)
        );
        assert_eq!(on_sent_hits.load(Ordering::SeqCst), 1);

        assert!(!remove_avatar(&exec, None).await.expect("2054 -> false"));
        let denied = remove_avatar(&exec, None)
            .await
            .expect_err("other error rethrows");
        assert!(denied.is_server_error_code(ErrorCode::PermissionsClientInsufficient));

        remove_icon(&exec, 5, None).await.expect("remove icon");
        assert_eq!(exec.lines()[3], "ftdeletefile cid=0 cpw= name=\\/icon_5");
    }
}
