//! TeamSpeak 6 S3 presigned file transfer API — mirrors `teamspeak-js/src/client/api/s3.ts`
//! and `teamspeak-js/src/client/api/s3-list.ts`.
//!
//! Uses pure-Rust TLS (`reqwest` with `rustls-tls`, zero OpenSSL/native-tls dependencies).
//! Every command checks `client.server_capabilities().supports_s3()` before sending anything
//! onto the wire, returning [`Error::S3Unsupported`] otherwise.

use std::collections::HashMap;
use std::fmt;
use std::sync::OnceLock;

use base64::Engine as _;
use tokio::io::{AsyncWrite, AsyncWriteExt};

use crate::Client;
use crate::Error;
use crate::command::{build_command_ordered, build_command_rows};
use crate::errors::{S3TransferError, S3TransferStage, S3UnsupportedError};
use crate::helpers::hash_password;
use crate::transfer::{DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES, TransferProgressCallback};
use crate::types::{
    AbortSignal, CompleteS3UploadOptions, FileTransferProgress, S3FileDownloadInfo, S3FileEntry,
    S3FileOptions, S3FileRename, S3FileUploadInfo, S3UploadResult,
};

use super::s3_avatars::{
    S3AvatarOptions, download_channel_zero_s3, remove_s3_avatar, remove_s3_icon, s3_avatar_path,
    s3_icon_path, upload_s3_avatar, upload_s3_icon,
};
use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS};

/// Maximum bytes read from an S3 storage HTTP error response to extract `<Code>` and a short summary.
const ERROR_BODY_LIMIT: usize = 64 * 1024;

/// Maximum length of the cleaned error body summary stored in [`S3TransferError::body_summary`].
const MAX_BODY_SUMMARY_CHARS: usize = 256;

fn default_http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("failed to build default S3 HTTP client")
    })
}

/// Options governing HTTP requests to S3 presigned URLs.
#[derive(Clone, Default)]
pub struct S3TransferOptions {
    /// Optional custom `reqwest::Client` (for custom proxy, root CA, or timeouts).
    ///
    /// Custom clients should configure `reqwest::redirect::Policy::none()`, because `reqwest`
    /// applies redirect policies per client rather than per request.
    pub http_client: Option<reqwest::Client>,
    /// Allow plaintext `http:` presigned URLs (for local development or private storage).
    ///
    /// Defaults to `None` (treated as `false`, allowing only `https:`). Other schemes such as
    /// `file:` or `ftp:` are always rejected even when `Some(true)`.
    pub allow_insecure_http: Option<bool>,
    /// Optional cancellation signal; aborts the HTTP request or body stream.
    pub signal: Option<AbortSignal>,
    /// Optional progress callback notified with `(transferred_bytes, total_bytes)`.
    pub on_progress: Option<TransferProgressCallback>,
}

impl fmt::Debug for S3TransferOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3TransferOptions")
            .field(
                "http_client",
                &self.http_client.as_ref().map(|_| "<Client>"),
            )
            .field("allow_insecure_http", &self.allow_insecure_http)
            .field("signal", &self.signal.as_ref().map(|_| "<AbortSignal>"))
            .field("on_progress", &self.on_progress.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// Options for [`download_s3_file_data`].
#[derive(Debug, Clone, Default)]
pub struct S3DownloadDataOptions {
    /// Byte offset to resume from via HTTP `Range: bytes=<seek>-` (`0` downloads from start).
    pub seek_position: u64,
    /// Underlying HTTP request options.
    pub transfer: S3TransferOptions,
}

/// Options for one-stop [`upload_s3_file`].
#[derive(Debug, Clone, Default)]
pub struct UploadS3FileOptions {
    /// Channel password in cleartext (hashed via `hash_password` as `chpw`).
    pub password: Option<String>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Underlying HTTP request options.
    pub transfer: S3TransferOptions,
}

/// Options for one-stop [`download_s3_file`] and [`download_s3_file_to_writer`].
#[derive(Debug, Clone, Default)]
pub struct DownloadS3FileOptions {
    /// Channel password in cleartext (hashed via `hash_password` as `chpw`).
    pub password: Option<String>,
    /// Byte offset to resume from via HTTP `Range: bytes=<seek>-` (`0` downloads from start).
    pub seek_position: u64,
    /// Maximum bytes allowed in memory for [`download_s3_file`] (defaults to 256 MiB).
    /// Ignored by [`download_s3_file_to_writer`].
    pub max_size: Option<usize>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Underlying HTTP request options.
    pub transfer: S3TransferOptions,
}

// ---- Capability & path validation -------------------------------------------

pub(crate) fn assert_s3(client: &Client) -> Result<(), Error> {
    let caps = client.server_capabilities();
    if !caps.supports_s3() {
        return Err(Error::S3Unsupported(S3UnsupportedError::new(
            caps.family,
            caps.version,
            caps.extensions,
        )));
    }
    Ok(())
}

/// Validate and normalize an S3 file path from the channel root (leading `/` added when absent).
///
/// Rejects ASCII control characters (`< 0x20` or `0x7f`), empty segments (`""`, trailing `/`, `//`),
/// and relative segments (`.` or `..`), matching `teamspeak-js`'s `s3Path`.
pub(crate) fn s3_path(path: &str) -> Result<String, Error> {
    let full = if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    };
    if full
        .chars()
        .any(|c| (c as u32) < 0x20 || (c as u32) == 0x7f)
    {
        return Err(Error::FileTransfer(format!(
            "the S3 file path {path:?} has a control character"
        )));
    }
    for segment in full[1..].split('/') {
        if segment.is_empty() {
            return Err(Error::FileTransfer(format!(
                "the S3 file path {path:?} has an empty segment, or names no file"
            )));
        }
        if segment == "." || segment == ".." {
            return Err(Error::FileTransfer(format!(
                "the S3 file path {path:?} has a {segment:?} segment"
            )));
        }
    }
    Ok(full)
}

// ---- Wire builders (tested directly) ----------------------------------------

pub(crate) fn build_s3_get_presigned_url(
    channel_id: u64,
    password: &str,
    key: &str,
    verb: &str,
    length: u64,
) -> String {
    // Channel and password go on row 0; file metadata goes on row 1 (TS6 returns no URL
    // when `key` is placed on row 0).
    let common = vec![
        ("chid".to_string(), channel_id.to_string()),
        ("chpw".to_string(), hash_password(password)),
    ];
    let rows = vec![
        Vec::new(),
        vec![
            ("key".to_string(), key.to_string()),
            ("verb".to_string(), verb.to_string()),
            ("length".to_string(), length.to_string()),
        ],
    ];
    build_command_rows("s3ft_getpresignedurl", &common, &rows).expect("two rows are non-empty")
}

pub(crate) fn build_s3_upload_done(channel_id: u64, password: &str) -> String {
    let cid = channel_id.to_string();
    let chpw = hash_password(password);
    build_command_ordered(
        "s3ft_upload_done_notification",
        &[("chid", cid.as_str()), ("chpw", chpw.as_str())],
    )
}

pub(crate) fn build_s3_list_files(channel_id: u64, password: &str) -> String {
    let cid = channel_id.to_string();
    let chpw = hash_password(password);
    build_command_ordered(
        "s3ft_list_files",
        &[("chid", cid.as_str()), ("chpw", chpw.as_str())],
    )
}

pub(crate) fn build_s3_delete_files(
    channel_id: u64,
    password: &str,
    keys: &[String],
) -> Option<(String, &'static str)> {
    if keys.is_empty() {
        return None;
    }
    let cid = channel_id.to_string();
    let chpw = hash_password(password);
    if keys.len() == 1 {
        let cmd = build_command_ordered(
            "s3ft_deletefile",
            &[
                ("chid", cid.as_str()),
                ("chpw", chpw.as_str()),
                ("key", keys[0].as_str()),
            ],
        );
        return Some((cmd, "s3ft_deletefile"));
    }
    // Batch command `s3ft_deletefiles` puts channel+password on row 0 and repeats `chid` on each file row.
    let common = vec![
        ("chid".to_string(), cid.clone()),
        ("chpw".to_string(), chpw),
    ];
    let mut rows: Vec<Vec<(String, String)>> = Vec::with_capacity(1 + keys.len());
    rows.push(Vec::new());
    for key in keys {
        rows.push(vec![
            ("chid".to_string(), cid.clone()),
            ("key".to_string(), key.clone()),
        ]);
    }
    let cmd = build_command_rows("s3ft_deletefiles", &common, &rows)?;
    Some((cmd, "s3ft_deletefiles"))
}

pub(crate) fn build_s3_rename_file(
    channel_id: u64,
    password: &str,
    from: &str,
    to: &str,
) -> String {
    let cid = channel_id.to_string();
    let chpw = hash_password(password);
    build_command_ordered(
        "s3ft_renamefile",
        &[
            ("chid", cid.as_str()),
            ("chpw", chpw.as_str()),
            ("key_old", from),
            ("key_new", to),
        ],
    )
}

pub(crate) fn build_s3_rename_files(
    channel_id: u64,
    password: &str,
    pairs: &[(String, String)],
) -> Option<String> {
    if pairs.is_empty() {
        return None;
    }
    let cid = channel_id.to_string();
    let chpw = hash_password(password);
    let common = vec![
        ("chid".to_string(), cid.clone()),
        ("chpw".to_string(), chpw),
    ];
    let mut rows: Vec<Vec<(String, String)>> = Vec::with_capacity(1 + pairs.len());
    rows.push(Vec::new());
    for (from, to) in pairs {
        rows.push(vec![
            ("chid".to_string(), cid.clone()),
            ("key_old".to_string(), from.clone()),
            ("key_new".to_string(), to.clone()),
        ]);
    }
    build_command_rows("s3ft_renamefiles", &common, &rows)
}

// ---- S3 list & error body parsers -------------------------------------------

/// Parse the base64-encoded JSON file list (`b64_json`) answered by `s3ft_list_files`.
pub(crate) fn parse_s3_file_list(field: &str) -> Result<Vec<S3FileEntry>, Error> {
    if field.is_empty() {
        return Ok(Vec::new());
    }
    let malformed = || {
        Error::S3Transfer(S3TransferError::new(
            S3TransferStage::List,
            "the server answered s3ft_list_files with a malformed file list",
            None,
            None,
            None,
        ))
    };
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(field)
        .map_err(|_| malformed())?;
    let value: serde_json::Value = serde_json::from_slice(&decoded).map_err(|_| malformed())?;
    let contents = value
        .get("contents")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(malformed)?;

    let mut out = Vec::with_capacity(contents.len());
    for item in contents {
        let obj = item.as_object().ok_or_else(malformed)?;
        let key = obj
            .get("key")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(malformed)?;
        let size = obj
            .get("size")
            .and_then(serde_json::Value::as_u64)
            .ok_or_else(malformed)?;
        let modified_at = obj
            .get("last_modified")
            .and_then(serde_json::Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToOwned::to_owned);
        let path = if key.starts_with('/') {
            key.to_string()
        } else {
            format!("/{key}")
        };
        out.push(S3FileEntry {
            path,
            size,
            modified_at,
        });
    }
    Ok(out)
}

fn extract_xml_code(body: &str) -> Option<String> {
    let start = body.find("<Code>")? + "<Code>".len();
    let rest = &body[start..];
    let end = rest.find("</Code>")?;
    let code = &rest[..end];
    if code.is_empty() || code.len() > 128 || code.contains('<') {
        return None;
    }
    Some(code.to_string())
}

fn summarize_error_body(body: &str) -> Option<String> {
    let collapsed: String = body.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    if collapsed.chars().count() <= MAX_BODY_SUMMARY_CHARS {
        Some(collapsed)
    } else {
        let truncated: String = collapsed.chars().take(MAX_BODY_SUMMARY_CHARS).collect();
        Some(format!("{truncated}..."))
    }
}

async fn read_body_at_most(response: &mut reqwest::Response, limit: usize) -> String {
    let mut buf = Vec::new();
    while buf.len() < limit {
        match response.chunk().await {
            Ok(Some(chunk)) => {
                let take = (limit - buf.len()).min(chunk.len());
                buf.extend_from_slice(&chunk[..take]);
            }
            Ok(None) | Err(_) => break,
        }
    }
    String::from_utf8_lossy(&buf).into_owned()
}

async fn storage_refused(
    stage: S3TransferStage,
    what: &str,
    mut response: reqwest::Response,
) -> Error {
    let status = response.status().as_u16();
    let body = read_body_at_most(&mut response, ERROR_BODY_LIMIT).await;
    let code = extract_xml_code(&body);
    let body_summary = summarize_error_body(&body);
    let message = match code {
        Some(ref c) => format!("the storage refused {what}: HTTP {status} {c}"),
        None => format!("the storage refused {what}: HTTP {status}"),
    };
    Error::S3Transfer(S3TransferError::new(
        stage,
        message,
        Some(status),
        code,
        body_summary,
    ))
}

fn check_succeeded(
    rows: &[HashMap<String, String>],
    stage: S3TransferStage,
    command: &str,
) -> Result<bool, Error> {
    let row = rows
        .iter()
        .find(|r| r.contains_key("success"))
        .ok_or_else(|| {
            Error::S3Transfer(S3TransferError::new(
                stage,
                format!("the server answered {command} with no status"),
                None,
                None,
                None,
            ))
        })?;
    Ok(row.get("success").map(String::as_str) == Some("1"))
}

// ---- Control-plane S3 commands ----------------------------------------------

async fn presign(
    client: &Client,
    channel_id: u64,
    path: &str,
    verb: &str,
    length: u64,
    options: &S3FileOptions,
) -> Result<(String, String), Error> {
    assert_s3(client)?;
    let key = s3_path(path)?;
    let cmd = build_s3_get_presigned_url(
        channel_id,
        options.password.as_deref().unwrap_or(""),
        &key,
        verb,
        length,
    );
    let timeout = options.timeout_ms.unwrap_or(CMD_TIMEOUT_MS);
    let rows = client.exec_command_with_response(&cmd, timeout).await?;
    let row = rows
        .iter()
        .find(|r| r.get("url").is_some_and(|u| !u.is_empty()))
        .ok_or_else(|| {
            Error::S3Transfer(S3TransferError::new(
                S3TransferStage::Presign,
                "s3ft_getpresignedurl returned no presigned URL",
                None,
                None,
                None,
            ))
        })?;
    let resolved_path = row
        .get("key")
        .filter(|k| !k.is_empty())
        .cloned()
        .unwrap_or(key);
    let url = row.get("url").cloned().unwrap_or_default();
    Ok((resolved_path, url))
}

/// Request a presigned `PUT` URL to upload `size` bytes to `path` in `channel_id`.
///
/// On TS6 `6.0.0-beta15+`, replacing an existing file requires `i_ft_file_delete_power`
/// (server error `2049` without it), and Windows-reserved characters (`?`, `*`, `:`, `\`,
/// `<`, `>`, `"`, `|`) are rejected server-side with `2054`.
pub async fn init_s3_file_upload(
    client: &Client,
    channel_id: u64,
    path: &str,
    size: u64,
    options: &S3FileOptions,
) -> Result<S3FileUploadInfo, Error> {
    let (resolved_path, url) = presign(client, channel_id, path, "PUT", size, options).await?;
    Ok(S3FileUploadInfo {
        channel_id,
        path: resolved_path,
        size,
        url,
    })
}

/// Request a presigned `GET` URL to download `path` from `channel_id`.
pub async fn init_s3_file_download(
    client: &Client,
    channel_id: u64,
    path: &str,
    options: &S3FileOptions,
) -> Result<S3FileDownloadInfo, Error> {
    let (resolved_path, url) = presign(client, channel_id, path, "GET", 0, options).await?;
    Ok(S3FileDownloadInfo {
        channel_id,
        path: resolved_path,
        url,
    })
}

/// Notify the TS6 server that a presigned S3 upload finished (`s3ft_upload_done_notification`).
pub async fn complete_s3_file_upload(
    client: &Client,
    info: &S3FileUploadInfo,
    options: &CompleteS3UploadOptions,
) -> Result<(), Error> {
    assert_s3(client)?;
    let cmd = build_s3_upload_done(info.channel_id, options.password.as_deref().unwrap_or(""));
    let timeout = options.timeout_ms.unwrap_or(CMD_TIMEOUT_MS);
    let rows = client.exec_command_with_response(&cmd, timeout).await?;
    if !check_succeeded(
        &rows,
        S3TransferStage::Complete,
        "s3ft_upload_done_notification",
    )? {
        return Err(Error::S3Transfer(S3TransferError::new(
            S3TransferStage::Complete,
            format!(
                "the server could not read the file list of channel {} from its storage",
                info.channel_id
            ),
            None,
            None,
            None,
        )));
    }
    Ok(())
}

/// List all files in a channel's S3 file area (`s3ft_list_files`).
///
/// On TS6 `6.0.0-beta15+`, missing `i_ft_file_browse_power` or a nonexistent channel is
/// refused with server error `2568`.
pub async fn list_s3_files(
    client: &Client,
    channel_id: u64,
    options: &S3FileOptions,
) -> Result<Vec<S3FileEntry>, Error> {
    assert_s3(client)?;
    let cmd = build_s3_list_files(channel_id, options.password.as_deref().unwrap_or(""));
    let timeout = options.timeout_ms.unwrap_or(QUERY_TIMEOUT_MS);
    let rows = client.exec_command_with_response(&cmd, timeout).await?;
    let row = rows
        .iter()
        .find(|r| r.contains_key("b64_json"))
        .ok_or_else(|| {
            Error::S3Transfer(S3TransferError::new(
                S3TransferStage::List,
                "s3ft_list_files returned no b64_json payload",
                None,
                None,
                None,
            ))
        })?;
    let field = row.get("b64_json").map(String::as_str).unwrap_or("");
    parse_s3_file_list(field)
}

/// Delete one (`s3ft_deletefile`) or multiple (`s3ft_deletefiles`) files in a channel's S3 area.
///
/// Empty `paths` is a no-op after validating S3 capability support.
pub async fn delete_s3_file(
    client: &Client,
    channel_id: u64,
    paths: &[String],
    options: &S3FileOptions,
) -> Result<(), Error> {
    assert_s3(client)?;
    let mut keys = Vec::with_capacity(paths.len());
    for p in paths {
        keys.push(s3_path(p)?);
    }
    let Some((cmd, cmd_name)) =
        build_s3_delete_files(channel_id, options.password.as_deref().unwrap_or(""), &keys)
    else {
        return Ok(());
    };
    let timeout = options.timeout_ms.unwrap_or(CMD_TIMEOUT_MS);
    let rows = client.exec_command_with_response(&cmd, timeout).await?;
    if !check_succeeded(&rows, S3TransferStage::Delete, cmd_name)? {
        let msg = if keys.len() == 1 {
            format!("the server could not delete {} from its storage", keys[0])
        } else {
            format!(
                "the server could not delete the {} files from its storage",
                keys.len()
            )
        };
        return Err(Error::S3Transfer(S3TransferError::new(
            S3TransferStage::Delete,
            msg,
            None,
            None,
            None,
        )));
    }
    Ok(())
}

/// Rename one file within a channel's S3 file area (`s3ft_renamefile`).
///
/// TS6 `6.0.0-beta15+` signs `x-amz-copy-source` properly so renames work on SigV4-verifying
/// storage (such as RustFS). Replacing an existing destination requires `i_ft_file_delete_power`
/// (`2568`), renaming a path onto itself or using Windows-reserved characters fails with `2054`,
/// and a missing source fails with [`Error::S3Transfer`].
pub async fn rename_s3_file(
    client: &Client,
    channel_id: u64,
    old_path: &str,
    new_path: &str,
    options: &S3FileOptions,
) -> Result<(), Error> {
    assert_s3(client)?;
    let from = s3_path(old_path)?;
    let to = s3_path(new_path)?;
    let cmd = build_s3_rename_file(
        channel_id,
        options.password.as_deref().unwrap_or(""),
        &from,
        &to,
    );
    let timeout = options.timeout_ms.unwrap_or(CMD_TIMEOUT_MS);
    let rows = client.exec_command_with_response(&cmd, timeout).await?;
    if !check_succeeded(&rows, S3TransferStage::Rename, "s3ft_renamefile")? {
        return Err(Error::S3Transfer(S3TransferError::new(
            S3TransferStage::Rename,
            format!("the server did not rename {from} to {to}"),
            None,
            None,
            None,
        )));
    }
    Ok(())
}

/// Rename several files within a channel's S3 file area in one batch (`s3ft_renamefiles`).
///
/// Empty `renames` is a no-op after validating S3 capability support.
pub async fn rename_s3_files(
    client: &Client,
    channel_id: u64,
    renames: &[S3FileRename],
    options: &S3FileOptions,
) -> Result<(), Error> {
    assert_s3(client)?;
    let mut pairs = Vec::with_capacity(renames.len());
    for item in renames {
        pairs.push((s3_path(&item.old_path)?, s3_path(&item.new_path)?));
    }
    let Some(cmd) = build_s3_rename_files(
        channel_id,
        options.password.as_deref().unwrap_or(""),
        &pairs,
    ) else {
        return Ok(());
    };
    let timeout = options.timeout_ms.unwrap_or(CMD_TIMEOUT_MS);
    let rows = client.exec_command_with_response(&cmd, timeout).await?;
    if !check_succeeded(&rows, S3TransferStage::Rename, "s3ft_renamefiles")? {
        let (from, to) = pairs.last().expect("pairs non-empty");
        return Err(Error::S3Transfer(S3TransferError::new(
            S3TransferStage::Rename,
            format!(
                "the server reports that the last rename of the batch, {from} to {to}, was not done"
            ),
            None,
            None,
            None,
        )));
    }
    Ok(())
}

// ---- Data-plane HTTP PUT / GET ----------------------------------------------

fn validate_presigned_url(
    stage: S3TransferStage,
    what: &str,
    url: &str,
    options: &S3TransferOptions,
) -> Result<reqwest::Url, Error> {
    let parsed = reqwest::Url::parse(url).map_err(|_| {
        Error::S3Transfer(S3TransferError::new(
            stage,
            format!("{what} received an invalid presigned URL"),
            None,
            None,
            None,
        ))
    })?;
    match parsed.scheme() {
        "https" => Ok(parsed),
        "http" if options.allow_insecure_http == Some(true) => Ok(parsed),
        "http" => Err(Error::S3Transfer(S3TransferError::new(
            stage,
            format!(
                "{what} refused an insecure http: presigned URL (pass allow_insecure_http: Some(true) to allow)"
            ),
            None,
            None,
            None,
        ))),
        scheme => Err(Error::S3Transfer(S3TransferError::new(
            stage,
            format!("{what} refused a presigned URL with unsupported scheme \"{scheme}:\""),
            None,
            None,
            None,
        ))),
    }
}

async fn send_http_request(
    req: reqwest::RequestBuilder,
    stage: S3TransferStage,
    what: &str,
    signal: Option<&AbortSignal>,
) -> Result<reqwest::Response, Error> {
    if signal.is_some_and(AbortSignal::is_aborted) {
        return Err(Error::FileTransfer(format!("{what} aborted")));
    }
    let send_fut = req.send();
    let res = match signal {
        Some(sig) => {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => {
                    return Err(Error::FileTransfer(format!("{what} aborted")));
                }
                res = send_fut => res,
            }
        }
        None => send_fut.await,
    };
    // Never include the reqwest error string verbatim because it embeds the presigned URL!
    let response = res.map_err(|_| {
        Error::S3Transfer(S3TransferError::new(
            stage,
            format!("{what} got no answer from the storage"),
            None,
            None,
            None,
        ))
    })?;
    if response.status().is_redirection() {
        let status = response.status().as_u16();
        return Err(Error::S3Transfer(S3TransferError::new(
            stage,
            format!("{what} refused a redirect from the storage (HTTP {status})"),
            Some(status),
            None,
            None,
        )));
    }
    Ok(response)
}

/// Upload bytes directly to a presigned `PUT` URL returned by [`init_s3_file_upload`].
///
/// Validates `data.len() as u64 == info.size` and URL scheme before sending, sets `Content-Length`,
/// rejects HTTP redirects, extracts `ETag` from the response headers, and never includes the
/// presigned URL in errors.
pub async fn upload_s3_file_data(
    info: &S3FileUploadInfo,
    data: &[u8],
    options: &S3TransferOptions,
) -> Result<S3UploadResult, Error> {
    if data.len() as u64 != info.size {
        return Err(Error::FileTransfer(format!(
            "the upload is signed for {} bytes and the data is {}",
            info.size,
            data.len()
        )));
    }
    let what = format!("the upload of {}", info.path);
    let parsed_url = validate_presigned_url(S3TransferStage::Upload, &what, &info.url, options)?;
    let http = options
        .http_client
        .as_ref()
        .unwrap_or_else(|| default_http_client());
    let req = http
        .put(parsed_url)
        .header(reqwest::header::CONTENT_LENGTH, info.size.to_string())
        .body(data.to_vec());

    let response =
        send_http_request(req, S3TransferStage::Upload, &what, options.signal.as_ref()).await?;
    if !response.status().is_success() {
        return Err(storage_refused(S3TransferStage::Upload, &what, response).await);
    }
    let etag = response
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|v| v.to_str().ok())
        .map(ToOwned::to_owned);
    if let Some(ref cb) = options.on_progress {
        cb(FileTransferProgress {
            transferred_bytes: info.size,
            total_bytes: info.size,
        });
    }
    Ok(S3UploadResult { etag })
}

async fn open_s3_download(
    info: &S3FileDownloadInfo,
    options: &S3DownloadDataOptions,
) -> Result<(reqwest::Response, u64), Error> {
    let seek = options.seek_position;
    let what = format!("the download of {}", info.path);
    let parsed_url = validate_presigned_url(
        S3TransferStage::Download,
        &what,
        &info.url,
        &options.transfer,
    )?;
    let http = options
        .transfer
        .http_client
        .as_ref()
        .unwrap_or_else(|| default_http_client());
    let mut req = http.get(parsed_url);
    if seek > 0 {
        req = req.header(reqwest::header::RANGE, format!("bytes={seek}-"));
    }
    let response = send_http_request(
        req,
        S3TransferStage::Download,
        &what,
        options.transfer.signal.as_ref(),
    )
    .await?;
    let status = response.status().as_u16();
    // 206 is partial content; a storage ignoring Range returns 200 and we drop the first `seek` bytes.
    if status != 200 && !(seek > 0 && status == 206) {
        return Err(storage_refused(S3TransferStage::Download, &what, response).await);
    }
    let skip = if seek > 0 && status == 200 { seek } else { 0 };
    Ok((response, skip))
}

async fn stream_s3_response<W: AsyncWrite + Unpin>(
    what: &str,
    mut response: reqwest::Response,
    mut dest: W,
    mut skip: u64,
    max_size: Option<usize>,
    options: &S3TransferOptions,
) -> Result<(), Error> {
    let total_expected = response
        .content_length()
        .map(|len| len.saturating_sub(skip));
    if let (Some(limit), Some(expected)) = (max_size, total_expected)
        && expected > limit as u64
    {
        return Err(Error::S3Transfer(S3TransferError::new(
            S3TransferStage::Download,
            format!(
                "the download is {expected} bytes, over the {limit} bytes max_size allows in memory"
            ),
            None,
            None,
            None,
        )));
    }

    let mut written: u64 = 0;
    loop {
        if options.signal.as_ref().is_some_and(AbortSignal::is_aborted) {
            return Err(Error::FileTransfer(format!("{what} aborted")));
        }
        let next_chunk = match options.signal.as_ref() {
            Some(sig) => {
                tokio::select! {
                    biased;
                    _ = sig.wait_for_abort() => {
                        return Err(Error::FileTransfer(format!("{what} aborted")));
                    }
                    chunk = response.chunk() => chunk,
                }
            }
            None => response.chunk().await,
        };
        let chunk = match next_chunk {
            Ok(Some(c)) => c,
            Ok(None) => break,
            Err(_) => {
                return Err(Error::S3Transfer(S3TransferError::new(
                    S3TransferStage::Download,
                    format!("{what} broke off"),
                    None,
                    None,
                    None,
                )));
            }
        };
        let slice = if skip > 0 {
            if skip >= chunk.len() as u64 {
                skip -= chunk.len() as u64;
                continue;
            }
            let offset = skip as usize;
            skip = 0;
            &chunk[offset..]
        } else {
            chunk.as_ref()
        };
        if slice.is_empty() {
            continue;
        }
        let next_written = written.saturating_add(slice.len() as u64);
        if let Some(limit) = max_size
            && next_written > limit as u64
        {
            return Err(Error::S3Transfer(S3TransferError::new(
                S3TransferStage::Download,
                format!("the download is over the {limit} bytes max_size allows in memory"),
                None,
                None,
                None,
            )));
        }
        dest.write_all(slice)
            .await
            .map_err(|e| Error::FileTransfer(format!("write failed: {e}")))?;
        written = next_written;
        if let Some(ref cb) = options.on_progress {
            cb(FileTransferProgress {
                transferred_bytes: written,
                total_bytes: total_expected.unwrap_or(written),
            });
        }
    }
    dest.flush()
        .await
        .map_err(|e| Error::FileTransfer(format!("flush failed: {e}")))?;
    Ok(())
}

/// Download a file from a presigned `GET` URL into `dest`.
///
/// Supports `options.seek_position` via `Range: bytes=<seek>-`, automatically skipping leading bytes
/// if the storage ignores `Range` and replies HTTP 200.
pub async fn download_s3_file_data<W: AsyncWrite + Unpin>(
    info: &S3FileDownloadInfo,
    dest: W,
    options: &S3DownloadDataOptions,
) -> Result<(), Error> {
    let what = format!("the download of {}", info.path);
    let (response, skip) = open_s3_download(info, options).await?;
    stream_s3_response(&what, response, dest, skip, None, &options.transfer).await
}

// ---- High-level one-stop S3 upload & download -------------------------------

/// Upload a file over TS6 S3 in one call:
/// `init_s3_file_upload` -> `upload_s3_file_data` -> `complete_s3_file_upload`.
pub async fn upload_s3_file(
    client: &Client,
    channel_id: u64,
    path: &str,
    data: &[u8],
    options: &UploadS3FileOptions,
) -> Result<(), Error> {
    let cmd_opts = S3FileOptions {
        password: options.password.clone(),
        timeout_ms: options.timeout_ms,
    };
    let info = init_s3_file_upload(client, channel_id, path, data.len() as u64, &cmd_opts).await?;
    let result = upload_s3_file_data(&info, data, &options.transfer).await?;
    let done_opts = CompleteS3UploadOptions {
        password: options.password.clone(),
        etag: result.etag,
        timeout_ms: options.timeout_ms,
    };
    complete_s3_file_upload(client, &info, &done_opts).await
}

/// Download a file over TS6 S3 into memory in one call (`init_s3_file_download` + HTTP GET).
///
/// Enforces `options.max_size` (default 256 MiB) both on `Content-Length` and while streaming.
pub async fn download_s3_file(
    client: &Client,
    channel_id: u64,
    path: &str,
    options: &DownloadS3FileOptions,
) -> Result<Vec<u8>, Error> {
    let max_size = options
        .max_size
        .unwrap_or(DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES);
    let cmd_opts = S3FileOptions {
        password: options.password.clone(),
        timeout_ms: options.timeout_ms,
    };
    let info = init_s3_file_download(client, channel_id, path, &cmd_opts).await?;
    let data_opts = S3DownloadDataOptions {
        seek_position: options.seek_position,
        transfer: options.transfer.clone(),
    };
    let what = format!("the download of {}", info.path);
    let (response, skip) = open_s3_download(&info, &data_opts).await?;
    let mut out = Vec::new();
    stream_s3_response(
        &what,
        response,
        &mut out,
        skip,
        Some(max_size),
        &options.transfer,
    )
    .await?;
    Ok(out)
}

/// Stream a file over TS6 S3 directly into an [`AsyncWrite`] destination without buffering it in memory.
pub async fn download_s3_file_to_writer<W: AsyncWrite + Unpin>(
    client: &Client,
    channel_id: u64,
    path: &str,
    dest: W,
    options: &DownloadS3FileOptions,
) -> Result<(), Error> {
    let cmd_opts = S3FileOptions {
        password: options.password.clone(),
        timeout_ms: options.timeout_ms,
    };
    let info = init_s3_file_download(client, channel_id, path, &cmd_opts).await?;
    let data_opts = S3DownloadDataOptions {
        seek_position: options.seek_position,
        transfer: options.transfer.clone(),
    };
    download_s3_file_data(&info, dest, &data_opts).await
}

// ---- Bound S3 file handle ---------------------------------------------------

/// Reusable defaults for an [`S3Files`] handle bound to a [`Client`]
/// — mirrors `teamspeak-js`'s `S3Defaults`.
#[derive(Clone, Default)]
pub struct S3Defaults {
    /// Default custom `reqwest::Client`.
    pub http_client: Option<reqwest::Client>,
    /// Default setting for allowing insecure `http:` presigned URLs (`None` behaves as `false`).
    pub allow_insecure_http: Option<bool>,
    /// Default maximum in-memory download size in bytes (defaults to 256 MiB when `None`).
    pub max_size: Option<usize>,
}

impl fmt::Debug for S3Defaults {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Defaults")
            .field(
                "http_client",
                &self.http_client.as_ref().map(|_| "<Client>"),
            )
            .field("allow_insecure_http", &self.allow_insecure_http)
            .field("max_size", &self.max_size)
            .finish()
    }
}

/// TeamSpeak 6 S3 presigned file, avatar, and icon handle bound to a [`Client`] with reusable
/// defaults — mirrors `teamspeak-js`'s `S3Files`.
#[derive(Clone)]
pub struct S3Files<'a> {
    client: &'a Client,
    defaults: S3Defaults,
}

impl fmt::Debug for S3Files<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3Files")
            .field("defaults", &self.defaults)
            .finish()
    }
}

impl<'a> S3Files<'a> {
    /// Bind an S3 handle to `client` with optional reusable `defaults`.
    pub fn new(client: &'a Client, defaults: S3Defaults) -> Self {
        Self { client, defaults }
    }

    /// Borrow the bound [`Client`].
    pub fn client(&self) -> &'a Client {
        self.client
    }

    /// Inspect the handle's defaults.
    pub fn defaults(&self) -> &S3Defaults {
        &self.defaults
    }

    fn merge_transfer(&self, transfer: &S3TransferOptions) -> S3TransferOptions {
        S3TransferOptions {
            http_client: transfer
                .http_client
                .clone()
                .or_else(|| self.defaults.http_client.clone()),
            allow_insecure_http: transfer
                .allow_insecure_http
                .or(self.defaults.allow_insecure_http),
            signal: transfer.signal.clone(),
            on_progress: transfer.on_progress.clone(),
        }
    }

    fn merge_avatar(&self, options: &S3AvatarOptions) -> S3AvatarOptions {
        S3AvatarOptions {
            uid: options.uid.clone(),
            timeout_ms: options.timeout_ms,
            transfer: self.merge_transfer(&options.transfer),
        }
    }

    /// Upload `data` to `path` in `channel_id` over S3. See [`upload_s3_file`].
    pub async fn upload(
        &self,
        channel_id: u64,
        path: &str,
        data: &[u8],
        options: &UploadS3FileOptions,
    ) -> Result<(), Error> {
        let merged = UploadS3FileOptions {
            password: options.password.clone(),
            timeout_ms: options.timeout_ms,
            transfer: self.merge_transfer(&options.transfer),
        };
        upload_s3_file(self.client, channel_id, path, data, &merged).await
    }

    /// Download `path` from `channel_id` over S3 into memory. See [`download_s3_file`].
    pub async fn download(
        &self,
        channel_id: u64,
        path: &str,
        options: &DownloadS3FileOptions,
    ) -> Result<Vec<u8>, Error> {
        let merged = DownloadS3FileOptions {
            password: options.password.clone(),
            seek_position: options.seek_position,
            max_size: options.max_size.or(self.defaults.max_size),
            timeout_ms: options.timeout_ms,
            transfer: self.merge_transfer(&options.transfer),
        };
        download_s3_file(self.client, channel_id, path, &merged).await
    }

    /// Stream `path` from `channel_id` over S3 into an [`AsyncWrite`] sink. See [`download_s3_file_to_writer`].
    pub async fn download_to_writer<W: AsyncWrite + Unpin>(
        &self,
        channel_id: u64,
        path: &str,
        dest: W,
        options: &DownloadS3FileOptions,
    ) -> Result<(), Error> {
        let merged = DownloadS3FileOptions {
            password: options.password.clone(),
            seek_position: options.seek_position,
            max_size: options.max_size.or(self.defaults.max_size),
            timeout_ms: options.timeout_ms,
            transfer: self.merge_transfer(&options.transfer),
        };
        download_s3_file_to_writer(self.client, channel_id, path, dest, &merged).await
    }

    /// List every file in a channel's S3 file area. See [`list_s3_files`].
    pub async fn list(
        &self,
        channel_id: u64,
        options: &S3FileOptions,
    ) -> Result<Vec<S3FileEntry>, Error> {
        list_s3_files(self.client, channel_id, options).await
    }

    /// Delete one or more files from a channel's S3 file area. See [`delete_s3_file`].
    pub async fn delete(
        &self,
        channel_id: u64,
        paths: &[String],
        options: &S3FileOptions,
    ) -> Result<(), Error> {
        delete_s3_file(self.client, channel_id, paths, options).await
    }

    /// Rename or move one file within a channel's S3 file area. See [`rename_s3_file`].
    pub async fn rename(
        &self,
        channel_id: u64,
        old_path: &str,
        new_path: &str,
        options: &S3FileOptions,
    ) -> Result<(), Error> {
        rename_s3_file(self.client, channel_id, old_path, new_path, options).await
    }

    /// Rename several files within a channel's S3 file area in one batch. See [`rename_s3_files`].
    pub async fn rename_many(
        &self,
        channel_id: u64,
        renames: &[S3FileRename],
        options: &S3FileOptions,
    ) -> Result<(), Error> {
        rename_s3_files(self.client, channel_id, renames, options).await
    }

    /// Upload `data` as this client's avatar over S3 and update `client_flag_avatar`. See [`upload_s3_avatar`].
    pub async fn upload_avatar(
        &self,
        data: &[u8],
        options: &S3AvatarOptions,
    ) -> Result<String, Error> {
        let merged = self.merge_avatar(options);
        upload_s3_avatar(self.client, data, &merged).await
    }

    /// Download the S3 avatar for `uid`, or `Ok(None)` on HTTP 404. Applies `defaults.max_size`.
    pub async fn download_avatar(
        &self,
        uid: &str,
        options: &S3AvatarOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        assert_s3(self.client)?;
        let path = s3_avatar_path(uid)?;
        let merged = self.merge_avatar(options);
        download_channel_zero_s3(self.client, &path, self.defaults.max_size, &merged).await
    }

    /// Delete this client's S3 avatar in channel 0 and clear `client_flag_avatar`. See [`remove_s3_avatar`].
    pub async fn remove_avatar(&self, options: &S3AvatarOptions) -> Result<(), Error> {
        remove_s3_avatar(self.client, options).await
    }

    /// Upload `data` as an icon under `/icons/icon_<id>` in channel 0 over S3. See [`upload_s3_icon`].
    pub async fn upload_icon(&self, data: &[u8], options: &S3AvatarOptions) -> Result<u32, Error> {
        let merged = self.merge_avatar(options);
        upload_s3_icon(self.client, data, &merged).await
    }

    /// Download an S3 icon from `/icons/icon_<id>` in channel 0, or `Ok(None)` on HTTP 404.
    /// Applies `defaults.max_size`.
    pub async fn download_icon(
        &self,
        icon_id: u32,
        options: &S3AvatarOptions,
    ) -> Result<Option<Vec<u8>>, Error> {
        assert_s3(self.client)?;
        let path = s3_icon_path(icon_id);
        let merged = self.merge_avatar(options);
        download_channel_zero_s3(self.client, &path, self.defaults.max_size, &merged).await
    }

    /// Delete an S3 icon from `/icons/icon_<id>` in channel 0. See [`remove_s3_icon`].
    pub async fn remove_icon(&self, icon_id: u32, options: &S3FileOptions) -> Result<(), Error> {
        remove_s3_icon(self.client, icon_id, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;

    #[test]
    fn s3_path_normalizes_and_rejects_traversal_empty_and_control_chars() {
        assert_eq!(s3_path("a.txt").unwrap(), "/a.txt");
        assert_eq!(s3_path("/dir/sub/file.bin").unwrap(), "/dir/sub/file.bin");

        for bad in [
            "",
            "/",
            "/dir/",
            "dir//file",
            "/.",
            "/..",
            "/a/../b",
            "/a/./b",
            "/bad\nname",
            "/bad\x00name",
            "/bad\x7fname",
        ] {
            let err = s3_path(bad).expect_err(&format!("expected failure for {bad:?}"));
            assert!(matches!(err, Error::FileTransfer(_)));
        }
    }

    #[test]
    fn s3_command_builders_match_ts6_wire_layout() {
        let pw_hash = hash_password("secret");
        let esc_hash = crate::command::escape(&pw_hash).0;

        let presign = build_s3_get_presigned_url(3, "secret", "/a/b.txt", "PUT", 42);
        assert_eq!(
            presign,
            format!(
                "s3ft_getpresignedurl chid=3 chpw={esc_hash}|key=\\/a\\/b.txt verb=PUT length=42"
            )
        );

        let done = build_s3_upload_done(3, "secret");
        assert_eq!(
            done,
            format!("s3ft_upload_done_notification chid=3 chpw={esc_hash}")
        );

        let list_cmd = build_s3_list_files(3, "");
        assert_eq!(list_cmd, "s3ft_list_files chid=3 chpw=");

        let (del_one, cmd_name) = build_s3_delete_files(3, "secret", &["/one.txt".into()]).unwrap();
        assert_eq!(cmd_name, "s3ft_deletefile");
        assert_eq!(
            del_one,
            format!("s3ft_deletefile chid=3 chpw={esc_hash} key=\\/one.txt")
        );

        let (del_many, cmd_name) =
            build_s3_delete_files(3, "", &["/a.txt".into(), "/b.txt".into()]).unwrap();
        assert_eq!(cmd_name, "s3ft_deletefiles");
        assert_eq!(
            del_many,
            "s3ft_deletefiles chid=3 chpw=|chid=3 key=\\/a.txt|chid=3 key=\\/b.txt"
        );
        assert!(build_s3_delete_files(3, "", &[]).is_none());

        let ren_one = build_s3_rename_file(3, "secret", "/a.txt", "/b.txt");
        assert_eq!(
            ren_one,
            format!("s3ft_renamefile chid=3 chpw={esc_hash} key_old=\\/a.txt key_new=\\/b.txt")
        );

        let ren_many = build_s3_rename_files(
            3,
            "",
            &[
                ("/a.txt".into(), "/b.txt".into()),
                ("/c.txt".into(), "/d.txt".into()),
            ],
        )
        .unwrap();
        assert_eq!(
            ren_many,
            "s3ft_renamefiles chid=3 chpw=|chid=3 key_old=\\/a.txt key_new=\\/b.txt|chid=3 key_old=\\/c.txt key_new=\\/d.txt"
        );
        assert!(build_s3_rename_files(3, "", &[]).is_none());
    }

    #[test]
    fn parse_s3_file_list_handles_empty_valid_and_malformed_payloads() {
        assert!(parse_s3_file_list("").unwrap().is_empty());

        let json = r#"{"contents":[{"key":"dir/a.txt","last_modified":"2026-01-02T03:04:05Z","size":12},{"key":"/b.bin","size":0}]}"#;
        let b64 = base64::engine::general_purpose::STANDARD.encode(json.as_bytes());
        let entries = parse_s3_file_list(&b64).unwrap();
        assert_eq!(
            entries,
            vec![
                S3FileEntry {
                    path: "/dir/a.txt".into(),
                    size: 12,
                    modified_at: Some("2026-01-02T03:04:05Z".into()),
                },
                S3FileEntry {
                    path: "/b.bin".into(),
                    size: 0,
                    modified_at: None,
                },
            ]
        );

        for bad in [
            "!!!not-base64!!!",
            "e30=",
            "eyJjb250ZW50cyI6W3sia2V5IjoxfV19",
        ] {
            let err = parse_s3_file_list(bad).expect_err(bad);
            assert!(matches!(
                err,
                Error::S3Transfer(S3TransferError {
                    stage: S3TransferStage::List,
                    ..
                })
            ));
        }
    }

    async fn spawn_http_mock(response_raw: Vec<u8>) -> (String, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut req_buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut content_len: usize = 0;
            let mut header_end: Option<usize> = None;
            loop {
                let n = socket.read(&mut tmp).await.unwrap();
                if n == 0 {
                    break;
                }
                req_buf.extend_from_slice(&tmp[..n]);
                if header_end.is_none()
                    && let Some(pos) = req_buf.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    let end = pos + 4;
                    header_end = Some(end);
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
            socket.write_all(&response_raw).await.unwrap();
            let _ = socket.shutdown().await;
            String::from_utf8_lossy(&req_buf).into_owned()
        });
        (
            format!(
                "http://127.0.0.1:{}/bucket/object?X-Amz-Signature=SECRET_TOKEN",
                addr.port()
            ),
            task,
        )
    }

    fn insecure_http_opts() -> S3TransferOptions {
        S3TransferOptions {
            allow_insecure_http: Some(true),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn s3_http_put_sets_content_length_extracts_etag_and_redacts_url_on_error() {
        // 1. Successful PUT (explicitly allowing loopback http:)
        let (url, req_task) = spawn_http_mock(
            b"HTTP/1.1 200 OK\r\nETag: \"deadbeef\"\r\nContent-Length: 0\r\n\r\n".to_vec(),
        )
        .await;
        let info = S3FileUploadInfo {
            channel_id: 2,
            path: "/hello.txt".into(),
            size: 5,
            url,
        };
        let res = upload_s3_file_data(&info, b"hello", &insecure_http_opts())
            .await
            .unwrap();
        assert_eq!(res.etag.as_deref(), Some("\"deadbeef\""));
        let captured = req_task.await.unwrap();
        assert!(captured.starts_with("PUT /bucket/object?X-Amz-Signature=SECRET_TOKEN HTTP/1.1"));
        assert!(captured.to_ascii_lowercase().contains("content-length: 5"));
        assert!(captured.ends_with("hello"));

        // 2. Size mismatch rejected before sending
        let mismatch = upload_s3_file_data(&info, b"too-long", &insecure_http_opts())
            .await
            .expect_err("size mismatch must fail");
        assert!(matches!(mismatch, Error::FileTransfer(_)));

        // 3. HTTP 403 XML error extracts <Code> and NEVER leaks presigned URL/signature
        let xml = "<Error><Code>AccessDenied</Code><Message>Expired</Message></Error>";
        let resp = format!(
            "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\n\r\n{xml}",
            xml.len()
        );
        let (url_err, req_task) = spawn_http_mock(resp.into_bytes()).await;
        let info_err = S3FileUploadInfo {
            channel_id: 2,
            path: "/secret.bin".into(),
            size: 3,
            url: url_err,
        };
        let err = upload_s3_file_data(&info_err, b"abc", &insecure_http_opts())
            .await
            .expect_err("403 must fail");
        let _ = req_task.await;
        match err {
            Error::S3Transfer(e) => {
                assert_eq!(e.stage, S3TransferStage::Upload);
                assert_eq!(e.status, Some(403));
                assert_eq!(e.code.as_deref(), Some("AccessDenied"));
                assert!(!e.message.contains("SECRET_TOKEN"));
                assert!(!e.message.contains("http://"));
                assert!(e.message.contains("/secret.bin"));
            }
            other => panic!("expected S3Transfer error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn s3_http_get_supports_range_206_and_200_fallback_skip() {
        // 1. 206 Partial Content
        let (url, req_task) = spawn_http_mock(
            b"HTTP/1.1 206 Partial Content\r\nContent-Length: 5\r\n\r\nworld".to_vec(),
        )
        .await;
        let info = S3FileDownloadInfo {
            channel_id: 1,
            path: "/greeting.txt".into(),
            url,
        };
        let mut out = Vec::new();
        download_s3_file_data(
            &info,
            &mut out,
            &S3DownloadDataOptions {
                seek_position: 6,
                transfer: insecure_http_opts(),
            },
        )
        .await
        .unwrap();
        assert_eq!(out, b"world");
        let captured = req_task.await.unwrap();
        assert!(captured.to_ascii_lowercase().contains("range: bytes=6-"));

        // 2. Storage ignores Range and replies 200 OK -> first 6 bytes skipped
        let (url2, req_task2) =
            spawn_http_mock(b"HTTP/1.1 200 OK\r\nContent-Length: 11\r\n\r\nhello world".to_vec())
                .await;
        let info2 = S3FileDownloadInfo {
            channel_id: 1,
            path: "/greeting.txt".into(),
            url: url2,
        };
        let mut out2 = Vec::new();
        download_s3_file_data(
            &info2,
            &mut out2,
            &S3DownloadDataOptions {
                seek_position: 6,
                transfer: insecure_http_opts(),
            },
        )
        .await
        .unwrap();
        assert_eq!(out2, b"world");
        let _ = req_task2.await;

        // 3. Network failure never leaks presigned URL
        let dead_info = S3FileDownloadInfo {
            channel_id: 1,
            path: "/dead.bin".into(),
            url: "http://127.0.0.1:1/bucket/file?X-Amz-Signature=TOP_SECRET".into(),
        };
        let err = download_s3_file_data(
            &dead_info,
            &mut Vec::new(),
            &S3DownloadDataOptions {
                seek_position: 0,
                transfer: insecure_http_opts(),
            },
        )
        .await
        .expect_err("unreachable endpoint must fail");
        assert!(!err.to_string().contains("TOP_SECRET"));
        assert!(!err.to_string().contains("http://"));
    }

    #[tokio::test]
    async fn s3_egress_rejects_http_by_default_invalid_urls_and_unsupported_schemes() {
        let up_http = S3FileUploadInfo {
            channel_id: 1,
            path: "/a.bin".into(),
            size: 3,
            url: "http://127.0.0.1:9/bucket/a.bin?X-Amz-Signature=SECRET_A".into(),
        };
        for opts in [
            S3TransferOptions::default(),
            S3TransferOptions {
                allow_insecure_http: Some(false),
                ..Default::default()
            },
        ] {
            let err = upload_s3_file_data(&up_http, b"abc", &opts)
                .await
                .expect_err("http must be refused by default");
            match err {
                Error::S3Transfer(e) => {
                    assert_eq!(e.stage, S3TransferStage::Upload);
                    assert_eq!(e.status, None);
                    assert!(e.message.contains("insecure http:"));
                    assert!(!e.message.contains("SECRET_A"));
                    assert!(!e.message.contains("127.0.0.1"));
                }
                other => panic!("expected S3Transfer error, got {other:?}"),
            }
        }

        let dl_http = S3FileDownloadInfo {
            channel_id: 1,
            path: "/b.bin".into(),
            url: "http://127.0.0.1:9/bucket/b.bin?X-Amz-Signature=SECRET_B".into(),
        };
        let dl_err = download_s3_file_data(
            &dl_http,
            &mut Vec::new(),
            &S3DownloadDataOptions::default(),
        )
        .await
        .expect_err("download over http must be refused by default");
        match dl_err {
            Error::S3Transfer(e) => {
                assert_eq!(e.stage, S3TransferStage::Download);
                assert_eq!(e.status, None);
                assert!(!e.message.contains("SECRET_B"));
            }
            other => panic!("expected S3Transfer error, got {other:?}"),
        }

        // Unsupported schemes and malformed URLs are refused EVEN when allow_insecure_http is true.
        for bad_url in [
            "file:///etc/passwd?sig=SECRET_C",
            "ftp://example.com/file?sig=SECRET_C",
            "data:text/plain;base64,SGVsbG8=?sig=SECRET_C",
            "not a url SECRET_C",
        ] {
            let bad_info = S3FileDownloadInfo {
                channel_id: 1,
                path: "/bad.bin".into(),
                url: bad_url.into(),
            };
            let err = download_s3_file_data(
                &bad_info,
                &mut Vec::new(),
                &S3DownloadDataOptions {
                    seek_position: 0,
                    transfer: insecure_http_opts(),
                },
            )
            .await
            .expect_err(&format!("must reject {bad_url}"));
            match err {
                Error::S3Transfer(e) => {
                    assert_eq!(e.stage, S3TransferStage::Download);
                    assert_eq!(e.status, None);
                    assert!(!e.message.contains("SECRET_C"));
                    assert!(!e.message.contains("/etc/passwd"));
                }
                other => panic!("expected S3Transfer error for {bad_url}, got {other:?}"),
            }
        }
    }

    #[tokio::test]
    async fn s3_http_refuses_redirects_without_following_or_leaking_location() {
        let target_listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let target_port = target_listener.local_addr().unwrap().port();
        let target_hit = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let target_hit_clone = std::sync::Arc::clone(&target_hit);
        let target_task = tokio::spawn(async move {
            if target_listener.accept().await.is_ok() {
                target_hit_clone.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        });

        for status in [301u16, 302, 307, 308] {
            let resp = format!(
                "HTTP/1.1 {status} Redirect\r\n\
                 Location: http://127.0.0.1:{target_port}/internal?token=LEAKED_TARGET\r\n\
                 Content-Length: 0\r\n\r\n"
            );
            let (url, req_task) = spawn_http_mock(resp.into_bytes()).await;
            let info = S3FileDownloadInfo {
                channel_id: 1,
                path: "/redir.bin".into(),
                url,
            };
            let err = download_s3_file_data(
                &info,
                &mut Vec::new(),
                &S3DownloadDataOptions {
                    seek_position: 0,
                    transfer: insecure_http_opts(),
                },
            )
            .await
            .expect_err(&format!("HTTP {status} redirect must fail"));
            let _ = req_task.await;
            match err {
                Error::S3Transfer(e) => {
                    assert_eq!(e.stage, S3TransferStage::Download);
                    assert_eq!(e.status, Some(status));
                    assert!(e.message.contains("redirect"));
                    assert!(!e.message.contains("SECRET_TOKEN"));
                    assert!(!e.message.contains("LEAKED_TARGET"));
                }
                other => panic!("expected S3Transfer error, got {other:?}"),
            }
        }

        // Also verify upload redirect refusal.
        let resp = format!(
            "HTTP/1.1 307 Temporary Redirect\r\n\
             Location: http://127.0.0.1:{target_port}/upload?token=LEAKED_UP\r\n\
             Content-Length: 0\r\n\r\n"
        );
        let (url, req_task) = spawn_http_mock(resp.into_bytes()).await;
        let up_info = S3FileUploadInfo {
            channel_id: 1,
            path: "/redir-up.bin".into(),
            size: 3,
            url,
        };
        let err = upload_s3_file_data(&up_info, b"abc", &insecure_http_opts())
            .await
            .expect_err("PUT 307 redirect must fail");
        let _ = req_task.await;
        match err {
            Error::S3Transfer(e) => {
                assert_eq!(e.stage, S3TransferStage::Upload);
                assert_eq!(e.status, Some(307));
                assert!(!e.message.contains("SECRET_TOKEN"));
                assert!(!e.message.contains("LEAKED_UP"));
            }
            other => panic!("expected S3Transfer error, got {other:?}"),
        }

        tokio::task::yield_now().await;
        assert!(
            !target_hit.load(std::sync::atomic::Ordering::SeqCst),
            "redirect target must never be contacted"
        );
        target_task.abort();
    }
}
