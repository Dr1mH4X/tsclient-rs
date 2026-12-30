//! TeamSpeak 6 S3 presigned file transfer API — mirrors `teamspeak-js/src/file/s3/s3.ts`
//! and `teamspeak-js/src/file/s3/list.ts`.
//!
//! Uses pure-Rust TLS (`reqwest` with `rustls-tls`, zero OpenSSL/native-tls dependencies).
//! Every command checks `client.server_capabilities().supports_s3()` before sending anything
//! onto the wire, returning [`Error::S3Unsupported`] otherwise.

use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};

use base64::Engine as _;
use bytes::Bytes;
use futures_core::Stream;
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};

use crate::Client;
use crate::Error;
use crate::core::bytes::{ByteSink, ByteSource};
use crate::core::command::{CommandOptions, CommandRequest, OnSentCallback, ParamValue};
use crate::core::errors::{FileTransferError, NoDataError, S3TransferError, S3UnsupportedError};
use crate::core::types::{
    AbortSignal, CompleteS3UploadOptions, S3FileDownloadInfo, S3FileEntry, S3FileOptions,
    S3FileRename, S3FileUploadInfo, S3UploadResult,
};
use crate::file::classic::transfer::DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES;

use super::avatars::{
    S3AvatarOptions, download_channel_zero_s3, remove_s3_avatar, remove_s3_icon, s3_avatar_path,
    s3_icon_path, upload_s3_avatar, upload_s3_icon,
};
use super::protocol::{S3CommandName, s3_request};

/// Maximum bytes read from an S3 storage HTTP error response to extract `<Code>`.
const ERROR_BODY_LIMIT: usize = 64 * 1024;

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
#[derive(Clone, Default)]
pub struct UploadS3FileOptions {
    /// Channel password in cleartext (hashed via `hash_password` as `chpw`).
    pub password: Option<String>,
    /// Total byte length of `data`; required for streaming [`ByteSource::Stream`] sources,
    /// optional for in-memory [`ByteSource::Bytes`] (a differing value is rejected).
    pub size: Option<u64>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when each control command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
    /// Underlying HTTP request options (including `signal`, which applies to both commands and HTTP).
    pub transfer: S3TransferOptions,
}

impl fmt::Debug for UploadS3FileOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UploadS3FileOptions")
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("size", &self.size)
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .field("transfer", &self.transfer)
            .finish()
    }
}

/// Options for one-stop [`download_s3_file`].
#[derive(Default)]
pub struct DownloadS3FileOptions<'a> {
    /// Channel password in cleartext (hashed via `hash_password` as `chpw`).
    pub password: Option<String>,
    /// Byte offset to resume from via HTTP `Range: bytes=<seek>-` (`0` downloads from start).
    pub seek_position: u64,
    /// Optional streaming destination; when set, bytes are written directly into `dest`
    /// without shutting it down, `max_size` is ignored, and [`download_s3_file`] returns `Ok(Vec::new())`.
    pub dest: Option<&'a mut ByteSink>,
    /// Maximum bytes allowed in memory when `dest` is `None` (defaults to 256 MiB).
    pub max_size: Option<usize>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when the presign command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
    /// Underlying HTTP request options (including `signal`, which applies to both command and HTTP).
    pub transfer: S3TransferOptions,
}

impl fmt::Debug for DownloadS3FileOptions<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DownloadS3FileOptions")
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
        return Err(Error::FileTransfer(FileTransferError::new(format!(
            "the S3 file path {path:?} has a control character"
        ))));
    }
    for segment in full[1..].split('/') {
        if segment.is_empty() {
            return Err(Error::FileTransfer(FileTransferError::new(format!(
                "the S3 file path {path:?} has an empty segment, or names no file"
            ))));
        }
        if segment == "." || segment == ".." {
            return Err(Error::FileTransfer(FileTransferError::new(format!(
                "the S3 file path {path:?} has a {segment:?} segment"
            ))));
        }
    }
    Ok(full)
}

// ---- Command request builders (with attached voice ResponseSpec) ------------

pub(crate) fn s3_get_presigned_url_request(
    channel_id: u64,
    password: &str,
    key: &str,
    verb: &str,
    length: u64,
) -> CommandRequest {
    // Channel and password go on row 0; file metadata goes on row 1 (TS6 returns no URL
    // when `key` is placed on row 0).
    s3_request(
        S3CommandName::GetPresignedURL,
        CommandRequest::new(S3CommandName::GetPresignedURL.as_str())
            .param("chid", channel_id)
            .param("chpw", password)
            .with_passwords(["chpw"])
            .with_rows(vec![
                Vec::new(),
                vec![
                    ("key".to_string(), ParamValue::from(key)),
                    ("verb".to_string(), ParamValue::from(verb)),
                    ("length".to_string(), ParamValue::from(length)),
                ],
            ]),
    )
}

pub(crate) fn s3_upload_done_request(channel_id: u64, password: &str) -> CommandRequest {
    s3_request(
        S3CommandName::UploadDoneNotification,
        CommandRequest::new(S3CommandName::UploadDoneNotification.as_str())
            .param("chid", channel_id)
            .param("chpw", password)
            .with_passwords(["chpw"]),
    )
}

pub(crate) fn s3_list_files_request(channel_id: u64, password: &str) -> CommandRequest {
    s3_request(
        S3CommandName::ListFiles,
        CommandRequest::new(S3CommandName::ListFiles.as_str())
            .param("chid", channel_id)
            .param("chpw", password)
            .with_passwords(["chpw"]),
    )
}

pub(crate) fn s3_delete_files_request(
    channel_id: u64,
    password: &str,
    keys: &[String],
) -> Option<(CommandRequest, &'static str)> {
    if keys.is_empty() {
        return None;
    }
    if keys.len() == 1 {
        let req = s3_request(
            S3CommandName::DeleteFile,
            CommandRequest::new(S3CommandName::DeleteFile.as_str())
                .param("chid", channel_id)
                .param("chpw", password)
                .param("key", keys[0].as_str())
                .with_passwords(["chpw"]),
        );
        return Some((req, S3CommandName::DeleteFile.as_str()));
    }
    // Batch command `s3ft_deletefiles` puts channel+password on row 0 and repeats `chid` on each file row.
    let mut rows: Vec<Vec<(String, ParamValue)>> = Vec::with_capacity(1 + keys.len());
    rows.push(Vec::new());
    for key in keys {
        rows.push(vec![
            ("chid".to_string(), ParamValue::from(channel_id)),
            ("key".to_string(), ParamValue::from(key.as_str())),
        ]);
    }
    let req = s3_request(
        S3CommandName::DeleteFiles,
        CommandRequest::new(S3CommandName::DeleteFiles.as_str())
            .param("chid", channel_id)
            .param("chpw", password)
            .with_passwords(["chpw"])
            .with_rows(rows),
    );
    Some((req, S3CommandName::DeleteFiles.as_str()))
}

pub(crate) fn s3_rename_file_request(
    channel_id: u64,
    password: &str,
    from: &str,
    to: &str,
) -> CommandRequest {
    s3_request(
        S3CommandName::RenameFile,
        CommandRequest::new(S3CommandName::RenameFile.as_str())
            .param("chid", channel_id)
            .param("chpw", password)
            .param("key_old", from)
            .param("key_new", to)
            .with_passwords(["chpw"]),
    )
}

pub(crate) fn s3_rename_files_request(
    channel_id: u64,
    password: &str,
    pairs: &[(String, String)],
) -> Option<CommandRequest> {
    if pairs.is_empty() {
        return None;
    }
    let mut rows: Vec<Vec<(String, ParamValue)>> = Vec::with_capacity(1 + pairs.len());
    rows.push(Vec::new());
    for (from, to) in pairs {
        rows.push(vec![
            ("chid".to_string(), ParamValue::from(channel_id)),
            ("key_old".to_string(), ParamValue::from(from.as_str())),
            ("key_new".to_string(), ParamValue::from(to.as_str())),
        ]);
    }
    Some(s3_request(
        S3CommandName::RenameFiles,
        CommandRequest::new(S3CommandName::RenameFiles.as_str())
            .param("chid", channel_id)
            .param("chpw", password)
            .with_passwords(["chpw"])
            .with_rows(rows),
    ))
}

// ---- S3 list & error body parsers -------------------------------------------

/// Largest non-negative IEEE 754 safe integer (`Number.MAX_SAFE_INTEGER`),
/// matching `teamspeak-js/src/file/s3/list.ts`.
const MAX_SAFE_INTEGER: u64 = (1u64 << 53) - 1;

/// Maximum magnitude in milliseconds allowed by ECMAScript `TimeClip` (`±8.64e15`).
const MAX_ECMA_TIME_MS: i64 = 8_640_000_000_000_000;

fn parse_s3_size(value: &serde_json::Value) -> Option<u64> {
    let num = value.as_number()?;
    if let Some(u) = num.as_u64() {
        return (u <= MAX_SAFE_INTEGER).then_some(u);
    }
    if let Some(f) = num.as_f64()
        && f.is_finite()
        && f >= 0.0
        && f.fract() == 0.0
        && f <= MAX_SAFE_INTEGER as f64
    {
        return Some(f as u64);
    }
    None
}

/// Decode base64 using WHATWG `forgiving-base64` (`atob`) rules:
/// strip ASCII whitespace (`\t`, `\n`, `\x0c`, `\r`, `' '`), allow omitted padding,
/// and accept non-zero trailing padding bits.
fn decode_atob(input: &str) -> Option<Vec<u8>> {
    let mut cleaned: Vec<u8> = input
        .bytes()
        .filter(|&b| !matches!(b, b'\t' | b'\n' | 0x0c | b'\r' | b' '))
        .collect();
    if cleaned.len() % 4 == 0 {
        if cleaned.ends_with(b"==") {
            cleaned.truncate(cleaned.len() - 2);
        } else if cleaned.ends_with(b"=") {
            cleaned.truncate(cleaned.len() - 1);
        }
    }
    if cleaned.len() % 4 == 1 {
        return None;
    }
    if cleaned.contains(&b'=') {
        return None;
    }
    let engine = base64::engine::GeneralPurpose::new(
        &base64::alphabet::STANDARD,
        base64::engine::GeneralPurposeConfig::new()
            .with_decode_padding_mode(base64::engine::DecodePaddingMode::RequireNone)
            .with_decode_allow_trailing_bits(true),
    );
    engine.decode(&cleaned).ok()
}

/// Parse the base64-encoded JSON file list (`b64_json`) answered by `s3ft_list_files`.
pub(crate) fn parse_s3_file_list(field: &str) -> Result<Vec<S3FileEntry>, Error> {
    if field.is_empty() {
        return Ok(Vec::new());
    }
    let malformed = || {
        Error::NoData(NoDataError::with_message(
            S3CommandName::ListFiles.as_str(),
            "the server answered s3ft_list_files with a malformed file list",
        ))
    };
    let decoded = decode_atob(field).ok_or_else(malformed)?;
    let text = String::from_utf8_lossy(&decoded);
    let value: serde_json::Value = serde_json::from_str(&text).map_err(|_| malformed())?;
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
            .and_then(parse_s3_size)
            .ok_or_else(malformed)?;
        let modified_at = obj
            .get("last_modified")
            .and_then(serde_json::Value::as_str)
            .and_then(normalize_s3_timestamp);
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

fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(month);
    let d = i64::from(day);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + i64::from(m <= 2);
    (year, m as u32, d as u32)
}

fn parse_ascii_digits<T: std::str::FromStr>(bytes: &[u8]) -> Option<T> {
    if bytes.is_empty() || !bytes.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse::<T>().ok()
}

/// Normalize an ISO 8601 `last_modified` string to canonical UTC `YYYY-MM-DDTHH:MM:SS.sssZ`,
/// matching JS `new Date(raw).toISOString()` (including calendar rollover such as `2026-02-31` ->
/// `2026-03-03T00:00:00.000Z` and `24:00:00(.000)` rollover, while returning `None` on invalid
/// timestamps).
fn normalize_s3_timestamp(s: &str) -> Option<String> {
    let b = s.as_bytes();
    if b.len() < 4 {
        return None;
    }
    let year: i64 = parse_ascii_digits(&b[0..4])?;
    let mut rest = &b[4..];
    let mut month: u32 = 1;
    let mut day: u32 = 1;
    let mut hour: u32 = 0;
    let mut min: u32 = 0;
    let mut sec: u32 = 0;
    let mut ms: u32 = 0;
    let mut offset_minutes: i64 = 0;

    if !rest.is_empty() {
        rest = rest.strip_prefix(b"-")?;
        if rest.len() < 2 {
            return None;
        }
        month = parse_ascii_digits(&rest[0..2])?;
        if !(1..=12).contains(&month) {
            return None;
        }
        rest = &rest[2..];

        if !rest.is_empty() {
            rest = rest.strip_prefix(b"-")?;
            if rest.len() < 2 {
                return None;
            }
            day = parse_ascii_digits(&rest[0..2])?;
            if !(1..=31).contains(&day) {
                return None;
            }
            rest = &rest[2..];

            if !rest.is_empty() {
                if !matches!(rest[0], b'T' | b't' | b' ') {
                    return None;
                }
                rest = &rest[1..];
                if rest.len() < 5 || rest[2] != b':' {
                    return None;
                }
                hour = parse_ascii_digits(&rest[0..2])?;
                min = parse_ascii_digits(&rest[3..5])?;
                rest = &rest[5..];

                let mut non_zero_sub_ms = false;
                if let Some(after_colon) = rest.strip_prefix(b":") {
                    if after_colon.len() < 2 {
                        return None;
                    }
                    sec = parse_ascii_digits(&after_colon[0..2])?;
                    rest = &after_colon[2..];

                    if let Some(after_dot) = rest.strip_prefix(b".") {
                        let frac_len = after_dot.iter().take_while(|c| c.is_ascii_digit()).count();
                        if frac_len == 0 {
                            return None;
                        }
                        let frac = &after_dot[..frac_len];
                        let d0 = u32::from(frac[0] - b'0');
                        let d1 = if frac_len > 1 {
                            u32::from(frac[1] - b'0')
                        } else {
                            0
                        };
                        let d2 = if frac_len > 2 {
                            u32::from(frac[2] - b'0')
                        } else {
                            0
                        };
                        ms = d0 * 100 + d1 * 10 + d2;
                        if frac_len > 3 && frac[3..].iter().any(|&c| c != b'0') {
                            non_zero_sub_ms = true;
                        }
                        rest = &after_dot[frac_len..];
                    }
                }

                if hour == 24 {
                    if min != 0 || sec != 0 || ms != 0 || non_zero_sub_ms {
                        return None;
                    }
                } else if hour > 23 || min > 59 || sec > 59 {
                    return None;
                }

                if !rest.is_empty() && rest != b"Z" && rest != b"z" {
                    let sign: i64 = match rest[0] {
                        b'+' => 1,
                        b'-' => -1,
                        _ => return None,
                    };
                    let tz = &rest[1..];
                    let (tz_h, tz_m): (u32, u32) = if tz.len() == 5 && tz[2] == b':' {
                        (
                            parse_ascii_digits(&tz[0..2])?,
                            parse_ascii_digits(&tz[3..5])?,
                        )
                    } else if tz.len() == 4 {
                        (
                            parse_ascii_digits(&tz[0..2])?,
                            parse_ascii_digits(&tz[2..4])?,
                        )
                    } else {
                        return None;
                    };
                    if tz_h > 23 || tz_m > 59 {
                        return None;
                    }
                    offset_minutes = sign * (i64::from(tz_h) * 60 + i64::from(tz_m));
                }
            }
        }
    }

    // ECMA-262 MakeDay adds `(day - 1)` to the first day of `(year, month)`, rolling over
    // dates like `2026-02-31` -> `2026-03-03`.
    let base_days = days_from_civil(year, month, 1) + i64::from(day - 1);
    let total_ms = base_days
        .checked_mul(86_400_000)?
        .checked_add(i64::from(hour) * 3_600_000)?
        .checked_add(i64::from(min) * 60_000)?
        .checked_add(i64::from(sec) * 1_000)?
        .checked_add(i64::from(ms))?
        .checked_sub(offset_minutes * 60_000)?;

    if total_ms.abs() > MAX_ECMA_TIME_MS {
        return None;
    }

    let out_days = total_ms.div_euclid(86_400_000);
    let rem_ms = total_ms.rem_euclid(86_400_000) as u32;
    let (out_y, out_m, out_d) = civil_from_days(out_days);
    let out_h = rem_ms / 3_600_000;
    let out_min = (rem_ms % 3_600_000) / 60_000;
    let out_s = (rem_ms % 60_000) / 1_000;
    let out_ms = rem_ms % 1_000;

    if (0..=9999).contains(&out_y) {
        Some(format!(
            "{out_y:04}-{out_m:02}-{out_d:02}T{out_h:02}:{out_min:02}:{out_s:02}.{out_ms:03}Z"
        ))
    } else if out_y < 0 {
        Some(format!(
            "-{:06}-{out_m:02}-{out_d:02}T{out_h:02}:{out_min:02}:{out_s:02}.{out_ms:03}Z",
            out_y.unsigned_abs()
        ))
    } else {
        Some(format!(
            "+{out_y:06}-{out_m:02}-{out_d:02}T{out_h:02}:{out_min:02}:{out_s:02}.{out_ms:03}Z"
        ))
    }
}

/// Extract the first valid `<Code>...</Code>` element (1..=128 non-`<` chars),
/// scanning past malformed earlier `<Code>` tags (matching JS `/<Code>([^<]{1,128})<\/Code>/`).
fn extract_xml_code(body: &str) -> Option<String> {
    let mut cursor = body;
    while let Some(open) = cursor.find("<Code>") {
        let after_open = &cursor[open + "<Code>".len()..];
        let Some(close) = after_open.find("</Code>") else {
            return None;
        };
        let code = &after_open[..close];
        if !code.is_empty() && code.chars().count() <= 128 && !code.contains('<') {
            return Some(code.to_string());
        }
        cursor = after_open;
    }
    None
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

async fn storage_refused(what: &str, mut response: reqwest::Response) -> Error {
    let status = response.status().as_u16();
    let body = read_body_at_most(&mut response, ERROR_BODY_LIMIT).await;
    let code = extract_xml_code(&body);
    let message = match code {
        Some(ref c) => format!("the storage refused {what}: HTTP {status} {c}"),
        None => format!("the storage refused {what}: HTTP {status}"),
    };
    Error::S3Transfer(S3TransferError::new(message, Some(status), code, None))
}

fn check_succeeded(rows: &[HashMap<String, String>], command: &str) -> Result<bool, Error> {
    let row = rows
        .iter()
        .find(|r| r.contains_key("success"))
        .ok_or_else(|| Error::NoData(NoDataError::new(command)))?;
    Ok(row.get("success").map(String::as_str) == Some("1"))
}

fn command_options_from_file(options: &S3FileOptions) -> CommandOptions {
    CommandOptions {
        signal: options.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    }
}

fn command_options_from_complete(options: &CompleteS3UploadOptions) -> CommandOptions {
    CommandOptions {
        signal: options.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    }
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
    let req = s3_get_presigned_url_request(
        channel_id,
        options.password.as_deref().unwrap_or(""),
        &key,
        verb,
        length,
    );
    let rows = client
        .send(req, Some(command_options_from_file(options)))
        .await?;
    let row = rows
        .iter()
        .find(|r| r.get("url").is_some_and(|u| !u.is_empty()))
        .ok_or_else(|| Error::NoData(NoDataError::new(S3CommandName::GetPresignedURL.as_str())))?;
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
    let req = s3_upload_done_request(info.channel_id, options.password.as_deref().unwrap_or(""));
    let rows = client
        .send(req, Some(command_options_from_complete(options)))
        .await?;
    if !check_succeeded(&rows, S3CommandName::UploadDoneNotification.as_str())? {
        return Err(Error::S3Transfer(S3TransferError::new(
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
    let req = s3_list_files_request(channel_id, options.password.as_deref().unwrap_or(""));
    let rows = client
        .send(req, Some(command_options_from_file(options)))
        .await?;
    let row = rows
        .iter()
        .find(|r| r.contains_key("b64_json"))
        .ok_or_else(|| Error::NoData(NoDataError::new(S3CommandName::ListFiles.as_str())))?;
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
    let Some((req, cmd_name)) =
        s3_delete_files_request(channel_id, options.password.as_deref().unwrap_or(""), &keys)
    else {
        return Ok(());
    };
    let rows = client
        .send(req, Some(command_options_from_file(options)))
        .await?;
    if !check_succeeded(&rows, cmd_name)? {
        let msg = if keys.len() == 1 {
            format!("the server could not delete {} from its storage", keys[0])
        } else {
            format!(
                "the server could not delete the {} files from its storage",
                keys.len()
            )
        };
        return Err(Error::S3Transfer(S3TransferError::new(
            msg, None, None, None,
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
    let req = s3_rename_file_request(
        channel_id,
        options.password.as_deref().unwrap_or(""),
        &from,
        &to,
    );
    let rows = client
        .send(req, Some(command_options_from_file(options)))
        .await?;
    if !check_succeeded(&rows, S3CommandName::RenameFile.as_str())? {
        return Err(Error::S3Transfer(S3TransferError::new(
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
    let Some(req) = s3_rename_files_request(
        channel_id,
        options.password.as_deref().unwrap_or(""),
        &pairs,
    ) else {
        return Ok(());
    };
    let rows = client
        .send(req, Some(command_options_from_file(options)))
        .await?;
    if !check_succeeded(&rows, S3CommandName::RenameFiles.as_str())? {
        let (from, to) = pairs.last().expect("pairs non-empty");
        return Err(Error::S3Transfer(S3TransferError::new(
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
    what: &str,
    url: &str,
    options: &S3TransferOptions,
) -> Result<reqwest::Url, Error> {
    let parsed = reqwest::Url::parse(url).map_err(|_| {
        Error::S3Transfer(S3TransferError::new(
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
            format!(
                "{what} refused an insecure http: presigned URL (pass allow_insecure_http: Some(true) to allow)"
            ),
            None,
            None,
            None,
        ))),
        scheme => Err(Error::S3Transfer(S3TransferError::new(
            format!("{what} refused a presigned URL with unsupported scheme \"{scheme}:\""),
            None,
            None,
            None,
        ))),
    }
}

fn abort_error(what: &str, sig: &AbortSignal) -> Error {
    Error::FileTransfer(FileTransferError::new(
        sig.reason().unwrap_or_else(|| format!("{what} aborted")),
    ))
}

async fn send_http_request(
    req: reqwest::RequestBuilder,
    expected_url: &reqwest::Url,
    what: &str,
    signal: Option<&AbortSignal>,
) -> Result<reqwest::Response, Error> {
    if let Some(sig) = signal
        && sig.is_aborted()
    {
        return Err(abort_error(what, sig));
    }
    let send_fut = req.send();
    let res = match signal {
        Some(sig) => {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => {
                    return Err(abort_error(what, sig));
                }
                res = send_fut => res,
            }
        }
        None => send_fut.await,
    };
    // Strip the presigned URL from reqwest::Error before recording it as `cause`.
    let response = res.map_err(|err| {
        if let Some(sig) = signal
            && sig.is_aborted()
        {
            return abort_error(what, sig);
        }
        Error::S3Transfer(S3TransferError::new(
            format!("{what} got no answer from the storage"),
            None,
            None,
            Some(err.without_url().to_string()),
        ))
    })?;
    if response.status().is_redirection() || response.url() != expected_url {
        let status = response
            .status()
            .is_redirection()
            .then(|| response.status().as_u16());
        let msg = match status {
            Some(s) => format!("{what} refused a redirect from the storage: HTTP {s}"),
            None => format!("{what} refused a redirect from the storage"),
        };
        return Err(Error::S3Transfer(S3TransferError::new(
            msg, status, None, None,
        )));
    }
    Ok(response)
}

const STREAM_UPLOAD_CHUNK_SIZE: usize = 64 * 1024;

type BoxedAsyncReader = Pin<Box<dyn AsyncRead + Send>>;

struct ExactSizeReaderStream {
    reader: Arc<Mutex<Option<BoxedAsyncReader>>>,
    polled: Arc<AtomicBool>,
    expected: u64,
    sent: u64,
    /// When cumulative reads reach `expected`, hold the final chunk until a 1-byte EOF probe
    /// confirms the stream carries no trailing bytes or read error (preventing hyper's fixed
    /// Content-Length encoder from dropping the stream early on chunk boundaries).
    pending_final: Option<Bytes>,
    done: bool,
    what: String,
    body_error: Arc<Mutex<Option<Error>>>,
}

impl ExactSizeReaderStream {
    fn record_err(&mut self, msg: String, cause: Option<String>) {
        self.done = true;
        self.pending_final = None;
        let mut slot = self.body_error.lock();
        if slot.is_none() {
            *slot = Some(Error::S3Transfer(S3TransferError::new(
                msg, None, None, cause,
            )));
        }
    }
}

impl Stream for ExactSizeReaderStream {
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.polled.store(true, Ordering::SeqCst);
        if this.done {
            return Poll::Ready(None);
        }

        loop {
            if this.pending_final.is_some() {
                let mut probe = [0u8; 1];
                let mut probe_buf = ReadBuf::new(&mut probe);
                let poll_res = {
                    let mut guard = this.reader.lock();
                    let Some(reader) = guard.as_mut() else {
                        this.done = true;
                        return Poll::Ready(None);
                    };
                    reader.as_mut().poll_read(cx, &mut probe_buf)
                };
                match poll_res {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(err)) => {
                        let cause = err.to_string();
                        let msg = format!("{} source stream failed: {cause}", this.what);
                        this.record_err(msg, Some(cause));
                        return Poll::Ready(Some(Err(err)));
                    }
                    Poll::Ready(Ok(())) => {
                        if probe_buf.filled().is_empty() {
                            this.done = true;
                            let final_chunk = this
                                .pending_final
                                .take()
                                .expect("pending_final was verified Some before EOF probe");
                            this.sent = this.expected;
                            return Poll::Ready(Some(Ok(final_chunk)));
                        }
                        let msg = format!(
                            "S3 upload sent more than the declared {} bytes",
                            this.expected
                        );
                        this.record_err(msg.clone(), None);
                        return Poll::Ready(Some(Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            msg,
                        ))));
                    }
                }
            }

            let mut buf = vec![0u8; STREAM_UPLOAD_CHUNK_SIZE];
            let mut read_buf = ReadBuf::new(&mut buf);
            let poll_res = {
                let mut guard = this.reader.lock();
                let Some(reader) = guard.as_mut() else {
                    this.done = true;
                    return Poll::Ready(None);
                };
                reader.as_mut().poll_read(cx, &mut read_buf)
            };
            match poll_res {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => {
                    let cause = err.to_string();
                    let msg = format!("{} source stream failed: {cause}", this.what);
                    this.record_err(msg, Some(cause));
                    return Poll::Ready(Some(Err(err)));
                }
                Poll::Ready(Ok(())) => {
                    let n = read_buf.filled().len();
                    if n == 0 {
                        this.done = true;
                        if this.sent != this.expected {
                            let msg = format!(
                                "S3 upload ended after {} of the declared {} bytes",
                                this.sent, this.expected
                            );
                            this.record_err(msg.clone(), None);
                            return Poll::Ready(Some(Err(std::io::Error::new(
                                std::io::ErrorKind::UnexpectedEof,
                                msg,
                            ))));
                        }
                        return Poll::Ready(None);
                    }
                    let next_sent = this.sent.saturating_add(n as u64);
                    if next_sent > this.expected {
                        let msg = format!(
                            "S3 upload sent more than the declared {} bytes",
                            this.expected
                        );
                        this.record_err(msg.clone(), None);
                        return Poll::Ready(Some(Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            msg,
                        ))));
                    }
                    buf.truncate(n);
                    if next_sent == this.expected {
                        // Hold the final chunk until we verify EOF on `reader`.
                        this.pending_final = Some(Bytes::from(buf));
                        continue;
                    }
                    this.sent = next_sent;
                    return Poll::Ready(Some(Ok(Bytes::from(buf))));
                }
            }
        }
    }
}

fn s3_size_of(source: &ByteSource, declared: Option<u64>) -> Result<u64, Error> {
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

/// Upload bytes or a streaming [`ByteSource`] directly to a presigned `PUT` URL returned by
/// [`init_s3_file_upload`].
///
/// For in-memory buffers, validates exact `info.size` before sending; for streaming readers,
/// enforces exact `info.size` bytes on the fly without buffering in memory. Sets `Content-Length`,
/// rejects HTTP redirects, extracts `ETag` from the response headers, and never includes the
/// presigned URL in errors.
pub async fn upload_s3_file_data(
    info: &S3FileUploadInfo,
    data: impl Into<ByteSource>,
    options: &S3TransferOptions,
) -> Result<S3UploadResult, Error> {
    let what = format!("the upload of {}", info.path);
    match data.into() {
        ByteSource::Bytes(cursor) => {
            let start = cursor.position() as usize;
            let bytes = cursor.into_inner();
            let remaining = bytes.len().saturating_sub(start) as u64;
            if remaining != info.size {
                return Err(Error::FileTransfer(FileTransferError::new(format!(
                    "the upload is signed for {} bytes and the data is {}",
                    info.size, remaining
                ))));
            }
            let parsed_url = validate_presigned_url(&what, &info.url, options)?;
            let http = options
                .http_client
                .as_ref()
                .unwrap_or_else(|| default_http_client());
            let req = http
                .put(parsed_url.clone())
                .header(reqwest::header::CONTENT_LENGTH, info.size.to_string())
                .body(bytes.slice(start..));

            let response =
                send_http_request(req, &parsed_url, &what, options.signal.as_ref()).await?;
            if !response.status().is_success() {
                return Err(storage_refused(&what, response).await);
            }
            let etag = response
                .headers()
                .get(reqwest::header::ETAG)
                .and_then(|v| v.to_str().ok())
                .map(ToOwned::to_owned);
            Ok(S3UploadResult { etag })
        }
        ByteSource::Stream(reader) => {
            let parsed_url = validate_presigned_url(&what, &info.url, options)?;
            let http = options
                .http_client
                .as_ref()
                .unwrap_or_else(|| default_http_client());

            let reader_slot = Arc::new(Mutex::new(Some(reader)));
            let polled = Arc::new(AtomicBool::new(false));
            let body_error = Arc::new(Mutex::new(None));
            let stream = ExactSizeReaderStream {
                reader: Arc::clone(&reader_slot),
                polled: Arc::clone(&polled),
                expected: info.size,
                sent: 0,
                pending_final: None,
                done: false,
                what: what.clone(),
                body_error: Arc::clone(&body_error),
            };
            let req = http
                .put(parsed_url.clone())
                .header(reqwest::header::CONTENT_LENGTH, info.size.to_string())
                .body(reqwest::Body::wrap_stream(stream));

            let response =
                match send_http_request(req, &parsed_url, &what, options.signal.as_ref()).await {
                    Ok(resp) => resp,
                    Err(err) => {
                        if options.signal.as_ref().is_some_and(AbortSignal::is_aborted) {
                            return Err(err);
                        }
                        if let Some(stream_err) = body_error.lock().take() {
                            return Err(stream_err);
                        }
                        return Err(err);
                    }
                };
            if let Some(stream_err) = body_error.lock().take() {
                return Err(stream_err);
            }
            if !response.status().is_success() {
                return Err(storage_refused(&what, response).await);
            }
            // Hyper skips polling a `Content-Length: 0` body stream; if `stream` was never polled for a
            // 0-byte upload, verify after the PUT completes that the reader is at EOF.
            let untouched_reader = if info.size == 0 && !polled.load(Ordering::SeqCst) {
                reader_slot.lock().take()
            } else {
                None
            };
            if let Some(mut reader) = untouched_reader {
                if let Some(sig) = options.signal.as_ref()
                    && sig.is_aborted()
                {
                    return Err(abort_error(&what, sig));
                }
                let mut probe = [0u8; 1];
                let probe_fut = tokio::io::AsyncReadExt::read(&mut reader, &mut probe);
                let probe_res = match options.signal.as_ref() {
                    Some(sig) => tokio::select! {
                        biased;
                        _ = sig.wait_for_abort() => {
                            return Err(abort_error(&what, sig));
                        }
                        res = probe_fut => res,
                    },
                    None => probe_fut.await,
                };
                match probe_res {
                    Ok(0) => {}
                    Ok(_) => {
                        return Err(Error::S3Transfer(S3TransferError::new(
                            "S3 upload sent more than the declared 0 bytes",
                            None,
                            None,
                            None,
                        )));
                    }
                    Err(err) => {
                        let cause = err.to_string();
                        return Err(Error::S3Transfer(S3TransferError::new(
                            format!("{what} source stream failed: {cause}"),
                            None,
                            None,
                            Some(cause),
                        )));
                    }
                }
            }
            let etag = response
                .headers()
                .get(reqwest::header::ETAG)
                .and_then(|v| v.to_str().ok())
                .map(ToOwned::to_owned);
            Ok(S3UploadResult { etag })
        }
    }
}

async fn open_s3_download(
    info: &S3FileDownloadInfo,
    options: &S3DownloadDataOptions,
) -> Result<(reqwest::Response, u64), Error> {
    let seek = options.seek_position;
    let what = format!("the download of {}", info.path);
    let parsed_url = validate_presigned_url(&what, &info.url, &options.transfer)?;
    let http = options
        .transfer
        .http_client
        .as_ref()
        .unwrap_or_else(|| default_http_client());
    let mut req = http.get(parsed_url.clone());
    if seek > 0 {
        req = req.header(reqwest::header::RANGE, format!("bytes={seek}-"));
    }
    let response =
        send_http_request(req, &parsed_url, &what, options.transfer.signal.as_ref()).await?;
    let status = response.status().as_u16();
    // 206 is partial content; a storage ignoring Range returns 200 and we drop the first `seek` bytes.
    if status != 200 && !(seek > 0 && status == 206) {
        return Err(storage_refused(&what, response).await);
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
        if let Some(sig) = options.signal.as_ref()
            && sig.is_aborted()
        {
            return Err(abort_error(what, sig));
        }
        let next_chunk = match options.signal.as_ref() {
            Some(sig) => {
                tokio::select! {
                    biased;
                    _ = sig.wait_for_abort() => {
                        return Err(abort_error(what, sig));
                    }
                    chunk = response.chunk() => chunk,
                }
            }
            None => response.chunk().await,
        };
        let chunk = match next_chunk {
            Ok(Some(c)) => {
                if let Some(sig) = options.signal.as_ref()
                    && sig.is_aborted()
                {
                    return Err(abort_error(what, sig));
                }
                c
            }
            Ok(None) => {
                if let Some(sig) = options.signal.as_ref()
                    && sig.is_aborted()
                {
                    return Err(abort_error(what, sig));
                }
                break;
            }
            Err(err) => {
                if let Some(sig) = options.signal.as_ref()
                    && sig.is_aborted()
                {
                    return Err(abort_error(what, sig));
                }
                return Err(Error::S3Transfer(S3TransferError::new(
                    format!("{what} broke off"),
                    None,
                    None,
                    Some(err.without_url().to_string()),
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
                format!("the download is over the {limit} bytes max_size allows in memory"),
                None,
                None,
                None,
            )));
        }
        if let Err(e) = dest.write_all(slice).await {
            if let Some(sig) = options.signal.as_ref()
                && sig.is_aborted()
            {
                return Err(abort_error(what, sig));
            }
            return Err(Error::FileTransfer(FileTransferError::with_cause(
                format!("write failed: {e}"),
                e.to_string(),
            )));
        }
        written = next_written;
    }
    if let Err(e) = dest.flush().await {
        if let Some(sig) = options.signal.as_ref()
            && sig.is_aborted()
        {
            return Err(abort_error(what, sig));
        }
        return Err(Error::FileTransfer(FileTransferError::with_cause(
            format!("flush failed: {e}"),
            e.to_string(),
        )));
    }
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
///
/// Accepts any [`ByteSource`] (in-memory buffers or streaming [`tokio::io::AsyncRead`]
/// readers with `options.size`). Mirrors `teamspeak-js` `uploadS3File`.
pub async fn upload_s3_file(
    client: &Client,
    channel_id: u64,
    path: &str,
    data: impl Into<ByteSource>,
    options: &UploadS3FileOptions,
) -> Result<(), Error> {
    let source = data.into();
    let size = s3_size_of(&source, options.size)?;
    let cmd_opts = S3FileOptions {
        password: options.password.clone(),
        signal: options.transfer.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    };
    let info = init_s3_file_upload(client, channel_id, path, size, &cmd_opts).await?;
    let result = upload_s3_file_data(&info, source, &options.transfer).await?;
    let done_opts = CompleteS3UploadOptions {
        password: options.password.clone(),
        etag: result.etag,
        signal: options.transfer.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    };
    complete_s3_file_upload(client, &info, &done_opts).await
}

/// Download a file over TS6 S3 in one call (`init_s3_file_download` + HTTP GET).
///
/// With `options.dest = Some(sink)`, bytes are streamed directly into `sink` without shutting
/// it down, `options.max_size` is ignored, and `Ok(Vec::new())` is returned. Without
/// `options.dest`, bytes are buffered up to `options.max_size` (default 256 MiB), enforced both
/// on `Content-Length` and while streaming. Mirrors `teamspeak-js` `downloadS3File`.
pub async fn download_s3_file(
    client: &Client,
    channel_id: u64,
    path: &str,
    options: DownloadS3FileOptions<'_>,
) -> Result<Vec<u8>, Error> {
    let max_size = options
        .max_size
        .unwrap_or(DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES);
    let cmd_opts = S3FileOptions {
        password: options.password.clone(),
        signal: options.transfer.signal.clone(),
        timeout_ms: options.timeout_ms,
        on_sent: options.on_sent.clone(),
    };
    let info = init_s3_file_download(client, channel_id, path, &cmd_opts).await?;
    let data_opts = S3DownloadDataOptions {
        seek_position: options.seek_position,
        transfer: options.transfer.clone(),
    };
    if let Some(dest) = options.dest {
        download_s3_file_data(&info, dest, &data_opts).await?;
        return Ok(Vec::new());
    }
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
        }
    }

    fn merge_avatar(&self, options: &S3AvatarOptions) -> S3AvatarOptions {
        S3AvatarOptions {
            timeout_ms: options.timeout_ms,
            on_sent: options.on_sent.clone(),
            transfer: self.merge_transfer(&options.transfer),
        }
    }

    /// Upload `data` to `path` in `channel_id` over S3. See [`upload_s3_file`].
    pub async fn upload(
        &self,
        channel_id: u64,
        path: &str,
        data: impl Into<ByteSource>,
        options: &UploadS3FileOptions,
    ) -> Result<(), Error> {
        let merged = UploadS3FileOptions {
            password: options.password.clone(),
            size: options.size,
            timeout_ms: options.timeout_ms,
            on_sent: options.on_sent.clone(),
            transfer: self.merge_transfer(&options.transfer),
        };
        upload_s3_file(self.client, channel_id, path, data, &merged).await
    }

    /// Download `path` from `channel_id` over S3 into memory or `options.dest`. See [`download_s3_file`].
    pub async fn download(
        &self,
        channel_id: u64,
        path: &str,
        options: DownloadS3FileOptions<'_>,
    ) -> Result<Vec<u8>, Error> {
        let merged = DownloadS3FileOptions {
            password: options.password,
            seek_position: options.seek_position,
            dest: options.dest,
            max_size: options.max_size.or(self.defaults.max_size),
            timeout_ms: options.timeout_ms,
            on_sent: options.on_sent,
            transfer: self.merge_transfer(&options.transfer),
        };
        download_s3_file(self.client, channel_id, path, merged).await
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
        let path = s3_avatar_path(uid)?;
        let merged = self.merge_avatar(options);
        download_channel_zero_s3(self.client, &path, self.defaults.max_size, &merged).await
    }

    /// Delete this client's S3 avatar in channel 0 and clear `client_flag_avatar`. See [`super::avatars::remove_s3_avatar`].
    pub async fn remove_avatar(&self, options: Option<&CommandOptions>) -> Result<(), Error> {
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
        let path = s3_icon_path(icon_id);
        let merged = self.merge_avatar(options);
        download_channel_zero_s3(self.client, &path, self.defaults.max_size, &merged).await
    }

    /// Delete an S3 icon from `/icons/icon_<id>` in channel 0. See [`super::avatars::remove_s3_icon`].
    pub async fn remove_icon(
        &self,
        icon_id: u32,
        options: Option<&CommandOptions>,
    ) -> Result<(), Error> {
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
        assert_eq!(s3_path("a.txt").expect("valid path"), "/a.txt");
        assert_eq!(
            s3_path("/dir/sub/file.bin").expect("valid nested path"),
            "/dir/sub/file.bin"
        );

        // Paths the server encodes on its own side are accepted verbatim.
        for ok in [
            "/a b.txt",
            "/ü€.txt",
            "/a+b#c?d&e=f;g|h.txt",
            "/a\\b.txt",
            "/a%20b.txt",
        ] {
            assert_eq!(s3_path(ok).expect("server-encoded path"), ok);
        }

        for bad in [
            "",
            "/",
            "/dir/",
            "/a//b",
            "//a",
            "dir//file",
            "/.",
            "/..",
            "..",
            "/a/../b",
            "/a/./b",
            "/tab\there",
            "/bad\nname",
            "/bad\x00name",
            "/bad\x7fname",
        ] {
            let err = s3_path(bad).expect_err(&format!("expected failure for {bad:?}"));
            assert!(matches!(err, Error::FileTransfer(_)));
        }
    }

    #[test]
    fn s3_unsupported_error_formats_known_and_unknown_servers() {
        use crate::client::capabilities::ServerFamily;

        let ts6 = S3UnsupportedError::new(
            ServerFamily::Ts6,
            "6.0.0-beta13.1",
            vec!["FILETIME".into(), "STREAM_P2P".into()],
        );
        assert_eq!(
            ts6.to_string(),
            "S3 file transfer needs a server that names s3 among its extensions; this is ts6 (6.0.0-beta13.1), which names FILETIME, STREAM_P2P"
        );

        let unknown = S3UnsupportedError::new(ServerFamily::Unknown, "", Vec::new());
        assert_eq!(
            unknown.to_string(),
            "S3 file transfer needs a server that names s3 among its extensions; this is an unknown server, which names none"
        );
    }

    #[test]
    fn s3_command_builders_match_ts6_wire_layout() {
        use crate::core::command::{encode_request, get_voice_response};
        use crate::core::helpers::hash_password;
        use crate::file::s3::protocol::s3_response_spec;

        let pw_hash = hash_password("secret");
        let esc_hash = crate::core::command::escape(&pw_hash).0;

        let presign_req = s3_get_presigned_url_request(3, "secret", "/a/b.txt", "PUT", 42);
        assert_eq!(
            get_voice_response(&presign_req),
            Some(&s3_response_spec(S3CommandName::GetPresignedURL))
        );
        let presign = encode_request(&presign_req, hash_password).expect("encode presign");
        assert_eq!(
            presign,
            format!(
                "s3ft_getpresignedurl chid=3 chpw={esc_hash}|key=\\/a\\/b.txt verb=PUT length=42"
            )
        );

        let done_req = s3_upload_done_request(3, "secret");
        assert_eq!(
            get_voice_response(&done_req),
            Some(&s3_response_spec(S3CommandName::UploadDoneNotification))
        );
        let done = encode_request(&done_req, hash_password).expect("encode done");
        assert_eq!(
            done,
            format!("s3ft_upload_done_notification chid=3 chpw={esc_hash}")
        );

        let list_req = s3_list_files_request(3, "");
        assert_eq!(
            get_voice_response(&list_req),
            Some(&s3_response_spec(S3CommandName::ListFiles))
        );
        let list_cmd = encode_request(&list_req, hash_password).expect("encode list");
        assert_eq!(list_cmd, "s3ft_list_files chid=3 chpw=");

        let (del_one_req, cmd_name) =
            s3_delete_files_request(3, "secret", &["/one.txt".into()]).expect("del one");
        assert_eq!(cmd_name, "s3ft_deletefile");
        assert_eq!(
            get_voice_response(&del_one_req),
            Some(&s3_response_spec(S3CommandName::DeleteFile))
        );
        let del_one = encode_request(&del_one_req, hash_password).expect("encode del one");
        assert_eq!(
            del_one,
            format!("s3ft_deletefile chid=3 chpw={esc_hash} key=\\/one.txt")
        );

        let (del_many_req, cmd_name) =
            s3_delete_files_request(3, "", &["/a.txt".into(), "/b.txt".into()]).expect("del many");
        assert_eq!(cmd_name, "s3ft_deletefiles");
        assert_eq!(
            get_voice_response(&del_many_req),
            Some(&s3_response_spec(S3CommandName::DeleteFiles))
        );
        let del_many = encode_request(&del_many_req, hash_password).expect("encode del many");
        assert_eq!(
            del_many,
            "s3ft_deletefiles chid=3 chpw=|chid=3 key=\\/a.txt|chid=3 key=\\/b.txt"
        );
        assert!(s3_delete_files_request(3, "", &[]).is_none());

        let ren_one_req = s3_rename_file_request(3, "secret", "/a.txt", "/b.txt");
        assert_eq!(
            get_voice_response(&ren_one_req),
            Some(&s3_response_spec(S3CommandName::RenameFile))
        );
        let ren_one = encode_request(&ren_one_req, hash_password).expect("encode ren one");
        assert_eq!(
            ren_one,
            format!("s3ft_renamefile chid=3 chpw={esc_hash} key_old=\\/a.txt key_new=\\/b.txt")
        );

        let ren_many_req = s3_rename_files_request(
            3,
            "",
            &[
                ("/a.txt".into(), "/b.txt".into()),
                ("/c.txt".into(), "/d.txt".into()),
            ],
        )
        .expect("ren many");
        assert_eq!(
            get_voice_response(&ren_many_req),
            Some(&s3_response_spec(S3CommandName::RenameFiles))
        );
        let ren_many = encode_request(&ren_many_req, hash_password).expect("encode ren many");
        assert_eq!(
            ren_many,
            "s3ft_renamefiles chid=3 chpw=|chid=3 key_old=\\/a.txt key_new=\\/b.txt|chid=3 key_old=\\/c.txt key_new=\\/d.txt"
        );
        assert!(s3_rename_files_request(3, "", &[]).is_none());
    }

    fn encode_b64_utf8(text: &str) -> String {
        base64::engine::general_purpose::STANDARD.encode(text.as_bytes())
    }

    #[test]
    fn parse_s3_file_list_handles_empty_valid_utf8_and_malformed_payloads() {
        assert!(parse_s3_file_list("").expect("empty field").is_empty());

        // WHATWG forgiving-base64 (`atob`): ASCII whitespace and omitted `=` padding are accepted,
        // and invalid UTF-8 bytes are replaced with U+FFFD like JS `new TextDecoder().decode(...)`.
        let compact = r#"{"contents":[{"key":"a.txt","size":1}]}"#;
        let b64_no_pad = encode_b64_utf8(compact).trim_end_matches('=').to_string();
        let b64_with_ws = format!(" \t{}\r\n ", b64_no_pad);
        let ws_entries = parse_s3_file_list(&b64_with_ws).expect("atob whitespace + unpadded");
        assert_eq!(ws_entries.len(), 1);
        assert_eq!(ws_entries[0].path, "/a.txt");

        let mut raw_lossy = br#"{"contents":[{"key":"bad-"#.to_vec();
        raw_lossy.push(0xFF);
        raw_lossy.extend_from_slice(br#".txt","size":2}]}"#);
        let lossy_b64 = base64::engine::general_purpose::STANDARD.encode(&raw_lossy);
        let lossy_entries =
            parse_s3_file_list(&lossy_b64).expect("lossy UTF-8 matches TextDecoder");
        assert_eq!(lossy_entries[0].path, "/bad-\u{FFFD}.txt");

        let json = r#"{"contents":[
            {"key":"dir/a.txt","last_modified":"2026-11-08T19:52:49.518Z","size":12},
            {"key":"/already-leading.txt","last_modified":"soon","size":0},
            {"key":"max-safe.bin","size":9007199254740991},
            {"key":"float-int.bin","size":1.0},
            {"key":"sci-int.bin","size":1e2}
        ]}"#;
        let entries = parse_s3_file_list(&encode_b64_utf8(json)).expect("valid list");
        assert_eq!(
            entries,
            vec![
                S3FileEntry {
                    path: "/dir/a.txt".into(),
                    size: 12,
                    modified_at: Some("2026-11-08T19:52:49.518Z".into()),
                },
                S3FileEntry {
                    path: "/already-leading.txt".into(),
                    size: 0,
                    modified_at: None,
                },
                S3FileEntry {
                    path: "/max-safe.bin".into(),
                    size: MAX_SAFE_INTEGER,
                    modified_at: None,
                },
                S3FileEntry {
                    path: "/float-int.bin".into(),
                    size: 1,
                    modified_at: None,
                },
                S3FileEntry {
                    path: "/sci-int.bin".into(),
                    size: 100,
                    modified_at: None,
                },
            ]
        );

        // Multi-byte UTF-8 keys decode cleanly (mirrors JS `list.test.ts`).
        let utf8_json = r#"{"contents":[
            {"key":"ü€/straße.txt","size":12},
            {"key":"文档/会议纪要-2026.pdf","size":3456},
            {"key":"🎵/track-🚀.ogg","size":99}
        ]}"#;
        let utf8_entries = parse_s3_file_list(&encode_b64_utf8(utf8_json)).expect("utf8 list");
        assert_eq!(
            utf8_entries,
            vec![
                S3FileEntry {
                    path: "/ü€/straße.txt".into(),
                    size: 12,
                    modified_at: None,
                },
                S3FileEntry {
                    path: "/文档/会议纪要-2026.pdf".into(),
                    size: 3456,
                    modified_at: None,
                },
                S3FileEntry {
                    path: "/🎵/track-🚀.ogg".into(),
                    size: 99,
                    modified_at: None,
                },
            ]
        );

        // Invalid base64 returns Error::NoData.
        let b64_err = parse_s3_file_list("!!!not-valid-base64!!!").expect_err("invalid base64");
        match b64_err {
            Error::NoData(e) => {
                assert_eq!(e.command, S3CommandName::ListFiles.as_str());
                assert!(e.message.contains("malformed file list"));
            }
            other => panic!("expected Error::NoData, got {other:?}"),
        }

        // Malformed JSON and out-of-range sizes (including > Number.MAX_SAFE_INTEGER) return Error::NoData.
        for bad_json in [
            "not json",
            "null",
            "{}",
            r#"{"contents":{}}"#,
            r#"{"contents":[null]}"#,
            r#"{"contents":[{"size":1}]}"#,
            r#"{"contents":[{"key":1,"size":1}]}"#,
            r#"{"contents":[{"key":"a","size":-1}]}"#,
            r#"{"contents":[{"key":"a","size":1.5}]}"#,
            r#"{"contents":[{"key":"a","size":"1"}]}"#,
            r#"{"contents":[{"key":"a","size":9007199254740992}]}"#,
            r#"{"contents":[{"key":"a","size":18446744073709551615}]}"#,
        ] {
            let err = parse_s3_file_list(&encode_b64_utf8(bad_json)).expect_err(bad_json);
            match err {
                Error::NoData(e) => assert_eq!(e.command, S3CommandName::ListFiles.as_str()),
                other => panic!("expected Error::NoData for {bad_json}, got {other:?}"),
            }
        }
    }

    #[test]
    fn parse_s3_file_list_normalizes_timestamps_matching_js_date() {
        let cases = [
            ("2026-01-02T03:04:05Z", Some("2026-01-02T03:04:05.000Z")),
            ("2026-01-02T03:04:05.123Z", Some("2026-01-02T03:04:05.123Z")),
            (
                "2026-01-02T03:04:05.123456Z",
                Some("2026-01-02T03:04:05.123Z"),
            ),
            ("2026-01-02T03:04:05.1Z", Some("2026-01-02T03:04:05.100Z")),
            (
                "2026-01-02T03:04:05+02:00",
                Some("2026-01-02T01:04:05.000Z"),
            ),
            (
                "2026-12-31T23:59:59-02:00",
                Some("2027-01-01T01:59:59.000Z"),
            ),
            (
                "2026-01-01T00:30:00+02:00",
                Some("2025-12-31T22:30:00.000Z"),
            ),
            ("2026-01-02", Some("2026-01-02T00:00:00.000Z")),
            ("2026-01", Some("2026-01-01T00:00:00.000Z")),
            ("2026", Some("2026-01-01T00:00:00.000Z")),
            // Calendar rollover matches JS `new Date(raw).toISOString()`.
            ("2026-02-29", Some("2026-03-01T00:00:00.000Z")),
            ("2026-02-31", Some("2026-03-03T00:00:00.000Z")),
            ("2026-02-31T00:00:00Z", Some("2026-03-03T00:00:00.000Z")),
            ("2024-02-29T00:00:00Z", Some("2024-02-29T00:00:00.000Z")),
            ("2026-01-02T24:00:00Z", Some("2026-01-03T00:00:00.000Z")),
            ("2026-01-02T03:04Z", Some("2026-01-02T03:04:00.000Z")),
            // Invalid timestamps normalize to None.
            ("2026-01-02T24:00:01Z", None),
            ("2026-01-02T24:00:00.0001Z", None),
            ("2026-01-02T03:04:60Z", None),
            ("2026-13-02T03:04:05Z", None),
            ("2026-01-00", None),
            ("2026-01-32", None),
            ("2026-01-02T03:04:05+24:00", None),
            ("  2026-01-02T03:04:05Z  ", None),
            ("not-a-timestamp", None),
            ("soon", None),
            ("", None),
        ];
        for (raw, expected) in cases {
            assert_eq!(
                normalize_s3_timestamp(raw).as_deref(),
                expected,
                "timestamp normalization mismatch for {raw:?}"
            );
        }
    }

    async fn spawn_http_mock(response_raw: Vec<u8>) -> (String, tokio::task::JoinHandle<String>) {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind loopback");
        let addr = listener.local_addr().expect("local addr");
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut req_buf = Vec::new();
            let mut tmp = [0u8; 4096];
            let mut content_len: usize = 0;
            let mut header_end: Option<usize> = None;
            loop {
                let n = socket.read(&mut tmp).await.expect("read req");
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
            socket.write_all(&response_raw).await.expect("write resp");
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
    async fn assert_s3_runs_before_abort_check_on_non_s3_client() {
        let client = Client::new(
            crate::client::crypto::generate_identity_sync(0).expect("test identity"),
            "127.0.0.1:9987".into(),
            "no-s3".into(),
            crate::ClientOptions::default(),
        )
        .expect("valid client options");
        let sig = AbortSignal::new();
        sig.abort_with_reason("pre-aborted");

        let file_opts = S3FileOptions {
            signal: Some(sig.clone()),
            ..Default::default()
        };
        let complete_opts = CompleteS3UploadOptions {
            signal: Some(sig.clone()),
            ..Default::default()
        };
        let up_opts = UploadS3FileOptions {
            transfer: S3TransferOptions {
                signal: Some(sig.clone()),
                ..Default::default()
            },
            ..Default::default()
        };
        let dl_opts = DownloadS3FileOptions {
            transfer: S3TransferOptions {
                signal: Some(sig.clone()),
                ..Default::default()
            },
            ..Default::default()
        };
        let dummy_info = S3FileUploadInfo {
            channel_id: 1,
            path: "/a.txt".into(),
            size: 1,
            url: "https://storage.example/a".into(),
        };

        assert!(matches!(
            init_s3_file_upload(&client, 1, "/a.txt", 1, &file_opts).await,
            Err(Error::S3Unsupported(_))
        ));
        assert!(matches!(
            init_s3_file_download(&client, 1, "/a.txt", &file_opts).await,
            Err(Error::S3Unsupported(_))
        ));
        assert!(matches!(
            complete_s3_file_upload(&client, &dummy_info, &complete_opts).await,
            Err(Error::S3Unsupported(_))
        ));
        assert!(matches!(
            upload_s3_file(&client, 1, "/a.txt", b"a", &up_opts).await,
            Err(Error::S3Unsupported(_))
        ));
        assert!(matches!(
            download_s3_file(&client, 1, "/a.txt", dl_opts).await,
            Err(Error::S3Unsupported(_))
        ));
        assert!(matches!(
            list_s3_files(&client, 1, &file_opts).await,
            Err(Error::S3Unsupported(_))
        ));
        assert!(matches!(
            delete_s3_file(&client, 1, &["/a.txt".into()], &file_opts).await,
            Err(Error::S3Unsupported(_))
        ));
        assert!(matches!(
            rename_s3_file(&client, 1, "/a.txt", "/b.txt", &file_opts).await,
            Err(Error::S3Unsupported(_))
        ));
        assert!(matches!(
            rename_s3_files(
                &client,
                1,
                &[S3FileRename {
                    old_path: "/a.txt".into(),
                    new_path: "/b.txt".into(),
                }],
                &file_opts,
            )
            .await,
            Err(Error::S3Unsupported(_))
        ));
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
            .expect("upload ok");
        assert_eq!(res.etag.as_deref(), Some("\"deadbeef\""));
        let captured = req_task.await.expect("req captured");
        assert!(captured.starts_with("PUT /bucket/object?X-Amz-Signature=SECRET_TOKEN HTTP/1.1"));
        assert!(captured.to_ascii_lowercase().contains("content-length: 5"));
        assert!(captured.ends_with("hello"));

        // 2. Missing ETag returns None
        let (url_no_etag, req_task) =
            spawn_http_mock(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec()).await;
        let info_no_etag = S3FileUploadInfo {
            channel_id: 2,
            path: "/hello.txt".into(),
            size: 5,
            url: url_no_etag,
        };
        let res_no_etag = upload_s3_file_data(&info_no_etag, b"hello", &insecure_http_opts())
            .await
            .expect("upload ok without etag");
        assert_eq!(res_no_etag.etag, None);
        let _ = req_task.await;

        // 3. Size mismatch rejected before sending
        let mismatch = upload_s3_file_data(&info, b"too-long", &insecure_http_opts())
            .await
            .expect_err("size mismatch must fail");
        assert!(matches!(mismatch, Error::FileTransfer(_)));

        // 4. Pre-aborted signal preserves its abort reason
        let sig = AbortSignal::new();
        sig.abort_with_reason("stop-upload-reason");
        let abort_err = upload_s3_file_data(
            &info,
            b"hello",
            &S3TransferOptions {
                allow_insecure_http: Some(true),
                signal: Some(sig),
                ..Default::default()
            },
        )
        .await
        .expect_err("aborted upload must fail");
        assert_eq!(abort_err.to_string(), "stop-upload-reason");

        // 5. HTTP 403 XML error extracts <Code> and NEVER leaks presigned URL/signature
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
                assert_eq!(e.status, Some(403));
                assert_eq!(e.code.as_deref(), Some("AccessDenied"));
                assert_eq!(
                    e.message,
                    "the storage refused the upload of /secret.bin: HTTP 403 AccessDenied"
                );
                assert!(!e.message.contains("SECRET_TOKEN"));
                assert!(!e.message.contains("http://"));
            }
            other => panic!("expected S3Transfer error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn s3_http_get_supports_range_206_200_fallback_sequential_sink_and_refuses_unexpected_206()
     {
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
        .expect("range 206 download");
        assert_eq!(out, b"world");
        let captured = req_task.await.expect("captured range request");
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
        .expect("200 fallback skip");
        assert_eq!(out2, b"world");
        let _ = req_task2.await;

        // 3. Sequential downloads into the same sink leave it open and append cleanly
        let (url_p1, t1) =
            spawn_http_mock(b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nhello".to_vec()).await;
        let (url_p2, t2) =
            spawn_http_mock(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\n world".to_vec()).await;
        let mut seq_out = Vec::new();
        download_s3_file_data(
            &S3FileDownloadInfo {
                channel_id: 1,
                path: "/seq.txt".into(),
                url: url_p1,
            },
            &mut seq_out,
            &S3DownloadDataOptions {
                seek_position: 0,
                transfer: insecure_http_opts(),
            },
        )
        .await
        .expect("first sequential download");
        download_s3_file_data(
            &S3FileDownloadInfo {
                channel_id: 1,
                path: "/seq.txt".into(),
                url: url_p2,
            },
            &mut seq_out,
            &S3DownloadDataOptions {
                seek_position: 0,
                transfer: insecure_http_opts(),
            },
        )
        .await
        .expect("second sequential download");
        assert_eq!(seq_out, b"hello world");
        let _ = t1.await;
        let _ = t2.await;

        // 4. Rejects 206 Partial Content when seek_position == 0
        let (url_206, t_206) =
            spawn_http_mock(b"HTTP/1.1 206 Partial Content\r\nContent-Length: 1\r\n\r\nx".to_vec())
                .await;
        let err_206 = download_s3_file_data(
            &S3FileDownloadInfo {
                channel_id: 1,
                path: "/whole.txt".into(),
                url: url_206,
            },
            &mut Vec::new(),
            &S3DownloadDataOptions {
                seek_position: 0,
                transfer: insecure_http_opts(),
            },
        )
        .await
        .expect_err("206 without seek must fail");
        let _ = t_206.await;
        match err_206 {
            Error::S3Transfer(e) => assert_eq!(e.status, Some(206)),
            other => panic!("expected S3Transfer(206), got {other:?}"),
        }

        // 5. Network failure never leaks presigned URL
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
        match err {
            Error::S3Transfer(e) => {
                let cause = e
                    .cause
                    .as_deref()
                    .expect("network failure should populate cause");
                assert!(!cause.contains("TOP_SECRET"));
                assert!(!cause.contains("http://"));
            }
            other => panic!("expected S3Transfer error, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn stream_s3_response_preserves_abort_reason_mid_stream() {
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind slow server");
        let port = listener.local_addr().expect("local addr").port();
        let (headers_sent_tx, headers_sent_rx) = tokio::sync::oneshot::channel::<()>();
        let (_release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let server_task = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut buf = [0u8; 1024];
            let _ = sock.read(&mut buf).await;
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 10\r\n\r\nhi")
                .await;
            let _ = sock.flush().await;
            let _ = headers_sent_tx.send(());
            // Hold connection open without sending the remaining 8 bytes until dropped.
            let _ = release_rx.await;
        });

        let sig = AbortSignal::new();
        let sig_abort = sig.clone();
        let abort_task = tokio::spawn(async move {
            let _ = headers_sent_rx.await;
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
            sig_abort.abort_with_reason("mid-stream custom reason");
        });

        let info = S3FileDownloadInfo {
            channel_id: 1,
            path: "/slow.bin".into(),
            url: format!("http://127.0.0.1:{port}/bucket/slow.bin"),
        };
        let err = download_s3_file_data(
            &info,
            &mut Vec::new(),
            &S3DownloadDataOptions {
                seek_position: 0,
                transfer: S3TransferOptions {
                    allow_insecure_http: Some(true),
                    signal: Some(sig),
                    ..Default::default()
                },
            },
        )
        .await
        .expect_err("mid-stream abort must fail");
        let _ = abort_task.await;
        server_task.abort();
        assert_eq!(err.to_string(), "mid-stream custom reason");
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
        let dl_err =
            download_s3_file_data(&dl_http, &mut Vec::new(), &S3DownloadDataOptions::default())
                .await
                .expect_err("download over http must be refused by default");
        match dl_err {
            Error::S3Transfer(e) => {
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
        let target_listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind redirect target");
        let target_port = target_listener.local_addr().expect("target addr").port();
        let target_hit = Arc::new(AtomicBool::new(false));
        let target_hit_clone = Arc::clone(&target_hit);
        let target_task = tokio::spawn(async move {
            if target_listener.accept().await.is_ok() {
                target_hit_clone.store(true, Ordering::SeqCst);
            }
        });

        for status in [301u16, 302, 303, 307, 308] {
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
                    assert_eq!(e.status, Some(status));
                    assert!(e.message.contains(&format!("HTTP {status}")));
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
                assert_eq!(e.status, Some(307));
                assert!(!e.message.contains("SECRET_TOKEN"));
                assert!(!e.message.contains("LEAKED_UP"));
            }
            other => panic!("expected S3Transfer error, got {other:?}"),
        }

        tokio::task::yield_now().await;
        assert!(
            !target_hit.load(Ordering::SeqCst),
            "redirect target must never be contacted"
        );
        target_task.abort();
    }

    #[tokio::test]
    async fn s3_streaming_upload_enforces_exact_size_without_preflight_probe() {
        // 1. Exact size stream succeeds and extracts ETag.
        let (url, req_task) = spawn_http_mock(
            b"HTTP/1.1 200 OK\r\nETag: \"stream-etag\"\r\nContent-Length: 0\r\n\r\n".to_vec(),
        )
        .await;
        let info = S3FileUploadInfo {
            channel_id: 2,
            path: "/stream.bin".into(),
            size: 11,
            url,
        };
        let res = upload_s3_file_data(
            &info,
            ByteSource::from_reader(std::io::Cursor::new(b"hello world".to_vec())),
            &insecure_http_opts(),
        )
        .await
        .expect("exact size stream upload");
        assert_eq!(res.etag.as_deref(), Some("\"stream-etag\""));
        let captured = req_task.await.expect("captured PUT request");
        assert!(captured.to_ascii_lowercase().contains("content-length: 11"));
        assert!(captured.ends_with("hello world"));

        // 2. Too-short stream fails with S3TransferError.
        let (url_short, task_short) =
            spawn_http_mock(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec()).await;
        let short_info = S3FileUploadInfo {
            channel_id: 2,
            path: "/short.bin".into(),
            size: 10,
            url: url_short,
        };
        let err = upload_s3_file_data(
            &short_info,
            ByteSource::from_reader(std::io::Cursor::new(b"abc".to_vec())),
            &insecure_http_opts(),
        )
        .await
        .expect_err("short stream must fail");
        task_short.abort();
        assert!(matches!(err, Error::S3Transfer(_)));

        // 3. Too-long stream fails with S3TransferError.
        let (url_long, task_long) =
            spawn_http_mock(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec()).await;
        let long_info = S3FileUploadInfo {
            channel_id: 2,
            path: "/long.bin".into(),
            size: 3,
            url: url_long,
        };
        let err = upload_s3_file_data(
            &long_info,
            ByteSource::from_reader(std::io::Cursor::new(b"abcdef".to_vec())),
            &insecure_http_opts(),
        )
        .await
        .expect_err("oversized stream must fail");
        task_long.abort();
        assert!(matches!(err, Error::S3Transfer(_)));

        // 4. Zero-byte upload does NOT probe `data` BEFORE issuing HTTP PUT:
        //    a duplex stream that only closes AFTER the server receives PUT succeeds without deadlocking.
        let listener = TcpListener::bind(("127.0.0.1", 0))
            .await
            .expect("bind zero-byte server");
        let port = listener.local_addr().expect("local addr").port();
        let (mut writer_end, reader_end) = tokio::io::duplex(8);
        let zero_srv = tokio::spawn(async move {
            let (mut sock, _) = listener.accept().await.expect("accept");
            let mut req_buf = [0u8; 1024];
            let _ = sock.read(&mut req_buf).await;
            // Close the client's stream ONLY after HTTP PUT has arrived on the server.
            let _ = writer_end.shutdown().await;
            let _ = sock
                .write_all(b"HTTP/1.1 200 OK\r\nETag: \"zero-etag\"\r\nContent-Length: 0\r\n\r\n")
                .await;
            let _ = sock.shutdown().await;
        });
        let zero_info = S3FileUploadInfo {
            channel_id: 2,
            path: "/empty.bin".into(),
            size: 0,
            url: format!("http://127.0.0.1:{port}/bucket/empty.bin"),
        };
        let zero_res = upload_s3_file_data(
            &zero_info,
            ByteSource::from_reader(reader_end),
            &insecure_http_opts(),
        )
        .await
        .expect("0-byte stream must issue PUT without preflight read deadlock");
        assert_eq!(zero_res.etag.as_deref(), Some("\"zero-etag\""));
        let _ = zero_srv.await;

        // 5. Non-empty stream with size=0 still fails with S3TransferError.
        let (url_zero_over, task_zero_over) =
            spawn_http_mock(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec()).await;
        let zero_over_info = S3FileUploadInfo {
            channel_id: 2,
            path: "/empty-over.bin".into(),
            size: 0,
            url: url_zero_over,
        };
        let err = upload_s3_file_data(
            &zero_over_info,
            ByteSource::from_reader(std::io::Cursor::new(b"x".to_vec())),
            &insecure_http_opts(),
        )
        .await
        .expect_err("non-empty stream with size=0 must fail");
        task_zero_over.abort();
        assert!(matches!(err, Error::S3Transfer(_)));

        // 6. Exact chunk-boundary oversized stream (64 KiB + 1 byte) fails instead of truncating.
        let (url_boundary, task_boundary) =
            spawn_http_mock(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n".to_vec()).await;
        let boundary_info = S3FileUploadInfo {
            channel_id: 2,
            path: "/boundary.bin".into(),
            size: STREAM_UPLOAD_CHUNK_SIZE as u64,
            url: url_boundary,
        };
        let oversized_boundary = vec![b'a'; STREAM_UPLOAD_CHUNK_SIZE + 1];
        let err = upload_s3_file_data(
            &boundary_info,
            ByteSource::from_reader(std::io::Cursor::new(oversized_boundary)),
            &insecure_http_opts(),
        )
        .await
        .expect_err("chunk-boundary oversized stream must fail");
        task_boundary.abort();
        assert!(matches!(err, Error::S3Transfer(_)));
    }

    #[test]
    fn extract_xml_code_scans_past_malformed_earlier_code_tag() {
        assert_eq!(
            extract_xml_code("<Error><Code></Code><Code>NoSuchKey</Code></Error>"),
            Some("NoSuchKey".to_string())
        );
        assert_eq!(
            extract_xml_code("<Error><Code><unclosed><Code>AccessDenied</Code></Error>"),
            Some("AccessDenied".to_string())
        );
        let too_long = "x".repeat(129);
        assert_eq!(
            extract_xml_code(&format!("<Code>{too_long}</Code><Code>ExpiredToken</Code>")),
            Some("ExpiredToken".to_string())
        );
        assert_eq!(extract_xml_code("<Error><Code></Code></Error>"), None);
    }

    #[tokio::test]
    async fn custom_reqwest_client_that_follows_redirects_still_fails_redirect_check() {
        let (target_url, target_task) =
            spawn_http_mock(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_vec()).await;
        let redirect_resp =
            format!("HTTP/1.1 302 Found\r\nLocation: {target_url}\r\nContent-Length: 0\r\n\r\n");
        let (redir_url, redir_task) = spawn_http_mock(redirect_resp.into_bytes()).await;
        let info = S3FileDownloadInfo {
            channel_id: 1,
            path: "/custom-redir.bin".into(),
            url: redir_url,
        };
        let opts = S3DownloadDataOptions {
            seek_position: 0,
            transfer: S3TransferOptions {
                http_client: Some(reqwest::Client::new()),
                allow_insecure_http: Some(true),
                ..Default::default()
            },
        };
        let err = download_s3_file_data(&info, &mut Vec::new(), &opts)
            .await
            .expect_err("silent redirect by custom reqwest::Client must be refused");
        let _ = redir_task.await;
        let _ = target_task.await;
        assert!(matches!(err, Error::S3Transfer(_)));
    }

    mod control_plane_parity {
        use super::*;
        use crate::core::command::get_voice_response;
        use crate::core::types::{ClientOptions, CommandHandler, CommandMiddleware};
        use crate::file::s3::protocol::s3_response_spec;
        use std::collections::VecDeque;
        use std::future::Future;
        use std::sync::atomic::AtomicUsize;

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
                "s3-test".into(),
                ClientOptions {
                    command_middleware: vec![Box::new(mw)],
                    ..Default::default()
                },
            )
            .expect("valid client options");
            let init_line = "initserver virtualserver_version=6.0.0-beta14 virtualserver_capability_extensions=FILETIME,\\ss3 aclid=1";
            client.inject_test_command_line(1, init_line);
            assert!(client.server_capabilities().supports_s3());
            (client, recorded)
        }

        #[tokio::test]
        async fn missing_data_replies_return_error_no_data() {
            // 1. Missing `url` on presign -> Error::NoData("s3ft_getpresignedurl")
            let (client, _) = mock_s3_client(vec![Ok(vec![HashMap::from([
                ("notify_presigned_urls".into(), String::new()),
                ("return_code".into(), "2".into()),
            ])])]);
            let err = init_s3_file_upload(&client, 2, "/a.txt", 1, &S3FileOptions::default())
                .await
                .expect_err("missing url must fail");
            match err {
                Error::NoData(e) => assert_eq!(e.command, S3CommandName::GetPresignedURL.as_str()),
                other => panic!("expected Error::NoData, got {other:?}"),
            }

            // 2. Missing `success` on complete / delete / rename / rename_many -> Error::NoData
            let (client, _) = mock_s3_client(vec![Ok(vec![]), Ok(vec![]), Ok(vec![]), Ok(vec![])]);
            let dummy = S3FileUploadInfo {
                channel_id: 2,
                path: "/a.txt".into(),
                size: 1,
                url: "https://storage.example/a".into(),
            };
            match complete_s3_file_upload(&client, &dummy, &CompleteS3UploadOptions::default())
                .await
                .expect_err("missing success on complete")
            {
                Error::NoData(e) => {
                    assert_eq!(e.command, S3CommandName::UploadDoneNotification.as_str())
                }
                other => panic!("expected Error::NoData, got {other:?}"),
            }
            match delete_s3_file(&client, 2, &["/a.txt".into()], &S3FileOptions::default())
                .await
                .expect_err("missing success on delete")
            {
                Error::NoData(e) => assert_eq!(e.command, S3CommandName::DeleteFile.as_str()),
                other => panic!("expected Error::NoData, got {other:?}"),
            }
            match rename_s3_file(&client, 2, "/a.txt", "/b.txt", &S3FileOptions::default())
                .await
                .expect_err("missing success on rename")
            {
                Error::NoData(e) => assert_eq!(e.command, S3CommandName::RenameFile.as_str()),
                other => panic!("expected Error::NoData, got {other:?}"),
            }
            match rename_s3_files(
                &client,
                2,
                &[S3FileRename {
                    old_path: "/a.txt".into(),
                    new_path: "/b.txt".into(),
                }],
                &S3FileOptions::default(),
            )
            .await
            .expect_err("missing success on rename_many")
            {
                Error::NoData(e) => assert_eq!(e.command, S3CommandName::RenameFiles.as_str()),
                other => panic!("expected Error::NoData, got {other:?}"),
            }

            // 3. Missing `b64_json` on list_s3_files -> Error::NoData("s3ft_list_files")
            let (client, _) = mock_s3_client(vec![Ok(vec![])]);
            match list_s3_files(&client, 2, &S3FileOptions::default())
                .await
                .expect_err("missing b64_json")
            {
                Error::NoData(e) => assert_eq!(e.command, S3CommandName::ListFiles.as_str()),
                other => panic!("expected Error::NoData, got {other:?}"),
            }
        }

        #[tokio::test]
        async fn s3_file_options_and_complete_options_forward_signal_timeout_and_on_sent() {
            let sent_count = Arc::new(AtomicUsize::new(0));
            let sent_count_cb = Arc::clone(&sent_count);
            let on_sent: OnSentCallback = Arc::new(move || {
                sent_count_cb.fetch_add(1, Ordering::SeqCst);
            });
            let active_sig = AbortSignal::new();

            let (client, recorded) = mock_s3_client(vec![
                Ok(vec![HashMap::from([
                    ("url".into(), "https://storage.example/up".into()),
                    ("key".into(), "/confirmed.txt".into()),
                ])]),
                Ok(vec![HashMap::from([("success".into(), "1".into())])]),
                Ok(vec![HashMap::from([("b64_json".into(), String::new())])]),
                Ok(vec![HashMap::from([("success".into(), "1".into())])]),
                Ok(vec![HashMap::from([("success".into(), "1".into())])]),
            ]);

            let opts = S3FileOptions {
                password: Some("pw".into()),
                signal: Some(active_sig.clone()),
                timeout_ms: Some(4321),
                on_sent: Some(Arc::clone(&on_sent)),
            };
            let info = init_s3_file_upload(&client, 2, "a.txt", 5, &opts)
                .await
                .expect("init upload");
            assert_eq!(info.path, "/confirmed.txt");

            complete_s3_file_upload(
                &client,
                &info,
                &CompleteS3UploadOptions {
                    password: Some("pw".into()),
                    etag: Some("\"e1\"".into()),
                    signal: Some(active_sig.clone()),
                    timeout_ms: Some(4321),
                    on_sent: Some(Arc::clone(&on_sent)),
                },
            )
            .await
            .expect("complete upload");

            assert!(
                list_s3_files(&client, 2, &opts)
                    .await
                    .expect("list")
                    .is_empty()
            );
            delete_s3_file(&client, 2, &["/a.txt".into()], &opts)
                .await
                .expect("delete");
            rename_s3_file(&client, 2, "/a.txt", "/b.txt", &opts)
                .await
                .expect("rename");

            assert_eq!(sent_count.load(Ordering::SeqCst), 5);
            {
                let calls = recorded.lock();
                assert_eq!(calls.len(), 5);
                for (req, timeout_ms, has_signal) in calls.iter() {
                    assert_eq!(*timeout_ms, Some(4321));
                    assert!(*has_signal);
                    assert!(get_voice_response(req).is_some());
                }
                assert_eq!(
                    get_voice_response(&calls[1].0),
                    Some(&s3_response_spec(S3CommandName::UploadDoneNotification))
                );
            }

            // Aborted signal cancels before sending.
            let aborted = AbortSignal::new();
            aborted.abort_with_reason("cancel-control-cmd");
            let aborted_opts = S3FileOptions {
                signal: Some(aborted.clone()),
                ..Default::default()
            };
            let err = list_s3_files(&client, 2, &aborted_opts)
                .await
                .expect_err("aborted list must fail");
            assert_eq!(err.to_string(), "cancel-control-cmd");
            let err_complete = complete_s3_file_upload(
                &client,
                &info,
                &CompleteS3UploadOptions {
                    signal: Some(aborted),
                    ..Default::default()
                },
            )
            .await
            .expect_err("aborted complete must fail");
            assert_eq!(err_complete.to_string(), "cancel-control-cmd");
        }

        #[tokio::test]
        async fn s3_files_handle_remove_avatar_and_remove_icon_accept_command_options() {
            let sent_count = Arc::new(AtomicUsize::new(0));
            let sent_cb = Arc::clone(&sent_count);
            let sig = AbortSignal::new();

            let (client, recorded) = mock_s3_client(vec![
                Ok(vec![HashMap::from([("success".into(), "1".into())])]),
                Ok(vec![]),
                Ok(vec![HashMap::from([("success".into(), "1".into())])]),
            ]);

            let s3 = S3Files::new(&client, S3Defaults::default());
            let cmd_opts = CommandOptions {
                signal: Some(sig.clone()),
                timeout_ms: Some(3210),
                on_sent: Some(Arc::new(move || {
                    sent_cb.fetch_add(1, Ordering::SeqCst);
                })),
            };
            s3.remove_avatar(Some(&cmd_opts))
                .await
                .expect("remove_avatar");
            s3.remove_icon(42, Some(&cmd_opts))
                .await
                .expect("remove_icon");

            assert_eq!(sent_count.load(Ordering::SeqCst), 3);
            let calls = recorded.lock();
            assert_eq!(calls.len(), 3);
            assert_eq!(calls[0].0.command, S3CommandName::DeleteFile.as_str());
            assert_eq!(calls[0].1, Some(3210));
            assert!(calls[0].2);
            assert_eq!(calls[1].0.command, "clientupdate");
            assert_eq!(calls[1].1, Some(3210));
            assert!(calls[1].2);
            assert_eq!(calls[2].0.command, S3CommandName::DeleteFile.as_str());
            assert_eq!(calls[2].1, Some(3210));
            assert!(calls[2].2);
        }

        #[tokio::test]
        async fn upload_s3_file_does_not_complete_when_storage_refuses_and_download_enforces_streaming_max_size()
         {
            // 1. Storage 403 prevents complete_s3_file_upload from being sent.
            let xml = "<Error><Code>AccessDenied</Code></Error>";
            let resp = format!(
                "HTTP/1.1 403 Forbidden\r\nContent-Length: {}\r\n\r\n{xml}",
                xml.len()
            );
            let (url_403, t_403) = spawn_http_mock(resp.into_bytes()).await;
            let (client, recorded) = mock_s3_client(vec![Ok(vec![HashMap::from([
                ("url".into(), url_403),
                ("key".into(), "/a.txt".into()),
            ])])]);
            let err = upload_s3_file(
                &client,
                2,
                "/a.txt",
                b"x",
                &UploadS3FileOptions {
                    transfer: insecure_http_opts(),
                    ..Default::default()
                },
            )
            .await
            .expect_err("403 upload must fail");
            let _ = t_403.await;
            assert!(matches!(
                err,
                Error::S3Transfer(S3TransferError {
                    status: Some(403),
                    ..
                })
            ));
            assert_eq!(recorded.lock().len(), 1);
            assert_eq!(
                recorded.lock()[0].0.command,
                S3CommandName::GetPresignedURL.as_str()
            );

            // 2. Chunked download with NO Content-Length enforces max_size while streaming.
            let chunked = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n".to_vec();
            let (url_chunked, t_chunked) = spawn_http_mock(chunked).await;
            let (client2, _) = mock_s3_client(vec![Ok(vec![HashMap::from([
                ("url".into(), url_chunked),
                ("key".into(), "/a.txt".into()),
            ])])]);
            let err_max = download_s3_file(
                &client2,
                2,
                "/a.txt",
                DownloadS3FileOptions {
                    max_size: Some(4),
                    transfer: insecure_http_opts(),
                    ..Default::default()
                },
            )
            .await
            .expect_err("chunked download over max_size must fail");
            let _ = t_chunked.await;
            assert!(matches!(err_max, Error::S3Transfer(_)));
            assert!(
                err_max
                    .to_string()
                    .contains("over the 4 bytes max_size allows")
            );

            // 3. Streaming download via `dest: Some(&mut sink)` bypasses `max_size` and leaves sink open.
            let chunked2 = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n3\r\ndef\r\n0\r\n\r\n".to_vec();
            let (url_dest, t_dest) = spawn_http_mock(chunked2).await;
            let (client3, _) = mock_s3_client(vec![Ok(vec![HashMap::from([
                ("url".into(), url_dest),
                ("key".into(), "/a.txt".into()),
            ])])]);
            let mut sink = ByteSink::buffer();
            let ret = download_s3_file(
                &client3,
                2,
                "/a.txt",
                DownloadS3FileOptions {
                    dest: Some(&mut sink),
                    max_size: Some(2),
                    transfer: insecure_http_opts(),
                    ..Default::default()
                },
            )
            .await
            .expect("dest download ignores max_size");
            let _ = t_dest.await;
            assert!(ret.is_empty());
            assert_eq!(sink.as_bytes(), Some(b"abcdef".as_slice()));

            // 4. Streaming upload via `ByteSource::from_reader` requires `options.size`, and
            //    mismatched declared size on in-memory buffer fails before sending any command.
            let (client4, recorded4) = mock_s3_client(vec![]);
            let missing_size = upload_s3_file(
                &client4,
                2,
                "/stream.txt",
                ByteSource::from_reader(std::io::Cursor::new(b"hi".to_vec())),
                &UploadS3FileOptions::default(),
            )
            .await
            .expect_err("stream without options.size must fail");
            assert!(missing_size.to_string().contains("options.size"));
            let wrong_size = upload_s3_file(
                &client4,
                2,
                "/buf.txt",
                b"hi",
                &UploadS3FileOptions {
                    size: Some(99),
                    ..Default::default()
                },
            )
            .await
            .expect_err("mismatched options.size on buffer must fail");
            assert!(wrong_size.to_string().contains("size says 99 bytes"));
            assert!(recorded4.lock().is_empty());
        }
    }
}
