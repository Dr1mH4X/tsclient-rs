//! Classic file transfer and TeamSpeak 6 S3 presigned file models and options.

use std::fmt;

use crate::core::command::OnSentCallback;
use crate::core::types::AbortSignal;

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileUploadInfo {
    pub file_transfer_key: String,
    pub size: u64,
    pub seek_position: u64,
    pub client_file_transfer_id: u16,
    pub server_file_transfer_id: u16,
    pub port: u16,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileDownloadInfo {
    pub file_transfer_key: String,
    pub size: u64,
    pub seek_position: u64,
    pub client_file_transfer_id: u16,
    pub server_file_transfer_id: u16,
    pub port: u16,
}

/// One entry of a directory listing (`ftgetfilelist`), or one file's details (`ftgetfileinfo`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileEntry {
    /// File or directory name.
    pub name: String,
    /// Size in bytes (`0` for a directory).
    pub size: u64,
    /// Last modification time as Unix epoch milliseconds (`None` when absent or `0`).
    /// Normalized across TS3 seconds, TS6 listing milliseconds, and TS6 `ftgetfileinfo` nanoseconds.
    pub modified_at_ms: Option<u64>,
    /// `true` when `type=0` (directory), `false` for files or `ftgetfileinfo` rows.
    pub is_directory: bool,
}

/// One entry of a recursive directory listing (`list_files_recursive`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileTreeEntry {
    /// File or directory name.
    pub name: String,
    /// Full path from the channel root (leading `/`, no trailing `/` on directories).
    pub path: String,
    /// Size in bytes (`0` for a directory).
    pub size: u64,
    /// Last modification time as Unix epoch milliseconds (`None` when absent or `0`).
    pub modified_at_ms: Option<u64>,
    /// `true` when this entry is a directory.
    pub is_directory: bool,
}

/// Common options for channel file commands (`ftgetfilelist`, `ftgetfileinfo`, `ftcreatedir`, `ftdeletefile`).
#[derive(Clone, Default)]
pub struct FileOptions {
    /// Channel password in cleartext (encoded by the executor as `cpw`).
    pub password: Option<String>,
    /// Optional cancellation signal.
    pub signal: Option<AbortSignal>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when the command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
}

impl fmt::Debug for FileOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileOptions")
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("signal", &self.signal.as_ref().map(|_| "<signal>"))
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// Options for recursive directory listing (`list_files_recursive`).
#[derive(Clone, Default)]
pub struct FileTreeOptions {
    /// Channel password in cleartext (encoded by the executor as `cpw`).
    pub password: Option<String>,
    /// Maximum directory depth (`1` lists only the starting directory; default `16`). Must be >= 1.
    pub max_depth: Option<usize>,
    /// Optional cancellation signal.
    pub signal: Option<AbortSignal>,
    /// Optional command timeout override in milliseconds for each directory query.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when each command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
}

impl fmt::Debug for FileTreeOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileTreeOptions")
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("max_depth", &self.max_depth)
            .field("signal", &self.signal.as_ref().map(|_| "<signal>"))
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// Options for `rename_file` (`ftrenamefile`), including optional cross-channel move.
#[derive(Clone, Default)]
pub struct FileRenameOptions {
    /// Source channel password in cleartext (encoded by the executor as `cpw`).
    pub password: Option<String>,
    /// Destination channel ID when moving across channels (`None` or `Some(0)` stays in source channel).
    pub target_channel_id: Option<u64>,
    /// Destination channel password in cleartext (encoded by the executor as `tcpw`; sent only with `target_channel_id`).
    pub target_channel_password: Option<String>,
    /// Optional cancellation signal.
    pub signal: Option<AbortSignal>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when the command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
}

impl fmt::Debug for FileRenameOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileRenameOptions")
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("target_channel_id", &self.target_channel_id)
            .field(
                "target_channel_password",
                &self.target_channel_password.as_ref().map(|_| "<redacted>"),
            )
            .field("signal", &self.signal.as_ref().map(|_| "<signal>"))
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// Options for `stop_file_transfer` (`ftstop`).
#[derive(Clone, Default)]
pub struct FileTransferStopOptions {
    /// Remove the server's partial file (`delete=1`); defaults to `false` (`delete=0`).
    pub remove_partial_file: bool,
    /// Optional cancellation signal.
    pub signal: Option<AbortSignal>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when the command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
}

impl fmt::Debug for FileTransferStopOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileTransferStopOptions")
            .field("remove_partial_file", &self.remove_partial_file)
            .field("signal", &self.signal.as_ref().map(|_| "<signal>"))
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// An active file transfer reported by `ftlist`.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ActiveTransfer {
    pub client_id: u16,
    pub path: String,
    pub name: String,
    pub size: u64,
    pub size_done: u64,
    pub client_file_transfer_id: u16,
    pub server_file_transfer_id: u16,
    pub sender: String,
    pub status: i32,
    pub current_speed: f64,
    pub average_speed: f64,
    pub runtime_ms: u64,
}

/// Options for `init_file_upload` (`ftinitupload`).
#[derive(Clone, Default)]
pub struct FileUploadOptions {
    /// Channel password in cleartext (encoded by the executor as `cpw`).
    pub password: Option<String>,
    /// Replace an existing file (`overwrite=1`); defaults to `false`.
    pub overwrite: bool,
    /// Resume an interrupted upload (`resume=1`); defaults to `false`. Mutually exclusive with `overwrite`.
    pub resume: bool,
    /// Optional cancellation signal.
    pub signal: Option<AbortSignal>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when the command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
}

impl fmt::Debug for FileUploadOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileUploadOptions")
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("overwrite", &self.overwrite)
            .field("resume", &self.resume)
            .field("signal", &self.signal.as_ref().map(|_| "<signal>"))
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// Options for `init_file_download` (`ftinitdownload`).
#[derive(Clone, Default)]
pub struct FileDownloadOptions {
    /// Channel password in cleartext (encoded by the executor as `cpw`).
    pub password: Option<String>,
    /// Byte offset to resume from (`seekpos`); defaults to `0`.
    pub seek_position: u64,
    /// Optional cancellation signal.
    pub signal: Option<AbortSignal>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when the command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
}

impl fmt::Debug for FileDownloadOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileDownloadOptions")
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("seek_position", &self.seek_position)
            .field("signal", &self.signal.as_ref().map(|_| "<signal>"))
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// Common command options for TeamSpeak 6 S3 file commands (`s3ft_*`).
#[derive(Clone, Default)]
pub struct S3FileOptions {
    /// Channel password in cleartext (hashed via `hash_password` as `chpw`).
    pub password: Option<String>,
    /// Optional cancellation signal.
    pub signal: Option<AbortSignal>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when the command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
}

impl fmt::Debug for S3FileOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3FileOptions")
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("signal", &self.signal.as_ref().map(|_| "<signal>"))
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// Presigned upload descriptor returned by `init_s3_file_upload`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3FileUploadInfo {
    pub channel_id: u64,
    pub path: String,
    pub size: u64,
    pub url: String,
}

/// Presigned download descriptor returned by `init_s3_file_download`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3FileDownloadInfo {
    pub channel_id: u64,
    pub path: String,
    pub url: String,
}

/// One file entry returned by `list_s3_files` (`s3ft_list_files`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3FileEntry {
    /// Full file path from the channel root (always begins with `/`).
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// Canonical UTC ISO 8601 timestamp (`YYYY-MM-DDTHH:MM:SS.sssZ`) when `last_modified` is valid.
    pub modified_at: Option<String>,
}

/// Storage response summary returned by `upload_s3_file_data`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3UploadResult {
    pub etag: Option<String>,
}

/// Options for `complete_s3_file_upload` (`s3ft_upload_done_notification`).
#[derive(Clone, Default)]
pub struct CompleteS3UploadOptions {
    /// Channel password in cleartext (hashed via `hash_password` as `chpw`).
    pub password: Option<String>,
    /// Optional ETag kept for forward compatibility with `teamspeak-js`.
    pub etag: Option<String>,
    /// Optional cancellation signal.
    pub signal: Option<AbortSignal>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
    /// Optional callback invoked when the command is handed to the transport.
    pub on_sent: Option<OnSentCallback>,
}

impl fmt::Debug for CompleteS3UploadOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CompleteS3UploadOptions")
            .field("password", &self.password.as_ref().map(|_| "<redacted>"))
            .field("etag", &self.etag)
            .field("signal", &self.signal.as_ref().map(|_| "<signal>"))
            .field("timeout_ms", &self.timeout_ms)
            .field("on_sent", &self.on_sent.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// One rename entry for `rename_s3_files` (`s3ft_renamefiles`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3FileRename {
    pub old_path: String,
    pub new_path: String,
}
