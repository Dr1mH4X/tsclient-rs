//! File transfer — mirrors `teamspeak-js/src/client/transfer.ts`
//!
//! TeamSpeak file transfer sends the TCP key and file bytes in plaintext; there is no transport encryption.
//! Callers should move sensitive files over a trusted network or a custom connector (encrypted tunnel/proxy).

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::oneshot;

use crate::command::{build_command_ordered, build_command_rows};
use crate::types::*;

/// Default idle timeout for file transfer socket reads/writes (30 seconds).
pub const DEFAULT_TRANSFER_IDLE_TIMEOUT_MS: u64 = 30_000;

/// Default dial timeout when opening a file transfer TCP socket (10 seconds).
pub const DEFAULT_TRANSFER_DIAL_TIMEOUT_MS: u64 = 10_000;

/// Default maximum in-memory download size (256 MiB), matching `teamspeak-js`.
pub const DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES: usize = 256 * 1024 * 1024;

/// Chunk size used for TCP file streaming (64 KiB, matching `teamspeak-js`).
const TRANSFER_CHUNK_SIZE: usize = 64 * 1024;

/// Bidirectional byte stream accepted by the file transfer engine (TCP sockets, tunnels, or mock streams).
pub trait TransferStream: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> TransferStream for T {}

/// Boxed bidirectional stream returned by a custom [`TransferConnector`].
pub type BoxedTransferStream = Box<dyn TransferStream>;

/// Future returned by a custom [`TransferConnector`].
pub type TransferConnectorFuture =
    Pin<Box<dyn Future<Output = Result<BoxedTransferStream, crate::Error>> + Send>>;

/// Custom TCP stream connector hook `(host, port) -> stream` for proxies, tunnels, or testing.
pub type TransferConnector = Arc<dyn Fn(String, u16) -> TransferConnectorFuture + Send + Sync>;

/// Progress callback invoked after each chunk is moved.
pub type TransferProgressCallback = Arc<dyn Fn(FileTransferProgress) + Send + Sync>;

/// Options governing a TCP file transfer (idle timeout, abort signal, progress callback, custom connector).
#[derive(Clone, Default)]
pub struct FileTransferOptions {
    /// Idle timeout in milliseconds for connect/key-write/chunk I/O (`0` disables timeout).
    /// Defaults to [`DEFAULT_TRANSFER_IDLE_TIMEOUT_MS`] (`30_000` ms) for I/O and
    /// [`DEFAULT_TRANSFER_DIAL_TIMEOUT_MS`] (`10_000` ms) for dialing when `None`.
    pub idle_timeout_ms: Option<u64>,
    /// Optional cancellation signal that aborts dialing or in-progress streaming.
    pub signal: Option<AbortSignal>,
    /// Optional progress callback notified with `(transferred_bytes, total_bytes)`.
    pub on_progress: Option<TransferProgressCallback>,
    /// Optional custom stream connector hook replacing direct `TcpStream::connect`.
    pub connector: Option<TransferConnector>,
}

impl fmt::Debug for FileTransferOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileTransferOptions")
            .field("idle_timeout_ms", &self.idle_timeout_ms)
            .field("signal", &self.signal.as_ref().map(|_| "<AbortSignal>"))
            .field("on_progress", &self.on_progress.as_ref().map(|_| "<fn>"))
            .field("connector", &self.connector.as_ref().map(|_| "<connector>"))
            .finish()
    }
}

#[derive(Debug, Clone)]
pub enum FtNotification {
    Upload(FileUploadInfo),
    Download(FileDownloadInfo),
    Status(FileTransferStatusInfo),
}

pub struct FileTransferTracker {
    pending: HashMap<i32, oneshot::Sender<FtNotification>>,
    next_id: i32,
}

impl FileTransferTracker {
    pub fn new() -> Self {
        Self {
            pending: HashMap::new(),
            next_id: 0,
        }
    }

    pub fn register(&mut self) -> (i32, oneshot::Receiver<FtNotification>) {
        self.next_id += 1;
        if self.next_id > 65535 {
            self.next_id = 1;
        }
        let cftid = self.next_id;
        let (tx, rx) = oneshot::channel();
        self.pending.insert(cftid, tx);
        (cftid, rx)
    }

    pub fn unregister(&mut self, cftid: i32) {
        self.pending.remove(&cftid);
    }

    pub fn notify(&mut self, cftid: i32, value: FtNotification) {
        if let Some(sender) = self.pending.remove(&cftid) {
            let _ = sender.send(value);
        }
    }

    pub fn reset(&mut self) {
        self.pending.clear();
        self.next_id = 0;
    }
}

/// Normalize a file transfer host candidate, ignoring empty strings and wildcard bind addresses (`0.0.0.0`, `::`).
pub(crate) fn normalize_transfer_host(raw: Option<&str>) -> Option<String> {
    let trimmed = raw?.trim();
    let unbracketed = trimmed
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(trimmed);
    if unbracketed.is_empty() || unbracketed == "0.0.0.0" || unbracketed == "::" {
        None
    } else {
        Some(unbracketed.to_string())
    }
}

/// Resolve the target file transfer host:
/// 1. Caller-supplied explicit host (if non-empty and non-wildcard)
/// 2. Server-advertised `ip` from `notifystartupload`/`notifystartdownload` (if non-empty and non-wildcard)
/// 3. Active connection host from [`crate::Client::remote_host`]
pub(crate) fn resolve_transfer_host(
    client: &crate::Client,
    explicit_host: Option<&str>,
    server_ip: Option<&str>,
) -> Result<String, crate::Error> {
    if let Some(host) = normalize_transfer_host(explicit_host) {
        return Ok(host);
    }
    if let Some(host) = normalize_transfer_host(server_ip) {
        return Ok(host);
    }
    let fallback = client.remote_host();
    if let Some(host) = normalize_transfer_host(fallback.as_deref()) {
        return Ok(host);
    }
    Err(crate::Error::FileTransfer(
        "the file transfer port is on a host this connection does not name: pass it as options.host"
            .into(),
    ))
}

/// Compute remaining byte count (`size - seek_position`), rejecting an offset past `size`.
pub(crate) fn bytes_to_move(size: u64, seek_position: u64) -> Result<u64, crate::Error> {
    size.checked_sub(seek_position).ok_or_else(|| {
        crate::Error::FileTransfer(format!(
            "seek position {seek_position} exceeds file size {size}"
        ))
    })
}

/// Internal transfer failure classification so high-level callers know whether
/// `ftstop` cleanup is safe (before connect or on explicit abort).
pub(crate) enum TransferFailure {
    BeforeConnect(crate::Error),
    DuringTransfer { err: crate::Error, aborted: bool },
}

impl TransferFailure {
    pub(crate) fn into_error(self) -> crate::Error {
        match self {
            Self::BeforeConnect(err) => err,
            Self::DuringTransfer { err, .. } => err,
        }
    }

    pub(crate) fn should_stop_on_server(&self) -> bool {
        match self {
            Self::BeforeConnect(_) => true,
            Self::DuringTransfer { aborted, .. } => *aborted,
        }
    }
}

fn check_aborted(signal: Option<&AbortSignal>) -> Result<(), crate::Error> {
    if signal.is_some_and(AbortSignal::is_aborted) {
        return Err(crate::Error::FileTransfer("file transfer aborted".into()));
    }
    Ok(())
}

async fn run_with_timeout_and_abort<T, F>(
    fut: F,
    timeout_ms: u64,
    signal: Option<&AbortSignal>,
    timeout_msg: &str,
) -> Result<T, (crate::Error, bool)>
where
    F: Future<Output = Result<T, crate::Error>>,
{
    if signal.is_some_and(AbortSignal::is_aborted) {
        return Err((
            crate::Error::FileTransfer("file transfer aborted".into()),
            true,
        ));
    }
    match (timeout_ms, signal) {
        (0, None) => fut.await.map_err(|err| (err, false)),
        (0, Some(sig)) => {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => Err((
                    crate::Error::FileTransfer("file transfer aborted".into()),
                    true,
                )),
                res = fut => res.map_err(|err| (err, false)),
            }
        }
        (ms, None) => tokio::time::timeout(Duration::from_millis(ms), fut)
            .await
            .map_err(|_| (crate::Error::FileTransfer(timeout_msg.to_string()), false))?
            .map_err(|err| (err, false)),
        (ms, Some(sig)) => {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => Err((
                    crate::Error::FileTransfer("file transfer aborted".into()),
                    true,
                )),
                res = tokio::time::timeout(Duration::from_millis(ms), fut) => {
                    res.map_err(|_| (crate::Error::FileTransfer(timeout_msg.to_string()), false))?
                        .map_err(|err| (err, false))
                }
            }
        }
    }
}

/// Open the file transfer TCP connection; this low-level entry point does not send the transfer key.
pub async fn dial_file_transfer(
    host: &str,
    port: u16,
) -> Result<tokio::net::TcpStream, crate::Error> {
    if port == 0 {
        return Err(crate::Error::FileTransfer(
            "invalid file transfer port: 0".into(),
        ));
    }
    tokio::time::timeout(
        Duration::from_millis(DEFAULT_TRANSFER_DIAL_TIMEOUT_MS),
        tokio::net::TcpStream::connect((host, port)),
    )
    .await
    .map_err(|_| crate::Error::FileTransfer("connection timeout".into()))?
    .map_err(|e| crate::Error::FileTransfer(format!("failed to connect: {e}")))
}

/// Open a file transfer stream honoring [`FileTransferOptions`] (custom connector, timeout, abort signal).
/// Does not send the transfer key.
pub async fn dial_file_transfer_with_options(
    host: &str,
    port: u16,
    options: &FileTransferOptions,
) -> Result<BoxedTransferStream, crate::Error> {
    if port == 0 {
        return Err(crate::Error::FileTransfer(
            "invalid file transfer port: 0".into(),
        ));
    }
    check_aborted(options.signal.as_ref())?;
    let dial_timeout_ms = options
        .idle_timeout_ms
        .unwrap_or(DEFAULT_TRANSFER_DIAL_TIMEOUT_MS);
    let fut: TransferConnectorFuture = if let Some(ref connector) = options.connector {
        connector(host.to_string(), port)
    } else {
        let host_owned = host.to_string();
        Box::pin(async move {
            let stream = tokio::net::TcpStream::connect((host_owned.as_str(), port))
                .await
                .map_err(|e| crate::Error::FileTransfer(format!("failed to connect: {e}")))?;
            Ok(Box::new(stream) as BoxedTransferStream)
        })
    };
    run_with_timeout_and_abort(
        fut,
        dial_timeout_ms,
        options.signal.as_ref(),
        "connection timeout",
    )
    .await
    .map_err(|(err, _)| err)
}

async fn open_transfer(
    host: &str,
    port: i32,
    key: &str,
    options: &FileTransferOptions,
) -> Result<BoxedTransferStream, TransferFailure> {
    let port = u16::try_from(port).map_err(|_| {
        TransferFailure::BeforeConnect(crate::Error::FileTransfer(format!(
            "invalid file transfer port: {port}"
        )))
    })?;
    let mut stream = dial_file_transfer_with_options(host, port, options)
        .await
        .map_err(TransferFailure::BeforeConnect)?;

    let io_timeout_ms = options
        .idle_timeout_ms
        .unwrap_or(DEFAULT_TRANSFER_IDLE_TIMEOUT_MS);
    let key_bytes = key.as_bytes();
    run_with_timeout_and_abort(
        async {
            stream.write_all(key_bytes).await.map_err(|e| {
                crate::Error::FileTransfer(format!("failed to send transfer key: {e}"))
            })
        },
        io_timeout_ms,
        options.signal.as_ref(),
        "transfer key write timeout",
    )
    .await
    .map_err(|(err, aborted)| TransferFailure::DuringTransfer { err, aborted })?;

    Ok(stream)
}

pub(crate) async fn upload_file_data_internal<R: AsyncRead + Unpin>(
    host: &str,
    info: &FileUploadInfo,
    mut data: R,
    options: &FileTransferOptions,
) -> Result<(), TransferFailure> {
    let expected =
        bytes_to_move(info.size, info.seek_position).map_err(TransferFailure::BeforeConnect)?;
    let mut stream = open_transfer(host, info.port, &info.file_transfer_key, options).await?;
    let io_timeout_ms = options
        .idle_timeout_ms
        .unwrap_or(DEFAULT_TRANSFER_IDLE_TIMEOUT_MS);

    let mut buffer = vec![0u8; TRANSFER_CHUNK_SIZE];
    let mut transferred: u64 = 0;

    loop {
        if let Err(err) = check_aborted(options.signal.as_ref()) {
            return Err(TransferFailure::DuringTransfer { err, aborted: true });
        }
        let read_len =
            data.read(&mut buffer)
                .await
                .map_err(|e| TransferFailure::DuringTransfer {
                    err: crate::Error::FileTransfer(format!("read failed: {e}")),
                    aborted: false,
                })?;
        if read_len == 0 {
            break;
        }
        let next_total = transferred.saturating_add(read_len as u64);
        if next_total > expected {
            return Err(TransferFailure::DuringTransfer {
                err: crate::Error::FileTransfer(format!(
                    "upload data exceeds declared size {expected}"
                )),
                aborted: false,
            });
        }
        let chunk = &buffer[..read_len];
        run_with_timeout_and_abort(
            async {
                stream
                    .write_all(chunk)
                    .await
                    .map_err(|e| crate::Error::FileTransfer(format!("write failed: {e}")))
            },
            io_timeout_ms,
            options.signal.as_ref(),
            "upload write timeout",
        )
        .await
        .map_err(|(err, aborted)| TransferFailure::DuringTransfer { err, aborted })?;
        transferred = next_total;
        if let Some(ref cb) = options.on_progress {
            cb(FileTransferProgress {
                transferred_bytes: transferred,
                total_bytes: expected,
            });
        }
    }

    if transferred < expected {
        return Err(TransferFailure::DuringTransfer {
            err: crate::Error::FileTransfer(format!(
                "upload ended after {transferred} of {expected} declared bytes"
            )),
            aborted: false,
        });
    }

    // The server decides when an upload ends: it closes the connection after the declared bytes.
    // A client half-close first makes some servers store the file as 0 bytes.
    let mut sink = [0u8; 1];
    loop {
        let len = run_with_timeout_and_abort(
            async {
                stream
                    .read(&mut sink)
                    .await
                    .map_err(|e| crate::Error::FileTransfer(format!("upload close failed: {e}")))
            },
            io_timeout_ms,
            options.signal.as_ref(),
            "upload close timeout",
        )
        .await
        .map_err(|(err, aborted)| TransferFailure::DuringTransfer { err, aborted })?;
        if len == 0 {
            break;
        }
    }
    Ok(())
}

pub(crate) async fn download_file_data_internal<W: AsyncWrite + Unpin>(
    host: &str,
    info: &FileDownloadInfo,
    mut dest: W,
    options: &FileTransferOptions,
) -> Result<(), TransferFailure> {
    let expected =
        bytes_to_move(info.size, info.seek_position).map_err(TransferFailure::BeforeConnect)?;
    let mut stream = open_transfer(host, info.port, &info.file_transfer_key, options).await?;
    let io_timeout_ms = options
        .idle_timeout_ms
        .unwrap_or(DEFAULT_TRANSFER_IDLE_TIMEOUT_MS);

    let mut remaining = expected;
    let mut transferred: u64 = 0;
    let mut buffer = vec![0u8; TRANSFER_CHUNK_SIZE];

    loop {
        // Read at most one byte past the declared length; if there is extra, do not hand it to the caller.
        let limit = remaining.saturating_add(1).min(buffer.len() as u64) as usize;
        let read_len = run_with_timeout_and_abort(
            async {
                stream
                    .read(&mut buffer[..limit])
                    .await
                    .map_err(|e| crate::Error::FileTransfer(format!("read failed: {e}")))
            },
            io_timeout_ms,
            options.signal.as_ref(),
            "download read timeout",
        )
        .await
        .map_err(|(err, aborted)| TransferFailure::DuringTransfer { err, aborted })?;

        if read_len == 0 {
            if remaining != 0 {
                return Err(TransferFailure::DuringTransfer {
                    err: crate::Error::FileTransfer(format!(
                        "download ended with {remaining} bytes missing"
                    )),
                    aborted: false,
                });
            }
            break;
        }
        if read_len as u64 > remaining {
            return Err(TransferFailure::DuringTransfer {
                err: crate::Error::FileTransfer("download exceeds announced size".into()),
                aborted: false,
            });
        }
        dest.write_all(&buffer[..read_len])
            .await
            .map_err(|e| TransferFailure::DuringTransfer {
                err: crate::Error::FileTransfer(format!("write failed: {e}")),
                aborted: false,
            })?;
        remaining -= read_len as u64;
        transferred += read_len as u64;
        if let Some(ref cb) = options.on_progress {
            cb(FileTransferProgress {
                transferred_bytes: transferred,
                total_bytes: expected,
            });
        }
    }

    dest.flush()
        .await
        .map_err(|e| TransferFailure::DuringTransfer {
            err: crate::Error::FileTransfer(format!("flush failed: {e}")),
            aborted: false,
        })
}

/// Send ftkey and raw file bytes over plaintext TCP, matching the JS/Go reference (default transfer options).
pub async fn upload_file_data<R: AsyncRead + Unpin>(
    host: &str,
    info: &FileUploadInfo,
    data: R,
) -> Result<(), crate::Error> {
    upload_file_data_with_options(host, info, data, &FileTransferOptions::default()).await
}

/// Send ftkey and raw file bytes over plaintext TCP; supports progress callbacks, a custom connector, an idle timeout, and a cancellation signal.
pub async fn upload_file_data_with_options<R: AsyncRead + Unpin>(
    host: &str,
    info: &FileUploadInfo,
    data: R,
    options: &FileTransferOptions,
) -> Result<(), crate::Error> {
    upload_file_data_internal(host, info, data, options)
        .await
        .map_err(TransferFailure::into_error)
}

/// Send ftkey over plaintext TCP, receive exactly the declared byte count, and wait for the server to close (default transfer options).
pub async fn download_file_data<W: AsyncWrite + Unpin>(
    host: &str,
    info: &FileDownloadInfo,
    dest: W,
) -> Result<(), crate::Error> {
    download_file_data_with_options(host, info, dest, &FileTransferOptions::default()).await
}

/// Send ftkey over plaintext TCP and receive the declared byte count (with `seek_position` resume offset); supports progress callbacks, a custom connector, an idle timeout, and a cancellation signal.
pub async fn download_file_data_with_options<W: AsyncWrite + Unpin>(
    host: &str,
    info: &FileDownloadInfo,
    dest: W,
    options: &FileTransferOptions,
) -> Result<(), crate::Error> {
    download_file_data_internal(host, info, dest, options)
        .await
        .map_err(TransferFailure::into_error)
}

/// Normalize a channel file path so it always starts with `/`.
pub(crate) fn as_ts_path(path: &str) -> String {
    if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    }
}

/// Build `ftdeletefile` for one or more paths with an empty channel password.
#[cfg(test)]
pub fn build_ft_delete_file(channel_id: u64, paths: &[String]) -> Option<String> {
    build_ft_delete_file_with_password(channel_id, paths, "")
}

/// Build `ftdeletefile` for one or more paths with an optional cleartext channel password (hashed via `hash_password`).
///
/// TeamSpeak multi-path delete is line-encoded: `cid` and `cpw` appear only on the first line,
/// every following line carries one `name=`, and lines are separated by a literal `|`.
pub fn build_ft_delete_file_with_password(
    channel_id: u64,
    paths: &[String],
    password: &str,
) -> Option<String> {
    if paths.is_empty() {
        return None;
    }
    let common = vec![
        ("cid".to_string(), channel_id.to_string()),
        ("cpw".to_string(), crate::helpers::hash_password(password)),
    ];
    let rows: Vec<Vec<(String, String)>> = paths
        .iter()
        .map(|path| vec![("name".to_string(), as_ts_path(path))])
        .collect();
    build_command_rows("ftdeletefile", &common, &rows)
}

#[cfg(test)]
pub fn build_ft_init_upload(
    channel_id: u64,
    path: &str,
    password: &str,
    size: u64,
    cftid: i32,
    overwrite: bool,
) -> String {
    build_ft_init_upload_with_options(channel_id, path, password, size, cftid, overwrite, false)
}

pub fn build_ft_init_upload_with_options(
    channel_id: u64,
    path: &str,
    password: &str,
    size: u64,
    cftid: i32,
    overwrite: bool,
    resume: bool,
) -> String {
    let target_path = as_ts_path(path);
    let cid = channel_id.to_string();
    let cpw = crate::helpers::hash_password(password);
    let size_str = size.to_string();
    let cftid_str = cftid.to_string();
    let overwrite_str = if overwrite { "1" } else { "0" };
    let resume_str = if resume { "1" } else { "0" };
    build_command_ordered(
        "ftinitupload",
        &[
            ("clientftfid", cftid_str.as_str()),
            ("name", target_path.as_str()),
            ("cid", cid.as_str()),
            ("cpw", cpw.as_str()),
            ("size", size_str.as_str()),
            ("overwrite", overwrite_str),
            ("resume", resume_str),
            ("proto", "0"),
        ],
    )
}

pub fn build_ft_init_download_with_options(
    channel_id: u64,
    path: &str,
    password: &str,
    cftid: i32,
    seek_position: u64,
) -> String {
    let target_path = as_ts_path(path);
    let cid = channel_id.to_string();
    let cpw = crate::helpers::hash_password(password);
    let cftid_str = cftid.to_string();
    let seek_str = seek_position.to_string();
    build_command_ordered(
        "ftinitdownload",
        &[
            ("clientftfid", cftid_str.as_str()),
            ("name", target_path.as_str()),
            ("cid", cid.as_str()),
            ("cpw", cpw.as_str()),
            ("seekpos", seek_str.as_str()),
            ("proto", "0"),
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;
    use tokio::net::TcpListener;

    fn download_info(port: u16, size: u64) -> FileDownloadInfo {
        FileDownloadInfo {
            file_transfer_key: "test-key".into(),
            size,
            seek_position: 0,
            client_file_transfer_id: 1,
            server_file_transfer_id: 2,
            port: i32::from(port),
            ip: None,
        }
    }

    fn upload_info(port: u16, size: u64, seek_position: u64) -> FileUploadInfo {
        FileUploadInfo {
            file_transfer_key: "test-key".into(),
            size,
            seek_position,
            client_file_transfer_id: 1,
            server_file_transfer_id: 2,
            port: i32::from(port),
            ip: None,
        }
    }

    #[tokio::test]
    async fn download_sends_raw_key_and_preserves_non_block_sized_icon_bytes() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let data = b"GIF89a-icon-data-tail";
        assert_ne!(data.len() % 16, 0);
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut key = [0u8; 8];
            socket.read_exact(&mut key).await.unwrap();
            assert_eq!(&key, b"test-key");
            socket.write_all(data).await.unwrap();
        });
        let mut output = Vec::new();
        download_file_data(
            "127.0.0.1",
            &download_info(port, data.len() as u64),
            &mut output,
        )
        .await
        .unwrap();
        assert_eq!(output, data);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn download_rejects_truncated_or_oversized_content() {
        for (data, size) in [(b"short".as_slice(), 6), (b"too-long".as_slice(), 4)] {
            let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut key = [0u8; 8];
                socket.read_exact(&mut key).await.unwrap();
                socket.write_all(data).await.unwrap();
            });
            let mut output = Vec::new();
            assert!(
                download_file_data("127.0.0.1", &download_info(port, size), &mut output)
                    .await
                    .is_err()
            );
            assert!(output.len() as u64 <= size);
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn download_with_seek_position_reads_remaining_tail_and_reports_progress() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let tail = b"world!";
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut key = [0u8; 8];
            socket.read_exact(&mut key).await.unwrap();
            assert_eq!(&key, b"test-key");
            socket.write_all(tail).await.unwrap();
        });

        let progress = Arc::new(Mutex::new(Vec::new()));
        let progress_cb = Arc::clone(&progress);
        let opts = FileTransferOptions {
            on_progress: Some(Arc::new(move |p| {
                progress_cb.lock().unwrap().push(p);
            })),
            ..Default::default()
        };
        let mut info = download_info(port, 11);
        info.seek_position = 5;
        let mut output = Vec::new();
        download_file_data_with_options("127.0.0.1", &info, &mut output, &opts)
            .await
            .unwrap();
        assert_eq!(output, tail);
        {
            let recorded = progress.lock().unwrap();
            assert_eq!(
                recorded.last().copied(),
                Some(FileTransferProgress {
                    transferred_bytes: 6,
                    total_bytes: 6,
                })
            );
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn upload_sends_key_and_the_complete_unencrypted_payload() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut data = [0u8; 22];
            socket.read_exact(&mut data).await.unwrap();
            data.to_vec()
        });
        let info = upload_info(port, 14, 0);
        upload_file_data("127.0.0.1", &info, b"unaligned-file".as_slice())
            .await
            .unwrap();
        assert_eq!(server.await.unwrap(), b"test-keyunaligned-file");
    }

    #[tokio::test]
    async fn upload_enforces_exact_declared_size_and_supports_custom_connector_and_resume() {
        // Custom connector using in-memory duplex stream (no real socket needed).
        let (client_end, mut server_end) = tokio::io::duplex(4096);
        let connector_calls = Arc::new(Mutex::new(Vec::new()));
        let calls_ref = Arc::clone(&connector_calls);
        let stream_slot = Arc::new(Mutex::new(Some(client_end)));
        let connector: TransferConnector = Arc::new(move |host, port| {
            calls_ref.lock().unwrap().push((host, port));
            let s = stream_slot.lock().unwrap().take().unwrap();
            Box::pin(async move { Ok(Box::new(s) as BoxedTransferStream) })
        });
        let progress = Arc::new(Mutex::new(Vec::new()));
        let progress_ref = Arc::clone(&progress);
        let opts = FileTransferOptions {
            connector: Some(connector),
            on_progress: Some(Arc::new(move |p| {
                progress_ref.lock().unwrap().push(p);
            })),
            ..Default::default()
        };

        let server = tokio::spawn(async move {
            let mut buf = [0u8; 13]; // "test-key" (8) + "56789" (5)
            server_end.read_exact(&mut buf).await.unwrap();
            // Server closes connection after receiving declared bytes.
            drop(server_end);
            buf.to_vec()
        });

        let info = upload_info(30033, 10, 5);
        upload_file_data_with_options("proxy.local", &info, b"56789".as_slice(), &opts)
            .await
            .unwrap();
        assert_eq!(server.await.unwrap(), b"test-key56789");
        assert_eq!(
            *connector_calls.lock().unwrap(),
            vec![("proxy.local".to_string(), 30033)]
        );
        assert_eq!(
            progress.lock().unwrap().last().copied(),
            Some(FileTransferProgress {
                transferred_bytes: 5,
                total_bytes: 5,
            })
        );

        // Short stream and oversized stream are both rejected.
        for (payload, expected_size) in [(b"123".as_slice(), 5u64), (b"123456".as_slice(), 5u64)] {
            let (client_end, mut server_end) = tokio::io::duplex(4096);
            let slot = Arc::new(Mutex::new(Some(client_end)));
            let opts = FileTransferOptions {
                connector: Some(Arc::new(move |_, _| {
                    let s = slot.lock().unwrap().take().unwrap();
                    Box::pin(async move { Ok(Box::new(s) as BoxedTransferStream) })
                })),
                ..Default::default()
            };
            let drain = tokio::spawn(async move {
                let mut sink = Vec::new();
                let _ = server_end.read_to_end(&mut sink).await;
            });
            let err = upload_file_data_with_options(
                "127.0.0.1",
                &upload_info(30033, expected_size, 0),
                payload,
                &opts,
            )
            .await
            .expect_err("mismatched upload size must fail");
            assert!(matches!(err, crate::Error::FileTransfer(_)));
            let _ = drain.await;
        }
    }

    #[tokio::test]
    async fn transfer_respects_idle_timeout_and_abort_signal() {
        // 1. Pre-aborted signal fails before connecting.
        let sig = AbortSignal::new();
        sig.abort();
        let opts = FileTransferOptions {
            signal: Some(sig),
            ..Default::default()
        };
        let err = dial_file_transfer_with_options("127.0.0.1", 30033, &opts)
            .await
            .err()
            .expect("aborted dial must fail");
        assert!(matches!(err, crate::Error::FileTransfer(ref m) if m.contains("aborted")));

        // 2. Idle timeout triggers when server stalls mid-download.
        let (client_end, mut server_end) = tokio::io::duplex(4096);
        let slot = Arc::new(Mutex::new(Some(client_end)));
        let opts = FileTransferOptions {
            idle_timeout_ms: Some(40),
            connector: Some(Arc::new(move |_, _| {
                let s = slot.lock().unwrap().take().unwrap();
                Box::pin(async move { Ok(Box::new(s) as BoxedTransferStream) })
            })),
            ..Default::default()
        };
        let server = tokio::spawn(async move {
            let mut key = [0u8; 8];
            let _ = server_end.read_exact(&mut key).await;
            // Hold open without sending body.
            tokio::time::sleep(Duration::from_millis(300)).await;
        });
        let mut out = Vec::new();
        let err = download_file_data_with_options(
            "127.0.0.1",
            &download_info(30033, 10),
            &mut out,
            &opts,
        )
        .await
        .expect_err("stalled download must time out");
        assert!(matches!(err, crate::Error::FileTransfer(ref m) if m.contains("timeout")));
        server.abort();
    }

    #[test]
    fn delete_file_encodes_one_name_row_per_path_and_hashes_password() {
        let single = build_ft_delete_file(0, &["/a".to_string()]).expect("single path");
        assert_eq!(single, "ftdeletefile cid=0 cpw= name=\\/a");

        let multiple = build_ft_delete_file(
            3,
            &["a".to_string(), "/b c".to_string(), "/d|e".to_string()],
        )
        .expect("multiple paths");
        assert_eq!(
            multiple,
            "ftdeletefile cid=3 cpw= name=\\/a|name=\\/b\\sc|name=\\/d\\pe"
        );

        let with_pw = build_ft_delete_file_with_password(3, &["/a".to_string()], "secret").unwrap();
        let expected_hash = crate::helpers::hash_password("secret");
        assert_eq!(
            crate::command::parse_command(&with_pw)
                .unwrap()
                .params
                .get("cpw")
                .map(String::as_str),
            Some(expected_hash.as_str())
        );
        assert!(build_ft_delete_file(0, &[]).is_none());
    }

    #[test]
    fn negotiation_commands_encode_proto_overwrite_resume_and_seekpos() {
        let upload = build_ft_init_upload(0, "/avatar_test", "", 3, 1, true);
        assert!(upload.starts_with("ftinitupload "));
        assert!(upload.contains("proto=0"));
        assert!(upload.contains("overwrite=1"));
        assert!(upload.contains("resume=0"));

        let resumed =
            build_ft_init_upload_with_options(2, "doc.txt", "secret", 100, 7, false, true);
        let parsed_up = crate::command::parse_command(&resumed).unwrap();
        assert_eq!(
            parsed_up.params.get("resume").map(String::as_str),
            Some("1")
        );
        assert_eq!(
            parsed_up.params.get("overwrite").map(String::as_str),
            Some("0")
        );
        assert_eq!(
            parsed_up.params.get("name").map(String::as_str),
            Some("/doc.txt")
        );
        assert_eq!(
            parsed_up.params.get("cpw").map(String::as_str),
            Some("5en6G6MezRroT3XKqkdPOmY/BfQ=")
        );

        let download = build_ft_init_download_with_options(2, "doc.txt", "secret", 4, 4096);
        let parsed_dn = crate::command::parse_command(&download).unwrap();
        assert_eq!(
            parsed_dn.params.get("seekpos").map(String::as_str),
            Some("4096")
        );
        assert_eq!(
            parsed_dn.params.get("cpw").map(String::as_str),
            Some("5en6G6MezRroT3XKqkdPOmY/BfQ=")
        );
        assert_eq!(parsed_dn.params.get("proto").map(String::as_str), Some("0"));
    }

    #[test]
    fn transfer_host_normalization_filters_wildcards_and_unbrackets_ipv6() {
        assert_eq!(normalize_transfer_host(None), None);
        assert_eq!(normalize_transfer_host(Some("")), None);
        assert_eq!(normalize_transfer_host(Some("   ")), None);
        assert_eq!(normalize_transfer_host(Some("0.0.0.0")), None);
        assert_eq!(normalize_transfer_host(Some("::")), None);
        assert_eq!(normalize_transfer_host(Some("[::]")), None);
        assert_eq!(
            normalize_transfer_host(Some("[2001:db8::1]")),
            Some("2001:db8::1".to_string())
        );
        assert_eq!(
            normalize_transfer_host(Some(" 10.0.0.5 ")),
            Some("10.0.0.5".to_string())
        );
    }

    #[tokio::test]
    async fn transfer_ports_are_validated_without_wrapping() {
        for port in [-1, 0, 65536] {
            let info = FileDownloadInfo {
                port,
                ..download_info(1, 1)
            };
            assert!(
                download_file_data("127.0.0.1", &info, &mut Vec::new())
                    .await
                    .is_err()
            );
        }
    }
}
