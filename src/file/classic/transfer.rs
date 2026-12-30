//! Classic TeamSpeak TCP file transfer data plane — mirrors `teamspeak-js/src/file/classic/transfer.ts`.
//!
//! TeamSpeak classic file transfer sends the transfer key and file bytes in plaintext;
//! there is no transport encryption. Callers should route sensitive transfers over a
//! trusted network or a custom [`TransferConnector`] (encrypted tunnel/proxy).

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::client::hooks::{TraceHook, call_hook};
use crate::core::errors::FileTransferError;
use crate::core::types::{AbortSignal, FileDownloadInfo, FileUploadInfo};
use crate::file::classic::commands::FileClient;

/// Default idle timeout for file transfer socket reads/writes (30 seconds).
pub(crate) const DEFAULT_TRANSFER_IDLE_TIMEOUT_MS: u64 = 30_000;

/// Default dial timeout when opening a file transfer TCP socket and writing `ftkey` (10 seconds).
pub(crate) const DEFAULT_TRANSFER_DIAL_TIMEOUT_MS: u64 = 10_000;

/// Default maximum in-memory download size (256 MiB), matching `teamspeak-js`.
pub(crate) const DEFAULT_MAX_MEMORY_DOWNLOAD_BYTES: usize = 256 * 1024 * 1024;

/// Chunk size used for TCP file streaming (64 KiB, matching `teamspeak-js`).
const TRANSFER_CHUNK_SIZE: usize = 64 * 1024;

/// Minimum bytes moved between `FileTransferTrace::progress` hook calls (64 KiB, matching JS).
const PROGRESS_STEP_BYTES: u64 = 64 * 1024;

/// Where a classic file transfer failed (mirrors JS `FileTransferStage`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum FileTransferStage {
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "dial")
    )]
    Dial,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "transfer")
    )]
    Transfer,
}

impl FileTransferStage {
    pub const ALL: &'static [Self] = &[Self::Dial, Self::Transfer];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Dial => "dial",
            Self::Transfer => "transfer",
        }
    }
}

impl fmt::Display for FileTransferStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Payload for [`FileTransferTrace::dial_start`].
#[derive(Debug, Clone)]
pub struct FileTransferDialStartInfo {
    pub addr: String,
}

/// Payload for [`FileTransferTrace::dial_done`].
#[derive(Debug, Clone)]
pub struct FileTransferDialDoneInfo {
    pub addr: String,
    pub local_addr: String,
    pub duration_ms: f64,
}

/// Payload for [`FileTransferTrace::progress`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileTransferProgressInfo {
    pub bytes: u64,
    pub total: u64,
}

/// Payload for [`FileTransferTrace::done`].
#[derive(Debug, Clone, Copy)]
pub struct FileTransferDoneInfo {
    pub bytes: u64,
    pub duration_ms: f64,
}

/// Payload for [`FileTransferTrace::failed`].
#[derive(Debug, Clone)]
pub struct FileTransferFailedInfo {
    pub error: crate::Error,
    pub bytes: u64,
    pub duration_ms: f64,
    pub stage: FileTransferStage,
}

/// Lifecycle observation hooks for classic file transfers (mirrors JS `FileTransferTrace`).
///
/// Hooks never receive the transfer key, run synchronously with panic isolation, and
/// `progress` is throttled at 64 KiB with a guaranteed final call (including 0-byte transfers).
#[derive(Clone, Default)]
pub struct FileTransferTrace {
    pub dial_start: Option<TraceHook<FileTransferDialStartInfo>>,
    pub dial_done: Option<TraceHook<FileTransferDialDoneInfo>>,
    pub progress: Option<TraceHook<FileTransferProgressInfo>>,
    pub done: Option<TraceHook<FileTransferDoneInfo>>,
    pub failed: Option<TraceHook<FileTransferFailedInfo>>,
}

impl fmt::Debug for FileTransferTrace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileTransferTrace")
            .field("dial_start", &self.dial_start.is_some())
            .field("dial_done", &self.dial_done.is_some())
            .field("progress", &self.progress.is_some())
            .field("done", &self.done.is_some())
            .field("failed", &self.failed.is_some())
            .finish()
    }
}

/// Bidirectional byte stream accepted by the file transfer engine (TCP sockets, tunnels, or mock streams).
pub trait TransferStream: AsyncRead + AsyncWrite + Unpin + Send {}

impl<T: AsyncRead + AsyncWrite + Unpin + Send> TransferStream for T {}

/// Boxed bidirectional stream returned by a custom [`TransferConnector`].
pub type BoxedTransferStream = Box<dyn TransferStream>;

/// Future returned by a custom [`TransferConnector`].
pub type TransferConnectorFuture =
    Pin<Box<dyn Future<Output = Result<BoxedTransferStream, crate::Error>> + Send>>;

/// Custom TCP stream connector hook `(host, port, signal) -> stream` for proxies, tunnels, or testing.
///
/// Mirrors `teamspeak-js` `FileTransferDialer`.
pub type TransferConnector =
    Arc<dyn Fn(String, u16, Option<&AbortSignal>) -> TransferConnectorFuture + Send + Sync>;

/// Options governing a TCP file transfer's data phase (mirrors JS `FileTransferOptions`).
#[derive(Clone, Default)]
pub struct FileTransferOptions {
    /// Idle timeout in milliseconds for I/O including key write (`0` disables idle timeout;
    /// dialing and key write still enforce the 10-second dial limit).
    /// Defaults to [`DEFAULT_TRANSFER_IDLE_TIMEOUT_MS`] (`30_000` ms) when `None`.
    pub idle_timeout_ms: Option<u64>,
    /// Optional cancellation signal that aborts dialing or in-progress streaming.
    pub signal: Option<AbortSignal>,
    /// Optional lifecycle trace hooks (mirrors JS `FileTransferTrace`).
    pub trace: Option<FileTransferTrace>,
    /// Optional custom stream connector hook replacing direct `TcpStream::connect`.
    pub connector: Option<TransferConnector>,
}

impl fmt::Debug for FileTransferOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileTransferOptions")
            .field("idle_timeout_ms", &self.idle_timeout_ms)
            .field("signal", &self.signal.as_ref().map(|_| "<AbortSignal>"))
            .field("trace", &self.trace)
            .field("connector", &self.connector.as_ref().map(|_| "<connector>"))
            .finish()
    }
}

/// Normalize a channel file path so it always starts with `/`.
pub(crate) fn as_ts_path(path: &str) -> String {
    if path.starts_with('/') {
        path.to_string()
    } else {
        format!("/{path}")
    }
}

/// Resolve the file transfer host strictly from `options.host ?? client.remote_host()`.
///
/// Mirrors `teamspeak-js/src/file/classic/high-level.ts` `resolveHost`: never reads
/// server-advertised `ip` from transfer notifications.
pub(crate) fn resolve_transfer_host<C: FileClient + ?Sized>(
    client: &C,
    explicit_host: Option<&str>,
) -> Result<String, crate::Error> {
    let resolved = match explicit_host {
        Some(host) => host.to_string(),
        None => client.remote_host().unwrap_or_default(),
    };
    if resolved.is_empty() {
        return Err(crate::Error::FileTransfer(FileTransferError::new(
            "the file transfer port is on a host this connection does not name: pass it as options.host",
        )));
    }
    Ok(resolved)
}

/// Compute remaining byte count (`size - seek_position`), rejecting an offset past `size`.
pub(crate) fn bytes_to_move(size: u64, seek_position: u64) -> Result<u64, crate::Error> {
    size.checked_sub(seek_position).ok_or_else(|| {
        crate::Error::FileTransfer(FileTransferError::new(format!(
            "the transfer starts at {seek_position}, outside a file of {size} bytes"
        )))
    })
}

/// Internal transfer failure classification so high-level callers know whether
/// `ftstop` cleanup is safe (strictly during `Dial` stage before TCP connect, and never on abort
/// or pre-dial validation failures, preventing TeamSpeak 6 crashes on expired/already-connected `ftstop`).
pub(crate) enum TransferFailure {
    PreValidation(crate::Error),
    BeforeConnect(crate::Error),
    DuringTransfer(crate::Error),
}

impl TransferFailure {
    pub(crate) fn into_error(self) -> crate::Error {
        match self {
            Self::PreValidation(err) | Self::BeforeConnect(err) | Self::DuringTransfer(err) => err,
        }
    }

    pub(crate) fn should_stop_on_server(&self, signal: Option<&AbortSignal>) -> bool {
        matches!(self, Self::BeforeConnect(_)) && !signal.is_some_and(AbortSignal::is_aborted)
    }
}

fn abort_error(signal: Option<&AbortSignal>) -> crate::Error {
    crate::Error::FileTransfer(FileTransferError::new(
        signal
            .and_then(AbortSignal::reason)
            .unwrap_or_else(|| "This operation was aborted".to_string()),
    ))
}

pub(crate) fn check_aborted(signal: Option<&AbortSignal>) -> Result<(), crate::Error> {
    if signal.is_some_and(AbortSignal::is_aborted) {
        return Err(abort_error(signal));
    }
    Ok(())
}

fn idle_limit_ms(options: &FileTransferOptions) -> u64 {
    options
        .idle_timeout_ms
        .unwrap_or(DEFAULT_TRANSFER_IDLE_TIMEOUT_MS)
}

fn idle_stalled_error(limit_ms: u64) -> crate::Error {
    crate::Error::FileTransfer(FileTransferError::with_cause(
        format!("file transfer stalled: no data moved for {limit_ms} ms"),
        format!("TimeoutError: no data moved for {limit_ms} ms"),
    ))
}

fn dial_timeout_error() -> crate::Error {
    crate::Error::FileTransfer(FileTransferError::new("file transfer connection timed out"))
}

/// Choose the tighter active timeout between `dial_remaining_ms` and `idle_ms` (0 disables idle).
fn effective_dial_step_timeout(dial_remaining_ms: u64, idle_ms: u64) -> (u64, crate::Error) {
    if idle_ms > 0 && idle_ms < dial_remaining_ms {
        (idle_ms, idle_stalled_error(idle_ms))
    } else {
        (dial_remaining_ms, dial_timeout_error())
    }
}

/// Effective dial/key-write timeout in milliseconds: always bounded by
/// [`DEFAULT_TRANSFER_DIAL_TIMEOUT_MS`] (10s), even when `idle_timeout_ms == Some(0)`.
#[cfg(test)]
fn effective_dial_timeout_ms(idle_timeout_ms: Option<u64>) -> u64 {
    match idle_timeout_ms {
        None | Some(0) => DEFAULT_TRANSFER_DIAL_TIMEOUT_MS,
        Some(ms) => ms.min(DEFAULT_TRANSFER_DIAL_TIMEOUT_MS),
    }
}

fn strip_ipv6_brackets(host: &str) -> &str {
    host.strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host)
}

fn format_transfer_addr(host: &str, port: u16) -> String {
    let bare = strip_ipv6_brackets(host);
    if bare.contains(':') {
        format!("[{bare}]:{port}")
    } else {
        format!("{bare}:{port}")
    }
}

async fn run_with_timeout_and_abort<T, F>(
    fut: F,
    timeout_ms: u64,
    signal: Option<&AbortSignal>,
    on_timeout: impl FnOnce() -> crate::Error,
) -> Result<T, crate::Error>
where
    F: Future<Output = Result<T, crate::Error>>,
{
    if signal.is_some_and(AbortSignal::is_aborted) {
        return Err(abort_error(signal));
    }
    match (timeout_ms, signal) {
        (0, None) => fut.await,
        (0, Some(sig)) => {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => Err(abort_error(Some(sig))),
                res = fut => res,
            }
        }
        (ms, None) => tokio::time::timeout(Duration::from_millis(ms), fut)
            .await
            .map_err(|_| on_timeout())?,
        (ms, Some(sig)) => {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => Err(abort_error(Some(sig))),
                res = tokio::time::timeout(Duration::from_millis(ms), fut) => {
                    res.map_err(|_| on_timeout())?
                }
            }
        }
    }
}

async fn open_raw_stream(
    host: &str,
    port: u16,
    options: &FileTransferOptions,
    timeout_ms: u64,
    timeout_err: crate::Error,
) -> Result<(BoxedTransferStream, String), crate::Error> {
    check_aborted(options.signal.as_ref())?;
    let dial_signal = AbortSignal::new();
    let fut = async {
        if let Some(ref connector) = options.connector {
            let stream = connector(host.to_string(), port, Some(&dial_signal))
                .await
                .map_err(|err| match err {
                    crate::Error::FileTransfer(_) => err,
                    other => crate::Error::FileTransfer(FileTransferError::with_cause(
                        format!("file transfer connection failed: {other}"),
                        other.to_string(),
                    )),
                })?;
            Ok((stream, String::new()))
        } else {
            let bare = strip_ipv6_brackets(host);
            let stream = tokio::net::TcpStream::connect((bare, port))
                .await
                .map_err(|e| {
                    crate::Error::FileTransfer(FileTransferError::with_cause(
                        format!("file transfer connection failed: {e}"),
                        e.to_string(),
                    ))
                })?;
            let local_addr = stream
                .local_addr()
                .map(|sa| format_transfer_addr(&sa.ip().to_string(), sa.port()))
                .unwrap_or_default();
            Ok((Box::new(stream) as BoxedTransferStream, local_addr))
        }
    };

    match options.signal.as_ref() {
        None => tokio::time::timeout(Duration::from_millis(timeout_ms), fut)
            .await
            .map_err(|_| {
                dial_signal.abort_with_reason(timeout_err.to_string());
                timeout_err
            })?,
        Some(sig) => {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => {
                    let err = abort_error(Some(sig));
                    dial_signal.abort_with_reason(err.to_string());
                    Err(err)
                }
                res = tokio::time::timeout(Duration::from_millis(timeout_ms), fut) => {
                    match res {
                        Ok(inner) => inner,
                        Err(_) => {
                            dial_signal.abort_with_reason(timeout_err.to_string());
                            Err(timeout_err)
                        }
                    }
                }
            }
        }
    }
}

async fn open_transfer_traced(
    host: &str,
    port: u16,
    key: &str,
    options: &FileTransferOptions,
    started: Instant,
) -> Result<BoxedTransferStream, TransferFailure> {
    if port == 0 {
        return Err(TransferFailure::BeforeConnect(crate::Error::FileTransfer(
            FileTransferError::new("the file transfer port is 0, not 1 to 65535"),
        )));
    }
    let addr = format_transfer_addr(host, port);
    call_hook(
        options.trace.as_ref().and_then(|t| t.dial_start.as_ref()),
        || FileTransferDialStartInfo { addr: addr.clone() },
    );

    let idle_ms = idle_limit_ms(options);
    let dial_started = Instant::now();
    let (connect_ms, connect_timeout_err) =
        effective_dial_step_timeout(DEFAULT_TRANSFER_DIAL_TIMEOUT_MS, idle_ms);

    let (mut stream, local_addr) =
        open_raw_stream(host, port, options, connect_ms, connect_timeout_err)
            .await
            .map_err(TransferFailure::BeforeConnect)?;

    let elapsed_ms = dial_started.elapsed().as_millis() as u64;
    if elapsed_ms >= DEFAULT_TRANSFER_DIAL_TIMEOUT_MS {
        return Err(TransferFailure::DuringTransfer(dial_timeout_error()));
    }
    let dial_remaining_ms = DEFAULT_TRANSFER_DIAL_TIMEOUT_MS - elapsed_ms;
    let (key_ms, key_timeout_err) = effective_dial_step_timeout(dial_remaining_ms, idle_ms);
    let key_bytes = key.as_bytes();
    run_with_timeout_and_abort(
        async {
            stream.write_all(key_bytes).await.map_err(|e| {
                crate::Error::FileTransfer(FileTransferError::with_cause(
                    format!("failed to send transfer key: {e}"),
                    e.to_string(),
                ))
            })?;
            stream.flush().await.map_err(|e| {
                crate::Error::FileTransfer(FileTransferError::with_cause(
                    format!("failed to send transfer key: {e}"),
                    e.to_string(),
                ))
            })
        },
        key_ms,
        options.signal.as_ref(),
        move || key_timeout_err,
    )
    .await
    .map_err(TransferFailure::DuringTransfer)?;

    call_hook(
        options.trace.as_ref().and_then(|t| t.dial_done.as_ref()),
        || FileTransferDialDoneInfo {
            addr,
            local_addr,
            duration_ms: started.elapsed().as_secs_f64() * 1000.0,
        },
    );

    Ok(stream)
}

/// Open a connection to the file transfer port and send the transfer key,
/// firing `dial_start` and either `dial_done` or `failed` trace hooks.
///
/// Mirrors `teamspeak-js/src/file/classic/transfer.ts` `dialFileTransfer`.
pub async fn dial_file_transfer(
    host: &str,
    port: u16,
    key: &str,
    options: &FileTransferOptions,
) -> Result<BoxedTransferStream, crate::Error> {
    let options = options.clone();
    let started = Instant::now();
    open_transfer_traced(host, port, key, &options, started)
        .await
        .map_err(|failure| {
            let stage = match &failure {
                TransferFailure::PreValidation(_) | TransferFailure::BeforeConnect(_) => {
                    FileTransferStage::Dial
                }
                TransferFailure::DuringTransfer(_) => FileTransferStage::Transfer,
            };
            let err = failure.into_error();
            let err_c = err.clone();
            call_hook(
                options.trace.as_ref().and_then(|t| t.failed.as_ref()),
                || FileTransferFailedInfo {
                    error: err_c,
                    bytes: 0,
                    duration_ms: started.elapsed().as_secs_f64() * 1000.0,
                    stage,
                },
            );
            err
        })
}

pub(crate) async fn upload_file_data_internal<R: AsyncRead + Unpin>(
    host: &str,
    info: &FileUploadInfo,
    data: R,
    options: &FileTransferOptions,
) -> Result<(), TransferFailure> {
    upload_file_data_internal_with_skip(host, info, data, 0, options).await
}

/// Internal upload helper that optionally skips `skip_leading_bytes` from `data` AFTER dialing
/// and sending `ftkey`, under `idle_timeout_ms` and `signal` (matching JS `skipByteSource` inside
/// `runUploadFileData`, so seek failures stay in the Transfer stage and never trigger `ftstop`).
pub(crate) async fn upload_file_data_internal_with_skip<R: AsyncRead + Unpin>(
    host: &str,
    info: &FileUploadInfo,
    mut data: R,
    skip_leading_bytes: u64,
    options: &FileTransferOptions,
) -> Result<(), TransferFailure> {
    let expected =
        bytes_to_move(info.size, info.seek_position).map_err(TransferFailure::PreValidation)?;
    let options = options.clone();
    let started = Instant::now();

    let mut stream =
        match open_transfer_traced(host, info.port, &info.file_transfer_key, &options, started)
            .await
        {
            Ok(s) => s,
            Err(failure) => {
                let stage = match &failure {
                    TransferFailure::PreValidation(_) | TransferFailure::BeforeConnect(_) => {
                        FileTransferStage::Dial
                    }
                    TransferFailure::DuringTransfer(_) => FileTransferStage::Transfer,
                };
                let err_c = match &failure {
                    TransferFailure::PreValidation(e)
                    | TransferFailure::BeforeConnect(e)
                    | TransferFailure::DuringTransfer(e) => e.clone(),
                };
                call_hook(
                    options.trace.as_ref().and_then(|t| t.failed.as_ref()),
                    || FileTransferFailedInfo {
                        error: err_c,
                        bytes: 0,
                        duration_ms: started.elapsed().as_secs_f64() * 1000.0,
                        stage,
                    },
                );
                return Err(failure);
            }
        };

    let io_timeout_ms = idle_limit_ms(&options);

    let mut buffer = vec![0u8; TRANSFER_CHUNK_SIZE];
    let mut transferred: u64 = 0;
    let mut last_trace_progress: u64 = 0;

    let transfer_res: Result<(), crate::Error> = async {
        // Discard already-uploaded prefix bytes AFTER dialing so idle timeout and abort signal
        // govern slow seeks and failures stay in the Transfer stage.
        let mut to_skip = skip_leading_bytes;
        while to_skip > 0 {
            check_aborted(options.signal.as_ref())?;
            let chunk_limit = to_skip.min(buffer.len() as u64) as usize;
            let read_len = run_with_timeout_and_abort(
                async {
                    data.read(&mut buffer[..chunk_limit])
                        .await
                        .map_err(Into::into)
                },
                io_timeout_ms,
                options.signal.as_ref(),
                || idle_stalled_error(io_timeout_ms),
            )
            .await?;
            if read_len == 0 {
                return Err(crate::Error::FileTransfer(FileTransferError::new(format!(
                    "file transfer ended after 0 of the declared {expected} bytes"
                ))));
            }
            to_skip -= read_len as u64;
        }

        loop {
            check_aborted(options.signal.as_ref())?;
            let read_len = run_with_timeout_and_abort(
                async { data.read(&mut buffer).await.map_err(Into::into) },
                io_timeout_ms,
                options.signal.as_ref(),
                || idle_stalled_error(io_timeout_ms),
            )
            .await?;
            if read_len == 0 {
                break;
            }
            let room = expected.saturating_sub(transferred);
            if (read_len as u64) > room {
                if room > 0 {
                    let prefix = &buffer[..(room as usize)];
                    run_with_timeout_and_abort(
                        async {
                            stream.write_all(prefix).await.map_err(|e| {
                                crate::Error::FileTransfer(FileTransferError::with_cause(
                                    format!("file transfer connection failed: {e}"),
                                    e.to_string(),
                                ))
                            })
                        },
                        io_timeout_ms,
                        options.signal.as_ref(),
                        || idle_stalled_error(io_timeout_ms),
                    )
                    .await?;
                    transferred = expected;
                }
                return Err(crate::Error::FileTransfer(FileTransferError::new(format!(
                    "file transfer sent more than the declared {expected} bytes"
                ))));
            }
            let chunk = &buffer[..read_len];
            run_with_timeout_and_abort(
                async {
                    stream.write_all(chunk).await.map_err(|e| {
                        crate::Error::FileTransfer(FileTransferError::with_cause(
                            format!("file transfer connection failed: {e}"),
                            e.to_string(),
                        ))
                    })
                },
                io_timeout_ms,
                options.signal.as_ref(),
                || idle_stalled_error(io_timeout_ms),
            )
            .await?;
            transferred += read_len as u64;
            if transferred.saturating_sub(last_trace_progress) >= PROGRESS_STEP_BYTES {
                last_trace_progress = transferred;
                call_hook(
                    options.trace.as_ref().and_then(|t| t.progress.as_ref()),
                    || FileTransferProgressInfo {
                        bytes: transferred,
                        total: expected,
                    },
                );
            }
        }

        if transferred != expected {
            return Err(crate::Error::FileTransfer(FileTransferError::new(format!(
                "file transfer ended after {transferred} of the declared {expected} bytes"
            ))));
        }

        // Flush without shutting down the write half: the server decides when an upload
        // ends and closes the connection on its own (a client TCP FIN can yield a 0-byte file).
        run_with_timeout_and_abort(
            async {
                stream.flush().await.map_err(|e| {
                    crate::Error::FileTransfer(FileTransferError::with_cause(
                        format!("file transfer connection failed: {e}"),
                        e.to_string(),
                    ))
                })
            },
            io_timeout_ms,
            options.signal.as_ref(),
            || idle_stalled_error(io_timeout_ms),
        )
        .await?;

        let mut sink = [0u8; 1];
        loop {
            let len = run_with_timeout_and_abort(
                async {
                    stream.read(&mut sink).await.map_err(|e| {
                        crate::Error::FileTransfer(FileTransferError::with_cause(
                            format!("file transfer connection failed: {e}"),
                            e.to_string(),
                        ))
                    })
                },
                io_timeout_ms,
                options.signal.as_ref(),
                || idle_stalled_error(io_timeout_ms),
            )
            .await?;
            if len == 0 {
                break;
            }
        }
        Ok(())
    }
    .await;

    drop(stream);

    match transfer_res {
        Ok(()) => {
            call_hook(
                options.trace.as_ref().and_then(|t| t.progress.as_ref()),
                || FileTransferProgressInfo {
                    bytes: transferred,
                    total: expected,
                },
            );
            call_hook(options.trace.as_ref().and_then(|t| t.done.as_ref()), || {
                FileTransferDoneInfo {
                    bytes: transferred,
                    duration_ms: started.elapsed().as_secs_f64() * 1000.0,
                }
            });
            Ok(())
        }
        Err(err) => {
            let err_c = err.clone();
            call_hook(
                options.trace.as_ref().and_then(|t| t.failed.as_ref()),
                || FileTransferFailedInfo {
                    error: err_c,
                    bytes: transferred,
                    duration_ms: started.elapsed().as_secs_f64() * 1000.0,
                    stage: FileTransferStage::Transfer,
                },
            );
            Err(TransferFailure::DuringTransfer(err))
        }
    }
}

pub(crate) async fn download_file_data_internal<W: AsyncWrite + Unpin>(
    host: &str,
    info: &FileDownloadInfo,
    mut dest: W,
    options: &FileTransferOptions,
) -> Result<(), TransferFailure> {
    let expected =
        bytes_to_move(info.size, info.seek_position).map_err(TransferFailure::PreValidation)?;
    let options = options.clone();
    let started = Instant::now();

    let mut stream =
        match open_transfer_traced(host, info.port, &info.file_transfer_key, &options, started)
            .await
        {
            Ok(s) => s,
            Err(failure) => {
                let stage = match &failure {
                    TransferFailure::PreValidation(_) | TransferFailure::BeforeConnect(_) => {
                        FileTransferStage::Dial
                    }
                    TransferFailure::DuringTransfer(_) => FileTransferStage::Transfer,
                };
                let err_c = match &failure {
                    TransferFailure::PreValidation(e)
                    | TransferFailure::BeforeConnect(e)
                    | TransferFailure::DuringTransfer(e) => e.clone(),
                };
                call_hook(
                    options.trace.as_ref().and_then(|t| t.failed.as_ref()),
                    || FileTransferFailedInfo {
                        error: err_c,
                        bytes: 0,
                        duration_ms: started.elapsed().as_secs_f64() * 1000.0,
                        stage,
                    },
                );
                return Err(failure);
            }
        };

    let io_timeout_ms = idle_limit_ms(&options);

    let mut remaining = expected;
    let mut transferred: u64 = 0;
    let mut last_trace_progress: u64 = 0;
    let mut buffer = vec![0u8; TRANSFER_CHUNK_SIZE];

    let transfer_res: Result<(), crate::Error> = async {
        loop {
            // Read at most one byte past the remaining expected length to detect excess data.
            let limit = remaining.saturating_add(1).min(buffer.len() as u64) as usize;
            let read_len = run_with_timeout_and_abort(
                async {
                    stream.read(&mut buffer[..limit]).await.map_err(|e| {
                        crate::Error::FileTransfer(FileTransferError::with_cause(
                            format!("file transfer connection failed: {e}"),
                            e.to_string(),
                        ))
                    })
                },
                io_timeout_ms,
                options.signal.as_ref(),
                || idle_stalled_error(io_timeout_ms),
            )
            .await?;

            if read_len == 0 {
                if remaining != 0 {
                    return Err(crate::Error::FileTransfer(FileTransferError::new(format!(
                        "file transfer ended after {transferred} of the announced {expected} bytes"
                    ))));
                }
                break;
            }
            if (read_len as u64) > remaining {
                if remaining > 0 {
                    let partial = &buffer[..(remaining as usize)];
                    run_with_timeout_and_abort(
                        async { dest.write_all(partial).await.map_err(Into::into) },
                        io_timeout_ms,
                        options.signal.as_ref(),
                        || idle_stalled_error(io_timeout_ms),
                    )
                    .await?;
                    transferred = expected;
                    remaining = 0;
                }
                return Err(crate::Error::FileTransfer(FileTransferError::new(format!(
                    "file transfer sent more than the announced {expected} bytes"
                ))));
            }
            let chunk = &buffer[..read_len];
            run_with_timeout_and_abort(
                async { dest.write_all(chunk).await.map_err(Into::into) },
                io_timeout_ms,
                options.signal.as_ref(),
                || idle_stalled_error(io_timeout_ms),
            )
            .await?;
            remaining -= read_len as u64;
            transferred += read_len as u64;
            if transferred.saturating_sub(last_trace_progress) >= PROGRESS_STEP_BYTES {
                last_trace_progress = transferred;
                call_hook(
                    options.trace.as_ref().and_then(|t| t.progress.as_ref()),
                    || FileTransferProgressInfo {
                        bytes: transferred,
                        total: expected,
                    },
                );
            }
        }

        // Flush without shutting down `dest`: the caller owns the sink and may reuse it
        // across multiple sequential downloads.
        run_with_timeout_and_abort(
            async { dest.flush().await.map_err(Into::into) },
            io_timeout_ms,
            options.signal.as_ref(),
            || idle_stalled_error(io_timeout_ms),
        )
        .await
    }
    .await;

    drop(stream);

    match transfer_res {
        Ok(()) => {
            call_hook(
                options.trace.as_ref().and_then(|t| t.progress.as_ref()),
                || FileTransferProgressInfo {
                    bytes: transferred,
                    total: expected,
                },
            );
            call_hook(options.trace.as_ref().and_then(|t| t.done.as_ref()), || {
                FileTransferDoneInfo {
                    bytes: transferred,
                    duration_ms: started.elapsed().as_secs_f64() * 1000.0,
                }
            });
            Ok(())
        }
        Err(err) => {
            let err_c = err.clone();
            call_hook(
                options.trace.as_ref().and_then(|t| t.failed.as_ref()),
                || FileTransferFailedInfo {
                    error: err_c,
                    bytes: transferred,
                    duration_ms: started.elapsed().as_secs_f64() * 1000.0,
                    stage: FileTransferStage::Transfer,
                },
            );
            Err(TransferFailure::DuringTransfer(err))
        }
    }
}

/// Upload `data` over a negotiated classic file transfer (mirrors JS `uploadFileData`).
///
/// Accepts any [`AsyncRead`] source, including [`crate::core::ByteSource`], byte slices,
/// and async readers. `data` must supply the exact `info.size - info.seek_position` bytes.
pub async fn upload_file_data<R: AsyncRead + Unpin>(
    host: &str,
    info: &FileUploadInfo,
    data: R,
    options: &FileTransferOptions,
) -> Result<(), crate::Error> {
    upload_file_data_internal(host, info, data, options)
        .await
        .map_err(TransferFailure::into_error)
}

/// Download a negotiated classic file transfer into `dest` (mirrors JS `downloadFileData`).
///
/// Accepts any [`AsyncWrite`] destination, including `&mut ByteSink` and `&mut Vec<u8>`.
/// Flushes `dest` without shutting it down so the caller may pass the same sink to
/// multiple sequential downloads.
pub async fn download_file_data<W: AsyncWrite + Unpin>(
    host: &str,
    info: &FileDownloadInfo,
    dest: W,
    options: &FileTransferOptions,
) -> Result<(), crate::Error> {
    download_file_data_internal(host, info, dest, options)
        .await
        .map_err(TransferFailure::into_error)
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};

    use tokio::net::TcpListener;

    use crate::core::bytes::{ByteSink, ByteSource};

    use super::*;

    fn download_info(port: u16, size: u64) -> FileDownloadInfo {
        FileDownloadInfo {
            file_transfer_key: "test-key".into(),
            size,
            seek_position: 0,
            client_file_transfer_id: 1,
            server_file_transfer_id: 2,
            port,
        }
    }

    fn upload_info(port: u16, size: u64, seek_position: u64) -> FileUploadInfo {
        FileUploadInfo {
            file_transfer_key: "test-key".into(),
            size,
            seek_position,
            client_file_transfer_id: 1,
            server_file_transfer_id: 2,
            port,
        }
    }

    struct FailingWriteStream {
        closed: Arc<AtomicBool>,
        err_msg: &'static str,
    }

    impl Drop for FailingWriteStream {
        fn drop(&mut self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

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
            Poll::Ready(Err(io::Error::new(io::ErrorKind::BrokenPipe, self.err_msg)))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct StuckWriteStream {
        closed: Arc<AtomicBool>,
    }

    impl Drop for StuckWriteStream {
        fn drop(&mut self) {
            self.closed.store(true, Ordering::SeqCst);
        }
    }

    impl AsyncRead for StuckWriteStream {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl AsyncWrite for StuckWriteStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct FailingSink(&'static str);

    impl AsyncWrite for FailingSink {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::Error::other(self.0)))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn dial_file_transfer_writes_key_passes_signal_and_fires_trace() {
        let (client_end, mut server_end) = tokio::io::duplex(256);
        let calls = Arc::new(Mutex::new(Vec::<(String, u16, bool)>::new()));
        let calls_ref = Arc::clone(&calls);
        let slot = Arc::new(Mutex::new(Some(client_end)));
        let events = Arc::new(Mutex::new(Vec::<String>::new()));
        let ev_start = Arc::clone(&events);
        let ev_done = Arc::clone(&events);

        let opts = FileTransferOptions {
            connector: Some(Arc::new(move |host, port, signal| {
                calls_ref
                    .lock()
                    .expect("lock")
                    .push((host, port, signal.is_some()));
                let s = slot.lock().expect("lock").take().expect("stream");
                Box::pin(async move { Ok(Box::new(s) as BoxedTransferStream) })
            })),
            trace: Some(FileTransferTrace {
                dial_start: Some(Arc::new(move |info| {
                    ev_start
                        .lock()
                        .expect("lock")
                        .push(format!("dial_start:{}", info.addr));
                })),
                dial_done: Some(Arc::new(move |info| {
                    ev_done
                        .lock()
                        .expect("lock")
                        .push(format!("dial_done:{}:{}", info.addr, info.local_addr));
                })),
                ..Default::default()
            }),
            ..Default::default()
        };

        let mut stream = dial_file_transfer("transfer.example", 30033, "the-key", &opts)
            .await
            .expect("dial");
        let mut got = [0u8; 7];
        server_end.read_exact(&mut got).await.expect("read key");
        assert_eq!(&got, b"the-key");
        drop(stream.flush().await);

        assert_eq!(
            *calls.lock().expect("lock"),
            vec![("transfer.example".to_string(), 30033, true)]
        );
        assert_eq!(
            *events.lock().expect("lock"),
            vec![
                "dial_start:transfer.example:30033",
                "dial_done:transfer.example:30033:",
            ]
        );
    }

    #[tokio::test]
    async fn dial_file_transfer_closes_stream_on_key_write_failure_and_wraps_connector_error() {
        let closed = Arc::new(AtomicBool::new(false));
        let closed_ref = Arc::clone(&closed);
        let stage_seen = Arc::new(Mutex::new(None));
        let stage_ref = Arc::clone(&stage_seen);

        let err = dial_file_transfer(
            "h",
            1,
            "k",
            &FileTransferOptions {
                connector: Some(Arc::new(move |_, _, _| {
                    let s = FailingWriteStream {
                        closed: Arc::clone(&closed_ref),
                        err_msg: "broken pipe",
                    };
                    Box::pin(async move { Ok(Box::new(s) as BoxedTransferStream) })
                })),
                trace: Some(FileTransferTrace {
                    failed: Some(Arc::new(move |info| {
                        *stage_ref.lock().expect("lock") = Some(info.stage);
                    })),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("key write must fail");
        assert!(matches!(
            err,
            crate::Error::FileTransfer(ref e) if e.message.contains("failed to send transfer key")
        ));
        assert!(closed.load(Ordering::SeqCst));
        assert_eq!(
            *stage_seen.lock().expect("lock"),
            Some(FileTransferStage::Transfer)
        );

        // Non-FileTransferError from connector is wrapped as FileTransferError with cause.
        let wrapped = dial_file_transfer(
            "h",
            1,
            "k",
            &FileTransferOptions {
                connector: Some(Arc::new(|_, _, _| {
                    Box::pin(async { Err(crate::Error::Teamspeak("proxy down".into())) })
                })),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("connector failure");
        assert!(matches!(
            wrapped,
            crate::Error::FileTransfer(ref e)
                if e.message.contains("file transfer connection failed")
                && e.cause.as_deref() == Some("proxy down")
        ));
    }

    #[tokio::test]
    async fn dial_file_transfer_rejects_port_zero_before_calling_connector() {
        let called = Arc::new(AtomicBool::new(false));
        let called_ref = Arc::clone(&called);
        let events = Arc::new(Mutex::new(Vec::<String>::new()));
        let ev_start = Arc::clone(&events);
        let ev_fail = Arc::clone(&events);

        let err = dial_file_transfer(
            "h",
            0,
            "k",
            &FileTransferOptions {
                connector: Some(Arc::new(move |_, _, _| {
                    called_ref.store(true, Ordering::SeqCst);
                    Box::pin(async { Err(crate::Error::Teamspeak("unreachable".into())) })
                })),
                trace: Some(FileTransferTrace {
                    dial_start: Some(Arc::new(move |_| {
                        ev_start.lock().expect("lock").push("dial_start".into());
                    })),
                    failed: Some(Arc::new(move |info| {
                        ev_fail
                            .lock()
                            .expect("lock")
                            .push(format!("failed:{}", info.stage));
                    })),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("port 0 must fail");

        assert!(matches!(err, crate::Error::FileTransfer(_)));
        assert!(!called.load(Ordering::SeqCst));
        assert_eq!(*events.lock().expect("lock"), vec!["failed:dial"]);
    }

    #[tokio::test]
    async fn dial_file_transfer_applies_idle_timeout_and_abort_to_stuck_key_write() {
        let closed_idle = Arc::new(AtomicBool::new(false));
        let closed_idle_ref = Arc::clone(&closed_idle);
        let idle_err = dial_file_transfer(
            "h",
            1,
            "k",
            &FileTransferOptions {
                idle_timeout_ms: Some(30),
                connector: Some(Arc::new(move |_, _, _| {
                    let s = StuckWriteStream {
                        closed: Arc::clone(&closed_idle_ref),
                    };
                    Box::pin(async move { Ok(Box::new(s) as BoxedTransferStream) })
                })),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("stuck key write must time out");
        assert!(matches!(
            idle_err,
            crate::Error::FileTransfer(ref e)
                if e.message.contains("stalled")
                && e.cause.as_deref().is_some_and(|c| c.contains("TimeoutError"))
        ));
        assert!(closed_idle.load(Ordering::SeqCst));

        let closed_abort = Arc::new(AtomicBool::new(false));
        let closed_abort_ref = Arc::clone(&closed_abort);
        let sig = AbortSignal::new();
        let trigger = sig.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            trigger.abort_with_reason("enough");
        });
        let abort_err = dial_file_transfer(
            "h",
            1,
            "k",
            &FileTransferOptions {
                idle_timeout_ms: Some(0),
                signal: Some(sig),
                connector: Some(Arc::new(move |_, _, _| {
                    let s = StuckWriteStream {
                        closed: Arc::clone(&closed_abort_ref),
                    };
                    Box::pin(async move { Ok(Box::new(s) as BoxedTransferStream) })
                })),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("aborted key write must fail");
        assert!(matches!(
            abort_err,
            crate::Error::FileTransfer(ref e) if e.message == "enough"
        ));
        assert!(closed_abort.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn dial_file_transfer_aborts_connector_signal_on_caller_abort() {
        let sig = AbortSignal::new();
        let dial_signal_seen = Arc::new(Mutex::new(None::<AbortSignal>));
        let dial_slot = Arc::clone(&dial_signal_seen);
        let trigger = sig.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            trigger.abort_with_reason("stop-dial");
        });

        let err = dial_file_transfer(
            "127.0.0.1",
            30033,
            "k",
            &FileTransferOptions {
                signal: Some(sig),
                connector: Some(Arc::new(move |_, _, dial_sig| {
                    *dial_slot.lock().expect("lock") = dial_sig.cloned();
                    Box::pin(std::future::pending())
                })),
                ..Default::default()
            },
        )
        .await
        .err()
        .expect("aborted dial");
        assert!(matches!(
            err,
            crate::Error::FileTransfer(ref e) if e.message == "stop-dial"
        ));
        let captured = dial_signal_seen
            .lock()
            .expect("lock")
            .clone()
            .expect("connector received dial signal");
        assert!(captured.is_aborted());
    }

    #[tokio::test]
    async fn upload_writes_in_bounds_prefix_before_rejecting_oversized_chunk() {
        let (client_end, mut server_end) = tokio::io::duplex(4096);
        let slot = Arc::new(Mutex::new(Some(client_end)));
        let failed_bytes = Arc::new(Mutex::new(None));
        let failed_bytes_ref = Arc::clone(&failed_bytes);

        let opts = FileTransferOptions {
            connector: Some(Arc::new(move |_, _, _| {
                let s = slot.lock().expect("lock").take().expect("stream");
                Box::pin(async move { Ok(Box::new(s) as BoxedTransferStream) })
            })),
            trace: Some(FileTransferTrace {
                failed: Some(Arc::new(move |info| {
                    *failed_bytes_ref.lock().expect("lock") = Some((info.stage, info.bytes));
                })),
                ..Default::default()
            }),
            ..Default::default()
        };

        let server = tokio::spawn(async move {
            let mut got = Vec::new();
            let _ = server_end.read_to_end(&mut got).await;
            got
        });

        let err = upload_file_data(
            "127.0.0.1",
            &upload_info(30033, 5, 0),
            b"hello-and-more".as_slice(),
            &opts,
        )
        .await
        .expect_err("oversized upload must reject");

        assert!(matches!(
            err,
            crate::Error::FileTransfer(ref e)
                if e.message.contains("more than the declared 5 bytes")
        ));
        assert_eq!(server.await.expect("server"), b"test-keyhello");
        assert_eq!(
            *failed_bytes.lock().expect("lock"),
            Some((FileTransferStage::Transfer, 5))
        );
    }

    #[tokio::test]
    async fn download_writes_in_bounds_prefix_before_rejecting_oversized_chunk() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut key = [0u8; 8];
            socket.read_exact(&mut key).await.expect("read key");
            socket.write_all(b"hello-and-more").await.expect("write");
        });

        let failed_bytes = Arc::new(Mutex::new(None));
        let failed_bytes_ref = Arc::clone(&failed_bytes);
        let opts = FileTransferOptions {
            trace: Some(FileTransferTrace {
                failed: Some(Arc::new(move |info| {
                    *failed_bytes_ref.lock().expect("lock") = Some((info.stage, info.bytes));
                })),
                ..Default::default()
            }),
            ..Default::default()
        };

        let mut output = Vec::new();
        let err = download_file_data("127.0.0.1", &download_info(port, 5), &mut output, &opts)
            .await
            .expect_err("oversized download must reject");

        assert!(matches!(
            err,
            crate::Error::FileTransfer(ref e)
                if e.message.contains("more than the announced 5 bytes")
        ));
        assert_eq!(output, b"hello");
        assert_eq!(
            *failed_bytes.lock().expect("lock"),
            Some((FileTransferStage::Transfer, 5))
        );
        server.await.expect("server");
    }

    #[tokio::test]
    async fn download_rejects_short_response_and_preserves_received_prefix() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut key = [0u8; 8];
            socket.read_exact(&mut key).await.expect("read key");
            socket.write_all(b"hel").await.expect("write");
        });

        let mut output = Vec::new();
        let err = download_file_data(
            "127.0.0.1",
            &download_info(port, 5),
            &mut output,
            &FileTransferOptions::default(),
        )
        .await
        .expect_err("short download must reject");

        assert!(matches!(
            err,
            crate::Error::FileTransfer(ref e)
                if e.message.contains("ended after 3 of the announced 5 bytes")
        ));
        assert_eq!(output, b"hel");
        server.await.expect("server");
    }

    #[tokio::test]
    async fn download_leaves_byte_sink_open_across_sequential_downloads_and_propagates_sink_error()
    {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            for _ in 0..3 {
                let (mut socket, _) = listener.accept().await.expect("accept");
                let mut key = [0u8; 8];
                socket.read_exact(&mut key).await.expect("read key");
                socket.write_all(b"hello").await.expect("write");
            }
        });

        let mut sink = ByteSink::buffer();
        download_file_data(
            "127.0.0.1",
            &download_info(port, 5),
            &mut sink,
            &FileTransferOptions::default(),
        )
        .await
        .expect("first download");
        download_file_data(
            "127.0.0.1",
            &download_info(port, 5),
            &mut sink,
            &FileTransferOptions::default(),
        )
        .await
        .expect("second download");
        assert_eq!(sink.as_bytes(), Some(b"hellohello".as_slice()));

        // Destination sink error propagates without being wrapped as FileTransferError.
        let mut bad_sink = ByteSink::from_writer(FailingSink("disk full"));
        let err = download_file_data(
            "127.0.0.1",
            &download_info(port, 5),
            &mut bad_sink,
            &FileTransferOptions::default(),
        )
        .await
        .expect_err("sink error must propagate");
        assert!(matches!(err, crate::Error::Teamspeak(ref msg) if msg == "disk full"));
        server.await.expect("server");
    }

    #[tokio::test]
    async fn upload_supports_byte_source_and_waits_for_server_close() {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let mut data = [0u8; 13];
            socket.read_exact(&mut data).await.expect("read");
            tokio::time::sleep(Duration::from_millis(80)).await;
            data.to_vec()
        });

        let started = Instant::now();
        upload_file_data(
            "127.0.0.1",
            &upload_info(port, 5, 0),
            ByteSource::from_slice(b"hello"),
            &FileTransferOptions::default(),
        )
        .await
        .expect("upload");
        assert!(started.elapsed() >= Duration::from_millis(60));
        assert_eq!(server.await.expect("server"), b"test-keyhello");
    }

    #[tokio::test]
    async fn upload_and_download_reject_seek_past_size_without_dialing_or_tracing() {
        let dialed = Arc::new(AtomicBool::new(false));
        let traced = Arc::new(AtomicBool::new(false));
        let dialed_ref = Arc::clone(&dialed);
        let traced_ref = Arc::clone(&traced);

        let opts = FileTransferOptions {
            connector: Some(Arc::new(move |_, _, _| {
                dialed_ref.store(true, Ordering::SeqCst);
                Box::pin(async { Err(crate::Error::Teamspeak("unreachable".into())) })
            })),
            trace: Some(FileTransferTrace {
                failed: Some(Arc::new(move |_| {
                    traced_ref.store(true, Ordering::SeqCst);
                })),
                ..Default::default()
            }),
            ..Default::default()
        };

        let up_err = upload_file_data(
            "127.0.0.1",
            &upload_info(30033, 10, 11),
            [].as_slice(),
            &opts,
        )
        .await
        .expect_err("seek > size must reject");
        assert!(matches!(up_err, crate::Error::FileTransfer(_)));

        let mut dn_info = download_info(30033, 10);
        dn_info.seek_position = 11;
        let dn_err = download_file_data("127.0.0.1", &dn_info, &mut Vec::new(), &opts)
            .await
            .expect_err("seek > size must reject");
        assert!(matches!(dn_err, crate::Error::FileTransfer(_)));

        assert!(!dialed.load(Ordering::SeqCst));
        assert!(!traced.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn transfer_trace_coalesces_progress_never_leaks_key_and_handles_zero_bytes() {
        let key = "SECRET-KEY-123";
        let events = Arc::new(Mutex::new(Vec::<String>::new()));
        let make_trace = |log: &Arc<Mutex<Vec<String>>>| FileTransferTrace {
            dial_start: Some({
                let log = Arc::clone(log);
                Arc::new(move |info| {
                    log.lock()
                        .expect("lock")
                        .push(format!("dial_start:{}", info.addr));
                })
            }),
            dial_done: Some({
                let log = Arc::clone(log);
                Arc::new(move |info| {
                    log.lock()
                        .expect("lock")
                        .push(format!("dial_done:{}", info.addr));
                })
            }),
            progress: Some({
                let log = Arc::clone(log);
                Arc::new(move |info| {
                    log.lock()
                        .expect("lock")
                        .push(format!("progress:{}/{}", info.bytes, info.total));
                })
            }),
            done: Some({
                let log = Arc::clone(log);
                Arc::new(move |info| {
                    log.lock()
                        .expect("lock")
                        .push(format!("done:{}", info.bytes));
                })
            }),
            failed: Some({
                let log = Arc::clone(log);
                Arc::new(move |info| {
                    log.lock().expect("lock").push(format!(
                        "failed:{}:{}:{}",
                        info.stage, info.bytes, info.error
                    ));
                })
            }),
        };

        // 1. Zero-byte upload still reports final progress(0/0) and done(0).
        let (client_end, mut server_end) = tokio::io::duplex(256);
        let slot = Arc::new(Mutex::new(Some(client_end)));
        let opts = FileTransferOptions {
            connector: Some(Arc::new(move |_, _, _| {
                let s = slot.lock().expect("lock").take().expect("stream");
                Box::pin(async move { Ok(Box::new(s) as BoxedTransferStream) })
            })),
            trace: Some(make_trace(&events)),
            ..Default::default()
        };
        let mut info = upload_info(30033, 0, 0);
        info.file_transfer_key = key.into();
        let srv = tokio::spawn(async move {
            let mut k = vec![0u8; key.len()];
            server_end.read_exact(&mut k).await.expect("read key");
            drop(server_end);
        });
        upload_file_data("files.example", &info, [].as_slice(), &opts)
            .await
            .expect("zero-byte upload");
        srv.await.expect("server");
        {
            let recorded = events.lock().expect("lock");
            assert_eq!(
                *recorded,
                vec![
                    "dial_start:files.example:30033",
                    "dial_done:files.example:30033",
                    "progress:0/0",
                    "done:0",
                ]
            );
            for line in recorded.iter() {
                assert!(!line.contains(key), "trace leaked key: {line}");
            }
        }

        // 2. Large upload emits 64 KiB-coalesced progress and final count.
        events.lock().expect("lock").clear();
        let size = 200 * 1024usize;
        let payload = vec![1u8; size];
        let (client_end, mut server_end) = tokio::io::duplex(256 * 1024);
        let slot = Arc::new(Mutex::new(Some(client_end)));
        let opts = FileTransferOptions {
            connector: Some(Arc::new(move |_, _, _| {
                let s = slot.lock().expect("lock").take().expect("stream");
                Box::pin(async move { Ok(Box::new(s) as BoxedTransferStream) })
            })),
            trace: Some(make_trace(&events)),
            ..Default::default()
        };
        let mut big_info = upload_info(30033, size as u64, 0);
        big_info.file_transfer_key = key.into();
        let srv = tokio::spawn(async move {
            let mut buf = vec![0u8; key.len() + size];
            server_end.read_exact(&mut buf).await.expect("read payload");
            drop(server_end);
        });
        upload_file_data("files.example", &big_info, payload.as_slice(), &opts)
            .await
            .expect("large upload");
        srv.await.expect("server");
        let recorded = events.lock().expect("lock");
        assert_eq!(
            recorded.first().map(String::as_str),
            Some("dial_start:files.example:30033")
        );
        assert_eq!(recorded.last().map(String::as_str), Some("done:204800"));
        let progress_count = recorded
            .iter()
            .filter(|e| e.starts_with("progress:"))
            .count();
        assert!(progress_count >= 3 && progress_count <= 5);
    }

    #[tokio::test]
    async fn idle_timeout_and_ftstop_cleanup_contract() {
        assert_eq!(
            effective_dial_timeout_ms(Some(0)),
            DEFAULT_TRANSFER_DIAL_TIMEOUT_MS
        );
        assert_eq!(effective_dial_timeout_ms(Some(250)), 250);
        assert_eq!(
            effective_dial_timeout_ms(Some(60_000)),
            DEFAULT_TRANSFER_DIAL_TIMEOUT_MS
        );

        let pre = TransferFailure::PreValidation(crate::Error::FileTransfer(
            FileTransferError::new("seek"),
        ));
        let before = TransferFailure::BeforeConnect(crate::Error::FileTransfer(
            FileTransferError::new("dial"),
        ));
        let during = TransferFailure::DuringTransfer(crate::Error::FileTransfer(
            FileTransferError::new("io"),
        ));
        let active = AbortSignal::new();
        let aborted = AbortSignal::new();
        aborted.abort();

        assert!(!pre.should_stop_on_server(None));
        assert!(before.should_stop_on_server(None));
        assert!(before.should_stop_on_server(Some(&active)));
        assert!(!before.should_stop_on_server(Some(&aborted)));
        assert!(!during.should_stop_on_server(None));
        assert!(!during.should_stop_on_server(Some(&active)));

        // Idle timeout triggers when server stalls mid-download.
        let (client_end, mut server_end) = tokio::io::duplex(4096);
        let slot = Arc::new(Mutex::new(Some(client_end)));
        let opts = FileTransferOptions {
            idle_timeout_ms: Some(40),
            connector: Some(Arc::new(move |_, _, _| {
                let s = slot.lock().expect("lock").take().expect("stream");
                Box::pin(async move { Ok(Box::new(s) as BoxedTransferStream) })
            })),
            ..Default::default()
        };
        let server = tokio::spawn(async move {
            let mut key = [0u8; 8];
            let _ = server_end.read_exact(&mut key).await;
            tokio::time::sleep(Duration::from_millis(300)).await;
        });
        let mut out = Vec::new();
        let err = download_file_data("127.0.0.1", &download_info(30033, 10), &mut out, &opts)
            .await
            .expect_err("stalled download must time out");
        assert!(matches!(
            err,
            crate::Error::FileTransfer(ref e)
                if e.message.contains("stalled")
                && e.cause.as_deref().is_some_and(|c| c.contains("TimeoutError"))
        ));
        server.abort();
    }

    #[test]
    fn format_transfer_addr_brackets_ipv6() {
        assert_eq!(format_transfer_addr("127.0.0.1", 30033), "127.0.0.1:30033");
        assert_eq!(format_transfer_addr("::1", 30033), "[::1]:30033");
        assert_eq!(format_transfer_addr("[::1]", 30033), "[::1]:30033");
    }
}
