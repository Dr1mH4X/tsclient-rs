use std::fmt;

use crate::{Error, ErrorCode, ServerError, ServerFamily};

/// Maximum bytes of one stream command line the TeamSpeak 6 server accepts (excluding the
/// trailing ` return_code=<N>` suffix; measured in escaped UTF-8 bytes).
pub(crate) const MAX_COMMAND_LINE_BYTES: usize = 9_150;

/// The current server does not declare `STREAM_P2P` in `virtualserver_capability_extensions`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamsUnsupportedError {
    pub family: ServerFamily,
    pub version: String,
    pub extensions: Vec<String>,
}

impl fmt::Display for StreamsUnsupportedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let server = match self.family {
            ServerFamily::Unknown => "an unknown server",
            other => other.as_str(),
        };
        let named = if self.extensions.is_empty() {
            "none".to_string()
        } else {
            self.extensions.join(", ")
        };
        if self.version.is_empty() {
            write!(
                f,
                "streams need a server that names STREAM_P2P among its extensions; this is {server}, which names {named}"
            )
        } else {
            write!(
                f,
                "streams need a server that names STREAM_P2P among its extensions; this is {server} ({}), which names {named}",
                self.version
            )
        }
    }
}

impl std::error::Error for StreamsUnsupportedError {}

/// The stream publisher denied the join request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamJoinDeniedError {
    pub stream_id: String,
    pub server_message: String,
}

impl fmt::Display for StreamJoinDeniedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.server_message.is_empty() {
            write!(f, "the stream's owner denied the request to watch it")
        } else {
            write!(
                f,
                "the stream's owner denied the request to watch it: {}",
                self.server_message
            )
        }
    }
}

impl std::error::Error for StreamJoinDeniedError {}

/// The escaped stream command line exceeds [`MAX_COMMAND_LINE_BYTES`] and is rejected before sending.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamPayloadTooLargeError {
    pub command: String,
    pub size: usize,
    pub limit: usize,
}

impl fmt::Display for StreamPayloadTooLargeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} is {} bytes escaped; the server takes at most {}",
            self.command, self.size, self.limit
        )
    }
}

impl std::error::Error for StreamPayloadTooLargeError {}

/// The stream ended, is unknown, or the server returned `5635` (`StreamNotFound`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamEndedError {
    pub stream_id: String,
    pub cause: Option<Box<ServerError>>,
}

impl fmt::Display for StreamEndedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "stream {} has ended, or is not known", self.stream_id)
    }
}

impl std::error::Error for StreamEndedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static))
    }
}

/// The stream uses a transport mode other than the supported peer-to-peer mode (`mode=1`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamTransportUnsupportedError {
    pub stream_id: String,
    pub transport: u32,
}

impl fmt::Display for StreamTransportUnsupportedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "stream {} is in mode {}; only peer to peer streams can be watched",
            self.stream_id, self.transport
        )
    }
}

impl std::error::Error for StreamTransportUnsupportedError {}

/// Unified error enum for the `stream` module.
#[derive(Debug, Clone, thiserror::Error)]
pub enum StreamError {
    #[error(transparent)]
    Unsupported(#[from] StreamsUnsupportedError),

    #[error(transparent)]
    JoinDenied(#[from] StreamJoinDeniedError),

    #[error(transparent)]
    PayloadTooLarge(#[from] StreamPayloadTooLargeError),

    #[error(transparent)]
    Ended(#[from] StreamEndedError),

    #[error(transparent)]
    TransportUnsupported(#[from] StreamTransportUnsupportedError),

    #[error("not connected")]
    NotConnected,

    #[error("these Streams were disposed")]
    Disposed,

    #[error("{}", format_abort_reason(.0.as_deref()))]
    Aborted(Option<String>),

    #[error("{0}")]
    InvalidOption(String),

    #[error("{0}")]
    Client(Error),
}

impl StreamError {
    /// Whether this is a disconnect-class error (silently ignored during best-effort cleanup).
    pub fn is_not_connected(&self) -> bool {
        matches!(self, Self::NotConnected)
    }

    /// Parse the numeric server error code when the error came from the server.
    pub fn server_error_code(&self) -> Option<u32> {
        match self {
            Self::Ended(e) => e.cause.as_deref().map(|err| err.code),
            Self::Client(err) => err.server_error_code(),
            _ => None,
        }
    }

    /// Whether the error matches the given [`ErrorCode`].
    pub fn is_server_error_code(&self, code: ErrorCode) -> bool {
        self.server_error_code() == Some(code.code())
    }
}

fn format_abort_reason(reason: Option<&str>) -> &str {
    match reason {
        Some(r) if !r.is_empty() => r,
        _ => "operation aborted",
    }
}

pub(crate) fn is_not_connected_client_error(err: &Error) -> bool {
    match err {
        Error::NotConnected(_) => true,
        Error::Teamspeak(msg) => {
            msg == "not connected"
                || msg == "command channel closed"
                || msg == "connection epoch changed before command send"
        }
        _ => false,
    }
}

impl From<Error> for StreamError {
    fn from(err: Error) -> Self {
        if is_not_connected_client_error(&err) {
            Self::NotConnected
        } else {
            Self::Client(err)
        }
    }
}
