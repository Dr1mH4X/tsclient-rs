use std::collections::HashMap;
use std::fmt;
use thiserror::Error;

pub use crate::core::errorcode::ErrorCode;

/// Parse an unsigned 32-bit decimal containing digits only (`0..=u32::MAX`).
///
/// Mirrors `teamspeak-js` `parseUint32`: rejects whitespace, signs, trailing characters, and overflow.
pub fn parse_uint32_strict(raw: Option<&str>) -> Option<u32> {
    let text = raw?;
    if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    text.parse::<u32>().ok()
}

/// Parse an `error` line's `id` parameter, defaulting missing or invalid values to
/// [`ErrorCode::Undefined`] (`1`), matching `teamspeak-js` `parseErrorCode`.
pub fn parse_error_code(raw: Option<&str>) -> u32 {
    parse_uint32_strict(raw).unwrap_or(ErrorCode::Undefined.code())
}

fn format_server_error(code: u32, server_message: &str, extra_message: &Option<String>) -> String {
    let extra = match extra_message.as_deref() {
        Some(m) if !m.is_empty() => format!(" ({m})"),
        _ => String::new(),
    };
    format!("TeamSpeak server error: {server_message}{extra} (code {code})")
}

// ---- Individual error types (1:1 with TS) -----------------------------------

#[derive(Debug, Clone)]
pub struct TeamspeakError(pub String);

impl fmt::Display for TeamspeakError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for TeamspeakError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerError {
    pub code: u32,
    pub server_message: String,
    pub extra_message: Option<String>,
    pub failed_permission_id: Option<u32>,
    pub failed_permission: Option<String>,
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&format_server_error(
            self.code,
            &self.server_message,
            &self.extra_message,
        ))
    }
}

impl std::error::Error for ServerError {}

impl ServerError {
    /// Construct a [`ServerError`] from a numeric code and server message.
    pub fn new(code: u32, server_message: impl Into<String>) -> Self {
        Self {
            code,
            server_message: server_message.into(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        }
    }

    /// Match `code` against [`ErrorCode`].
    pub fn error_code(&self) -> Option<ErrorCode> {
        ErrorCode::from_code(self.code)
    }

    /// Return the flood backoff wait duration in milliseconds, if this is a flooding error (`524`).
    pub fn flood_wait_ms(&self) -> Option<u64> {
        if self.code != ErrorCode::ClientIsFlooding.code() {
            return None;
        }
        parse_flood_wait_ms(self.extra_message.as_deref()?)
    }
}

/// Parse an `error` line's parameters into `(Option<ServerError>, Option<u32>)`,
/// matching `teamspeak-js` `parseServerError` 1:1.
pub fn parse_server_error_details(
    params: &HashMap<String, String>,
) -> (Option<ServerError>, Option<u32>) {
    let code = parse_error_code(params.get("id").map(String::as_str));
    let err = if code != ErrorCode::OK.code() {
        Some(ServerError {
            code,
            server_message: params.get("msg").cloned().unwrap_or_default(),
            extra_message: params.get("extra_msg").filter(|s| !s.is_empty()).cloned(),
            failed_permission_id: parse_uint32_strict(
                params.get("failed_permid").map(String::as_str),
            ),
            failed_permission: params
                .get("failed_permission")
                .filter(|s| !s.is_empty())
                .cloned(),
        })
    } else {
        None
    };
    let rc = parse_uint32_strict(params.get("return_code").map(String::as_str));
    (err, rc)
}

/// A command that returns data succeeded without any row or without the expected field.
///
/// Mirrors `teamspeak-js` `NoDataError`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NoDataError {
    pub command: String,
    pub message: String,
}

impl NoDataError {
    pub fn new(command: impl Into<String>) -> Self {
        let command = command.into();
        let message = format!("the server answered {command} with no data");
        Self { command, message }
    }

    pub fn with_message(command: impl Into<String>, message: impl Into<String>) -> Self {
        Self {
            command: command.into(),
            message: message.into(),
        }
    }
}

impl fmt::Display for NoDataError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for NoDataError {}

/// Malformed QuickLZ compressed payload.
///
/// Mirrors `teamspeak-js` `QuickLZError`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuickLZError(pub String);

impl QuickLZError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for QuickLZError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for QuickLZError {}

#[derive(Debug, Clone)]
pub struct CommandTimeoutError {
    pub command: String,
}

impl fmt::Display for CommandTimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "command timeout: {}", self.command)
    }
}

impl std::error::Error for CommandTimeoutError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AlreadyConnectedError;

impl fmt::Display for AlreadyConnectedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "already connecting or connected")
    }
}

impl std::error::Error for AlreadyConnectedError {}

#[derive(Debug, Clone, Default)]
pub struct NotConnectedError {
    pub cause: Option<Box<Error>>,
}

impl NotConnectedError {
    pub fn new() -> Self {
        Self { cause: None }
    }

    pub fn with_cause(cause: Error) -> Self {
        Self {
            cause: Some(Box::new(cause)),
        }
    }
}

impl fmt::Display for NotConnectedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "not connected")
    }
}

impl std::error::Error for NotConnectedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.cause
            .as_deref()
            .map(|e| e as &(dyn std::error::Error + 'static))
    }
}

/// The server ended the session (kick, ban, or shutdown).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemovedError {
    pub reason_id: i32,
    pub reason_msg: String,
    pub invoker_name: String,
    pub ban_duration_ms: Option<u64>,
}

impl RemovedError {
    pub fn new(
        reason_id: i32,
        reason_msg: String,
        invoker_name: String,
        ban_duration_ms: Option<u64>,
    ) -> Self {
        Self {
            reason_id,
            reason_msg,
            invoker_name,
            ban_duration_ms,
        }
    }
}

impl fmt::Display for RemovedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason_label = match self.reason_id {
            5 => "kicked from server",
            6 => "banned from server",
            7 => "server stopped",
            11 => "server shut down",
            _ => "",
        };
        if reason_label.is_empty() {
            write!(f, "removed from the server: reason {}", self.reason_id)?;
        } else {
            write!(f, "removed from the server: {reason_label}")?;
        }
        if let Some(ms) = self.ban_duration_ms {
            if ms == 0 {
                write!(f, " permanently")?;
            } else {
                write!(f, " for {} s", (ms as f64) / 1000.0)?;
            }
        }
        if !self.invoker_name.is_empty() {
            write!(f, " by {}", self.invoker_name)?;
        }
        if !self.reason_msg.is_empty() {
            write!(f, ": {}", self.reason_msg)?;
        }
        Ok(())
    }
}

impl std::error::Error for RemovedError {}

#[derive(Debug, Clone)]
pub struct EAXTagMismatchError;

impl fmt::Display for EAXTagMismatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "EAX tag mismatch")
    }
}

impl std::error::Error for EAXTagMismatchError {}

#[derive(Debug, Clone)]
pub struct FakeSignatureMismatchError;

impl fmt::Display for FakeSignatureMismatchError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "fake signature mismatch")
    }
}

impl std::error::Error for FakeSignatureMismatchError {}

/// A file transfer connection failed: it could not be opened, or broke during the transfer.
///
/// Mirrors `teamspeak-js/src/file/classic/errors.ts` `FileTransferError`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileTransferError {
    pub message: String,
    pub cause: Option<String>,
}

impl FileTransferError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            cause: None,
        }
    }

    pub fn with_cause(message: impl Into<String>, cause: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            cause: Some(cause.into()),
        }
    }
}

impl fmt::Display for FileTransferError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for FileTransferError {}

/// The connected server does not advertise `"s3"` in `virtualserver_capability_extensions`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3UnsupportedError {
    pub family: crate::client::capabilities::ServerFamily,
    pub version: String,
    pub extensions: Vec<String>,
}

impl S3UnsupportedError {
    pub fn new(
        family: crate::client::capabilities::ServerFamily,
        version: impl Into<String>,
        extensions: Vec<String>,
    ) -> Self {
        Self {
            family,
            version: version.into(),
            extensions,
        }
    }
}

impl fmt::Display for S3UnsupportedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let server = match self.family {
            crate::client::capabilities::ServerFamily::Ts3 => "ts3",
            crate::client::capabilities::ServerFamily::Ts6 => "ts6",
            crate::client::capabilities::ServerFamily::Unknown => "an unknown server",
        };
        let named = if self.extensions.is_empty() {
            "none".to_string()
        } else {
            self.extensions.join(", ")
        };
        if self.version.is_empty() {
            write!(
                f,
                "S3 file transfer needs a server that names s3 among its extensions; this is {server}, which names {named}"
            )
        } else {
            write!(
                f,
                "S3 file transfer needs a server that names s3 among its extensions; this is {server} ({}), which names {named}",
                self.version
            )
        }
    }
}

impl std::error::Error for S3UnsupportedError {}

/// An S3 file transfer failed on the storage HTTP request, egress validation,
/// stream length/size check, or server confirmation.
///
/// Mirrors `teamspeak-js/src/file/s3/errors.ts` `S3TransferError`.
/// The error message never exposes the presigned URL.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3TransferError {
    pub message: String,
    pub status: Option<u16>,
    pub code: Option<String>,
    pub cause: Option<String>,
}

impl S3TransferError {
    pub fn new(
        message: impl Into<String>,
        status: Option<u16>,
        code: Option<String>,
        cause: Option<String>,
    ) -> Self {
        Self {
            message: message.into(),
            status,
            code,
            cause,
        }
    }
}

impl fmt::Display for S3TransferError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for S3TransferError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidAddressError {
    pub address: String,
    pub reason: String,
}

impl InvalidAddressError {
    pub fn new(address: impl Into<String>, reason: impl Into<String>) -> Self {
        Self {
            address: address.into(),
            reason: reason.into(),
        }
    }
}

impl fmt::Display for InvalidAddressError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid address {:?}: {}", self.address, self.reason)
    }
}

impl std::error::Error for InvalidAddressError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeError(pub String);

impl HandshakeError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}

impl fmt::Display for HandshakeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for HandshakeError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PuzzleTooHardError {
    pub level: u32,
    pub max_level: u32,
}

impl PuzzleTooHardError {
    pub fn new(level: u32, max_level: u32) -> Self {
        Self { level, max_level }
    }
}

impl fmt::Display for PuzzleTooHardError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "the server's RSA puzzle asks for {} squarings, more than the {} allowed",
            self.level, self.max_level
        )
    }
}

impl std::error::Error for PuzzleTooHardError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionTimeoutError;

impl fmt::Display for ConnectionTimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "connection timed out: the server stopped answering")
    }
}

impl std::error::Error for ConnectionTimeoutError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConnectionStalledError;

impl fmt::Display for ConnectionStalledError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "connection stalled: a command from the server never arrived"
        )
    }
}

impl std::error::Error for ConnectionStalledError {}

#[derive(Debug, Clone)]
pub struct InvalidIdentityError(pub String);

impl fmt::Display for InvalidIdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for InvalidIdentityError {}

impl Default for InvalidIdentityError {
    fn default() -> Self {
        Self("invalid identity format".to_string())
    }
}

impl InvalidIdentityError {
    pub fn new() -> Self {
        Self::default()
    }
}

// ---- Main error enum (Rust-idiomatic, used internally) ----------------------

#[derive(Error, Debug, Clone)]
pub enum Error {
    #[error("{0}")]
    Teamspeak(String),

    #[error("{}", format_server_error(*code, server_message, extra_message))]
    ServerError {
        code: u32,
        server_message: String,
        extra_message: Option<String>,
        failed_permission_id: Option<u32>,
        failed_permission: Option<String>,
    },

    #[error("{0}")]
    NoData(NoDataError),

    #[error("{0}")]
    QuickLZ(QuickLZError),

    #[error("command timeout: {command}")]
    CommandTimeout { command: String },

    #[error("already connecting or connected")]
    AlreadyConnected,

    #[error(transparent)]
    NotConnected(NotConnectedError),

    #[error("{0}")]
    Removed(RemovedError),

    #[error("EAX tag mismatch")]
    EaxTagMismatch,

    #[error("fake signature mismatch")]
    FakeSignatureMismatch,

    #[error("{0}")]
    FileTransfer(FileTransferError),

    #[error("{0}")]
    S3Unsupported(S3UnsupportedError),

    #[error("{0}")]
    S3Transfer(S3TransferError),

    #[error("{0}")]
    InvalidIdentity(String),

    #[error("{0}")]
    InvalidAddress(InvalidAddressError),

    #[error("{0}")]
    Handshake(HandshakeError),

    #[error("{0}")]
    PuzzleTooHard(PuzzleTooHardError),

    #[error("connection timed out: the server stopped answering")]
    ConnectionTimeout,

    #[error("connection stalled: a command from the server never arrived")]
    ConnectionStalled,

    #[error("a voice frame is at most {max_size} bytes, not {size}: the server drops a larger one")]
    VoiceFrameTooLarge { size: usize, max_size: usize },
}

impl Error {
    pub fn invalid_identity() -> Self {
        Error::InvalidIdentity("invalid identity format".to_string())
    }

    pub fn not_connected() -> Self {
        Error::NotConnected(NotConnectedError::new())
    }

    pub fn not_connected_with_cause(cause: Error) -> Self {
        Error::NotConnected(NotConnectedError::with_cause(cause))
    }
}

impl From<String> for Error {
    fn from(msg: String) -> Self {
        Error::Teamspeak(msg)
    }
}

impl From<&str> for Error {
    fn from(msg: &str) -> Self {
        Error::Teamspeak(msg.to_string())
    }
}

// ---- From impls: individual error types → Error ----------------------------

impl From<TeamspeakError> for Error {
    fn from(e: TeamspeakError) -> Self {
        Error::Teamspeak(e.0)
    }
}

impl From<ServerError> for Error {
    fn from(e: ServerError) -> Self {
        Error::ServerError {
            code: e.code,
            server_message: e.server_message,
            extra_message: e.extra_message,
            failed_permission_id: e.failed_permission_id,
            failed_permission: e.failed_permission,
        }
    }
}

impl From<NoDataError> for Error {
    fn from(e: NoDataError) -> Self {
        Error::NoData(e)
    }
}

impl From<QuickLZError> for Error {
    fn from(e: QuickLZError) -> Self {
        Error::QuickLZ(e)
    }
}

impl From<CommandTimeoutError> for Error {
    fn from(e: CommandTimeoutError) -> Self {
        Error::CommandTimeout { command: e.command }
    }
}

impl From<AlreadyConnectedError> for Error {
    fn from(_: AlreadyConnectedError) -> Self {
        Error::AlreadyConnected
    }
}

impl From<NotConnectedError> for Error {
    fn from(e: NotConnectedError) -> Self {
        Error::NotConnected(e)
    }
}

impl From<RemovedError> for Error {
    fn from(e: RemovedError) -> Self {
        Error::Removed(e)
    }
}

impl From<EAXTagMismatchError> for Error {
    fn from(_: EAXTagMismatchError) -> Self {
        Error::EaxTagMismatch
    }
}

impl From<FakeSignatureMismatchError> for Error {
    fn from(_: FakeSignatureMismatchError) -> Self {
        Error::FakeSignatureMismatch
    }
}

impl From<FileTransferError> for Error {
    fn from(e: FileTransferError) -> Self {
        Error::FileTransfer(e)
    }
}

impl From<S3UnsupportedError> for Error {
    fn from(e: S3UnsupportedError) -> Self {
        Error::S3Unsupported(e)
    }
}

impl From<S3TransferError> for Error {
    fn from(e: S3TransferError) -> Self {
        Error::S3Transfer(e)
    }
}

impl From<InvalidIdentityError> for Error {
    fn from(e: InvalidIdentityError) -> Self {
        Error::InvalidIdentity(e.0)
    }
}

impl From<InvalidAddressError> for Error {
    fn from(e: InvalidAddressError) -> Self {
        Error::InvalidAddress(e)
    }
}

impl From<HandshakeError> for Error {
    fn from(e: HandshakeError) -> Self {
        Error::Handshake(e)
    }
}

impl From<PuzzleTooHardError> for Error {
    fn from(e: PuzzleTooHardError) -> Self {
        Error::PuzzleTooHard(e)
    }
}

impl From<ConnectionTimeoutError> for Error {
    fn from(_: ConnectionTimeoutError) -> Self {
        Error::ConnectionTimeout
    }
}

impl From<ConnectionStalledError> for Error {
    fn from(_: ConnectionStalledError) -> Self {
        Error::ConnectionStalled
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Teamspeak(e.to_string())
    }
}

fn parse_flood_wait_ms(extra: &str) -> Option<u64> {
    let (digits, multiplier) = if let Some(digits) = extra
        .strip_prefix("retry in ")
        .and_then(|s| s.strip_suffix("ms"))
    {
        (digits, 1)
    } else if let Some(digits) = extra
        .strip_prefix("please wait ")
        .and_then(|s| s.strip_suffix(" seconds"))
    {
        (digits, 1000)
    } else {
        return None;
    };
    if digits.is_empty() || digits.len() > 9 || !digits.bytes().all(|c| c.is_ascii_digit()) {
        return None;
    }
    Some(digits.parse::<u64>().ok()? * multiplier)
}

impl Error {
    pub fn is_flood_error(&self) -> bool {
        self.server_error_code() == Some(ErrorCode::ClientIsFlooding.code())
    }

    /// Return the numeric server error code when this is [`Error::ServerError`].
    pub fn server_error_code(&self) -> Option<u32> {
        match self {
            Self::ServerError { code, .. } => Some(*code),
            _ => None,
        }
    }

    /// Match this error's server code against [`ErrorCode`].
    pub fn error_code(&self) -> Option<ErrorCode> {
        self.server_error_code().and_then(ErrorCode::from_code)
    }

    /// Check whether this error carries the given [`ErrorCode`].
    pub fn is_server_error_code(&self, code: ErrorCode) -> bool {
        self.server_error_code() == Some(code.code())
    }

    pub(crate) fn flood_retry_delay(&self) -> Option<std::time::Duration> {
        let Error::ServerError {
            code,
            extra_message: Some(extra),
            ..
        } = self
        else {
            return None;
        };
        if *code != ErrorCode::ClientIsFlooding.code() {
            return None;
        }
        parse_flood_wait_ms(extra).map(std::time::Duration::from_millis)
    }
}

/// Return how long (in milliseconds) the server asked a flooded client (`ErrorCode::ClientIsFlooding` / 524)
/// to wait before retrying, or `None` for any other error or missing wait hint.
pub fn flood_wait_ms(error: &Error) -> Option<u64> {
    error.flood_retry_delay().map(|d| d.as_millis() as u64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stream_error_codes_match_wire_decimal_and_hex_values() {
        assert_eq!(ErrorCode::CommandNotFound.code(), 0x0100);
        assert_eq!(ErrorCode::StreamNotFound.code(), 0x1603);
        assert_eq!(ErrorCode::StreamNotParticipating.code(), 0x1604);
        assert_eq!(ErrorCode::StreamAlreadyJoined.code(), 0x1606);
        assert_eq!(ErrorCode::StreamJoinRequestRedacted.code(), 0x1607);

        assert_eq!(ErrorCode::from_id("256"), Some(ErrorCode::CommandNotFound));
        assert_eq!(ErrorCode::from_id("5635"), Some(ErrorCode::StreamNotFound));
        assert_eq!(
            ErrorCode::from_id("5636"),
            Some(ErrorCode::StreamNotParticipating)
        );
        assert_eq!(
            ErrorCode::from_id("5638"),
            Some(ErrorCode::StreamAlreadyJoined)
        );
        assert_eq!(
            ErrorCode::from_id("5639"),
            Some(ErrorCode::StreamJoinRequestRedacted)
        );

        let err = Error::ServerError {
            code: 5635,
            server_message: "not found".to_string(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        };
        assert_eq!(err.server_error_code(), Some(5635));
        assert!(err.is_server_error_code(ErrorCode::StreamNotFound));
    }

    #[test]
    fn file_and_permission_error_codes_match_wire_decimal_and_hex_values() {
        let cases = [
            (ErrorCode::FileInvalidName, 0x0800, "2048"),
            (ErrorCode::FileInvalidPermissions, 0x0801, "2049"),
            (ErrorCode::FileAlreadyExists, 0x0802, "2050"),
            (ErrorCode::FileNotFound, 0x0803, "2051"),
            (ErrorCode::FileIOError, 0x0804, "2052"),
            (ErrorCode::FileInvalidTransferID, 0x0805, "2053"),
            (ErrorCode::FileInvalidPath, 0x0806, "2054"),
            (ErrorCode::FileNoFilesAvailable, 0x0807, "2055"),
            (ErrorCode::FileInvalidSize, 0x0809, "2057"),
            (ErrorCode::FileTransferServerQuotaExceeded, 0x0814, "2068"),
            (ErrorCode::FileTransferClientQuotaExceeded, 0x0815, "2069"),
            (ErrorCode::PermissionInvalidSize, 0x0a05, "2565"),
            (ErrorCode::PermissionsClientInsufficient, 0x0a08, "2568"),
            (ErrorCode::Permissions, 0x0a0c, "2572"),
        ];

        for (variant, hex_code, wire_id) in cases {
            assert_eq!(variant.code(), hex_code);
            assert_eq!(ErrorCode::from_id(wire_id), Some(variant));
            let err = Error::ServerError {
                code: hex_code,
                server_message: "refused".to_string(),
                extra_message: None,
                failed_permission_id: None,
                failed_permission: None,
            };
            assert!(err.is_server_error_code(variant));
        }
    }

    #[test]
    fn client_and_removed_errors_match_wire_codes_and_display() {
        assert_eq!(ErrorCode::ClientInvalidID.code(), 512);
        assert_eq!(ErrorCode::ClientTooManyClonesConnected.code(), 521);
        assert_eq!(ErrorCode::ClientIsFlooding.code(), 524);
        assert_eq!(ErrorCode::ChannelInvalidPassword.code(), 781);
        assert_eq!(ErrorCode::ServerInvalidPassword.code(), 1028);
        assert_eq!(ErrorCode::DatabaseEmptyResult.code(), 1281);
        assert_eq!(ErrorCode::ConnectFailedBanned.code(), 3329);
        assert_eq!(ErrorCode::BanFlooding.code(), 3331);
        assert_eq!(ErrorCode::from_id("512"), Some(ErrorCode::ClientInvalidID));
        assert_eq!(
            ErrorCode::from_id("521"),
            Some(ErrorCode::ClientTooManyClonesConnected)
        );
        assert_eq!(ErrorCode::from_id("524"), Some(ErrorCode::ClientIsFlooding));
        assert_eq!(
            ErrorCode::from_id("781"),
            Some(ErrorCode::ChannelInvalidPassword)
        );
        assert_eq!(
            ErrorCode::from_id("1028"),
            Some(ErrorCode::ServerInvalidPassword)
        );
        assert_eq!(
            ErrorCode::from_id("1281"),
            Some(ErrorCode::DatabaseEmptyResult)
        );
        assert_eq!(
            ErrorCode::from_id("3329"),
            Some(ErrorCode::ConnectFailedBanned)
        );
        assert_eq!(ErrorCode::from_id("3331"), Some(ErrorCode::BanFlooding));

        let kicked = RemovedError::new(5, "bye".into(), "Mod".into(), None);
        assert_eq!(
            kicked.to_string(),
            "removed from the server: kicked from server by Mod: bye"
        );
        let temp_ban = RemovedError::new(6, "spam".into(), "Admin".into(), Some(60_000));
        assert_eq!(
            temp_ban.to_string(),
            "removed from the server: banned from server for 60 s by Admin: spam"
        );
        let perm_ban = RemovedError::new(6, String::new(), String::new(), Some(0));
        assert_eq!(
            perm_ban.to_string(),
            "removed from the server: banned from server permanently"
        );
        assert_eq!(NotConnectedError::new().to_string(), "not connected");
        let with_cause = NotConnectedError::with_cause(Error::ConnectionTimeout);
        assert_eq!(with_cause.to_string(), "not connected");
        assert!(std::error::Error::source(&with_cause).is_some());
        let wrapped: Error = with_cause.into();
        assert_eq!(wrapped.to_string(), "not connected");
        assert!(std::error::Error::source(&wrapped).is_some());
    }

    #[test]
    fn structured_transport_and_handshake_errors_format_and_convert() {
        let invalid_addr: Error = InvalidAddressError::new("127.0.0.1:0", "bad port").into();
        assert!(matches!(invalid_addr, Error::InvalidAddress(_)));
        assert_eq!(
            invalid_addr.to_string(),
            "invalid address \"127.0.0.1:0\": bad port"
        );

        let handshake: Error = HandshakeError::new("bad proof").into();
        assert!(matches!(handshake, Error::Handshake(_)));
        assert_eq!(handshake.to_string(), "bad proof");

        let puzzle: Error = PuzzleTooHardError::new(5_000_000, 4_000_000).into();
        assert!(matches!(
            puzzle,
            Error::PuzzleTooHard(PuzzleTooHardError {
                level: 5_000_000,
                max_level: 4_000_000
            })
        ));
        assert!(puzzle.to_string().contains("5000000"));
        assert!(puzzle.to_string().contains("4000000"));

        let timeout: Error = ConnectionTimeoutError.into();
        assert!(matches!(timeout, Error::ConnectionTimeout));
        assert_eq!(timeout.to_string(), ConnectionTimeoutError.to_string());

        let stalled: Error = ConnectionStalledError.into();
        assert!(matches!(stalled, Error::ConnectionStalled));
        assert_eq!(stalled.to_string(), ConnectionStalledError.to_string());
    }

    #[test]
    fn batch_2_error_codes_roundtrip_hex_and_wire_ids() {
        let cases = [
            (ErrorCode::ClientNicknameInUse, 0x0201, "513"),
            (ErrorCode::ClientInvalidType, 0x0204, "516"),
            (ErrorCode::ChannelInvalidID, 0x0300, "768"),
            (ErrorCode::ChannelAlreadyIn, 0x0302, "770"),
            (ErrorCode::ChannelNameInUse, 0x0303, "771"),
            (ErrorCode::ChannelNotEmpty, 0x0304, "772"),
            (ErrorCode::ChannelCanNotDeleteDefault, 0x0305, "773"),
            (ErrorCode::ChannelMaxClientsReached, 0x0309, "777"),
            (ErrorCode::ChannelMaxFamilyReached, 0x030a, "778"),
            (ErrorCode::ChannelInvalidOrder, 0x030b, "779"),
            (ErrorCode::DatabaseDuplicateEntry, 0x0502, "1282"),
            (ErrorCode::DatabaseNoModifications, 0x0503, "1283"),
            (ErrorCode::ParameterInvalid, 0x0602, "1538"),
            (ErrorCode::ParameterNotFound, 0x0603, "1539"),
            (ErrorCode::ParameterConvert, 0x0604, "1540"),
            (ErrorCode::ParameterMissing, 0x0606, "1542"),
            (ErrorCode::PermissionInvalidGroupID, 0x0a00, "2560"),
            (ErrorCode::PermissionDuplicateEntry, 0x0a01, "2561"),
            (ErrorCode::PermissionInvalidPermID, 0x0a02, "2562"),
            (ErrorCode::PermissionEmptyResult, 0x0a03, "2563"),
            (ErrorCode::PermissionsGroupNotEmpty, 0x0a07, "2567"),
            (ErrorCode::PermissionsInsufficientGroupPower, 0x0a09, "2569"),
            (
                ErrorCode::PermissionsInsufficientPermissionPower,
                0x0a0a,
                "2570",
            ),
            (ErrorCode::BanInvalidID, 0x0d00, "3328"),
            (ErrorCode::RenameFailedBanned, 0x0d02, "3330"),
        ];
        for (variant, hex_code, wire_id) in cases {
            assert_eq!(variant.code(), hex_code);
            assert_eq!(ErrorCode::from_id(wire_id), Some(variant));
        }
    }

    #[test]
    fn batch_3_file_error_codes_and_s3_errors_format_and_roundtrip() {
        let file_cases = [
            (ErrorCode::ChannelNoFileTransferSupported, 0x030c, "780"),
            (ErrorCode::FileOverwriteExcludesResume, 0x0808, "2056"),
            (ErrorCode::FileAlreadyInUse, 0x080a, "2058"),
            (ErrorCode::FileCouldNotOpenConnection, 0x080b, "2059"),
            (ErrorCode::FileNoSpaceLeftOnDevice, 0x080c, "2060"),
            (ErrorCode::FileExceedsFileSystemMaximumSize, 0x080d, "2061"),
            (ErrorCode::FileTransferConnectionTimeout, 0x080e, "2062"),
            (ErrorCode::FileConnectionLost, 0x080f, "2063"),
            (ErrorCode::FileExceedsSuppliedSize, 0x0810, "2064"),
            (ErrorCode::FileTransferComplete, 0x0811, "2065"),
            (ErrorCode::FileTransferCanceled, 0x0812, "2066"),
            (ErrorCode::FileTransferInterrupted, 0x0813, "2067"),
            (ErrorCode::FileTransferReset, 0x0816, "2070"),
            (ErrorCode::FileTransferLimitReached, 0x0817, "2071"),
        ];
        for (variant, hex_code, wire_id) in file_cases {
            assert_eq!(variant.code(), hex_code);
            assert_eq!(ErrorCode::from_id(wire_id), Some(variant));
        }

        let unsupported: Error = S3UnsupportedError::new(
            crate::client::capabilities::ServerFamily::Ts3,
            "3.13.8",
            Vec::new(),
        )
        .into();
        assert!(matches!(unsupported, Error::S3Unsupported(_)));
        assert_eq!(
            unsupported.to_string(),
            "S3 file transfer needs a server that names s3 among its extensions; this is ts3 (3.13.8), which names none"
        );

        let unknown_unsupported = S3UnsupportedError::new(
            crate::client::capabilities::ServerFamily::Unknown,
            "",
            vec!["FILETIME".to_string()],
        );
        assert_eq!(
            unknown_unsupported.to_string(),
            "S3 file transfer needs a server that names s3 among its extensions; this is an unknown server, which names FILETIME"
        );

        let transfer_err: Error = S3TransferError::new(
            "the storage refused the download of /a.txt: HTTP 404 NoSuchKey",
            Some(404),
            Some("NoSuchKey".to_string()),
            Some("connection reset".to_string()),
        )
        .into();
        assert!(matches!(
            transfer_err,
            Error::S3Transfer(S3TransferError {
                status: Some(404),
                code: Some(ref code),
                cause: Some(ref cause),
                ..
            }) if code == "NoSuchKey" && cause == "connection reset"
        ));
    }

    #[test]
    fn batch_4_permission_database_credential_and_flood_helpers_roundtrip() {
        let cases = [
            (ErrorCode::OK, 0x0000, "0"),
            (ErrorCode::Undefined, 0x0001, "1"),
            (ErrorCode::NotImplemented, 0x0002, "2"),
            (ErrorCode::ClientAlreadySubscribed, 0x0205, "517"),
            (ErrorCode::ClientNotLoggedIn, 0x0206, "518"),
            (ErrorCode::ClientInvalidPassword, 0x0208, "520"),
            (ErrorCode::ClientIsOnline, 0x020b, "523"),
            (ErrorCode::ClientNotSubscribed, 0x0210, "528"),
            (ErrorCode::ChannelDefaultRequirePermanent, 0x0306, "774"),
            (ErrorCode::ChannelInvalidFlags, 0x0307, "775"),
            (ErrorCode::ChannelParentNotPermanent, 0x0308, "776"),
            (ErrorCode::ChannelIsPrivateChannel, 0x030e, "782"),
            (ErrorCode::ServerInvalidID, 0x0400, "1024"),
            (ErrorCode::ServerMaxClientsReached, 0x0403, "1027"),
            (ErrorCode::ServerVersionOutdated, 0x040d, "1037"),
            (ErrorCode::Database, 0x0500, "1280"),
            (ErrorCode::DatabaseConstraint, 0x0504, "1284"),
            (ErrorCode::DatabaseReinvoke, 0x0505, "1285"),
            (ErrorCode::ParameterQuote, 0x0600, "1536"),
            (ErrorCode::ParameterInvalidCount, 0x0601, "1537"),
            (ErrorCode::ParameterInvalidSize, 0x0605, "1541"),
            (ErrorCode::ParameterChecksum, 0x0607, "1543"),
            (ErrorCode::PermissionDefaultGroupForbidden, 0x0a04, "2564"),
            (ErrorCode::PermissionInvalidValue, 0x0a06, "2566"),
            (ErrorCode::PermissionTemplateGroupIsUsed, 0x0a0b, "2571"),
            (ErrorCode::MessageInvalidID, 0x0c00, "3072"),
            (ErrorCode::PrivilegeKeyInvalid, 0x0f00, "3840"),
            (ErrorCode::APIKeyOutOfScope, 0x1400, "5120"),
            (ErrorCode::APIKeyInvalid, 0x1402, "5122"),
            (ErrorCode::APIKeyMissing, 0x1404, "5124"),
        ];
        for (variant, hex_code, wire_id) in cases {
            assert_eq!(variant.code(), hex_code);
            assert_eq!(ErrorCode::from_id(wire_id), Some(variant));
        }

        let flood_ms = Error::ServerError {
            code: 524,
            server_message: "client is flooding".into(),
            extra_message: Some("retry in 1985ms".into()),
            failed_permission_id: None,
            failed_permission: None,
        };
        assert_eq!(flood_wait_ms(&flood_ms), Some(1985));

        let flood_secs = Error::ServerError {
            code: 524,
            server_message: "client is flooding".into(),
            extra_message: Some("please wait 4 seconds".into()),
            failed_permission_id: None,
            failed_permission: None,
        };
        assert_eq!(flood_wait_ms(&flood_secs), Some(4_000));
        assert_eq!(flood_wait_ms(&Error::not_connected()), None);
    }

    fn params(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn parse_server_error_matches_teamspeak_js_contract() {
        // WebQuery permission name apart from numeric id.
        let (err, rc) = parse_server_error_details(&params(&[
            ("id", "2568"),
            ("msg", "insufficient client permissions"),
            ("failed_permission", "b_serverinstance_info_view"),
        ]));
        let err = err.expect("expected ServerError");
        assert_eq!(
            err.failed_permission.as_deref(),
            Some("b_serverinstance_info_view")
        );
        assert_eq!(err.failed_permission_id, None);
        assert_eq!(rc, None);

        // Numeric failed_permid leaves failed_permission unset.
        let (err, _) = parse_server_error_details(&params(&[
            ("id", "2568"),
            ("msg", "x"),
            ("failed_permid", "236"),
        ]));
        let err = err.expect("expected ServerError");
        assert_eq!(err.failed_permission, None);
        assert_eq!(err.failed_permission_id, Some(236));

        let (err, _) = parse_server_error_details(&params(&[("id", "1"), ("msg", "x")]));
        assert_eq!(err.expect("expected ServerError").failed_permission, None);

        // Reads code and refusal details together with return_code.
        let (err, rc) = parse_server_error_details(&params(&[
            ("id", "2568"),
            ("msg", "insufficient client permissions"),
            ("failed_permid", "236"),
            ("extra_msg", "detail"),
            ("return_code", "7"),
        ]));
        let err = err.expect("expected ServerError");
        assert_eq!(err.code, ErrorCode::PermissionsClientInsufficient.code());
        assert_eq!(
            err.error_code(),
            Some(ErrorCode::PermissionsClientInsufficient)
        );
        assert_eq!(err.failed_permission_id, Some(236));
        assert_eq!(err.extra_message.as_deref(), Some("detail"));
        assert_eq!(rc, Some(7));

        // id=0 is success.
        let (ok_err, _) = parse_server_error_details(&params(&[("id", "0"), ("msg", "ok")]));
        assert!(ok_err.is_none());

        // Missing id defaults to Undefined (1).
        let (missing_id, _) = parse_server_error_details(&params(&[("msg", "no id")]));
        let missing_id = missing_id.expect("missing id must still report an error");
        assert_eq!(missing_id.code, ErrorCode::Undefined.code());
        assert_eq!(missing_id.error_code(), Some(ErrorCode::Undefined));

        // Display format matches JS ServerError message.
        let server = ServerError::new(1, "bad");
        assert_eq!(server.to_string(), "TeamSpeak server error: bad (code 1)");
        assert_eq!(
            Error::from(server).to_string(),
            "TeamSpeak server error: bad (code 1)"
        );
        assert_eq!(
            err.to_string(),
            "TeamSpeak server error: insufficient client permissions (detail) (code 2568)"
        );
    }

    #[test]
    fn parse_error_code_and_server_error_numbers_are_strict_uint32() {
        for raw in [
            "12abc",
            "",
            " 7",
            "7 ",
            "-1",
            "+5",
            "1.5",
            "0x10",
            "4294967296",
            "99999999999999999999",
        ] {
            assert_eq!(parse_error_code(Some(raw)), ErrorCode::Undefined.code());
            let (err, _) = parse_server_error_details(&params(&[("id", raw), ("msg", "x")]));
            assert_eq!(err.expect("refusal").code, ErrorCode::Undefined.code());
        }

        // Valid edges, leading zeros included.
        assert_eq!(parse_error_code(Some("2568")), 2568);
        assert_eq!(parse_error_code(Some("4294967295")), u32::MAX);
        assert_eq!(parse_error_code(Some("0000000000000000000012")), 12);
        assert_eq!(parse_error_code(None), ErrorCode::Undefined.code());

        // return_code strict u32 parsing.
        for bad_rc in ["12abc", "", "-3", "1e3", "4294967296", " 4", "0x1"] {
            let (_, rc) =
                parse_server_error_details(&params(&[("id", "0"), ("return_code", bad_rc)]));
            assert_eq!(rc, None);
        }
        assert_eq!(parse_server_error_details(&params(&[("id", "0")])).1, None);
        assert_eq!(
            parse_server_error_details(&params(&[("id", "0"), ("return_code", "0")])).1,
            Some(0)
        );
        assert_eq!(
            parse_server_error_details(&params(&[("id", "0"), ("return_code", "4294967295")])).1,
            Some(u32::MAX)
        );

        // failed_permid strict u32 parsing.
        let failed = |id: &str| {
            parse_server_error_details(&params(&[("id", "2568"), ("failed_permid", id)]))
                .0
                .expect("refusal")
                .failed_permission_id
        };
        assert_eq!(failed("12abc"), None);
        assert_eq!(failed("4294967296"), None);
        assert_eq!(failed("00000000236"), Some(236));
    }

    #[test]
    fn flood_wait_ms_matches_teamspeak_js_for_server_error_and_error_enum() {
        let refusal = |id: &str, extra: Option<&str>| {
            let mut map = params(&[("id", id), ("msg", "client is flooding")]);
            if let Some(extra_msg) = extra {
                map.insert("extra_msg".to_string(), extra_msg.to_string());
            }
            parse_server_error_details(&map).0.expect("refusal")
        };

        // Voice millisecond format.
        let ms_wait = refusal("524", Some("retry in 1985ms"));
        assert_eq!(ms_wait.flood_wait_ms(), Some(1985));
        assert_eq!(flood_wait_ms(&Error::from(ms_wait)), Some(1985));

        let ms_zero = refusal("524", Some("retry in 0ms"));
        assert_eq!(ms_zero.flood_wait_ms(), Some(0));
        assert_eq!(flood_wait_ms(&Error::from(ms_zero)), Some(0));

        // ServerQuery whole-second format.
        for (extra, expected) in [
            ("please wait 1 seconds", 1_000),
            ("please wait 600 seconds", 600_000),
            ("please wait 0 seconds", 0),
        ] {
            let sec_wait = refusal("524", Some(extra));
            assert_eq!(sec_wait.flood_wait_ms(), Some(expected));
            assert_eq!(flood_wait_ms(&Error::from(sec_wait)), Some(expected));
        }

        // Everything else returns None.
        let non_matching = [
            ("524", None),
            ("524", Some("retry in 5 seconds")),
            ("524", Some("retry in 99999999999ms")),
            ("524", Some("please wait 1.5 seconds")),
            ("524", Some("please wait seconds")),
            ("524", Some("please wait 1 seconds now")),
            ("3329", Some("please wait 5 seconds")),
            ("1024", Some("retry in 10ms")),
        ];
        for (id, extra) in non_matching {
            let err = refusal(id, extra);
            assert_eq!(err.flood_wait_ms(), None);
            assert_eq!(flood_wait_ms(&Error::from(err)), None);
        }
        assert_eq!(
            flood_wait_ms(&Error::Teamspeak("retry in 10ms".into())),
            None
        );
        assert_eq!(flood_wait_ms(&Error::not_connected()), None);
    }

    #[test]
    fn file_transfer_and_s3_transfer_errors_preserve_fields_and_causes() {
        let ft = FileTransferError::with_cause("broken", "reset");
        assert_eq!(ft.message, "broken");
        assert_eq!(ft.cause.as_deref(), Some("reset"));
        assert_eq!(ft.to_string(), "broken");

        let ft_err: Error = ft.clone().into();
        assert!(matches!(ft_err, Error::FileTransfer(ref inner) if inner == &ft));
        assert_eq!(ft_err.to_string(), "broken");

        let ft_plain = FileTransferError::new("stalled");
        assert_eq!(ft_plain.cause, None);
        assert_eq!(ft_plain.to_string(), "stalled");

        let s3 = S3TransferError::new(
            "failed",
            Some(403),
            Some("AccessDenied".to_string()),
            Some("boom".to_string()),
        );
        assert_eq!(s3.status, Some(403));
        assert_eq!(s3.code.as_deref(), Some("AccessDenied"));
        assert_eq!(s3.cause.as_deref(), Some("boom"));
        assert_eq!(s3.to_string(), "failed");

        let s3_err: Error = s3.clone().into();
        assert!(matches!(s3_err, Error::S3Transfer(ref inner) if inner == &s3));
        assert_eq!(s3_err.to_string(), "failed");
    }
}
