use std::fmt;
use thiserror::Error;

/// Known TeamSpeak server error codes exposed for typed matching.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
#[repr(u32)]
pub enum ErrorCode {
    OK = 0x0000,
    Undefined = 0x0001,
    NotImplemented = 0x0002,
    CommandNotFound = 0x0100,
    ClientInvalidID = 0x0200,
    ClientNicknameInUse = 0x0201,
    ClientInvalidType = 0x0204,
    ClientAlreadySubscribed = 0x0205,
    ClientNotLoggedIn = 0x0206,
    ClientInvalidPassword = 0x0208,
    ClientTooManyClonesConnected = 0x0209,
    ClientIsOnline = 0x020b,
    ClientIsFlooding = 0x020c,
    ClientNotSubscribed = 0x0210,
    ChannelInvalidID = 0x0300,
    ChannelAlreadyIn = 0x0302,
    ChannelNameInUse = 0x0303,
    ChannelNotEmpty = 0x0304,
    ChannelCanNotDeleteDefault = 0x0305,
    ChannelDefaultRequirePermanent = 0x0306,
    ChannelInvalidFlags = 0x0307,
    ChannelParentNotPermanent = 0x0308,
    ChannelMaxClientsReached = 0x0309,
    ChannelMaxFamilyReached = 0x030a,
    ChannelInvalidOrder = 0x030b,
    ChannelNoFileTransferSupported = 0x030c,
    ChannelInvalidPassword = 0x030d,
    ChannelIsPrivateChannel = 0x030e,
    ServerInvalidID = 0x0400,
    ServerMaxClientsReached = 0x0403,
    ServerInvalidPassword = 0x0404,
    ServerVersionOutdated = 0x040d,
    Database = 0x0500,
    DatabaseEmptyResult = 0x0501,
    DatabaseDuplicateEntry = 0x0502,
    DatabaseNoModifications = 0x0503,
    DatabaseConstraint = 0x0504,
    DatabaseReinvoke = 0x0505,
    ParameterQuote = 0x0600,
    ParameterInvalidCount = 0x0601,
    ParameterInvalid = 0x0602,
    ParameterNotFound = 0x0603,
    ParameterConvert = 0x0604,
    ParameterInvalidSize = 0x0605,
    ParameterMissing = 0x0606,
    ParameterChecksum = 0x0607,
    FileInvalidName = 0x0800,
    FileInvalidPermissions = 0x0801,
    FileAlreadyExists = 0x0802,
    FileNotFound = 0x0803,
    FileIOError = 0x0804,
    FileInvalidTransferId = 0x0805,
    FileInvalidPath = 0x0806,
    FileNoFilesAvailable = 0x0807,
    FileOverwriteExcludesResume = 0x0808,
    FileInvalidSize = 0x0809,
    FileAlreadyInUse = 0x080a,
    FileCouldNotOpenConnection = 0x080b,
    FileNoSpaceLeftOnDevice = 0x080c,
    FileExceedsFileSystemMaximumSize = 0x080d,
    FileTransferConnectionTimeout = 0x080e,
    FileConnectionLost = 0x080f,
    FileExceedsSuppliedSize = 0x0810,
    FileTransferComplete = 0x0811,
    FileTransferCanceled = 0x0812,
    FileTransferInterrupted = 0x0813,
    FileTransferServerQuotaExceeded = 0x0814,
    FileTransferClientQuotaExceeded = 0x0815,
    FileTransferReset = 0x0816,
    FileTransferLimitReached = 0x0817,
    PermissionInvalidGroupID = 0x0a00,
    PermissionDuplicateEntry = 0x0a01,
    PermissionInvalidPermID = 0x0a02,
    PermissionEmptyResult = 0x0a03,
    PermissionDefaultGroupForbidden = 0x0a04,
    PermissionInvalidSize = 0x0a05,
    PermissionInvalidValue = 0x0a06,
    PermissionsGroupNotEmpty = 0x0a07,
    PermissionsClientInsufficient = 0x0a08,
    PermissionsInsufficientGroupPower = 0x0a09,
    PermissionsInsufficientPermissionPower = 0x0a0a,
    PermissionTemplateGroupIsUsed = 0x0a0b,
    Permissions = 0x0a0c,
    MessageInvalidID = 0x0c00,
    BanInvalidID = 0x0d00,
    ConnectFailedBanned = 0x0d01,
    RenameFailedBanned = 0x0d02,
    BanFlooding = 0x0d03,
    PrivilegeKeyInvalid = 0x0f00,
    APIKeyOutOfScope = 0x1400,
    APIKeyInvalid = 0x1402,
    APIKeyInvalidID = 0x1403,
    APIKeyMissing = 0x1404,
    StreamNotFound = 0x1603,
    StreamNotParticipating = 0x1604,
    StreamAlreadyJoined = 0x1606,
    StreamJoinRequestRedacted = 0x1607,
}

impl ErrorCode {
    /// Return the numeric server error code.
    pub const fn code(self) -> u32 {
        self as u32
    }

    /// Match a numeric server error code against known variants.
    pub const fn from_code(code: u32) -> Option<Self> {
        match code {
            0x0000 => Some(Self::OK),
            0x0001 => Some(Self::Undefined),
            0x0002 => Some(Self::NotImplemented),
            0x0100 => Some(Self::CommandNotFound),
            0x0200 => Some(Self::ClientInvalidID),
            0x0201 => Some(Self::ClientNicknameInUse),
            0x0204 => Some(Self::ClientInvalidType),
            0x0205 => Some(Self::ClientAlreadySubscribed),
            0x0206 => Some(Self::ClientNotLoggedIn),
            0x0208 => Some(Self::ClientInvalidPassword),
            0x0209 => Some(Self::ClientTooManyClonesConnected),
            0x020b => Some(Self::ClientIsOnline),
            0x020c => Some(Self::ClientIsFlooding),
            0x0210 => Some(Self::ClientNotSubscribed),
            0x0300 => Some(Self::ChannelInvalidID),
            0x0302 => Some(Self::ChannelAlreadyIn),
            0x0303 => Some(Self::ChannelNameInUse),
            0x0304 => Some(Self::ChannelNotEmpty),
            0x0305 => Some(Self::ChannelCanNotDeleteDefault),
            0x0306 => Some(Self::ChannelDefaultRequirePermanent),
            0x0307 => Some(Self::ChannelInvalidFlags),
            0x0308 => Some(Self::ChannelParentNotPermanent),
            0x0309 => Some(Self::ChannelMaxClientsReached),
            0x030a => Some(Self::ChannelMaxFamilyReached),
            0x030b => Some(Self::ChannelInvalidOrder),
            0x030c => Some(Self::ChannelNoFileTransferSupported),
            0x030d => Some(Self::ChannelInvalidPassword),
            0x030e => Some(Self::ChannelIsPrivateChannel),
            0x0400 => Some(Self::ServerInvalidID),
            0x0403 => Some(Self::ServerMaxClientsReached),
            0x0404 => Some(Self::ServerInvalidPassword),
            0x040d => Some(Self::ServerVersionOutdated),
            0x0500 => Some(Self::Database),
            0x0501 => Some(Self::DatabaseEmptyResult),
            0x0502 => Some(Self::DatabaseDuplicateEntry),
            0x0503 => Some(Self::DatabaseNoModifications),
            0x0504 => Some(Self::DatabaseConstraint),
            0x0505 => Some(Self::DatabaseReinvoke),
            0x0600 => Some(Self::ParameterQuote),
            0x0601 => Some(Self::ParameterInvalidCount),
            0x0602 => Some(Self::ParameterInvalid),
            0x0603 => Some(Self::ParameterNotFound),
            0x0604 => Some(Self::ParameterConvert),
            0x0605 => Some(Self::ParameterInvalidSize),
            0x0606 => Some(Self::ParameterMissing),
            0x0607 => Some(Self::ParameterChecksum),
            0x0800 => Some(Self::FileInvalidName),
            0x0801 => Some(Self::FileInvalidPermissions),
            0x0802 => Some(Self::FileAlreadyExists),
            0x0803 => Some(Self::FileNotFound),
            0x0804 => Some(Self::FileIOError),
            0x0805 => Some(Self::FileInvalidTransferId),
            0x0806 => Some(Self::FileInvalidPath),
            0x0807 => Some(Self::FileNoFilesAvailable),
            0x0808 => Some(Self::FileOverwriteExcludesResume),
            0x0809 => Some(Self::FileInvalidSize),
            0x080a => Some(Self::FileAlreadyInUse),
            0x080b => Some(Self::FileCouldNotOpenConnection),
            0x080c => Some(Self::FileNoSpaceLeftOnDevice),
            0x080d => Some(Self::FileExceedsFileSystemMaximumSize),
            0x080e => Some(Self::FileTransferConnectionTimeout),
            0x080f => Some(Self::FileConnectionLost),
            0x0810 => Some(Self::FileExceedsSuppliedSize),
            0x0811 => Some(Self::FileTransferComplete),
            0x0812 => Some(Self::FileTransferCanceled),
            0x0813 => Some(Self::FileTransferInterrupted),
            0x0814 => Some(Self::FileTransferServerQuotaExceeded),
            0x0815 => Some(Self::FileTransferClientQuotaExceeded),
            0x0816 => Some(Self::FileTransferReset),
            0x0817 => Some(Self::FileTransferLimitReached),
            0x0a00 => Some(Self::PermissionInvalidGroupID),
            0x0a01 => Some(Self::PermissionDuplicateEntry),
            0x0a02 => Some(Self::PermissionInvalidPermID),
            0x0a03 => Some(Self::PermissionEmptyResult),
            0x0a04 => Some(Self::PermissionDefaultGroupForbidden),
            0x0a05 => Some(Self::PermissionInvalidSize),
            0x0a06 => Some(Self::PermissionInvalidValue),
            0x0a07 => Some(Self::PermissionsGroupNotEmpty),
            0x0a08 => Some(Self::PermissionsClientInsufficient),
            0x0a09 => Some(Self::PermissionsInsufficientGroupPower),
            0x0a0a => Some(Self::PermissionsInsufficientPermissionPower),
            0x0a0b => Some(Self::PermissionTemplateGroupIsUsed),
            0x0a0c => Some(Self::Permissions),
            0x0c00 => Some(Self::MessageInvalidID),
            0x0d00 => Some(Self::BanInvalidID),
            0x0d01 => Some(Self::ConnectFailedBanned),
            0x0d02 => Some(Self::RenameFailedBanned),
            0x0d03 => Some(Self::BanFlooding),
            0x0f00 => Some(Self::PrivilegeKeyInvalid),
            0x1400 => Some(Self::APIKeyOutOfScope),
            0x1402 => Some(Self::APIKeyInvalid),
            0x1403 => Some(Self::APIKeyInvalidID),
            0x1404 => Some(Self::APIKeyMissing),
            0x1603 => Some(Self::StreamNotFound),
            0x1604 => Some(Self::StreamNotParticipating),
            0x1606 => Some(Self::StreamAlreadyJoined),
            0x1607 => Some(Self::StreamJoinRequestRedacted),
            _ => None,
        }
    }

    /// Parse a decimal `id` string from a server `error` packet.
    pub fn from_id(id: &str) -> Option<Self> {
        let code = id.trim().parse::<u32>().ok()?;
        Self::from_code(code)
    }
}

impl fmt::Display for ErrorCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "0x{:04x}", self.code())
    }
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

#[derive(Debug, Clone)]
pub struct ServerError {
    pub id: String,
    pub server_message: String,
    pub extra_message: Option<String>,
}

impl fmt::Display for ServerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "TeamSpeak server error: {} (id={})",
            self.server_message, self.id
        )
    }
}

impl std::error::Error for ServerError {}

impl ServerError {
    /// Parse `id` into its numeric server error code when present and valid.
    pub fn code(&self) -> Option<u32> {
        self.id.trim().parse::<u32>().ok()
    }

    /// Match `id` against [`ErrorCode`].
    pub fn error_code(&self) -> Option<ErrorCode> {
        ErrorCode::from_id(&self.id)
    }
}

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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NotConnectedError;

impl fmt::Display for NotConnectedError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "not connected")
    }
}

impl std::error::Error for NotConnectedError {}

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
                write!(f, " for {} s", ms / 1000)?;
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

#[derive(Debug, Clone)]
pub struct FileTransferError(pub String);

impl fmt::Display for FileTransferError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for FileTransferError {}

#[derive(Debug, Clone)]
pub struct FileTransferTimeoutError;

impl fmt::Display for FileTransferTimeoutError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "timeout waiting for file transfer notification")
    }
}

impl std::error::Error for FileTransferTimeoutError {}

/// Stage of a TeamSpeak 6 S3 file transfer operation where a failure occurred.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum S3TransferStage {
    Presign,
    Upload,
    Download,
    Complete,
    List,
    Delete,
    Rename,
}

impl fmt::Display for S3TransferStage {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Presign => "presign",
            Self::Upload => "upload",
            Self::Download => "download",
            Self::Complete => "complete",
            Self::List => "list",
            Self::Delete => "delete",
            Self::Rename => "rename",
        };
        f.write_str(label)
    }
}

/// The connected server does not advertise `"s3"` in `virtualserver_capability_extensions`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3UnsupportedError {
    pub family: crate::server_info::ServerFamily,
    pub version: String,
    pub extensions: Vec<String>,
}

impl S3UnsupportedError {
    pub fn new(
        family: crate::server_info::ServerFamily,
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
            crate::server_info::ServerFamily::Ts3 => "ts3",
            crate::server_info::ServerFamily::Ts6 => "ts6",
            crate::server_info::ServerFamily::Unknown => "an unknown server",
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

/// An S3 file transfer failed on the storage HTTP request or server confirmation.
///
/// The error message and summary never expose the presigned URL.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3TransferError {
    pub message: String,
    pub stage: S3TransferStage,
    pub status: Option<u16>,
    pub code: Option<String>,
    pub body_summary: Option<String>,
}

impl S3TransferError {
    pub fn new(
        stage: S3TransferStage,
        message: impl Into<String>,
        status: Option<u16>,
        code: Option<String>,
        body_summary: Option<String>,
    ) -> Self {
        Self {
            message: message.into(),
            stage,
            status,
            code,
            body_summary,
        }
    }
}

impl fmt::Display for S3TransferError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for S3TransferError {}

#[derive(Debug, Clone)]
pub struct CryptoInitError(pub String);

impl fmt::Display for CryptoInitError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0)
    }
}

impl std::error::Error for CryptoInitError {}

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

    #[error("TeamSpeak server error: {server_message} (id={id})")]
    ServerError {
        id: String,
        server_message: String,
        extra_message: Option<String>,
    },

    #[error("command timeout: {command}")]
    CommandTimeout { command: String },

    #[error("already connecting or connected")]
    AlreadyConnected,

    #[error("not connected")]
    NotConnected,

    #[error("{0}")]
    Removed(RemovedError),

    #[error("EAX tag mismatch")]
    EaxTagMismatch,

    #[error("fake signature mismatch")]
    FakeSignatureMismatch,

    #[error("{0}")]
    FileTransfer(String),

    #[error("timeout waiting for file transfer notification")]
    FileTransferTimeout,

    #[error("{0}")]
    S3Unsupported(S3UnsupportedError),

    #[error("{0}")]
    S3Transfer(S3TransferError),

    #[error("{0}")]
    CryptoInit(String),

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
            id: e.id,
            server_message: e.server_message,
            extra_message: e.extra_message,
        }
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
    fn from(_: NotConnectedError) -> Self {
        Error::NotConnected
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
        Error::FileTransfer(e.0)
    }
}

impl From<FileTransferTimeoutError> for Error {
    fn from(_: FileTransferTimeoutError) -> Self {
        Error::FileTransferTimeout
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

impl From<CryptoInitError> for Error {
    fn from(e: CryptoInitError) -> Self {
        Error::CryptoInit(e.0)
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

impl Error {
    pub fn is_flood_error(&self) -> bool {
        matches!(self, Self::ServerError { id, .. } if id == "524")
    }

    /// Return the server error `id` string when this is [`Error::ServerError`].
    pub fn server_error_id(&self) -> Option<&str> {
        match self {
            Self::ServerError { id, .. } => Some(id.as_str()),
            _ => None,
        }
    }

    /// Return the parsed numeric server error code when this is [`Error::ServerError`].
    pub fn server_error_code(&self) -> Option<u32> {
        self.server_error_id()
            .and_then(|id| id.trim().parse::<u32>().ok())
    }

    /// Match this error's server code against [`ErrorCode`].
    pub fn error_code(&self) -> Option<ErrorCode> {
        self.server_error_id().and_then(ErrorCode::from_id)
    }

    /// Check whether this error carries the given [`ErrorCode`].
    pub fn is_server_error_code(&self, code: ErrorCode) -> bool {
        self.error_code() == Some(code)
    }

    pub(crate) fn flood_retry_delay(&self) -> Option<std::time::Duration> {
        if !self.is_flood_error() {
            return None;
        }
        let Error::ServerError {
            extra_message: Some(extra),
            ..
        } = self
        else {
            return None;
        };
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
        Some(std::time::Duration::from_millis(
            digits.parse::<u64>().ok()? * multiplier,
        ))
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
            id: "5635".to_string(),
            server_message: "not found".to_string(),
            extra_message: None,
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
            (ErrorCode::FileInvalidTransferId, 0x0805, "2053"),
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
                id: wire_id.to_string(),
                server_message: "refused".to_string(),
                extra_message: None,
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
        assert_eq!(NotConnectedError.to_string(), "not connected");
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

        let unsupported: Error =
            S3UnsupportedError::new(crate::server_info::ServerFamily::Ts3, "3.13.8", Vec::new())
                .into();
        assert!(matches!(unsupported, Error::S3Unsupported(_)));
        assert_eq!(
            unsupported.to_string(),
            "S3 file transfer needs a server that names s3 among its extensions; this is ts3 (3.13.8), which names none"
        );

        let unknown_unsupported = S3UnsupportedError::new(
            crate::server_info::ServerFamily::Unknown,
            "",
            vec!["FILETIME".to_string()],
        );
        assert_eq!(
            unknown_unsupported.to_string(),
            "S3 file transfer needs a server that names s3 among its extensions; this is an unknown server, which names FILETIME"
        );

        let transfer_err: Error = S3TransferError::new(
            S3TransferStage::Download,
            "the storage refused the download of /a.txt: HTTP 404 NoSuchKey",
            Some(404),
            Some("NoSuchKey".to_string()),
            Some("<Error><Code>NoSuchKey</Code></Error>".to_string()),
        )
        .into();
        assert!(matches!(
            transfer_err,
            Error::S3Transfer(S3TransferError {
                stage: S3TransferStage::Download,
                status: Some(404),
                ..
            })
        ));
        assert_eq!(S3TransferStage::Presign.to_string(), "presign");
        assert_eq!(S3TransferStage::Complete.to_string(), "complete");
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
            (ErrorCode::APIKeyInvalidID, 0x1403, "5123"),
            (ErrorCode::APIKeyMissing, 0x1404, "5124"),
        ];
        for (variant, hex_code, wire_id) in cases {
            assert_eq!(variant.code(), hex_code);
            assert_eq!(ErrorCode::from_id(wire_id), Some(variant));
        }

        let flood_ms = Error::ServerError {
            id: "524".into(),
            server_message: "client is flooding".into(),
            extra_message: Some("retry in 1985ms".into()),
        };
        assert_eq!(flood_wait_ms(&flood_ms), Some(1985));

        let flood_secs = Error::ServerError {
            id: "524".into(),
            server_message: "client is flooding".into(),
            extra_message: Some("please wait 4 seconds".into()),
        };
        assert_eq!(flood_wait_ms(&flood_secs), Some(4_000));
        assert_eq!(flood_wait_ms(&Error::NotConnected), None);
    }
}
