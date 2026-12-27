//! Client configuration, reconnect options, middleware traits, logger, resolver, and abort signal.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use parking_lot::Mutex;

use crate::core::command::request::{CommandLine, CommandOptions, CommandRequest, LineOptions};
use crate::core::errors::Error;
use crate::core::reconnect::PartialBackoffPolicy;

use super::events::Event;

/// Legacy raw-string command handler (kept for backward compatibility).
pub type CommandHandler =
    Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send>> + Send + Sync>;

/// Legacy raw-string command middleware (kept for backward compatibility).
pub trait CommandMiddleware: Send + Sync {
    fn wrap(&self, next: CommandHandler) -> CommandHandler;
}

/// Typed `CommandRequest` handler returning parsed response rows, matching JS `CommandExecutor["send"]`.
pub type TypedCommandHandler = Arc<
    dyn Fn(
            CommandRequest,
            Option<CommandOptions>,
        )
            -> Pin<Box<dyn Future<Output = Result<Vec<HashMap<String, String>>, Error>> + Send>>
        + Send
        + Sync,
>;

/// Typed command middleware wrapping [`TypedCommandHandler`], matching JS `CommandMiddleware`.
pub trait TypedCommandMiddleware: Send + Sync {
    fn wrap(&self, next: TypedCommandHandler) -> TypedCommandHandler;
}

/// Encoded wire-line sender returning parsed response rows, matching JS `LineSender`.
pub type LineSender = Arc<
    dyn Fn(
            CommandLine,
            LineOptions,
        )
            -> Pin<Box<dyn Future<Output = Result<Vec<HashMap<String, String>>, Error>> + Send>>
        + Send
        + Sync,
>;

/// Encoded-line middleware wrapping [`LineSender`], matching JS `LineMiddleware`.
pub trait LineMiddleware: Send + Sync {
    fn wrap(&self, next: LineSender) -> LineSender;
}

pub type EventHandler = Arc<dyn Fn(Event) + Send + Sync>;

pub trait EventMiddleware: Send + Sync {
    fn wrap(&self, next: EventHandler) -> EventHandler;
}

/// Client version identity sent in `clientinit`, mirroring JS `ClientVersion`.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientVersion {
    pub platform: &'static str,
    pub version: &'static str,
    pub sign: &'static str,
}

/// Owned variant of [`ClientVersion`] for runtime-constructed version descriptors.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct OwnedClientVersion {
    pub platform: String,
    pub version: String,
    pub sign: String,
}

impl From<ClientVersion> for OwnedClientVersion {
    fn from(v: ClientVersion) -> Self {
        Self {
            platform: v.platform.to_string(),
            version: v.version.to_string(),
            sign: v.sign.to_string(),
        }
    }
}

impl From<&ClientVersion> for OwnedClientVersion {
    fn from(v: &ClientVersion) -> Self {
        Self {
            platform: v.platform.to_string(),
            version: v.version.to_string(),
            sign: v.sign.to_string(),
        }
    }
}

pub trait Logger: Send + Sync {
    fn debug(&self, msg: &str, args: &[&dyn std::fmt::Display]);
    fn info(&self, msg: &str, args: &[&dyn std::fmt::Display]);
    fn warn(&self, msg: &str, args: &[&dyn std::fmt::Display]);
    fn error(&self, msg: &str, args: &[&dyn std::fmt::Display]);
}

pub struct NoopLogger;

impl Logger for NoopLogger {
    fn debug(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
    fn info(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
    fn warn(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
    fn error(&self, _msg: &str, _args: &[&dyn std::fmt::Display]) {}
}

pub struct ConsoleLogger;

fn format_log_message(msg: &str, args: &[&dyn std::fmt::Display]) -> String {
    if args.is_empty() {
        return msg.to_string();
    }
    let mut out = String::from(msg);
    for arg in args {
        out.push(' ');
        out.push_str(&arg.to_string());
    }
    out
}

impl Logger for ConsoleLogger {
    fn debug(&self, msg: &str, args: &[&dyn std::fmt::Display]) {
        let formatted = format_log_message(msg, args);
        tracing::debug!("{formatted}");
    }
    fn info(&self, msg: &str, args: &[&dyn std::fmt::Display]) {
        let formatted = format_log_message(msg, args);
        tracing::info!("{formatted}");
    }
    fn warn(&self, msg: &str, args: &[&dyn std::fmt::Display]) {
        let formatted = format_log_message(msg, args);
        tracing::warn!("{formatted}");
    }
    fn error(&self, msg: &str, args: &[&dyn std::fmt::Display]) {
        let formatted = format_log_message(msg, args);
        tracing::error!("{formatted}");
    }
}

/// How an address was resolved, mirroring JS `ResolveSource`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ResolveSource {
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "SRV")
    )]
    SRV,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "TSDNS-SRV")
    )]
    TSDNSSRV,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "TSDNS-Direct")
    )]
    TSDNSDirect,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "Direct")
    )]
    Direct,
}

impl ResolveSource {
    pub const ALL: &'static [Self] = &[Self::SRV, Self::TSDNSSRV, Self::TSDNSDirect, Self::Direct];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SRV => "SRV",
            Self::TSDNSSRV => "TSDNS-SRV",
            Self::TSDNSDirect => "TSDNS-Direct",
            Self::Direct => "Direct",
        }
    }

    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "SRV" => Some(Self::SRV),
            "TSDNS-SRV" => Some(Self::TSDNSSRV),
            "TSDNS-Direct" => Some(Self::TSDNSDirect),
            "Direct" => Some(Self::Direct),
            _ => None,
        }
    }
}

impl fmt::Display for ResolveSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone)]
pub struct ResolvedAddr {
    pub addr: String,
    pub source: String,
    pub expiry: std::time::Instant,
}

#[derive(Debug, Clone)]
pub struct AbortSignal {
    tx: tokio::sync::watch::Sender<bool>,
    rx: tokio::sync::watch::Receiver<bool>,
    reason: Arc<Mutex<Option<String>>>,
}

impl Default for AbortSignal {
    fn default() -> Self {
        Self::new()
    }
}

impl AbortSignal {
    pub fn new() -> Self {
        let (tx, rx) = tokio::sync::watch::channel(false);
        Self {
            tx,
            rx,
            reason: Arc::new(Mutex::new(None)),
        }
    }

    pub fn is_aborted(&self) -> bool {
        *self.rx.borrow()
    }

    /// Return the abort reason if aborted with an explicit reason.
    pub fn reason(&self) -> Option<String> {
        self.reason.lock().clone()
    }

    pub async fn wait_for_abort(&self) {
        let mut rx = self.rx.clone();
        if *rx.borrow() {
            return;
        }
        let _ = rx.changed().await;
    }

    pub fn abort(&self) {
        let _ = self.tx.send(true);
    }

    /// Abort the signal and attach an explicit reason string.
    pub fn abort_with_reason(&self, reason: impl Into<String>) {
        let mut guard = self.reason.lock();
        if guard.is_none() {
            *guard = Some(reason.into());
        }
        drop(guard);
        let _ = self.tx.send(true);
    }
}

#[async_trait::async_trait]
pub trait AddrResolver: Send + Sync {
    async fn resolve(
        &self,
        addr: &str,
        signal: Option<&AbortSignal>,
    ) -> Result<Vec<ResolvedAddr>, Error>;
}

/// Custom reconnect retry predicate: `(error, attempt_1_based) -> should_retry`.
pub type ShouldRetryFn = Arc<dyn Fn(&Error, u32) -> bool + Send + Sync>;

/// Backoff and retry configuration for automatic reconnection after an established session drops.
///
/// Mirrors `teamspeak-js`'s `ReconnectOptions` + `BackoffPolicy`:
/// default is 1s initial delay, 2.0x factor, 60s max delay, 0.2 jitter, unlimited attempts (`0`).
#[derive(Clone)]
pub struct ReconnectOptions {
    /// Delay before the first retry attempt in milliseconds (must be > 0). Default: `1_000`.
    pub initial_delay_ms: u64,
    /// Ceiling for backoff delay in milliseconds (must be >= `initial_delay_ms`). Default: `60_000`.
    pub max_delay_ms: u64,
    /// Exponential backoff multiplier applied after each failed attempt (must be finite and >= 1.0). Default: `2.0`.
    pub factor: f64,
    /// Fraction of the computed delay to randomize (`<= 1.0`; `<= 0.0` disables jitter). Default: `0.2`.
    pub jitter: f64,
    /// Maximum consecutive reconnect attempts (`0` means never give up). Default: `0`.
    pub max_attempts: u32,
    /// Optional JS-style partial backoff policy; when `Some`, overrides the flat delay fields above.
    pub backoff: Option<PartialBackoffPolicy>,
    /// Optional custom retry predicate `(error, attempt_1_based) -> bool`; defaults to [`crate::default_client_should_retry`].
    pub should_retry: Option<ShouldRetryFn>,
}

impl Default for ReconnectOptions {
    fn default() -> Self {
        Self {
            initial_delay_ms: crate::core::reconnect::DEFAULT_RECONNECT_INITIAL_DELAY_MS,
            max_delay_ms: crate::core::reconnect::DEFAULT_RECONNECT_MAX_DELAY_MS,
            factor: crate::core::reconnect::DEFAULT_RECONNECT_FACTOR,
            jitter: crate::core::reconnect::DEFAULT_RECONNECT_JITTER,
            max_attempts: crate::core::reconnect::DEFAULT_RECONNECT_MAX_ATTEMPTS,
            backoff: None,
            should_retry: None,
        }
    }
}

impl std::fmt::Debug for ReconnectOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReconnectOptions")
            .field("initial_delay_ms", &self.initial_delay_ms)
            .field("max_delay_ms", &self.max_delay_ms)
            .field("factor", &self.factor)
            .field("jitter", &self.jitter)
            .field("max_attempts", &self.max_attempts)
            .field("backoff", &self.backoff)
            .field("should_retry", &self.should_retry.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

/// Options for [`crate::Client::disconnect_with_options`] (mirrors JS `Client.disconnect` options).
#[derive(Debug, Clone, Default)]
pub struct DisconnectOptions {
    /// Reason message shown to other clients (`reasonmsg` with `reasonid=8`). Default: `"Shutdown"`.
    pub reason_message: Option<String>,
    /// Optional abort signal cutting the 1-second goodbye wait short.
    pub signal: Option<AbortSignal>,
}

pub struct ClientOptions {
    pub logger: Arc<dyn Logger>,
    /// Optional custom UDP socket factory (mirrors JS `ClientOptions.socketFactory`).
    pub socket_factory: Option<crate::client::transport::SocketFactory>,
    pub resolver: Option<Box<dyn AddrResolver>>,
    /// Optional built-in auto-reconnect config; defaults to `None` (off, single connection).
    pub reconnect: Option<ReconnectOptions>,
    /// Optional lifecycle trace hooks (mirrors JS `ClientOptions.trace`).
    pub trace: Option<crate::client::trace::ClientTrace>,
    /// Legacy raw-string command middlewares.
    pub command_middleware: Vec<Box<dyn CommandMiddleware>>,
    /// Typed `CommandRequest` middlewares, matching JS `ClientOptions.commandMiddleware`.
    pub typed_command_middleware: Vec<Box<dyn TypedCommandMiddleware>>,
    /// Encoded-line middlewares, matching JS `ClientOptions.lineMiddleware`.
    pub line_middleware: Vec<Box<dyn LineMiddleware>>,
    pub event_middleware: Vec<Box<dyn EventMiddleware>>,
    pub server_password: Option<String>,
    pub default_channel: Option<String>,
    pub default_channel_password: Option<String>,
    /// One-shot privilege key for this connection (`client_default_token`); cleared after the first `clientinit` and not sent on reconnect.
    pub privilege_key: Option<String>,
    /// Extra connection metadata (`client_meta_data`); sent on every reconnect.
    pub meta_data: Option<String>,
    /// Structured client version identity (`platform`, `version`, `sign`), matching JS `ClientOptions.version`.
    pub client_version: Option<OwnedClientVersion>,
    /// Overrides `client_version` in `clientinit`; `None` or empty uses the built-in default.
    pub version: Option<String>,
    /// Overrides `client_platform` in `clientinit`; `None` or empty uses the built-in default.
    pub platform: Option<String>,
    /// Overrides `client_version_sign` in `clientinit`; `None` or empty uses the built-in default.
    pub version_sign: Option<String>,
    /// Opt-in TeamSpeak Server Nickname resolution (`named.myteamspeak.com`); defaults to `false`.
    pub nickname_lookup: bool,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            logger: Arc::new(NoopLogger),
            socket_factory: None,
            resolver: None,
            reconnect: None,
            trace: None,
            command_middleware: Vec::new(),
            typed_command_middleware: Vec::new(),
            line_middleware: Vec::new(),
            event_middleware: Vec::new(),
            server_password: None,
            default_channel: None,
            default_channel_password: None,
            privilege_key: None,
            meta_data: None,
            client_version: None,
            version: None,
            platform: None,
            version_sign: None,
            nickname_lookup: false,
        }
    }
}
