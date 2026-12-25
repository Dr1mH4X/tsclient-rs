//! Client configuration, reconnect options, middleware traits, logger, resolver, and abort signal.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::errors::Error;

use super::events::Event;

pub type CommandHandler =
    Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send>> + Send + Sync>;

pub trait CommandMiddleware: Send + Sync {
    fn wrap(&self, next: CommandHandler) -> CommandHandler;
}

pub type EventHandler = Arc<dyn Fn(Event) + Send + Sync>;

pub trait EventMiddleware: Send + Sync {
    fn wrap(&self, next: EventHandler) -> EventHandler;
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

impl Logger for ConsoleLogger {
    fn debug(&self, msg: &str, _args: &[&dyn std::fmt::Display]) {
        tracing::debug!("{msg}");
    }
    fn info(&self, msg: &str, _args: &[&dyn std::fmt::Display]) {
        tracing::info!("{msg}");
    }
    fn warn(&self, msg: &str, _args: &[&dyn std::fmt::Display]) {
        tracing::warn!("{msg}");
    }
    fn error(&self, msg: &str, _args: &[&dyn std::fmt::Display]) {
        tracing::error!("{msg}");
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
}

impl AbortSignal {
    pub fn new() -> Self {
        let (tx, rx) = tokio::sync::watch::channel(false);
        Self { tx, rx }
    }

    pub fn is_aborted(&self) -> bool {
        *self.rx.borrow()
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
    /// Optional custom retry predicate `(error, attempt_1_based) -> bool`; defaults to [`crate::default_client_should_retry`].
    pub should_retry: Option<ShouldRetryFn>,
}

impl Default for ReconnectOptions {
    fn default() -> Self {
        Self {
            initial_delay_ms: crate::reconnect::DEFAULT_RECONNECT_INITIAL_DELAY_MS,
            max_delay_ms: crate::reconnect::DEFAULT_RECONNECT_MAX_DELAY_MS,
            factor: crate::reconnect::DEFAULT_RECONNECT_FACTOR,
            jitter: crate::reconnect::DEFAULT_RECONNECT_JITTER,
            max_attempts: crate::reconnect::DEFAULT_RECONNECT_MAX_ATTEMPTS,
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
            .field("should_retry", &self.should_retry.as_ref().map(|_| "<fn>"))
            .finish()
    }
}

pub struct ClientOptions {
    pub logger: Arc<dyn Logger>,
    pub resolver: Option<Box<dyn AddrResolver>>,
    /// Optional built-in auto-reconnect config; defaults to `None` (off, single connection).
    pub reconnect: Option<ReconnectOptions>,
    pub command_middleware: Vec<Box<dyn CommandMiddleware>>,
    pub event_middleware: Vec<Box<dyn EventMiddleware>>,
    pub server_password: Option<String>,
    pub default_channel: Option<String>,
    pub default_channel_password: Option<String>,
    /// One-shot privilege key for this connection (`client_default_token`); cleared after the first `clientinit` and not sent on reconnect.
    pub privilege_key: Option<String>,
    /// Extra connection metadata (`client_meta_data`); sent on every reconnect.
    pub meta_data: Option<String>,
    /// Overrides `client_version` in `clientinit`; `None` or empty uses the built-in default.
    pub version: Option<String>,
    /// Overrides `client_platform` in `clientinit`; `None` or empty uses the built-in default.
    pub platform: Option<String>,
    /// Overrides `client_version_sign` in `clientinit`; `None` or empty uses the built-in default.
    pub version_sign: Option<String>,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            logger: Arc::new(NoopLogger),
            resolver: None,
            reconnect: None,
            command_middleware: Vec::new(),
            event_middleware: Vec::new(),
            server_password: None,
            default_channel: None,
            default_channel_password: None,
            privilege_key: None,
            meta_data: None,
            version: None,
            platform: None,
            version_sign: None,
        }
    }
}
