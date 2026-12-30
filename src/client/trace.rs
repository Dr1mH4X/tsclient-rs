//! Connection lifecycle trace hooks and milestone payloads
//! — mirrors `teamspeak-js/src/client/trace.ts`.

use std::collections::HashMap;
use std::fmt;
use std::time::Instant;

use crate::client::capabilities::ServerCapabilities;
use crate::client::hooks::TraceHook;
use crate::core::errors::Error;
use crate::core::types::ResolvedAddr;

/// Where a connection attempt can fail (mirrors JS `ConnectPhase`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ConnectPhase {
    /// Opening the socket, or the address was not usable once resolved.
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "open")
    )]
    Open,
    /// The handshake, from the first packet until the shared secret exists.
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "handshake")
    )]
    Handshake,
    /// After the handshake, waiting for the server to accept the client.
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "join")
    )]
    Join,
}

impl ConnectPhase {
    pub const ALL: &'static [Self] = &[Self::Open, Self::Handshake, Self::Join];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Handshake => "handshake",
            Self::Join => "join",
        }
    }
}

impl fmt::Display for ConnectPhase {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// `initserver` keys stripped before passing parameters to trace hooks.
pub(crate) const SECRET_INITSERVER_PARAMS: &[&str] = &[
    "client_server_password",
    "client_default_channel_password",
    "client_default_token",
    "client_key_offset",
];

/// Copy `params` omitting keys in [`SECRET_INITSERVER_PARAMS`].
pub(crate) fn redact_init_server_params(
    params: &HashMap<String, String>,
) -> HashMap<String, String> {
    params
        .iter()
        .filter(|(k, _)| !SECRET_INITSERVER_PARAMS.contains(&k.as_str()))
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// Address resolution is about to start.
#[derive(Debug, Clone)]
pub struct ResolveStartInfo {
    pub attempt: u32,
    pub reconnect: bool,
    pub addr: String,
}

/// Address resolution finished (or fell back to the address as given).
#[derive(Debug, Clone)]
pub struct ResolveDoneInfo {
    pub attempt: u32,
    pub reconnect: bool,
    pub addr: String,
    pub target: String,
    pub source: String,
    pub candidates: Vec<ResolvedAddr>,
    pub error: Option<Error>,
    pub duration_ms: f64,
}

/// The UDP socket is about to be opened.
#[derive(Debug, Clone)]
pub struct ConnectStartInfo {
    pub attempt: u32,
    pub reconnect: bool,
    pub target: String,
}

/// The UDP socket is open, before the first handshake packet is sent.
#[derive(Debug, Clone)]
pub struct ConnectDoneInfo {
    pub attempt: u32,
    pub reconnect: bool,
    pub target: String,
    pub local_addr: String,
    pub duration_ms: f64,
}

/// The shared secret has been derived, before `clientinit` is sent.
#[derive(Debug, Clone)]
pub struct HandshakeDoneInfo {
    pub attempt: u32,
    pub reconnect: bool,
    pub duration_ms: f64,
    pub puzzle_level: u32,
    pub puzzle_duration_ms: f64,
    pub resends: u64,
    pub server_public_key: String,
}

/// The server accepted the client (`initserver`).
#[derive(Debug, Clone)]
pub struct SessionStartInfo {
    pub attempt: u32,
    pub reconnect: bool,
    pub client_id: i32,
    pub nickname: String,
    pub talk_power: i64,
    pub init_server: HashMap<String, String>,
    pub capabilities: ServerCapabilities,
    pub duration_ms: f64,
}

/// The server's welcome sequence (`channellistfinished`) completed.
#[derive(Debug, Clone)]
pub struct WelcomeDoneInfo {
    pub attempt: u32,
    pub reconnect: bool,
    pub channel_id: u64,
    pub channels: usize,
    pub clients: usize,
    pub duration_ms: f64,
}

/// A connection attempt ended without reaching `session_start`.
#[derive(Debug, Clone)]
pub struct AttemptFailedInfo {
    pub attempt: u32,
    pub reconnect: bool,
    pub phase: ConnectPhase,
    pub error: Error,
    pub target: String,
    pub waiting_for: String,
    pub duration_ms: f64,
}

/// The reconnect loop decided to retry and is about to sleep.
#[derive(Debug, Clone)]
pub struct ReconnectScheduledInfo {
    pub attempt: u32,
    pub delay_ms: u64,
    pub cause: Error,
}

/// Explicit `disconnect()` is about to send `clientdisconnect`.
#[derive(Debug, Clone, Copy, Default)]
pub struct DisconnectStartInfo {}

/// The goodbye wait of `disconnect()` has finished.
#[derive(Debug, Clone, Copy)]
pub struct DisconnectDoneInfo {
    pub acknowledged: bool,
    pub duration_ms: f64,
}

/// A session that emitted `session_start` has ended.
#[derive(Debug, Clone)]
pub struct SessionEndInfo {
    pub attempt: u32,
    pub reconnect: bool,
    pub client_id: i32,
    pub error: Option<Error>,
    pub duration_ms: f64,
}

/// The reconnect loop ended without establishing a new session.
#[derive(Debug, Clone)]
pub struct ReconnectStoppedInfo {
    pub attempts: u32,
    pub cause: Option<Error>,
}

/// Lifecycle observation hooks passed via [`crate::ClientOptions::trace`].
#[derive(Clone, Default)]
pub struct ClientTrace {
    pub resolve_start: Option<TraceHook<ResolveStartInfo>>,
    pub resolve_done: Option<TraceHook<ResolveDoneInfo>>,
    pub connect_start: Option<TraceHook<ConnectStartInfo>>,
    pub connect_done: Option<TraceHook<ConnectDoneInfo>>,
    pub handshake_done: Option<TraceHook<HandshakeDoneInfo>>,
    pub session_start: Option<TraceHook<SessionStartInfo>>,
    pub welcome_done: Option<TraceHook<WelcomeDoneInfo>>,
    pub attempt_failed: Option<TraceHook<AttemptFailedInfo>>,
    pub disconnect_start: Option<TraceHook<DisconnectStartInfo>>,
    pub disconnect_done: Option<TraceHook<DisconnectDoneInfo>>,
    pub session_end: Option<TraceHook<SessionEndInfo>>,
    pub reconnect_scheduled: Option<TraceHook<ReconnectScheduledInfo>>,
    pub reconnect_stopped: Option<TraceHook<ReconnectStoppedInfo>>,
}

impl fmt::Debug for ClientTrace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientTrace")
            .field("resolve_start", &self.resolve_start.is_some())
            .field("resolve_done", &self.resolve_done.is_some())
            .field("connect_start", &self.connect_start.is_some())
            .field("connect_done", &self.connect_done.is_some())
            .field("handshake_done", &self.handshake_done.is_some())
            .field("session_start", &self.session_start.is_some())
            .field("welcome_done", &self.welcome_done.is_some())
            .field("attempt_failed", &self.attempt_failed.is_some())
            .field("disconnect_start", &self.disconnect_start.is_some())
            .field("disconnect_done", &self.disconnect_done.is_some())
            .field("session_end", &self.session_end.is_some())
            .field("reconnect_scheduled", &self.reconnect_scheduled.is_some())
            .field("reconnect_stopped", &self.reconnect_stopped.is_some())
            .finish()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum HandshakeStage {
    Init1,
    PuzzleSolving,
    PuzzleAnswered,
}

#[derive(Debug, Clone)]
pub(crate) struct AttemptTrace {
    pub(crate) attempt: u32,
    pub(crate) reconnect: bool,
    pub(crate) started_at: Instant,
    pub(crate) connect_started_at: Option<Instant>,
    pub(crate) phase: ConnectPhase,
    pub(crate) target: String,
    pub(crate) session_started: bool,
    pub(crate) welcome_done: bool,
    pub(crate) channels: usize,
    pub(crate) stage: HandshakeStage,
    pub(crate) init1_step: i16,
    pub(crate) failed_emitted: bool,
}

impl AttemptTrace {
    pub(crate) fn new(attempt: u32, reconnect: bool) -> Self {
        Self {
            attempt,
            reconnect,
            started_at: Instant::now(),
            connect_started_at: None,
            phase: ConnectPhase::Open,
            target: String::new(),
            session_started: false,
            welcome_done: false,
            channels: 0,
            stage: HandshakeStage::Init1,
            init1_step: -1,
            failed_emitted: false,
        }
    }

    pub(crate) fn connect_elapsed_ms(&self) -> f64 {
        self.connect_started_at
            .map_or(0.0, |t| t.elapsed().as_secs_f64() * 1000.0)
    }
}

#[derive(Debug, Clone)]
pub(crate) struct TracedSession {
    pub(crate) client_id: i32,
    pub(crate) started_at: Instant,
    pub(crate) attempt: u32,
    pub(crate) reconnect: bool,
}

pub(crate) fn describe_waiting(trace: &AttemptTrace, client_ek_pending: bool) -> String {
    match trace.phase {
        ConnectPhase::Open => {
            if trace.target.is_empty() {
                "the server address to resolve".to_string()
            } else {
                "the connection to open".to_string()
            }
        }
        ConnectPhase::Join => {
            if client_ek_pending {
                "the server's answer to clientek".to_string()
            } else {
                "the server's answer to clientinit".to_string()
            }
        }
        ConnectPhase::Handshake => match trace.stage {
            HandshakeStage::PuzzleSolving => "the RSA puzzle to be solved".to_string(),
            HandshakeStage::PuzzleAnswered => "the server's answer to the RSA puzzle".to_string(),
            HandshakeStage::Init1 => {
                if trace.init1_step < 0 {
                    "the server's first answer to init1".to_string()
                } else {
                    format!("the server's init1 step after step {}", trace.init1_step)
                }
            }
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_secret_initserver_parameters() {
        let mut params = HashMap::new();
        params.insert("aclid".to_string(), "7".to_string());
        params.insert("client_server_password".to_string(), "hash1".to_string());
        params.insert(
            "client_default_channel_password".to_string(),
            "hash2".to_string(),
        );
        params.insert("client_default_token".to_string(), "tok".to_string());
        params.insert("client_key_offset".to_string(), "12345".to_string());
        params.insert("virtualserver_name".to_string(), "TS".to_string());

        let safe = redact_init_server_params(&params);
        assert_eq!(safe.get("aclid").map(String::as_str), Some("7"));
        assert_eq!(
            safe.get("virtualserver_name").map(String::as_str),
            Some("TS")
        );
        for key in SECRET_INITSERVER_PARAMS {
            assert!(!safe.contains_key(*key));
        }
    }

    #[test]
    fn describe_waiting_matches_phase_and_stage() {
        let mut t = AttemptTrace::new(1, false);
        assert_eq!(describe_waiting(&t, false), "the server address to resolve");
        t.target = "127.0.0.1:9987".into();
        assert_eq!(describe_waiting(&t, false), "the connection to open");
        t.phase = ConnectPhase::Handshake;
        assert_eq!(
            describe_waiting(&t, false),
            "the server's first answer to init1"
        );
        t.init1_step = 2;
        assert_eq!(
            describe_waiting(&t, false),
            "the server's init1 step after step 2"
        );
        t.stage = HandshakeStage::PuzzleSolving;
        assert_eq!(describe_waiting(&t, false), "the RSA puzzle to be solved");
        t.stage = HandshakeStage::PuzzleAnswered;
        assert_eq!(
            describe_waiting(&t, false),
            "the server's answer to the RSA puzzle"
        );
        t.phase = ConnectPhase::Join;
        assert_eq!(
            describe_waiting(&t, true),
            "the server's answer to clientek"
        );
        assert_eq!(
            describe_waiting(&t, false),
            "the server's answer to clientinit"
        );
    }
}
