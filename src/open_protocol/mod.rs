//! OpenProtocol (`v1`) support module (requires the `open-protocol` feature).
//!
//! Two layers:
//! - An IO-free core ([`OpenProtocolEngine`], codec, and limiter) that fits a single-threaded actor;
//! - An async managed layer ([`OpenProtocolHandle`]) that mounts on a `Client` in one line and handles send/receive, flood control, and cross-channel discovery.

mod codec;
mod engine;
mod limiter;
mod service;
mod types;

pub use codec::{
    InboundMessage, encode_panel_ack, encode_panel_req, fits_wire_budget, parse_inbound_message,
    sanitize_bot_command_list, sanitize_bot_commands, sanitize_command_prefix, sanitize_identity,
    sanitize_panel_title, sanitize_panel_url, sanitize_web_panel, wire_command_len,
};
pub use engine::OpenProtocolEngine;
pub use limiter::{
    AckRateLimiter, AnnounceAttemptMode, AnnounceDecision, AnnounceState, InflightCommands,
    ProbeQueue, QueryRateLimiter,
};
pub use service::OpenProtocolHandle;
pub use types::{
    ACK_GLOBAL_BURST, ACK_GLOBAL_RATE_PER_SEC, ANNOUNCE_ACK_COOLDOWN, BotCommand, BotCommandList,
    CAP_CHAT_SLASH_COMMANDS, CAP_UI_WEB_PANEL, COMMANDS_ACK_COOLDOWN, COMMANDS_PLUGIN, ClientKind,
    CooldownAction, DEFAULT_COMMANDS_FETCH_TTL, DEFAULT_MAX_AUTO_DISCOVER_PEERS,
    DEFAULT_PANEL_FETCH_TTL, DEFAULT_PROBE_INITIAL_DELAY, DEFAULT_PROBE_INTERVAL,
    DEFAULT_QUERY_COOLDOWN, EngineEffects, IDENTITY_PLUGIN, MAX_BOT_COMMANDS, MAX_CAPABILITIES,
    MAX_COMMAND_ARGS_CHARS, MAX_COMMAND_DESC_CHARS, MAX_COMMAND_NAME_CHARS,
    MAX_COMMAND_PREFIX_CHARS, MAX_IDENTITY_FIELD_CHARS, MAX_PANEL_TITLE_CHARS, MAX_PANEL_URL_CHARS,
    MAX_PAYLOAD_BYTES, OpenProtocolConfig, OpenProtocolEvent, OutboundPluginCommand,
    PANEL_ACK_COOLDOWN, PANEL_PLUGIN, PROTOCOL_VERSION, PeerIdentity, QUERY_ACK_COOLDOWN,
    SELF_ANNOUNCE_DEBOUNCE, SELF_ANNOUNCE_RETRY_DELAY, SendOutcome, SendReceipt, TimerRequest,
    TimerToken, WebPanelInfo,
};
