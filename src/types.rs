use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;

use crate::errors::Error;

// ---- Branded primitive types -------------------------------------------------

#[derive(Debug, Clone)]
pub struct EscapedString(pub String);

/// Reason code for [`client_kick`](crate::clientKick).
///
/// - `Channel` — remove the client from the current channel only (reasonid=4).
/// - `Server` — kick the client from the entire server (reasonid=5).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KickReason {
    Channel = 4,
    Server = 5,
}

impl From<KickReason> for i32 {
    fn from(r: KickReason) -> Self {
        r as i32
    }
}

/// Target destination for [`send_plugin_command`](crate::sendPluginCommand).
///
/// Matches TeamSpeak 3 / 6 wire targetmode:
/// - `CurrentChannel` (0): broadcast to clients in sender's channel, including sender.
/// - `Server` (1): broadcast to every client on the server, including sender.
/// - `Client` (2): send private plugin command to a specific client.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PluginCommandTarget {
    CurrentChannel = 0,
    Server = 1,
    Client = 2,
}

impl From<PluginCommandTarget> for i32 {
    fn from(t: PluginCommandTarget) -> Self {
        t as i32
    }
}

// ---- Event data structs ------------------------------------------------------

#[derive(Debug, Clone)]
pub struct TextMessage {
    pub invoker_name: String,
    pub invoker_uid: String,
    pub message: String,
    pub invoker_groups: Vec<String>,
    pub target_mode: i32,
    pub target_id: u64,
    pub invoker_id: i32,
}

#[derive(Debug, Clone)]
pub struct ClientMovedEvent {
    pub invoker_name: String,
    pub invoker_uid: String,
    pub target_channel_id: u64,
    pub reason_id: i32,
    pub id: i32,
    pub invoker_id: i32,
}

#[derive(Debug, Clone)]
pub struct ClientLeftViewEvent {
    pub reason_msg: String,
    pub reason_id: i32,
    pub id: i32,
    pub target_id: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientInfo {
    pub nickname: String,
    pub uid: String,
    pub server_groups: Vec<String>,
    pub channel_id: u64,
    pub r#type: i32,
    pub id: i32,
    /// Whether the client is marked away (`client_away`); `None` when the row
    /// did not carry the flag, which is not the same as not being away.
    pub away: Option<bool>,
    pub away_message: Option<String>,
    /// Whether the client's microphone is muted (`client_input_muted`).
    pub input_muted: Option<bool>,
    /// Whether the client's speakers are muted (`client_output_muted`).
    pub output_muted: Option<bool>,
    /// Whether the client speaks as channel commander
    /// (`client_is_channel_commander`).
    pub channel_commander: Option<bool>,
    /// Whether the client is currently sharing a stream (`client_is_streaming`);
    /// `None` when the row omitted the flag, distinct from an explicit `Some(false)`.
    pub is_streaming: Option<bool>,
    /// Client's avatar MD5 hash (`client_flag_avatar`); `None` when absent or empty.
    pub avatar_hash: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelInfo {
    pub name: String,
    pub description: String,
    pub id: u64,
    pub parent_id: u64,
    pub order: u64,
    /// Whether joining requires a password. The password itself is never exposed.
    pub password_protected: Option<bool>,
    pub max_clients: Option<u16>,
    pub max_clients_limited: Option<bool>,
    pub codec: Option<i32>,
    /// 服务器自定义图标的无符号 32 位 id；缺失与明确的 0 分别保留。
    pub icon_id: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerInfo {
    pub name: String,
    pub unique_identifier: String,
    pub welcome_message: String,
    /// 服务器自定义图标的无符号 32 位 id；缺失或非法为 `None`，明确为 `0` 时保留 `Some(0)`。
    pub icon_id: Option<u32>,
    pub max_clients: Option<u32>,
    pub hostbanner_gfx_url: Option<String>,
    pub platform: String,
    pub version: String,
    /// Comma-separated protocol extensions reported in `virtualserver_capability_extensions`,
    /// trimmed, non-empty, and deduplicated in server order.
    pub extensions: Vec<String>,
    pub raw: HashMap<String, String>,
}

impl ServerInfo {
    /// 读取原始 `virtualserver_*` 属性值。
    pub fn get_raw(&self, key: &str) -> Option<&str> {
        self.raw.get(key).map(String::as_str)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerEditedEvent {
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
    pub changes: HashMap<String, String>,
}

/// A channel being created (`notifychannelcreated`) — mirrors JS `ChannelCreatedEvent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelCreatedEvent {
    /// The new channel.
    pub channel_id: u64,
    /// The channel it sits under, or 0 at the top level.
    pub parent_id: u64,
    /// The new channel: the server's defaults for a new channel with the
    /// notification over them, since the server sends only the properties
    /// that differ from those defaults (JS `CREATED_CHANNEL_DEFAULTS`). The
    /// description is never sent; `ChannelDescriptionChanged` follows when
    /// there is one. `parent_id`/`order` are as the server sent them; the
    /// directory may place it differently when it cannot follow them.
    pub channel: ChannelInfo,
    /// The `channel_*` properties the server sent, by wire name.
    pub changes: HashMap<String, String>,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
}

/// A channel's properties being edited (`notifychanneledited`) — mirrors JS
/// `ChannelEditedEvent`. The server's answer to `channelgetdescription`
/// (reason 9 without an invoker) is not an edit and is not delivered here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelEditedEvent {
    /// The channel that changed.
    pub channel_id: u64,
    /// Why it changed (`reasonid`); 10 for an edit.
    pub reason_id: i32,
    /// Only the `channel_*` properties the notification carried, by wire name.
    /// A description change is reported by `ChannelDescriptionChanged` instead.
    pub changes: HashMap<String, String>,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
}

/// A channel being moved under another channel or reordered
/// (`notifychannelmoved`) — mirrors JS `ChannelMovedEvent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelMovedEvent {
    /// The channel that moved.
    pub channel_id: u64,
    /// The channel it now sits under, or 0 at the top level.
    pub parent_id: u64,
    /// The sibling it now sorts after, or 0 for first.
    pub order: u64,
    /// Why it moved (`reasonid`).
    pub reason_id: i32,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
}

/// A channel being deleted (`notifychanneldeleted`) — mirrors JS
/// `ChannelDeletedEvent`. An expired temporary channel names the server as
/// invoker (id 0).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelDeletedEvent {
    /// The channel that was deleted.
    pub channel_id: u64,
    /// The channel as the live directory held it just before the deletion;
    /// `None` when the directory did not hold it or was not ready yet.
    pub previous: Option<ChannelInfo>,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
}

/// A channel's description changing (`notifychanneldescriptionchanged`). The
/// new text is not carried; fetch it with `get_channel_description`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelDescriptionChangedEvent {
    pub channel_id: u64,
}

/// A channel's password being set, changed or removed
/// (`notifychannelpasswordchanged`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelPasswordChangedEvent {
    pub channel_id: u64,
}

/// This client being subscribed to a channel (`notifychannelsubscribed`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelSubscribedEvent {
    pub channel_id: u64,
}

/// This client no longer being subscribed to a channel
/// (`notifychannelunsubscribed`). The server does not announce that the
/// clients in the channel left view, so the directory drops them (all but
/// this client) before the event is delivered, as the JS client does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelUnsubscribedEvent {
    pub channel_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectorySnapshot {
    pub channels: Vec<ChannelInfo>,
    pub clients: Vec<ClientInfo>,
    /// Whether a directory row or update was rejected by the cache limits.
    pub truncated: bool,
}

#[derive(Debug, Clone)]
pub struct FileUploadInfo {
    pub file_transfer_key: String,
    pub seek_position: u64,
    pub client_file_transfer_id: i32,
    pub server_file_transfer_id: i32,
    pub port: i32,
}

#[derive(Debug, Clone)]
pub struct FileDownloadInfo {
    pub file_transfer_key: String,
    pub size: u64,
    pub client_file_transfer_id: i32,
    pub server_file_transfer_id: i32,
    pub port: i32,
}

#[derive(Debug, Clone)]
pub struct FileTransferStatusInfo {
    pub message: String,
    pub status: i32,
    pub client_file_transfer_id: i32,
}

#[derive(Debug, Clone)]
pub struct PokeEvent {
    pub invoker_name: String,
    pub invoker_uid: String,
    pub invoker_id: i32,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct VoiceData {
    pub client_id: i32,
    pub codec: i32,
    pub data: Bytes,
    pub seq: u16,
    pub whisper: bool,
    pub received_at: std::time::Instant,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginCommandEvent {
    pub name: String,
    pub data: String,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
}

// ---- Event enum (replaces TS EventMap mapped type) --------------------------

#[derive(Debug, Clone)]
pub enum Event {
    TextMessage(TextMessage),
    ClientEnter(ClientInfo),
    ClientUpdated(ClientInfo),
    ClientLeave(ClientLeftViewEvent),
    ClientMoved(ClientMovedEvent),
    DirectorySnapshot(DirectorySnapshot),
    ServerInfoUpdated(ServerInfo),
    ServerEdited(ServerEditedEvent),
    ChannelCreated(ChannelCreatedEvent),
    ChannelEdited(ChannelEditedEvent),
    ChannelMoved(ChannelMovedEvent),
    ChannelDeleted(ChannelDeletedEvent),
    ChannelDescriptionChanged(ChannelDescriptionChangedEvent),
    ChannelPasswordChanged(ChannelPasswordChangedEvent),
    ChannelSubscribed(ChannelSubscribedEvent),
    ChannelUnsubscribed(ChannelUnsubscribedEvent),
    Poked(PokeEvent),
    OwnPermissionsChanged,
    VoiceData(VoiceData),
    Connected,
    Disconnected(Option<Error>),
    Kicked(String),
    PluginCommand(PluginCommandEvent),
    RawNotification {
        name: String,
        items: Vec<HashMap<String, String>>,
    },
    NotificationOverflow {
        queue: String,
    },
}

// ---- Client state -----------------------------------------------------------

#[derive(Debug, Clone, Copy)]
pub struct ClientState {
    pub status: ClientStatus,
    pub clid: i32,
}

// ---- Client status -----------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ClientStatus {
    Disconnected = 0,
    Connecting = 1,
    Connected = 2,
}

// ---- Middleware types --------------------------------------------------------

pub type CommandHandler =
    Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<(), Error>> + Send>> + Send + Sync>;

pub trait CommandMiddleware: Send + Sync {
    fn wrap(&self, next: CommandHandler) -> CommandHandler;
}

pub type EventHandler = Arc<dyn Fn(Event) + Send + Sync>;

pub trait EventMiddleware: Send + Sync {
    fn wrap(&self, next: EventHandler) -> EventHandler;
}

// ---- Logger ------------------------------------------------------------------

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

// ---- Resolved address (from discovery) --------------------------------------

#[derive(Debug, Clone)]
pub struct ResolvedAddr {
    pub addr: String,
    pub source: String,
    pub expiry: std::time::Instant,
}

// ---- AbortSignal (TS AbortSignal equivalent) --------------------------------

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

// ---- AddrResolver -----------------------------------------------------------

#[async_trait::async_trait]
pub trait AddrResolver: Send + Sync {
    async fn resolve(
        &self,
        addr: &str,
        signal: Option<&AbortSignal>,
    ) -> Result<Vec<ResolvedAddr>, Error>;
}

// ---- ClientOptions ----------------------------------------------------------

pub struct ClientOptions {
    pub logger: Arc<dyn Logger>,
    pub resolver: Option<Box<dyn AddrResolver>>,
    pub command_middleware: Vec<Box<dyn CommandMiddleware>>,
    pub event_middleware: Vec<Box<dyn EventMiddleware>>,
    pub server_password: Option<String>,
    pub default_channel: Option<String>,
    pub default_channel_password: Option<String>,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            logger: Arc::new(NoopLogger),
            resolver: None,
            command_middleware: Vec::new(),
            event_middleware: Vec::new(),
            server_password: None,
            default_channel: None,
            default_channel_password: None,
        }
    }
}
