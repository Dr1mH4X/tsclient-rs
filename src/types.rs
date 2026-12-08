use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;

use crate::errors::Error;

// ---- Branded primitive types -------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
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

// ---- View lifecycle & Patch --------------------------------------------------

/// 视图状态机，对应 JS `ViewStatus`。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ViewStatus {
    #[default]
    Empty,
    Loading,
    Live,
    Stale,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewReadyEvent {
    pub revision: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewChangedEvent {
    pub revision: u64,
}

/// 三态差量补丁：区分未变更、显式清空（如 `icon_id=0` / `avatar=""`）与设置新值。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub enum Patch<T> {
    #[default]
    Unchanged,
    Clear,
    Set(T),
}

impl<T> Patch<T> {
    pub fn is_unchanged(&self) -> bool {
        matches!(self, Self::Unchanged)
    }

    pub fn is_changed(&self) -> bool {
        !self.is_unchanged()
    }

    pub fn is_clear(&self) -> bool {
        matches!(self, Self::Clear)
    }

    pub fn value(&self) -> Option<&T> {
        match self {
            Self::Set(v) => Some(v),
            Self::Unchanged | Self::Clear => None,
        }
    }

    pub fn apply_to(&self, target: &mut Option<T>) -> bool
    where
        T: Clone + PartialEq,
    {
        match self {
            Self::Unchanged => false,
            Self::Clear => target.take().is_some(),
            Self::Set(v) => {
                if target.as_ref() == Some(v) {
                    false
                } else {
                    *target = Some(v.clone());
                    true
                }
            }
        }
    }
}

// ---- Event data structs ------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TextMessage {
    pub invoker_name: String,
    pub invoker_uid: String,
    pub message: String,
    pub invoker_groups: Option<Vec<u64>>,
    pub target_mode: i32,
    pub target_id: u64,
    pub invoker_id: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientMovedEvent {
    pub invoker_name: String,
    pub invoker_uid: String,
    pub target_channel_id: u64,
    pub from_channel_id: Option<u64>,
    pub reason_id: i32,
    pub reason_msg: String,
    pub id: i32,
    pub invoker_id: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientLeftViewEvent {
    pub reason_msg: String,
    pub reason_id: i32,
    pub id: i32,
    pub from_channel_id: Option<u64>,
    pub target_channel_id: Option<u64>,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
    pub ban_duration_ms: Option<u64>,
    pub previous: Option<ClientInfo>,
}

/// 本端被踢出频道、踢出服务器或被封禁，对应 JS `KickedEvent`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KickedEvent {
    pub reason_id: i32,
    pub reason_msg: String,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
    pub ban_duration_ms: Option<u64>,
}

/// 在线客户端完整记录，对齐 JS `ClientEntry`。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ClientInfo {
    pub id: i32,
    pub nickname: String,
    pub r#type: i32,
    pub channel_id: u64,
    pub database_id: u64,
    pub uid: Option<String>,
    pub server_groups: Option<Vec<u64>>,
    pub away: Option<bool>,
    pub away_message: Option<String>,
    pub is_recording: Option<bool>,
    pub is_talker: Option<bool>,
    pub channel_group_id: Option<u64>,
    pub channel_group_inherited_channel_id: Option<u64>,
    pub created_at_ms: Option<i64>,
    pub last_connected_at_ms: Option<i64>,
    pub idle_time_ms: Option<u64>,
    pub input_muted: Option<bool>,
    pub output_muted: Option<bool>,
    pub output_only_muted: Option<bool>,
    pub input_hardware: Option<bool>,
    pub output_hardware: Option<bool>,
    pub channel_commander: Option<bool>,
    pub is_priority_speaker: Option<bool>,
    pub talk_power: Option<i32>,
    pub is_requesting_talk: Option<bool>,
    pub talk_requested_at_ms: Option<i64>,
    pub talk_request_message: Option<String>,
    pub description: Option<String>,
    pub meta_data: Option<String>,
    pub avatar_hash: Option<String>,
    pub icon_id: Option<u32>,
    pub nickname_phonetic: Option<String>,
    pub unread_messages: Option<i32>,
    pub needed_serverquery_view_power: Option<i32>,
    pub country: Option<String>,
    pub version: Option<String>,
    pub platform: Option<String>,
    pub ip: Option<String>,
    pub badges: Option<String>,
    pub signed_badges: Option<String>,
    pub myteamspeak_id: Option<String>,
    pub myteamspeak_avatar: Option<String>,
    pub integrations: Option<String>,
    pub user_tag: Option<String>,
    pub is_streaming: Option<bool>,
}

/// 客户端属性差量变更，对应 JS `ClientChanges`。
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ClientChanges {
    pub nickname: Option<String>,
    pub r#type: Option<i32>,
    pub channel_id: Option<u64>,
    pub database_id: Option<u64>,
    pub uid: Patch<String>,
    pub server_groups: Patch<Vec<u64>>,
    pub away: Patch<bool>,
    pub away_message: Patch<String>,
    pub is_recording: Patch<bool>,
    pub is_talker: Patch<bool>,
    pub channel_group_id: Patch<u64>,
    pub channel_group_inherited_channel_id: Patch<u64>,
    pub created_at_ms: Patch<i64>,
    pub last_connected_at_ms: Patch<i64>,
    pub idle_time_ms: Patch<u64>,
    pub input_muted: Patch<bool>,
    pub output_muted: Patch<bool>,
    pub output_only_muted: Patch<bool>,
    pub input_hardware: Patch<bool>,
    pub output_hardware: Patch<bool>,
    pub channel_commander: Patch<bool>,
    pub is_priority_speaker: Patch<bool>,
    pub talk_power: Patch<i32>,
    pub is_requesting_talk: Patch<bool>,
    pub talk_requested_at_ms: Patch<i64>,
    pub talk_request_message: Patch<String>,
    pub description: Patch<String>,
    pub meta_data: Patch<String>,
    pub avatar_hash: Patch<String>,
    pub icon_id: Patch<u32>,
    pub nickname_phonetic: Patch<String>,
    pub unread_messages: Patch<i32>,
    pub needed_serverquery_view_power: Patch<i32>,
    pub country: Patch<String>,
    pub version: Patch<String>,
    pub platform: Patch<String>,
    pub ip: Patch<String>,
    pub badges: Patch<String>,
    pub signed_badges: Patch<String>,
    pub myteamspeak_id: Patch<String>,
    pub myteamspeak_avatar: Patch<String>,
    pub integrations: Patch<String>,
    pub user_tag: Patch<String>,
    pub is_streaming: Patch<bool>,
}

impl ClientChanges {
    pub fn is_empty(&self) -> bool {
        self.nickname.is_none()
            && self.r#type.is_none()
            && self.channel_id.is_none()
            && self.database_id.is_none()
            && self.uid.is_unchanged()
            && self.server_groups.is_unchanged()
            && self.away.is_unchanged()
            && self.away_message.is_unchanged()
            && self.is_recording.is_unchanged()
            && self.is_talker.is_unchanged()
            && self.channel_group_id.is_unchanged()
            && self.channel_group_inherited_channel_id.is_unchanged()
            && self.created_at_ms.is_unchanged()
            && self.last_connected_at_ms.is_unchanged()
            && self.idle_time_ms.is_unchanged()
            && self.input_muted.is_unchanged()
            && self.output_muted.is_unchanged()
            && self.output_only_muted.is_unchanged()
            && self.input_hardware.is_unchanged()
            && self.output_hardware.is_unchanged()
            && self.channel_commander.is_unchanged()
            && self.is_priority_speaker.is_unchanged()
            && self.talk_power.is_unchanged()
            && self.is_requesting_talk.is_unchanged()
            && self.talk_requested_at_ms.is_unchanged()
            && self.talk_request_message.is_unchanged()
            && self.description.is_unchanged()
            && self.meta_data.is_unchanged()
            && self.avatar_hash.is_unchanged()
            && self.icon_id.is_unchanged()
            && self.nickname_phonetic.is_unchanged()
            && self.unread_messages.is_unchanged()
            && self.needed_serverquery_view_power.is_unchanged()
            && self.country.is_unchanged()
            && self.version.is_unchanged()
            && self.platform.is_unchanged()
            && self.ip.is_unchanged()
            && self.badges.is_unchanged()
            && self.signed_badges.is_unchanged()
            && self.myteamspeak_id.is_unchanged()
            && self.myteamspeak_avatar.is_unchanged()
            && self.integrations.is_unchanged()
            && self.user_tag.is_unchanged()
            && self.is_streaming.is_unchanged()
    }
}

/// 客户端进入视野事件，对应 JS `ClientEnterEvent`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientEnterEvent {
    pub client: ClientInfo,
    pub from_channel_id: Option<u64>,
    pub reason_id: Option<i32>,
}

/// 客户端属性更新事件，对应 JS `ClientUpdatedEvent` 并附带名册合并后的最新记录。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientUpdatedEvent {
    pub id: i32,
    pub changes: ClientChanges,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
    pub current: Option<ClientInfo>,
}

/// 客户端加入或移出服务器组事件，对应 JS `ClientServerGroupEvent`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientServerGroupEvent {
    pub group_id: u64,
    pub client_id: i32,
    pub nickname: String,
    pub uid: String,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
}

/// 客户端在指定频道的频道组变更事件，对应 JS `ClientChannelGroupChangedEvent`。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientChannelGroupChangedEvent {
    pub client_id: i32,
    pub channel_id: u64,
    pub channel_group_id: u64,
    pub channel_group_inherited_channel_id: u64,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
}

/// `list_clients` 可选参数，默认开启 `uid`（对应 JS `ClientListOptions`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ClientListOptions {
    pub uid: bool,
    pub away: bool,
    pub voice: bool,
    pub groups: bool,
    pub times: bool,
    pub info: bool,
    pub country: bool,
    pub ip: bool,
    pub badges: bool,
    pub icon: bool,
}

impl Default for ClientListOptions {
    fn default() -> Self {
        Self {
            uid: true,
            away: false,
            voice: false,
            groups: false,
            times: false,
            info: false,
            country: false,
            ip: false,
            badges: false,
            icon: false,
        }
    }
}

/// `find_clients` 可选参数（TS6 支持 `-cid` / `-chuid`）。
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ClientFindOptions {
    pub channel_id: bool,
    pub channel_uid: bool,
}

/// `find_clients` / `get_client_ids` 返回的在线客户端匹配项。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientMatch {
    pub id: i32,
    pub nickname: String,
    pub channel_id: Option<u64>,
    pub channel_uid: Option<String>,
}

/// `get_client_uid_info_by_id`（`clientgetuidfromclid`）返回值。
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientUidInfo {
    pub client_id: i32,
    pub uid: String,
    pub nickname: String,
    pub mytsid: String,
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
    /// view may place it differently when it cannot follow them.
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
    /// The channel as the live view held it just before the deletion;
    /// `None` when the view did not hold it or was not live yet.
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
/// clients in the channel left view, so the view drops them (all but
/// this client) before the event is delivered, as the JS client does.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChannelUnsubscribedEvent {
    pub channel_id: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileUploadInfo {
    pub file_transfer_key: String,
    pub seek_position: u64,
    pub client_file_transfer_id: i32,
    pub server_file_transfer_id: i32,
    pub port: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileDownloadInfo {
    pub file_transfer_key: String,
    pub size: u64,
    pub client_file_transfer_id: i32,
    pub server_file_transfer_id: i32,
    pub port: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FileTransferStatusInfo {
    pub message: String,
    pub status: i32,
    pub client_file_transfer_id: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PokeEvent {
    pub invoker_name: String,
    pub invoker_uid: String,
    pub invoker_id: i32,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct VoiceData {
    pub session: u64,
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
    ClientEnter(Box<ClientEnterEvent>),
    ClientUpdated(Box<ClientUpdatedEvent>),
    ClientLeave(Box<ClientLeftViewEvent>),
    ClientMoved(ClientMovedEvent),
    ClientServerGroupAdded(ClientServerGroupEvent),
    ClientServerGroupRemoved(ClientServerGroupEvent),
    ClientChannelGroupChanged(ClientChannelGroupChangedEvent),
    ViewReady(ViewReadyEvent),
    ViewChanged(ViewChangedEvent),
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
    Kicked(KickedEvent),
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
