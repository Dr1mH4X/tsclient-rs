use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use bytes::Bytes;

use crate::errors::Error;
use crate::transport::PacketLoss;

// ---- Branded primitive types & protocol enums --------------------------------

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EscapedString(pub String);

/// What kind of group a server or channel group is (`type`), matching `teamspeak-js` `GroupType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum GroupType {
    /// A template group copied for new virtual servers; no voice client can be a member.
    Template = 0,
    /// An ordinary group that voice clients join.
    Regular = 1,
    /// A group for ServerQuery clients.
    Query = 2,
}

impl From<GroupType> for i32 {
    fn from(v: GroupType) -> Self {
        v as i32
    }
}

/// Voice codec used by a channel (`channel_codec`), matching `teamspeak-js` `Codec`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum Codec {
    SpeexNarrowband = 0,
    SpeexWideband = 1,
    SpeexUltraWideband = 2,
    CeltMono = 3,
    OpusVoice = 4,
    OpusMusic = 5,
}

impl From<Codec> for i32 {
    fn from(v: Codec) -> Self {
        v as i32
    }
}

/// How a banner image is fitted to its space (`channel_banner_mode` / `virtualserver_hostbanner_mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum BannerMode {
    NoAdjust = 0,
    AdjustIgnoreAspect = 1,
    AdjustKeepAspect = 2,
}

impl From<BannerMode> for i32 {
    fn from(v: BannerMode) -> Self {
        v as i32
    }
}

/// How a virtual server's host message is displayed (`virtualserver_hostmessage_mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum HostMessageMode {
    None = 0,
    Log = 1,
    Modal = 2,
    ModalQuit = 3,
}

impl From<HostMessageMode> for i32 {
    fn from(v: HostMessageMode) -> Self {
        v as i32
    }
}

/// Whether the virtual server encrypts voice (`virtualserver_codec_encryption_mode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum CodecEncryptionMode {
    PerChannel = 0,
    ForcedOff = 1,
    ForcedOn = 2,
}

impl From<CodecEncryptionMode> for i32 {
    fn from(v: CodecEncryptionMode) -> Self {
        v as i32
    }
}

/// Where a text message goes (`targetmode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum TextMessageTarget {
    Client = 1,
    Channel = 2,
    Server = 3,
}

impl From<TextMessageTarget> for i32 {
    fn from(v: TextMessageTarget) -> Self {
        v as i32
    }
}

/// Options for multi-item batch commands that document `-continueonerror`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct BatchOptions {
    /// Send `-continueonerror` as the first parameter so the server skips failing items instead of stopping at the first error.
    pub continue_on_error: bool,
}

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

/// Why a client moved or left view (`reasonid`), matching `teamspeak-js` `Reason`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum Reason {
    None = 0,
    Moved = 1,
    Subscription = 2,
    LostConnection = 3,
    KickChannel = 4,
    KickServer = 5,
    KickServerBan = 6,
    ServerStop = 7,
    Disconnect = 8,
    ChannelUpdate = 9,
    ChannelEdit = 10,
    ServerShutdown = 11,
}

impl Reason {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::None),
            1 => Some(Self::Moved),
            2 => Some(Self::Subscription),
            3 => Some(Self::LostConnection),
            4 => Some(Self::KickChannel),
            5 => Some(Self::KickServer),
            6 => Some(Self::KickServerBan),
            7 => Some(Self::ServerStop),
            8 => Some(Self::Disconnect),
            9 => Some(Self::ChannelUpdate),
            10 => Some(Self::ChannelEdit),
            11 => Some(Self::ServerShutdown),
            _ => None,
        }
    }
}

impl From<Reason> for i32 {
    fn from(v: Reason) -> Self {
        v as i32
    }
}

/// Where a group's name is shown beside a member's nickname (`namemode`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum GroupNameMode {
    Hidden = 0,
    Before = 1,
    After = 2,
}

impl From<GroupNameMode> for i32 {
    fn from(v: GroupNameMode) -> Self {
        v as i32
    }
}

/// What kind of connection a client is (`client_type`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum ClientType {
    Voice = 0,
    Query = 1,
}

impl From<ClientType> for i32 {
    fn from(v: ClientType) -> Self {
        v as i32
    }
}

/// Which regular server groups an instance-wide auto permission change reaches (`sgtype`),
/// matching `i_group_auto_update_type` in `teamspeak-js` `GroupAutoUpdateType`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum GroupAutoUpdateType {
    ChannelGuest = 10,
    ServerGuest = 15,
    QueryGuest = 20,
    ChannelVoice = 25,
    ServerNormal = 30,
    ChannelOperator = 35,
    ChannelAdmin = 40,
    ServerAdmin = 45,
    QueryAdmin = 50,
}

impl GroupAutoUpdateType {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            10 => Some(Self::ChannelGuest),
            15 => Some(Self::ServerGuest),
            20 => Some(Self::QueryGuest),
            25 => Some(Self::ChannelVoice),
            30 => Some(Self::ServerNormal),
            35 => Some(Self::ChannelOperator),
            40 => Some(Self::ChannelAdmin),
            45 => Some(Self::ServerAdmin),
            50 => Some(Self::QueryAdmin),
            _ => None,
        }
    }
}

impl From<GroupAutoUpdateType> for i32 {
    fn from(v: GroupAutoUpdateType) -> Self {
        v as i32
    }
}

/// What a permission assignment targets (`t` in `permfind` / `permoverview`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum PermissionTarget {
    ServerGroup = 0,
    Client = 1,
    Channel = 2,
    ChannelGroup = 3,
    ChannelClient = 4,
}

impl PermissionTarget {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::ServerGroup),
            1 => Some(Self::Client),
            2 => Some(Self::Channel),
            3 => Some(Self::ChannelGroup),
            4 => Some(Self::ChannelClient),
            _ => None,
        }
    }
}

impl From<PermissionTarget> for i32 {
    fn from(v: PermissionTarget) -> Self {
        v as i32
    }
}

/// Which kind of group a privilege key grants (`token_type` / `tokentype`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum PrivilegeKeyType {
    ServerGroup = 0,
    ChannelGroup = 1,
}

impl PrivilegeKeyType {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::ServerGroup),
            1 => Some(Self::ChannelGroup),
            _ => None,
        }
    }
}

impl From<PrivilegeKeyType> for i32 {
    fn from(v: PrivilegeKeyType) -> Self {
        v as i32
    }
}

/// What an API key is permitted to do (`scope`), matching `teamspeak-js` `APIKeyScope`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum ApiKeyScope {
    Read,
    Write,
    Manage,
}

impl ApiKeyScope {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Read => "read",
            Self::Write => "write",
            Self::Manage => "manage",
        }
    }

    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "read" => Some(Self::Read),
            "write" => Some(Self::Write),
            "manage" => Some(Self::Manage),
            _ => None,
        }
    }
}

impl std::fmt::Display for ApiKeyScope {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Server log severity level (`loglevel`), matching `teamspeak-js` `LogLevel`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(i32)]
pub enum LogLevel {
    Error = 1,
    Warning = 2,
    Debug = 3,
    Info = 4,
}

impl LogLevel {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            1 => Some(Self::Error),
            2 => Some(Self::Warning),
            3 => Some(Self::Debug),
            4 => Some(Self::Info),
            _ => None,
        }
    }
}

impl From<LogLevel> for i32 {
    fn from(v: LogLevel) -> Self {
        v as i32
    }
}

/// Virtual server running state (`virtualserver_status`), matching `teamspeak-js` `VirtualServerStatus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum VirtualServerStatus {
    Online,
    Offline,
    BootingUp,
    ShuttingDown,
    OnlineVirtual,
}

impl VirtualServerStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Online => "online",
            Self::Offline => "offline",
            Self::BootingUp => "booting up",
            Self::ShuttingDown => "shutting down",
            Self::OnlineVirtual => "online virtual",
        }
    }

    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "online" => Some(Self::Online),
            "offline" => Some(Self::Offline),
            "booting up" => Some(Self::BootingUp),
            "shutting down" => Some(Self::ShuttingDown),
            "online virtual" => Some(Self::OnlineVirtual),
            _ => None,
        }
    }
}

impl std::fmt::Display for VirtualServerStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Network binding subsystem (`subsystem`), matching `teamspeak-js` `BindingSubsystem`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum BindingSubsystem {
    Voice,
    Query,
    FileTransfer,
}

impl BindingSubsystem {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Voice => "voice",
            Self::Query => "query",
            Self::FileTransfer => "filetransfer",
        }
    }

    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "voice" => Some(Self::Voice),
            "query" => Some(Self::Query),
            "filetransfer" => Some(Self::FileTransfer),
            _ => None,
        }
    }
}

impl std::fmt::Display for BindingSubsystem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

// ---- View lifecycle & Patch --------------------------------------------------

/// View state machine, matching JS `ViewStatus`.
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

/// Three-state diff patch: unchanged, explicitly cleared (e.g. `icon_id=0` / `avatar=""`), or set to a new value.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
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

/// This client was kicked from a channel, kicked from the server, or banned; matches JS `KickedEvent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KickedEvent {
    pub reason_id: i32,
    pub reason_msg: String,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
    pub ban_duration_ms: Option<u64>,
}

/// Full online-client record, aligned with JS `ClientEntry`.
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

/// Client property diff, matching JS `ClientChanges`.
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

/// A client entered the view; matches JS `ClientEnterEvent`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientEnterEvent {
    pub client: ClientInfo,
    pub from_channel_id: Option<u64>,
    pub reason_id: Option<i32>,
}

/// Client property update, matching JS `ClientUpdatedEvent`, with the latest roster record after the merge.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientUpdatedEvent {
    pub id: i32,
    pub changes: ClientChanges,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
    pub current: Option<ClientInfo>,
}

/// A client was added to or removed from a server group; matches JS `ClientServerGroupEvent`.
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

/// A client's channel group changed in a given channel; matches JS `ClientChannelGroupChangedEvent`.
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

/// Optional `list_clients` arguments; `uid` is on by default (matches JS `ClientListOptions`).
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

/// Optional `find_clients` arguments (TS6 supports `-cid` / `-chuid`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ClientFindOptions {
    pub channel_id: bool,
    pub channel_uid: bool,
}

/// Online-client match returned by `find_clients` / `get_client_ids`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientMatch {
    pub id: i32,
    pub nickname: String,
    pub channel_id: Option<u64>,
    pub channel_uid: Option<String>,
}

/// Return value of `get_client_uid_info_by_id` (`clientgetuidfromclid`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientUidInfo {
    pub client_id: i32,
    pub uid: String,
    pub nickname: String,
    pub mytsid: String,
}

/// Database identity record returned by `get_client_name_by_dbid` / `get_client_name_by_uid`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientDatabaseName {
    pub database_id: u64,
    pub name: String,
    pub uid: String,
}

/// Batch client move options (`move_clients`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientsMoveOptions {
    /// Target channel plaintext password; hashed with `hash_password` before sending. `None` or an empty string omits `cpw`.
    pub password: Option<String>,
    /// Set `-continueonerror` to skip failing entries.
    pub continue_on_error: bool,
}

/// Batch client kick options (`kick_clients`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientsKickOptions {
    /// Kick reason text (`reasonmsg`); omitted when `None` or empty.
    pub reason_message: Option<String>,
    /// Set `-continueonerror` to skip failing entries.
    pub continue_on_error: bool,
}

/// Local update properties (`update_client` / `clientupdate`); only `Some(...)` fields are sent, and `Some("")` clears.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientUpdateProperties {
    pub nickname: Option<String>,
    pub nickname_phonetic: Option<String>,
    pub away: Option<bool>,
    pub away_message: Option<String>,
    pub input_muted: Option<bool>,
    pub output_muted: Option<bool>,
    pub output_only_muted: Option<bool>,
    pub input_hardware: Option<bool>,
    pub output_hardware: Option<bool>,
    pub is_channel_commander: Option<bool>,
    pub is_recording: Option<bool>,
    pub is_requesting_talk: Option<bool>,
    pub talk_request_message: Option<String>,
    pub description: Option<String>,
    pub is_talker: Option<bool>,
    pub avatar: Option<String>,
    pub badges: Option<String>,
    pub meta_data: Option<String>,
    pub country: Option<String>,
}

/// Properties others can edit (`edit_client` / `clientedit`); only `Some(...)` fields are sent, and `Some("")` clears.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientEditProperties {
    pub description: Option<String>,
    pub is_talker: Option<bool>,
}

/// One direction of one traffic class (`getconnectioninfo`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientTraffic {
    pub packets: u64,
    pub bytes: u64,
    pub bandwidth_last_second: u64,
    pub bandwidth_last_minute: u64,
}

/// Client traffic split into speech / keepalive / control.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientTrafficByClass {
    pub speech: ClientTraffic,
    pub keepalive: ClientTraffic,
    pub control: ClientTraffic,
}

/// Client connection info (`getconnectioninfo` -> `notifyconnectioninfo`), aligned with JS `ClientConnectionInfo`.
#[derive(Debug, Clone, PartialEq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientConnectionInfo {
    pub id: i32,
    pub ping_ms: f64,
    pub ping_deviation_ms: f64,
    pub connected_time_ms: u64,
    pub idle_time_ms: u64,
    pub ip: Option<String>,
    pub port: Option<u16>,
    pub sent: ClientTrafficByClass,
    pub received: ClientTrafficByClass,
    pub server_to_client_loss: PacketLoss,
    pub client_to_server_loss: PacketLoss,
    pub file_transfer_bandwidth_sent: u64,
    pub file_transfer_bandwidth_received: u64,
}

/// Virtual server connection and traffic counters (`serverrequestconnectioninfo` -> `notifyserverconnectioninfo`).
#[derive(Debug, Clone, PartialEq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ServerConnectionInfo {
    pub file_transfer_bandwidth_sent: u64,
    pub file_transfer_bandwidth_received: u64,
    pub file_transfer_bytes_sent: u64,
    pub file_transfer_bytes_received: u64,
    pub packets_sent: u64,
    pub bytes_sent: u64,
    pub packets_received: u64,
    pub bytes_received: u64,
    pub bandwidth_sent_last_second: u64,
    pub bandwidth_sent_last_minute: u64,
    pub bandwidth_received_last_second: u64,
    pub bandwidth_received_last_minute: u64,
    /// Virtual server uptime in milliseconds; the wire value is seconds and is multiplied by 1000 here.
    pub connected_time_ms: u64,
    pub packet_loss: f64,
    pub ping_ms: f64,
}

/// Virtual server edit properties (`edit_server` / `serveredit`); only `Some(...)` fields are sent, and `Some("")` clears.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ServerEditProperties {
    pub name: Option<String>,
    pub welcome_message: Option<String>,
    pub max_clients: Option<u32>,
    /// Server plaintext password; hashed with `hash_password` before sending. `Some("")` clears it, `None` leaves it unchanged.
    pub password: Option<String>,
    pub host_message: Option<String>,
    pub host_message_mode: Option<HostMessageMode>,
    pub default_server_group: Option<u64>,
    pub default_channel_group: Option<u64>,
    pub default_channel_admin_group: Option<u64>,
    pub max_download_total_bandwidth: Option<u64>,
    pub max_upload_total_bandwidth: Option<u64>,
    pub host_banner_url: Option<String>,
    pub host_banner_gfx_url: Option<String>,
    pub host_banner_gfx_interval: Option<u64>,
    pub host_banner_mode: Option<BannerMode>,
    pub host_button_tooltip: Option<String>,
    pub host_button_url: Option<String>,
    pub host_button_gfx_url: Option<String>,
    pub codec_encryption_mode: Option<CodecEncryptionMode>,
    pub complain_autoban_count: Option<u32>,
    pub complain_autoban_time_ms: Option<u64>,
    pub complain_remove_time_ms: Option<u64>,
    pub min_clients_in_channel_before_forced_silence: Option<u32>,
    pub antiflood_points_tick_reduce: Option<u32>,
    pub antiflood_points_needed_command_block: Option<u32>,
    pub antiflood_points_needed_ip_block: Option<u32>,
    pub download_quota: Option<u64>,
    pub upload_quota: Option<u64>,
    pub needed_identity_security_level: Option<u32>,
    pub name_phonetic: Option<String>,
    pub icon_id: Option<u32>,
    pub reserved_slots: Option<u32>,
    pub weblist_enabled: Option<bool>,
    pub channel_temp_delete_delay_default_ms: Option<u64>,
    pub min_client_version: Option<u64>,
    pub log_client: Option<bool>,
    pub log_query: Option<bool>,
    pub log_channel: Option<bool>,
    pub log_permissions: Option<bool>,
    pub log_server: Option<bool>,
    pub log_filetransfer: Option<bool>,
    /// Extra raw `virtualserver_*` key/value pairs appended in order.
    pub extra: Vec<(String, String)>,
}

/// Channel create properties (`create_channel` / `channelcreate`); only `name` is required.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ChannelCreateProperties {
    pub name: String,
    /// Parent channel id; `None` or `Some(0)` creates a top-level channel (omits `cpid`).
    pub parent_id: Option<u64>,
    pub topic: Option<String>,
    pub description: Option<String>,
    /// Channel plaintext password; hashed with `hash_password` before sending, `Some("")` sends an empty password.
    pub password: Option<String>,
    pub has_password: Option<bool>,
    pub codec: Option<Codec>,
    pub codec_quality: Option<i32>,
    pub codec_latency_factor: Option<i32>,
    pub is_unencrypted: Option<bool>,
    pub max_clients: Option<i32>,
    pub max_family_clients: Option<i32>,
    pub is_max_clients_unlimited: Option<bool>,
    pub is_max_family_clients_unlimited: Option<bool>,
    pub is_max_family_clients_inherited: Option<bool>,
    pub order: Option<u64>,
    pub needed_talk_power: Option<i32>,
    pub is_permanent: Option<bool>,
    pub is_semi_permanent: Option<bool>,
    pub is_default: Option<bool>,
    pub delete_delay_ms: Option<u64>,
    pub name_phonetic: Option<String>,
    pub banner_url: Option<String>,
    pub banner_mode: Option<BannerMode>,
}

impl ChannelCreateProperties {
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            ..Self::default()
        }
    }
}

/// Channel edit properties (`edit_channel` / `channeledit`); only `Some(...)` fields are sent, `Some("")` clears.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ChannelEditProperties {
    pub name: Option<String>,
    pub topic: Option<String>,
    pub description: Option<String>,
    /// Channel plaintext password; hashed with `hash_password` before sending. `Some("")` clears it, `None` leaves it unchanged.
    pub password: Option<String>,
    pub has_password: Option<bool>,
    pub codec: Option<Codec>,
    pub codec_quality: Option<i32>,
    pub codec_latency_factor: Option<i32>,
    pub is_unencrypted: Option<bool>,
    pub max_clients: Option<i32>,
    pub max_family_clients: Option<i32>,
    pub is_max_clients_unlimited: Option<bool>,
    pub is_max_family_clients_unlimited: Option<bool>,
    pub is_max_family_clients_inherited: Option<bool>,
    pub order: Option<u64>,
    pub needed_talk_power: Option<i32>,
    pub is_permanent: Option<bool>,
    pub is_semi_permanent: Option<bool>,
    pub is_default: Option<bool>,
    pub delete_delay_ms: Option<u64>,
    pub name_phonetic: Option<String>,
    pub banner_url: Option<String>,
    pub banner_mode: Option<BannerMode>,
}

/// `find_channels` (`channelfind`) match.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ChannelMatch {
    pub id: u64,
    pub name: String,
}

/// Server group member (`list_server_group_clients` / `servergroupclientlist`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ServerGroupMember {
    pub database_id: u64,
    pub nickname: String,
    pub uid: String,
}

/// Server group a client belongs to (`get_server_groups_by_client` / `servergroupsbyclientid`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ServerGroupRef {
    pub id: u64,
    pub name: String,
}

/// `list_channel_group_clients` (`channelgroupclientlist`) filter; `None` or `Some(0)` omits the filter.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ChannelGroupClientListOptions {
    pub channel_id: Option<u64>,
    pub database_id: Option<u64>,
    pub group_id: Option<u64>,
}

/// Channel group membership (`list_channel_group_clients`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ChannelGroupMembership {
    pub channel_id: u64,
    pub database_id: u64,
    pub group_id: u64,
}

/// Ban entry (`list_bans` / `find_bans`), aligned with JS `BanEntry`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct BanEntry {
    pub id: u64,
    pub ip: String,
    pub name: String,
    pub uid: String,
    pub mytsid: String,
    pub last_nickname: String,
    pub created_at_ms: Option<i64>,
    /// Ban duration in milliseconds; 0 means permanent.
    pub duration_ms: u64,
    pub invoker_database_id: u64,
    pub invoker_name: String,
    pub invoker_uid: String,
    pub reason: String,
    pub enforcements: u64,
}

/// `list_bans` (`banlist`) paging options.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct BanListOptions {
    pub start: Option<u64>,
    /// Maximum entries to return (the wire parameter is `duration`).
    pub limit: Option<u64>,
}

/// `find_bans` (`banfind`) criteria; at least one non-empty criterion is required.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct BanCriteria {
    pub ip: Option<String>,
    pub name: Option<String>,
    pub uid: Option<String>,
    pub mytsid: Option<String>,
}

/// `add_ban` (`banadd`) arguments; at least one non-empty criterion (`ip`/`name`/`uid`/`mytsid`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct BanAddOptions {
    pub ip: Option<String>,
    pub name: Option<String>,
    pub uid: Option<String>,
    pub mytsid: Option<String>,
    pub last_nickname: Option<String>,
    pub reason: Option<String>,
    /// Ban duration in milliseconds; `None` or `Some(0)` means permanent, and positive values below 1000 ms round up to 1 second.
    pub duration_ms: Option<u64>,
}

/// JS `BanOptions` compatibility alias.
pub type BanOptions = BanAddOptions;

/// `ban_client` (`banclient`) options.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct BanClientOptions {
    /// Ban duration in milliseconds; `None` or `Some(0)` means permanent, and positive values below 1000 ms round up to 1 second.
    pub duration_ms: Option<u64>,
    pub reason: Option<String>,
}

/// `ban_clients` (batch `banclient`) options.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct BanClientsOptions {
    /// Ban duration in milliseconds; `None` or `Some(0)` means permanent, and positive values below 1000 ms round up to 1 second.
    pub duration_ms: Option<u64>,
    pub reason: Option<String>,
    /// Set `-continueonerror` to skip failing entries.
    pub continue_on_error: bool,
}

/// Optional `list_channels` arguments; all 7 extension flags are on by default (aligned with JS `listChannels`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ChannelListOptions {
    pub topic: bool,
    pub flags: bool,
    pub voice: bool,
    pub limits: bool,
    pub icon: bool,
    pub seconds_empty: bool,
    pub banners: bool,
}

impl Default for ChannelListOptions {
    fn default() -> Self {
        Self {
            topic: true,
            flags: true,
            voice: true,
            limits: true,
            icon: true,
            seconds_empty: true,
            banners: true,
        }
    }
}

/// Full channel record, aligned with JS `Channel`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ChannelInfo {
    pub id: u64,
    pub parent_id: u64,
    pub order: u64,
    pub name: String,
    /// Channel topic (`channel_topic`), independent of `description`.
    pub topic: Option<String>,
    /// Channel description (`channel_description`), only returned by `channelinfo` / `channelgetdescription`.
    pub description: Option<String>,
    /// Whether joining requires a password (`channel_flag_password`). The password itself is never exposed.
    pub password_protected: Option<bool>,
    pub is_default: Option<bool>,
    pub is_permanent: Option<bool>,
    pub is_semi_permanent: Option<bool>,
    pub codec: Option<i32>,
    pub codec_quality: Option<i32>,
    /// Channel capacity (`channel_maxclients`, `-1` means unlimited).
    pub max_clients: Option<i32>,
    /// Capacity for the channel plus sub-channels (`channel_maxfamilyclients`, `-1` means unlimited).
    pub max_family_clients: Option<i32>,
    pub is_max_clients_unlimited: Option<bool>,
    pub is_max_family_clients_unlimited: Option<bool>,
    pub is_max_family_clients_inherited: Option<bool>,
    /// Clients currently in the channel (`total_clients`); cleared to `None` once `ViewStore::finish()` completes the welcome stream.
    pub total_clients: Option<i32>,
    /// Clients currently in the channel plus sub-channels (`total_clients_family`); cleared to `None` after `ViewStore::finish()`.
    pub total_family_clients: Option<i32>,
    pub needed_subscribe_power: Option<i32>,
    pub needed_talk_power: Option<i32>,
    /// Unsigned 32-bit custom icon id; `0` or missing normalizes to `None`.
    pub icon_id: Option<u32>,
    /// TS6 channel unique identifier (`channel_unique_identifier`); `None` on TS3.
    pub uid: Option<String>,
    pub codec_latency_factor: Option<i32>,
    pub is_unencrypted: Option<bool>,
    /// Delete delay for a temporary channel once empty, in milliseconds (converted from wire seconds `channel_delete_delay`).
    pub delete_delay_ms: Option<u64>,
    pub name_phonetic: Option<String>,
    pub is_forced_silence: Option<bool>,
    pub banner_url: Option<String>,
    pub banner_mode: Option<i32>,
    /// Channel idle time in milliseconds (converted from `seconds_empty`; the server returns `-1` when occupied, parsed as `None`).
    pub empty_for_ms: Option<u64>,
    /// Channel file storage quota (`channel_storage_quota`, TS6 only).
    pub storage_quota: Option<i64>,
    /// Server-side file path of the channel (`channel_filepath`, only returned by `channelinfo`).
    pub file_path: Option<String>,
}

/// Channel property diff, aligned with JS `ChannelChanges` (fields that can be cleared to empty or 0 reuse `Patch<T>`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ChannelChanges {
    pub parent_id: Option<u64>,
    pub order: Option<u64>,
    pub name: Option<String>,
    pub topic: Patch<String>,
    pub description: Patch<String>,
    pub password_protected: Patch<bool>,
    pub is_default: Patch<bool>,
    pub is_permanent: Patch<bool>,
    pub is_semi_permanent: Patch<bool>,
    pub codec: Patch<i32>,
    pub codec_quality: Patch<i32>,
    pub max_clients: Patch<i32>,
    pub max_family_clients: Patch<i32>,
    pub is_max_clients_unlimited: Patch<bool>,
    pub is_max_family_clients_unlimited: Patch<bool>,
    pub is_max_family_clients_inherited: Patch<bool>,
    pub total_clients: Patch<i32>,
    pub total_family_clients: Patch<i32>,
    pub needed_subscribe_power: Patch<i32>,
    pub needed_talk_power: Patch<i32>,
    pub icon_id: Patch<u32>,
    pub uid: Patch<String>,
    pub codec_latency_factor: Patch<i32>,
    pub is_unencrypted: Patch<bool>,
    pub delete_delay_ms: Patch<u64>,
    pub name_phonetic: Patch<String>,
    pub is_forced_silence: Patch<bool>,
    pub banner_url: Patch<String>,
    pub banner_mode: Patch<i32>,
    pub empty_for_ms: Patch<u64>,
    pub storage_quota: Patch<i64>,
    pub file_path: Patch<String>,
}

impl ChannelChanges {
    pub fn is_empty(&self) -> bool {
        self.parent_id.is_none()
            && self.order.is_none()
            && self.name.is_none()
            && self.topic.is_unchanged()
            && self.description.is_unchanged()
            && self.password_protected.is_unchanged()
            && self.is_default.is_unchanged()
            && self.is_permanent.is_unchanged()
            && self.is_semi_permanent.is_unchanged()
            && self.codec.is_unchanged()
            && self.codec_quality.is_unchanged()
            && self.max_clients.is_unchanged()
            && self.max_family_clients.is_unchanged()
            && self.is_max_clients_unlimited.is_unchanged()
            && self.is_max_family_clients_unlimited.is_unchanged()
            && self.is_max_family_clients_inherited.is_unchanged()
            && self.total_clients.is_unchanged()
            && self.total_family_clients.is_unchanged()
            && self.needed_subscribe_power.is_unchanged()
            && self.needed_talk_power.is_unchanged()
            && self.icon_id.is_unchanged()
            && self.uid.is_unchanged()
            && self.codec_latency_factor.is_unchanged()
            && self.is_unencrypted.is_unchanged()
            && self.delete_delay_ms.is_unchanged()
            && self.name_phonetic.is_unchanged()
            && self.is_forced_silence.is_unchanged()
            && self.banner_url.is_unchanged()
            && self.banner_mode.is_unchanged()
            && self.empty_for_ms.is_unchanged()
            && self.storage_quota.is_unchanged()
            && self.file_path.is_unchanged()
    }
}

/// Server group definition, aligned with JS `ServerGroup`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ServerGroup {
    pub id: u64,
    pub name: String,
    pub group_type: i32,
    pub icon_id: Option<u32>,
    pub save_db: bool,
    pub sort_id: i32,
    pub name_mode: i32,
    pub modify_power: i32,
    pub member_add_power: i32,
    pub member_remove_power: i32,
}

/// Channel group definition, aligned with JS `ChannelGroup`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ChannelGroup {
    pub id: u64,
    pub name: String,
    pub group_type: i32,
    pub icon_id: Option<u32>,
    pub save_db: bool,
    pub sort_id: i32,
    pub name_mode: i32,
    pub modify_power: i32,
    pub member_add_power: i32,
    pub member_remove_power: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ServerInfo {
    pub name: String,
    pub phonetic_name: String,
    pub unique_identifier: String,
    pub welcome_message: String,
    /// Unsigned 32-bit id of the server's custom icon; missing, invalid, or `0` is `None`.
    pub icon_id: Option<u32>,
    pub banner_url: Option<String>,
    pub banner_image_url: Option<String>,
    pub banner_mode: Option<i32>,
    /// Banner refresh interval in milliseconds (wire seconds * 1000); negative or invalid is `None`.
    pub banner_interval_ms: Option<u64>,
    pub max_clients: Option<u32>,
    pub reserved_slots: Option<u32>,
    pub codec_encryption_mode: Option<i32>,
    pub host_message: String,
    pub host_message_mode: Option<i32>,
    pub host_button_tooltip: String,
    pub host_button_url: Option<String>,
    pub host_button_image_url: Option<String>,
    pub default_server_group: Option<u64>,
    pub default_channel_group: Option<u64>,
    pub default_channel_admin_group: Option<u64>,
    pub platform: String,
    pub version: String,
    /// Comma-separated protocol extensions reported in `virtualserver_capability_extensions`,
    /// trimmed, non-empty, and deduplicated in server order.
    pub extensions: Vec<String>,
    pub raw: HashMap<String, String>,
}

impl ServerInfo {
    /// Read a raw `virtualserver_*` attribute value.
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
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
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
    /// The typed properties the notification carried; merge with `apply_channel_changes`.
    pub changes: ChannelChanges,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
}

/// A channel's properties being edited (`notifychanneledited`) — mirrors JS
/// `ChannelEditedEvent`. The server's answer to `channelgetdescription`
/// (reason 9 without an invoker) is not an edit and is not delivered here.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ChannelEditedEvent {
    /// The channel that changed.
    pub channel_id: u64,
    /// Why it changed (`reasonid`); 10 for an edit.
    pub reason_id: i32,
    /// Only the typed properties the notification carried.
    /// A description change is reported by `ChannelDescriptionChanged` instead.
    pub changes: ChannelChanges,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
    /// Channel record after applying the change; `None` when the view is not ready or the channel is unknown.
    pub current: Option<ChannelInfo>,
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
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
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
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileUploadInfo {
    pub file_transfer_key: String,
    pub size: u64,
    pub seek_position: u64,
    pub client_file_transfer_id: i32,
    pub server_file_transfer_id: i32,
    pub port: i32,
    /// Optional host reported by the server (`ip`); `None` when omitted or wildcard (`0.0.0.0` / `::`).
    pub ip: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileDownloadInfo {
    pub file_transfer_key: String,
    pub size: u64,
    pub seek_position: u64,
    pub client_file_transfer_id: i32,
    pub server_file_transfer_id: i32,
    pub port: i32,
    /// Optional host reported by the server (`ip`); `None` when omitted or wildcard (`0.0.0.0` / `::`).
    pub ip: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileTransferStatusInfo {
    pub message: String,
    pub status: i32,
    pub client_file_transfer_id: i32,
}

/// One entry of a directory listing (`ftgetfilelist`), or one file's details (`ftgetfileinfo`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileEntry {
    /// File or directory name.
    pub name: String,
    /// Size in bytes (`0` for a directory).
    pub size: u64,
    /// Last modification time as Unix epoch milliseconds (`None` when absent or `0`).
    /// Normalized across TS3 seconds, TS6 listing milliseconds, and TS6 `ftgetfileinfo` nanoseconds.
    pub modified_at_ms: Option<u64>,
    /// `true` when `type=0` (directory), `false` for files or `ftgetfileinfo` rows.
    pub is_directory: bool,
}

/// One entry of a recursive directory listing (`list_files_recursive`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileTreeEntry {
    /// File or directory name.
    pub name: String,
    /// Full path from the channel root (leading `/`, no trailing `/` on directories).
    pub path: String,
    /// Size in bytes (`0` for a directory).
    pub size: u64,
    /// Last modification time as Unix epoch milliseconds (`None` when absent or `0`).
    pub modified_at_ms: Option<u64>,
    /// `true` when this entry is a directory.
    pub is_directory: bool,
}

/// Common options for channel file commands (`ftgetfilelist`, `ftgetfileinfo`, `ftcreatedir`, `ftdeletefile`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileOptions {
    /// Channel password in cleartext (hashed via `hash_password` before sending as `cpw`).
    pub password: Option<String>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
}

/// Options for recursive directory listing (`list_files_recursive`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileTreeOptions {
    /// Channel password in cleartext (hashed via `hash_password` before sending as `cpw`).
    pub password: Option<String>,
    /// Maximum directory depth (`1` lists only the starting directory; default `16`). Must be >= 1.
    pub max_depth: Option<usize>,
    /// Optional command timeout override in milliseconds for each directory query.
    pub timeout_ms: Option<u64>,
}

/// Options for `rename_file` (`ftrenamefile`), including optional cross-channel move.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileRenameOptions {
    /// Source channel password in cleartext (hashed via `hash_password` as `cpw`).
    pub password: Option<String>,
    /// Destination channel ID when moving across channels (`None` or `Some(0)` stays in source channel).
    pub target_channel_id: Option<u64>,
    /// Destination channel password in cleartext (hashed via `hash_password` as `tcpw`; sent only with `target_channel_id`).
    pub target_channel_password: Option<String>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
}

/// Options for `stop_file_transfer` (`ftstop`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileTransferStopOptions {
    /// Remove the server's partial file (`delete=1`); defaults to `false` (`delete=0`).
    pub remove_partial_file: bool,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
}

/// An active file transfer reported by `ftlist`.
#[derive(Debug, Clone, PartialEq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ActiveTransfer {
    pub client_id: i32,
    pub path: String,
    pub name: String,
    pub size: u64,
    pub size_done: u64,
    pub client_file_transfer_id: i32,
    pub server_file_transfer_id: i32,
    pub sender: String,
    pub status: i32,
    pub current_speed: f64,
    pub average_speed: f64,
    pub runtime_ms: u64,
}

/// Options for `init_file_upload` (`ftinitupload`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileUploadOptions {
    /// Channel password in cleartext (hashed via `hash_password` as `cpw`).
    pub password: Option<String>,
    /// Replace an existing file (`overwrite=1`); defaults to `false`.
    pub overwrite: bool,
    /// Resume an interrupted upload (`resume=1`); defaults to `false`. Mutually exclusive with `overwrite`.
    pub resume: bool,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
}

/// Options for `init_file_download` (`ftinitdownload`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileDownloadOptions {
    /// Channel password in cleartext (hashed via `hash_password` as `cpw`).
    pub password: Option<String>,
    /// Byte offset to resume from (`seekpos`); defaults to `0`.
    pub seek_position: u64,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
}

/// Progress update emitted during a file transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct FileTransferProgress {
    pub transferred_bytes: u64,
    pub total_bytes: u64,
}

/// Common command options for TeamSpeak 6 S3 file commands (`s3ft_*`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3FileOptions {
    /// Channel password in cleartext (hashed via `hash_password` as `chpw`).
    pub password: Option<String>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
}

/// Presigned upload descriptor returned by `init_s3_file_upload`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3FileUploadInfo {
    pub channel_id: u64,
    pub path: String,
    pub size: u64,
    pub url: String,
}

/// Presigned download descriptor returned by `init_s3_file_download`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3FileDownloadInfo {
    pub channel_id: u64,
    pub path: String,
    pub url: String,
}

/// One file entry returned by `list_s3_files` (`s3ft_list_files`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3FileEntry {
    /// Full file path from the channel root (always begins with `/`).
    pub path: String,
    /// Size in bytes.
    pub size: u64,
    /// RFC 3339 / ISO 8601 `last_modified` string when present and non-empty.
    pub modified_at: Option<String>,
}

/// Storage response summary returned by `upload_s3_file_data`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3UploadResult {
    pub etag: Option<String>,
}

/// Options for `complete_s3_file_upload` (`s3ft_upload_done_notification`).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct CompleteS3UploadOptions {
    /// Channel password in cleartext (hashed via `hash_password` as `chpw`).
    pub password: Option<String>,
    /// Optional ETag kept for forward compatibility with `teamspeak-js`.
    pub etag: Option<String>,
    /// Optional command timeout override in milliseconds.
    pub timeout_ms: Option<u64>,
}

/// One rename entry for `rename_s3_files` (`s3ft_renamefiles`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct S3FileRename {
    pub old_path: String,
    pub new_path: String,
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

/// Targets for a direct voice whisper packet ([`Client::send_whisper`](crate::Client::send_whisper)).
///
/// Carries up to 32 client IDs and up to 255 channel IDs; at least one target is required.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct WhisperTargets {
    pub clients: Vec<i32>,
    pub channels: Vec<u64>,
}

impl WhisperTargets {
    /// Target one or more clients by `clid`.
    pub fn clients(clients: impl Into<Vec<i32>>) -> Self {
        Self {
            clients: clients.into(),
            channels: Vec::new(),
        }
    }

    /// Target one or more channels by `cid`.
    pub fn channels(channels: impl Into<Vec<u64>>) -> Self {
        Self {
            clients: Vec::new(),
            channels: channels.into(),
        }
    }
}

/// Which clients a group whisper reaches (`GroupWhisperType` in the packet).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(u8)]
pub enum GroupWhisperType {
    ServerGroup = 0,
    ChannelGroup = 1,
    ChannelCommander = 2,
    AllClients = 3,
}

/// Which channels a group whisper reaches (`GroupWhisperTarget` in the packet).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[repr(u8)]
pub enum GroupWhisperScope {
    AllChannels = 0,
    CurrentChannel = 1,
    ParentChannel = 2,
    AllParentChannels = 3,
    ChannelFamily = 4,
    CompleteChannelFamily = 5,
    Subchannels = 6,
}

/// Target for a group voice whisper packet ([`Client::send_group_whisper`](crate::Client::send_group_whisper)).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct GroupWhisperTarget {
    pub target_type: GroupWhisperType,
    pub scope: GroupWhisperScope,
    /// Group ID (`sgid` / `cgid`) for `ServerGroup` / `ChannelGroup`; `None` (encoded as `0`) for `ChannelCommander` / `AllClients`.
    pub target_id: Option<u64>,
}

impl GroupWhisperTarget {
    pub const fn server_group(scope: GroupWhisperScope, group_id: u64) -> Self {
        Self {
            target_type: GroupWhisperType::ServerGroup,
            scope,
            target_id: Some(group_id),
        }
    }

    pub const fn channel_group(scope: GroupWhisperScope, group_id: u64) -> Self {
        Self {
            target_type: GroupWhisperType::ChannelGroup,
            scope,
            target_id: Some(group_id),
        }
    }

    pub const fn channel_commander(scope: GroupWhisperScope) -> Self {
        Self {
            target_type: GroupWhisperType::ChannelCommander,
            scope,
            target_id: None,
        }
    }

    pub const fn all_clients(scope: GroupWhisperScope) -> Self {
        Self {
            target_type: GroupWhisperType::AllClients,
            scope,
            target_id: None,
        }
    }
}

/// Payload of [`Event::Connected`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ConnectedEvent {
    /// `true` when established by the built-in reconnect loop, `false` for manual `connect()`.
    pub reconnected: bool,
}

/// Payload of [`Event::Disconnected`].
#[derive(Debug, Clone)]
pub struct DisconnectedEvent {
    /// `None` after an explicit `disconnect()`, or the failure/removal cause otherwise.
    pub error: Option<Error>,
    /// Whether the built-in reconnect loop will attempt to reconnect after this disconnect.
    pub will_reconnect: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginCommandEvent {
    pub name: String,
    pub data: String,
    pub invoker_id: i32,
    pub invoker_name: String,
    pub invoker_uid: String,
}

/// A peer is typing a private message to this client (`notifyclientchatcomposing`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientChatComposingEvent {
    pub client_id: i32,
    pub uid: String,
}

/// A peer closed the private chat window with this client (`notifyclientchatclosed`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientChatClosedEvent {
    pub client_id: i32,
    pub uid: String,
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
    ServerInfoUpdated(Box<ServerInfo>),
    ServerEdited(ServerEditedEvent),
    ChannelCreated(Box<ChannelCreatedEvent>),
    ChannelEdited(Box<ChannelEditedEvent>),
    ChannelMoved(ChannelMovedEvent),
    ChannelDeleted(Box<ChannelDeletedEvent>),
    ChannelDescriptionChanged(ChannelDescriptionChangedEvent),
    ChannelPasswordChanged(ChannelPasswordChangedEvent),
    ChannelSubscribed(ChannelSubscribedEvent),
    ChannelUnsubscribed(ChannelUnsubscribedEvent),
    ClientChatComposing(ClientChatComposingEvent),
    ClientChatClosed(ClientChatClosedEvent),
    Poked(PokeEvent),
    OwnPermissionsChanged,
    VoiceData(VoiceData),
    Connected(ConnectedEvent),
    Disconnected(DisconnectedEvent),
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

// ---- ClientOptions ----------------------------------------------------------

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
