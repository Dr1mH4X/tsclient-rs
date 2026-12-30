//! Branded primitive types, protocol enums, view lifecycle status, and `Patch`.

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

impl GroupType {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::Template),
            1 => Some(Self::Regular),
            2 => Some(Self::Query),
            _ => None,
        }
    }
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

impl Codec {
    /// Compatibility alias matching JS `Codec.CELTMono`.
    #[allow(non_upper_case_globals)]
    pub const CELTMono: Self = Self::CeltMono;

    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::SpeexNarrowband),
            1 => Some(Self::SpeexWideband),
            2 => Some(Self::SpeexUltraWideband),
            3 => Some(Self::CeltMono),
            4 => Some(Self::OpusVoice),
            5 => Some(Self::OpusMusic),
            _ => None,
        }
    }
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

impl BannerMode {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::NoAdjust),
            1 => Some(Self::AdjustIgnoreAspect),
            2 => Some(Self::AdjustKeepAspect),
            _ => None,
        }
    }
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

impl HostMessageMode {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::None),
            1 => Some(Self::Log),
            2 => Some(Self::Modal),
            3 => Some(Self::ModalQuit),
            _ => None,
        }
    }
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

impl CodecEncryptionMode {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::PerChannel),
            1 => Some(Self::ForcedOff),
            2 => Some(Self::ForcedOn),
            _ => None,
        }
    }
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

impl TextMessageTarget {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            1 => Some(Self::Client),
            2 => Some(Self::Channel),
            3 => Some(Self::Server),
            _ => None,
        }
    }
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

impl KickReason {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            4 => Some(Self::Channel),
            5 => Some(Self::Server),
            _ => None,
        }
    }
}

impl From<KickReason> for i32 {
    fn from(r: KickReason) -> Self {
        r as i32
    }
}

/// Target destination for [`send_plugin_command`](crate::sendPluginCommand),
/// matching `teamspeak-js` `PluginCommandTarget` (`"channel" | "server" | { clientID }`).
///
/// Matches TeamSpeak 3 / 6 wire `targetmode`:
/// - `CurrentChannel` (`targetmode=0`): clients in the sender's channel, including the sender.
/// - `Server` (`targetmode=1`): every client on the server, including the sender.
/// - `Client(clid)` (`targetmode=2`, `target=<clid>`): one specific client by id.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum PluginCommandTarget {
    /// Clients in the sender's current channel (`targetmode=0`).
    CurrentChannel,
    /// Every client on the virtual server (`targetmode=1`).
    Server,
    /// One specific connected client by `clid` (`targetmode=2`, `target=<clid>`).
    Client(i32),
}

impl PluginCommandTarget {
    /// Wire `targetmode` code (`0` for `CurrentChannel`, `1` for `Server`, `2` for `Client`).
    pub const fn target_mode(self) -> i32 {
        match self {
            Self::CurrentChannel => 0,
            Self::Server => 1,
            Self::Client(_) => 2,
        }
    }

    /// Target client id (`clid`) when targeting a specific client.
    pub const fn client_id(self) -> Option<i32> {
        match self {
            Self::Client(clid) => Some(clid),
            Self::CurrentChannel | Self::Server => None,
        }
    }
}

impl From<PluginCommandTarget> for i32 {
    fn from(t: PluginCommandTarget) -> Self {
        t.target_mode()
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

impl GroupNameMode {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::Hidden),
            1 => Some(Self::Before),
            2 => Some(Self::After),
            _ => None,
        }
    }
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

impl ClientType {
    pub const fn from_code(code: i32) -> Option<Self> {
        match code {
            0 => Some(Self::Voice),
            1 => Some(Self::Query),
            _ => None,
        }
    }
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
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "lowercase")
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
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "online")
    )]
    Online,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "offline")
    )]
    Offline,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "booting up")
    )]
    BootingUp,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "shutting down")
    )]
    ShuttingDown,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "online virtual")
    )]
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
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "voice")
    )]
    Voice,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "query")
    )]
    Query,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "filetransfer")
    )]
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

/// View state machine, matching JS `ViewStatus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ViewStatus {
    #[default]
    Empty,
    Loading,
    Live,
    Stale,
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

/// Known capability tokens advertised in `virtualserver_capability_extensions`,
/// matching `teamspeak-js` `ServerExtension`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
#[non_exhaustive]
pub enum ServerExtension {
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "FILETIME")
    )]
    FileTime,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "STREAM_P2P")
    )]
    StreamP2P,
    #[cfg_attr(
        any(feature = "open-protocol", feature = "stream", feature = "s3"),
        serde(rename = "s3")
    )]
    S3,
}

impl ServerExtension {
    pub const ALL: &'static [Self] = &[Self::FileTime, Self::StreamP2P, Self::S3];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FileTime => "FILETIME",
            Self::StreamP2P => "STREAM_P2P",
            Self::S3 => "s3",
        }
    }

    pub fn from_str_value(s: &str) -> Option<Self> {
        match s {
            "FILETIME" => Some(Self::FileTime),
            "STREAM_P2P" => Some(Self::StreamP2P),
            "s3" => Some(Self::S3),
            _ => None,
        }
    }
}

impl std::fmt::Display for ServerExtension {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Known client event names, matching `teamspeak-js` `EventName`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "camelCase")
)]
#[non_exhaustive]
pub enum EventName {
    TextMessage,
    ClientEnter,
    ClientLeave,
    ClientMoved,
    ChannelCreated,
    ChannelEdited,
    ChannelMoved,
    ChannelDeleted,
    ChannelDescriptionChanged,
    ChannelPasswordChanged,
    ServerEdited,
    ClientUpdated,
    ClientServerGroupAdded,
    ClientServerGroupRemoved,
    ClientChannelGroupChanged,
    ChannelSubscribed,
    ChannelUnsubscribed,
    PluginCommand,
    ClientChatComposing,
    ClientChatClosed,
    ViewReady,
    ViewChanged,
    Poked,
    VoiceData,
    Notification,
    Connected,
    Disconnected,
    Kicked,
}

impl EventName {
    pub const ALL: &'static [Self] = &[
        Self::TextMessage,
        Self::ClientEnter,
        Self::ClientLeave,
        Self::ClientMoved,
        Self::ChannelCreated,
        Self::ChannelEdited,
        Self::ChannelMoved,
        Self::ChannelDeleted,
        Self::ChannelDescriptionChanged,
        Self::ChannelPasswordChanged,
        Self::ServerEdited,
        Self::ClientUpdated,
        Self::ClientServerGroupAdded,
        Self::ClientServerGroupRemoved,
        Self::ClientChannelGroupChanged,
        Self::ChannelSubscribed,
        Self::ChannelUnsubscribed,
        Self::PluginCommand,
        Self::ClientChatComposing,
        Self::ClientChatClosed,
        Self::ViewReady,
        Self::ViewChanged,
        Self::Poked,
        Self::VoiceData,
        Self::Notification,
        Self::Connected,
        Self::Disconnected,
        Self::Kicked,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::TextMessage => "textMessage",
            Self::ClientEnter => "clientEnter",
            Self::ClientLeave => "clientLeave",
            Self::ClientMoved => "clientMoved",
            Self::ChannelCreated => "channelCreated",
            Self::ChannelEdited => "channelEdited",
            Self::ChannelMoved => "channelMoved",
            Self::ChannelDeleted => "channelDeleted",
            Self::ChannelDescriptionChanged => "channelDescriptionChanged",
            Self::ChannelPasswordChanged => "channelPasswordChanged",
            Self::ServerEdited => "serverEdited",
            Self::ClientUpdated => "clientUpdated",
            Self::ClientServerGroupAdded => "clientServerGroupAdded",
            Self::ClientServerGroupRemoved => "clientServerGroupRemoved",
            Self::ClientChannelGroupChanged => "clientChannelGroupChanged",
            Self::ChannelSubscribed => "channelSubscribed",
            Self::ChannelUnsubscribed => "channelUnsubscribed",
            Self::PluginCommand => "pluginCommand",
            Self::ClientChatComposing => "clientChatComposing",
            Self::ClientChatClosed => "clientChatClosed",
            Self::ViewReady => "viewReady",
            Self::ViewChanged => "viewChanged",
            Self::Poked => "poked",
            Self::VoiceData => "voiceData",
            Self::Notification => "notification",
            Self::Connected => "connected",
            Self::Disconnected => "disconnected",
            Self::Kicked => "kicked",
        }
    }

    pub fn from_str_value(s: &str) -> Option<Self> {
        Self::ALL.iter().copied().find(|v| v.as_str() == s)
    }
}

impl std::fmt::Display for EventName {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Check whether `value` belongs to a slice of known enum/constant values,
/// mirroring `teamspeak-js` `isValueOf`.
pub fn is_value_of<T: PartialEq>(table: &[T], value: &T) -> bool {
    table.contains(value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn plugin_command_target_wire_mode_and_client_id() {
        assert_eq!(PluginCommandTarget::CurrentChannel.target_mode(), 0);
        assert_eq!(PluginCommandTarget::CurrentChannel.client_id(), None);
        assert_eq!(i32::from(PluginCommandTarget::CurrentChannel), 0);

        assert_eq!(PluginCommandTarget::Server.target_mode(), 1);
        assert_eq!(PluginCommandTarget::Server.client_id(), None);
        assert_eq!(i32::from(PluginCommandTarget::Server), 1);

        assert_eq!(PluginCommandTarget::Client(42).target_mode(), 2);
        assert_eq!(PluginCommandTarget::Client(42).client_id(), Some(42));
        assert_eq!(i32::from(PluginCommandTarget::Client(42)), 2);
    }
}
