//! Event payloads, voice/whisper types, and the `Event` enum.

use std::collections::HashMap;

use bytes::Bytes;

use crate::core::errors::Error;

use super::channel::{ChannelChanges, ChannelInfo};
use super::client::{ClientChanges, ClientInfo};
use super::server::ServerInfo;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewReadyEvent {
    pub revision: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewChangedEvent {
    pub revision: u64,
}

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

/// Catch-all notification payload delivered for every `notify*` row from the server
/// (mirrors JS `EventMap["notification"]`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct NotificationEvent {
    pub name: String,
    pub params: HashMap<String, String>,
}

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
    /// Catch-all notification delivered for every `notify*` row, modeled or not (JS `notification`).
    Notification(NotificationEvent),
    RawNotification {
        name: String,
        items: Vec<HashMap<String, String>>,
    },
    NotificationOverflow {
        queue: String,
    },
}

impl Event {
    /// Return the canonical [`super::enums::EventName`] for this event if it is part of the JS `EventMap`.
    pub const fn event_name(&self) -> Option<super::enums::EventName> {
        use super::enums::EventName;
        match self {
            Self::TextMessage(_) => Some(EventName::TextMessage),
            Self::ClientEnter(_) => Some(EventName::ClientEnter),
            Self::ClientLeave(_) => Some(EventName::ClientLeave),
            Self::ClientMoved(_) => Some(EventName::ClientMoved),
            Self::ChannelCreated(_) => Some(EventName::ChannelCreated),
            Self::ChannelEdited(_) => Some(EventName::ChannelEdited),
            Self::ChannelMoved(_) => Some(EventName::ChannelMoved),
            Self::ChannelDeleted(_) => Some(EventName::ChannelDeleted),
            Self::ChannelDescriptionChanged(_) => Some(EventName::ChannelDescriptionChanged),
            Self::ChannelPasswordChanged(_) => Some(EventName::ChannelPasswordChanged),
            Self::ServerEdited(_) => Some(EventName::ServerEdited),
            Self::ClientUpdated(_) => Some(EventName::ClientUpdated),
            Self::ClientServerGroupAdded(_) => Some(EventName::ClientServerGroupAdded),
            Self::ClientServerGroupRemoved(_) => Some(EventName::ClientServerGroupRemoved),
            Self::ClientChannelGroupChanged(_) => Some(EventName::ClientChannelGroupChanged),
            Self::ChannelSubscribed(_) => Some(EventName::ChannelSubscribed),
            Self::ChannelUnsubscribed(_) => Some(EventName::ChannelUnsubscribed),
            Self::PluginCommand(_) => Some(EventName::PluginCommand),
            Self::ClientChatComposing(_) => Some(EventName::ClientChatComposing),
            Self::ClientChatClosed(_) => Some(EventName::ClientChatClosed),
            Self::ViewReady(_) => Some(EventName::ViewReady),
            Self::ViewChanged(_) => Some(EventName::ViewChanged),
            Self::Poked(_) => Some(EventName::Poked),
            Self::VoiceData(_) => Some(EventName::VoiceData),
            Self::Notification(_) => Some(EventName::Notification),
            Self::Connected(_) => Some(EventName::Connected),
            Self::Disconnected(_) => Some(EventName::Disconnected),
            Self::Kicked(_) => Some(EventName::Kicked),
            Self::ServerInfoUpdated(_)
            | Self::OwnPermissionsChanged
            | Self::RawNotification { .. }
            | Self::NotificationOverflow { .. } => None,
        }
    }

    /// Whether this event originates from a server notification (JS `ServerEventName`).
    pub const fn is_server_event(&self) -> bool {
        matches!(
            self,
            Self::TextMessage(_)
                | Self::ClientEnter(_)
                | Self::ClientLeave(_)
                | Self::ClientMoved(_)
                | Self::ChannelCreated(_)
                | Self::ChannelEdited(_)
                | Self::ChannelMoved(_)
                | Self::ChannelDeleted(_)
                | Self::ChannelDescriptionChanged(_)
                | Self::ChannelPasswordChanged(_)
                | Self::ServerEdited(_)
                | Self::ClientUpdated(_)
                | Self::ClientServerGroupAdded(_)
                | Self::ClientServerGroupRemoved(_)
                | Self::ClientChannelGroupChanged(_)
                | Self::ChannelSubscribed(_)
                | Self::ChannelUnsubscribed(_)
                | Self::PluginCommand(_)
                | Self::ClientChatComposing(_)
                | Self::ClientChatClosed(_)
                | Self::Poked(_)
                | Self::Notification(_)
                | Self::RawNotification { .. }
        )
    }
}
