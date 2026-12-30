//! Client entity models, change diffs, query options, connection stats, and status types.

use crate::client::transport::PacketLoss;

use super::enums::Patch;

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
    /// Target channel plaintext password; encoded by the transport (`cpw`). `None` omits `cpw`; `Some("")` sends `cpw=`.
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
    pub input_hardware: Option<bool>,
    pub output_hardware: Option<bool>,
    pub is_channel_commander: Option<bool>,
    pub is_recording: Option<bool>,
    pub is_requesting_talk: Option<bool>,
    pub talk_request_message: Option<String>,
    pub avatar: Option<String>,
    pub badges: Option<String>,
    pub meta_data: Option<String>,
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
    pub port: Option<i64>,
    pub sent: ClientTrafficByClass,
    pub received: ClientTrafficByClass,
    pub server_to_client_loss: PacketLoss,
    pub client_to_server_loss: PacketLoss,
    pub file_transfer_bandwidth_sent: u64,
    pub file_transfer_bandwidth_received: u64,
}

/// Where a client is in its connection's life, matching `teamspeak-js` `ClientStatus`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "lowercase")
)]
pub enum ClientStatus {
    /// Not connected: before `connect()`, after `disconnect()`, or after a drop.
    Disconnected,
    /// Connecting: `connect()` is waiting for the handshake.
    Connecting,
    /// Connected: the handshake completed and commands can be sent.
    Connected,
}

impl ClientStatus {
    pub const ALL: &'static [Self] = &[Self::Disconnected, Self::Connecting, Self::Connected];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disconnected => "disconnected",
            Self::Connecting => "connecting",
            Self::Connected => "connected",
        }
    }
}

impl std::fmt::Display for ClientStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Error returned when parsing an unrecognized [`ClientStatus`] string.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseClientStatusError(pub String);

impl std::fmt::Display for ParseClientStatusError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "unknown client status: {:?}", self.0)
    }
}

impl std::error::Error for ParseClientStatusError {}

impl std::str::FromStr for ClientStatus {
    type Err = ParseClientStatusError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "disconnected" => Ok(Self::Disconnected),
            "connecting" => Ok(Self::Connecting),
            "connected" => Ok(Self::Connected),
            _ => Err(ParseClientStatusError(s.to_string())),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_status_as_str_display_and_from_str() {
        let cases = [
            (ClientStatus::Disconnected, "disconnected"),
            (ClientStatus::Connecting, "connecting"),
            (ClientStatus::Connected, "connected"),
        ];
        for (status, expected) in cases {
            assert_eq!(status.as_str(), expected);
            assert_eq!(status.to_string(), expected);
            assert_eq!(expected.parse::<ClientStatus>(), Ok(status));
        }

        for invalid in [
            "",
            "Connected",
            "DISCONNECTED",
            "0",
            "1",
            "2",
            "offline",
            " connected",
        ] {
            let err = invalid
                .parse::<ClientStatus>()
                .expect_err("invalid client status must fail to parse");
            assert_eq!(err, ParseClientStatusError(invalid.to_string()));
            assert!(err.to_string().contains(invalid));
        }
    }

    #[cfg(any(feature = "open-protocol", feature = "stream", feature = "s3"))]
    #[test]
    fn client_status_serde_json_roundtrip() {
        let cases = [
            (ClientStatus::Disconnected, r#""disconnected""#),
            (ClientStatus::Connecting, r#""connecting""#),
            (ClientStatus::Connected, r#""connected""#),
        ];
        for (status, expected_json) in cases {
            let json = serde_json::to_string(&status).expect("serialize ClientStatus");
            assert_eq!(json, expected_json);
            let parsed: ClientStatus =
                serde_json::from_str(&json).expect("deserialize ClientStatus");
            assert_eq!(parsed, status);
        }

        for invalid_json in [
            "0",
            "1",
            "2",
            r#""Connected""#,
            r#""Disconnected""#,
            r#""unknown""#,
        ] {
            assert!(
                serde_json::from_str::<ClientStatus>(invalid_json).is_err(),
                "expected invalid JSON to fail: {invalid_json}"
            );
        }
    }
}
