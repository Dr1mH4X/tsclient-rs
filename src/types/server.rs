//! Virtual server entity models, connection statistics, server groups, and ban types.

use std::collections::HashMap;

use super::enums::{BannerMode, CodecEncryptionMode, HostMessageMode};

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
