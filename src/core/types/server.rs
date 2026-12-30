//! Virtual server entity models, connection statistics, server groups, and ban types.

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
