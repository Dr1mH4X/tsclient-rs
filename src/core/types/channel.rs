//! Channel entity models, change diffs, edit properties, and channel group types.

use super::enums::{BannerMode, Codec, Patch};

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
