//! Stateless wire-row and diff parsers for channels, clients, and groups, aligned with `teamspeak-js/src/core/api/parse.ts`.

use std::collections::HashMap;

use crate::helpers::parse_u64;
use crate::types::{
    ChannelChanges, ChannelGroup, ChannelInfo, ClientChanges, ClientInfo, Patch, ServerGroup,
};

// ---- Channel rows, diff parsing, and group row parsing -------------------------

/// Parse one `channellist` row; returns `None` when `cid` is missing or 0.
pub fn parse_channel(params: &HashMap<String, String>) -> Option<ChannelInfo> {
    let id = parse_u64(params.get("cid")?);
    if id == 0 {
        return None;
    }
    Some(parse_channel_info(id, params))
}

/// Parse one `channelinfo` row (`channelinfo` omits `cid`, so the caller passes it in).
pub fn parse_channel_info(id: u64, params: &HashMap<String, String>) -> ChannelInfo {
    let base = ChannelInfo {
        id,
        ..ChannelInfo::default()
    };
    let changes = parse_channel_changes(params);
    apply_channel_changes(&base, &changes)
}

const CREATED_CHANNEL_DEFAULTS: &[(&str, &str)] = &[
    ("channel_name", ""),
    ("channel_topic", ""),
    ("channel_codec", "4"),
    ("channel_codec_quality", "5"),
    ("channel_maxclients", "-1"),
    ("channel_maxfamilyclients", "-1"),
    ("channel_order", "0"),
    ("channel_flag_permanent", "0"),
    ("channel_flag_semi_permanent", "0"),
    ("channel_flag_default", "0"),
    ("channel_flag_password", "0"),
    ("channel_codec_latency_factor", "1"),
    ("channel_delete_delay", "0"),
    ("channel_flag_maxclients_unlimited", "1"),
    ("channel_flag_maxfamilyclients_unlimited", "1"),
    ("channel_flag_maxfamilyclients_inherited", "0"),
    ("channel_needed_talk_power", "0"),
    ("channel_forced_silence", "0"),
    ("channel_name_phonetic", ""),
    ("channel_icon_id", "0"),
    ("channel_banner_gfx_url", ""),
    ("channel_banner_mode", "0"),
];

pub(crate) fn build_created_channel(id: u64, changes: &ChannelChanges) -> ChannelInfo {
    let defaults: HashMap<String, String> = CREATED_CHANNEL_DEFAULTS
        .iter()
        .map(|(key, value)| ((*key).to_string(), (*value).to_string()))
        .collect();
    let base = parse_channel_info(id, &defaults);
    apply_channel_changes(&base, changes)
}

/// Parse only the channel attribute keys present in the row into [`ChannelChanges`]; clearable fields produce [`Patch::Clear`] for empty / 0 / negative values.
pub fn parse_channel_changes(params: &HashMap<String, String>) -> ChannelChanges {
    let mut c = ChannelChanges::default();

    if params.contains_key("pid") || params.contains_key("cpid") {
        let pid = params.get("pid").map(|v| parse_u64(v)).unwrap_or(0);
        let parent_id = if pid != 0 {
            pid
        } else {
            params.get("cpid").map(|v| parse_u64(v)).unwrap_or(0)
        };
        c.parent_id = Some(parent_id);
    }
    if let Some(v) = params.get("channel_order") {
        c.order = Some(parse_u64(v));
    }
    if let Some(v) = params.get("channel_name") {
        c.name = Some(v.clone());
    }
    if let Some(v) = params.get("channel_topic") {
        c.topic = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("channel_description") {
        c.description = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("channel_flag_password") {
        c.password_protected = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_flag_default") {
        c.is_default = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_flag_permanent") {
        c.is_permanent = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_flag_semi_permanent") {
        c.is_semi_permanent = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_codec") {
        c.codec = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_codec_quality") {
        c.codec_quality = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_maxclients") {
        c.max_clients = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_maxfamilyclients") {
        c.max_family_clients = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_flag_maxclients_unlimited") {
        c.is_max_clients_unlimited = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_flag_maxfamilyclients_unlimited") {
        c.is_max_family_clients_unlimited = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_flag_maxfamilyclients_inherited") {
        c.is_max_family_clients_inherited = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("total_clients") {
        c.total_clients = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("total_clients_family") {
        c.total_family_clients = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_needed_subscribe_power") {
        c.needed_subscribe_power = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_needed_talk_power") {
        c.needed_talk_power = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_icon_id") {
        c.icon_id = match parse_icon_id(v) {
            Some(id) => Patch::Set(id),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("channel_unique_identifier") {
        c.uid = if v.is_empty() {
            Patch::Clear
        } else {
            Patch::Set(v.clone())
        };
    }
    if let Some(v) = params.get("channel_codec_latency_factor") {
        c.codec_latency_factor = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("channel_codec_is_unencrypted") {
        c.is_unencrypted = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_delete_delay") {
        c.delete_delay_ms = Patch::Set(parse_duration_secs_ms(v));
    }
    if let Some(v) = params.get("channel_name_phonetic") {
        c.name_phonetic = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("channel_forced_silence") {
        c.is_forced_silence = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("channel_banner_gfx_url") {
        c.banner_url = if v.is_empty() {
            Patch::Clear
        } else {
            Patch::Set(v.clone())
        };
    }
    if let Some(v) = params.get("channel_banner_mode") {
        c.banner_mode = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("seconds_empty") {
        c.empty_for_ms = match parse_empty_for_ms(v) {
            Some(ms) => Patch::Set(ms),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("channel_storage_quota") {
        c.storage_quota = Patch::Set(parse_i64_num(v));
    }
    if let Some(v) = params.get("channel_filepath") {
        c.file_path = Patch::Set(v.clone());
    }

    c
}

/// Merge [`ChannelChanges`] into [`ChannelInfo`] without mutation and return a new record.
pub fn apply_channel_changes(entry: &ChannelInfo, changes: &ChannelChanges) -> ChannelInfo {
    let mut next = entry.clone();

    if let Some(v) = changes.parent_id {
        next.parent_id = v;
    }
    if let Some(v) = changes.order {
        next.order = v;
    }
    if let Some(v) = &changes.name {
        next.name = v.clone();
    }

    changes.topic.apply_to(&mut next.topic);
    changes.description.apply_to(&mut next.description);
    changes
        .password_protected
        .apply_to(&mut next.password_protected);
    changes.is_default.apply_to(&mut next.is_default);
    changes.is_permanent.apply_to(&mut next.is_permanent);
    changes
        .is_semi_permanent
        .apply_to(&mut next.is_semi_permanent);
    changes.codec.apply_to(&mut next.codec);
    changes.codec_quality.apply_to(&mut next.codec_quality);
    changes.max_clients.apply_to(&mut next.max_clients);
    changes
        .max_family_clients
        .apply_to(&mut next.max_family_clients);
    changes
        .is_max_clients_unlimited
        .apply_to(&mut next.is_max_clients_unlimited);
    changes
        .is_max_family_clients_unlimited
        .apply_to(&mut next.is_max_family_clients_unlimited);
    changes
        .is_max_family_clients_inherited
        .apply_to(&mut next.is_max_family_clients_inherited);
    changes.total_clients.apply_to(&mut next.total_clients);
    changes
        .total_family_clients
        .apply_to(&mut next.total_family_clients);
    changes
        .needed_subscribe_power
        .apply_to(&mut next.needed_subscribe_power);
    changes
        .needed_talk_power
        .apply_to(&mut next.needed_talk_power);
    changes.icon_id.apply_to(&mut next.icon_id);
    changes.uid.apply_to(&mut next.uid);
    changes
        .codec_latency_factor
        .apply_to(&mut next.codec_latency_factor);
    changes.is_unencrypted.apply_to(&mut next.is_unencrypted);
    changes.delete_delay_ms.apply_to(&mut next.delete_delay_ms);
    changes.name_phonetic.apply_to(&mut next.name_phonetic);
    changes
        .is_forced_silence
        .apply_to(&mut next.is_forced_silence);
    changes.banner_url.apply_to(&mut next.banner_url);
    changes.banner_mode.apply_to(&mut next.banner_mode);
    changes.empty_for_ms.apply_to(&mut next.empty_for_ms);
    changes.storage_quota.apply_to(&mut next.storage_quota);
    changes.file_path.apply_to(&mut next.file_path);

    next
}

/// Parse one `servergrouplist` / `notifyservergrouplist` row; returns `None` when `sgid` is missing or 0.
pub fn parse_server_group(params: &HashMap<String, String>) -> Option<ServerGroup> {
    let id = parse_u64(params.get("sgid")?);
    if id == 0 {
        return None;
    }
    Some(ServerGroup {
        id,
        name: params.get("name").cloned().unwrap_or_default(),
        group_type: params
            .get("type")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        icon_id: params.get("iconid").and_then(|v| parse_icon_id(v)),
        save_db: params.get("savedb").map(|v| parse_flag(v)).unwrap_or(false),
        sort_id: params
            .get("sortid")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        name_mode: params
            .get("namemode")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        modify_power: params
            .get("n_modifyp")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        member_add_power: params
            .get("n_member_addp")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        member_remove_power: params
            .get("n_member_removep")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
    })
}

/// Parse one `channelgrouplist` / `notifychannelgrouplist` row; returns `None` when `cgid` is missing or 0.
pub fn parse_channel_group(params: &HashMap<String, String>) -> Option<ChannelGroup> {
    let id = parse_u64(params.get("cgid")?);
    if id == 0 {
        return None;
    }
    Some(ChannelGroup {
        id,
        name: params.get("name").cloned().unwrap_or_default(),
        group_type: params
            .get("type")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        icon_id: params.get("iconid").and_then(|v| parse_icon_id(v)),
        save_db: params.get("savedb").map(|v| parse_flag(v)).unwrap_or(false),
        sort_id: params
            .get("sortid")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        name_mode: params
            .get("namemode")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        modify_power: params
            .get("n_modifyp")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        member_add_power: params
            .get("n_member_addp")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
        member_remove_power: params
            .get("n_member_removep")
            .map(|v| parse_i32_num(v))
            .unwrap_or_default(),
    })
}

// ---- Client rows, diff parsing, and merging (aligned with JS `parseClient` / `parseClientChanges` / `applyClientChanges`) ----

/// Parse a full [`ClientInfo`] from a `clientlist` or `notifycliententerview` row; returns `None` when `clid` is missing or 0.
pub fn parse_client(params: &HashMap<String, String>) -> Option<ClientInfo> {
    let id = parse_client_id(params)?;
    let base = ClientInfo {
        id,
        ..ClientInfo::default()
    };
    let changes = parse_client_changes(params);
    Some(apply_client_changes(&base, &changes))
}

/// Parse only the client attribute keys present in the row into [`ClientChanges`]; clearable fields produce [`Patch::Clear`] for empty / 0 values.
pub fn parse_client_changes(params: &HashMap<String, String>) -> ClientChanges {
    let mut c = ClientChanges::default();

    if let Some(v) = params.get("client_nickname") {
        c.nickname = Some(v.clone());
    }
    if let Some(v) = params.get("client_type") {
        c.r#type = Some(parse_i32_num(v));
    }
    if let Some(v) = params.get("cid").or_else(|| params.get("ctid")) {
        c.channel_id = Some(parse_u64(v));
    }
    if let Some(v) = params.get("client_database_id") {
        c.database_id = Some(parse_u64(v));
    }

    if let Some(v) = params.get("client_unique_identifier") {
        c.uid = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_servergroups") {
        c.server_groups = Patch::Set(parse_server_groups(v));
    }
    if let Some(v) = params.get("client_away") {
        c.away = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_away_message") {
        c.away_message = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_is_recording") {
        c.is_recording = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_is_talker") {
        c.is_talker = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_channel_group_id") {
        c.channel_group_id = Patch::Set(parse_u64(v));
    }
    if let Some(v) = params.get("client_channel_group_inherited_channel_id") {
        c.channel_group_inherited_channel_id = Patch::Set(parse_u64(v));
    }
    if let Some(v) = params.get("client_created") {
        c.created_at_ms = match parse_timestamp_ms(v) {
            Some(ms) => Patch::Set(ms),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("client_lastconnected") {
        c.last_connected_at_ms = match parse_timestamp_ms(v) {
            Some(ms) => Patch::Set(ms),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("client_idle_time") {
        c.idle_time_ms = Patch::Set(parse_u64(v));
    }
    if let Some(v) = params.get("client_input_muted") {
        c.input_muted = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_output_muted") {
        c.output_muted = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_outputonly_muted") {
        c.output_only_muted = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_input_hardware") {
        c.input_hardware = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_output_hardware") {
        c.output_hardware = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_is_channel_commander") {
        c.channel_commander = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_is_priority_speaker") {
        c.is_priority_speaker = Patch::Set(parse_flag(v));
    }
    if let Some(v) = params.get("client_talk_power") {
        c.talk_power = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("client_talk_request") {
        c.is_requesting_talk = Patch::Set(parse_flag(v));
        c.talk_requested_at_ms = match parse_timestamp_ms(v) {
            Some(ms) => Patch::Set(ms),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("client_talk_request_msg") {
        c.talk_request_message = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_description") {
        c.description = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_meta_data") {
        c.meta_data = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_flag_avatar") {
        c.avatar_hash = if v.is_empty() {
            Patch::Clear
        } else {
            Patch::Set(v.clone())
        };
    }
    if let Some(v) = params.get("client_icon_id") {
        c.icon_id = match parse_icon_id(v) {
            Some(id) => Patch::Set(id),
            None => Patch::Clear,
        };
    }
    if let Some(v) = params.get("client_nickname_phonetic") {
        c.nickname_phonetic = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_unread_messages") {
        c.unread_messages = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("client_needed_serverquery_view_power") {
        c.needed_serverquery_view_power = Patch::Set(parse_i32_num(v));
    }
    if let Some(v) = params.get("client_country") {
        c.country = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_version") {
        c.version = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_platform") {
        c.platform = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("connection_client_ip") {
        c.ip = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_badges") {
        c.badges = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_signed_badges") {
        c.signed_badges = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_myteamspeak_id") {
        c.myteamspeak_id = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_myteamspeak_avatar") {
        c.myteamspeak_avatar = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_integrations") {
        c.integrations = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_user_tag") {
        c.user_tag = Patch::Set(v.clone());
    }
    if let Some(v) = params.get("client_is_streaming") {
        c.is_streaming = Patch::Set(parse_flag(v));
    }

    c
}

/// Merge [`ClientChanges`] into [`ClientInfo`] without mutation and return a new record.
pub fn apply_client_changes(entry: &ClientInfo, changes: &ClientChanges) -> ClientInfo {
    let mut next = entry.clone();

    if let Some(v) = &changes.nickname {
        next.nickname = v.clone();
    }
    if let Some(v) = changes.r#type {
        next.r#type = v;
    }
    if let Some(v) = changes.channel_id {
        next.channel_id = v;
    }
    if let Some(v) = changes.database_id {
        next.database_id = v;
    }

    changes.uid.apply_to(&mut next.uid);
    changes.server_groups.apply_to(&mut next.server_groups);
    changes.away.apply_to(&mut next.away);
    changes.away_message.apply_to(&mut next.away_message);
    changes.is_recording.apply_to(&mut next.is_recording);
    changes.is_talker.apply_to(&mut next.is_talker);
    changes
        .channel_group_id
        .apply_to(&mut next.channel_group_id);
    changes
        .channel_group_inherited_channel_id
        .apply_to(&mut next.channel_group_inherited_channel_id);
    changes.created_at_ms.apply_to(&mut next.created_at_ms);
    changes
        .last_connected_at_ms
        .apply_to(&mut next.last_connected_at_ms);
    changes.idle_time_ms.apply_to(&mut next.idle_time_ms);
    changes.input_muted.apply_to(&mut next.input_muted);
    changes.output_muted.apply_to(&mut next.output_muted);
    changes
        .output_only_muted
        .apply_to(&mut next.output_only_muted);
    changes.input_hardware.apply_to(&mut next.input_hardware);
    changes.output_hardware.apply_to(&mut next.output_hardware);
    changes
        .channel_commander
        .apply_to(&mut next.channel_commander);
    changes
        .is_priority_speaker
        .apply_to(&mut next.is_priority_speaker);
    changes.talk_power.apply_to(&mut next.talk_power);
    changes
        .is_requesting_talk
        .apply_to(&mut next.is_requesting_talk);
    changes
        .talk_requested_at_ms
        .apply_to(&mut next.talk_requested_at_ms);
    changes
        .talk_request_message
        .apply_to(&mut next.talk_request_message);
    changes.description.apply_to(&mut next.description);
    changes.meta_data.apply_to(&mut next.meta_data);
    changes.avatar_hash.apply_to(&mut next.avatar_hash);
    changes.icon_id.apply_to(&mut next.icon_id);
    changes
        .nickname_phonetic
        .apply_to(&mut next.nickname_phonetic);
    changes.unread_messages.apply_to(&mut next.unread_messages);
    changes
        .needed_serverquery_view_power
        .apply_to(&mut next.needed_serverquery_view_power);
    changes.country.apply_to(&mut next.country);
    changes.version.apply_to(&mut next.version);
    changes.platform.apply_to(&mut next.platform);
    changes.ip.apply_to(&mut next.ip);
    changes.badges.apply_to(&mut next.badges);
    changes.signed_badges.apply_to(&mut next.signed_badges);
    changes.myteamspeak_id.apply_to(&mut next.myteamspeak_id);
    changes
        .myteamspeak_avatar
        .apply_to(&mut next.myteamspeak_avatar);
    changes.integrations.apply_to(&mut next.integrations);
    changes.user_tag.apply_to(&mut next.user_tag);
    changes.is_streaming.apply_to(&mut next.is_streaming);

    next
}

// ---- Parsing helpers -----------------------------------------------------------

/// Icon ID parsing aligned with JS `parseIconID`: `0` and invalid values normalize to `None`;
/// signed 32-bit and sign-extended 64-bit forms convert to unsigned `u32`.
pub(crate) fn parse_icon_id(value: &str) -> Option<u32> {
    let value = value.trim().parse::<i128>().ok()?;
    const SIGN_EXTENDED_MIN: i128 = (u64::MAX as i128) - (1 << 31) + 1;
    let value = if (SIGN_EXTENDED_MIN..=u64::MAX as i128).contains(&value) {
        value - (1i128 << 64)
    } else {
        value
    };
    if !(-(1i128 << 31)..(1i128 << 32)).contains(&value) {
        return None;
    }
    let id = value as i64 as u32;
    (id != 0).then_some(id)
}

fn parse_client_id(params: &HashMap<String, String>) -> Option<i32> {
    let raw = params.get("clid")?;
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let id = raw.parse::<u16>().ok().map(i32::from)?;
    (id != 0).then_some(id)
}

fn parse_i32_num(value: &str) -> i32 {
    if value.is_empty() {
        return 0;
    }
    if let Ok(v) = value.parse::<i32>() {
        return v;
    }
    match value.parse::<f64>() {
        Ok(v) if v.is_finite() => v as i32,
        _ => 0,
    }
}

fn parse_i64_num(value: &str) -> i64 {
    if value.is_empty() {
        return 0;
    }
    if let Ok(v) = value.parse::<i64>() {
        return v;
    }
    match value.parse::<f64>() {
        Ok(v) if v.is_finite() => v as i64,
        _ => 0,
    }
}

pub(crate) fn parse_duration_secs_ms(value: &str) -> u64 {
    let secs = parse_i64_num(value);
    if secs <= 0 {
        0
    } else {
        (secs as u64).saturating_mul(1000)
    }
}

fn parse_empty_for_ms(value: &str) -> Option<u64> {
    if value.is_empty() {
        return Some(0);
    }
    let secs = if let Ok(v) = value.parse::<i64>() {
        v
    } else if let Ok(v) = value.parse::<f64>()
        && v.is_finite()
    {
        v as i64
    } else {
        return Some(0);
    };
    if secs < 0 {
        None
    } else {
        Some((secs as u64).saturating_mul(1000))
    }
}

fn parse_flag(value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    match value.parse::<f64>() {
        Ok(v) if !v.is_nan() => v != 0.0,
        _ => false,
    }
}

fn parse_server_groups(value: &str) -> Vec<u64> {
    if value.is_empty() {
        return Vec::new();
    }
    value
        .split(',')
        .filter_map(|token| {
            if token.is_empty() || token.len() > 20 || !token.bytes().all(|b| b.is_ascii_digit()) {
                return None;
            }
            token.parse::<u64>().ok()
        })
        .collect()
}

/// Parse a multi-unit Unix timestamp (seconds / milliseconds / microseconds / nanoseconds) into epoch milliseconds, aligned with JS `date()`.
pub(crate) fn parse_timestamp_ms(raw: &str) -> Option<i64> {
    const MAX_UNIX_SECONDS: i128 = 100_000_000_000;
    const MAX_UNIX_MILLIS: i128 = 100_000_000_000_000;
    const MAX_UNIX_MICROS: i128 = 100_000_000_000_000_000;

    if raw.is_empty() {
        return None;
    }
    let digits = raw.strip_prefix('-').unwrap_or(raw);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let value = raw.parse::<i128>().ok()?;
    if value <= 0 {
        return None;
    }
    let ms = if value < MAX_UNIX_SECONDS {
        value * 1000
    } else if value < MAX_UNIX_MILLIS {
        value
    } else if value < MAX_UNIX_MICROS {
        value / 1000
    } else {
        value / 1_000_000
    };
    i64::try_from(ms).ok()
}
