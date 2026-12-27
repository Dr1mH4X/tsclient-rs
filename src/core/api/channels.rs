//! Channel query, management & subscription APIs.

use std::collections::HashMap;

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::client::view::{parse_channel, parse_channel_info};
use crate::core::command::{build_command_ordered, build_command_owned};
use crate::core::helpers;
use crate::core::types::{
    BannerMode, ChannelCreateProperties, ChannelEditProperties, ChannelInfo, ChannelListOptions,
    ChannelMatch, Codec,
};

use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS};

struct ChannelSettingsRef<'a> {
    topic: Option<&'a str>,
    description: Option<&'a str>,
    password: Option<&'a str>,
    has_password: Option<bool>,
    codec: Option<Codec>,
    codec_quality: Option<i32>,
    codec_latency_factor: Option<i32>,
    is_unencrypted: Option<bool>,
    max_clients: Option<i32>,
    max_family_clients: Option<i32>,
    is_max_clients_unlimited: Option<bool>,
    is_max_family_clients_unlimited: Option<bool>,
    is_max_family_clients_inherited: Option<bool>,
    order: Option<u64>,
    needed_talk_power: Option<i32>,
    is_permanent: Option<bool>,
    is_semi_permanent: Option<bool>,
    is_default: Option<bool>,
    delete_delay_ms: Option<u64>,
    name_phonetic: Option<&'a str>,
    banner_url: Option<&'a str>,
    banner_mode: Option<BannerMode>,
}

fn push_channel_settings(params: &mut Vec<(String, String)>, s: ChannelSettingsRef<'_>) {
    let push_bool = |out: &mut Vec<(String, String)>, key: &str, v: Option<bool>| {
        if let Some(b) = v {
            out.push((key.to_string(), if b { "1" } else { "0" }.to_string()));
        }
    };

    if let Some(v) = s.topic {
        params.push(("channel_topic".into(), v.to_string()));
    }
    if let Some(v) = s.description {
        params.push(("channel_description".into(), v.to_string()));
    }
    if let Some(v) = s.password {
        // Empty string clears password on wire (`channel_password=`); non-empty hashes via SHA-1 base64.
        params.push(("channel_password".into(), helpers::hash_password(v)));
    }
    push_bool(params, "channel_flag_password", s.has_password);
    if let Some(v) = s.codec {
        params.push(("channel_codec".into(), (v as i32).to_string()));
    }
    if let Some(v) = s.codec_quality {
        params.push(("channel_codec_quality".into(), v.to_string()));
    }
    if let Some(v) = s.codec_latency_factor {
        params.push(("channel_codec_latency_factor".into(), v.to_string()));
    }
    push_bool(params, "channel_codec_is_unencrypted", s.is_unencrypted);
    if let Some(v) = s.max_clients {
        params.push(("channel_maxclients".into(), v.to_string()));
    }
    if let Some(v) = s.max_family_clients {
        params.push(("channel_maxfamilyclients".into(), v.to_string()));
    }
    push_bool(
        params,
        "channel_flag_maxclients_unlimited",
        s.is_max_clients_unlimited,
    );
    push_bool(
        params,
        "channel_flag_maxfamilyclients_unlimited",
        s.is_max_family_clients_unlimited,
    );
    push_bool(
        params,
        "channel_flag_maxfamilyclients_inherited",
        s.is_max_family_clients_inherited,
    );
    if let Some(v) = s.order {
        params.push(("channel_order".into(), v.to_string()));
    }
    if let Some(v) = s.needed_talk_power {
        params.push(("channel_needed_talk_power".into(), v.to_string()));
    }
    push_bool(params, "channel_flag_permanent", s.is_permanent);
    push_bool(params, "channel_flag_semi_permanent", s.is_semi_permanent);
    push_bool(params, "channel_flag_default", s.is_default);
    if let Some(v) = s.delete_delay_ms {
        params.push((
            "channel_delete_delay".into(),
            helpers::to_wire_seconds(v).to_string(),
        ));
    }
    if let Some(v) = s.name_phonetic {
        params.push(("channel_name_phonetic".into(), v.to_string()));
    }
    if let Some(v) = s.banner_url {
        params.push(("channel_banner_gfx_url".into(), v.to_string()));
    }
    if let Some(v) = s.banner_mode {
        params.push(("channel_banner_mode".into(), (v as i32).to_string()));
    }
}

pub(crate) fn build_verify_channel_password_command(channel_id: u64, password: &str) -> String {
    let cid = channel_id.to_string();
    let hashed = helpers::hash_password(password);
    build_command_ordered(
        "verifychannelpassword",
        &[("cid", cid.as_str()), ("password", hashed.as_str())],
    )
}

/// Verify a channel plaintext password (`verifychannelpassword`); hashed with `hash_password` before sending. Error 781 becomes `Ok(false)`.
pub async fn verify_channel_password(
    client: &Client,
    channel_id: u64,
    password: &str,
) -> Result<bool, Error> {
    let cmd = build_verify_channel_password_command(channel_id, password);
    match client.exec_command(&cmd, QUERY_TIMEOUT_MS).await {
        Ok(()) => Ok(true),
        Err(err) if err.is_server_error_code(ErrorCode::ChannelInvalidPassword) => Ok(false),
        Err(err) => Err(err),
    }
}

pub(crate) fn build_create_channel_command(props: &ChannelCreateProperties) -> String {
    let mut params: Vec<(String, String)> = vec![("channel_name".into(), props.name.clone())];
    if let Some(parent_id) = props.parent_id
        && parent_id != 0
    {
        params.push(("cpid".into(), parent_id.to_string()));
    }
    push_channel_settings(
        &mut params,
        ChannelSettingsRef {
            topic: props.topic.as_deref(),
            description: props.description.as_deref(),
            password: props.password.as_deref(),
            has_password: props.has_password,
            codec: props.codec,
            codec_quality: props.codec_quality,
            codec_latency_factor: props.codec_latency_factor,
            is_unencrypted: props.is_unencrypted,
            max_clients: props.max_clients,
            max_family_clients: props.max_family_clients,
            is_max_clients_unlimited: props.is_max_clients_unlimited,
            is_max_family_clients_unlimited: props.is_max_family_clients_unlimited,
            is_max_family_clients_inherited: props.is_max_family_clients_inherited,
            order: props.order,
            needed_talk_power: props.needed_talk_power,
            is_permanent: props.is_permanent,
            is_semi_permanent: props.is_semi_permanent,
            is_default: props.is_default,
            delete_delay_ms: props.delete_delay_ms,
            name_phonetic: props.name_phonetic.as_deref(),
            banner_url: props.banner_url.as_deref(),
            banner_mode: props.banner_mode,
        },
    );
    build_command_owned("channelcreate", &params)
}

pub(crate) fn extract_created_channel_id(rows: &[HashMap<String, String>]) -> Option<u64> {
    rows.first()
        .and_then(|row| row.get("cid"))
        .filter(|raw| !raw.is_empty())
        .map(|raw| helpers::parse_u64(raw))
}

/// Create a channel and return its id (`channelcreate`); when the server does not return `cid`, recover it with `list_channels` by matching parent and name.
pub async fn create_channel(
    client: &Client,
    properties: &ChannelCreateProperties,
) -> Result<u64, Error> {
    let cmd = build_create_channel_command(properties);
    let rows = client
        .exec_command_with_response(&cmd, CMD_TIMEOUT_MS)
        .await?;
    if let Some(cid) = extract_created_channel_id(&rows) {
        return Ok(cid);
    }

    let parent_id = properties.parent_id.unwrap_or(0);
    let channels = list_channels(client, ChannelListOptions::default()).await?;
    channels
        .into_iter()
        .find(|c| c.name == properties.name && c.parent_id == parent_id)
        .map(|c| c.id)
        .ok_or_else(|| {
            Error::NoData(crate::core::errors::NoDataError::with_message(
                "channelcreate",
                format!(
                    "the server did not report the new channel \"{}\"",
                    properties.name
                ),
            ))
        })
}

pub(crate) fn build_edit_channel_command(channel_id: u64, props: &ChannelEditProperties) -> String {
    let mut params: Vec<(String, String)> = vec![("cid".into(), channel_id.to_string())];
    if let Some(ref name) = props.name {
        params.push(("channel_name".into(), name.clone()));
    }
    push_channel_settings(
        &mut params,
        ChannelSettingsRef {
            topic: props.topic.as_deref(),
            description: props.description.as_deref(),
            password: props.password.as_deref(),
            has_password: props.has_password,
            codec: props.codec,
            codec_quality: props.codec_quality,
            codec_latency_factor: props.codec_latency_factor,
            is_unencrypted: props.is_unencrypted,
            max_clients: props.max_clients,
            max_family_clients: props.max_family_clients,
            is_max_clients_unlimited: props.is_max_clients_unlimited,
            is_max_family_clients_unlimited: props.is_max_family_clients_unlimited,
            is_max_family_clients_inherited: props.is_max_family_clients_inherited,
            order: props.order,
            needed_talk_power: props.needed_talk_power,
            is_permanent: props.is_permanent,
            is_semi_permanent: props.is_semi_permanent,
            is_default: props.is_default,
            delete_delay_ms: props.delete_delay_ms,
            name_phonetic: props.name_phonetic.as_deref(),
            banner_url: props.banner_url.as_deref(),
            banner_mode: props.banner_mode,
        },
    );
    build_command_owned("channeledit", &params)
}

/// Edit channel properties (`channeledit`); only set fields are sent, `password` is hashed automatically, and `Some("")` clears it.
pub async fn edit_channel(
    client: &Client,
    channel_id: u64,
    properties: &ChannelEditProperties,
) -> Result<(), Error> {
    let cmd = build_edit_channel_command(channel_id, properties);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_delete_channel_command(channel_id: u64, force: bool) -> String {
    let cid = channel_id.to_string();
    let force_str = if force { "1" } else { "0" };
    build_command_ordered(
        "channeldelete",
        &[("cid", cid.as_str()), ("force", force_str)],
    )
}

/// Delete a channel (`channeldelete`); `force=true` kicks remaining members and deletes anyway.
pub async fn delete_channel(client: &Client, channel_id: u64, force: bool) -> Result<(), Error> {
    let cmd = build_delete_channel_command(channel_id, force);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_move_channel_command(
    channel_id: u64,
    parent_id: u64,
    order: Option<u64>,
) -> String {
    let mut params: Vec<(String, String)> = vec![
        ("cid".into(), channel_id.to_string()),
        ("cpid".into(), parent_id.to_string()),
    ];
    if let Some(ord) = order {
        params.push(("order".into(), ord.to_string()));
    }
    build_command_owned("channelmove", &params)
}

/// Move a channel under a new parent and optionally reorder siblings (`channelmove`).
pub async fn move_channel(
    client: &Client,
    channel_id: u64,
    parent_id: u64,
    order: Option<u64>,
) -> Result<(), Error> {
    let cmd = build_move_channel_command(channel_id, parent_id, order);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_find_channels_command(pattern: &str) -> String {
    build_command_ordered("channelfind", &[("pattern", pattern)])
}

pub(crate) fn parse_channel_matches(rows: &[HashMap<String, String>]) -> Vec<ChannelMatch> {
    rows.iter()
        .map(|row| ChannelMatch {
            id: helpers::parse_u64(row.get("cid").map(String::as_str).unwrap_or("")),
            name: row.get("channel_name").cloned().unwrap_or_default(),
        })
        .collect()
}

/// Search channels by name substring (`channelfind`); no match (errors 768 / 1281) returns an empty list.
pub async fn find_channels(client: &Client, pattern: &str) -> Result<Vec<ChannelMatch>, Error> {
    let cmd = build_find_channels_command(pattern);
    let data = match client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err)
            if err.is_server_error_code(ErrorCode::ChannelInvalidID)
                || err.is_server_error_code(ErrorCode::DatabaseEmptyResult) =>
        {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(parse_channel_matches(&data))
}

/// Fetch detailed configuration information for a channel via `channelinfo`.
pub async fn get_channel_info(client: &Client, channel_id: u64) -> Result<ChannelInfo, Error> {
    let cmd = build_command_ordered("channelinfo", &[("cid", &channel_id.to_string())]);
    let data = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .first()
        .ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new("channelinfo")))?;
    Ok(parse_channel_info(channel_id, row))
}

/// Fetch a channel's description via `channelgetdescription`.
pub async fn get_channel_description(client: &Client, channel_id: u64) -> Result<String, Error> {
    let cid = channel_id.to_string();
    let cmd = build_command_ordered("channelgetdescription", &[("cid", &cid)]);
    let data = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    data.into_iter()
        .find(|row| {
            row.get("cid").map(String::as_str) == Some(cid.as_str())
                && row.contains_key("channel_description")
        })
        .and_then(|mut row| row.remove("channel_description"))
        .ok_or_else(|| {
            Error::NoData(crate::core::errors::NoDataError::new(
                "channelgetdescription",
            ))
        })
}

pub(crate) fn build_list_channels_command(options: ChannelListOptions) -> String {
    let mut parts: Vec<&str> = vec!["channellist"];
    if options.topic {
        parts.push("-topic");
    }
    if options.flags {
        parts.push("-flags");
    }
    if options.voice {
        parts.push("-voice");
    }
    if options.limits {
        parts.push("-limits");
    }
    if options.icon {
        parts.push("-icon");
    }
    if options.seconds_empty {
        parts.push("-secondsempty");
    }
    if options.banners {
        parts.push("-banners");
    }
    parts.join(" ")
}

/// List every channel on the server, with extra fields controlled by [`ChannelListOptions`] (all on by default); an empty result (1281) returns an empty list.
pub async fn list_channels(
    client: &Client,
    options: ChannelListOptions,
) -> Result<Vec<ChannelInfo>, Error> {
    let cmd = build_list_channels_command(options);
    let data = match client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(data.iter().filter_map(parse_channel).collect())
}

/// Subscribe to one channel to receive its client roster and change notifications (`channelsubscribe`).
pub async fn subscribe_channel(client: &Client, channel_id: u64) -> Result<(), Error> {
    let cid = channel_id.to_string();
    let cmd = build_command_ordered("channelsubscribe", &[("cid", cid.as_str())]);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Unsubscribe from one channel (`channelunsubscribe`).
pub async fn unsubscribe_channel(client: &Client, channel_id: u64) -> Result<(), Error> {
    let cid = channel_id.to_string();
    let cmd = build_command_ordered("channelunsubscribe", &[("cid", cid.as_str())]);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Subscribe to every channel on the server (`channelsubscribeall`).
pub async fn subscribe_all_channels(client: &Client) -> Result<(), Error> {
    client
        .exec_command("channelsubscribeall", CMD_TIMEOUT_MS)
        .await
}

/// Unsubscribe from every channel except the current one (`channelunsubscribeall`).
pub async fn unsubscribe_all_channels(client: &Client) -> Result<(), Error> {
    client
        .exec_command("channelunsubscribeall", CMD_TIMEOUT_MS)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_list_command_builder_formats_all_and_subset_flags() {
        assert_eq!(
            build_list_channels_command(ChannelListOptions::default()),
            "channellist -topic -flags -voice -limits -icon -secondsempty -banners"
        );
        assert_eq!(
            build_list_channels_command(ChannelListOptions {
                topic: false,
                flags: true,
                voice: false,
                limits: false,
                icon: true,
                seconds_empty: false,
                banners: false,
            }),
            "channellist -flags -icon"
        );
        assert_eq!(
            build_list_channels_command(ChannelListOptions {
                topic: false,
                flags: false,
                voice: false,
                limits: false,
                icon: false,
                seconds_empty: false,
                banners: false,
            }),
            "channellist"
        );
    }

    #[test]
    fn verify_channel_password_hashes_plaintext() {
        assert_eq!(
            build_verify_channel_password_command(3, "secret"),
            "verifychannelpassword cid=3 password=5en6G6MezRroT3XKqkdPOmY\\/BfQ="
        );
        assert_eq!(
            build_verify_channel_password_command(3, ""),
            "verifychannelpassword cid=3 password="
        );
    }

    #[test]
    fn create_and_edit_channel_encode_all_settings_and_password_semantics() {
        let create = ChannelCreateProperties {
            name: "Main Room".into(),
            parent_id: Some(0), // 0 must be omitted
            topic: Some("Hi".into()),
            password: Some("secret".into()),
            codec: Some(Codec::OpusMusic),
            codec_quality: Some(8),
            is_permanent: Some(true),
            delete_delay_ms: Some(250), // positive <1s rounds up to 1s
            banner_mode: Some(BannerMode::AdjustKeepAspect),
            ..ChannelCreateProperties::default()
        };
        assert_eq!(
            build_create_channel_command(&create),
            "channelcreate channel_name=Main\\sRoom channel_topic=Hi channel_password=5en6G6MezRroT3XKqkdPOmY\\/BfQ= channel_codec=5 channel_codec_quality=8 channel_flag_permanent=1 channel_delete_delay=1 channel_banner_mode=2"
        );

        let sub = ChannelCreateProperties {
            name: "Sub".into(),
            parent_id: Some(12),
            ..ChannelCreateProperties::default()
        };
        assert_eq!(
            build_create_channel_command(&sub),
            "channelcreate channel_name=Sub cpid=12"
        );

        // Clearing password sends `channel_password=`, omitting keeps it unchanged.
        let edit_clear = ChannelEditProperties {
            password: Some(String::new()),
            topic: Some(String::new()),
            ..ChannelEditProperties::default()
        };
        assert_eq!(
            build_edit_channel_command(5, &edit_clear),
            "channeledit cid=5 channel_topic= channel_password="
        );

        let edit_keep = ChannelEditProperties {
            name: Some("Renamed".into()),
            ..ChannelEditProperties::default()
        };
        assert_eq!(
            build_edit_channel_command(5, &edit_keep),
            "channeledit cid=5 channel_name=Renamed"
        );
    }

    #[test]
    fn delete_move_and_find_channel_builders_match_wire_format() {
        assert_eq!(
            build_delete_channel_command(5, true),
            "channeldelete cid=5 force=1"
        );
        assert_eq!(
            build_delete_channel_command(5, false),
            "channeldelete cid=5 force=0"
        );
        assert_eq!(
            build_move_channel_command(5, 2, None),
            "channelmove cid=5 cpid=2"
        );
        assert_eq!(
            build_move_channel_command(5, 2, Some(0)),
            "channelmove cid=5 cpid=2 order=0"
        );
        assert_eq!(
            build_move_channel_command(5, 2, Some(9)),
            "channelmove cid=5 cpid=2 order=9"
        );
        assert_eq!(
            build_find_channels_command("Main Hall"),
            "channelfind pattern=Main\\sHall"
        );

        let rows = vec![
            HashMap::from([
                ("cid".to_string(), "4".to_string()),
                ("channel_name".to_string(), "Main Hall".to_string()),
            ]),
            HashMap::from([
                ("cid".to_string(), "9".to_string()),
                ("channel_name".to_string(), "Hall 2".to_string()),
            ]),
        ];
        assert_eq!(
            parse_channel_matches(&rows),
            vec![
                ChannelMatch {
                    id: 4,
                    name: "Main Hall".into()
                },
                ChannelMatch {
                    id: 9,
                    name: "Hall 2".into()
                },
            ]
        );
        assert_eq!(
            extract_created_channel_id(&[HashMap::from([("cid".to_string(), "17".to_string())])]),
            Some(17)
        );
        assert_eq!(extract_created_channel_id(&[]), None);
    }
}
