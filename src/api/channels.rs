//! Channel query & subscription APIs.

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::command::build_command_ordered;
use crate::types::{ChannelInfo, ChannelListOptions};
use crate::view::{parse_channel, parse_channel_info};

use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS};

/// Fetch detailed configuration information for a channel via `channelinfo`.
pub async fn get_channel_info(client: &Client, channel_id: u64) -> Result<ChannelInfo, Error> {
    let cmd = build_command_ordered("channelinfo", &[("cid", &channel_id.to_string())]);
    let data = client
        .exec_command_with_response(&cmd, QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .first()
        .ok_or_else(|| Error::Teamspeak(format!("no data returned for channel {channel_id}")))?;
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
        .ok_or_else(|| Error::Teamspeak(format!("no data returned for channel {channel_id}")))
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

/// 列出服务器上全部频道，按 [`ChannelListOptions`] 控制附加字段（默认全开）；空结果（1281）返回空列表。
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

/// 订阅单个频道以接收该频道内的客户端名册与变更通知（`channelsubscribe`）。
pub async fn subscribe_channel(client: &Client, channel_id: u64) -> Result<(), Error> {
    let cid = channel_id.to_string();
    let cmd = build_command_ordered("channelsubscribe", &[("cid", cid.as_str())]);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// 取消订阅单个频道（`channelunsubscribe`）。
pub async fn unsubscribe_channel(client: &Client, channel_id: u64) -> Result<(), Error> {
    let cid = channel_id.to_string();
    let cmd = build_command_ordered("channelunsubscribe", &[("cid", cid.as_str())]);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// 订阅服务器上全部频道（`channelsubscribeall`）。
pub async fn subscribe_all_channels(client: &Client) -> Result<(), Error> {
    client
        .exec_command("channelsubscribeall", CMD_TIMEOUT_MS)
        .await
}

/// 取消订阅除当前所在频道外的全部频道（`channelunsubscribeall`）。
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
}
