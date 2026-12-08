//! Server & group listing APIs.

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::types::{ChannelGroup, ServerGroup, ServerInfo};
use crate::view::{parse_channel_group, parse_server_group};

use super::QUERY_TIMEOUT_MS;

/// 主动发送 `serverinfo` 查询虚拟服务器配置与运行态信息，并将非计数器字段合并进本地缓存。
pub async fn get_server_info(client: &Client) -> Result<ServerInfo, Error> {
    let data = client
        .exec_command_with_response("serverinfo", QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .into_iter()
        .next()
        .ok_or_else(|| Error::Teamspeak("no data returned for serverinfo".into()))?;
    client.apply_server_info_response(&row);
    Ok(crate::server_info::build_server_info(&row))
}

/// 主动发送 `servergetvariables` 刷新可变服务器属性，并返回合并后的 [`ServerInfo`]。
pub async fn get_server_variables(client: &Client) -> Result<ServerInfo, Error> {
    let data = client
        .exec_command_with_response("servergetvariables", QUERY_TIMEOUT_MS)
        .await?;
    let row = data
        .into_iter()
        .find(|row| row.keys().any(|key| key.starts_with("virtualserver_")))
        .ok_or_else(|| Error::Teamspeak("no data returned for servergetvariables".into()))?;
    Ok(client.apply_server_variables_response(&row))
}

/// 列出服务器上全部服务器组（`servergrouplist`）；空结果（1281）返回空列表。
pub async fn list_server_groups(client: &Client) -> Result<Vec<ServerGroup>, Error> {
    let data = match client
        .exec_command_with_response("servergrouplist", QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(data.iter().filter_map(parse_server_group).collect())
}

/// 列出服务器上全部频道组（`channelgrouplist`）；空结果（1281）返回空列表。
pub async fn list_channel_groups(client: &Client) -> Result<Vec<ChannelGroup>, Error> {
    let data = match client
        .exec_command_with_response("channelgrouplist", QUERY_TIMEOUT_MS)
        .await
    {
        Ok(rows) => rows,
        Err(err) if err.is_server_error_code(ErrorCode::DatabaseEmptyResult) => {
            return Ok(Vec::new());
        }
        Err(err) => return Err(err),
    };
    Ok(data.iter().filter_map(parse_channel_group).collect())
}
