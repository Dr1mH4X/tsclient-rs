//! Server group & channel group management and membership APIs.

use std::collections::HashMap;

use crate::Client;
use crate::Error;
use crate::ErrorCode;
use crate::client::view::{parse_channel_group, parse_server_group};
use crate::core::command::{build_command_ordered, build_command_owned, build_command_rows};
use crate::core::helpers;
use crate::core::types::{
    BatchOptions, ChannelGroup, ChannelGroupClientListOptions, ChannelGroupMembership, GroupType,
    ServerGroup, ServerGroupMember, ServerGroupRef,
};

use super::{CMD_TIMEOUT_MS, QUERY_TIMEOUT_MS};

pub(crate) fn created_group_id(
    rows: &[HashMap<String, String>],
    id_key: &str,
    name: &str,
    group_type: GroupType,
    command: &str,
) -> Result<u64, Error> {
    let listed: Vec<&HashMap<String, String>> =
        rows.iter().filter(|row| row.contains_key("name")).collect();
    if listed.is_empty() {
        return rows
            .first()
            .and_then(|row| row.get(id_key))
            .filter(|v| !v.is_empty())
            .map(|v| helpers::parse_u64(v))
            .ok_or_else(|| Error::NoData(crate::core::errors::NoDataError::new(command)));
    }

    let expected_type = group_type as i32;
    let mut best_typed: u64 = 0;
    let mut best_any: u64 = 0;
    for row in listed {
        if row.get("name").map(String::as_str) != Some(name) {
            continue;
        }
        let id = helpers::parse_u64(row.get(id_key).map(String::as_str).unwrap_or(""));
        if id > best_any {
            best_any = id;
        }
        if row
            .get("type")
            .and_then(|t| t.parse::<i32>().ok())
            .is_some_and(|t| t == expected_type)
            && id > best_typed
        {
            best_typed = id;
        }
    }
    let id = if best_typed > 0 { best_typed } else { best_any };
    if id == 0 {
        return Err(Error::NoData(
            crate::core::errors::NoDataError::with_message(
                command,
                format!("the server did not report the new group \"{name}\" for {command}"),
            ),
        ));
    }
    Ok(id)
}

fn has_group_answer(rows: &[HashMap<String, String>], id_key: &str) -> bool {
    rows.iter()
        .any(|row| row.contains_key("name") || row.get(id_key).is_some_and(|v| !v.is_empty()))
}

// ---- Server groups ----------------------------------------------------------

/// List every server group (`servergrouplist`); an empty result (1281) returns an empty list.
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

pub(crate) fn build_create_server_group_command(name: &str, group_type: GroupType) -> String {
    let t = (group_type as i32).to_string();
    build_command_ordered("servergroupadd", &[("name", name), ("type", t.as_str())])
}

/// Create a server group and return its `sgid` (`servergroupadd`); handles both the full-list reply and the empty-reply fallback query.
pub async fn create_server_group(
    client: &Client,
    name: &str,
    group_type: GroupType,
) -> Result<u64, Error> {
    let cmd = build_create_server_group_command(name, group_type);
    let rows = client
        .exec_command_with_response(&cmd, CMD_TIMEOUT_MS)
        .await?;
    if has_group_answer(&rows, "sgid") {
        return created_group_id(&rows, "sgid", name, group_type, "servergroupadd");
    }
    let expected_type = group_type as i32;
    list_server_groups(client)
        .await?
        .into_iter()
        .find(|g| g.name == name && g.group_type == expected_type)
        .map(|g| g.id)
        .ok_or_else(|| {
            Error::NoData(crate::core::errors::NoDataError::with_message(
                "servergroupadd",
                format!("the server did not report the new group \"{name}\" for servergroupadd"),
            ))
        })
}

pub(crate) fn build_delete_server_group_command(group_id: u64, force: bool) -> String {
    let sgid = group_id.to_string();
    let force_str = if force { "1" } else { "0" };
    build_command_ordered(
        "servergroupdel",
        &[("sgid", sgid.as_str()), ("force", force_str)],
    )
}

/// Delete a server group (`servergroupdel`).
pub async fn delete_server_group(client: &Client, group_id: u64, force: bool) -> Result<(), Error> {
    let cmd = build_delete_server_group_command(group_id, force);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_rename_server_group_command(group_id: u64, name: &str) -> String {
    let sgid = group_id.to_string();
    build_command_ordered(
        "servergrouprename",
        &[("sgid", sgid.as_str()), ("name", name)],
    )
}

/// Rename a server group (`servergrouprename`).
pub async fn rename_server_group(client: &Client, group_id: u64, name: &str) -> Result<(), Error> {
    let cmd = build_rename_server_group_command(group_id, name);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_copy_server_group_command(
    source_group_id: u64,
    target_group_id: u64,
    name: &str,
    group_type: GroupType,
) -> String {
    let ssgid = source_group_id.to_string();
    let tsgid = target_group_id.to_string();
    let t = (group_type as i32).to_string();
    build_command_ordered(
        "servergroupcopy",
        &[
            ("ssgid", ssgid.as_str()),
            ("tsgid", tsgid.as_str()),
            ("name", name),
            ("type", t.as_str()),
        ],
    )
}

/// Copy server group permissions to a target group (`target_group_id != 0` overwrites it and returns its id; `0` creates a new group and returns the new id).
pub async fn copy_server_group(
    client: &Client,
    source_group_id: u64,
    target_group_id: u64,
    name: &str,
    group_type: GroupType,
) -> Result<u64, Error> {
    let cmd = build_copy_server_group_command(source_group_id, target_group_id, name, group_type);
    let rows = client
        .exec_command_with_response(&cmd, CMD_TIMEOUT_MS)
        .await?;
    if target_group_id != 0 {
        return Ok(target_group_id);
    }
    if has_group_answer(&rows, "sgid") {
        return created_group_id(&rows, "sgid", name, group_type, "servergroupcopy");
    }
    let expected_type = group_type as i32;
    list_server_groups(client)
        .await?
        .into_iter()
        .find(|g| g.name == name && g.group_type == expected_type)
        .map(|g| g.id)
        .ok_or_else(|| {
            Error::NoData(crate::core::errors::NoDataError::with_message(
                "servergroupcopy",
                format!("the server did not report the new group \"{name}\" for servergroupcopy"),
            ))
        })
}

pub(crate) fn build_server_group_member_command(
    cmd: &str,
    group_id: u64,
    client_db_id: u64,
) -> String {
    let sgid = group_id.to_string();
    let cldbid = client_db_id.to_string();
    build_command_ordered(cmd, &[("sgid", sgid.as_str()), ("cldbid", cldbid.as_str())])
}

/// Add one client to a server group (`servergroupaddclient`).
pub async fn add_client_to_server_group(
    client: &Client,
    group_id: u64,
    client_db_id: u64,
) -> Result<(), Error> {
    let cmd = build_server_group_member_command("servergroupaddclient", group_id, client_db_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_server_group_members_batch_command(
    cmd: &str,
    group_id: u64,
    client_db_ids: &[u64],
    options: BatchOptions,
) -> Option<String> {
    if client_db_ids.is_empty() {
        return None;
    }
    let mut common: Vec<(String, String)> = Vec::new();
    if options.continue_on_error {
        common.push(("-continueonerror".into(), String::new()));
    }
    common.push(("sgid".into(), group_id.to_string()));
    let rows: Vec<Vec<(String, String)>> = client_db_ids
        .iter()
        .map(|cldbid| vec![("cldbid".into(), cldbid.to_string())])
        .collect();
    build_command_rows(cmd, &common, &rows)
}

/// Add several clients to a server group (`servergroupaddclient`); an empty list returns `Ok(())` without sending.
pub async fn add_clients_to_server_group(
    client: &Client,
    group_id: u64,
    client_db_ids: &[u64],
    options: BatchOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_server_group_members_batch_command(
        "servergroupaddclient",
        group_id,
        client_db_ids,
        options,
    ) else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Remove one client from a server group (`servergroupdelclient`).
pub async fn remove_client_from_server_group(
    client: &Client,
    group_id: u64,
    client_db_id: u64,
) -> Result<(), Error> {
    let cmd = build_server_group_member_command("servergroupdelclient", group_id, client_db_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

/// Remove several clients from a server group (`servergroupdelclient`); an empty list returns `Ok(())` without sending.
pub async fn remove_clients_from_server_group(
    client: &Client,
    group_id: u64,
    client_db_ids: &[u64],
    options: BatchOptions,
) -> Result<(), Error> {
    let Some(cmd) = build_server_group_members_batch_command(
        "servergroupdelclient",
        group_id,
        client_db_ids,
        options,
    ) else {
        return Ok(());
    };
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_list_server_group_clients_command(group_id: u64, names: bool) -> String {
    let mut params: Vec<(String, String)> = vec![("sgid".into(), group_id.to_string())];
    if names {
        params.push(("-names".into(), String::new()));
    }
    build_command_owned("servergroupclientlist", &params)
}

pub(crate) fn parse_server_group_members(
    rows: &[HashMap<String, String>],
) -> Vec<ServerGroupMember> {
    rows.iter()
        .map(|row| ServerGroupMember {
            database_id: helpers::parse_u64(row.get("cldbid").map(String::as_str).unwrap_or("")),
            nickname: row.get("client_nickname").cloned().unwrap_or_default(),
            uid: row
                .get("client_unique_identifier")
                .cloned()
                .unwrap_or_default(),
        })
        .collect()
}

/// List server group members (`servergroupclientlist`, optional `-names`); an empty result (1281) returns an empty list.
pub async fn list_server_group_clients(
    client: &Client,
    group_id: u64,
    names: bool,
) -> Result<Vec<ServerGroupMember>, Error> {
    let cmd = build_list_server_group_clients_command(group_id, names);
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
    Ok(parse_server_group_members(&data))
}

pub(crate) fn parse_server_group_refs(rows: &[HashMap<String, String>]) -> Vec<ServerGroupRef> {
    rows.iter()
        .map(|row| ServerGroupRef {
            id: helpers::parse_u64(row.get("sgid").map(String::as_str).unwrap_or("")),
            name: row.get("name").cloned().unwrap_or_default(),
        })
        .collect()
}

/// List every server group a database client belongs to (`servergroupsbyclientid`); an empty result (1281) returns an empty list.
pub async fn get_server_groups_by_client(
    client: &Client,
    client_db_id: u64,
) -> Result<Vec<ServerGroupRef>, Error> {
    let cldbid = client_db_id.to_string();
    let cmd = build_command_ordered("servergroupsbyclientid", &[("cldbid", cldbid.as_str())]);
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
    Ok(parse_server_group_refs(&data))
}

// ---- Channel groups ---------------------------------------------------------

/// List every channel group (`channelgrouplist`); an empty result (1281) returns an empty list.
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

pub(crate) fn build_create_channel_group_command(name: &str, group_type: GroupType) -> String {
    let t = (group_type as i32).to_string();
    build_command_ordered("channelgroupadd", &[("name", name), ("type", t.as_str())])
}

/// Create a channel group and return its `cgid` (`channelgroupadd`); handles both the full-list reply and the empty-reply fallback query.
pub async fn create_channel_group(
    client: &Client,
    name: &str,
    group_type: GroupType,
) -> Result<u64, Error> {
    let cmd = build_create_channel_group_command(name, group_type);
    let rows = client
        .exec_command_with_response(&cmd, CMD_TIMEOUT_MS)
        .await?;
    if has_group_answer(&rows, "cgid") {
        return created_group_id(&rows, "cgid", name, group_type, "channelgroupadd");
    }
    let expected_type = group_type as i32;
    list_channel_groups(client)
        .await?
        .into_iter()
        .find(|g| g.name == name && g.group_type == expected_type)
        .map(|g| g.id)
        .ok_or_else(|| {
            Error::NoData(crate::core::errors::NoDataError::with_message(
                "channelgroupadd",
                format!("the server did not report the new group \"{name}\" for channelgroupadd"),
            ))
        })
}

pub(crate) fn build_delete_channel_group_command(group_id: u64, force: bool) -> String {
    let cgid = group_id.to_string();
    let force_str = if force { "1" } else { "0" };
    build_command_ordered(
        "channelgroupdel",
        &[("cgid", cgid.as_str()), ("force", force_str)],
    )
}

/// Delete a channel group (`channelgroupdel`).
pub async fn delete_channel_group(
    client: &Client,
    group_id: u64,
    force: bool,
) -> Result<(), Error> {
    let cmd = build_delete_channel_group_command(group_id, force);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_rename_channel_group_command(group_id: u64, name: &str) -> String {
    let cgid = group_id.to_string();
    build_command_ordered(
        "channelgrouprename",
        &[("cgid", cgid.as_str()), ("name", name)],
    )
}

/// Rename a channel group (`channelgrouprename`).
pub async fn rename_channel_group(client: &Client, group_id: u64, name: &str) -> Result<(), Error> {
    let cmd = build_rename_channel_group_command(group_id, name);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_copy_channel_group_command(
    source_group_id: u64,
    target_group_id: u64,
    name: &str,
    group_type: GroupType,
) -> String {
    let scgid = source_group_id.to_string();
    let tcgid = target_group_id.to_string();
    let t = (group_type as i32).to_string();
    build_command_ordered(
        "channelgroupcopy",
        &[
            ("scgid", scgid.as_str()),
            ("tcgid", tcgid.as_str()),
            ("name", name),
            ("type", t.as_str()),
        ],
    )
}

/// Copy channel group permissions to a target group (`target_group_id != 0` overwrites it and returns its id; `0` creates a new group and returns the new id).
pub async fn copy_channel_group(
    client: &Client,
    source_group_id: u64,
    target_group_id: u64,
    name: &str,
    group_type: GroupType,
) -> Result<u64, Error> {
    let cmd = build_copy_channel_group_command(source_group_id, target_group_id, name, group_type);
    let rows = client
        .exec_command_with_response(&cmd, CMD_TIMEOUT_MS)
        .await?;
    if target_group_id != 0 {
        return Ok(target_group_id);
    }
    if has_group_answer(&rows, "cgid") {
        return created_group_id(&rows, "cgid", name, group_type, "channelgroupcopy");
    }
    let expected_type = group_type as i32;
    list_channel_groups(client)
        .await?
        .into_iter()
        .find(|g| g.name == name && g.group_type == expected_type)
        .map(|g| g.id)
        .ok_or_else(|| {
            Error::NoData(crate::core::errors::NoDataError::with_message(
                "channelgroupcopy",
                format!("the server did not report the new group \"{name}\" for channelgroupcopy"),
            ))
        })
}

pub(crate) fn build_set_client_channel_group_command(
    group_id: u64,
    channel_id: u64,
    client_db_id: u64,
) -> String {
    let cgid = group_id.to_string();
    let cid = channel_id.to_string();
    let cldbid = client_db_id.to_string();
    build_command_ordered(
        "setclientchannelgroup",
        &[
            ("cgid", cgid.as_str()),
            ("cid", cid.as_str()),
            ("cldbid", cldbid.as_str()),
        ],
    )
}

/// Set a client's channel group in a channel (`setclientchannelgroup`).
pub async fn set_client_channel_group(
    client: &Client,
    group_id: u64,
    channel_id: u64,
    client_db_id: u64,
) -> Result<(), Error> {
    let cmd = build_set_client_channel_group_command(group_id, channel_id, client_db_id);
    client.exec_command(&cmd, CMD_TIMEOUT_MS).await
}

pub(crate) fn build_list_channel_group_clients_command(
    options: ChannelGroupClientListOptions,
) -> String {
    let mut params: Vec<(String, String)> = Vec::new();
    if let Some(cid) = options.channel_id
        && cid != 0
    {
        params.push(("cid".into(), cid.to_string()));
    }
    if let Some(cldbid) = options.database_id
        && cldbid != 0
    {
        params.push(("cldbid".into(), cldbid.to_string()));
    }
    if let Some(cgid) = options.group_id
        && cgid != 0
    {
        params.push(("cgid".into(), cgid.to_string()));
    }
    build_command_owned("channelgroupclientlist", &params)
}

pub(crate) fn parse_channel_group_memberships(
    rows: &[HashMap<String, String>],
) -> Vec<ChannelGroupMembership> {
    rows.iter()
        .map(|row| ChannelGroupMembership {
            channel_id: helpers::parse_u64(row.get("cid").map(String::as_str).unwrap_or("")),
            database_id: helpers::parse_u64(row.get("cldbid").map(String::as_str).unwrap_or("")),
            group_id: helpers::parse_u64(row.get("cgid").map(String::as_str).unwrap_or("")),
        })
        .collect()
}

/// Query channel group membership (`channelgroupclientlist`, optional `cid` / `cldbid` / `cgid` filters); an empty result (1281) returns an empty list.
pub async fn list_channel_group_clients(
    client: &Client,
    options: ChannelGroupClientListOptions,
) -> Result<Vec<ChannelGroupMembership>, Error> {
    let cmd = build_list_channel_group_clients_command(options);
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
    Ok(parse_channel_group_memberships(&data))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn server_and_channel_group_command_builders_match_wire_spec() {
        assert_eq!(
            build_create_server_group_command("VIP Team", GroupType::Regular),
            "servergroupadd name=VIP\\sTeam type=1"
        );
        assert_eq!(
            build_delete_server_group_command(9, true),
            "servergroupdel sgid=9 force=1"
        );
        assert_eq!(
            build_delete_server_group_command(9, false),
            "servergroupdel sgid=9 force=0"
        );
        assert_eq!(
            build_rename_server_group_command(9, "Mods"),
            "servergrouprename sgid=9 name=Mods"
        );
        assert_eq!(
            build_copy_server_group_command(6, 0, "Copy", GroupType::Regular),
            "servergroupcopy ssgid=6 tsgid=0 name=Copy type=1"
        );
        assert_eq!(
            build_server_group_member_command("servergroupaddclient", 9, 3),
            "servergroupaddclient sgid=9 cldbid=3"
        );
        assert_eq!(
            build_server_group_members_batch_command(
                "servergroupaddclient",
                9,
                &[],
                BatchOptions::default()
            ),
            None
        );
        assert_eq!(
            build_server_group_members_batch_command(
                "servergroupaddclient",
                9,
                &[3, 4],
                BatchOptions::default()
            )
            .as_deref(),
            Some("servergroupaddclient sgid=9 cldbid=3|cldbid=4")
        );
        assert_eq!(
            build_server_group_members_batch_command(
                "servergroupdelclient",
                9,
                &[3, 4],
                BatchOptions {
                    continue_on_error: true
                }
            )
            .as_deref(),
            Some("servergroupdelclient -continueonerror sgid=9 cldbid=3|cldbid=4")
        );
        assert_eq!(
            build_list_server_group_clients_command(9, false),
            "servergroupclientlist sgid=9"
        );
        assert_eq!(
            build_list_server_group_clients_command(9, true),
            "servergroupclientlist sgid=9 -names"
        );

        assert_eq!(
            build_create_channel_group_command("Ops", GroupType::Template),
            "channelgroupadd name=Ops type=0"
        );
        assert_eq!(
            build_delete_channel_group_command(5, true),
            "channelgroupdel cgid=5 force=1"
        );
        assert_eq!(
            build_rename_channel_group_command(5, "Admins"),
            "channelgrouprename cgid=5 name=Admins"
        );
        assert_eq!(
            build_copy_channel_group_command(5, 8, "Admins", GroupType::Regular),
            "channelgroupcopy scgid=5 tcgid=8 name=Admins type=1"
        );
        assert_eq!(
            build_set_client_channel_group_command(5, 2, 11),
            "setclientchannelgroup cgid=5 cid=2 cldbid=11"
        );
        assert_eq!(
            build_list_channel_group_clients_command(ChannelGroupClientListOptions::default()),
            "channelgroupclientlist"
        );
        assert_eq!(
            build_list_channel_group_clients_command(ChannelGroupClientListOptions {
                channel_id: Some(2),
                database_id: Some(0), // 0 must be omitted
                group_id: Some(5),
            }),
            "channelgroupclientlist cid=2 cgid=5"
        );
    }

    #[test]
    fn created_group_id_handles_full_list_duplicates_bare_id_and_missing() {
        let full_list = vec![
            row(&[("sgid", "1"), ("name", "Guest Server Query"), ("type", "2")]),
            row(&[("sgid", "6"), ("name", "Server Admin"), ("type", "1")]),
            row(&[("sgid", "12"), ("name", "bots"), ("type", "1")]),
        ];
        assert_eq!(
            created_group_id(
                &full_list,
                "sgid",
                "bots",
                GroupType::Regular,
                "servergroupadd"
            )
            .unwrap(),
            12
        );

        // Same name without `type`: picks highest id.
        let dup_no_type = vec![
            row(&[("sgid", "4"), ("name", "bots")]),
            row(&[("sgid", "12"), ("name", "bots")]),
        ];
        assert_eq!(
            created_group_id(
                &dup_no_type,
                "sgid",
                "bots",
                GroupType::Regular,
                "servergroupadd"
            )
            .unwrap(),
            12
        );

        // Same name across types WITH `type`: picks exact requested type.
        let dup_typed = vec![
            row(&[("sgid", "1"), ("name", "bots"), ("type", "0")]),
            row(&[("sgid", "3"), ("name", "bots"), ("type", "1")]),
            row(&[("sgid", "4"), ("name", "bots"), ("type", "2")]),
        ];
        assert_eq!(
            created_group_id(
                &dup_typed,
                "sgid",
                "bots",
                GroupType::Regular,
                "servergroupadd"
            )
            .unwrap(),
            3
        );

        // Bare id row (ServerQuery style).
        assert_eq!(
            created_group_id(
                &[row(&[("cgid", "15")])],
                "cgid",
                "ops",
                GroupType::Regular,
                "channelgroupadd"
            )
            .unwrap(),
            15
        );

        // Unrelated group row must fail rather than returning wrong id.
        assert!(
            created_group_id(
                &[row(&[("sgid", "1"), ("name", "Guest")])],
                "sgid",
                "bots",
                GroupType::Regular,
                "servergroupadd"
            )
            .is_err()
        );
    }

    #[test]
    fn parse_group_member_and_membership_rows() {
        let members = parse_server_group_members(&[row(&[
            ("cldbid", "7"),
            ("client_nickname", "Alice"),
            ("client_unique_identifier", "uid-1="),
        ])]);
        assert_eq!(
            members,
            vec![ServerGroupMember {
                database_id: 7,
                nickname: "Alice".into(),
                uid: "uid-1=".into(),
            }]
        );

        let refs = parse_server_group_refs(&[row(&[("sgid", "6"), ("name", "Server Admin")])]);
        assert_eq!(
            refs,
            vec![ServerGroupRef {
                id: 6,
                name: "Server Admin".into(),
            }]
        );

        let memberships = parse_channel_group_memberships(&[row(&[
            ("cid", "2"),
            ("cldbid", "7"),
            ("cgid", "5"),
        ])]);
        assert_eq!(
            memberships,
            vec![ChannelGroupMembership {
                channel_id: 2,
                database_id: 7,
                group_id: 5,
            }]
        );
    }
}
