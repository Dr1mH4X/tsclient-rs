//! Permission catalogue, queries, reset, and entity/auto-type permission CRUD —
//! mirrors `teamspeak-js/src/core/permission.ts` and `src/core/api/{groups,server,channels,clients}.ts`.

use std::collections::HashMap;

use super::send_list;
use crate::Error;
use crate::core::command::ids::{
    ChannelGroupID, ChannelID, ClientDBID, PermissionID, ServerGroupID,
};
use crate::core::command::request::{CommandExecutor, CommandOptions, CommandRequest, ParamValue};
use crate::core::command_name::CommandName;
use crate::core::errors::NoDataError;
use crate::core::helpers::{self, parse_js_bool, parse_js_int, parse_js_num, parse_js_u32};
use crate::core::types::{BatchOptions, GroupAutoUpdateType, PermissionTarget};

// ---- Permission identifier & value types -----------------------------------

/// Permission identifier: accepts a numeric `permid` or a symbolic `permsid`
/// (aligned with `teamspeak-js` `Permission`).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum PermissionKey {
    Id(PermissionID),
    Name(String),
}

impl From<PermissionID> for PermissionKey {
    fn from(id: PermissionID) -> Self {
        Self::Id(id)
    }
}

impl From<&str> for PermissionKey {
    fn from(name: &str) -> Self {
        Self::Name(name.to_string())
    }
}

impl From<String> for PermissionKey {
    fn from(name: String) -> Self {
        Self::Name(name)
    }
}

impl From<&String> for PermissionKey {
    fn from(name: &String) -> Self {
        Self::Name(name.clone())
    }
}

/// Build a permission identifier from a numeric `permid` (JS `permissionByID`).
pub fn permission_by_id(id: PermissionID) -> PermissionKey {
    PermissionKey::Id(id)
}

/// Build a permission identifier from a symbolic `permsid` (JS `permissionByName`).
pub fn permission_by_name(name: impl Into<String>) -> PermissionKey {
    PermissionKey::Name(name.into())
}

/// One permission list row (`*permlist` reply).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PermissionEntry {
    pub permission: PermissionKey,
    pub value: i64,
    pub negated: bool,
    pub skip: bool,
}

/// Generic permission assignment entry (batch writes for channels, channel groups, and channel clients).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PermissionValue {
    pub permission: PermissionKey,
    pub value: i64,
}

impl PermissionValue {
    pub fn new(permission: impl Into<PermissionKey>, value: i64) -> Self {
        Self {
            permission: permission.into(),
            value,
        }
    }
}

/// One client permission assignment option (`clientaddperm`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientPermissionOptions {
    /// Whether to skip channel and channel group overrides (`permskip`, always sent, default `false`).
    pub skip: bool,
}

/// Client batch permission assignment entry (`clientaddperm`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ClientPermissionValue {
    pub permission: PermissionKey,
    pub value: i64,
    pub skip: bool,
}

impl ClientPermissionValue {
    pub fn new(permission: impl Into<PermissionKey>, value: i64, skip: bool) -> Self {
        Self {
            permission: permission.into(),
            value,
            skip,
        }
    }
}

/// One server group permission assignment option (`servergroupaddperm` / `servergroupautoaddperm`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ServerGroupPermissionOptions {
    /// Whether to negate, taking the minimum when groups conflict (`permnegated`, always sent, default `false`).
    pub negated: bool,
    /// Whether to skip channel and client overrides (`permskip`, always sent, default `false`).
    pub skip: bool,
}

/// Server group batch permission assignment entry (`servergroupaddperm` / `servergroupautoaddperm`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct ServerGroupPermissionValue {
    pub permission: PermissionKey,
    pub value: i64,
    pub negated: bool,
    pub skip: bool,
}

impl ServerGroupPermissionValue {
    pub fn new(
        permission: impl Into<PermissionKey>,
        value: i64,
        negated: bool,
        skip: bool,
    ) -> Self {
        Self {
            permission: permission.into(),
            value,
            negated,
            skip,
        }
    }
}

/// Permission catalog entry (`permissionlist`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PermissionInfo {
    pub id: PermissionID,
    pub name: String,
    pub description: String,
}

/// Effective permission of the current connection (`permget`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct OwnPermission {
    pub id: PermissionID,
    pub name: String,
    pub value: i64,
}

/// Permission assignment location (the `t` / `id1` / `id2` / `p` reported by `permfind` and `permoverview`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub enum PermissionLocation {
    ServerGroup {
        server_group_id: ServerGroupID,
        permission_id: PermissionID,
    },
    Client {
        database_id: ClientDBID,
        permission_id: PermissionID,
    },
    Channel {
        channel_id: ChannelID,
        permission_id: PermissionID,
    },
    ChannelGroup {
        channel_id: ChannelID,
        channel_group_id: ChannelGroupID,
        permission_id: PermissionID,
    },
    ChannelClient {
        channel_id: ChannelID,
        database_id: ClientDBID,
        permission_id: PermissionID,
    },
    Unknown {
        target: i64,
        id1: u64,
        id2: u64,
        permission_id: PermissionID,
    },
}

impl PermissionLocation {
    pub const fn target_code(&self) -> i64 {
        match self {
            Self::ServerGroup { .. } => PermissionTarget::ServerGroup as i64,
            Self::Client { .. } => PermissionTarget::Client as i64,
            Self::Channel { .. } => PermissionTarget::Channel as i64,
            Self::ChannelGroup { .. } => PermissionTarget::ChannelGroup as i64,
            Self::ChannelClient { .. } => PermissionTarget::ChannelClient as i64,
            Self::Unknown { target, .. } => *target,
        }
    }

    pub const fn permission_id(&self) -> PermissionID {
        match self {
            Self::ServerGroup { permission_id, .. }
            | Self::Client { permission_id, .. }
            | Self::Channel { permission_id, .. }
            | Self::ChannelGroup { permission_id, .. }
            | Self::ChannelClient { permission_id, .. }
            | Self::Unknown { permission_id, .. } => *permission_id,
        }
    }
}

/// One effective permission detail for a client in a channel (`permoverview`).
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(
    any(feature = "open-protocol", feature = "stream", feature = "s3"),
    derive(serde::Serialize, serde::Deserialize)
)]
pub struct PermissionOverviewEntry {
    pub location: PermissionLocation,
    pub value: i64,
    pub negated: bool,
    pub skip: bool,
}

// ---- Wire encoding & row parsing helpers -----------------------------------

fn encode_permission_param(key: &PermissionKey) -> Result<(String, ParamValue), Error> {
    match key {
        PermissionKey::Name(name) => {
            if name.is_empty() {
                return Err(Error::Teamspeak("a permission name cannot be empty".into()));
            }
            Ok(("permsid".into(), ParamValue::String(name.clone())))
        }
        PermissionKey::Id(id) => {
            if *id == 0 {
                return Err(Error::Teamspeak("a permission id must be above 0".into()));
            }
            Ok(("permid".into(), ParamValue::Uint(u64::from(*id))))
        }
    }
}

fn encode_server_group_perm_rows(
    permissions: &[ServerGroupPermissionValue],
) -> Result<Vec<Vec<(String, ParamValue)>>, Error> {
    permissions
        .iter()
        .map(|entry| {
            let perm = encode_permission_param(&entry.permission)?;
            Ok(vec![
                perm,
                ("permvalue".into(), ParamValue::Int(entry.value)),
                ("permnegated".into(), ParamValue::Bool(entry.negated)),
                ("permskip".into(), ParamValue::Bool(entry.skip)),
            ])
        })
        .collect()
}

fn encode_client_perm_rows(
    permissions: &[ClientPermissionValue],
) -> Result<Vec<Vec<(String, ParamValue)>>, Error> {
    permissions
        .iter()
        .map(|entry| {
            let perm = encode_permission_param(&entry.permission)?;
            Ok(vec![
                perm,
                ("permvalue".into(), ParamValue::Int(entry.value)),
                ("permskip".into(), ParamValue::Bool(entry.skip)),
            ])
        })
        .collect()
}

fn encode_value_perm_rows(
    permissions: &[PermissionValue],
) -> Result<Vec<Vec<(String, ParamValue)>>, Error> {
    permissions
        .iter()
        .map(|entry| {
            let perm = encode_permission_param(&entry.permission)?;
            Ok(vec![
                perm,
                ("permvalue".into(), ParamValue::Int(entry.value)),
            ])
        })
        .collect()
}

fn encode_del_perm_rows(
    permissions: &[PermissionKey],
) -> Result<Vec<Vec<(String, ParamValue)>>, Error> {
    permissions
        .iter()
        .map(|key| Ok(vec![encode_permission_param(key)?]))
        .collect()
}

fn parse_permission_entry(row: &HashMap<String, String>) -> PermissionEntry {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    let permsid = get("permsid");
    let permission = if permsid.is_empty() {
        PermissionKey::Id(parse_js_u32(get("permid")))
    } else {
        PermissionKey::Name(permsid.to_string())
    };
    PermissionEntry {
        permission,
        value: parse_js_int(get("permvalue")),
        negated: parse_js_bool(get("permnegated")),
        skip: parse_js_bool(get("permskip")),
    }
}

fn parse_permission_list(rows: &[HashMap<String, String>]) -> Vec<PermissionInfo> {
    rows.iter()
        .filter(|row| row.contains_key("permname"))
        .enumerate()
        .map(|(index, row)| {
            let id = match row.get("permid") {
                Some(raw) => parse_js_u32(raw),
                None => (index + 1) as u32,
            };
            PermissionInfo {
                id,
                name: row.get("permname").cloned().unwrap_or_default(),
                description: row.get("permdesc").cloned().unwrap_or_default(),
            }
        })
        .collect()
}

fn parse_permission_location(row: &HashMap<String, String>) -> PermissionLocation {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    let permission_id = parse_js_u32(get("p"));
    let id1 = helpers::parse_u64(get("id1"));
    let id2 = helpers::parse_u64(get("id2"));
    let raw_t = get("t");
    let target_num = parse_js_num(raw_t);
    let target = parse_js_int(raw_t);
    let known = if target_num.is_finite() && target_num.fract() == 0.0 {
        i32::try_from(target)
            .ok()
            .and_then(PermissionTarget::from_code)
    } else {
        None
    };
    match known {
        Some(PermissionTarget::ServerGroup) => PermissionLocation::ServerGroup {
            server_group_id: id1,
            permission_id,
        },
        Some(PermissionTarget::Client) => PermissionLocation::Client {
            database_id: id1,
            permission_id,
        },
        Some(PermissionTarget::Channel) => PermissionLocation::Channel {
            channel_id: id1,
            permission_id,
        },
        Some(PermissionTarget::ChannelGroup) => PermissionLocation::ChannelGroup {
            channel_id: id1,
            channel_group_id: id2,
            permission_id,
        },
        Some(PermissionTarget::ChannelClient) => PermissionLocation::ChannelClient {
            channel_id: id1,
            database_id: id2,
            permission_id,
        },
        None => PermissionLocation::Unknown {
            target,
            id1,
            id2,
            permission_id,
        },
    }
}

fn parse_permission_overview_entry(row: &HashMap<String, String>) -> PermissionOverviewEntry {
    let get = |k: &str| row.get(k).map(String::as_str).unwrap_or("");
    PermissionOverviewEntry {
        location: parse_permission_location(row),
        value: parse_js_int(get("v")),
        negated: parse_js_bool(get("n")),
        skip: parse_js_bool(get("s")),
    }
}

fn parse_own_permission(row: &HashMap<String, String>) -> Result<OwnPermission, Error> {
    let raw_val = row
        .get("permvalue")
        .filter(|v| !v.is_empty())
        .ok_or_else(|| Error::NoData(NoDataError::new("permget")))?;
    Ok(OwnPermission {
        id: parse_js_u32(row.get("permid").map(String::as_str).unwrap_or("")),
        name: row.get("permsid").cloned().unwrap_or_default(),
        value: parse_js_int(raw_val),
    })
}

async fn send_exec<C: CommandExecutor + ?Sized>(
    client: &C,
    request: CommandRequest,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    client.send(request, options.cloned()).await?;
    Ok(())
}

// ---- Global permission queries & reset -------------------------------------

/// List the full server permission catalog (`permissionlist`); when the voice protocol omits
/// `permid`, number entries 1-based after filtering group markers; 1281 returns an empty list.
pub async fn list_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<Vec<PermissionInfo>, Error> {
    let rows = send_list(
        client,
        CommandRequest::named(CommandName::PermissionList),
        options.cloned(),
    )
    .await?;
    Ok(parse_permission_list(&rows))
}

/// Resolve one permission ID by symbolic name (`permidgetbyname`); returns `Ok(None)` when the
/// server sends no row, and errors with [`Error::NoData`] when the row lacks `permid`.
pub async fn get_permission_id_by_name<C: CommandExecutor + ?Sized>(
    client: &C,
    name: &str,
    options: Option<&CommandOptions>,
) -> Result<Option<PermissionID>, Error> {
    let req = CommandRequest::named(CommandName::PermIDGetByName).param("permsid", name);
    let rows = client.send(req, options.cloned()).await?;
    let Some(first) = rows.first() else {
        return Ok(None);
    };
    let raw_id = first
        .get("permid")
        .filter(|v| !v.is_empty())
        .ok_or_else(|| Error::NoData(NoDataError::new("permidgetbyname")))?;
    Ok(Some(parse_js_u32(raw_id)))
}

/// Find every server location where a permission is assigned (`permfind`); 1281 returns an empty list.
pub async fn find_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    permission: impl Into<PermissionKey>,
    options: Option<&CommandOptions>,
) -> Result<Vec<PermissionLocation>, Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::PermFind).param(param_key, param_val);
    let rows = send_list(client, req, options.cloned()).await?;
    Ok(rows.iter().map(parse_permission_location).collect())
}

/// Query the final effective value of one permission for the current connection (`permget`).
pub async fn get_own_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    permission: impl Into<PermissionKey>,
    options: Option<&CommandOptions>,
) -> Result<OwnPermission, Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::PermGet).param(param_key, param_val);
    let rows = client.send(req, options.cloned()).await?;
    let first = rows
        .first()
        .ok_or_else(|| Error::NoData(NoDataError::new("permget")))?;
    parse_own_permission(first)
}

/// Batch-query effective values for several permissions of the current connection (`permget`),
/// returned in input order; mixed names and IDs are split into two commands to work around the
/// TS6 server defect, and an empty list sends nothing.
pub async fn get_own_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    permissions: &[PermissionKey],
    options: Option<&CommandOptions>,
) -> Result<Vec<OwnPermission>, Error> {
    if permissions.is_empty() {
        return Ok(Vec::new());
    }
    let encoded: Vec<(String, ParamValue)> = permissions
        .iter()
        .map(encode_permission_param)
        .collect::<Result<_, _>>()?;

    let mut by_name_idx = Vec::new();
    let mut by_id_idx = Vec::new();
    for (idx, (k, _)) in encoded.iter().enumerate() {
        if k == "permsid" {
            by_name_idx.push(idx);
        } else {
            by_id_idx.push(idx);
        }
    }

    let mut slots: Vec<Option<OwnPermission>> = vec![None; permissions.len()];
    for indexes in [by_name_idx, by_id_idx] {
        if indexes.is_empty() {
            continue;
        }
        let req_rows: Vec<Vec<(String, ParamValue)>> =
            indexes.iter().map(|&i| vec![encoded[i].clone()]).collect();
        let req = CommandRequest::named(CommandName::PermGet).with_rows(req_rows);
        let rows = client.send(req, options.cloned()).await?;
        if rows.len() != indexes.len() {
            return Err(Error::NoData(NoDataError::with_message(
                "permget",
                format!("the server answered {} of {}", rows.len(), indexes.len()),
            )));
        }
        for (idx, row) in indexes.into_iter().zip(rows.iter()) {
            slots[idx] = Some(parse_own_permission(row)?);
        }
    }
    slots
        .into_iter()
        .map(|slot| slot.ok_or_else(|| Error::NoData(NoDataError::new("permget"))))
        .collect()
}

/// Query every effective permission detail for a client in a channel (`permoverview`, always `permid=0`);
/// 1281 returns an empty list.
pub async fn get_permission_overview<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    client_db_id: ClientDBID,
    options: Option<&CommandOptions>,
) -> Result<Vec<PermissionOverviewEntry>, Error> {
    let req = CommandRequest::named(CommandName::PermOverview)
        .param("cid", channel_id)
        .param("cldbid", client_db_id)
        .param("permid", 0u32);
    let rows = send_list(client, req, options.cloned()).await?;
    Ok(rows.iter().map(parse_permission_overview_entry).collect())
}

/// Wipe all permission overrides and restore the defaults (`permreset`).
pub async fn reset_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    send_exec(
        client,
        CommandRequest::named(CommandName::PermReset),
        options,
    )
    .await
}

// ---- ServerGroup permissions -----------------------------------------------

/// List permissions assigned to a server group (`servergrouppermlist`); 1281 returns an empty list.
pub async fn list_server_group_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    options: Option<&CommandOptions>,
) -> Result<Vec<PermissionEntry>, Error> {
    let req = CommandRequest::named(CommandName::ServerGroupPermList).param("sgid", group_id);
    let rows = send_list(client, req, options.cloned()).await?;
    Ok(rows.iter().map(parse_permission_entry).collect())
}

/// Set one permission on a server group (`servergroupaddperm`).
pub async fn add_server_group_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    permission: impl Into<PermissionKey>,
    value: i64,
    options: ServerGroupPermissionOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ServerGroupAddPerm)
        .param("sgid", group_id)
        .param(param_key, param_val)
        .param("permvalue", value)
        .param("permnegated", options.negated)
        .param("permskip", options.skip);
    send_exec(client, req, command_options).await
}

/// Set several permissions on a server group (`servergroupaddperm`, supports `-continueonerror`);
/// an empty list sends nothing.
pub async fn add_server_group_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    permissions: &[ServerGroupPermissionValue],
    options: BatchOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_server_group_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ServerGroupAddPerm)
        .flag("-continueonerror", options.continue_on_error)
        .param("sgid", group_id)
        .with_rows(rows);
    send_exec(client, req, command_options).await
}

/// Remove one permission from a server group (`servergroupdelperm`).
pub async fn delete_server_group_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    permission: impl Into<PermissionKey>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ServerGroupDelPerm)
        .param("sgid", group_id)
        .param(param_key, param_val);
    send_exec(client, req, options).await
}

/// Remove several permissions from a server group (`servergroupdelperm`, supports `-continueonerror`);
/// an empty list sends nothing.
pub async fn delete_server_group_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ServerGroupID,
    permissions: &[PermissionKey],
    options: BatchOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_del_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ServerGroupDelPerm)
        .flag("-continueonerror", options.continue_on_error)
        .param("sgid", group_id)
        .with_rows(rows);
    send_exec(client, req, command_options).await
}

// ---- ServerGroup Auto ByType permissions -----------------------------------

/// Set one server group permission by auto-update group type (`sgtype`) (`servergroupautoaddperm`).
pub async fn add_server_group_permission_by_type<C: CommandExecutor + ?Sized>(
    client: &C,
    group_type: GroupAutoUpdateType,
    permission: impl Into<PermissionKey>,
    value: i64,
    options: ServerGroupPermissionOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ServerGroupAutoAddPerm)
        .param("sgtype", group_type as i32)
        .param(param_key, param_val)
        .param("permvalue", value)
        .param("permnegated", options.negated)
        .param("permskip", options.skip);
    send_exec(client, req, command_options).await
}

/// Set several server group permissions by auto-update group type (`sgtype`) (`servergroupautoaddperm`);
/// an empty list sends nothing.
pub async fn add_server_group_permissions_by_type<C: CommandExecutor + ?Sized>(
    client: &C,
    group_type: GroupAutoUpdateType,
    permissions: &[ServerGroupPermissionValue],
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_server_group_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ServerGroupAutoAddPerm)
        .param("sgtype", group_type as i32)
        .with_rows(rows);
    send_exec(client, req, options).await
}

/// Remove one server group permission by auto-update group type (`sgtype`) (`servergroupautodelperm`).
pub async fn delete_server_group_permission_by_type<C: CommandExecutor + ?Sized>(
    client: &C,
    group_type: GroupAutoUpdateType,
    permission: impl Into<PermissionKey>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ServerGroupAutoDelPerm)
        .param("sgtype", group_type as i32)
        .param(param_key, param_val);
    send_exec(client, req, options).await
}

/// Remove several server group permissions by auto-update group type (`sgtype`) (`servergroupautodelperm`);
/// an empty list sends nothing.
pub async fn delete_server_group_permissions_by_type<C: CommandExecutor + ?Sized>(
    client: &C,
    group_type: GroupAutoUpdateType,
    permissions: &[PermissionKey],
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_del_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ServerGroupAutoDelPerm)
        .param("sgtype", group_type as i32)
        .with_rows(rows);
    send_exec(client, req, options).await
}

// ---- ChannelGroup permissions ----------------------------------------------

/// List permissions assigned to a channel group (`channelgrouppermlist`); 1281 returns an empty list.
pub async fn list_channel_group_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ChannelGroupID,
    options: Option<&CommandOptions>,
) -> Result<Vec<PermissionEntry>, Error> {
    let req = CommandRequest::named(CommandName::ChannelGroupPermList).param("cgid", group_id);
    let rows = send_list(client, req, options.cloned()).await?;
    Ok(rows.iter().map(parse_permission_entry).collect())
}

/// Set one permission on a channel group (`channelgroupaddperm`).
pub async fn add_channel_group_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ChannelGroupID,
    permission: impl Into<PermissionKey>,
    value: i64,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ChannelGroupAddPerm)
        .param("cgid", group_id)
        .param(param_key, param_val)
        .param("permvalue", value);
    send_exec(client, req, options).await
}

/// Set several permissions on a channel group (`channelgroupaddperm`, supports `-continueonerror`);
/// an empty list sends nothing.
pub async fn add_channel_group_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ChannelGroupID,
    permissions: &[PermissionValue],
    options: BatchOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_value_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ChannelGroupAddPerm)
        .flag("-continueonerror", options.continue_on_error)
        .param("cgid", group_id)
        .with_rows(rows);
    send_exec(client, req, command_options).await
}

/// Remove one permission from a channel group (`channelgroupdelperm`).
pub async fn delete_channel_group_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ChannelGroupID,
    permission: impl Into<PermissionKey>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ChannelGroupDelPerm)
        .param("cgid", group_id)
        .param(param_key, param_val);
    send_exec(client, req, options).await
}

/// Remove several permissions from a channel group (`channelgroupdelperm`, supports `-continueonerror`);
/// an empty list sends nothing.
pub async fn delete_channel_group_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    group_id: ChannelGroupID,
    permissions: &[PermissionKey],
    options: BatchOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_del_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ChannelGroupDelPerm)
        .flag("-continueonerror", options.continue_on_error)
        .param("cgid", group_id)
        .with_rows(rows);
    send_exec(client, req, command_options).await
}

// ---- Channel permissions ---------------------------------------------------

/// List permissions set directly on a channel (`channelpermlist`); 1281 returns an empty list.
pub async fn list_channel_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    options: Option<&CommandOptions>,
) -> Result<Vec<PermissionEntry>, Error> {
    let req = CommandRequest::named(CommandName::ChannelPermList).param("cid", channel_id);
    let rows = send_list(client, req, options.cloned()).await?;
    Ok(rows.iter().map(parse_permission_entry).collect())
}

/// Set one permission on a channel (`channeladdperm`).
pub async fn add_channel_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    permission: impl Into<PermissionKey>,
    value: i64,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ChannelAddPerm)
        .param("cid", channel_id)
        .param(param_key, param_val)
        .param("permvalue", value);
    send_exec(client, req, options).await
}

/// Set several permissions on a channel (`channeladdperm`, supports `-continueonerror`);
/// an empty list sends nothing.
pub async fn add_channel_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    permissions: &[PermissionValue],
    options: BatchOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_value_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ChannelAddPerm)
        .flag("-continueonerror", options.continue_on_error)
        .param("cid", channel_id)
        .with_rows(rows);
    send_exec(client, req, command_options).await
}

/// Remove one permission from a channel (`channeldelperm`).
pub async fn delete_channel_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    permission: impl Into<PermissionKey>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ChannelDelPerm)
        .param("cid", channel_id)
        .param(param_key, param_val);
    send_exec(client, req, options).await
}

/// Remove several permissions from a channel (`channeldelperm`); an empty list sends nothing.
pub async fn delete_channel_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    permissions: &[PermissionKey],
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_del_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ChannelDelPerm)
        .param("cid", channel_id)
        .with_rows(rows);
    send_exec(client, req, options).await
}

// ---- Client permissions ----------------------------------------------------

/// List global permissions set directly on a client (`clientpermlist`); 1281 returns an empty list.
pub async fn list_client_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: ClientDBID,
    options: Option<&CommandOptions>,
) -> Result<Vec<PermissionEntry>, Error> {
    let req = CommandRequest::named(CommandName::ClientPermList).param("cldbid", client_db_id);
    let rows = send_list(client, req, options.cloned()).await?;
    Ok(rows.iter().map(parse_permission_entry).collect())
}

/// Set one global permission on a client (`clientaddperm`, always sends `permskip`).
pub async fn add_client_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: ClientDBID,
    permission: impl Into<PermissionKey>,
    value: i64,
    options: ClientPermissionOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ClientAddPerm)
        .param("cldbid", client_db_id)
        .param(param_key, param_val)
        .param("permvalue", value)
        .param("permskip", options.skip);
    send_exec(client, req, command_options).await
}

/// Set several global permissions on a client (`clientaddperm`, supports `-continueonerror`);
/// an empty list sends nothing.
pub async fn add_client_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: ClientDBID,
    permissions: &[ClientPermissionValue],
    options: BatchOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_client_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ClientAddPerm)
        .flag("-continueonerror", options.continue_on_error)
        .param("cldbid", client_db_id)
        .with_rows(rows);
    send_exec(client, req, command_options).await
}

/// Remove one global permission from a client (`clientdelperm`).
pub async fn delete_client_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: ClientDBID,
    permission: impl Into<PermissionKey>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ClientDelPerm)
        .param("cldbid", client_db_id)
        .param(param_key, param_val);
    send_exec(client, req, options).await
}

/// Remove several global permissions from a client (`clientdelperm`); an empty list sends nothing.
pub async fn delete_client_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    client_db_id: ClientDBID,
    permissions: &[PermissionKey],
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_del_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ClientDelPerm)
        .param("cldbid", client_db_id)
        .with_rows(rows);
    send_exec(client, req, options).await
}

// ---- ChannelClient permissions ---------------------------------------------

/// List a client's permissions in one channel (`channelclientpermlist`); 1281 returns an empty list.
pub async fn list_channel_client_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    client_db_id: ClientDBID,
    options: Option<&CommandOptions>,
) -> Result<Vec<PermissionEntry>, Error> {
    let req = CommandRequest::named(CommandName::ChannelClientPermList)
        .param("cid", channel_id)
        .param("cldbid", client_db_id);
    let rows = send_list(client, req, options.cloned()).await?;
    Ok(rows.iter().map(parse_permission_entry).collect())
}

/// Set one permission for a client in one channel (`channelclientaddperm`).
pub async fn add_channel_client_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    client_db_id: ClientDBID,
    permission: impl Into<PermissionKey>,
    value: i64,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ChannelClientAddPerm)
        .param("cid", channel_id)
        .param("cldbid", client_db_id)
        .param(param_key, param_val)
        .param("permvalue", value);
    send_exec(client, req, options).await
}

/// Set several permissions for a client in one channel (`channelclientaddperm`, supports `-continueonerror`);
/// an empty list sends nothing.
pub async fn add_channel_client_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    client_db_id: ClientDBID,
    permissions: &[PermissionValue],
    options: BatchOptions,
    command_options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_value_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ChannelClientAddPerm)
        .flag("-continueonerror", options.continue_on_error)
        .param("cid", channel_id)
        .param("cldbid", client_db_id)
        .with_rows(rows);
    send_exec(client, req, command_options).await
}

/// Remove one permission for a client in one channel (`channelclientdelperm`).
pub async fn delete_channel_client_permission<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    client_db_id: ClientDBID,
    permission: impl Into<PermissionKey>,
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    let key = permission.into();
    let (param_key, param_val) = encode_permission_param(&key)?;
    let req = CommandRequest::named(CommandName::ChannelClientDelPerm)
        .param("cid", channel_id)
        .param("cldbid", client_db_id)
        .param(param_key, param_val);
    send_exec(client, req, options).await
}

/// Remove several permissions for a client in one channel (`channelclientdelperm`); an empty list sends nothing.
pub async fn delete_channel_client_permissions<C: CommandExecutor + ?Sized>(
    client: &C,
    channel_id: ChannelID,
    client_db_id: ClientDBID,
    permissions: &[PermissionKey],
    options: Option<&CommandOptions>,
) -> Result<(), Error> {
    if permissions.is_empty() {
        return Ok(());
    }
    let rows = encode_del_perm_rows(permissions)?;
    let req = CommandRequest::named(CommandName::ChannelClientDelPerm)
        .param("cid", channel_id)
        .param("cldbid", client_db_id)
        .with_rows(rows);
    send_exec(client, req, options).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ErrorCode;
    use crate::core::command::encode_request;
    use std::collections::VecDeque;
    use std::sync::Mutex;

    fn row(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|&(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn server_error(code: u32) -> Error {
        Error::ServerError {
            code,
            server_message: "server error".into(),
            extra_message: None,
            failed_permission_id: None,
            failed_permission: None,
        }
    }

    type MockReply = Result<Vec<HashMap<String, String>>, Error>;

    struct FakeExec {
        lines: Mutex<Vec<String>>,
        options: Mutex<Vec<Option<CommandOptions>>>,
        answers: Mutex<VecDeque<MockReply>>,
    }

    impl FakeExec {
        fn new(answers: Vec<Result<Vec<HashMap<String, String>>, Error>>) -> Self {
            Self {
                lines: Mutex::new(Vec::new()),
                options: Mutex::new(Vec::new()),
                answers: Mutex::new(answers.into()),
            }
        }

        fn empty() -> Self {
            Self::new(Vec::new())
        }

        fn sent(&self) -> Vec<String> {
            self.lines.lock().expect("lock lines").clone()
        }

        fn seen_timeouts(&self) -> Vec<Option<u64>> {
            self.options
                .lock()
                .expect("lock options")
                .iter()
                .map(|opt| opt.as_ref().and_then(|o| o.timeout_ms))
                .collect()
        }
    }

    #[async_trait::async_trait]
    impl CommandExecutor for FakeExec {
        async fn send(
            &self,
            request: CommandRequest,
            options: Option<CommandOptions>,
        ) -> Result<Vec<HashMap<String, String>>, Error> {
            let line = encode_request(&request, |s| s.to_string())?;
            self.lines.lock().expect("lock lines").push(line);
            self.options.lock().expect("lock options").push(options);
            self.answers
                .lock()
                .expect("lock answers")
                .pop_front()
                .unwrap_or_else(|| Ok(Vec::new()))
        }
    }

    #[test]
    fn permission_key_conversions_and_validation() {
        assert_eq!(PermissionKey::from(86), PermissionKey::Id(86));
        assert_eq!(
            PermissionKey::from("i_icon_id"),
            PermissionKey::Name("i_icon_id".into())
        );
        assert_eq!(
            PermissionKey::from(String::from("i_client_talk_power")),
            permission_by_name("i_client_talk_power")
        );
        assert_eq!(permission_by_id(42), PermissionKey::Id(42));

        assert_eq!(
            encode_permission_param(&PermissionKey::Id(86)).expect("id"),
            ("permid".into(), ParamValue::Uint(86))
        );
        assert_eq!(
            encode_permission_param(&PermissionKey::Name("i_icon_id".into())).expect("name"),
            ("permsid".into(), ParamValue::String("i_icon_id".into()))
        );
        assert!(encode_permission_param(&PermissionKey::Id(0)).is_err());
        assert!(encode_permission_param(&PermissionKey::Name(String::new())).is_err());
    }

    #[test]
    fn js_num_and_bool_parsing_parity() {
        // Fractions and Infinity are truthy in JS `num(row, key) !== 0`.
        assert!(parse_js_bool("0.5"));
        assert!(parse_js_bool("-0.5"));
        assert!(parse_js_bool(".5"));
        assert!(parse_js_bool("1e-5"));
        assert!(parse_js_bool("Infinity"));
        assert!(parse_js_bool("+Infinity"));
        assert!(parse_js_bool("-Infinity"));
        assert!(parse_js_bool("0x10"));
        assert!(parse_js_bool("  1  "));

        // Zero, empty, NaN, trailing garbage, and non-JS "inf" are falsy.
        assert!(!parse_js_bool(""));
        assert!(!parse_js_bool("   "));
        assert!(!parse_js_bool("0"));
        assert!(!parse_js_bool("-0"));
        assert!(!parse_js_bool("0.0"));
        assert!(!parse_js_bool("NaN"));
        assert!(!parse_js_bool("1abc"));
        assert!(!parse_js_bool("inf"));
        assert!(!parse_js_bool("-inf"));
        assert!(!parse_js_bool("infinity"));

        // Large safe integers (> i32::MAX) are preserved without narrowing to 0.
        assert_eq!(parse_js_int("2147483648"), 2_147_483_648);
        assert_eq!(parse_js_int("-2147483649"), -2_147_483_649);
        assert_eq!(parse_js_int("9007199254740991"), 9_007_199_254_740_991);
        assert_eq!(parse_js_int("-9007199254740991"), -9_007_199_254_740_991);
        assert_eq!(parse_js_int("1e3"), 1000);
        assert_eq!(parse_js_int("0x10"), 16);
        assert_eq!(parse_js_int("1abc"), 0);

        // Permission entry, overview, location, and own permission use JS num()/bool() parity.
        let entry = parse_permission_entry(&row(&[
            ("permid", " 86 "),
            ("permvalue", "9007199254740991"),
            ("permnegated", "0.5"),
            ("permskip", "1abc"),
        ]));
        assert_eq!(
            entry,
            PermissionEntry {
                permission: PermissionKey::Id(86),
                value: 9_007_199_254_740_991,
                negated: true,
                skip: false,
            }
        );

        let ov = parse_permission_overview_entry(&row(&[
            ("t", "4294967296"),
            ("id1", "8"),
            ("id2", "0"),
            ("p", "25"),
            ("v", "-9007199254740991"),
            ("n", "0.5"),
            ("s", "-0.25"),
        ]));
        assert_eq!(
            ov,
            PermissionOverviewEntry {
                location: PermissionLocation::Unknown {
                    target: 4_294_967_296,
                    id1: 8,
                    id2: 0,
                    permission_id: 25,
                },
                value: -9_007_199_254_740_991,
                negated: true,
                skip: true,
            }
        );
        assert_eq!(ov.location.target_code(), 4_294_967_296);

        // Fractional target must not be misclassified as ServerGroup (0).
        assert!(matches!(
            parse_permission_location(&row(&[("t", "0.5"), ("id1", "1"), ("p", "2")])),
            PermissionLocation::Unknown { .. }
        ));

        let own = parse_own_permission(&row(&[
            ("permid", "1e2"),
            ("permsid", "i_quota"),
            ("permvalue", "3000000000"),
        ]))
        .expect("own large value");
        assert_eq!(
            own,
            OwnPermission {
                id: 100,
                name: "i_quota".into(),
                value: 3_000_000_000,
            }
        );

        // Out-of-range or non-integer u32 IDs normalize to 0.
        assert_eq!(parse_js_u32("4294967295"), u32::MAX);
        assert_eq!(parse_js_u32("4294967296"), 0);
        assert_eq!(parse_js_u32("1.5"), 0);
        assert_eq!(parse_js_u32("-1"), 0);
        assert_eq!(parse_js_u32("86abc"), 0);
    }

    #[tokio::test]
    async fn reset_permissions_returns_unit_even_on_empty_rows() {
        let opts = CommandOptions {
            timeout_ms: Some(777),
            ..CommandOptions::default()
        };
        let exec = FakeExec::new(vec![
            Ok(Vec::new()),
            Ok(vec![row(&[("token", "adm-token-xyz")])]),
            Err(server_error(
                ErrorCode::PermissionsClientInsufficient.code(),
            )),
        ]);

        reset_permissions(&exec, Some(&opts))
            .await
            .expect("empty rows -> Ok(())");
        reset_permissions(&exec, None)
            .await
            .expect("token row -> Ok(())");
        assert!(reset_permissions(&exec, None).await.is_err());

        assert_eq!(exec.sent(), vec!["permreset", "permreset", "permreset"]);
        assert_eq!(exec.seen_timeouts(), vec![Some(777), None, None]);
    }

    #[tokio::test]
    async fn permlist_commands_never_send_permsid_and_handle_1281() {
        let opts = CommandOptions {
            timeout_ms: Some(500),
            ..CommandOptions::default()
        };
        let rows = vec![
            row(&[
                ("permid", "86"),
                ("permvalue", "50"),
                ("permnegated", "0"),
                ("permskip", "1"),
            ]),
            row(&[("permsid", "i_icon_id"), ("permvalue", "-1")]),
        ];
        let exec = FakeExec::new(vec![
            Ok(rows.clone()),
            Ok(rows.clone()),
            Ok(rows.clone()),
            Ok(rows.clone()),
            Ok(rows),
            Err(server_error(ErrorCode::DatabaseEmptyResult.code())),
            Err(server_error(ErrorCode::DatabaseEmptyResult.code())),
            Err(server_error(ErrorCode::DatabaseEmptyResult.code())),
            Err(server_error(ErrorCode::DatabaseEmptyResult.code())),
            Err(server_error(ErrorCode::DatabaseEmptyResult.code())),
        ]);

        let expected = vec![
            PermissionEntry {
                permission: PermissionKey::Id(86),
                value: 50,
                negated: false,
                skip: true,
            },
            PermissionEntry {
                permission: PermissionKey::Name("i_icon_id".into()),
                value: -1,
                negated: false,
                skip: false,
            },
        ];

        assert_eq!(
            list_server_group_permissions(&exec, 6, Some(&opts))
                .await
                .expect("sg"),
            expected
        );
        assert_eq!(
            list_channel_group_permissions(&exec, 4, None)
                .await
                .expect("cg"),
            expected
        );
        assert_eq!(
            list_channel_permissions(&exec, 2, None).await.expect("ch"),
            expected
        );
        assert_eq!(
            list_client_permissions(&exec, 3, None).await.expect("cl"),
            expected
        );
        assert_eq!(
            list_channel_client_permissions(&exec, 2, 3, Some(&opts))
                .await
                .expect("chcl"),
            expected
        );

        assert!(
            list_server_group_permissions(&exec, 6, None)
                .await
                .expect("sg 1281")
                .is_empty()
        );
        assert!(
            list_channel_group_permissions(&exec, 4, None)
                .await
                .expect("cg 1281")
                .is_empty()
        );
        assert!(
            list_channel_permissions(&exec, 2, None)
                .await
                .expect("ch 1281")
                .is_empty()
        );
        assert!(
            list_client_permissions(&exec, 3, None)
                .await
                .expect("cl 1281")
                .is_empty()
        );
        assert!(
            list_channel_client_permissions(&exec, 2, 3, None)
                .await
                .expect("chcl 1281")
                .is_empty()
        );

        let sent = exec.sent();
        assert_eq!(
            &sent[..5],
            &[
                "servergrouppermlist sgid=6",
                "channelgrouppermlist cgid=4",
                "channelpermlist cid=2",
                "clientpermlist cldbid=3",
                "channelclientpermlist cid=2 cldbid=3",
            ]
        );
        assert!(sent.iter().all(|line| !line.contains("-permsid")));
        assert_eq!(exec.seen_timeouts()[0], Some(500));
        assert_eq!(exec.seen_timeouts()[4], Some(500));
    }

    #[tokio::test]
    async fn catalogue_locations_overview_and_permidgetbyname_match_js() {
        let exec = FakeExec::new(vec![
            // Voice protocol permissionlist omits `permid` and interleaves group markers.
            Ok(vec![
                row(&[("group_id_end", "0")]),
                row(&[("group_id_end", "2")]),
                row(&[
                    ("group_id_end", "2"),
                    ("permname", "b_serverinstance_help_view"),
                    ("permdesc", "help"),
                ]),
                row(&[
                    ("group_id_end", "2"),
                    ("permname", "b_serverinstance_info_view"),
                    ("permdesc", "info"),
                ]),
            ]),
            // ServerQuery permissionlist carries explicit `permid`.
            Ok(vec![
                row(&[
                    ("permid", "1"),
                    ("permname", "b_serverinstance_help_view"),
                    ("permdesc", ""),
                ]),
                row(&[
                    ("permid", "32769"),
                    ("permname", "i_needed_modify_power_serverinstance_help_view"),
                    ("permdesc", ""),
                ]),
            ]),
            // permidgetbyname: hit, empty rows -> None, missing permid -> NoData, empty name sent.
            Ok(vec![row(&[("permid", "86")])]),
            Ok(Vec::new()),
            Ok(vec![row(&[("permsid", "x")])]),
            Err(server_error(2562)),
            // permfind all 5 targets + unknown.
            Ok(vec![
                row(&[("t", "0"), ("id1", "8"), ("id2", "0"), ("p", "25")]),
                row(&[("t", "1"), ("id1", "3"), ("id2", "0"), ("p", "25")]),
                row(&[("t", "2"), ("id1", "4"), ("id2", "0"), ("p", "25")]),
                row(&[("t", "3"), ("id1", "4"), ("id2", "9"), ("p", "1")]),
                row(&[("t", "4"), ("id1", "4"), ("id2", "7"), ("p", "1")]),
                row(&[("t", "99"), ("id1", "1"), ("id2", "2"), ("p", "1")]),
            ]),
            // permoverview.
            Ok(vec![row(&[
                ("t", "0"),
                ("id1", "8"),
                ("id2", "0"),
                ("p", "25"),
                ("v", "1"),
                ("n", "0"),
                ("s", "1"),
            ])]),
        ]);

        assert_eq!(
            list_permissions(&exec, None).await.expect("voice catalog"),
            vec![
                PermissionInfo {
                    id: 1,
                    name: "b_serverinstance_help_view".into(),
                    description: "help".into(),
                },
                PermissionInfo {
                    id: 2,
                    name: "b_serverinstance_info_view".into(),
                    description: "info".into(),
                },
            ]
        );
        assert_eq!(
            list_permissions(&exec, None)
                .await
                .expect("sq catalog")
                .iter()
                .map(|p| p.id)
                .collect::<Vec<_>>(),
            vec![1, 32769]
        );

        assert_eq!(
            get_permission_id_by_name(&exec, "i_client_talk_power", None)
                .await
                .expect("hit"),
            Some(86)
        );
        assert_eq!(
            get_permission_id_by_name(&exec, "empty", None)
                .await
                .expect("empty -> None"),
            None
        );
        assert!(matches!(
            get_permission_id_by_name(&exec, "missing", None).await,
            Err(Error::NoData(_))
        ));
        assert!(get_permission_id_by_name(&exec, "", None).await.is_err());

        assert_eq!(
            find_permission(&exec, 1u32, None).await.expect("find"),
            vec![
                PermissionLocation::ServerGroup {
                    server_group_id: 8,
                    permission_id: 25,
                },
                PermissionLocation::Client {
                    database_id: 3,
                    permission_id: 25,
                },
                PermissionLocation::Channel {
                    channel_id: 4,
                    permission_id: 25,
                },
                PermissionLocation::ChannelGroup {
                    channel_id: 4,
                    channel_group_id: 9,
                    permission_id: 1,
                },
                PermissionLocation::ChannelClient {
                    channel_id: 4,
                    database_id: 7,
                    permission_id: 1,
                },
                PermissionLocation::Unknown {
                    target: 99,
                    id1: 1,
                    id2: 2,
                    permission_id: 1,
                },
            ]
        );

        assert_eq!(
            get_permission_overview(&exec, 1, 3, None)
                .await
                .expect("overview"),
            vec![PermissionOverviewEntry {
                location: PermissionLocation::ServerGroup {
                    server_group_id: 8,
                    permission_id: 25,
                },
                value: 1,
                negated: false,
                skip: true,
            }]
        );

        assert_eq!(
            exec.sent(),
            vec![
                "permissionlist",
                "permissionlist",
                "permidgetbyname permsid=i_client_talk_power",
                "permidgetbyname permsid=empty",
                "permidgetbyname permsid=missing",
                "permidgetbyname permsid=",
                "permfind permid=1",
                "permoverview cid=1 cldbid=3 permid=0",
            ]
        );
    }

    #[tokio::test]
    async fn own_permission_and_mixed_batch_split_match_js() {
        let own = |name: &str, id: &str, val: &str| {
            row(&[("permsid", name), ("permid", id), ("permvalue", val)])
        };
        let opts = CommandOptions {
            timeout_ms: Some(900),
            ..CommandOptions::default()
        };
        let exec = FakeExec::new(vec![
            Ok(vec![own("i_client_move_power", "204", "75")]),
            Ok(vec![own("b_client_ban_list", "9", "0")]),
            Ok(vec![row(&[("permid", "204")])]),
            Ok(vec![
                own("i_client_move_power", "204", "75"),
                own("b_client_ban_list", "9", "0"),
                own("i_client_move_power", "204", "75"),
            ]),
            // Mixed split: names first, ids second.
            Ok(vec![own("a_name", "1", "10"), own("c_name", "3", "30")]),
            Ok(vec![
                own("b_id", "2", "20"),
                own("d_id", "4", "40"),
                own("b_id", "2", "20"),
            ]),
            // Fewer rows than asked -> NoData.
            Ok(vec![own("a_name", "1", "10")]),
            // More rows than asked -> NoData.
            Ok(vec![
                own("a_name", "1", "10"),
                own("b_name", "2", "20"),
                own("c_name", "3", "30"),
            ]),
        ]);

        assert_eq!(
            get_own_permission(&exec, "i_client_move_power", None)
                .await
                .expect("by name"),
            OwnPermission {
                id: 204,
                name: "i_client_move_power".into(),
                value: 75,
            }
        );
        assert_eq!(
            get_own_permission(&exec, 9u32, None).await.expect("by id"),
            OwnPermission {
                id: 9,
                name: "b_client_ban_list".into(),
                value: 0,
            }
        );
        assert!(matches!(
            get_own_permission(&exec, 204u32, None).await,
            Err(Error::NoData(_))
        ));

        // Empty list sends nothing.
        assert!(
            get_own_permissions(&exec, &[], None)
                .await
                .expect("empty")
                .is_empty()
        );

        let same_kind = get_own_permissions(
            &exec,
            &[
                "i_client_move_power".into(),
                "b_client_ban_list".into(),
                "i_client_move_power".into(),
            ],
            None,
        )
        .await
        .expect("same kind");
        assert_eq!(same_kind.len(), 3);
        assert_eq!(same_kind[1].value, 0);

        let mixed = get_own_permissions(
            &exec,
            &[
                2u32.into(),
                "a_name".into(),
                4u32.into(),
                "c_name".into(),
                2u32.into(),
            ],
            Some(&opts),
        )
        .await
        .expect("mixed");
        assert_eq!(
            mixed.iter().map(|p| p.name.as_str()).collect::<Vec<_>>(),
            vec!["b_id", "a_name", "d_id", "c_name", "b_id"]
        );

        let asked = [permission_by_name("a_name"), permission_by_name("b_name")];
        assert!(matches!(
            get_own_permissions(&exec, &asked, None).await,
            Err(Error::NoData(_))
        ));
        assert!(matches!(
            get_own_permissions(&exec, &asked, None).await,
            Err(Error::NoData(_))
        ));

        assert_eq!(
            exec.sent(),
            vec![
                "permget permsid=i_client_move_power",
                "permget permid=9",
                "permget permid=204",
                "permget permsid=i_client_move_power|permsid=b_client_ban_list|permsid=i_client_move_power",
                "permget permsid=a_name|permsid=c_name",
                "permget permid=2|permid=4|permid=2",
                "permget permsid=a_name|permsid=b_name",
                "permget permsid=a_name|permsid=b_name",
            ]
        );
        // Both commands of the mixed split receive the caller's CommandOptions.
        assert_eq!(exec.seen_timeouts()[4], Some(900));
        assert_eq!(exec.seen_timeouts()[5], Some(900));
    }

    #[tokio::test]
    async fn entity_and_by_type_permission_commands_match_upstream_wire_format() {
        let talk = permission_by_name("i_client_talk_power");
        let poke = permission_by_name("i_client_poke_power");
        let continue_flag = BatchOptions {
            continue_on_error: true,
        };
        let opts = CommandOptions {
            timeout_ms: Some(1234),
            ..CommandOptions::default()
        };

        // Single adds
        let single_exec = FakeExec::empty();
        add_server_group_permission(
            &single_exec,
            6,
            7u32,
            50,
            ServerGroupPermissionOptions::default(),
            None,
        )
        .await
        .expect("sg add default");
        add_server_group_permission(
            &single_exec,
            6,
            7u32,
            50,
            ServerGroupPermissionOptions {
                negated: true,
                skip: true,
            },
            Some(&opts),
        )
        .await
        .expect("sg add flags");
        add_server_group_permission_by_type(
            &single_exec,
            GroupAutoUpdateType::ServerAdmin,
            talk.clone(),
            75,
            ServerGroupPermissionOptions::default(),
            None,
        )
        .await
        .expect("sg auto add");
        add_channel_group_permission(&single_exec, 4, talk.clone(), 20, None)
            .await
            .expect("cg add");
        add_channel_permission(&single_exec, 1, 86u32, 50, None)
            .await
            .expect("ch add");
        add_client_permission(
            &single_exec,
            3,
            talk.clone(),
            10,
            ClientPermissionOptions { skip: true },
            None,
        )
        .await
        .expect("cl add");
        add_channel_client_permission(&single_exec, 2, 3, talk.clone(), 15, None)
            .await
            .expect("chcl add");
        assert_eq!(
            single_exec.sent(),
            vec![
                "servergroupaddperm sgid=6 permid=7 permvalue=50 permnegated=0 permskip=0",
                "servergroupaddperm sgid=6 permid=7 permvalue=50 permnegated=1 permskip=1",
                "servergroupautoaddperm sgtype=45 permsid=i_client_talk_power permvalue=75 permnegated=0 permskip=0",
                "channelgroupaddperm cgid=4 permsid=i_client_talk_power permvalue=20",
                "channeladdperm cid=1 permid=86 permvalue=50",
                "clientaddperm cldbid=3 permsid=i_client_talk_power permvalue=10 permskip=1",
                "channelclientaddperm cid=2 cldbid=3 permsid=i_client_talk_power permvalue=15",
            ]
        );
        assert_eq!(single_exec.seen_timeouts()[1], Some(1234));

        // Batch adds match upstream batches.test.ts byte for byte
        let batch_add_exec = FakeExec::empty();
        add_channel_permissions(
            &batch_add_exec,
            2,
            &[
                PermissionValue::new(talk.clone(), 1),
                PermissionValue::new(7u32, 2),
            ],
            BatchOptions::default(),
            None,
        )
        .await
        .expect("ch batch");
        add_channel_group_permissions(
            &batch_add_exec,
            4,
            &[PermissionValue::new(talk.clone(), 1)],
            BatchOptions::default(),
            None,
        )
        .await
        .expect("cg batch");
        add_channel_client_permissions(
            &batch_add_exec,
            2,
            3,
            &[
                PermissionValue::new(talk.clone(), 1),
                PermissionValue::new(poke.clone(), 2),
            ],
            BatchOptions::default(),
            None,
        )
        .await
        .expect("chcl batch");
        add_client_permissions(
            &batch_add_exec,
            3,
            &[
                ClientPermissionValue::new(talk.clone(), 1, false),
                ClientPermissionValue::new(poke.clone(), 2, true),
            ],
            BatchOptions::default(),
            None,
        )
        .await
        .expect("cl batch");
        add_server_group_permissions(
            &batch_add_exec,
            9,
            &[
                ServerGroupPermissionValue::new(talk.clone(), 1, false, false),
                ServerGroupPermissionValue::new(poke.clone(), 2, true, true),
            ],
            BatchOptions::default(),
            None,
        )
        .await
        .expect("sg batch");
        add_server_group_permissions_by_type(
            &batch_add_exec,
            GroupAutoUpdateType::QueryGuest,
            &[
                ServerGroupPermissionValue::new(talk.clone(), 1, false, false),
                ServerGroupPermissionValue::new(poke.clone(), 2, false, false),
            ],
            None,
        )
        .await
        .expect("sg auto batch");
        assert_eq!(
            batch_add_exec.sent(),
            vec![
                "channeladdperm cid=2 permsid=i_client_talk_power permvalue=1|permid=7 permvalue=2",
                "channelgroupaddperm cgid=4 permsid=i_client_talk_power permvalue=1",
                "channelclientaddperm cid=2 cldbid=3 permsid=i_client_talk_power permvalue=1|permsid=i_client_poke_power permvalue=2",
                "clientaddperm cldbid=3 permsid=i_client_talk_power permvalue=1 permskip=0|permsid=i_client_poke_power permvalue=2 permskip=1",
                "servergroupaddperm sgid=9 permsid=i_client_talk_power permvalue=1 permnegated=0 permskip=0|permsid=i_client_poke_power permvalue=2 permnegated=1 permskip=1",
                "servergroupautoaddperm sgtype=20 permsid=i_client_talk_power permvalue=1 permnegated=0 permskip=0|permsid=i_client_poke_power permvalue=2 permnegated=0 permskip=0",
            ]
        );

        // -continueonerror sits first on the 7 commands that document it
        let continue_exec = FakeExec::empty();
        add_channel_permissions(
            &continue_exec,
            2,
            &[PermissionValue::new(talk.clone(), 1)],
            continue_flag,
            None,
        )
        .await
        .expect("ch continue");
        add_channel_group_permissions(
            &continue_exec,
            4,
            &[PermissionValue::new(talk.clone(), 1)],
            continue_flag,
            None,
        )
        .await
        .expect("cg continue");
        add_channel_client_permissions(
            &continue_exec,
            2,
            3,
            &[PermissionValue::new(talk.clone(), 1)],
            continue_flag,
            None,
        )
        .await
        .expect("chcl continue");
        add_client_permissions(
            &continue_exec,
            3,
            &[ClientPermissionValue::new(talk.clone(), 1, false)],
            continue_flag,
            None,
        )
        .await
        .expect("cl continue");
        add_server_group_permissions(
            &continue_exec,
            9,
            &[ServerGroupPermissionValue::new(
                talk.clone(),
                1,
                false,
                false,
            )],
            continue_flag,
            None,
        )
        .await
        .expect("sg continue");
        delete_channel_group_permissions(
            &continue_exec,
            4,
            std::slice::from_ref(&talk),
            continue_flag,
            None,
        )
        .await
        .expect("cg del continue");
        delete_server_group_permissions(
            &continue_exec,
            9,
            std::slice::from_ref(&talk),
            continue_flag,
            None,
        )
        .await
        .expect("sg del continue");
        assert_eq!(
            continue_exec
                .sent()
                .iter()
                .map(|line| line
                    .split_whitespace()
                    .take(2)
                    .collect::<Vec<_>>()
                    .join(" "))
                .collect::<Vec<_>>(),
            vec![
                "channeladdperm -continueonerror",
                "channelgroupaddperm -continueonerror",
                "channelclientaddperm -continueonerror",
                "clientaddperm -continueonerror",
                "servergroupaddperm -continueonerror",
                "channelgroupdelperm -continueonerror",
                "servergroupdelperm -continueonerror",
            ]
        );

        // Single & batch deletes
        let del_exec = FakeExec::empty();
        let pair = [talk.clone(), poke.clone()];
        delete_channel_permission(&del_exec, 2, talk.clone(), None)
            .await
            .expect("ch del");
        delete_channel_permissions(&del_exec, 2, &pair, None)
            .await
            .expect("ch del batch");
        delete_channel_group_permission(&del_exec, 4, talk.clone(), None)
            .await
            .expect("cg del");
        delete_channel_group_permissions(&del_exec, 4, &pair, BatchOptions::default(), None)
            .await
            .expect("cg del batch");
        delete_channel_client_permission(&del_exec, 2, 3, talk.clone(), None)
            .await
            .expect("chcl del");
        delete_channel_client_permissions(&del_exec, 2, 3, &pair, None)
            .await
            .expect("chcl del batch");
        delete_client_permission(&del_exec, 3, talk.clone(), None)
            .await
            .expect("cl del");
        delete_client_permissions(&del_exec, 3, &pair, None)
            .await
            .expect("cl del batch");
        delete_server_group_permission(&del_exec, 9, talk.clone(), None)
            .await
            .expect("sg del");
        delete_server_group_permissions(&del_exec, 9, &pair, BatchOptions::default(), None)
            .await
            .expect("sg del batch");
        delete_server_group_permission_by_type(
            &del_exec,
            GroupAutoUpdateType::QueryGuest,
            talk.clone(),
            None,
        )
        .await
        .expect("sg auto del");
        delete_server_group_permissions_by_type(
            &del_exec,
            GroupAutoUpdateType::QueryGuest,
            &pair,
            None,
        )
        .await
        .expect("sg auto del batch");
        assert_eq!(
            del_exec.sent(),
            vec![
                "channeldelperm cid=2 permsid=i_client_talk_power",
                "channeldelperm cid=2 permsid=i_client_talk_power|permsid=i_client_poke_power",
                "channelgroupdelperm cgid=4 permsid=i_client_talk_power",
                "channelgroupdelperm cgid=4 permsid=i_client_talk_power|permsid=i_client_poke_power",
                "channelclientdelperm cid=2 cldbid=3 permsid=i_client_talk_power",
                "channelclientdelperm cid=2 cldbid=3 permsid=i_client_talk_power|permsid=i_client_poke_power",
                "clientdelperm cldbid=3 permsid=i_client_talk_power",
                "clientdelperm cldbid=3 permsid=i_client_talk_power|permsid=i_client_poke_power",
                "servergroupdelperm sgid=9 permsid=i_client_talk_power",
                "servergroupdelperm sgid=9 permsid=i_client_talk_power|permsid=i_client_poke_power",
                "servergroupautodelperm sgtype=20 permsid=i_client_talk_power",
                "servergroupautodelperm sgtype=20 permsid=i_client_talk_power|permsid=i_client_poke_power",
            ]
        );

        // Empty batch sends nothing; invalid permission fails before sending.
        let noop_exec = FakeExec::empty();
        add_channel_permissions(&noop_exec, 2, &[], BatchOptions::default(), None)
            .await
            .expect("empty add");
        delete_client_permissions(&noop_exec, 3, &[], None)
            .await
            .expect("empty del");
        add_server_group_permissions_by_type(
            &noop_exec,
            GroupAutoUpdateType::QueryGuest,
            &[],
            None,
        )
        .await
        .expect("empty auto add");
        assert!(
            add_channel_permissions(
                &noop_exec,
                2,
                &[PermissionValue::new(0u32, 1)],
                BatchOptions::default(),
                None,
            )
            .await
            .is_err()
        );
        assert!(noop_exec.sent().is_empty());
    }
}
